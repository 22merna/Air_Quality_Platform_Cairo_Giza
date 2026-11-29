

import json
import os
import time
from pathlib import Path

from .core import now


def connection(database='AirQuality'):
    import pymssql

    return pymssql.connect(
        server=os.getenv('MSSQL_HOST', 'sqlserver'),
        user='sa',
        password=os.environ['MSSQL_SA_PASSWORD'],
        database=database,
        login_timeout=30,
        timeout=120
    )


def init():
    with connection('master') as c:
        c.autocommit(True)
        with c.cursor() as cur:
            cur.execute(
                "IF DB_ID('AirQuality') IS NULL CREATE DATABASE AirQuality"
            )

    # Execute GO-delimited batches, including CREATE VIEW as first statement.
    import re

    with connection() as c:
        with c.cursor() as cur:
            for batch in re.split(
                r'^GO\s*$',
                Path('/app/sql/schema.sql').read_text(),
                flags=re.M
            ):
                if batch.strip():
                    cur.execute(batch)

        c.commit()


def load_rows(rows):
    from .ingest import metadata

    rows = list(rows)

    if not rows:
        return

    # Separate physical-station readings from model-grid readings.
    station_rows = [
        r for r in rows
        if r.get('station_id') is not None
    ]

    grid_rows = [
        r for r in rows
        if r.get('grid_point_id') is not None
    ]

    # Every reading must have exactly one identity type.
    for r in rows:
        has_station = r.get('station_id') is not None

        has_grid = (
            r.get('grid_point_id') is not None
            and r.get('grid_version') is not None
        )

        if has_station == has_grid:
            raise ValueError(
                'Reading must have exactly one identity type: '
                + str(r.get('record_key'))
            )

        if (
            r.get('grid_point_id') is not None
            and r.get('grid_version') is None
        ):
            raise ValueError(
                'GridPointId without GridVersion: '
                + str(r.get('record_key'))
            )

    with connection() as c:
        with c.cursor() as cur:

            # -------------------------------------------------
            # 1. Upsert physical stations (OpenAQ).
            # CAMS-only batches do not call OpenAQ metadata().
            # -------------------------------------------------

            if station_rows:
                for st in metadata():
                    cur.execute('''
                        MERGE dbo.DimStation WITH (HOLDLOCK) AS t
                        USING (SELECT %s StationId) AS s
                            ON t.StationId = s.StationId

                        WHEN MATCHED THEN UPDATE SET
                            Name = %s,
                            Latitude = %s,
                            Longitude = %s,
                            Timezone = %s,
                            Role = %s

                        WHEN NOT MATCHED THEN INSERT
                            (
                                StationId,
                                Name,
                                Latitude,
                                Longitude,
                                Timezone,
                                Role
                            )
                        VALUES
                            (
                                s.StationId,
                                %s,
                                %s,
                                %s,
                                %s,
                                %s
                            );
                    ''', (
                        str(st['location_id']),
                        st['name'],
                        st['latitude'],
                        st['longitude'],
                        st['timezone'],
                        st['role'],
                        st['name'],
                        st['latitude'],
                        st['longitude'],
                        st['timezone'],
                        st['role']
                    ))

            # -------------------------------------------------
            # 2. Verify grid points exist in DimGridPoint.
            # GridPointId + GridVersion form the composite key.
            # -------------------------------------------------

            grid_pairs = {
                (r['grid_point_id'], r['grid_version'])
                for r in grid_rows
            }

            for grid_point_id, grid_version in grid_pairs:
                cur.execute('''
                    SELECT 1
                    FROM dbo.DimGridPoint
                    WHERE GridPointId = %s
                      AND GridVersion = %s
                ''', (
                    grid_point_id,
                    grid_version
                ))

                if cur.fetchone() is None:
                    raise ValueError(
                        'Grid point is missing from DimGridPoint: '
                        + str(grid_point_id)
                        + '/'
                        + str(grid_version)
                    )

            # -------------------------------------------------
            # 3. Upsert parameters.
            # -------------------------------------------------

            unique_parameters = {
                r['parameter']: r
                for r in rows
            }

            for row in unique_parameters.values():
                cur.execute('''
                    IF NOT EXISTS (
                        SELECT 1
                        FROM dbo.DimParameter
                        WHERE ParameterId = %s
                    )
                    INSERT dbo.DimParameter(ParameterId)
                    VALUES (%s)
                ''', (
                    row['parameter'],
                    row['parameter']
                ))

            # -------------------------------------------------
            # 4. Upsert sources.
            # -------------------------------------------------

            unique_sources = {
                (
                    r['source_family'],
                    r['dataset_kind'],
                    r['requested_model']
                ): r
                for r in rows
            }

            for row in unique_sources.values():
                source_key = (
                    row['source_family']
                    + ':'
                    + row['dataset_kind']
                    + ':'
                    + row['requested_model']
                )

                cur.execute('''
                    IF NOT EXISTS (
                        SELECT 1
                        FROM dbo.DimSource
                        WHERE SourceId = %s
                    )
                    INSERT dbo.DimSource
                        (SourceId, Family, Kind, Model)
                    VALUES
                        (%s, %s, %s, %s)
                ''', (
                    source_key,
                    source_key,
                    row['source_family'],
                    row['dataset_kind'],
                    row['requested_model']
                ))

            # -------------------------------------------------
            # 5. Upsert dates.
            # -------------------------------------------------

            unique_dates = {
                r['event_date']: r
                for r in rows
            }

            for row in unique_dates.values():
                date_key = int(
                    row['event_date'].replace('-', '')
                )

                cur.execute('''
                    IF NOT EXISTS (
                        SELECT 1
                        FROM dbo.DimDate
                        WHERE DateKey = %s
                    )
                    INSERT dbo.DimDate
                        (DateKey, CalendarDate)
                    VALUES
                        (%s, %s)
                ''', (
                    date_key,
                    date_key,
                    row['event_date']
                ))

            # -------------------------------------------------
            # 6. Create staging table for both reading types.
            # -------------------------------------------------

            cur.execute('''
                CREATE TABLE #Stage (
                    RecordKey CHAR(64),
                    StationId NVARCHAR(50) NULL,
                    SensorId NVARCHAR(50) NULL,
                    GridPointId NVARCHAR(50) NULL,
                    GridVersion NVARCHAR(80) NULL,
                    Latitude FLOAT NULL,
                    Longitude FLOAT NULL,
                    ParameterId NVARCHAR(60),
                    SourceId NVARCHAR(200),
                    DateKey INT,
                    TimeKey INT,
                    TimestampUTC DATETIME2,
                    Value FLOAT,
                    Unit NVARCHAR(30),
                    IntervalSeconds BIGINT,
                    SnapshotId NVARCHAR(120),
                    RetrievedAtUTC DATETIME2,
                    BronzeKey NVARCHAR(1000),
                    DataSource NVARCHAR(50),
                    MeasurementType NVARCHAR(30)
                )
            ''')

            # -------------------------------------------------
            # 7. Prepare rows for SQL staging.
            # -------------------------------------------------

            values = []

            for r in rows:
                source_key = (
                    r['source_family']
                    + ':'
                    + r['dataset_kind']
                    + ':'
                    + r['requested_model']
                )

                values.append((
                    r['record_key'],
                    r.get('station_id'),
                    r.get('sensor_id'),
                    r.get('grid_point_id'),
                    r.get('grid_version'),
                    r.get('latitude'),
                    r.get('longitude'),
                    r['parameter'],
                    source_key,
                    int(r['event_date'].replace('-', '')),
                    int(r['timestamp_utc'][11:13]),
                    r['timestamp_utc'][:19].replace('T', ' '),
                    r['value'],
                    r['unit'],
                    r['interval_seconds'],
                    r['snapshot_id'],
                    r['retrieved_at_utc'][:19].replace('T', ' '),
                    r['bronze_key'],
                    r['data_source'],
                    r['measurement_type']
                ))

            cur.executemany(
                'INSERT INTO #Stage VALUES ('
                + ','.join(['%s'] * 20)
                + ')',
                values
            )

            # -------------------------------------------------
            # 8. Merge station and grid readings into FactReading.
            # -------------------------------------------------

            cur.execute('''
                MERGE dbo.FactReading WITH (HOLDLOCK) AS t
                USING #Stage AS s
                    ON t.RecordKey = s.RecordKey

                WHEN MATCHED
                     AND s.RetrievedAtUTC >= t.RetrievedAtUTC
                THEN UPDATE SET
                    StationId = s.StationId,
                    SensorId = s.SensorId,
                    GridPointId = s.GridPointId,
                    GridVersion = s.GridVersion,
                    Latitude = s.Latitude,
                    Longitude = s.Longitude,
                    ParameterId = s.ParameterId,
                    SourceId = s.SourceId,
                    DateKey = s.DateKey,
                    TimeKey = s.TimeKey,
                    TimestampUTC = s.TimestampUTC,
                    Value = s.Value,
                    Unit = s.Unit,
                    IntervalSeconds = s.IntervalSeconds,
                    SnapshotId = s.SnapshotId,
                    RetrievedAtUTC = s.RetrievedAtUTC,
                    BronzeKey = s.BronzeKey,
                    DataSource = s.DataSource,
                    MeasurementType = s.MeasurementType

                WHEN NOT MATCHED THEN
                    INSERT (
                        RecordKey,
                        StationId,
                        SensorId,
                        GridPointId,
                        GridVersion,
                        Latitude,
                        Longitude,
                        ParameterId,
                        SourceId,
                        DateKey,
                        TimeKey,
                        TimestampUTC,
                        Value,
                        Unit,
                        IntervalSeconds,
                        SnapshotId,
                        RetrievedAtUTC,
                        BronzeKey,
                        DataSource,
                        MeasurementType
                    )
                    VALUES (
                        s.RecordKey,
                        s.StationId,
                        s.SensorId,
                        s.GridPointId,
                        s.GridVersion,
                        s.Latitude,
                        s.Longitude,
                        s.ParameterId,
                        s.SourceId,
                        s.DateKey,
                        s.TimeKey,
                        s.TimestampUTC,
                        s.Value,
                        s.Unit,
                        s.IntervalSeconds,
                        s.SnapshotId,
                        s.RetrievedAtUTC,
                        s.BronzeKey,
                        s.DataSource,
                        s.MeasurementType
                    );
            ''')

            # -------------------------------------------------
            # 9. Check duplicate warehouse keys.
            # -------------------------------------------------

            cur.execute('''
                IF EXISTS (
                    SELECT RecordKey
                    FROM dbo.FactReading
                    GROUP BY RecordKey
                    HAVING COUNT(*) > 1
                )
                THROW 50001, 'Duplicate warehouse keys', 1;
            ''')

        c.commit()


def save_quality(q):
    with connection() as c:
        with c.cursor() as cur:
            cur.execute('''
                INSERT dbo.QualityRun
                (
                    BronzeKey,
                    CheckedAtUTC,
                    RowsRead,
                    RowsValid,
                    RowsRejected,
                    ErrorRate,
                    ContractError
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s)
            ''', (
                q['bronze_key'],
                q['checked_at'][:19].replace('T', ' '),
                q['rows_read'],
                q['rows_valid'],
                q['rows_rejected'],
                q['error_rate'],
                int(q['contract_error'])
            ))

        c.commit()


def freshness():
    from .infra import alert, log

    with connection() as c:
        with c.cursor(as_dict=True) as cur:
            cur.execute('SELECT * FROM dbo.v_freshness')
            rows = cur.fetchall()

    for r in rows:
        if (
            r['Role'] == 'live'
            and (
                r['AgeHours'] is None
                or r['AgeHours'] > float(os.getenv('STALE_HOURS', '4'))
            )
        ):
            alert(
                'Stale/missing live observations at '
                + r['Name']
            )

    log('freshness_check', stations=rows)

    return rows


def sync_stations(stations):
    with connection() as c:
        with c.cursor() as cur:
            for st in stations:
                cur.execute("""
                    MERGE dbo.DimStation WITH (HOLDLOCK) AS t
                    USING (SELECT %s StationId) AS s
                        ON t.StationId = s.StationId

                    WHEN MATCHED THEN UPDATE SET
                        Name = %s,
                        Latitude = %s,
                        Longitude = %s,
                        Timezone = %s,
                        Role = %s

                    WHEN NOT MATCHED THEN INSERT
                        (
                            StationId,
                            Name,
                            Latitude,
                            Longitude,
                            Timezone,
                            Role
                        )
                    VALUES
                        (
                            s.StationId,
                            %s,
                            %s,
                            %s,
                            %s,
                            %s
                        );
                """, (
                    str(st['location_id']),
                    st['name'],
                    st['latitude'],
                    st['longitude'],
                    st['timezone'],
                    st['role'],
                    st['name'],
                    st['latitude'],
                    st['longitude'],
                    st['timezone'],
                    st['role']
                ))

        c.commit()


def coverage():
    with connection() as c:
        with c.cursor(as_dict=True) as cur:
            cur.execute("""
                SELECT
                    StationName,
                    StationId,
                    SensorId,
                    GridPointId,
                    GridVersion,
                    ParameterId,
                    Unit,
                    Family,
                    Kind,
                    Model,
                    DataSource,
                    MeasurementType,
                    COUNT(*) RowsAvailable,
                    MIN(TimestampUTC) FirstUTC,
                    MAX(TimestampUTC) LastUTC,
                    COUNT(DISTINCT DateKey) DaysAvailable
                FROM dbo.v_readings
                GROUP BY
                    StationName,
                    StationId,
                    SensorId,
                    GridPointId,
                    GridVersion,
                    ParameterId,
                    Unit,
                    Family,
                    Kind,
                    Model,
                    DataSource,
                    MeasurementType
            """)

            return cur.fetchall()
