import json
import os
import time
from pathlib import Path
from .core import now

def connection(database='AirQuality'):
    import pymssql
    return pymssql.connect(server=os.getenv('MSSQL_HOST','sqlserver'),user='sa',
      password=os.environ['MSSQL_SA_PASSWORD'],database=database,login_timeout=30,timeout=120)

def init():
    with connection('master') as c:
        c.autocommit(True)
        with c.cursor() as cur:
            cur.execute("IF DB_ID('AirQuality') IS NULL CREATE DATABASE AirQuality")
    # Execute GO-delimited batches, including CREATE VIEW as first statement in its batch.
    import re
    with connection() as c:
        with c.cursor() as cur:
            for batch in re.split(r'^GO\s*$',Path('/app/sql/schema.sql').read_text(),flags=re.M):
                if batch.strip(): cur.execute(batch)
        c.commit()

def load_rows(rows):
    from .ingest import metadata
    with connection() as c:
        with c.cursor() as cur:
            for st in metadata():
                cur.execute('''MERGE dbo.DimStation WITH (HOLDLOCK) AS t
                USING (SELECT %s StationId) AS s ON t.StationId=s.StationId
                WHEN MATCHED THEN UPDATE SET Name=%s,Latitude=%s,Longitude=%s,Timezone=%s,Role=%s
                WHEN NOT MATCHED THEN INSERT(StationId,Name,Latitude,Longitude,Timezone,Role)
                VALUES(s.StationId,%s,%s,%s,%s,%s);''',
                (str(st['location_id']),st['name'],st['latitude'],st['longitude'],st['timezone'],st['role'],
                 st['name'],st['latitude'],st['longitude'],st['timezone'],st['role']))
            for row in {r['parameter']:r for r in rows}.values():
                cur.execute('''IF NOT EXISTS(SELECT 1 FROM dbo.DimParameter WHERE ParameterId=%s)
                  INSERT dbo.DimParameter(ParameterId) VALUES(%s)''',(row['parameter'],row['parameter']))
            for row in {(r['source_family'],r['dataset_kind'],r['requested_model']):r for r in rows}.values():
                source_key=row['source_family']+':'+row['dataset_kind']+':'+row['requested_model']
                cur.execute('''IF NOT EXISTS(SELECT 1 FROM dbo.DimSource WHERE SourceId=%s)
                  INSERT dbo.DimSource(SourceId,Family,Kind,Model) VALUES(%s,%s,%s,%s)''',
                  (source_key,source_key,row['source_family'],row['dataset_kind'],row['requested_model']))
            for row in {r['event_date']:r for r in rows}.values():
                date_key=int(row['event_date'].replace('-',''))
                cur.execute('''IF NOT EXISTS(SELECT 1 FROM dbo.DimDate WHERE DateKey=%s)
                  INSERT dbo.DimDate(DateKey,CalendarDate) VALUES(%s,%s)''',(date_key,date_key,row['event_date']))
            cur.execute('''CREATE TABLE #Stage (
              RecordKey CHAR(64),StationId NVARCHAR(50),SensorId NVARCHAR(50),ParameterId NVARCHAR(60),
              SourceId NVARCHAR(200),DateKey INT,TimeKey INT,TimestampUTC DATETIME2,Value FLOAT,Unit NVARCHAR(30),
              IntervalSeconds BIGINT,SnapshotId NVARCHAR(120),RetrievedAtUTC DATETIME2,BronzeKey NVARCHAR(1000))''')
            values=[]
            for r in rows:
                values.append((r['record_key'],r['station_id'],r['sensor_id'],r['parameter'],
                  r['source_family']+':'+r['dataset_kind']+':'+r['requested_model'],
                  int(r['event_date'].replace('-','')),int(r['timestamp_utc'][11:13]),
                  r['timestamp_utc'][:19].replace('T',' '),r['value'],r['unit'],r['interval_seconds'],
                  r['snapshot_id'],r['retrieved_at_utc'][:19].replace('T',' '),r['bronze_key']))
            cur.executemany('INSERT #Stage VALUES ('+','.join(['%s']*14)+')',values)
            cur.execute('''MERGE dbo.FactReading WITH (HOLDLOCK) AS t USING #Stage AS s ON t.RecordKey=s.RecordKey
            WHEN MATCHED AND s.RetrievedAtUTC>=t.RetrievedAtUTC THEN UPDATE SET
              Value=s.Value,RetrievedAtUTC=s.RetrievedAtUTC,BronzeKey=s.BronzeKey
            WHEN NOT MATCHED THEN INSERT
              (RecordKey,StationId,SensorId,ParameterId,SourceId,DateKey,TimeKey,TimestampUTC,Value,Unit,
               IntervalSeconds,SnapshotId,RetrievedAtUTC,BronzeKey)
              VALUES(s.RecordKey,s.StationId,s.SensorId,s.ParameterId,s.SourceId,s.DateKey,s.TimeKey,
                s.TimestampUTC,s.Value,s.Unit,s.IntervalSeconds,s.SnapshotId,s.RetrievedAtUTC,s.BronzeKey);''')
            cur.execute('''IF EXISTS(SELECT RecordKey FROM dbo.FactReading GROUP BY RecordKey HAVING COUNT(*)>1)
              THROW 50001,'Duplicate warehouse keys',1;''')
        c.commit()

def save_quality(q):
    with connection() as c:
        with c.cursor() as cur:
            cur.execute('INSERT dbo.QualityRun(BronzeKey,CheckedAtUTC,RowsRead,RowsValid,RowsRejected,ErrorRate,ContractError) VALUES(%s,%s,%s,%s,%s,%s,%s)',
              (q['bronze_key'],q['checked_at'][:19].replace('T',' '),q['rows_read'],q['rows_valid'],q['rows_rejected'],q['error_rate'],int(q['contract_error'])))
        c.commit()

def freshness():
    from .infra import alert,log
    with connection() as c:
        with c.cursor(as_dict=True) as cur:
            cur.execute('SELECT * FROM dbo.v_freshness'); rows=cur.fetchall()
    for r in rows:
        if r['Role']=='live' and (r['AgeHours'] is None or r['AgeHours']>float(os.getenv('STALE_HOURS','4'))):
            alert('Stale/missing live observations at '+r['Name'])
    log('freshness_check',stations=rows)
    return rows


def sync_stations(stations):
    with connection() as c:
        with c.cursor() as cur:
            for st in stations:
                cur.execute("""MERGE dbo.DimStation WITH (HOLDLOCK) AS t
                USING (SELECT %s StationId) AS s ON t.StationId=s.StationId
                WHEN MATCHED THEN UPDATE SET Name=%s,Latitude=%s,Longitude=%s,Timezone=%s,Role=%s
                WHEN NOT MATCHED THEN INSERT(StationId,Name,Latitude,Longitude,Timezone,Role)
                VALUES(s.StationId,%s,%s,%s,%s,%s);""",
                (str(st['location_id']),st['name'],st['latitude'],st['longitude'],st['timezone'],st['role'],
                 st['name'],st['latitude'],st['longitude'],st['timezone'],st['role']))
        c.commit()

def coverage():
    with connection() as c:
        with c.cursor(as_dict=True) as cur:
            cur.execute("""SELECT StationName,SensorId,ParameterId,Unit,Family,Kind,Model,
              COUNT(*) RowsAvailable,MIN(TimestampUTC) FirstUTC,MAX(TimestampUTC) LastUTC,
              COUNT(DISTINCT DateKey) DaysAvailable
              FROM dbo.v_readings GROUP BY StationName,SensorId,ParameterId,Unit,Family,Kind,Model""")
            return cur.fetchall()
