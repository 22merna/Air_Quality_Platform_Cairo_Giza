
/*
    Air Quality Platform
    Migration: Grid Model Support - DRY RUN
    Target database: AirQuality

    Adds support for historical CAMS grid readings
    while preserving existing station-based readings.

    IMPORTANT:
    This is a DRY RUN script.
    All changes are rolled back at the end.
*/

SET NOCOUNT ON;
SET XACT_ABORT ON;

BEGIN TRY
    BEGIN TRANSACTION;

    ------------------------------------------------------------
    -- 1. Validate existing warehouse objects
    ------------------------------------------------------------

    IF OBJECT_ID('dbo.FactReading', 'U') IS NULL
        THROW 51001, 'FactReading table does not exist.', 1;

    IF OBJECT_ID('dbo.DimSource', 'U') IS NULL
        THROW 51002, 'DimSource table does not exist.', 1;

    IF OBJECT_ID('dbo.DimStation', 'U') IS NULL
        THROW 51003, 'DimStation table does not exist.', 1;

    ------------------------------------------------------------
    -- 2. Create grid dimension
    ------------------------------------------------------------

    IF OBJECT_ID('dbo.DimGridPoint', 'U') IS NULL
    BEGIN
        CREATE TABLE dbo.DimGridPoint
        (
            GridPointId NVARCHAR(50) NOT NULL,
            GridVersion NVARCHAR(80) NOT NULL,
            GridName NVARCHAR(100) NOT NULL,
            Latitude FLOAT NOT NULL,
            Longitude FLOAT NOT NULL,
            DataSource NVARCHAR(50) NOT NULL,
            Model NVARCHAR(80) NOT NULL,
            NativeResolution NVARCHAR(30) NOT NULL,
            ApiResolution NVARCHAR(30) NOT NULL,

            CONSTRAINT PK_DimGridPoint
                PRIMARY KEY (GridPointId, GridVersion)
        );
    END;

    ------------------------------------------------------------
    -- 3. Add grid/source identity columns to FactReading
    ------------------------------------------------------------

    EXEC sys.sp_executesql N'
        IF COL_LENGTH(''dbo.FactReading'', ''GridPointId'') IS NULL
            ALTER TABLE dbo.FactReading
            ADD GridPointId NVARCHAR(50) NULL;

        IF COL_LENGTH(''dbo.FactReading'', ''GridVersion'') IS NULL
            ALTER TABLE dbo.FactReading
            ADD GridVersion NVARCHAR(80) NULL;

        IF COL_LENGTH(''dbo.FactReading'', ''Latitude'') IS NULL
            ALTER TABLE dbo.FactReading
            ADD Latitude FLOAT NULL;

        IF COL_LENGTH(''dbo.FactReading'', ''Longitude'') IS NULL
            ALTER TABLE dbo.FactReading
            ADD Longitude FLOAT NULL;

        IF COL_LENGTH(''dbo.FactReading'', ''DataSource'') IS NULL
            ALTER TABLE dbo.FactReading
            ADD DataSource NVARCHAR(50) NULL;

        IF COL_LENGTH(''dbo.FactReading'', ''MeasurementType'') IS NULL
            ALTER TABLE dbo.FactReading
            ADD MeasurementType NVARCHAR(30) NULL;
    ';

    ------------------------------------------------------------
    -- 4. Allow grid readings without physical station/sensor IDs
    ------------------------------------------------------------

    -- Drop the existing station/time index before altering StationId.

    IF EXISTS
    (
        SELECT 1
        FROM sys.indexes
        WHERE object_id = OBJECT_ID('dbo.FactReading')
          AND name = 'IX_Reading_Station_Time'
    )
    BEGIN
        DROP INDEX IX_Reading_Station_Time
        ON dbo.FactReading;
    END;

    -- Find the current StationId foreign key.

    DECLARE @StationFK NVARCHAR(128);

    SELECT TOP 1
        @StationFK = fk.name
    FROM sys.foreign_keys fk
    INNER JOIN sys.foreign_key_columns fkc
        ON fk.object_id = fkc.constraint_object_id
    INNER JOIN sys.columns col
        ON col.object_id = fkc.parent_object_id
       AND col.column_id = fkc.parent_column_id
    WHERE fk.parent_object_id = OBJECT_ID('dbo.FactReading')
      AND fk.referenced_object_id = OBJECT_ID('dbo.DimStation')
      AND col.name = 'StationId';

    -- Drop the FK dynamically.

    IF @StationFK IS NOT NULL
    BEGIN
        DECLARE @DropStationFKSql NVARCHAR(300);

        SET @DropStationFKSql =
            N'ALTER TABLE dbo.FactReading DROP CONSTRAINT '
            + QUOTENAME(@StationFK);

        EXEC sys.sp_executesql @DropStationFKSql;
    END;

    -- Allow grid readings to have no physical station or sensor.

    ALTER TABLE dbo.FactReading
        ALTER COLUMN StationId NVARCHAR(50) NULL;

    ALTER TABLE dbo.FactReading
        ALTER COLUMN SensorId NVARCHAR(50) NULL;

    -- Restore the StationId foreign key.

    IF NOT EXISTS
    (
        SELECT 1
        FROM sys.foreign_keys
        WHERE name = 'FK_FactReading_DimStation'
          AND parent_object_id = OBJECT_ID('dbo.FactReading')
    )
    BEGIN
        ALTER TABLE dbo.FactReading
        ADD CONSTRAINT FK_FactReading_DimStation
        FOREIGN KEY (StationId)
        REFERENCES dbo.DimStation(StationId);
    END;

    -- Restore the original index definition.

    IF NOT EXISTS
    (
        SELECT 1
        FROM sys.indexes
        WHERE object_id = OBJECT_ID('dbo.FactReading')
          AND name = 'IX_Reading_Station_Time'
    )
    BEGIN
        CREATE NONCLUSTERED INDEX IX_Reading_Station_Time
        ON dbo.FactReading (StationId, TimestampUTC)
        INCLUDE (ParameterId, Value, SourceId, Unit);
    END;

    ------------------------------------------------------------
    -- 5. Ensure grid identity is either fully populated or absent
    ------------------------------------------------------------

    EXEC sys.sp_executesql N'
        IF OBJECT_ID(
            ''dbo.CK_FactReading_GridIdentity'', ''C''
        ) IS NULL
        BEGIN
            ALTER TABLE dbo.FactReading
            ADD CONSTRAINT CK_FactReading_GridIdentity
            CHECK
            (
                (GridPointId IS NULL AND GridVersion IS NULL)
                OR
                (GridPointId IS NOT NULL AND GridVersion IS NOT NULL)
            );
        END;
    ';

    ------------------------------------------------------------
    -- 6. Connect FactReading to DimGridPoint
    ------------------------------------------------------------

    EXEC sys.sp_executesql N'
        IF OBJECT_ID(
            ''dbo.FK_FactReading_DimGridPoint'', ''F''
        ) IS NULL
        BEGIN
            ALTER TABLE dbo.FactReading
            ADD CONSTRAINT FK_FactReading_DimGridPoint
            FOREIGN KEY (GridPointId, GridVersion)
            REFERENCES dbo.DimGridPoint
                (GridPointId, GridVersion);
        END;
    ';

    ------------------------------------------------------------
    -- 7. Backfill source identity for existing readings
    ------------------------------------------------------------

    EXEC sys.sp_executesql N'
        UPDATE f
        SET
            DataSource =
                CASE
                    WHEN s.Family = ''openaq'' THEN ''openaq''
                    WHEN s.Family LIKE ''meteo%'' THEN ''open_meteo''
                    ELSE f.DataSource
                END,

            MeasurementType =
                CASE
                    WHEN s.Family = ''openaq'' THEN ''sensor''
                    WHEN s.Family LIKE ''meteo%'' THEN ''model''
                    ELSE f.MeasurementType
                END

        FROM dbo.FactReading f
        INNER JOIN dbo.DimSource s
            ON s.SourceId = f.SourceId

        WHERE f.DataSource IS NULL
           OR f.MeasurementType IS NULL;
    ';

    ------------------------------------------------------------
    -- 8. Register historical CAMS source
    ------------------------------------------------------------

    IF NOT EXISTS
    (
        SELECT 1
        FROM dbo.DimSource
        WHERE SourceId =
            'meteo_aq:historical_model:cams_global'
    )
    BEGIN
        INSERT INTO dbo.DimSource
        (
            SourceId,
            Family,
            Kind,
            Model
        )
        VALUES
        (
            'meteo_aq:historical_model:cams_global',
            'meteo_aq',
            'historical_model',
            'cams_global'
        );
    END;

    ------------------------------------------------------------
    -- 8.5. Register the approved CAMS grid points
    ------------------------------------------------------------

    EXEC sys.sp_executesql N'
        DECLARE @GridVersion NVARCHAR(80) =
            ''cairo_giza_3x3_v1'';

        MERGE dbo.DimGridPoint WITH (HOLDLOCK) AS target

        USING
        (
            VALUES
            (''south_west'',   29.6, 30.8),
            (''south_center'', 29.6, 31.2),
            (''south_east'',   29.6, 31.6),
            (''center_west'',  30.0, 30.8),
            (''center'',       30.0, 31.2),
            (''center_east'',  30.0, 31.6),
            (''north_west'',   30.4, 30.8),
            (''north_center'', 30.4, 31.2),
            (''north_east'',   30.4, 31.6)
        ) AS source(GridPointId, Latitude, Longitude)

        ON target.GridPointId = source.GridPointId
           AND target.GridVersion = @GridVersion

        WHEN MATCHED THEN
            UPDATE SET
                GridName = ''cairo_giza_3x3'',
                Latitude = source.Latitude,
                Longitude = source.Longitude,
                DataSource = ''open_meteo'',
                Model = ''cams_global'',
                NativeResolution = ''3-hourly'',
                ApiResolution = ''hourly''

        WHEN NOT MATCHED THEN
            INSERT
            (
                GridPointId,
                GridVersion,
                GridName,
                Latitude,
                Longitude,
                DataSource,
                Model,
                NativeResolution,
                ApiResolution
            )
            VALUES
            (
                source.GridPointId,
                @GridVersion,
                ''cairo_giza_3x3'',
                source.Latitude,
                source.Longitude,
                ''open_meteo'',
                ''cams_global'',
                ''3-hourly'',
                ''hourly''
            );
    ';

    ------------------------------------------------------------
    -- 9. Validate existing station/grid identities
    ------------------------------------------------------------

    EXEC sys.sp_executesql N'
        IF EXISTS
        (
            SELECT 1
            FROM dbo.FactReading
            WHERE StationId IS NULL
              AND GridPointId IS NULL
        )
            THROW 51004,
                ''Found a reading without station or grid identity.'',
                1;
    ';

    ------------------------------------------------------------
    -- 10. Replace v_readings
    ------------------------------------------------------------

    EXEC
    (
        'CREATE OR ALTER VIEW dbo.v_readings
        AS
        SELECT
            f.*,

            COALESCE
            (
                st.Name,
                gp.GridName + '' / '' + f.GridPointId
            ) AS StationName,

            st.Role,

            src.Family,
            src.Kind,
            src.Model,

            gp.GridName,
            gp.NativeResolution,
            gp.ApiResolution

        FROM dbo.FactReading f

        LEFT JOIN dbo.DimStation st
            ON st.StationId = f.StationId

        LEFT JOIN dbo.DimGridPoint gp
            ON gp.GridPointId = f.GridPointId
           AND gp.GridVersion = f.GridVersion

        INNER JOIN dbo.DimSource src
            ON src.SourceId = f.SourceId

        WHERE
            f.GridPointId IS NOT NULL

            OR f.BronzeKey IS NULL

            OR f.BronzeKey NOT LIKE ''openaq_archive/%''

            OR NOT EXISTS
            (
                SELECT 1
                FROM dbo.FactReading a
                WHERE
                    a.StationId = f.StationId
                    AND a.SensorId = f.SensorId
                    AND a.ParameterId = f.ParameterId
                    AND a.TimestampUTC = f.TimestampUTC
                    AND a.Unit = f.Unit
                    AND a.BronzeKey LIKE ''openaq_api/%''
            );'
    );

    ------------------------------------------------------------
    -- 11. Replace v_daily
    ------------------------------------------------------------

    EXEC
    (
        'CREATE OR ALTER VIEW dbo.v_daily
        AS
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

            NativeResolution,
            ApiResolution,

            CAST(TimestampUTC AS DATE) AS CalendarDate,

            AVG(Value) AS MeanValue,
            MIN(Value) AS MinValue,
            MAX(Value) AS MaxValue,

            COUNT(*) AS ReadingCount,

            COUNT
            (
                DISTINCT DATEPART(HOUR, TimestampUTC)
            ) AS ObservedHours

        FROM dbo.v_readings

        WHERE Kind <> ''forecast''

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
            MeasurementType,
            NativeResolution,
            ApiResolution,
            CAST(TimestampUTC AS DATE);'
    );

    ------------------------------------------------------------
    -- 12. Verify migration results
    ------------------------------------------------------------

    EXEC sys.sp_executesql N'
        IF EXISTS
        (
            SELECT 1
            FROM dbo.FactReading
            WHERE DataSource IS NULL
               OR MeasurementType IS NULL
        )
            THROW 51005,
                ''Some existing readings have incomplete source identity.'',
                1;
    ';

    ------------------------------------------------------------
    -- 13. DRY RUN ROLLBACK
    ------------------------------------------------------------

    PRINT 'DRY RUN: rolling back changes.';

    ROLLBACK TRANSACTION;

    PRINT 'DRY RUN finished; all changes were rolled back.';

END TRY
BEGIN CATCH

    IF @@TRANCOUNT > 0
        ROLLBACK TRANSACTION;

    THROW;

END CATCH;
