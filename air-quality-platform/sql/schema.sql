
------------------------------------------------------------
-- 1. Dimension tables
------------------------------------------------------------

IF OBJECT_ID('dbo.DimStation', 'U') IS NULL
CREATE TABLE dbo.DimStation(
    StationId NVARCHAR(50) PRIMARY KEY,
    Name NVARCHAR(200) NOT NULL,
    Latitude FLOAT,
    Longitude FLOAT,
    Timezone NVARCHAR(80),
    Role NVARCHAR(30)
);

IF OBJECT_ID('dbo.DimParameter', 'U') IS NULL
CREATE TABLE dbo.DimParameter(
    ParameterId NVARCHAR(60) PRIMARY KEY
);

IF OBJECT_ID('dbo.DimSource', 'U') IS NULL
CREATE TABLE dbo.DimSource(
    SourceId NVARCHAR(200) PRIMARY KEY,
    Family NVARCHAR(50),
    Kind NVARCHAR(40),
    Model NVARCHAR(80)
);

IF OBJECT_ID('dbo.DimDate', 'U') IS NULL
CREATE TABLE dbo.DimDate(
    DateKey INT PRIMARY KEY,
    CalendarDate DATE NOT NULL
);

IF OBJECT_ID('dbo.DimTime', 'U') IS NULL
BEGIN
    CREATE TABLE dbo.DimTime(
        TimeKey INT PRIMARY KEY
        CHECK(TimeKey BETWEEN 0 AND 23)
    );

    DECLARE @h INT = 0;

    WHILE @h < 24
    BEGIN
        INSERT INTO dbo.DimTime(TimeKey)
        VALUES(@h);

        SET @h = @h + 1;
    END;
END;

------------------------------------------------------------
-- 2. Grid dimension
------------------------------------------------------------

IF OBJECT_ID('dbo.DimGridPoint', 'U') IS NULL
BEGIN
    CREATE TABLE dbo.DimGridPoint(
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
            PRIMARY KEY(GridPointId, GridVersion)
    );
END;

------------------------------------------------------------
-- 3. Seed Cairo/Giza 3x3 grid points
------------------------------------------------------------

MERGE dbo.DimGridPoint WITH (HOLDLOCK) AS target
USING (
    SELECT *
    FROM (VALUES
        ('south_west',   29.6, 30.8),
        ('south_center', 29.6, 31.2),
        ('south_east',   29.6, 31.6),
        ('center_west',  30.0, 30.8),
        ('center',       30.0, 31.2),
        ('center_east',  30.0, 31.6),
        ('north_west',   30.4, 30.8),
        ('north_center', 30.4, 31.2),
        ('north_east',   30.4, 31.6)
    ) AS points(GridPointId, Latitude, Longitude)
) AS source
ON target.GridPointId = source.GridPointId
AND target.GridVersion = 'cairo_giza_3x3_v1'

WHEN MATCHED THEN
    UPDATE SET
        GridName = 'cairo_giza_3x3',
        Latitude = source.Latitude,
        Longitude = source.Longitude,
        DataSource = 'open_meteo',
        Model = 'cams_global',
        NativeResolution = '3-hourly',
        ApiResolution = 'hourly'

WHEN NOT MATCHED THEN
    INSERT (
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
    VALUES (
        source.GridPointId,
        'cairo_giza_3x3_v1',
        'cairo_giza_3x3',
        source.Latitude,
        source.Longitude,
        'open_meteo',
        'cams_global',
        '3-hourly',
        'hourly'
    );

------------------------------------------------------------
-- 4. Fact table
------------------------------------------------------------

IF OBJECT_ID('dbo.FactReading', 'U') IS NULL
BEGIN
    CREATE TABLE dbo.FactReading(
        RecordKey CHAR(64) PRIMARY KEY,

        -- Physical station identity (OpenAQ)
        StationId NVARCHAR(50) NULL
            REFERENCES dbo.DimStation(StationId),

        SensorId NVARCHAR(50) NULL,

        -- Grid identity (CAMS)
        GridPointId NVARCHAR(50) NULL,
        GridVersion NVARCHAR(80) NULL,

        -- Coordinates
        Latitude FLOAT NULL,
        Longitude FLOAT NULL,

        -- Shared dimensions
        ParameterId NVARCHAR(60) NOT NULL
            REFERENCES dbo.DimParameter(ParameterId),

        SourceId NVARCHAR(200) NOT NULL
            REFERENCES dbo.DimSource(SourceId),

        DateKey INT NOT NULL
            REFERENCES dbo.DimDate(DateKey),

        TimeKey INT NOT NULL
            REFERENCES dbo.DimTime(TimeKey),

        -- Measurement data
        TimestampUTC DATETIME2 NOT NULL,
        Value FLOAT NOT NULL,
        Unit NVARCHAR(30) NOT NULL,

        IntervalSeconds BIGINT NOT NULL
            CHECK(IntervalSeconds >= 0),

        SnapshotId NVARCHAR(120) NOT NULL,
        RetrievedAtUTC DATETIME2 NOT NULL,
        BronzeKey NVARCHAR(1000),

        -- Source and measurement identity
        DataSource NVARCHAR(50) NULL,
        MeasurementType NVARCHAR(30) NULL,

        CONSTRAINT CK_FactReading_GridIdentity
        CHECK (
            (GridPointId IS NULL AND GridVersion IS NULL)
            OR
            (GridPointId IS NOT NULL AND GridVersion IS NOT NULL)
        ),

        CONSTRAINT FK_FactReading_DimGridPoint
        FOREIGN KEY(GridPointId, GridVersion)
        REFERENCES dbo.DimGridPoint(GridPointId, GridVersion)
    );

    CREATE INDEX IX_Reading_Station_Time
    ON dbo.FactReading(StationId, TimestampUTC)
    INCLUDE(ParameterId, Value, SourceId, Unit);

    CREATE INDEX IX_Reading_Date
    ON dbo.FactReading(DateKey, ParameterId);

    CREATE INDEX IX_Reading_Grid_Time
    ON dbo.FactReading(GridPointId, GridVersion, TimestampUTC)
    INCLUDE(ParameterId, Value, SourceId, Unit);
END;

------------------------------------------------------------
-- 5. Quality tracking
------------------------------------------------------------

IF OBJECT_ID('dbo.QualityRun', 'U') IS NULL
CREATE TABLE dbo.QualityRun(
    RunId BIGINT IDENTITY PRIMARY KEY,
    BronzeKey NVARCHAR(1000),
    CheckedAtUTC DATETIME2,
    RowsRead INT,
    RowsValid INT,
    RowsRejected INT,
    ErrorRate FLOAT,
    ContractError BIT
);
GO

------------------------------------------------------------
-- 6. Unified readings view
------------------------------------------------------------

CREATE OR ALTER VIEW dbo.v_readings AS
SELECT
    f.*,

    COALESCE(
        st.Name,
        gp.GridName + ' / ' + f.GridPointId
    ) AS StationName,

    st.Role,

    gp.GridName,
    gp.NativeResolution,
    gp.ApiResolution,

    src.Family,
    src.Kind,
    src.Model

FROM dbo.FactReading f

LEFT JOIN dbo.DimStation st
    ON st.StationId = f.StationId

LEFT JOIN dbo.DimGridPoint gp
    ON gp.GridPointId = f.GridPointId
    AND gp.GridVersion = f.GridVersion

INNER JOIN dbo.DimSource src
    ON src.SourceId = f.SourceId

WHERE NOT (
    f.BronzeKey LIKE 'openaq_archive/%'
    AND EXISTS (
        SELECT 1
        FROM dbo.FactReading a
        WHERE a.StationId = f.StationId
          AND a.SensorId = f.SensorId
          AND a.ParameterId = f.ParameterId
          AND a.TimestampUTC = f.TimestampUTC
          AND a.Unit = f.Unit
          AND a.BronzeKey LIKE 'openaq_api/%'
    )
);
GO

------------------------------------------------------------
-- 7. Daily aggregation
------------------------------------------------------------

CREATE OR ALTER VIEW dbo.v_daily AS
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

    CAST(TimestampUTC AS DATE) CalendarDate,

    AVG(Value) MeanValue,
    MIN(Value) MinValue,
    MAX(Value) MaxValue,

    COUNT(*) ReadingCount,

    COUNT(
        DISTINCT DATEPART(HOUR, TimestampUTC)
    ) ObservedHours

FROM dbo.v_readings

WHERE Kind <> 'forecast'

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
    CAST(TimestampUTC AS DATE);
GO

------------------------------------------------------------
-- 8. Latest forecasts
------------------------------------------------------------

CREATE OR ALTER VIEW dbo.v_latest_forecasts AS
SELECT *
FROM (
    SELECT
        r.*,

        ROW_NUMBER() OVER(
            PARTITION BY
                StationId,
                SensorId,
                GridPointId,
                GridVersion,
                ParameterId,
                TimestampUTC,
                SourceId,
                Unit

            ORDER BY
                RetrievedAtUTC DESC,
                SnapshotId DESC
        ) rn

    FROM dbo.v_readings r
    WHERE Kind = 'forecast'
) x
WHERE rn = 1;
GO

------------------------------------------------------------
-- 9. Hourly observed readings
-- Physical stations only
------------------------------------------------------------

CREATE OR ALTER VIEW dbo.v_hourly_observed AS
SELECT
    StationId,
    SensorId,
    ParameterId,
    Unit,
    IntervalSeconds,

    DATEADD(
        HOUR,
        DATEDIFF(
            HOUR,
            0,
            CASE
                WHEN IntervalSeconds > 0
                THEN DATEADD(SECOND, -1, TimestampUTC)
                ELSE TimestampUTC
            END
        ),
        0
    ) HourUTC,

    AVG(Value) ObservedValue,
    COUNT(*) SampleCount

FROM dbo.v_readings

WHERE Kind = 'observed'
  AND StationId IS NOT NULL

GROUP BY
    StationId,
    SensorId,
    ParameterId,
    Unit,
    IntervalSeconds,

    DATEADD(
        HOUR,
        DATEDIFF(
            HOUR,
            0,
            CASE
                WHEN IntervalSeconds > 0
                THEN DATEADD(SECOND, -1, TimestampUTC)
                ELSE TimestampUTC
            END
        ),
        0
    );
GO

------------------------------------------------------------
-- 10. Observed weather
-- Physical stations only
------------------------------------------------------------

CREATE OR ALTER VIEW dbo.v_observed_weather AS
WITH w AS (
    SELECT
        StationId,
        TimestampUTC,

        MAX(
            CASE
                WHEN ParameterId = 'temperature_2m'
                THEN Value
            END
        ) TemperatureC,

        MAX(
            CASE
                WHEN ParameterId = 'relative_humidity_2m'
                THEN Value
            END
        ) HumidityPct,

        MAX(
            CASE
                WHEN ParameterId = 'wind_speed_10m'
                THEN Value
            END
        ) WindKmh

    FROM dbo.v_readings

    WHERE Family = 'meteo_weather'
      AND Kind = 'historical_model'
      AND StationId IS NOT NULL

    GROUP BY StationId, TimestampUTC
)

SELECT
    st.Name StationName,
    o.*,
    w.TemperatureC,
    w.HumidityPct,
    w.WindKmh

FROM dbo.v_hourly_observed o

INNER JOIN dbo.DimStation st
    ON st.StationId = o.StationId

LEFT JOIN w
    ON o.StationId = w.StationId
    AND o.HourUTC = w.TimestampUTC;
GO

------------------------------------------------------------
-- 11. Station freshness
------------------------------------------------------------

CREATE OR ALTER VIEW dbo.v_freshness AS
SELECT
    st.StationId,
    st.Name,
    st.Role,

    MAX(r.TimestampUTC) LatestObservationUTC,

    DATEDIFF(
        MINUTE,
        MAX(r.TimestampUTC),
        SYSUTCDATETIME()
    ) / 60.0 AgeHours

FROM dbo.DimStation st

LEFT JOIN dbo.v_readings r
    ON r.StationId = st.StationId
    AND r.Kind = 'observed'

GROUP BY
    st.StationId,
    st.Name,
    st.Role;
GO
