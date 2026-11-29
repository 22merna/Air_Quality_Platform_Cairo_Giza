
USE AirQuality;
GO

-- 1. Inspect available CAMS grid points
SELECT
    GridPointId,
    GridVersion,
    GridName,
    Latitude,
    Longitude,
    DataSource,
    Model,
    NativeResolution,
    ApiResolution
FROM dbo.DimGridPoint
ORDER BY GridVersion, GridPointId;

-- 2. Check model-observation coverage for Cairo
SELECT
    StationId,
    ModelSourceId,
    COUNT(DISTINCT GridPointId) AS GridPointsCount,
    COUNT(DISTINCT SnapshotId) AS SnapshotsCount,
    COUNT(*) AS PairedHours,
    MIN(HourUTC) AS FirstHourUTC,
    MAX(HourUTC) AS LastHourUTC
FROM dbo.v_model_vs_observed_hourly
WHERE StationId = '1621200'
GROUP BY StationId, ModelSourceId
ORDER BY ModelSourceId;

-- 3. Inspect coverage for each grid point and snapshot
SELECT
    GridPointId,
    GridVersion,
    ModelSourceId,
    SnapshotId,
    COUNT(*) AS PairedHours,
    MIN(HourUTC) AS FirstHourUTC,
    MAX(HourUTC) AS LastHourUTC
FROM dbo.v_model_vs_observed_hourly
WHERE StationId = '1621200'
GROUP BY
    GridPointId,
    GridVersion,
    ModelSourceId,
    SnapshotId
ORDER BY GridPointId, SnapshotId;

USE AirQuality;
GO

-- 4. Inspect raw model records in FactReading
SELECT
    f.StationId,
    f.ParameterId,
    s.Family,
    s.Kind,
    s.Model,
    f.GridPointId,
    f.GridVersion,
    COUNT(*) AS TotalRows,
    COUNT(DISTINCT f.TimestampUTC) AS DistinctHours,
    COUNT(DISTINCT f.SnapshotId) AS Snapshots,
    MIN(f.TimestampUTC) AS FirstHourUTC,
    MAX(f.TimestampUTC) AS LastHourUTC
FROM dbo.FactReading f
JOIN dbo.DimSource s
    ON f.SourceId = s.SourceId
WHERE s.Model = 'cams_global'
GROUP BY
    f.StationId,
    f.ParameterId,
    s.Family,
    s.Kind,
    s.Model,
    f.GridPointId,
    f.GridVersion
ORDER BY f.GridPointId, f.ParameterId;

-- 5. Inspect the definition of the comparison view
SELECT OBJECT_DEFINITION(
    OBJECT_ID('dbo.v_model_vs_observed_hourly')
) AS ViewDefinition;


USE AirQuality;
GO

-- Spatial model performance: all 9 CAMS grid points

WITH Observed AS
(
    SELECT
        f.TimestampUTC,
        AVG(CAST(f.Value AS FLOAT)) AS ObservedValue
    FROM dbo.FactReading f
    JOIN dbo.DimSource s
        ON f.SourceId = s.SourceId
    WHERE s.Kind = 'observed'
      AND f.StationId = '1621200'
      AND f.ParameterId = 'pm2_5'
      AND f.Value >= 0
    GROUP BY f.TimestampUTC
),
Model AS
(
    SELECT
        f.GridPointId,
        f.TimestampUTC,
        AVG(CAST(f.Value AS FLOAT)) AS ModelValue
    FROM dbo.FactReading f
    JOIN dbo.DimSource s
        ON f.SourceId = s.SourceId
    WHERE s.Kind = 'historical_model'
      AND s.Model = 'cams_global'
      AND f.ParameterId = 'pm2_5'
      AND f.GridPointId IS NOT NULL
      AND f.Value >= 0
    GROUP BY
        f.GridPointId,
        f.TimestampUTC
),
Paired AS
(
    SELECT
        m.GridPointId,
        o.ObservedValue,
        m.ModelValue,
        m.ModelValue - o.ObservedValue AS ErrorValue
    FROM Model m
    INNER JOIN Observed o
        ON m.TimestampUTC = o.TimestampUTC
),
Ranked AS
(
    SELECT
        *,
        CAST(
            RANK() OVER (
                PARTITION BY GridPointId
                ORDER BY ObservedValue
            ) AS FLOAT
        )
        +
        (COUNT(*) OVER (
            PARTITION BY GridPointId, ObservedValue
        ) - 1) / 2.0 AS ObservedRank,

        CAST(
            RANK() OVER (
                PARTITION BY GridPointId
                ORDER BY ModelValue
            ) AS FLOAT
        )
        +
        (COUNT(*) OVER (
            PARTITION BY GridPointId, ModelValue
        ) - 1) / 2.0 AS ModelRank
    FROM Paired
),
Metrics AS
(
    SELECT
        GridPointId,
        COUNT(*) AS PairedHours,

        AVG(ErrorValue) AS Bias,
        AVG(ABS(ErrorValue)) AS MAE,
        SQRT(AVG(ErrorValue * ErrorValue)) AS RMSE,

        SUM(ObservedValue) AS SX,
        SUM(ModelValue) AS SY,
        SUM(ObservedValue * ModelValue) AS SXY,
        SUM(ObservedValue * ObservedValue) AS SXX,
        SUM(ModelValue * ModelValue) AS SYY,

        SUM(ObservedRank) AS SRX,
        SUM(ModelRank) AS SRY,
        SUM(ObservedRank * ModelRank) AS SRXY,
        SUM(ObservedRank * ObservedRank) AS SRXX,
        SUM(ModelRank * ModelRank) AS SRYY
    FROM Ranked
    GROUP BY GridPointId
)
SELECT
    GridPointId,
    PairedHours,
    CAST(Bias AS DECIMAL(12,3)) AS Bias,
    CAST(MAE AS DECIMAL(12,3)) AS MAE,
    CAST(RMSE AS DECIMAL(12,3)) AS RMSE,

    CAST(
        (PairedHours * SXY - SX * SY)
        /
        NULLIF(
            SQRT(
                (PairedHours * SXX - SX * SX)
                *
                (PairedHours * SYY - SY * SY)
            ), 0
        )
        AS DECIMAL(10,4)
    ) AS Pearson,

    CAST(
        (PairedHours * SRXY - SRX * SRY)
        /
        NULLIF(
            SQRT(
                (PairedHours * SRXX - SRX * SRX)
                *
                (PairedHours * SRYY - SRY * SRY)
            ), 0
        )
        AS DECIMAL(10,4)
    ) AS Spearman

FROM Metrics
ORDER BY MAE ASC;
