
USE AirQuality;
GO

-- Inspect all CAMS-related sources
SELECT
    SourceId,
    Family,
    Kind,
    Model
FROM dbo.DimSource
WHERE SourceId LIKE '%cams%'
   OR Model LIKE '%cams%'
ORDER BY SourceId;

-- Count raw records by source and grid point
SELECT
    f.SourceId,
    s.Family,
    s.Kind,
    s.Model,
    f.GridPointId,
    f.GridVersion,
    f.ParameterId,
    COUNT(*) AS TotalRows,
    COUNT(DISTINCT f.TimestampUTC) AS DistinctHours,
    COUNT(DISTINCT f.SnapshotId) AS Snapshots,
    MIN(f.TimestampUTC) AS FirstTimestampUTC,
    MAX(f.TimestampUTC) AS LastTimestampUTC
FROM dbo.FactReading f
JOIN dbo.DimSource s
    ON f.SourceId = s.SourceId
WHERE s.Family = 'meteo_aq'
  AND (
      s.Model LIKE '%cams%'
      OR f.SourceId LIKE '%cams%'
  )
GROUP BY
    f.SourceId,
    s.Family,
    s.Kind,
    s.Model,
    f.GridPointId,
    f.GridVersion,
    f.ParameterId
ORDER BY
    s.Kind,
    f.GridPointId,
    f.ParameterId;



USE AirQuality;
GO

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
        f.GridVersion,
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
        f.GridVersion,
        f.TimestampUTC
)
SELECT
    m.GridPointId,
    m.GridVersion,
    COUNT(*) AS PairedHours,
    MIN(m.TimestampUTC) AS FirstHourUTC,
    MAX(m.TimestampUTC) AS LastHourUTC,
    AVG(o.ObservedValue) AS AvgObservedPM25,
    AVG(m.ModelValue) AS AvgModelPM25
FROM Model m
INNER JOIN Observed o
    ON m.TimestampUTC = o.TimestampUTC
GROUP BY
    m.GridPointId,
    m.GridVersion
ORDER BY m.GridPointId;
