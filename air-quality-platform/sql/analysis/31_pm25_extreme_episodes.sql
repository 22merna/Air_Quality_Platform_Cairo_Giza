USE AirQuality;
GO

WITH PM25 AS
(
    SELECT
        TimestampUTC,
        Value,
        PERCENTILE_CONT(0.99)
            WITHIN GROUP (ORDER BY Value) OVER () AS P99
    FROM dbo.FactReading
    WHERE SourceId = 'openaq:observed:provider_measurement'
      AND StationId = '6528506'
      AND ParameterId = 'pm2_5'
),
ExtremeReadings AS
(
    SELECT
        TimestampUTC,
        Value
    FROM PM25
    WHERE Value > P99
),
Numbered AS
(
    SELECT
        TimestampUTC,
        Value,
        ROW_NUMBER() OVER (ORDER BY TimestampUTC) AS RowNum
    FROM ExtremeReadings
),
Episodes AS
(
    SELECT
        *,
        DATEADD(
            HOUR,
            -CAST(RowNum AS int),
            TimestampUTC
        ) AS EpisodeGroup
    FROM Numbered
)
SELECT
    MIN(TimestampUTC) AS EpisodeStartUTC,
    MAX(TimestampUTC) AS EpisodeEndUTC,
    COUNT(*) AS ExtremeReadings,
    AVG(Value) AS AvgPM25,
    MAX(Value) AS PeakPM25
FROM Episodes
GROUP BY EpisodeGroup
ORDER BY EpisodeStartUTC;