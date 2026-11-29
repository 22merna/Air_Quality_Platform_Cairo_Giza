USE AirQuality;
GO

WITH ValidForecasts AS
(
    SELECT
        TimestampUTC,
        RetrievedAtUTC,
        Value AS ForecastValue,
        ROW_NUMBER() OVER
        (
            PARTITION BY StationId, ParameterId, TimestampUTC
            ORDER BY RetrievedAtUTC DESC
        ) AS VersionRank
    FROM dbo.FactReading
    WHERE SourceId = 'meteo_aq:forecast:cams_global'
      AND StationId = '6528506'
      AND ParameterId = 'pm2_5'
      AND RetrievedAtUTC < TimestampUTC
),
Observed AS
(
    SELECT
        TimestampUTC,
        AVG(Value) AS ObservedValue
    FROM dbo.FactReading
    WHERE SourceId = 'openaq:observed:provider_measurement'
      AND StationId = '6528506'
      AND ParameterId = 'pm2_5'
    GROUP BY TimestampUTC
),
Matched AS
(
    SELECT
        DATEPART(HOUR, F.TimestampUTC) AS HourUTC,
        F.ForecastValue - O.ObservedValue AS ErrorValue
    FROM ValidForecasts F
    INNER JOIN Observed O
        ON F.TimestampUTC = O.TimestampUTC
    WHERE F.VersionRank = 1
)
SELECT
    HourUTC,
    COUNT(*) AS MatchedHours,
    AVG(ABS(ErrorValue)) AS MAE,
    SQRT(AVG(ErrorValue * ErrorValue)) AS RMSE,
    AVG(ErrorValue) AS Bias
FROM Matched
GROUP BY HourUTC
ORDER BY HourUTC;