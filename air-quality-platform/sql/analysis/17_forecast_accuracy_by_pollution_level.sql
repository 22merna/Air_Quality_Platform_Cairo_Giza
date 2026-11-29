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
        F.ForecastValue,
        O.ObservedValue,
        F.ForecastValue - O.ObservedValue AS ErrorValue
    FROM ValidForecasts F
    INNER JOIN Observed O
        ON F.TimestampUTC = O.TimestampUTC
    WHERE F.VersionRank = 1
)
SELECT
    CASE
        WHEN ObservedValue < 15 THEN 'Low: < 15'
        WHEN ObservedValue < 35 THEN 'Moderate: 15-35'
        WHEN ObservedValue < 55 THEN 'High: 35-55'
        ELSE 'Very High: >= 55'
    END AS PollutionLevel,

    COUNT(*) AS MatchedHours,

    AVG(ObservedValue) AS AvgObserved,

    AVG(ForecastValue) AS AvgForecast,

    AVG(ABS(ErrorValue)) AS MAE,

    SQRT(AVG(ErrorValue * ErrorValue)) AS RMSE,

    AVG(ErrorValue) AS Bias

FROM Matched
GROUP BY
    CASE
        WHEN ObservedValue < 15 THEN 'Low: < 15'
        WHEN ObservedValue < 35 THEN 'Moderate: 15-35'
        WHEN ObservedValue < 55 THEN 'High: 35-55'
        ELSE 'Very High: >= 55'
    END
ORDER BY
    CASE
        WHEN MIN(ObservedValue) < 15 THEN 1
        WHEN MIN(ObservedValue) < 35 THEN 2
        WHEN MIN(ObservedValue) < 55 THEN 3
        ELSE 4
    END;