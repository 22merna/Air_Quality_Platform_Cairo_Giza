USE AirQuality;
GO

WITH ValidForecasts AS
(
    SELECT
        TimestampUTC,
        RetrievedAtUTC,
        Value AS ForecastValue,
        DATEDIFF(MINUTE, RetrievedAtUTC, TimestampUTC) AS LeadMinutes,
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
        F.LeadMinutes,
        F.ForecastValue - O.ObservedValue AS ErrorValue
    FROM ValidForecasts F
    INNER JOIN Observed O
        ON F.TimestampUTC = O.TimestampUTC
    WHERE F.VersionRank = 1
)
SELECT
    CASE
        WHEN LeadMinutes <= 360 THEN 'Short: <= 6 hours'
        WHEN LeadMinutes <= 1440 THEN 'Medium: 6-24 hours'
        ELSE 'Long: > 24 hours'
    END AS LeadGroup,
    COUNT(*) AS MatchedHours,
    AVG(ABS(ErrorValue)) AS MAE,
    SQRT(AVG(ErrorValue * ErrorValue)) AS RMSE,
    AVG(ErrorValue) AS Bias,
    AVG(CAST(LeadMinutes AS FLOAT)) AS AvgLeadMinutes
FROM Matched
GROUP BY
    CASE
        WHEN LeadMinutes <= 360 THEN 'Short: <= 6 hours'
        WHEN LeadMinutes <= 1440 THEN 'Medium: 6-24 hours'
        ELSE 'Long: > 24 hours'
    END
ORDER BY
    CASE
        WHEN MIN(LeadMinutes) <= 360 THEN 1
        WHEN MIN(LeadMinutes) <= 1440 THEN 2
        ELSE 3
    END;