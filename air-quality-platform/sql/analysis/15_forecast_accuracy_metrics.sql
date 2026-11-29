
USE AirQuality;
GO

WITH ValidForecasts AS
(
    SELECT
        TimestampUTC,
        RetrievedAtUTC,
        Value AS ForecastValue,

        DATEDIFF(
            MINUTE, RetrievedAtUTC, TimestampUTC
        ) AS LeadMinutes,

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
        F.TimestampUTC,
        F.LeadMinutes,
        F.ForecastValue,
        O.ObservedValue,
        F.ForecastValue - O.ObservedValue AS ErrorValue
    FROM ValidForecasts F
    INNER JOIN Observed O
        ON F.TimestampUTC = O.TimestampUTC
    WHERE F.VersionRank = 1
)
SELECT
    COUNT(*) AS MatchedHours,

    AVG(ABS(ErrorValue)) AS MAE,

    SQRT(AVG(ErrorValue * ErrorValue)) AS RMSE,

    AVG(ErrorValue) AS Bias,

    AVG(CAST(LeadMinutes AS FLOAT)) AS AvgLeadMinutes,

    MIN(LeadMinutes) AS MinLeadMinutes,

    MAX(LeadMinutes) AS MaxLeadMinutes

FROM Matched;
