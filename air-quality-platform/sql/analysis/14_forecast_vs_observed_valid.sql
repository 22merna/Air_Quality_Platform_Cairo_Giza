
USE AirQuality;
GO

WITH ValidForecasts AS
(
    SELECT
        TimestampUTC,
        StationId,
        ParameterId,
        SnapshotId,
        RetrievedAtUTC,
        Value AS ForecastValue,

        DATEDIFF(
            MINUTE,
            RetrievedAtUTC,
            TimestampUTC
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
)

SELECT
    F.TimestampUTC,
    F.SnapshotId,
    F.RetrievedAtUTC,
    F.LeadMinutes,
    F.ForecastValue,
    O.ObservedValue,
    F.ForecastValue - O.ObservedValue AS ForecastError

FROM ValidForecasts F
INNER JOIN Observed O
    ON F.TimestampUTC = O.TimestampUTC

WHERE F.VersionRank = 1
ORDER BY F.TimestampUTC;
