
USE AirQuality;
GO

SELECT
    SnapshotId,

    COUNT(*) AS ForecastRows,

    SUM(CASE
        WHEN RetrievedAtUTC < TimestampUTC THEN 1
        ELSE 0
    END) AS IssuedBeforeTarget,

    SUM(CASE
        WHEN RetrievedAtUTC = TimestampUTC THEN 1
        ELSE 0
    END) AS IssuedAtTarget,

    SUM(CASE
        WHEN RetrievedAtUTC > TimestampUTC THEN 1
        ELSE 0
    END) AS IssuedAfterTarget,

    MIN(DATEDIFF(
        MINUTE, RetrievedAtUTC, TimestampUTC
    )) AS MinLeadMinutes,

    MAX(DATEDIFF(
        MINUTE, RetrievedAtUTC, TimestampUTC
    )) AS MaxLeadMinutes

FROM dbo.FactReading

WHERE SourceId = 'meteo_aq:forecast:cams_global'
  AND StationId = '6528506'
  AND ParameterId = 'pm2_5'
  AND TimestampUTC >= '2026-11-21'
  AND TimestampUTC < '2026-12-01'

GROUP BY SnapshotId
ORDER BY MIN(RetrievedAtUTC);
