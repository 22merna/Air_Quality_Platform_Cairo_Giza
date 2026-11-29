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
)
SELECT
    TimestampUTC,
    Value AS PM25Value,
    P99,
    Value - P99 AS AboveP99
FROM PM25
WHERE Value > P99
ORDER BY Value DESC;