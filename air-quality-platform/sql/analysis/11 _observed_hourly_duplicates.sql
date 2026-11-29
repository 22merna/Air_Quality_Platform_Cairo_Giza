SELECT
    StationId,
    ParameterId,
    TimestampUTC,
    COUNT(*) AS ObservationRows,
    MIN(Value) AS MinObservedValue,
    MAX(Value) AS MaxObservedValue,
    AVG(Value) AS AvgObservedValue
FROM dbo.FactReading
WHERE SourceId = 'openaq:observed:provider_measurement'
  AND StationId = '6528506'
  AND ParameterId = 'pm2_5'
  AND TimestampUTC >= '2026-11-21'
  AND TimestampUTC <  '2026-12-01'
GROUP BY
    StationId,
    ParameterId,
    TimestampUTC
HAVING COUNT(*) > 1
ORDER BY TimestampUTC;