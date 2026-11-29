USE AirQuality;
GO

SELECT
    DATEPART(HOUR, TimestampUTC) AS HourUTC,
    COUNT(*) AS TotalReadings,
    AVG(Value) AS AvgPM25,
    MIN(Value) AS MinPM25,
    MAX(Value) AS MaxPM25
FROM dbo.FactReading
WHERE SourceId = 'openaq:observed:provider_measurement'
  AND StationId = '6528506'
  AND ParameterId = 'pm2_5'
GROUP BY DATEPART(HOUR, TimestampUTC)
ORDER BY HourUTC;