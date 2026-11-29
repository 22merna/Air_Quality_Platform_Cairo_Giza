USE AirQuality;
GO

SELECT
    DATENAME(WEEKDAY, TimestampUTC) AS DayName,
    DATEPART(WEEKDAY, TimestampUTC) AS DayNumber,
    COUNT(*) AS TotalReadings,
    AVG(Value) AS AvgPM25,
    MIN(Value) AS MinPM25,
    MAX(Value) AS MaxPM25
FROM dbo.FactReading
WHERE SourceId = 'openaq:observed:provider_measurement'
  AND StationId = '6528506'
  AND ParameterId = 'pm2_5'
GROUP BY
    DATENAME(WEEKDAY, TimestampUTC),
    DATEPART(WEEKDAY, TimestampUTC)
ORDER BY DayNumber;