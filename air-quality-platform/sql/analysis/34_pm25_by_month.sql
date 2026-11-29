USE AirQuality;
GO

SELECT
    YEAR(TimestampUTC) AS ReadingYear,
    MONTH(TimestampUTC) AS MonthNumber,
    DATENAME(MONTH, TimestampUTC) AS MonthName,
    COUNT(*) AS TotalReadings,
    AVG(Value) AS AvgPM25,
    MIN(Value) AS MinPM25,
    MAX(Value) AS MaxPM25
FROM dbo.FactReading
WHERE SourceId = 'openaq:observed:provider_measurement'
  AND StationId = '6528506'
  AND ParameterId = 'pm2_5'
GROUP BY
    YEAR(TimestampUTC),
    MONTH(TimestampUTC),
    DATENAME(MONTH, TimestampUTC)
ORDER BY
    ReadingYear,
    MonthNumber;