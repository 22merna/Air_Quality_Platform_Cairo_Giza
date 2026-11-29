USE AirQuality;
GO

WITH MonthlyReadings AS
(
    SELECT
        YEAR(TimestampUTC) AS ReadingYear,
        MONTH(TimestampUTC) AS MonthNumber,
        DATENAME(MONTH, TimestampUTC) AS MonthName,
        Value
    FROM dbo.FactReading
    WHERE SourceId = 'openaq:observed:provider_measurement'
      AND StationId = '6528506'
      AND ParameterId = 'pm2_5'
),
MonthlyAggregates AS
(
    SELECT
        ReadingYear,
        MonthNumber,
        MonthName,
        COUNT(*) AS TotalReadings,
        AVG(Value) AS AvgPM25,
        MAX(Value) AS MaxPM25
    FROM MonthlyReadings
    GROUP BY ReadingYear, MonthNumber, MonthName
),
MonthlyMedians AS
(
    SELECT DISTINCT
        ReadingYear,
        MonthNumber,
        PERCENTILE_CONT(0.50)
            WITHIN GROUP (ORDER BY Value)
            OVER (
                PARTITION BY ReadingYear, MonthNumber
            ) AS MedianPM25
    FROM MonthlyReadings
)
SELECT
    A.ReadingYear,
    A.MonthNumber,
    A.MonthName,
    A.TotalReadings,
    A.AvgPM25,
    M.MedianPM25,
    A.MaxPM25
FROM MonthlyAggregates A
INNER JOIN MonthlyMedians M
    ON A.ReadingYear = M.ReadingYear
   AND A.MonthNumber = M.MonthNumber
ORDER BY A.ReadingYear, A.MonthNumber;