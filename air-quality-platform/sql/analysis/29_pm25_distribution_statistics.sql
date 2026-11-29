USE AirQuality;
GO

WITH PM25 AS
(
    SELECT Value
    FROM dbo.FactReading
    WHERE SourceId = 'openaq:observed:provider_measurement'
      AND StationId = '6528506'
      AND ParameterId = 'pm2_5'
),
BasicStats AS
(
    SELECT
        COUNT(*) AS TotalReadings,
        MIN(Value) AS MinPM25,
        MAX(Value) AS MaxPM25,
        AVG(Value) AS AvgPM25,
        STDEV(Value) AS StdDevPM25
    FROM PM25
),
Percentiles AS
(
    SELECT DISTINCT
        PERCENTILE_CONT(0.50)
            WITHIN GROUP (ORDER BY Value) OVER () AS MedianPM25,

        PERCENTILE_CONT(0.90)
            WITHIN GROUP (ORDER BY Value) OVER () AS P90PM25,

        PERCENTILE_CONT(0.95)
            WITHIN GROUP (ORDER BY Value) OVER () AS P95PM25,

        PERCENTILE_CONT(0.99)
            WITHIN GROUP (ORDER BY Value) OVER () AS P99PM25
    FROM PM25
)
SELECT
    B.TotalReadings,
    B.MinPM25,
    B.MaxPM25,
    B.AvgPM25,
    B.StdDevPM25,
    P.MedianPM25,
    P.P90PM25,
    P.P95PM25,
    P.P99PM25
FROM BasicStats B
CROSS JOIN Percentiles P;