
/*
    08 - Temporal Lag Analysis

    Station: Cairo (1621200)
    Grid point: center
    Parameter: PM2.5

    Training only:
    2023-09-25 to 2024-09-24

    Lag definition:
    -1 = CAMS timestamp is one hour before observation
     0 = Same timestamp
    +1 = CAMS timestamp is one hour after observation
*/

SET NOCOUNT ON;

WITH Observed AS (
    SELECT
        f.TimestampUTC,
        AVG(CAST(f.Value AS float)) AS ObservedValue
    FROM dbo.FactReading f
    INNER JOIN dbo.DimSource s
        ON f.SourceId = s.SourceId
    WHERE
        s.Kind = 'observed'
        AND f.StationId = '1621200'
        AND f.ParameterId = 'pm2_5'
        AND f.Value >= 0
        AND f.TimestampUTC >= '2023-09-25'
        AND f.TimestampUTC < '2024-09-25'
    GROUP BY f.TimestampUTC
),

Model AS (
    SELECT
        f.TimestampUTC,
        AVG(CAST(f.Value AS float)) AS ModelValue
    FROM dbo.FactReading f
    INNER JOIN dbo.DimSource s
        ON f.SourceId = s.SourceId
    WHERE
        s.Kind = 'historical_model'
        AND s.Model = 'cams_global'
        AND f.GridPointId = 'center'
        AND f.ParameterId = 'pm2_5'
        AND f.Value >= 0
        AND f.TimestampUTC >= '2023-09-25'
        AND f.TimestampUTC < '2024-09-25'
    GROUP BY f.TimestampUTC
),

Lags AS (
    SELECT -1 AS LagHours
    UNION ALL
    SELECT 0
    UNION ALL
    SELECT 1
),

Paired AS (
    SELECT
        l.LagHours,
        o.TimestampUTC,
        o.ObservedValue,
        m.ModelValue,
        m.ModelValue - o.ObservedValue AS ErrorValue
    FROM Lags l
    CROSS JOIN Observed o
    INNER JOIN Model m
        ON m.TimestampUTC =
           DATEADD(HOUR, l.LagHours, o.TimestampUTC)
)

SELECT
    LagHours,
    COUNT(*) AS PairedHours,
    CAST(AVG(ErrorValue) AS decimal(10,3)) AS Bias,
    CAST(AVG(ABS(ErrorValue)) AS decimal(10,3)) AS MAE,
    CAST(
        SQRT(AVG(ErrorValue * ErrorValue))
        AS decimal(10,3)
    ) AS RMSE
FROM Paired
GROUP BY LagHours
ORDER BY LagHours;
