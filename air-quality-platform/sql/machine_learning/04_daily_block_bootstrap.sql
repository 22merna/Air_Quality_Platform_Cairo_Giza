
/*
   Daily Block Bootstrap
   Purpose:
   Estimate a 95% confidence interval for the
   improvement achieved by CAMS linear calibration.

   Training period: 2023-09-25 to 2024-09-24
   Test period:     2024-09-25 to 2025-03-04

   Bootstrap unit: calendar day
   Replications:   1000
*/

SET NOCOUNT ON;

WITH Observed AS (
    SELECT
        f.TimestampUTC,
        AVG(f.Value) AS ObservedValue
    FROM dbo.FactReading f
    INNER JOIN dbo.DimSource s
        ON f.SourceId = s.SourceId
    WHERE
        s.Kind = 'observed'
        AND f.StationId = '1621200'
        AND f.ParameterId = 'pm2_5'
        AND f.Value >= 0
    GROUP BY f.TimestampUTC
),

Model AS (
    SELECT
        f.TimestampUTC,
        AVG(f.Value) AS ModelValue
    FROM dbo.FactReading f
    INNER JOIN dbo.DimSource s
        ON f.SourceId = s.SourceId
    WHERE
        s.Kind = 'historical_model'
        AND s.Model = 'cams_global'
        AND f.GridPointId = 'center'
        AND f.ParameterId = 'pm2_5'
        AND f.Value >= 0
    GROUP BY f.TimestampUTC
),

Paired AS (
    SELECT
        o.TimestampUTC,
        o.ObservedValue,
        m.ModelValue
    FROM Observed o
    INNER JOIN Model m
        ON o.TimestampUTC = m.TimestampUTC
),

TrainingStats AS (
    SELECT
        AVG(ModelValue) AS AvgModel,
        AVG(ObservedValue) AS AvgObserved,
        AVG(ModelValue * ObservedValue) AS AvgModelObserved,
        AVG(ModelValue * ModelValue) AS AvgModelSquared
    FROM Paired
    WHERE TimestampUTC < '2024-09-25'
),

Coefficients AS (
    SELECT
        (AvgModelObserved - AvgModel * AvgObserved)
        / NULLIF(
            AvgModelSquared - AvgModel * AvgModel,
            0
        ) AS CalibrationSlope,

        AvgObserved -
        (
            (AvgModelObserved - AvgModel * AvgObserved)
            / NULLIF(
                AvgModelSquared - AvgModel * AvgModel,
                0
            )
        ) * AvgModel AS CalibrationIntercept
    FROM TrainingStats
),

TestRows AS (
    SELECT
        CAST(p.TimestampUTC AS date) AS ReadingDate,
        p.ObservedValue,
        p.ModelValue,
        ABS(p.ModelValue - p.ObservedValue) AS OriginalAbsError,
        ABS(
            c.CalibrationIntercept
            + c.CalibrationSlope * p.ModelValue
            - p.ObservedValue
        ) AS CalibratedAbsError
    FROM Paired p
    CROSS JOIN Coefficients c
    WHERE
        p.TimestampUTC >= '2024-09-25'
        AND p.TimestampUTC < '2025-03-05'
),

DailyErrors AS (
    SELECT
        ReadingDate,
        SUM(OriginalAbsError) AS OriginalErrorSum,
        SUM(CalibratedAbsError) AS CalibratedErrorSum,
        COUNT(*) AS ReadingCount
    FROM TestRows
    GROUP BY ReadingDate
),

DaysBase AS (
    SELECT
        ROW_NUMBER() OVER (ORDER BY ReadingDate) AS DayNo,
        COUNT(*) OVER () AS DayCount,
        OriginalErrorSum,
        CalibratedErrorSum,
        ReadingCount
    FROM DailyErrors
),

Replicates AS (
    SELECT TOP (1000)
        ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS ReplicateNo
    FROM sys.all_objects a
    CROSS JOIN sys.all_objects b
),

Numbers AS (
    SELECT
        ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS DrawNo
    FROM sys.all_objects a
    CROSS JOIN sys.all_objects b
),

BootstrapDraws AS (
    SELECT
        r.ReplicateNo,
        d.OriginalErrorSum,
        d.CalibratedErrorSum,
        d.ReadingCount
    FROM Replicates r
    CROSS JOIN Numbers n
    CROSS JOIN (SELECT MAX(DayCount) AS DayCount FROM DaysBase) dc
    CROSS APPLY (
        SELECT
            (ABS(CONVERT(bigint, CHECKSUM(NEWID())))
             % dc.DayCount) + 1 AS RandomDayNo
    ) random_day
    INNER JOIN DaysBase d
        ON d.DayNo = random_day.RandomDayNo
    WHERE n.DrawNo <= dc.DayCount
),

BootstrapMetrics AS (
    SELECT
        ReplicateNo,
        100.0 *
        (
            1.0 -
            SUM(CalibratedErrorSum) /
            NULLIF(SUM(OriginalErrorSum), 0)
        ) AS ImprovementPct
    FROM BootstrapDraws
    GROUP BY ReplicateNo
),

Percentiles AS (
    SELECT
        PERCENTILE_CONT(0.025)
            WITHIN GROUP (ORDER BY ImprovementPct)
            OVER () AS CI_Lower_95,

        PERCENTILE_CONT(0.975)
            WITHIN GROUP (ORDER BY ImprovementPct)
            OVER () AS CI_Upper_95,

        AVG(ImprovementPct) OVER () AS BootstrapMeanImprovement
    FROM BootstrapMetrics
),

Baseline AS (
    SELECT
        COUNT(*) AS TestHours,
        COUNT(DISTINCT ReadingDate) AS TestDays,
        AVG(OriginalAbsError) AS OriginalMAE,
        AVG(CalibratedAbsError) AS CalibratedMAE,
        100.0 *
        (
            1.0 -
            AVG(CalibratedAbsError) /
            NULLIF(AVG(OriginalAbsError), 0)
        ) AS ObservedImprovementPct
    FROM TestRows
)

SELECT TOP (1)
    b.TestHours,
    b.TestDays,
    CAST(b.OriginalMAE AS decimal(10,3)) AS OriginalMAE,
    CAST(b.CalibratedMAE AS decimal(10,3)) AS CalibratedMAE,
    CAST(b.ObservedImprovementPct AS decimal(10,2))
        AS ObservedImprovementPct,
    CAST(p.BootstrapMeanImprovement AS decimal(10,2))
        AS BootstrapMeanImprovementPct,
    CAST(p.CI_Lower_95 AS decimal(10,2))
        AS CI_Lower_95,
    CAST(p.CI_Upper_95 AS decimal(10,2))
        AS CI_Upper_95
FROM Baseline b
CROSS JOIN Percentiles p;
