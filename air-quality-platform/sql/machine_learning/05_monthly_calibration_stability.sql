
/*
   Monthly Calibration Performance
   Purpose:
   Evaluate monthly performance of the calibrated CAMS model
   using the independent test period.

   Training: 2023-09-25 to 2024-09-24
   Testing:  2024-09-25 to 2025-03-04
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
            AvgModelSquared - AvgModel * AvgModel, 0
        ) AS CalibrationSlope,

        AvgObserved -
        (
            (AvgModelObserved - AvgModel * AvgObserved)
            / NULLIF(
                AvgModelSquared - AvgModel * AvgModel, 0
            )
        ) * AvgModel AS CalibrationIntercept
    FROM TrainingStats
),

TestRows AS (
    SELECT
        p.TimestampUTC,
        p.ObservedValue,
        p.ModelValue,
        ABS(p.ModelValue - p.ObservedValue)
            AS OriginalAbsError,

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
)

SELECT
    DATEFROMPARTS(
        YEAR(TimestampUTC),
        MONTH(TimestampUTC),
        1
    ) AS TestMonth,

    COUNT(*) AS TestHours,

    CAST(AVG(OriginalAbsError) AS decimal(10,3))
        AS OriginalMAE,

    CAST(AVG(CalibratedAbsError) AS decimal(10,3))
        AS CalibratedMAE,

    CAST(
        100.0 *
        (
            1.0 -
            AVG(CalibratedAbsError)
            / NULLIF(AVG(OriginalAbsError), 0)
        )
        AS decimal(10,2)
    ) AS ImprovementPct

FROM TestRows
GROUP BY
    YEAR(TimestampUTC),
    MONTH(TimestampUTC)

ORDER BY TestMonth;
