
/*
    06 - Calibration Baseline Comparison

    Station: Cairo (1621200)
    Grid point: center
    Parameter: PM2.5

    Training: Before 2024-09-25
    Testing:  2024-09-25 to 2025-03-04

    Methods:
    1. Raw CAMS
    2. Bias-only correction
    3. Constant training mean
    4. Hour-of-day training mean
    5. Linear regression calibration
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
    GROUP BY f.TimestampUTC
),

Paired AS (
    SELECT
        o.TimestampUTC,
        o.ObservedValue,
        m.ModelValue,
        DATEPART(HOUR, o.TimestampUTC) AS HourOfDay
    FROM Observed o
    INNER JOIN Model m
        ON o.TimestampUTC = m.TimestampUTC
),

Training AS (
    SELECT *
    FROM Paired
    WHERE TimestampUTC < '2024-09-25'
),

Test AS (
    SELECT *
    FROM Paired
    WHERE
        TimestampUTC >= '2024-09-25'
        AND TimestampUTC < '2025-03-05'
),

GlobalStats AS (
    SELECT
        AVG(ObservedValue - ModelValue) AS BiasCorrection,
        AVG(ObservedValue) AS ConstantMean,

        (
            AVG(ModelValue * ObservedValue)
            - AVG(ModelValue) * AVG(ObservedValue)
        )
        /
        NULLIF(
            AVG(ModelValue * ModelValue)
            - AVG(ModelValue) * AVG(ModelValue),
            0
        ) AS LinearSlope
    FROM Training
),

LinearStats AS (
    SELECT
        g.LinearSlope,
        AVG(t.ObservedValue)
        - g.LinearSlope * AVG(t.ModelValue)
            AS LinearIntercept,
        g.BiasCorrection,
        g.ConstantMean
    FROM Training t
    CROSS JOIN GlobalStats g
    GROUP BY
        g.LinearSlope,
        g.BiasCorrection,
        g.ConstantMean
),

HourlyStats AS (
    SELECT
        HourOfDay,
        AVG(ObservedValue) AS HourlyMean
    FROM Training
    GROUP BY HourOfDay
),

Predictions AS (
    SELECT
        t.TimestampUTC,
        t.ObservedValue,
        t.ModelValue,

        t.ModelValue AS RawPrediction,

        t.ModelValue + l.BiasCorrection
            AS BiasOnlyPrediction,

        l.ConstantMean
            AS ConstantMeanPrediction,

        h.HourlyMean
            AS HourlyMeanPrediction,

        l.LinearIntercept
        + l.LinearSlope * t.ModelValue
            AS LinearPrediction

    FROM Test t
    CROSS JOIN LinearStats l
    INNER JOIN HourlyStats h
        ON h.HourOfDay = t.HourOfDay
),

Errors AS (
    SELECT
        'Raw CAMS' AS Method,
        ABS(RawPrediction - ObservedValue) AS AbsError
    FROM Predictions

    UNION ALL

    SELECT
        'Bias-only correction',
        ABS(BiasOnlyPrediction - ObservedValue)
    FROM Predictions

    UNION ALL

    SELECT
        'Constant training mean',
        ABS(ConstantMeanPrediction - ObservedValue)
    FROM Predictions

    UNION ALL

    SELECT
        'Hour-of-day training mean',
        ABS(HourlyMeanPrediction - ObservedValue)
    FROM Predictions

    UNION ALL

    SELECT
        'Linear calibration',
        ABS(LinearPrediction - ObservedValue)
    FROM Predictions
)

SELECT
    Method,
    COUNT(*) AS TestHours,
    CAST(AVG(AbsError) AS decimal(10,3)) AS TestMAE
FROM Errors
GROUP BY Method
ORDER BY TestMAE;
