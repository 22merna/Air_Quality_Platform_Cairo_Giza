
USE AirQuality;
GO

-- Model Calibration: chronological train/test evaluation
-- Training: 2023-09-25 to 2024-09-24
-- Testing : 2024-09-25 to 2025-03-04

WITH Observed AS
(
    SELECT
        f.TimestampUTC,
        AVG(CAST(f.Value AS FLOAT)) AS ObservedValue
    FROM dbo.FactReading f
    JOIN dbo.DimSource s
        ON f.SourceId = s.SourceId
    WHERE s.Kind = 'observed'
      AND f.StationId = '1621200'
      AND f.ParameterId = 'pm2_5'
      AND f.Value >= 0
    GROUP BY f.TimestampUTC
),
Model AS
(
    SELECT
        f.TimestampUTC,
        AVG(CAST(f.Value AS FLOAT)) AS ModelValue
    FROM dbo.FactReading f
    JOIN dbo.DimSource s
        ON f.SourceId = s.SourceId
    WHERE s.Kind = 'historical_model'
      AND s.Model = 'cams_global'
      AND f.GridPointId = 'center'
      AND f.ParameterId = 'pm2_5'
      AND f.Value >= 0
    GROUP BY f.TimestampUTC
),
Paired AS
(
    SELECT
        o.TimestampUTC,
        o.ObservedValue,
        m.ModelValue,
        CASE
            WHEN o.TimestampUTC < '2024-09-25' THEN 'TRAIN'
            ELSE 'TEST'
        END AS DataSplit
    FROM Observed o
    INNER JOIN Model m
        ON o.TimestampUTC = m.TimestampUTC
),
TrainingStats AS
(
    SELECT
        COUNT(*) AS TrainingRows,
        AVG(ModelValue) AS AvgModel,
        AVG(ObservedValue) AS AvgObserved,
        SUM(ModelValue * ModelValue) AS SumModelSquared,
        SUM(ModelValue * ObservedValue) AS SumModelObserved
    FROM Paired
    WHERE DataSplit = 'TRAIN'
),
Coefficients AS
(
    SELECT
        TrainingRows,
        (SumModelObserved - TrainingRows * AvgModel * AvgObserved)
        /
        NULLIF(
            SumModelSquared - TrainingRows * AvgModel * AvgModel,
            0
        ) AS Slope,
        AvgObserved AS AvgObserved,
        AvgModel AS AvgModel
    FROM TrainingStats
),
TestResults AS
(
    SELECT
        p.TimestampUTC,
        p.ObservedValue,
        p.ModelValue,
        c.Slope,
        c.AvgObserved - c.Slope * c.AvgModel AS Intercept,
        c.Slope * p.ModelValue
            + c.AvgObserved - c.Slope * c.AvgModel AS CorrectedValue
    FROM Paired p
    CROSS JOIN Coefficients c
    WHERE p.DataSplit = 'TEST'
)
SELECT
    COUNT(*) AS TestHours,
    CAST(MAX(Slope) AS DECIMAL(12,5)) AS CalibrationSlope,
    CAST(MAX(Intercept) AS DECIMAL(12,5)) AS CalibrationIntercept,

    CAST(
        AVG(ABS(ObservedValue - ModelValue))
        AS DECIMAL(12,3)
    ) AS OriginalMAE,

    CAST(
        AVG(ABS(ObservedValue - CorrectedValue))
        AS DECIMAL(12,3)
    ) AS CalibratedMAE,

    CAST(
        100.0 *
        (
            AVG(ABS(ObservedValue - ModelValue))
            -
            AVG(ABS(ObservedValue - CorrectedValue))
        )
        /
        NULLIF(AVG(ABS(ObservedValue - ModelValue)), 0)
        AS DECIMAL(10,2)
    ) AS ImprovementPct

FROM TestResults;
