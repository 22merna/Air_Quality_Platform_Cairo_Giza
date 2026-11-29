
/*
    09 - High PM2.5 Tail Analysis

    Station: Cairo (1621200)
    Grid point: center
    Parameter: PM2.5

    Thresholds (90th and 95th percentiles)
    are calculated from TRAINING data only.

    Evaluation is performed on TEST data only.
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
        AND f.TimestampUTC < '2025-03-05'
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
        AND f.TimestampUTC < '2025-03-05'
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

Regression AS (
    SELECT
        (
            AVG(ModelValue * ObservedValue)
            - AVG(ModelValue) * AVG(ObservedValue)
        )
        /
        NULLIF(
            AVG(ModelValue * ModelValue)
            - AVG(ModelValue) * AVG(ModelValue),
            0
        ) AS Slope,

        AVG(ObservedValue)
        -
        (
            (
                AVG(ModelValue * ObservedValue)
                - AVG(ModelValue) * AVG(ObservedValue)
            )
            /
            NULLIF(
                AVG(ModelValue * ModelValue)
                - AVG(ModelValue) * AVG(ModelValue),
                0
            )
        ) * AVG(ModelValue) AS Intercept
    FROM Training
),

TrainingPercentiles AS (
    SELECT DISTINCT
        PERCENTILE_CONT(0.90)
            WITHIN GROUP (ORDER BY ObservedValue)
            OVER () AS P90,

        PERCENTILE_CONT(0.95)
            WITHIN GROUP (ORDER BY ObservedValue)
            OVER () AS P95
    FROM Training
),

TestPredictions AS (
    SELECT
        t.TimestampUTC,
        t.ObservedValue,
        t.ModelValue,
        t.ModelValue AS RawPrediction,
        r.Intercept + r.Slope * t.ModelValue
            AS CalibratedPrediction,
        p.P90,
        p.P95
    FROM Test t
    CROSS JOIN Regression r
    CROSS JOIN TrainingPercentiles p
),

Segments AS (
    SELECT
        x.Segment,
        x.ObservedValue,
        x.RawPrediction,
        x.CalibratedPrediction
    FROM TestPredictions t
    CROSS APPLY (
        VALUES
            (
                'Overall',
                t.ObservedValue,
                t.RawPrediction,
                t.CalibratedPrediction,
                1
            ),
            (
                'Above training P90',
                t.ObservedValue,
                t.RawPrediction,
                t.CalibratedPrediction,
                CASE WHEN t.ObservedValue >= t.P90
                     THEN 1 ELSE 0 END
            ),
            (
                'Above training P95',
                t.ObservedValue,
                t.RawPrediction,
                t.CalibratedPrediction,
                CASE WHEN t.ObservedValue >= t.P95
                     THEN 1 ELSE 0 END
            )
    ) x (
        Segment,
        ObservedValue,
        RawPrediction,
        CalibratedPrediction,
        IncludeRow
    )
    WHERE x.IncludeRow = 1
)

SELECT
    Segment,
    COUNT(*) AS TestHours,

    CAST(
        AVG(ABS(RawPrediction - ObservedValue))
        AS decimal(10,3)
    ) AS RawMAE,

    CAST(
        AVG(ABS(CalibratedPrediction - ObservedValue))
        AS decimal(10,3)
    ) AS CalibratedMAE,

    CAST(
        100.0 *
        (
            AVG(ABS(RawPrediction - ObservedValue))
            - AVG(ABS(CalibratedPrediction - ObservedValue))
        )
        /
        NULLIF(
            AVG(ABS(RawPrediction - ObservedValue)),
            0
        )
        AS decimal(10,2)
    ) AS ImprovementPct

FROM Segments
GROUP BY Segment
ORDER BY
    CASE Segment
        WHEN 'Overall' THEN 1
        WHEN 'Above training P90' THEN 2
        WHEN 'Above training P95' THEN 3
    END;
