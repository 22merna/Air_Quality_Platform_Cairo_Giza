
/*
    07 - Training-Only Spatial Grid Selection

    Station: Cairo (1621200)
    Parameter: PM2.5
    Model: CAMS Global

    Training only:
    2023-09-25 to 2024-09-24

    Purpose:
    Select the best CAMS grid point without using test data.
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
        AND f.TimestampUTC < '2024-09-25'
    GROUP BY f.TimestampUTC
),

Model AS (
    SELECT
        f.GridPointId,
        f.TimestampUTC,
        AVG(CAST(f.Value AS float)) AS ModelValue
    FROM dbo.FactReading f
    INNER JOIN dbo.DimSource s
        ON f.SourceId = s.SourceId
    WHERE
        s.Kind = 'historical_model'
        AND s.Model = 'cams_global'
        AND f.GridPointId IS NOT NULL
        AND f.ParameterId = 'pm2_5'
        AND f.Value >= 0
        AND f.TimestampUTC < '2024-09-25'
    GROUP BY
        f.GridPointId,
        f.TimestampUTC
),

Paired AS (
    SELECT
        m.GridPointId,
        o.TimestampUTC,
        o.ObservedValue,
        m.ModelValue,
        m.ModelValue - o.ObservedValue AS ErrorValue
    FROM Observed o
    INNER JOIN Model m
        ON o.TimestampUTC = m.TimestampUTC
),

Metrics AS (
    SELECT
        GridPointId,
        COUNT(*) AS PairedHours,

        AVG(ErrorValue) AS Bias,

        AVG(ABS(ErrorValue)) AS MAE,

        SQRT(AVG(ErrorValue * ErrorValue)) AS RMSE,

        (
            AVG(ModelValue * ObservedValue)
            - AVG(ModelValue) * AVG(ObservedValue)
        )
        /
        NULLIF(
            SQRT(
                (
                    AVG(ModelValue * ModelValue)
                    - AVG(ModelValue) * AVG(ModelValue)
                )
                *
                (
                    AVG(ObservedValue * ObservedValue)
                    - AVG(ObservedValue) * AVG(ObservedValue)
                )
            ),
            0
        ) AS PearsonCorrelation

    FROM Paired
    GROUP BY GridPointId
)

SELECT
    GridPointId,
    PairedHours,
    CAST(Bias AS decimal(10,3)) AS Bias,
    CAST(MAE AS decimal(10,3)) AS MAE,
    CAST(RMSE AS decimal(10,3)) AS RMSE,
    CAST(PearsonCorrelation AS decimal(10,4))
        AS PearsonCorrelation
FROM Metrics
ORDER BY MAE ASC;
