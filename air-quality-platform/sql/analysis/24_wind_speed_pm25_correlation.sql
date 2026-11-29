USE AirQuality;
GO

WITH PM25 AS
(
    SELECT
        TimestampUTC,
        AVG(Value) AS PM25Value
    FROM dbo.FactReading
    WHERE SourceId = 'openaq:observed:provider_measurement'
      AND StationId = '6528506'
      AND ParameterId = 'pm2_5'
    GROUP BY TimestampUTC
),
Wind AS
(
    SELECT
        TimestampUTC,
        AVG(Value) AS WindSpeed
    FROM dbo.FactReading
    WHERE SourceId = 'meteo_weather:historical_model:era5'
      AND StationId = '6528506'
      AND ParameterId = 'wind_speed_10m'
    GROUP BY TimestampUTC
),
Matched AS
(
    SELECT
        P.PM25Value,
        W.WindSpeed
    FROM PM25 P
    INNER JOIN Wind W
        ON P.TimestampUTC = W.TimestampUTC
)
SELECT
    COUNT(*) AS MatchedHours,
    AVG(PM25Value) AS AvgPM25,
    AVG(WindSpeed) AS AvgWindSpeed,
    MIN(WindSpeed) AS MinWindSpeed,
    MAX(WindSpeed) AS MaxWindSpeed,
    (
        AVG(PM25Value * WindSpeed)
        - AVG(PM25Value) * AVG(WindSpeed)
    )
    /
    NULLIF(
        STDEV(PM25Value) * STDEV(WindSpeed),
        0
    ) AS PearsonCorrelation
FROM Matched;