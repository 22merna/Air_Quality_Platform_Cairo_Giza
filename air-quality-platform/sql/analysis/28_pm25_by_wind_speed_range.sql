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
      AND Unit = 'km/h'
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
    CASE
        WHEN WindSpeed < 5 THEN 'Low: < 5 km/h'
        WHEN WindSpeed < 10 THEN 'Moderate: 5-10 km/h'
        WHEN WindSpeed < 15 THEN 'High: 10-15 km/h'
        ELSE 'Very High: >= 15 km/h'
    END AS WindSpeedGroup,

    COUNT(*) AS MatchedHours,
    AVG(WindSpeed) AS AvgWindSpeed,
    AVG(PM25Value) AS AvgPM25,
    MIN(PM25Value) AS MinPM25,
    MAX(PM25Value) AS MaxPM25

FROM Matched
GROUP BY
    CASE
        WHEN WindSpeed < 5 THEN 'Low: < 5 km/h'
        WHEN WindSpeed < 10 THEN 'Moderate: 5-10 km/h'
        WHEN WindSpeed < 15 THEN 'High: 10-15 km/h'
        ELSE 'Very High: >= 15 km/h'
    END
ORDER BY
    CASE
        WHEN MIN(WindSpeed) < 5 THEN 1
        WHEN MIN(WindSpeed) < 10 THEN 2
        WHEN MIN(WindSpeed) < 15 THEN 3
        ELSE 4
    END;