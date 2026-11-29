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
        AVG(Value) AS WindDirection
    FROM dbo.FactReading
    WHERE SourceId = 'meteo_weather:historical_model:era5'
      AND StationId = '6528506'
      AND ParameterId = 'wind_direction_10m'
    GROUP BY TimestampUTC
),
Matched AS
(
    SELECT
        P.PM25Value,
        W.WindDirection,
        CASE
            WHEN W.WindDirection >= 337.5 OR W.WindDirection < 22.5 THEN 'North'
            WHEN W.WindDirection < 67.5 THEN 'Northeast'
            WHEN W.WindDirection < 112.5 THEN 'East'
            WHEN W.WindDirection < 157.5 THEN 'Southeast'
            WHEN W.WindDirection < 202.5 THEN 'South'
            WHEN W.WindDirection < 247.5 THEN 'Southwest'
            WHEN W.WindDirection < 292.5 THEN 'West'
            ELSE 'Northwest'
        END AS WindDirectionGroup
    FROM PM25 P
    INNER JOIN Wind W
        ON P.TimestampUTC = W.TimestampUTC
)
SELECT
    WindDirectionGroup,
    COUNT(*) AS MatchedHours,
    AVG(PM25Value) AS AvgPM25,
    AVG(WindDirection) AS AvgWindDirection,
    MIN(PM25Value) AS MinPM25,
    MAX(PM25Value) AS MaxPM25
FROM Matched
GROUP BY WindDirectionGroup
ORDER BY
    CASE WindDirectionGroup
        WHEN 'North' THEN 1
        WHEN 'Northeast' THEN 2
        WHEN 'East' THEN 3
        WHEN 'Southeast' THEN 4
        WHEN 'South' THEN 5
        WHEN 'Southwest' THEN 6
        WHEN 'West' THEN 7
        WHEN 'Northwest' THEN 8
    END;