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
Humidity AS
(
    SELECT
        TimestampUTC,
        AVG(Value) AS HumidityValue
    FROM dbo.FactReading
    WHERE SourceId = 'meteo_weather:historical_model:era5'
      AND StationId = '6528506'
      AND ParameterId = 'relative_humidity_2m'
    GROUP BY TimestampUTC
),
Matched AS
(
    SELECT
        P.PM25Value,
        H.HumidityValue
    FROM PM25 P
    INNER JOIN Humidity H
        ON P.TimestampUTC = H.TimestampUTC
)
SELECT
    CASE
        WHEN HumidityValue < 40 THEN 'Low: < 40%'
        WHEN HumidityValue < 60 THEN 'Moderate: 40-60%'
        WHEN HumidityValue < 80 THEN 'High: 60-80%'
        ELSE 'Very High: >= 80%'
    END AS HumidityGroup,

    COUNT(*) AS MatchedHours,
    AVG(HumidityValue) AS AvgHumidity,
    AVG(PM25Value) AS AvgPM25,
    MIN(PM25Value) AS MinPM25,
    MAX(PM25Value) AS MaxPM25

FROM Matched
GROUP BY
    CASE
        WHEN HumidityValue < 40 THEN 'Low: < 40%'
        WHEN HumidityValue < 60 THEN 'Moderate: 40-60%'
        WHEN HumidityValue < 80 THEN 'High: 60-80%'
        ELSE 'Very High: >= 80%'
    END
ORDER BY
    CASE
        WHEN MIN(HumidityValue) < 40 THEN 1
        WHEN MIN(HumidityValue) < 60 THEN 2
        WHEN MIN(HumidityValue) < 80 THEN 3
        ELSE 4
    END;