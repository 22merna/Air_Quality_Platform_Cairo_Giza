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
)
SELECT
    COUNT(*) AS MatchedHours,
    AVG(PM25Value) AS AvgPM25,
    AVG(HumidityValue) AS AvgHumidity,
    MIN(HumidityValue) AS MinHumidity,
    MAX(HumidityValue) AS MaxHumidity,
    CORR = NULL
FROM PM25 P
INNER JOIN Humidity H
    ON P.TimestampUTC = H.TimestampUTC;