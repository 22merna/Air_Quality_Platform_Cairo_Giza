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
Temperature AS
(
    SELECT
        TimestampUTC,
        AVG(Value) AS TemperatureValue
    FROM dbo.FactReading
    WHERE SourceId = 'meteo_weather:historical_model:era5'
      AND StationId = '6528506'
      AND ParameterId = 'temperature_2m'
      AND Unit IN ('C', '°C')
    GROUP BY TimestampUTC
),
Matched AS
(
    SELECT
        P.PM25Value,
        T.TemperatureValue
    FROM PM25 P
    INNER JOIN Temperature T
        ON P.TimestampUTC = T.TimestampUTC
)
SELECT
    COUNT(*) AS MatchedHours,
    AVG(PM25Value) AS AvgPM25,
    AVG(TemperatureValue) AS AvgTemperature,
    (
        AVG(PM25Value * TemperatureValue)
        - AVG(PM25Value) * AVG(TemperatureValue)
    )
    /
    NULLIF(
        STDEV(PM25Value) * STDEV(TemperatureValue),
        0
    ) AS PearsonCorrelation
FROM Matched;