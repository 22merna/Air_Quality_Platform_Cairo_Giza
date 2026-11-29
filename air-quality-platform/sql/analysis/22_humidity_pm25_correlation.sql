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
    COUNT(*) AS MatchedHours,

    (
        AVG(PM25Value * HumidityValue)
        - AVG(PM25Value) * AVG(HumidityValue)
    )
    /
    NULLIF(
        STDEV(PM25Value) * STDEV(HumidityValue),
        0
    ) AS PearsonCorrelation

FROM Matched;