USE AirQuality;
GO

SELECT
    Unit,
    COUNT(*) AS RecordCount,
    MIN(Value) AS MinWindSpeed,
    MAX(Value) AS MaxWindSpeed,
    AVG(Value) AS AvgWindSpeed
FROM dbo.FactReading
WHERE SourceId = 'meteo_weather:historical_model:era5'
  AND StationId = '6528506'
  AND ParameterId = 'wind_speed_10m'
GROUP BY Unit
ORDER BY RecordCount DESC;