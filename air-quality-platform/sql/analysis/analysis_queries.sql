USE AirQuality;
GO

/* =========================================================
   Air Quality Platform - Analysis & Validation Queries
   Database: AirQuality
   Purpose: Read-only inspection and analytical queries
   ========================================================= */


/* 1. List all database tables and views */

SELECT
    TABLE_SCHEMA,
    TABLE_NAME,
    TABLE_TYPE
FROM INFORMATION_SCHEMA.TABLES
ORDER BY TABLE_TYPE, TABLE_NAME;
GO


/* 2. Inspect columns of important analytical views */

SELECT
    TABLE_NAME,
    COLUMN_NAME,
    DATA_TYPE
FROM INFORMATION_SCHEMA.COLUMNS
WHERE TABLE_NAME IN (
    'v_daily',
    'v_hourly_observed',
    'v_observed_weather',
    'v_latest_forecasts',
    'v_quality_summary',
    'v_freshness'
)
ORDER BY TABLE_NAME, ORDINAL_POSITION;
GO


/* 3. Air quality and weather data coverage by parameter */

SELECT
    ParameterId,
    Unit,
    Kind,
    DataSource,
    MIN(CalendarDate) AS FirstDate,
    MAX(CalendarDate) AS LastDate,
    SUM(ReadingCount) AS TotalReadings,
    COUNT(*) AS DailyRecords
FROM dbo.v_daily
WHERE StationId IS NOT NULL
GROUP BY ParameterId, Unit, Kind, DataSource
ORDER BY ParameterId, Kind, DataSource;
GO


/* 4. Observed air quality coverage by station and pollutant */

SELECT
    StationName,
    StationId,
    ParameterId,
    Unit,
    MIN(CalendarDate) AS FirstDate,
    MAX(CalendarDate) AS LastDate,
    SUM(ReadingCount) AS TotalReadings
FROM dbo.v_daily
WHERE StationId IS NOT NULL
  AND Kind = 'observed'
GROUP BY StationName, StationId, ParameterId, Unit
ORDER BY StationName, ParameterId;
GO


/* 5. PM2.5 and weather joined-hour coverage */

SELECT
    StationName,
    ParameterId,
    COUNT(*) AS JoinedHours,
    MIN(HourUTC) AS FirstHour,
    MAX(HourUTC) AS LastHour,
    COUNT(TemperatureC) AS TemperatureHours,
    COUNT(HumidityPct) AS HumidityHours,
    COUNT(WindKmh) AS WindHours
FROM dbo.v_observed_weather
GROUP BY StationName, ParameterId
ORDER BY StationName, ParameterId;
GO
