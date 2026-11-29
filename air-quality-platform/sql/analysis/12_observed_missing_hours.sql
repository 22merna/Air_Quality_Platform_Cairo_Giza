
USE AirQuality;
GO

DECLARE @StationId NVARCHAR(50) = '6528506';
DECLARE @StartDate DATETIME2 = '2026-11-21 00:00:00';
DECLARE @EndDate   DATETIME2 = '2026-12-01 00:00:00';

-- Get the actual observation boundaries
WITH ObservationBounds AS
(
    SELECT
        MIN(TimestampUTC) AS FirstObservation,
        MAX(TimestampUTC) AS LastObservation
    FROM dbo.FactReading
    WHERE SourceId = 'openaq:observed:provider_measurement'
      AND StationId = @StationId
      AND ParameterId = 'pm2_5'
      AND TimestampUTC >= @StartDate
      AND TimestampUTC < @EndDate
),

-- Generate hourly timestamps between first and last observation
ExpectedHours AS
(
    SELECT FirstObservation AS ExpectedTimestamp
    FROM ObservationBounds
    WHERE FirstObservation IS NOT NULL

    UNION ALL

    SELECT DATEADD(HOUR, 1, ExpectedTimestamp)
    FROM ExpectedHours
    CROSS JOIN ObservationBounds
    WHERE DATEADD(HOUR, 1, ExpectedTimestamp) <= LastObservation
)

-- Find expected hours with no observation
SELECT
    E.ExpectedTimestamp AS MissingTimestampUTC
FROM ExpectedHours E
LEFT JOIN dbo.FactReading F
    ON F.TimestampUTC = E.ExpectedTimestamp
   AND F.SourceId = 'openaq:observed:provider_measurement'
   AND F.StationId = @StationId
   AND F.ParameterId = 'pm2_5'
WHERE F.TimestampUTC IS NULL
ORDER BY E.ExpectedTimestamp
OPTION (MAXRECURSION 0);
