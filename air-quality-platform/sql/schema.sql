IF OBJECT_ID('dbo.DimStation') IS NULL CREATE TABLE dbo.DimStation(
 StationId NVARCHAR(50) PRIMARY KEY,Name NVARCHAR(200) NOT NULL,Latitude FLOAT,Longitude FLOAT,
 Timezone NVARCHAR(80),Role NVARCHAR(30));
IF OBJECT_ID('dbo.DimParameter') IS NULL CREATE TABLE dbo.DimParameter(ParameterId NVARCHAR(60) PRIMARY KEY);
IF OBJECT_ID('dbo.DimSource') IS NULL CREATE TABLE dbo.DimSource(
 SourceId NVARCHAR(200) PRIMARY KEY,Family NVARCHAR(50),Kind NVARCHAR(40),Model NVARCHAR(80));
IF OBJECT_ID('dbo.DimDate') IS NULL CREATE TABLE dbo.DimDate(DateKey INT PRIMARY KEY,CalendarDate DATE NOT NULL);
IF OBJECT_ID('dbo.DimTime') IS NULL BEGIN
 CREATE TABLE dbo.DimTime(TimeKey INT PRIMARY KEY CHECK(TimeKey BETWEEN 0 AND 23));
 DECLARE @h INT=0; WHILE @h<24 BEGIN INSERT dbo.DimTime VALUES(@h); SET @h=@h+1; END;
END;
IF OBJECT_ID('dbo.FactReading') IS NULL BEGIN
 CREATE TABLE dbo.FactReading(
 RecordKey CHAR(64) PRIMARY KEY,
 StationId NVARCHAR(50) NOT NULL REFERENCES dbo.DimStation(StationId),
 SensorId NVARCHAR(50) NOT NULL,
 ParameterId NVARCHAR(60) NOT NULL REFERENCES dbo.DimParameter(ParameterId),
 SourceId NVARCHAR(200) NOT NULL REFERENCES dbo.DimSource(SourceId),
 DateKey INT NOT NULL REFERENCES dbo.DimDate(DateKey),
 TimeKey INT NOT NULL REFERENCES dbo.DimTime(TimeKey),
 TimestampUTC DATETIME2 NOT NULL,Value FLOAT NOT NULL,Unit NVARCHAR(30) NOT NULL,
 IntervalSeconds BIGINT NOT NULL CHECK(IntervalSeconds>=0),SnapshotId NVARCHAR(120) NOT NULL,
 RetrievedAtUTC DATETIME2 NOT NULL,BronzeKey NVARCHAR(1000));
 CREATE INDEX IX_Reading_Station_Time ON dbo.FactReading(StationId,TimestampUTC)
 INCLUDE(ParameterId,Value,SourceId,Unit);
 CREATE INDEX IX_Reading_Date ON dbo.FactReading(DateKey,ParameterId);
END;
IF OBJECT_ID('dbo.QualityRun') IS NULL CREATE TABLE dbo.QualityRun(
 RunId BIGINT IDENTITY PRIMARY KEY,BronzeKey NVARCHAR(1000),CheckedAtUTC DATETIME2,
 RowsRead INT,RowsValid INT,RowsRejected INT,ErrorRate FLOAT,ContractError BIT);
GO
CREATE OR ALTER VIEW dbo.v_readings AS
 SELECT f.*,st.Name StationName,st.Role,src.Family,src.Kind,src.Model
 FROM dbo.FactReading f JOIN dbo.DimStation st ON st.StationId=f.StationId
 JOIN dbo.DimSource src ON src.SourceId=f.SourceId
 WHERE NOT (f.BronzeKey LIKE 'openaq_archive/%' AND EXISTS (
 SELECT 1 FROM dbo.FactReading a WHERE a.StationId=f.StationId AND a.SensorId=f.SensorId
 AND a.ParameterId=f.ParameterId AND a.TimestampUTC=f.TimestampUTC AND a.Unit=f.Unit
 AND a.BronzeKey LIKE 'openaq_api/%'));
GO
CREATE OR ALTER VIEW dbo.v_daily AS
 SELECT StationName,StationId,SensorId,ParameterId,Unit,Family,Kind,Model,
 CAST(TimestampUTC AS DATE) CalendarDate,
 AVG(Value) MeanValue,MIN(Value) MinValue,MAX(Value) MaxValue,
 COUNT(*) ReadingCount,COUNT(DISTINCT DATEPART(HOUR,TimestampUTC)) ObservedHours
 FROM dbo.v_readings WHERE Kind<>'forecast'
 GROUP BY StationName,StationId,SensorId,ParameterId,Unit,Family,Kind,Model,CAST(TimestampUTC AS DATE);
GO
CREATE OR ALTER VIEW dbo.v_latest_forecasts AS
 SELECT * FROM (
 SELECT r.*,ROW_NUMBER() OVER(PARTITION BY StationId,ParameterId,TimestampUTC,SourceId,Unit
 ORDER BY RetrievedAtUTC DESC,SnapshotId DESC) rn FROM dbo.v_readings r WHERE Kind='forecast'
 ) x WHERE rn=1;
GO
CREATE OR ALTER VIEW dbo.v_hourly_observed AS
 SELECT StationId,SensorId,ParameterId,Unit,IntervalSeconds,
 DATEADD(HOUR,DATEDIFF(HOUR,0,CASE WHEN IntervalSeconds>0 THEN DATEADD(SECOND,-1,TimestampUTC) ELSE TimestampUTC END),0) HourUTC,
 AVG(Value) ObservedValue,COUNT(*) SampleCount
 FROM dbo.v_readings WHERE Kind='observed'
 GROUP BY StationId,SensorId,ParameterId,Unit,IntervalSeconds,DATEADD(HOUR,DATEDIFF(HOUR,0,CASE WHEN IntervalSeconds>0 THEN DATEADD(SECOND,-1,TimestampUTC) ELSE TimestampUTC END),0);
GO
CREATE OR ALTER VIEW dbo.v_observed_weather AS
 WITH w AS (
 SELECT StationId,TimestampUTC,
 MAX(CASE WHEN ParameterId='temperature_2m' THEN Value END) TemperatureC,
 MAX(CASE WHEN ParameterId='relative_humidity_2m' THEN Value END) HumidityPct,
 MAX(CASE WHEN ParameterId='wind_speed_10m' THEN Value END) WindKmh
 FROM dbo.v_readings WHERE Family='meteo_weather' AND Kind='historical_model'
 GROUP BY StationId,TimestampUTC)
 SELECT st.Name StationName,o.*,w.TemperatureC,w.HumidityPct,w.WindKmh
 FROM dbo.v_hourly_observed o JOIN dbo.DimStation st ON st.StationId=o.StationId
 LEFT JOIN w ON o.StationId=w.StationId AND o.HourUTC=w.TimestampUTC;
GO
CREATE OR ALTER VIEW dbo.v_freshness AS
 SELECT st.StationId,st.Name,st.Role,MAX(r.TimestampUTC) LatestObservationUTC,
 DATEDIFF(MINUTE,MAX(r.TimestampUTC),SYSUTCDATETIME())/60.0 AgeHours
 FROM dbo.DimStation st LEFT JOIN dbo.v_readings r ON r.StationId=st.StationId AND r.Kind='observed'
 GROUP BY st.StationId,st.Name,st.Role;
GO
