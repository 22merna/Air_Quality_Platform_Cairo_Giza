# Warehouse ERD
```mermaid
erDiagram
 DimStation ||--o{ FactReading : station
 DimParameter ||--o{ FactReading : pollutant
 DimSource ||--o{ FactReading : origin
 DimDate ||--o{ FactReading : date
 DimTime ||--o{ FactReading : hour
 DimStation {
  string StationId PK
  string Name
  float Latitude
  float Longitude
  string Role
 }
 DimParameter {
  string ParameterId PK
 }
 DimSource {
  string SourceId PK
  string Family
  string Kind
  string Model
 }
 DimDate {
  int DateKey PK
  date CalendarDate
 }
 DimTime {
  int TimeKey PK
 }
 FactReading {
  string RecordKey PK
  string StationId FK
  string ParameterId FK
  string SourceId FK
  int DateKey FK
  int TimeKey FK
  string SensorId
  datetime TimestampUTC
  float Value
  string Unit
  int IntervalSeconds
  string SnapshotId
  string BronzeKey
 }
```
Fact grain: source family, station, sensor, variable, unit, UTC timestamp/period end, interval, dataset kind, snapshot. A source/model dimension separates forecasts, historical modeled values and actual measurements. No sensor surrogate is fabricated; SensorId is a degenerate fact attribute validated through metadata at ingestion.
