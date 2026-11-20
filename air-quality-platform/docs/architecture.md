# Architecture
```mermaid
flowchart TD
 A["OpenAQ S3 CSV.gz archive"] --> P["Python batch"]
 B["OpenAQ v3 API"] --> K["Python polling → Kafka"]
 C["Open-Meteo weather and air quality"] --> P
 P --> M["MinIO Bronze"]
 K --> M
 M --> S["Validation and Spark"]
 S --> D["MinIO Silver Delta Lake"]
 S --> Q["MinIO quarantine and quality reports"]
 D --> W["SQL Server Gold star schema"]
 W --> U["Apache Superset"]
 O["Airflow orchestration"] -.-> P
 O -.-> K
 O -.-> S
```
Airflow triggers an internal single-worker runner; the runner serializes Spark/SQL jobs to avoid concurrent Delta writes. Kafka ingestion is asynchronous: a separate process-pending DAG drains late-arriving Bronze envelopes. Kafka is internal only. No cloud costs are assumed; outbound provider usage remains subject to their terms.

This is a local educational deployment, not production HA. Named volumes persist Kafka, MinIO, SQL and PostgreSQL. SQLite stores single-runner checkpoints in a bind-mounted data directory; migrate this to PostgreSQL for multiple runners. The original provider archive file and original API payloads remain in Bronze. SQL Server holds analytical Gold tables/views. No native upstream event streaming is claimed.
