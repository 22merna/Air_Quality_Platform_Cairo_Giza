# Cairo & Giza Air Quality Data Platform

An end-to-end **Data Engineering and Analytics platform** for collecting, processing, storing, monitoring, and analyzing air-quality and weather data across Cairo and Giza, Egypt.

The platform combines provider-reported air-quality observations from **OpenAQ** with modeled air-quality and weather data from **Open-Meteo (CAMS / ERA5, depending on the dataset)**. It supports historical batch ingestion and an event-driven observation-ingestion path, then organizes the data through a Bronze–Silver–Gold architecture. The Gold warehouse supports analytics and dashboards in Apache Superset, while a machine-learning calibration workflow compares modeled PM2.5 values with observed station measurements.

> **Important distinction:** OpenAQ records are provider-reported observations. CAMS and ERA5 datasets are modeled/reanalysis data. They are preserved with source and measurement-type metadata and must not be interpreted as interchangeable measurements.

## Project Goals

- Build repeatable historical ingestion workflows for air-quality and weather datasets.
- Support event-driven ingestion of new OpenAQ observations using Kafka.
- Preserve raw source payloads and provenance in an object-storage data lake.
- Validate, normalize, deduplicate, and transform incoming data before warehouse loading.
- Provide a dimensional SQL Server warehouse for analysis.
- Calibrate modeled CAMS PM2.5 estimates against observed OpenAQ measurements and evaluate the calibration.
- Monitor pipeline health and data freshness, with operational notifications through Telegram.
- Publish analytical views and dashboards through Apache Superset.

## Architecture

```mermaid
flowchart TB
    subgraph SOURCES[Data Sources]
        OA[OpenAQ API and Historical Archives\nObserved station measurements]
        CAMS[Open-Meteo CAMS\nModeled air quality]
        WX[Open-Meteo Historical Weather\nERA5 / configured weather data]
    end

    subgraph INGESTION[Ingestion Layer]
        HIST[Historical Batch Ingestion]
        POLL[OpenAQ Poller\nPeriodic API polling]
        KAFKA[Apache Kafka\nTopic: air-quality.raw]
        CONSUMER[Bronze Consumer\nWrite to Bronze before offset commit]
        MODELING[Historical Model Ingestion]
    end

    subgraph LAKE[MinIO Data Lake]
        BRONZE[(Bronze\nRaw source envelopes)]
        SILVER[(Silver\nDelta Lake / validated data)]
        QUALITY[(Quality and Quarantine\nValidation results / rejected data)]
    end

    subgraph PROCESSING[Processing and Warehouse]
        RUNNER[Python Runner + Apache Spark\nValidation, normalization, deduplication]
        GOLD[(SQL Server Gold Warehouse\nFact and dimension tables / SQL views)]
    end

    subgraph ANALYTICS[Machine Learning and Analytics]
        ML[PM2.5 Calibration\nCAMS estimates compared with OpenAQ observations]
        SUP[Apache Superset\nDashboards and exploration]
    end

    subgraph OPERATIONS[Orchestration and Monitoring]
        AIRFLOW[Apache Airflow\nBatch workflows and pipeline monitor]
        MON[Health and Freshness Checks\nRunner, Poller, Consumer, Kafka, MinIO, SQL Server]
        TG[Telegram Bot API\nFailure, stale-data and recovery alerts]
        PG[(PostgreSQL\nAirflow / application metadata)]
    end

    OA --> HIST --> BRONZE
    OA --> POLL --> KAFKA --> CONSUMER --> BRONZE
    CAMS --> MODELING --> BRONZE
    WX --> MODELING
    BRONZE --> RUNNER
    RUNNER --> SILVER
    RUNNER --> QUALITY
    SILVER --> GOLD
    SILVER --> ML
    ML --> GOLD
    GOLD --> SUP
    AIRFLOW -. orchestrates .-> HIST
    AIRFLOW -. orchestrates .-> MODELING
    AIRFLOW -. triggers / coordinates .-> RUNNER
    AIRFLOW --> MON --> TG
    AIRFLOW <--> PG
```

### Main Data Flow

1. **Ingestion:** Historical OpenAQ archives and Open-Meteo datasets are collected through batch workflows. The OpenAQ Poller periodically checks the API for new observations.
2. **Event transport:** New observation events are sent to Kafka (`air-quality.raw`). The Consumer writes each message to MinIO Bronze before committing the Kafka offset, then notifies the Runner that work is available.
3. **Processing:** The Python Runner coordinates processing with Apache Spark. Records are validated, normalized, deduplicated, and separated into accepted and rejected/quality outputs.
4. **Lakehouse layers:** Raw payloads are retained in Bronze; validated and transformed datasets are stored in Silver using Delta Lake. Quality and quarantine outputs retain validation information and rejected records.
5. **Warehouse:** Curated datasets are synchronized to the SQL Server Gold warehouse, which contains fact/dimension structures and analytical views.
6. **Analytics and ML:** Superset reads warehouse data for dashboards. The ML calibration workflow evaluates and adjusts modeled CAMS PM2.5 estimates using paired observed OpenAQ measurements.
7. **Operations:** Airflow coordinates workflows and runs health/freshness checks. Telegram is used for relevant operational alerts.

> The Poller interval controls how often the API is checked; it does **not** guarantee that the upstream provider publishes a new observation every polling cycle.

## Technology Stack

| Area | Technology |
|---|---|
| Programming | Python 3.11 |
| Data sources | OpenAQ API / historical archives, Open-Meteo API |
| Event streaming | Apache Kafka 3.9 |
| Object storage / data lake | MinIO |
| Data processing | Apache Spark 3.5.3 |
| Table format | Delta Lake 3.2.1 |
| Orchestration and monitoring | Apache Airflow 2.10.5 |
| Data warehouse | Microsoft SQL Server 2022 |
| Analytics and dashboards | Apache Superset 4.1.1 |
| Metadata database | PostgreSQL |
| Notifications | Telegram Bot API |
| Infrastructure | Docker Compose |

## Data Sources

### OpenAQ — Observed Air Quality

OpenAQ provides provider-reported station and sensor observations. The project uses it for historical station measurements, API-based observation polling, PM2.5 values, and station/sensor metadata. Each record retains its source identity, timestamp, unit, and station/sensor context where available.

### Open-Meteo — Modeled Air Quality and Weather

The project uses Open-Meteo datasets for modeled air-quality data from CAMS and historical weather data (including the configured ERA5 workflow). A Cairo/Giza 3×3 spatial grid is used for the modeled datasets. Model name, source, grid identity, and timestamps are retained so modeled values are not confused with ground-based observations.

## Medallion Data Architecture

| Layer | Storage | Purpose |
|---|---|---|
| **Bronze** | MinIO | Original source responses and ingestion envelopes, retained for traceability and reprocessing. |
| **Silver** | MinIO + Delta Lake | Validated, normalized, deduplicated, and transformed records. |
| **Gold** | SQL Server | Structured fact/dimension tables and analytical views for reporting and dashboards. |
| **Quality / Quarantine** | MinIO | Quality results and records rejected or isolated by validation rules. |

The processing workflow preserves source and measurement-type metadata and avoids treating missing observations as zero values.

## Machine Learning — CAMS PM2.5 Calibration

The project includes a **model-calibration** workflow that compares modeled CAMS PM2.5 values with observed OpenAQ PM2.5 measurements. The goal is to reduce systematic differences between the modeled estimates and the selected station observations.

An evaluated linear calibration example was:

\[
\text{Calibrated PM2.5} = 15.25825 + 1.57944 \times \text{CAMS PM2.5}
\]

On the previously evaluated dataset, the reported MAE changed from **30.366** before calibration to **22.966** after calibration — approximately a **24.4% reduction** in that evaluation.

These figures describe that evaluation, not a guarantee of performance for every station, date range, or future dataset. This calibration step is **not itself a future-time air-quality forecasting model**; it adjusts modeled estimates based on their evaluated relationship with observed measurements. Observed and calibrated/model-derived values remain distinguishable in the platform.

## Orchestration, Monitoring, and Telegram Alerts

Apache Airflow coordinates historical ingestion, model-data ingestion, processing workflows, and operational monitoring.

The `aq_pipeline_monitor` DAG is configured to run every **5 minutes**. Its monitoring task checks:

- The Runner status endpoint.
- Poller heartbeat freshness (configured maximum age: **300 seconds**).
- Consumer heartbeat and connection status (configured maximum age: **90 seconds**).
- Processing-queue status.
- Network reachability of Kafka, MinIO, and SQL Server.
- Warehouse observation freshness for the monitored OpenAQ station (configured maximum age: **180 minutes**).

### Telegram Notifications

The monitoring DAG integrates with the Telegram Bot API. Depending on the detected condition and configured credentials, notifications can report:

- Stale or missing observed warehouse readings.
- Pipeline task failures that are not already handled by a dedicated freshness alert.
- Recovery after the monitored data becomes fresh again.

The freshness alert state is stored in an Airflow Variable so repeated checks do not continuously send the same stale-data notification. Telegram delivery requires `TELEGRAM_BOT_TOKEN` and `TELEGRAM_CHAT_ID` to be configured locally. **Never commit either value to GitHub.**

## SQL Server Warehouse and Superset Dashboards

The SQL Server `AirQuality` database provides a dimensional warehouse, including the `FactReading` fact table and related dimension tables. Analytical views support reading-level, hourly/daily, freshness, and modeled/forecast-related exploration. Examples of project views include:

- `v_readings`
- `v_daily`
- `v_hourly_observed`
- `v_freshness`
- `v_latest_forecasts`

Apache Superset connects to the analytical warehouse layer and provides dashboards for exploring air-quality and weather patterns, temporal changes, and observed-versus-modeled data. The dashboards are analytical tools; they do not constitute a certified environmental warning service.

## Repository Structure

```text
Air_Quality_Platform_Cairo_Giza/
├── README.md
├── PROJECT_DOCUMENTATION.pdf
└── air-quality-platform/
    ├── aq/                  # Poller, Consumer, Runner, lake, quality, warehouse modules
    ├── config/              # Station and CAMS grid configuration
    ├── dags/                # Airflow pipeline and monitoring DAGs
    ├── scripts/             # Ingestion and bootstrap scripts
    ├── sql/                 # Warehouse schema, analysis and ML-related SQL
    ├── analysis/            # Exploratory analysis
    ├── machine_learning/    # ML calibration / evaluation assets
    ├── docker/              # Docker build and initialization files
    ├── docker-compose.yml
    ├── requirements.txt
    ├── START_HERE.md
    └── VALIDATION.md
```

## Getting Started

### Prerequisites

- Docker Desktop with Docker Compose.
- Git.
- An OpenAQ API key if required by the configured API workflow.

### 1. Clone the repository

```bash
git clone -b historical-pipeline https://github.com/22merna/Air_Quality_Platform_Cairo_Giza.git
cd Air_Quality_Platform_Cairo_Giza/air-quality-platform
```

### 2. Configure environment variables

Create a local environment file from the example:

**Windows PowerShell**

```powershell
Copy-Item .env.example .env
```

**Linux / macOS**

```bash
cp .env.example .env
```

Edit `.env` and provide the credentials and settings required by the services. This includes the local database/service credentials and, when Telegram notifications are enabled, `TELEGRAM_BOT_TOKEN` and `TELEGRAM_CHAT_ID`.

> Do not commit `.env`, API keys, database passwords, Airflow secrets, or Telegram credentials. Use the example file as a template only.

### 3. Review the source configuration

Review `config/stations.json` and `config/cams_grid.json`. Confirm the selected station, sensor, and grid identifiers and understand that source coverage depends on provider availability.

### 4. Start the services

```bash
docker compose up --build -d
```

### 5. Open the local interfaces

| Service | Local address |
|---|---|
| Apache Airflow | [http://localhost:8080](http://localhost:8080) |
| Apache Superset | [http://localhost:8088](http://localhost:8088) |
| MinIO Console | [http://localhost:9001](http://localhost:9001) |
| SQL Server | `localhost:14330` |

Credentials are configured locally through `.env` and should not be published in this README.

For detailed initialization and operational instructions, see [`air-quality-platform/START_HERE.md`](air-quality-platform/START_HERE.md) and [`air-quality-platform/VALIDATION.md`](air-quality-platform/VALIDATION.md). The project report is available in [`PROJECT_DOCUMENTATION.pdf`](PROJECT_DOCUMENTATION.pdf).

## Data Quality and Limitations

- Historical coverage varies by provider, station, sensor, and date range.
- An API polling cycle does not imply a new upstream observation is available.
- Missing observations are not replaced with zero values.
- CAMS/ERA5 modeled data is not equivalent to station observations.
- Model-calibration results depend on the evaluation period, station coverage, and available paired records.
- Data freshness depends on upstream provider updates and the successful completion of ingestion and downstream processing.
- The platform is an educational and engineering project, not a certified environmental monitoring or public-health warning system.

## Author

**Merna Elhagaru**  
Data Engineering | Data Analytics | Machine Learning  
GitHub: [@22merna](https://github.com/22merna)
