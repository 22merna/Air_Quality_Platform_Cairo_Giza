# Cairo & Giza Air Quality Data Platform

An end-to-end Data Engineering platform for collecting, processing, storing, monitoring, and analyzing air-quality and weather data across Cairo and Giza, Egypt.

The platform combines provider-reported air-quality observations from **OpenAQ** with historical modeled weather and air-quality data from **Open-Meteo CAMS**. It supports historical ingestion and an event-driven near-real-time ingestion workflow, with automated **Telegram alerts** when the pipeline needs attention.

The project is designed to preserve source identity, measurement units, timestamps, station and sensor metadata, and the distinction between observed measurements and modeled data.

## Project Objectives

The platform addresses the following questions:

1. How does observed PM2.5 pollution change over time across monitored locations?
2. How can historical observations be combined with modeled weather variables for analytical exploration?
3. How can incoming observations be ingested and processed through an event-driven pipeline?
4. How can data freshness, pipeline health, and processing failures be monitored and reported?
5. How can analytical datasets support comparisons between observed and modeled air-quality patterns?

The platform does not make unsupported health or safety claims. Dashboards and analyses retain data provenance, freshness information, and coverage limitations.

## Architecture

```mermaid
flowchart TD
    A[OpenAQ API and Historical Archives] --> B[Historical Ingestion]
    C[OpenAQ API Polling] --> D[Kafka]
    D --> E[Bronze Consumer]
    B --> F[MinIO Bronze]
    E --> F
    G[Open-Meteo CAMS Grid] --> H[Historical Model Ingestion]
    H --> F
    F --> I[Validation and Transformation]
    I --> J[MinIO Silver - Delta Lake]
    J --> K[SQL Server Warehouse - Gold]
    K --> L[Superset Dashboards]
    M[Apache Airflow] --> B
    M --> H
    M --> I
    M --> N[Pipeline Health Monitoring]
    N --> O[Service Health, Ingestion Freshness, Warehouse Freshness]
    O --> P[Telegram Alerts]
    Q[Runner infra.alert] --> P
    R[Forecast DAG failure alerts] --> P
```

## Technology Stack

| Area                      | Technologies                              |
| ------------------------- | ----------------------------------------- |
| Programming               | Python 3.11                               |
| Data Ingestion            | OpenAQ API, Open-Meteo API                |
| Streaming                 | Apache Kafka 3.9                          |
| Data Lake                 | MinIO                                     |
| Data Processing           | Apache Spark 3.5.3, Delta Lake 3.2.1      |
| Orchestration             | Apache Airflow 2.10.5                     |
| Data Warehouse            | Microsoft SQL Server 2022                 |
| Analytics & Visualization | Apache Superset 4.1.1                     |
| Metadata Database         | PostgreSQL                                |
| Alerting                  | Telegram Bot                              |
| Data Quality              | Validation and quality-checking workflows |
| Infrastructure            | Docker Compose                            |

## Data Sources

### 1. OpenAQ

OpenAQ provides provider-reported air-quality observations.

The platform uses OpenAQ for:

- Historical station measurements.
- API-based observation polling.
- Station and sensor metadata.
- PM2.5 observations and associated measurement metadata.

Observed measurements are kept distinct from modeled datasets.

### 2. Open-Meteo CAMS

Historical modeled air-quality data is collected using the CAMS global model through Open-Meteo.

The project includes a Cairo/Giza 3×3 spatial grid configuration.

Modeled data is stored with its source and model identity so that it is not confused with provider-reported station observations.

## Data Engineering Pipeline

### Historical Ingestion

- Retrieves historical source data.
- Stores raw source responses in the Bronze layer.
- Tracks ingestion progress and checkpoints.
- Supports bounded processing jobs.
- Preserves source and retrieval metadata.

### Near-Real-Time Ingestion

The event-driven ingestion workflow uses:

1. A polling service to retrieve new observations.
2. Kafka to transport incoming events.
3. A durable consumer to write raw messages to Bronze storage.
4. Processing notifications to trigger downstream work.
5. A processing queue to manage pending jobs.

This separates ingestion from downstream processing and helps avoid losing messages when processing is delayed.

### Data Lake: Medallion Architecture

| Layer  | Purpose                                               |
| ------ | ----------------------------------------------------- |
| Bronze | Raw source data and ingestion envelopes               |
| Silver | Validated, normalized, and transformed Delta datasets |
| Gold   | SQL Server warehouse tables and analytical views      |

The processing workflow includes validation, normalization, duplicate handling, quality checks, and warehouse synchronization.

## Orchestration and Monitoring

Apache Airflow coordinates the platform's scheduled and operational workflows.

The project includes workflows for:

- Historical ingestion and backfill.
- Historical modeled-data ingestion.
- Near-real-time processing.
- Pending-processing management.
- Pipeline health monitoring.

### Monitor DAG

The Monitor DAG (`aq_pipeline_monitor`) runs **every 5 minutes** and checks three things:

| Check               | Question it answers                |
| ------------------- | ---------------------------------- |
| Service Health      | Are the services up?               |
| Ingestion Freshness | Is new data still arriving?        |
| Warehouse Freshness | Is SQL Server up to date?          |

### Telegram Alerts

When something needs attention, the platform sends an alert to Telegram:

- The runner calls `infra.alert()` when the live path needs attention.
- The Monitor DAG checks service health and data freshness every 5 minutes and alerts when a check fails.
- The Forecast DAG sends an alert on failure.
- The Telegram bot token is kept in `.env` only and must never be committed to the repository.

## Data Warehouse and Analytics

The SQL Server warehouse provides structured datasets for analytical queries and dashboards.

The SQL layer includes:

- Fact and dimension modeling.
- Observed air-quality measurements.
- Modeled air-quality and weather datasets.
- Analytical views.
- Data-quality and freshness information.

The analysis SQL scripts explore:

- PM2.5 distributions and extreme readings.
- Hourly, daily, and monthly pollution patterns.
- Observed-versus-modeled comparisons.
- Forecast accuracy and lead-time behavior.
- Relationships between PM2.5 and weather variables such as temperature, humidity, and wind.

These analyses are exploratory and do not establish causation.

## Repository Structure

```
.
├── aq/
│   ├── consumer.py
│   ├── core.py
│   ├── grid.py
│   ├── infra.py
│   ├── ingest.py
│   ├── jobs.py
│   ├── lake.py
│   ├── normalizers.py
│   ├── poller.py
│   ├── quality.py
│   ├── service.py
│   └── warehouse.py
├── config/
│   ├── stations.json
│   └── cams_grid.json
├── dags/
│   ├── air_quality.py
│   └── aq_pipeline_monitor.py
├── scripts/
│   ├── import_cams.py
│   ├── ingest_openmeteo_cams_historical.py
│   └── ...
├── sql/
│   ├── analysis/
│   ├── machine_learning/
│   ├── schema.sql
│   └── migration_grid_model.sql
├── analysis/
├── machine_learning/
├── docker-compose.yml
├── requirements.txt
├── START_HERE.md
└── VALIDATION.md
```

## Getting Started

### Prerequisites

- Docker Desktop with Docker Compose.
- Git.
- An OpenAQ API key, where required by the configured API workflow.
- A Telegram bot token and chat ID, if you want alerts enabled.

### 1. Clone the repository

```
git clone -b historical-pipeline https://github.com/22merna/Air_Quality_Platform_Cairo_Giza.git
cd Air_Quality_Platform_Cairo_Giza
```

### 2. Configure environment variables

Create a local environment file from the example:

```
cp .env.example .env
```

On Windows PowerShell:

```
Copy-Item .env.example .env
```

Edit `.env` and provide the required credentials and configuration values, including the Telegram bot token for alerts. Never commit `.env` or publish real API keys, passwords, bot tokens, or secret keys.

### 3. Review source configuration

Review the station configuration in `config/stations.json` and the modeled spatial grid in `config/cams_grid.json`.

Use verified source location and sensor identifiers. Data availability depends on the selected source locations and their coverage.

### 4. Start the services

```
docker compose up --build -d
```

### 5. Access the services

| Service       | Local address                                  |
| ------------- | ---------------------------------------------- |
| Airflow       | [http://localhost:8080](http://localhost:8080) |
| Superset      | [http://localhost:8088](http://localhost:8088) |
| MinIO Console | [http://localhost:9001](http://localhost:9001) |
| SQL Server    | localhost:14330                                |

Service credentials are configured locally through `.env`.

For detailed setup, initialization, and operational instructions, read `START_HERE.md` and the project validation documentation.

## Validation

The repository includes validation and operational checks. Refer to `VALIDATION.md` for the checks and evidence recorded for the project.

A successful code-level check does not by itself guarantee that every external API, Docker service, or deployment environment is available. Full deployment validation should be performed on the target machine with valid credentials and accessible data sources.

## Data Limitations

- Historical coverage varies by station, sensor, and source availability.
- Missing observations are not treated as zero measurements.
- Modeled data is not equivalent to ground-based observations.
- Historical model retrieval and observed measurement timestamps have different meanings.
- Data freshness depends on the availability and update frequency of upstream providers.

## Project Scope

This is an educational and engineering project demonstrating an end-to-end data platform, including historical ingestion, event-driven data ingestion, lakehouse processing, warehouse modeling, orchestration, monitoring with Telegram alerting, and analytical SQL workflows.

It is not a certified environmental monitoring or public-health warning system.

## Author

**Merna Elhagaru**

Data Engineering | Data Analytics | Machine Learning

GitHub: [22merna](https://github.com/22merna)
