# Cairo & Giza Air Quality Data Platform

An educational end-to-end implementation combining **actual provider-reported OpenAQ measurements**, OpenAQ archived CSV.gz files, and **modeled Open-Meteo weather / air quality**. It preserves source identity, timestamp meaning, units and forecast retrieval versions.

## Business questions
1. How does observed PM2.5 vary over time at each verified station, accounting for missing coverage?
2. Which hours show higher observed pollution within the same station/sensor/unit and overlapping periods?
3. How do observed pollution patterns co-vary with co-located historical modeled weather?
4. Are purported near-real-time stations actually delivering recent observations?

The dashboard avoids an unsupported 'air is safe now' label. It shows source, freshness, and missing data. No causal or clinical claims.

## Start
Read **START_HERE.md** first.
```
python scripts/setup.py
# Add OpenAQ key to .env and verified locations to config/stations.json.
docker compose up --build -d
```
If IDs are unknown, start without stations and run discovery as described in docs/runbook.md. Bootstrap activates DAGs only when initial source configuration exists. This one-time configuration is necessary; there are no invented station IDs or embedded keys.

Ports: Airflow 8080, Superset 8088, MinIO console 9001, SQL Server 1433. Bindings are localhost only. SQL DB `AirQuality`. Service-to-service names use the Docker network. API and Kafka are internal only.

## Stack
Python 3.11 (container), Spark 3.5.3 + Delta 3.2.1, MinIO Bronze/Silver, Kafka 3.9, Airflow 2.10.5, Great Expectations 0.18, SQL Server 2022 Developer Gold, Superset 4.1.1, PostgreSQL metadata. Baseline pins are compatibility choices, not latest-version claims. Source and Docker integration validation is required on the target machine.

## Flow
S3 files / API responses → MinIO Bronze → validation + Spark Delta MERGE → SQL transactional MERGE → Superset views/charts. OpenAQ API polling → Kafka → durable Bronze consumer. Airflow orchestrates bounded jobs and retries. A separate pending-processing DAG handles asynchronous consumer arrivals.

## Historical scope
Requested window: 2024-01-01 through 2026-11-17, inclusive. The pipeline caps future/incomplete UTC days. The window is a request, not a guarantee of station coverage. Existing historical 2023-only stations contribute no records to this window. OpenAQ S3 archival delay and retroactive changes are tracked through repeated listing/ETags. Historical modeled datasets and station measurements remain distinct.

## Tests and evidence
```
python -m unittest discover -s tests -v
python -m compileall -q aq dags scripts
```
See VALIDATION.md for checks actually executed in the build environment. No Docker daemon or real OpenAQ credentials were available during package creation. Do not treat passing unit tests as proof of working deployment or source availability.

## Structure
- aq/: source adapters, contracts, validation, lake, warehouse, job API, Kafka consumer
- config/: verified station selection and lineage catalog
- dags/: scheduled backfill, live polling, models, API fallback and pending processing
- sql/: star schema, foreign keys, indexes and analytical views
- scripts/: setup, initialization, dashboard/DAG bootstrap, performance measurements
- docker/: service images and configs
- tests/: synthetic contract/transform fixtures, no production synthetic data
- docs/: architecture, ERD, runbook, source references, project acceptance, presentation

## Git workflow
Initialize your repository, commit code without .env/data, and use feature branches:
`feature/source-ingestion`, `feature/lakehouse`, `feature/warehouse`, `feature/dashboard`.
CI runs transformations, syntax checks and Compose validation. Actual multi-service smoke checks are a separate acceptance step.

## Documentation
- docs/architecture.md / docs/erd.md
- docs/data_dictionary.md / config/catalog.json
- docs/requirements_matrix.md
- docs/design_decisions.md / docs/sources.md
- docs/runbook.md / docs/performance.md / docs/demo.md
