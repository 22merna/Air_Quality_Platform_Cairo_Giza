# Start here — Cairo & Giza Air Quality Platform

This project follows your team's Cairo/Giza architecture using OpenAQ and Open-Meteo. It replaces the earlier four-European-city development plan.

## 1. Extract and open the project
Extract the ZIP into a new folder so you keep your existing work. Open the extracted `air-quality-platform` folder in VS Code.

Install and start Docker Desktop with WSL2 and Linux containers. A machine with 16 GB RAM or more is recommended; allow approximately 10–12 GB for Docker and 15–25 GB of initial disk space. Actual usage depends on downloaded images and data.

## 2. Generate local settings
In the VS Code PowerShell terminal, inside the project folder, run:
```powershell
python scripts/setup.py
```
This creates `.env` with randomly generated local passwords. Open `.env` and enter your key after `OPENAQ_API_KEY=`. Never share your key or commit `.env` to Git.

Python 3.14 on your laptop can run this setup script. The processing services use Python 3.11 inside Docker for Spark compatibility.

## 3. Start the services
```powershell
.\Start.ps1
```
If PowerShell blocks the script, run its commands directly:
```powershell
python scripts/setup.py
docker compose up --build -d
```
The first startup downloads images and dependencies. Check progress:
```powershell
docker compose ps
docker compose logs --tail 80 bootstrap
```

## 4. Configure verified stations
Use the location and sensor IDs from your teammate's investigation. If those IDs are not available, run:
```powershell
docker compose exec runner python -m aq.jobs discover
```
Open `data/discovery.json` to inspect locations, sensors, and first/last available readings.

Edit `config/stations.json` using the structure in `config/stations.example.json`, replacing placeholders with verified numeric IDs. A station role must be `live` or `historical`. An empty `sensor_ids` list selects all returned sensors; provide explicit IDs to restrict the selection.

Do not use the example ID `0`. Do not assume Walkthru Earth Main is currently active based only on its name or a previous report: verify recent event timestamps and new readings across several update cycles.

After saving the configuration:
```powershell
docker compose run --rm bootstrap
```
This activates scheduled DAGs when the API key and stations are configured. Empty station configuration intentionally leaves data pipelines paused.

## 5. Open the interfaces
| Service | Address | Login |
|---|---|---|
| Airflow | http://localhost:8080 | admin; password from AIRFLOW_ADMIN_PASSWORD in .env |
| Superset | http://localhost:8088 | admin; password from SUPERSET_ADMIN_PASSWORD in .env |
| MinIO | http://localhost:9001 | MINIO_ROOT_USER and MINIO_ROOT_PASSWORD from .env |

The provisioned Superset dashboard is named **Cairo Air Quality**.

## 6. Verify the complete data flow
1. Metadata contains genuine station IDs, coordinates, and sensors.
2. Bronze contains original archive CSV.gz files and REST responses. Document missing archives honestly.
3. The Kafka consumer saves newly collected observations into Bronze.
4. Silver contains actual Delta tables, including transaction logs.
5. SQL Server contains FactReading and dimension tables.
6. QualityRun and the quarantine/quality buckets show validation results.
7. Superset charts show real data with source and period labels.

The dashboard may initially be empty. No hidden synthetic production dataset is supplied.

## 7. Run transformation tests
```powershell
python -m unittest discover -s tests -v
```
The tests use explicitly synthetic fixtures, separate from genuine project data.

After real data has loaded and pending Bronze processing has drained, run the integration smoke check:
```powershell
docker compose exec runner python scripts/smoke_check.py
```
It requires genuine records and compares Silver unique keys and raw warehouse fact counts. A passing unit-test suite does not replace this check.

## 8. Measure performance after ingestion
```powershell
docker compose exec runner python scripts/benchmark_delta.py
```
Record actual results in `docs/performance.md`. Do not claim an improvement before measuring it. Read the experiment limitations in that file.

## 9. Save your code with Git
From the extracted project folder:
```powershell
git init
git branch -M main
git add .
git commit -m "Add air quality platform implementation"
```
If Git requests your identity, configure your own name and email first. The supplied .gitignore excludes .env, local data, and virtual environments. Never copy credentials into tracked files.

## Important scope and verification limits
- The code package was built with transformation tests, syntax checks, and YAML parsing. Docker integration and actual station access still require verification on your computer.
- Historical stations may not cover the requested 2024–2026 period. No missing history is fabricated.
- Actual volume is not guaranteed to exceed one million rows. Measure available history and continuous ingestion; expand verified stations if required by your instructor.
- OpenAQ contains provider-reported sensor measurements; Open-Meteo provides modeled estimates/forecasts. Keep them distinguishable.
- API polling is not native upstream event streaming. Kafka transports collected events downstream; Delta Lake supplies the lakehouse capability.
- Telegram delivery requires valid settings and an authorized test. No actual alerts were sent during package creation.

Read `README.md`, `VALIDATION.md`, `docs/runbook.md`, and `docs/requirements_matrix.md` for details.
