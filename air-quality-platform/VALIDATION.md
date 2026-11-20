# Validation actually executed

- 19 standard-library unit tests passed (synthetic fixtures explicitly confined to tests).
- Python syntax compilation passed for aq/, dags/, scripts/, docker/.
- Compose YAML parsed; all 12 service dependency targets and build Dockerfile paths exist.
- Config JSON files parsed.
- Setup script checked in a temporary copy: generates non-empty secrets, a Fernet key, leaves OpenAQ key blank, and preserves an existing .env.

## Not executed in this environment
- Docker Compose build/config command or container integration: Docker binary/daemon unavailable.
- Real OpenAQ requests, station verification, S3 retrieval or repeated fresh readings: no API key or verified station IDs supplied.
- Runtime Spark/Delta, Great Expectations, SQL Server MERGE, Airflow DAG execution, Superset API provisioning/rendering, Telegram delivery.
- Real-data performance benchmark, row-count reconciliation, restart/recovery acceptance.

These limitations matter: this package is an implementation with tested transformation logic, not a certified deployed platform. No bundled synthetic production dataset, fabricated station IDs, invented row counts, benchmark gains or claimed real alerts.

## Target-machine acceptance
1. Run `docker compose config --quiet`, start stack, inspect service/init logs.
2. Configure verified stations, activate bootstrap, confirm genuine archive + REST data are ingested.
3. Run `docker compose exec runner python scripts/smoke_check.py` after pending Bronze objects drain. It requires actual records and reconciles Delta keys with warehouse raw fact count.
4. Replay the same collection/process jobs; reconcile counts and inspect forecast snapshot semantics.
5. Confirm charts render and no modeled data is mislabeled as sensor observations.
6. Confirm freshness over several provider update cycles and a controlled alert test.
7. Run benchmark, record actual measurements and explain limitations.
