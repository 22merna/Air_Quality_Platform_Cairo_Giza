# Runbook
## One-time station discovery
Add OPENAQ_API_KEY to .env. Start stack. Run:
```
docker compose exec runner python -m aq.jobs discover
docker compose cp runner:/data/discovery.json ./data/discovery.json
```
The file lists candidates in the Cairo/Giza bbox plus sensors and first/last readings. Check location name, coordinates, provider, license, sensor unit and timestamp. Do not classify Walkthru Earth Main as live solely from its name or a chat report. Observe fresh readings arriving over multiple cycles.
Fill config/stations.json using verified IDs. role is `live` or `historical`; sensor_ids can restrict approved sensors; archive controls S3 ingestion. An empty sensor_ids selects all returned sensors. Changes to IDs must be reviewed; never paste API keys into stations.json.
```
docker compose run --rm bootstrap
```
This provisions dashboard and activates configured DAGs. API history fallback remains manual-trigger-only to avoid duplicate heavy downloads; choose it if archives are absent.

## Normal operation
Airflow starts scheduled runs automatically after bootstrap. Backfill is capped per run, progressively resumes. Polling overlaps 48 hours with a maximum 7-day query window; this does not guarantee recovery of arbitrarily late source records. Periodic archive rescans catch older file revisions. Model history chunks use inclusive month dates; no data is invented before sensors started. Change BACKFILL_END when extending the requested period, then recreate runner/consumer to load env changes (`docker compose up -d --force-recreate runner consumer`).

## Failed jobs
Inspect `docker compose logs --tail 100 runner`, consumer and scheduler. No HTTP exception URL is printed by stage logging. Inspect MinIO quarantine/quality, original Bronze envelope, QualityRun and Airflow task state. Rerun failed tasks; record-key writes are idempotent. Contract-failed envelopes retain no processing success checkpoint. Existing all-null model downloads are not marked successfully ingested. No success marker implies missing history was filled.

## Data freshness
`v_freshness` measures latest observed EVENT time, not fetch time. Missing active stations warn. Historical stations are excluded from stale alerts. Telegram requires real bot/chat settings; without them alerts are explicitly logged as unconfigured. No automated message has been sent while building this package.

## Persistence and recovery
Never use `docker compose down -v` unless intentionally deleting database/lake volumes. Back up named volumes plus data/state.sqlite and config. SQLite checkpoints and Bronze must be restored consistently. To reprocess selected Bronze, delete only the corresponding `processed:` checkpoint after backing up state; Delta/SQL merges tolerate replay. API-history empty months are considered query-complete; use archive rescan or deliberately clear that month checkpoint for later provider backfills.

## Single command / permissions
Configure sources/secrets once, then Start.ps1 starts services with one command. Discovery and selecting approved stations are initial configuration, not routine manual pipeline execution. Web ports bind to loopback. Credentials are local development admins; use restricted DB accounts and managed secrets for production. SQL Server Developer is nonproduction only. Image tags are reproducible baselines, not claims of latest/security-reviewed versions. SQL Server tag is rolling; record the image digest after your validated deployment.
