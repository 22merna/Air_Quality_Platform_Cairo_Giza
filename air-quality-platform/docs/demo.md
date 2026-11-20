# Live demo (10–15 minutes)
1. Explain four business questions, genuine source types, station coverage and observed vs modeled data.
2. Show source metadata and latest actual event timestamps, not only download timestamps.
3. Show original archived CSV.gz/API payload in Bronze and a fact's BronzeKey lineage.
4. Show Kafka producer/consumer metrics and explain polling vs native events.
5. Show Silver Delta log and version history; replay a job and show no duplicate fact keys.
6. Show quarantine/quality reports. Demonstrate invalid fixtures separately and clearly label them as fixtures.
7. Show Airflow dependencies/retries; simulate a reversible service failure in a test environment.
8. Show star schema FK relationships and Superset trends, hourly readings, weather association and freshness.
9. Show real performance measurements and explain limitations.
10. Describe source outages, missing history, archive delay, schema evolution and how you handled them.

Before presenting: require genuine archive ingestion, recent readings across several cycles, reconciled counts, external alerts configured/tested with team authorization, persisted restarts, dashboard chart rendering and measured benchmarks. Blank charts and code alone are not acceptance evidence.
