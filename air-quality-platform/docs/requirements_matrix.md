# Data Pill acceptance checklist
| Requirement | Implementation / evidence |
|---|---|
| Two types | Downloaded OpenAQ S3 CSV.gz + independent REST APIs; S3 ingestion must actually yield files |
| Batch | Archive monthly prefix scan and capped daily-file downloads; API history fallback |
| Continuous | 15-minute API polling, Kafka transport, durable consumer; hourly provider cadence is independently monitored |
| Volume | Discovery/SQL counts; NOT asserted to exceed 1M. Expand verified stations if instructor requires it |
| Lake and warehouse | MinIO Bronze/Silver Delta + SQL Server Gold |
| Medallion | Original envelopes → validated Delta → dimensional warehouse/views |
| Processing | Spark 3.5.3, Delta 3.2.1; Python adapters for parsing modest files |
| Cleaning | UTC, numeric, non-null, units, duplicate natural keys, quarantine |
| Model | FactReading and 5 dimensions, docs/erd.md |
| Incremental | ETag/chunk checkpoints, record-key Delta merge, SQL MERGE transaction |
| Orchestration | 5 DAGs, dependencies, timeouts, exponential retries, no routine manual processing |
| Quality | Per-record checks + Great Expectations accepted-batch suite + SQL foreign keys |
| Invalid records | MinIO quarantine and quality reports, contract failures not certified complete |
| Monitoring | JSON stage/record metrics, QualityRun, Telegram callbacks, freshness view |
| Docker | Start.ps1 or docker compose up --build -d after one-time configuration |
| Secrets | setup-generated .env, no committed real credentials |
| Engineering | Unit tests, organized modules, CI, suggested Git branches; user creates actual Git history |
| Serving | Automatically provisioned Superset dashboard + SQL views |
| Documentation | README, English setup, architecture, ERD, source docs, troubleshooting |
| Advanced | Actual Silver Delta tables and MERGE, not merely Parquet; Kafka downstream processing is not labeled native upstream streaming |
| Lineage | config/catalog.json and BronzeKey per fact |
| Tuning | scripts/benchmark_delta.py; real benchmark results MUST be produced after ingestion |
| Evolution | Raw retention, additive field tolerance, required-field quarantine, contract version |

Completion requires running the stack with verified station IDs/API key, measuring data coverage/volume, benchmark results and live demonstration. Code supplied is not proof that all deployed checks passed.
