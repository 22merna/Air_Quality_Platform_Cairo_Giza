# Performance experiment
No production measurements have been fabricated. Run scripts/benchmark_delta.py after loading real Silver records across multiple dates. It writes timings/counts/checksums to the quality bucket and stdout.

Record: hardware, container memory, data dates, row counts, Delta version, file counts, Spark explain plans, repeated cold/warm timings. The full vs filtered query has different output scope and demonstrates scanning only a needed day; it is not a mathematically equivalent-query speedup claim. For equivalent results, compare an incremental update with a full recomputation of the same target and reconcile checksums/row counts. Measure SQL Server reads/time with SET STATISTICS IO/TIME before/after the StationId,TimestampUTC index on the same query; the schema includes an index but no unmeasured speedup is asserted.

| Run | Scope | Rows | Seconds | Cold/warm | Notes |
|---|---|---|---|---|---|
| Pending | real data required | — | — | — | Run after successful backfill |

Source optimization already designed: ETag skip, capped backfills, no concurrent bulk source pulls, incremental SQL upserts and date-partitioned Delta. Repeated full object listings are acceptable for the small station scope; persist per-prefix listings or use source events when scaling.
