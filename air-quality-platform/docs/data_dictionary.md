# Data contract and dictionary
- station_id: verified OpenAQ location ID. All facts reference the corresponding location, including co-located model extracts.
- sensor_id: real OpenAQ sensor ID, or `model` for a modeled series.
- parameter: normalized variable name; unknown variables are quarantined until a contract change is reviewed.
- timestamp_utc: original observation period END when supplied, otherwise provider timestamp. For Open-Meteo, valid forecast/model time. All timezone-aware ISO UTC.
- interval_seconds: reported OpenAQ aggregation interval, 0 means unknown or model instantaneous. Do not infer unknown archive intervals.
- value and unit: original numeric value and standardized label. No ppb/ppm-to-mass conversion without atmospheric conditions and molecular assumptions. Never compare unlike units.
- source: physical ingestion route, retained for provenance.
- source_family: OpenAQ archive/API share the observed series identity; meteo sources are separate.
- dataset_kind: observed, forecast, historical_model. Open-Meteo AQ history is archived modeled output, not direct observations. ERA5 weather history is reanalysis.
- snapshot_id: Airflow run ID for forecast collections, empty for observations/history. Retrieval time is NOT model issue time.
- requested_model: requested CAMS global/ERA5/best_match configuration. best_match is not a verified model issue identifier.
- bronze_key: lineage back to original response/file envelope.
- event_date: UTC partition date, not a local calendar date.

Schema evolution: raw payloads always saved; additive fields do not break known-field extraction. New variables/units require reviewed changes and tests. Missing required fields or incompatible array shapes quarantine the envelope atomically and block its processing success checkpoint. Null/invalid rows are quarantined individually. Quality reports include counts, duplicate counts and error rate; missing is never replaced with zero. Unknown sensors from archives are restricted to metadata-selected sensors before promotion.

AQI: US AQI from CAMS is kept as supplied, not recomputed from a single sensor reading. No claims that raw hourly PM2.5 equals daily health exposure. No official 'safe right now' advice from stale/model-only data.

Provider-flagged OpenAQ API readings are quarantined. Source flags stay in original Bronze payloads. Archive files lack those detailed flag fields. Hourly views assign reported intervals to the hour immediately before their end timestamp; unknown interval archive points use their timestamp hour. Daily views use UTC period-end dates and observed-hour counts, not official daily exposure statistics.
