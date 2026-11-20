# Primary documentation checked while building
- OpenAQ API measurements: https://docs.openaq.org/resources/measurements
- OpenAQ sensor metadata: https://docs.openaq.org/resources/sensors
- OpenAQ archive: https://docs.openaq.org/aws/about
- Open-Meteo air quality: https://open-meteo.com/en/docs/air-quality-api
- Open-Meteo weather: https://open-meteo.com/en/docs
- Historical weather: https://open-meteo.com/en/docs/historical-weather-api
- Delta/Spark compatibility: https://docs.delta.io/releases/
- Airflow Docker: https://airflow.apache.org/docs/apache-airflow/2.10.5/howto/docker-compose/index.html

Source contracts are validated again on real retrieval. Documentation checks are not live station verification.
Archive paths are LISTED, not guessed: the documentation has filename/header variations, so the adapter handles sensor_id/sensors_id and unit/units. Archive files may arrive around 72 hours after a local day ends and may be patched later. ETag comparisons ingest revisions; missing objects are rechecked on future scans. Global CAMS covers Cairo/Giza; European CAMS from the old plan is not used for Egypt.

OpenAQ station/provider licensing and attribution must be retained from metadata and reviewed before sharing datasets. Acknowledge Open-Meteo and the applicable CAMS/Copernicus providers; respect free noncommercial API quotas. No third-party data is bundled. Examples in unit tests are explicitly synthetic fixtures only.
