"""Run inside runner after real ingestion. Requires genuine data; never creates fixtures."""
import json
from pathlib import Path
from aq.infra import s3
from aq.warehouse import connection,coverage
from aq.lake import spark_session
from kafka import KafkaAdminClient
checks={}
checks['buckets']=[x['Name'] for x in s3().list_buckets()['Buckets']]
admin=KafkaAdminClient(bootstrap_servers='kafka:9092')
checks['kafka_topics']=admin.list_topics();admin.close()
with connection() as c:
    with c.cursor() as cur:
        cur.execute('SELECT COUNT(*) FROM dbo.FactReading');checks['warehouse_rows']=cur.fetchone()[0]
        cur.execute('SELECT COUNT(*) FROM dbo.QualityRun');checks['quality_runs']=cur.fetchone()[0]
checks['coverage']=coverage()
spark=spark_session()
try:
    silver=spark.read.format('delta').load('s3a://silver/measurements')
    checks['silver_rows']=silver.count()
    checks['silver_unique_keys']=silver.select('record_key').distinct().count()
finally: spark.stop()
checks['passed']=checks['warehouse_rows']>0 and checks['silver_rows']==checks['warehouse_rows']==checks['silver_unique_keys']
Path('/data/smoke-results.json').write_text(json.dumps(checks,indent=2,default=str))
print(json.dumps(checks,indent=2,default=str))
if not checks['passed']:raise SystemExit('Reconciliation failed or no real data yet')
