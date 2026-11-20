"""Measure actual Silver Delta full scan vs date partition filtering; no invented results."""
import json
import time
from aq.lake import spark_session
from aq.infra import put_bytes
spark=spark_session(); df=spark.read.format('delta').load('s3a://silver/measurements')
dates=[r[0] for r in df.select('event_date').distinct().orderBy('event_date').collect()]
if len(dates)<2: raise SystemExit('Load at least two dates first')
results=[]
for name,query in [('full',df),('filtered',df.where(df.event_date==dates[-1]))]:
    spark.catalog.clearCache(); t=time.perf_counter()
    stats=query.selectExpr('count(*) n','sum(value) checksum').collect()[0].asDict()
    results.append({'query':name,'seconds':time.perf_counter()-t,**stats,'files_available':len(query.inputFiles())})
report={'note':'Different output scopes; demonstrates avoided historical scanning, not an equivalent-query speedup. Repeat with cold/warm caches and explain plans. files_available is candidate files, not measured physical files read.', 'measurements':results}
print(json.dumps(report,indent=2));put_bytes('quality','performance/delta.json',json.dumps(report).encode())
spark.stop()
