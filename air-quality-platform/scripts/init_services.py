import time
from aq.infra import s3,log
from aq.warehouse import init
for attempt in range(90):
    try:
        c=s3()
        existing={x['Name'] for x in c.list_buckets()['Buckets']}
        for bucket in ['bronze','silver','quarantine','quality']:
            if bucket not in existing: c.create_bucket(Bucket=bucket)
        init()
        log('services_initialized'); break
    except Exception as e:
        log('services_wait',attempt=attempt,error_type=type(e).__name__)
        time.sleep(5)
else: raise SystemExit('Services were not ready within startup timeout')
