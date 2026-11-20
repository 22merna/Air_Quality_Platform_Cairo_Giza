import io
import json
import os
import sqlite3
import time
from contextlib import contextmanager
from pathlib import Path
from .core import now, digest

def log(event, **fields):
    print(json.dumps({'time':now(),'event':event,**fields},default=str),flush=True)

def alert(message):
    import requests
    token=os.getenv('TELEGRAM_BOT_TOKEN'); chat=os.getenv('TELEGRAM_CHAT_ID')
    if token and chat:
        try:
            r=requests.post(f'https://api.telegram.org/bot{token}/sendMessage',
                            json={'chat_id':chat,'text':message[:3500]},timeout=15)
            r.raise_for_status()
        except Exception: log('alert_delivery_failed')
    else: log('alert_not_configured',message=message)

def state():
    path=Path(os.getenv('STATE_PATH','/data/state.sqlite')); path.parent.mkdir(parents=True,exist_ok=True)
    c=sqlite3.connect(path,timeout=60)
    c.execute('PRAGMA journal_mode=WAL')
    c.execute('CREATE TABLE IF NOT EXISTS checkpoints (key TEXT PRIMARY KEY, value TEXT)')
    return c

def get(key):
    with state() as c:
        row=c.execute('SELECT value FROM checkpoints WHERE key=?',(key,)).fetchone()
    return json.loads(row[0]) if row else None

def mark(key,value):
    with state() as c: c.execute('INSERT OR REPLACE INTO checkpoints VALUES (?,?)',(key,json.dumps(value)))

@contextmanager
def stage(name):
    started=time.perf_counter()
    try:
        yield
        log('stage_complete',stage=name,duration_seconds=round(time.perf_counter()-started,3))
    except Exception as e:
        # Never log HTTP exception URLs (Telegram tokens and signed URLs can be embedded).
        log('stage_failed',stage=name,error_type=type(e).__name__,duration_seconds=round(time.perf_counter()-started,3))
        alert('Air Quality pipeline failed: '+name+' ('+type(e).__name__+')')
        raise

def s3():
    import boto3
    from botocore.config import Config
    return boto3.client('s3',endpoint_url=os.getenv('MINIO_ENDPOINT','http://minio:9000'),
      aws_access_key_id=os.environ['MINIO_ROOT_USER'],aws_secret_access_key=os.environ['MINIO_ROOT_PASSWORD'],
      region_name='us-east-1',config=Config(signature_version='s3v4',retries={'max_attempts':5}))

def put_bytes(bucket,key,data,content_type='application/octet-stream'):
    s3().put_object(Bucket=bucket,Key=key,Body=data,ContentType=content_type)

def put_envelope(env):
    env=dict(env)
    # Content identity includes retrieval batch for forecast snapshots, but not incidental fetch time for observations.
    identity={k:v for k,v in env.items() if k not in {'retrieved_at_utc','bronze_key'}}
    key=env['source']+'/'+digest(identity)+'.json'
    env['bronze_key']=key
    put_bytes('bronze',key,json.dumps(env,ensure_ascii=False).encode(),'application/json')
    return key

def session(api_key=None):
    import requests
    from requests.adapters import HTTPAdapter
    from urllib3.util.retry import Retry
    s=requests.Session()
    s.mount('https://',HTTPAdapter(max_retries=Retry(total=5,backoff_factor=2,
       status_forcelist=[429,500,502,503,504],respect_retry_after_header=True)))
    if api_key: s.headers['X-API-Key']=api_key
    return s

def stations():
    data=json.loads(Path('/app/config/stations.json').read_text())['stations']
    if not data: raise ValueError('Configure verified stations first; run discover')
    ids=[str(x['location_id']) for x in data]
    if len(ids)!=len(set(ids)) or any(int(i)<=0 for i in ids): raise ValueError('Invalid/duplicate station IDs')
    for st in data:
        if st.get('role') not in {'live','historical'}: raise ValueError('Station role must be live or historical')
    return data
