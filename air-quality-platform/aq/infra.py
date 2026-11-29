import io
import json
import os
import sqlite3
import time
import traceback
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

@contextmanager
def state():
    path = Path(os.getenv('STATE_PATH', '/data/state.sqlite'))
    path.parent.mkdir(parents=True, exist_ok=True)
    c = sqlite3.connect(path, timeout=60)
    try:
        c.execute('PRAGMA journal_mode=WAL')
        c.execute('CREATE TABLE IF NOT EXISTS checkpoints (key TEXT PRIMARY KEY, value TEXT)')
        yield c
        c.commit()
    except Exception:
        c.rollback()
        raise
    finally:
        c.close()

def get(key):
    with state() as c:
        row=c.execute('SELECT value FROM checkpoints WHERE key=?',(key,)).fetchone()
    return json.loads(row[0]) if row else None



def request_process():
    with state() as c:
        c.execute("""
            CREATE TABLE IF NOT EXISTS process_event_queue (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                requested_generation INTEGER NOT NULL DEFAULT 0,
                completed_generation INTEGER NOT NULL DEFAULT 0
            )
        """)
        c.execute("""
            INSERT OR IGNORE INTO process_event_queue
            (id, requested_generation, completed_generation)
            VALUES (1, 0, 0)
        """)
        c.execute("""
            UPDATE process_event_queue
            SET requested_generation = requested_generation + 1
            WHERE id = 1
        """)
        row = c.execute(
            "SELECT requested_generation FROM process_event_queue WHERE id = 1"
        ).fetchone()
    return int(row[0])


def process_queue_status():
    with state() as c:
        c.execute("""
            CREATE TABLE IF NOT EXISTS process_event_queue (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                requested_generation INTEGER NOT NULL DEFAULT 0,
                completed_generation INTEGER NOT NULL DEFAULT 0
            )
        """)
        c.execute("""
            INSERT OR IGNORE INTO process_event_queue
            (id, requested_generation, completed_generation)
            VALUES (1, 0, 0)
        """)
        row = c.execute("""
            SELECT requested_generation, completed_generation
            FROM process_event_queue WHERE id = 1
        """).fetchone()
    return {
        "requested_generation": int(row[0]),
        "completed_generation": int(row[1]),
        "pending": int(row[0]) > int(row[1]),
    }


def complete_process_generation(generation):
    generation = int(generation)
    with state() as c:
        c.execute("""
            CREATE TABLE IF NOT EXISTS process_event_queue (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                requested_generation INTEGER NOT NULL DEFAULT 0,
                completed_generation INTEGER NOT NULL DEFAULT 0
            )
        """)
        c.execute("""
            INSERT OR IGNORE INTO process_event_queue
            (id, requested_generation, completed_generation)
            VALUES (1, 0, 0)
        """)
        c.execute("""
            UPDATE process_event_queue
            SET completed_generation =
                MAX(completed_generation, ?)
            WHERE id = 1
        """, (generation,))


def mark(key,value):
    with state() as c: c.execute('INSERT OR REPLACE INTO checkpoints VALUES (?,?)',(key,json.dumps(value)))



@contextmanager
def stage(name):
    started = time.perf_counter()
    try:
        yield
        log(
            'stage_complete',
            stage=name,
            duration_seconds=round(time.perf_counter() - started, 3)
        )
    except Exception as e:
        frames = traceback.extract_tb(e.__traceback__)
        last = frames[-1] if frames else None

        error_frames = [
            {
                'file': Path(frame.filename).name,
                'line': frame.lineno,
                'function': frame.name,
            }
            for frame in frames[-10:]
        ]

        log(
            'stage_failed',
            stage=name,
            error_type=type(e).__name__,
            error_file=Path(last.filename).name if last else None,
            error_line=last.lineno if last else None,
            error_function=last.name if last else None,
            error_frames=error_frames,
            duration_seconds=round(time.perf_counter() - started, 3)
        )

        alert('Air Quality pipeline failed: ' + name + ' (' + type(e).__name__ + ')')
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
    from botocore.exceptions import ClientError

    env = dict(env)
    # Keep the Bronze object stable when only the retrieval time changes.
    identity = {
        k: v for k, v in env.items()
        if k not in {'retrieved_at_utc', 'bronze_key'}
    }
    key = env['source'] + '/' + digest(identity) + '.json'
    env['bronze_key'] = key

    client = s3()
    try:
        client.head_object(Bucket='bronze', Key=key)
        log('bronze_object_already_exists', bronze_key=key)
    except ClientError as exc:
        code = str(exc.response.get('Error', {}).get('Code', ''))
        status = exc.response.get('ResponseMetadata', {}).get('HTTPStatusCode')

        if code not in {'404', 'NoSuchKey', 'NotFound'} and status != 404:
            raise

        client.put_object(
            Bucket='bronze',
            Key=key,
            Body=json.dumps(env, ensure_ascii=False).encode(),
            ContentType='application/json',
        )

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
def paris_stations():
    path = Path('/app/config/paris_stations.json')

    data = json.loads(
        path.read_text(encoding='utf-8-sig')
    )['stations']

    if not data:
        raise ValueError('Configure Paris stations first')

    ids = [str(x['location_id']) for x in data]

    if (
        len(ids) != len(set(ids))
        or any(int(i) <= 0 for i in ids)
    ):
        raise ValueError('Invalid/duplicate Paris station IDs')

    for st in data:
        if st.get('role') != 'historical':
            raise ValueError('Paris stations must be historical')

        sensor_ids = st.get('sensor_ids', [])

        if (
            not sensor_ids
            or len(sensor_ids) != len(set(sensor_ids))
            or any(int(i) <= 0 for i in sensor_ids)
        ):
            raise ValueError(
                'Invalid/duplicate sensor IDs for Paris station '
                + str(st['location_id'])
            )

    return data
