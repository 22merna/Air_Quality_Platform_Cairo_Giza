import argparse
import json
import threading
from .infra import stage

LOCK=threading.Lock()

def run(job,batch_id='manual'):
    from . import ingest,warehouse
    from .lake import process
    actions={
      'discover':ingest.discover,'metadata':ingest.refresh_metadata,
      'archive':ingest.archive_backfill,'api-history':ingest.api_history,
      'poll':lambda:ingest.poll(batch_id),'meteo':lambda:ingest.meteo_collect(batch_id),
      'meteo-history':lambda:ingest.meteo_collect(batch_id,True),
      'process':process,'freshness':warehouse.freshness,'coverage':warehouse.coverage,'init':warehouse.init,
    }
    if job not in actions: raise ValueError('Unknown job')
    with LOCK, stage(job): return actions[job]()

if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('job');p.add_argument('--batch-id',default='manual')
    a=p.parse_args(); print(json.dumps(run(a.job,a.batch_id),default=str))
