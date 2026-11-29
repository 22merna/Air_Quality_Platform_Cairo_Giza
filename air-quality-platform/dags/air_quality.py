from datetime import datetime,timedelta
import os
import requests
from airflow import DAG
from airflow.operators.python import PythonOperator

def call(job,**context):
    r=requests.post('http://runner:8000/run/'+job,params={'batch_id':context['run_id']},timeout=14400)
    r.raise_for_status()
    return r.json()

def fail(context):
    token=os.getenv('TELEGRAM_BOT_TOKEN'); chat=os.getenv('TELEGRAM_CHAT_ID')
    if token and chat:
        requests.post(f'https://api.telegram.org/bot{token}/sendMessage',
          json={'chat_id':chat,'text':'Airflow task failed: '+context['task_instance'].task_id},timeout=15)

def make(dag_id,schedule,jobs):
    with DAG(dag_id,start_date=datetime(2024,1,1),schedule=schedule,catchup=False,max_active_runs=1,
       default_args={'retries':3,'retry_delay':timedelta(minutes=2),'retry_exponential_backoff':True,
                     'on_failure_callback':fail},is_paused_upon_creation=True,
       tags=['air-quality']) as dag:
        previous=None
        for job in jobs:
            task_options = {'pool': 'aq_process_pool'} if job == 'process' else {}

            task = PythonOperator(
                task_id=job.replace('-', '_'),
                python_callable=call,
                op_kwargs={'job': job},
                execution_timeout=timedelta(hours=5),
                **task_options
            )
            if previous: previous >> task
            previous=task
    return dag

historical=make('aq_historical_backfill','0 * * * *',['metadata','archive','meteo-history','process'])
live=make('aq_near_real_time','*/15 * * * *',['metadata','poll','process','freshness'])
forecasts=make('aq_model_forecasts','20 */3 * * *',['metadata','meteo','process'])
api_fallback=make('aq_api_history_fallback',None,['metadata','api-history','process'])
# Separate processing schedule drains Kafka arrivals/backfill backlog even if upstream tasks fail.
drain=make('aq_process_pending','7,22,37,52 * * * *',['process','freshness'])
