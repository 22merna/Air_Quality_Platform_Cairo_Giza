import json
import os
import time
from pathlib import Path
import requests
from urllib.parse import quote_plus

BASE='http://superset:8088'

def wait(url):
    for _ in range(180):
        try:
            r=requests.get(url,timeout=5)
            if r.status_code==200: return
        except requests.RequestException: pass
        time.sleep(5)
    raise RuntimeError('Service startup timeout: '+url.split('/')[2])

def provision_dashboard():
    wait(BASE+'/health'); s=requests.Session()
    r=s.post(BASE+'/api/v1/security/login',json={'username':'admin','password':os.environ['SUPERSET_ADMIN_PASSWORD'],
         'provider':'db','refresh':True},timeout=30); r.raise_for_status()
    s.headers['Authorization']='Bearer '+r.json()['access_token']
    r=s.get(BASE+'/api/v1/security/csrf_token/',timeout=30);r.raise_for_status()
    s.headers['X-CSRFToken']=r.json()['result']; s.headers['Referer']=BASE+'/'
    def get(path):
        r=s.get(BASE+'/api/v1/'+path,timeout=60);r.raise_for_status();return r.json()
    def post(path,data):
        r=s.post(BASE+'/api/v1/'+path,json=data,timeout=60);r.raise_for_status();return r.json()['id']
    dbs=get('database/?q=(page_size:100)')['result']
    db=next((d['id'] for d in dbs if d['database_name']=='AirQuality'),None)
    if not db:
        db=post('database/',{'database_name':'AirQuality','sqlalchemy_uri':'mssql+pymssql://sa:'+quote_plus(os.environ['MSSQL_SA_PASSWORD'])+'@sqlserver:1433/AirQuality','expose_in_sqllab':True})
    datasets=get('dataset/?q=(page_size:100)')['result']; chart_ids=[]
    specs=[
      ('Pollution trends — daily observed PM2.5','v_daily','echarts_timeseries_line',
       {'x_axis':'CalendarDate','granularity_sqla':'CalendarDate','time_range':'No filter',
        'groupby':['StationName'],'metrics':[{'expressionType':'SQL','sqlExpression':'AVG(MeanValue)','label':'Mean PM2.5'}],
        'adhoc_filters':[{'expressionType':'SQL','clause':'WHERE','sqlExpression':"Kind = 'observed' AND ParameterId = 'pm2_5' AND Unit = 'ug/m3'"}]}),
      ('When is pollution higher? UTC hourly observations','v_hourly_observed','table',
       {'query_mode':'aggregate','groupby':['StationId','ParameterId','Unit','HourUTC'],
        'metrics':[{'expressionType':'SQL','sqlExpression':'AVG(ObservedValue)','label':'Observed mean'}]}),
      ('Why? Weather association — not causation','v_observed_weather','table',
       {'query_mode':'raw','all_columns':['StationName','HourUTC','ParameterId','Unit','ObservedValue','TemperatureC','HumidityPct','WindKmh']}),
      ('Is the live feed current?','v_freshness','table',
       {'query_mode':'raw','all_columns':['Name','Role','LatestObservationUTC','AgeHours']}),
    ]
    existing_charts=get('chart/?q=(page_size:100)')['result']
    for title,table,viz,params in specs:
        ds=next((d['id'] for d in datasets if d['table_name']==table and d['database']['id']==db),None)
        if not ds:
            ds=post('dataset/',{'database':db,'schema':'dbo','table_name':table})
        cid=next((x['id'] for x in existing_charts if x['slice_name']==title),None)
        if not cid:
            params.update(datasource=str(ds)+'__table',viz_type=viz,row_limit=1000)
            cid=post('chart/',{'slice_name':title,'viz_type':viz,'datasource_id':ds,
                'datasource_type':'table','params':json.dumps(params)})
        chart_ids.append(cid)
    dashboards=get('dashboard/?q=(page_size:100)')['result']
    dashboard_id=next((d['id'] for d in dashboards if d['dashboard_title']=='Cairo Air Quality'),None)
    if not dashboard_id:
        position={'DASHBOARD_VERSION_KEY':'v2','ROOT_ID':{'type':'ROOT','id':'ROOT_ID','children':['GRID_ID']},
          'GRID_ID':{'type':'GRID','id':'GRID_ID','children':[],'parents':['ROOT_ID']}}
        for i,cid in enumerate(chart_ids):
            rid='ROW-'+str(i); chid='CHART-'+str(cid)
            position['GRID_ID']['children'].append(rid)
            position[rid]={'id':rid,'type':'ROW','children':[chid],'parents':['ROOT_ID','GRID_ID'],'meta':{'background':'BACKGROUND_TRANSPARENT'}}
            position[chid]={'id':chid,'type':'CHART','children':[],'parents':['ROOT_ID','GRID_ID',rid],
              'meta':{'chartId':cid,'width':12,'height':50}}
        dashboard_id=post('dashboard/',{'dashboard_title':'Cairo Air Quality','slug':'cairo-air-quality',
             'published':True,'position_json':json.dumps(position)})

    for cid in chart_ids:
        r=s.put(BASE+'/api/v1/chart/'+str(cid),json={'dashboards':[dashboard_id]},timeout=60)
        r.raise_for_status()

def enable_dags():
    config=json.loads(Path('/app/config/stations.json').read_text())
    if not config['stations'] or not os.getenv('OPENAQ_API_KEY'):
        return 'paused: configure verified stations and OPENAQ_API_KEY first'
    auth=('admin',os.environ['AIRFLOW_ADMIN_PASSWORD'])
    for _ in range(90):
        try:
            r=requests.get('http://airflow-web:8080/api/v1/dags',auth=auth,timeout=10);r.raise_for_status()
            names={d['dag_id'] for d in r.json()['dags']}
            required={'aq_historical_backfill','aq_near_real_time','aq_model_forecasts','aq_process_pending'}
            if required.issubset(names):
                for name in required:
                    r=requests.patch('http://airflow-web:8080/api/v1/dags/'+name,
                      auth=auth,json={'is_paused':False},timeout=10);r.raise_for_status()
                return 'enabled'
        except requests.RequestException: pass
        time.sleep(5)
    raise RuntimeError('Airflow DAG activation timeout')

if __name__=='__main__':
    wait('http://runner:8000/health')
    provision_dashboard()
    status={'dashboard':'provisioned','dags':enable_dags()}
    Path('/data/bootstrap-status.json').write_text(json.dumps(status,indent=2))
    print(json.dumps(status))
