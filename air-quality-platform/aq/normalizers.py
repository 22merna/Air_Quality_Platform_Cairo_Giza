import csv
import gzip
import io
from .core import PARAMS, finalize, unit, utc

class ContractError(ValueError): pass

def base(env, station, sensor, parameter, value, timestamp, units, seconds=0):
    try: value=float(value) if value is not None and value!='' and not isinstance(value,bool) else None
    except (ValueError,TypeError): value=None
    return finalize({
      'station_id':str(station),'sensor_id':str(sensor),
      'parameter':PARAMS.get(str(parameter).lower(),str(parameter).lower()),
      'value':value,'unit':unit(units),'timestamp_utc':utc(timestamp),
      'interval_seconds':int(seconds or 0),
      'source_family':'openaq' if env['source'].startswith('openaq') else env['source'],
      'source':env['source'],'dataset_kind':env.get('dataset_kind','observed'),
      'snapshot_id':env.get('snapshot_id',''),
      'retrieved_at_utc':env['retrieved_at_utc'],
      'bronze_key':env['bronze_key'],'contract_version':1,
      'requested_model':env.get('requested_model','provider_measurement'),
    })

def interval_seconds(period):
    if not period: return 0
    start=(period.get('datetimeFrom') or {}).get('utc')
    end=(period.get('datetimeTo') or {}).get('utc')
    if start and end:
        from datetime import datetime
        return int((datetime.fromisoformat(utc(end))-datetime.fromisoformat(utc(start))).total_seconds())
    interval=period.get('interval','')
    if isinstance(interval,str) and interval.count(':')==2:
        h,m,s=map(float,interval.split(':')); return int(h*3600+m*60+s)
    return 0

def openaq(env):
    payload=env['payload']
    if 'results' not in payload: raise ContractError('OpenAQ missing results')
    for r in payload['results']:
        period=r.get('period') or {}
        timestamp=(period.get('datetimeTo') or r.get('datetime') or {}).get('utc')
        if not timestamp: raise ContractError('OpenAQ measurement missing UTC period end')
        p=r.get('parameter') or env.get('parameter')
        if not p: raise ContractError('OpenAQ missing parameter metadata')
        row=base(env,env['station_id'],env['sensor_id'],p['name'],r.get('value'),
                   timestamp,p.get('units'),interval_seconds(period))
        row['provider_flagged']=bool((r.get('flagInfo') or {}).get('hasFlags',False))
        yield row

def archive(env, data):
    text=gzip.decompress(data).decode('utf-8-sig')
    reader=csv.DictReader(io.StringIO(text))
    fields=set(reader.fieldnames or [])
    if not {'location_id','datetime','parameter','value'}.issubset(fields):
        raise ContractError('Archive required columns missing')
    if not fields.intersection({'sensor_id','sensors_id'}) or not fields.intersection({'unit','units'}):
        raise ContractError('Archive sensor/unit field missing')
    for r in reader:
        yield base(env,r['location_id'],r.get('sensor_id') or r.get('sensors_id'),r['parameter'],
                   r['value'],r['datetime'],r.get('unit') or r.get('units'),0)

def meteo(env):
    p=env['payload']; hourly=p.get('hourly'); units=p.get('hourly_units',{})
    if not hourly or 'time' not in hourly: raise ContractError('Meteo missing hourly/time')
    for variable in env['variables']:
        if variable not in hourly or variable not in units:
            raise ContractError('Meteo missing required variable/units: '+variable)
        if len(hourly[variable])!=len(hourly['time']):
            raise ContractError('Meteo unequal hourly arrays')
        for i,t in enumerate(hourly['time']):
            # Requests enforce GMT; do not assume timestamps without checking response offset.
            if p.get('utc_offset_seconds',0)!=0: raise ContractError('Expected UTC response')
            timestamp=t if t.endswith('Z') or '+' in t[10:] else t+'Z'
            yield base(env,env['station_id'],'model',variable,hourly[variable][i],
                       timestamp,units[variable],0)
