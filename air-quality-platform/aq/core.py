import hashlib
import json
import math
from datetime import datetime, timezone

PARAMS = {
    'pm25': 'pm2_5', 'pm2.5': 'pm2_5', 'pm2_5': 'pm2_5', 'pm10': 'pm10',
    'no2': 'nitrogen_dioxide', 'so2': 'sulphur_dioxide', 'o3': 'ozone',
    'co': 'carbon_monoxide', 'nitrogen_dioxide': 'nitrogen_dioxide',
    'sulphur_dioxide': 'sulphur_dioxide', 'ozone': 'ozone',
    'carbon_monoxide': 'carbon_monoxide', 'us_aqi': 'us_aqi',
    'temperature_2m': 'temperature_2m', 'relative_humidity_2m': 'relative_humidity_2m',
    'wind_speed_10m': 'wind_speed_10m', 'wind_direction_10m': 'wind_direction_10m',
    'surface_pressure': 'surface_pressure'
}
POLLUTANTS = {'pm2_5','pm10','nitrogen_dioxide','sulphur_dioxide','ozone','carbon_monoxide'}

def now():
    return datetime.now(timezone.utc).isoformat()

def utc(value):
    if not isinstance(value, str):
        raise ValueError('timestamp_missing')
    d = datetime.fromisoformat(value.replace('Z', '+00:00'))
    if d.tzinfo is None:
        raise ValueError('timestamp_timezone_missing')
    return d.astimezone(timezone.utc).isoformat()

def unit(value):
    text = str(value or "").strip()

    if text == "°":
        return "degree"

    return (
        text.replace("μ", "u")
        .replace("µ", "u")
        .replace("³", "3")
        .replace("°", "")
        .replace(" ", "")
    )

def digest(value):
    return hashlib.sha256(json.dumps(value,sort_keys=True,ensure_ascii=False).encode()).hexdigest()

def validate(row, known_stations):
    reasons=[]
    if row.get('provider_flagged'): reasons.append('provider_flagged')
    for field in ['station_id','sensor_id','parameter','timestamp_utc','source_family','dataset_kind','unit']:
        if row.get(field) is None or row.get(field) == '': reasons.append('missing_'+field)
    if row.get('station_id') not in known_stations: reasons.append('unknown_station')
    p=row.get('parameter')
    if p not in PARAMS.values(): reasons.append('unknown_parameter')
    try:
        utc(row.get('timestamp_utc'))
    except (ValueError,TypeError): reasons.append('invalid_timestamp')
    v=row.get('value')
    if isinstance(v,bool) or not isinstance(v,(float,int)) or not math.isfinite(v):
        reasons.append('missing_or_nonfinite_value')
    else:
        if p in POLLUTANTS | {'us_aqi','wind_speed_10m','surface_pressure'} and v<0: reasons.append('negative_value')
        if p=='relative_humidity_2m' and not 0<=v<=100: reasons.append('humidity_range')
        if p=='wind_direction_10m' and not 0<=v<=360: reasons.append('wind_direction_range')
        if p=='temperature_2m' and not -100<=v<=70: reasons.append('temperature_range')
        if p=='surface_pressure' and not 100<=v<=1200: reasons.append('pressure_range')
    if p in POLLUTANTS and row.get('unit') not in {'ug/m3','ppm','ppb','mg/m3'}:
        reasons.append('unsupported_concentration_unit')
    if row.get('interval_seconds',0)<0: reasons.append('negative_interval')
    return reasons

def finalize(row):
    # Archive and API refer to the same observed series. Units/interval belong to the key.
    keys=['source_family','station_id','sensor_id','parameter','unit','timestamp_utc',
          'interval_seconds','dataset_kind','snapshot_id']
    row['record_key']=digest({k:row.get(k,'') for k in keys})
    row['event_date']=row['timestamp_utc'][:10]
    return row
