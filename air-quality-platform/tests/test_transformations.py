import copy
import gzip
import json
import unittest
from aq.core import utc, unit, validate
from aq.normalizers import openaq,archive,meteo,ContractError

class TransformTests(unittest.TestCase):
    def env(self):
        return {'source':'openaq_api','station_id':'10','sensor_id':'20','retrieved_at_utc':'2026-11-19T00:00:00+00:00',
          'bronze_key':'fixture','parameter':{'name':'pm25','units':'µg/m³'},'payload':{'results':[
          {'value':12,'period':{'datetimeFrom':{'utc':'2024-01-01T00:00:00Z'},
            'datetimeTo':{'utc':'2024-01-01T01:00:00Z'}}}]}}
    def test_timezone_conversion(self):
        self.assertEqual(utc('2024-01-01T02:00:00+02:00'),'2024-01-01T00:00:00+00:00')
    def test_naive_timestamp_rejected(self):
        with self.assertRaises(ValueError): utc('2024-01-01T00:00:00')
    def test_original_parameter_and_interval(self):
        row=list(openaq(self.env()))[0]
        self.assertEqual(row['parameter'],'pm2_5');self.assertEqual(row['interval_seconds'],3600)
        self.assertEqual(row['unit'],'ug/m3');self.assertFalse(validate(row,{'10'}))
    def test_retry_key_stability(self):
        e=self.env();a=list(openaq(e))[0];e['retrieved_at_utc']='2026-11-20T00:00:00Z'
        self.assertEqual(a['record_key'],list(openaq(e))[0]['record_key'])
    def test_null_not_zero(self):
        e=self.env();e['payload']['results'][0]['value']=None
        row=list(openaq(e))[0];self.assertIsNone(row['value'])
        self.assertIn('missing_or_nonfinite_value',validate(row,{'10'}))
    def test_negative_rejected(self):
        row=list(openaq(self.env()))[0];row['value']=-1
        self.assertIn('negative_value',validate(row,{'10'}))
    def test_nonfinite_rejected(self):
        row=list(openaq(self.env()))[0];row['value']=float('nan')
        self.assertIn('missing_or_nonfinite_value',validate(row,{'10'}))
    def test_unknown_station(self):
        self.assertIn('unknown_station',validate(list(openaq(self.env()))[0],{'99'}))
    def test_humidity_range(self):
        row=list(openaq(self.env()))[0];row.update(parameter='relative_humidity_2m',value=101,unit='%')
        self.assertIn('humidity_range',validate(row,{'10'}))
    def test_additive_schema(self):
        e=self.env();e['payload']['new_field']={'anything':'retained in bronze'}
        self.assertEqual(list(openaq(e))[0]['value'],12)
    def test_breaking_schema(self):
        e=self.env();del e['payload']['results'][0]['period']
        with self.assertRaises(ContractError):list(openaq(e))
    def test_archive_alias_columns(self):
        e=self.env();e['source']='openaq_archive'
        text='location_id,sensors_id,datetime,parameter,units,value\n10,20,2024-01-01T00:00:00Z,pm25,µg/m³,5\n'
        r=list(archive(e,gzip.compress(text.encode())))[0]
        self.assertEqual(r['value'],5);self.assertEqual(r['sensor_id'],'20')
    def test_archive_required_columns(self):
        with self.assertRaises(ContractError):list(archive(self.env(),gzip.compress(b'value\n3\n')))
    def meteo_env(self):
        return {'source':'meteo_aq','station_id':'10','retrieved_at_utc':'2026-11-19T00:00:00Z',
          'bronze_key':'fixture','dataset_kind':'forecast','snapshot_id':'run1','variables':['pm2_5'],
          'payload':{'utc_offset_seconds':0,'hourly':{'time':['2026-11-19T00:00'],'pm2_5':[10]},
          'hourly_units':{'pm2_5':'μg/m³'}}}
    def test_forecast_versions_distinct(self):
        e=self.meteo_env();a=list(meteo(e))[0];e['snapshot_id']='run2'
        self.assertNotEqual(a['record_key'],list(meteo(e))[0]['record_key'])
    def test_mismatched_arrays(self):
        e=self.meteo_env();e['payload']['hourly']['pm2_5']=[]
        with self.assertRaises(ContractError):list(meteo(e))
    def test_forecast_same_batch_retry(self):
        e=self.meteo_env();a=list(meteo(e))[0];e['retrieved_at_utc']='2026-11-19T01:00:00Z'
        self.assertEqual(a['record_key'],list(meteo(e))[0]['record_key'])
    def test_provider_flags_rejected(self):
        e=self.env();e['payload']['results'][0]['flagInfo']={'hasFlags':True}
        self.assertIn('provider_flagged',validate(list(openaq(e))[0],{'10'}))
    def test_boolean_not_numeric(self):
        e=self.env();e['payload']['results'][0]['value']=True
        self.assertIsNone(list(openaq(e))[0]['value'])
    def test_units_not_implicitly_converted(self):
        self.assertEqual(unit('µg/m³'),'ug/m3');self.assertEqual(unit('ppb'),'ppb')

if __name__=='__main__':unittest.main()
