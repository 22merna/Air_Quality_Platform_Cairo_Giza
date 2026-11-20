import json
import os
from .core import validate, digest, now
from .infra import s3, get, mark, put_bytes, log
from .normalizers import openaq, meteo, archive, ContractError

COLS=['station_id','sensor_id','parameter','value','unit','timestamp_utc','interval_seconds',
 'source_family','source','dataset_kind','snapshot_id','retrieved_at_utc','bronze_key',
 'contract_version','requested_model','record_key','event_date']

def spark_session():
    from pyspark.sql import SparkSession
    from delta import configure_spark_with_delta_pip
    builder=SparkSession.builder.master('local[2]').appName('AirQualitySilver') \
      .config('spark.sql.extensions','io.delta.sql.DeltaSparkSessionExtension') \
      .config('spark.sql.catalog.spark_catalog','org.apache.spark.sql.delta.catalog.DeltaCatalog') \
      .config('spark.sql.session.timeZone','UTC').config('spark.sql.shuffle.partitions','4') \
      .config('spark.hadoop.fs.s3a.endpoint',os.getenv('MINIO_ENDPOINT','http://minio:9000')) \
      .config('spark.hadoop.fs.s3a.access.key',os.environ['MINIO_ROOT_USER']) \
      .config('spark.hadoop.fs.s3a.secret.key',os.environ['MINIO_ROOT_PASSWORD']) \
      .config('spark.hadoop.fs.s3a.path.style.access','true') \
      .config('spark.hadoop.fs.s3a.connection.ssl.enabled','false')
    return configure_spark_with_delta_pip(builder,extra_packages=['org.apache.hadoop:hadoop-aws:3.3.4']).getOrCreate()

def schema():
    from pyspark.sql.types import StructType,StructField,StringType,DoubleType,LongType
    return StructType([StructField(x,DoubleType() if x=='value' else LongType() if x in {'interval_seconds','contract_version'} else StringType(),True) for x in COLS])

def process(limit=20):
    from delta.tables import DeltaTable
    from .ingest import metadata
    from .warehouse import load_rows, save_quality
    station_metadata=metadata()
    known={str(x['location_id']) for x in station_metadata}
    sensors={str(st['location_id']):{str(x['id']) for x in st['sensors']} for st in station_metadata}
    client=s3(); spark=None; processed=0
    try:
        for page in client.get_paginator('list_objects_v2').paginate(Bucket='bronze'):
            for item in page.get('Contents',[]):
                key=item['Key']
                if not key.endswith('.json') or key.startswith('metadata/'): continue
                checkpoint='processed:'+key+':'+item['ETag']
                if get(checkpoint): continue
                env=json.loads(client.get_object(Bucket='bronze',Key=key)['Body'].read())
                valid={}; rejects=[]; seen=0; duplicates=0; contract_error=False
                try:
                    if env['source']=='openaq_archive':
                        data=client.get_object(Bucket='bronze',Key=env['raw_key'])['Body'].read()
                        records=archive(env,data)
                    elif env['source']=='openaq_api': records=openaq(env)
                    else: records=meteo(env)
                    for row in records:
                        seen+=1; reasons=validate(row,known)
                        if row['source_family']=='openaq' and row['sensor_id'] not in sensors.get(row['station_id'],set()):
                            reasons.append('unknown_or_unselected_sensor')
                        if reasons: rejects.append({'row':row,'reasons':reasons})
                        else:
                            if row['record_key'] in valid: duplicates+=1
                            valid[row['record_key']]=row
                except (ContractError,ValueError,TypeError,KeyError) as e:
                    # Envelope is atomic: never load partial data from a broken source contract.
                    valid={}; contract_error=True
                    rejects.append({'bronze_key':key,'reasons':['contract_error'], 'detail':str(e)})
                quality={'bronze_key':key,'rows_read':seen,'rows_valid':len(valid),
                  'rows_rejected':len(rejects),'duplicates_removed':duplicates,
                  'error_rate':len(rejects)/max(seen,1),'contract_error':contract_error,'checked_at':now()}
                if rejects:
                    put_bytes('quarantine',digest(key)+'.json',json.dumps(rejects).encode(),'application/json')
                put_bytes('quality',digest(key)+'.json',json.dumps(quality).encode(),'application/json')
                save_quality(quality)
                if contract_error:
                    from .infra import alert
                    alert('Source contract failed; quarantined Bronze envelope '+key)
                    # No success checkpoint; reviewed source fixes can be retried.
                    continue
                if valid:
                    from .quality import check
                    suite=check(list(valid.values()),known)
                    put_bytes('quality','gx/'+digest(key)+'.json',json.dumps(suite).encode(),'application/json')
                    if not suite['success']: raise ValueError('Great Expectations accepted-batch check failed')
                    if spark is None: spark=spark_session()
                    rows=list(valid.values()); df=spark.createDataFrame(rows,schema=schema())
                    path='s3a://silver/measurements'
                    if DeltaTable.isDeltaTable(spark,path):
                        DeltaTable.forPath(spark,path).alias('t').merge(df.alias('s'),'t.record_key = s.record_key') \
                          .whenMatchedUpdateAll(condition='s.retrieved_at_utc >= t.retrieved_at_utc') \
                          .whenNotMatchedInsertAll().execute()
                    else:
                        df.write.format('delta').partitionBy('event_date').mode('errorifexists').save(path)
                    # SQL comes after Delta. If SQL fails, retry repeats the safe Delta merge.
                    load_rows(rows)
                mark(checkpoint,quality); processed+=1
                log('bronze_processed',**quality)
                if processed>=limit: return {'objects_processed':processed}
        return {'objects_processed':processed}
    finally:
        if spark is not None: spark.stop()
