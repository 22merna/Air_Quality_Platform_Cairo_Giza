"""Read-only: find record_keys that are in Silver but missing from dbo.FactReading.
Run inside the runner. Writes nothing."""
from aq.warehouse import connection
from aq.lake import spark_session
from pyspark.sql import functions as F

with connection() as c:
    with c.cursor() as cur:
        cur.execute('SELECT RecordKey FROM dbo.FactReading')
        sql_keys = {str(r[0]).strip().lower() for r in cur.fetchall()}

spark = spark_session()
try:
    silver = spark.read.format('delta').load('s3a://silver/measurements')
    cols = silver.columns
    keys = [str(r[0]).strip().lower() for r in silver.select('record_key').collect()]
    silver_set = set(keys)
    missing = [k for k in keys if k not in sql_keys]
    extra = sql_keys - silver_set

    print('=== DIFF RESULT ===')
    print('SILVER COLUMNS:', cols)
    print('silver keys:', len(keys), '| sql keys:', len(sql_keys))
    print('in Silver but NOT in SQL:', len(missing))
    print('in SQL but NOT in Silver:', len(extra))

    if missing:
        miss_df = spark.createDataFrame([(k,) for k in missing], ['record_key_norm'])
        m = silver.withColumn('record_key_norm', F.lower(F.trim(F.col('record_key').cast('string'))))
        m = m.join(miss_df, 'record_key_norm', 'inner')
        candidates = ['event_date', 'station_id', 'sensor_id', 'grid_point_id', 'parameter',
                      'parameter_id', 'source_family', 'family', 'source_kind', 'kind',
                      'model', 'unit']
        for col in [x for x in candidates if x in cols]:
            print('--- missing rows grouped by', col)
            m.groupBy(col).count().orderBy(F.desc('count')).show(25, False)
        print('--- 3 sample missing rows')
        m.show(3, False, True)
    print('=== END ===')
finally:
    spark.stop()