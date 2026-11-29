"""Dry-run by default. Deletes only with --delete and only if safety checks pass."""
import sys
from aq.warehouse import connection
from aq.lake import spark_session
from pyspark.sql import functions as F
from delta.tables import DeltaTable

PATH = 's3a://silver/measurements'
DO_DELETE = '--delete' in sys.argv

with connection() as c:
    with c.cursor() as cur:
        cur.execute('SELECT RecordKey FROM dbo.FactReading')
        sql_keys = {str(r[0]).strip().lower() for r in cur.fetchall()}

spark = spark_session()
try:
    silver = spark.read.format('delta').load(PATH)
    s = silver.withColumn('k', F.lower(F.trim(F.col('record_key').cast('string'))))
    keys = [r[0] for r in s.select('k').collect()]
    missing = [k for k in keys if k not in sql_keys]
    print('=== CLEAN RESULT ===')
    print('missing from SQL:', len(missing))
    if not missing:
        print('nothing to do')
        sys.exit(0)

    miss_df = spark.createDataFrame([(k,) for k in missing], ['k'])
    m = s.join(miss_df, 'k', 'inner').cache()
    print('--- by bronze file')
    m.groupBy('bronze_key', 'dataset_kind', 'source', 'requested_model').agg(
        F.count('*').alias('n'), F.min('event_date').alias('from'),
        F.max('event_date').alias('to'), F.min('retrieved_at_utc').alias('retrieved')
    ).show(50, False)
    print('--- by parameter')
    m.groupBy('parameter').count().show(20, False)

    others = s.join(miss_df, 'k', 'left_anti')
    t = m.alias('a').join(
        others.alias('b'),
        (F.col('a.grid_point_id') == F.col('b.grid_point_id')) &
        (F.col('a.parameter') == F.col('b.parameter')) &
        (F.col('a.timestamp_utc') == F.col('b.timestamp_utc')), 'inner')
    twin = t.select(F.col('a.k')).distinct().count()
    print('missing rows that have a twin under another key:', twin, 'of', len(missing))
    print('--- twins come from')
    t.groupBy(F.col('b.source'), F.col('b.dataset_kind')).count().show(10, False)

    bronze = [r[0] for r in m.select('bronze_key').distinct().collect()]
    in_files = silver.filter(F.col('bronze_key').isin(bronze)).count()
    print('rows in those bronze files:', in_files)
    safe = (twin == len(missing)) and (in_files == len(missing))
    print('SAFE TO DELETE:', safe)

    if DO_DELETE:
        if not safe:
            print('REFUSED: checks failed, nothing deleted')
            sys.exit(1)
        dt = DeltaTable.forPath(spark, PATH)
        v = dt.history(1).select('version').collect()[0][0]
        print('Delta version before delete (restore point):', v)
        dt.delete(F.col('bronze_key').isin(bronze))
        print('DELETED')
    print('=== END ===')
finally:
    spark.stop()