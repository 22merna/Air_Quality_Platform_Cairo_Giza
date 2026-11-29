"""Dry-run by default. Deletes only with --delete, and only the exact record_keys missing
from SQL, and only if each has an identical twin (same grid point, parameter, time, value) in SQL."""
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
    print('=== CLEAN2 RESULT ===')
    print('silver rows:', len(keys), '| missing from SQL:', len(missing))
    if not missing:
        print('nothing to do')
        sys.exit(0)

    miss_df = spark.createDataFrame([(k,) for k in missing], ['k'])
    m = s.join(miss_df, 'k', 'inner')
    in_sql = s.join(miss_df, 'k', 'left_anti')
    cols = ['grid_point_id', 'parameter', 'timestamp_utc', 'dataset_kind', 'value']
    twins = in_sql.select(*cols).dropDuplicates(cols)
    matched = m.join(twins, cols, 'left_semi').count()
    print('missing rows with an identical twin in SQL:', matched, 'of', len(missing))
    safe = (matched == len(missing))
    print('SAFE TO DELETE:', safe)

    if DO_DELETE:
        if not safe:
            print('REFUSED: nothing deleted')
            sys.exit(1)
        dt = DeltaTable.forPath(spark, PATH)
        v = dt.history(1).select('version').collect()[0][0]
        print('restore point (Delta version before delete):', v)
        (dt.alias('t')
           .merge(miss_df.alias('d'), "lower(trim(cast(t.record_key as string))) = d.k")
           .whenMatchedDelete().execute())
        print('DELETED. silver rows now:', spark.read.format('delta').load(PATH).count())
    print('=== END ===')
finally:
    spark.stop()