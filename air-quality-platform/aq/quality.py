"""Great Expectations checks over accepted rows; per-record rules quarantine invalid input first."""
def check(rows, known_stations):
    import pandas as pd
    import great_expectations as gx
    if not rows: return {'success':True,'checks':0}
    ds=gx.from_pandas(pd.DataFrame(rows))
    results=[]
    for column in ['record_key','station_id','sensor_id','timestamp_utc','parameter','value','unit']:
        results.append(ds.expect_column_values_to_not_be_null(column))
    results.append(ds.expect_column_values_to_be_unique('record_key'))
    results.append(ds.expect_column_values_to_be_in_set('station_id',list(known_stations)))
    results.append(ds.expect_column_values_to_be_between('interval_seconds',min_value=0))
    success=all(r.success for r in results)
    return {'success':success,'checks':len(results),
      'results':[r.to_json_dict() for r in results]}
