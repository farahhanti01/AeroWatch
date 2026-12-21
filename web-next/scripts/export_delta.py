from index_data import ROOT, BASE, OUT, put
from deltalake import DeltaTable
import json
import csv
from datetime import datetime, timezone

def normalize(r):
    return {k:(v.isoformat().replace("+00:00","Z") if isinstance(v,datetime) else v) for k,v in r.items()}

def main():
    delta=ROOT/'data/delta'
    metar=DeltaTable(str(delta/'silver/metar'))
    cols=['station_id','observed_at','latitude','longitude','temp_c','wind_speed_mps','wind_dir_degrees','visibility_m','flight_category','pressure_hpa','wx_string']
    weather=[normalize(r) for r in metar.to_pyarrow_table(columns=cols).to_pylist()]
    weather.sort(key=lambda r:(r['observed_at'] or '',r['station_id']),reverse=True)
    put('metar.json',weather)
    cdc=DeltaTable(str(delta/'bronze/cdc_alert_rules'))
    cols=['offset','partition','operation','rule_id','kafka_timestamp','is_tombstone','data_origin','payload']
    records=sorted(cdc.to_pyarrow_table(columns=cols).to_pylist(),key=lambda r:(r['partition'],r['offset']))
    latest={}
    for row in records:
        payload=json.loads(row.pop('payload') or '{}').get('payload',{})
        after=payload.get('after') if payload else None
        if after:
            latest[row['rule_id']]={'rule_id':row['rule_id'],'threshold_mps':after.get('threshold_mps',after.get('speed_threshold')),'operation':row['operation'],'updated_at':normalize(row)['kafka_timestamp'],'data_origin':row['data_origin']}
        elif row['operation'] in ('d','tombstone'):
            latest.pop(row['rule_id'],None)
    put('cdc.json',[normalize(r) for r in records])
    put('rules.json',list(latest.values()))
    # Supplement BI with the actual validated METAR snapshot at station/time grain.
    with (BASE/'bi'/'sprint3_metar.csv').open('w',encoding='utf-8',newline='') as f:
        writer=csv.DictWriter(f,fieldnames=weather[0].keys());writer.writeheader();writer.writerows(weather)
    stream_scores = DeltaTable(str(delta/'gold/opensky_trajectory_scores'))
    score_cols = ['icao24','debut_utc','fin_utc','prediction','score_atypicite']
    stream_rows = [normalize(r) for r in stream_scores.to_pyarrow_table(columns=score_cols).to_pylist()]
    put('stream_ml_scores.json',stream_rows)
    history_scores = DeltaTable(str(delta/'gold/historical_motion_scores'))
    historic_cols = ['icao24','position_time','prediction','score_atypicite','estimated_ground_speed_mps','turn_deg','duration_s']
    historic_rows = history_scores.to_pyarrow_table(columns=historic_cols).to_pylist()
    historic_rows.sort(key=lambda r:r['score_atypicite'], reverse=True)
    put('historical_ml_top_scores.json',historic_rows[:25])
    print(f'ML scores: streaming {len(stream_rows)}, historic {len(historic_rows)}, top 25 exported')
    print(f'METAR v{metar.version()}: {len(weather)}; CDC v{cdc.version()}: {len(records)}; archived rules: {len(latest)}')
if __name__=='__main__':
    main()

