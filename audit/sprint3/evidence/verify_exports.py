import csv,json,os,collections,pathlib
root=pathlib.Path(__file__).resolve().parents[3]
base=root/'data/delta/exports'
def load(p):return json.loads(p.read_text(encoding='utf-8-sig'))
def read(name):
    with (base/'bi'/f'{name}.csv').open(encoding='utf-8',newline='') as f:yield from csv.DictReader(f)
rows=0; ids=set(); aircraft=set();sources=collections.Counter();weather=0;airport=0;speed=0
for r in read('fact_flight_observation'):
    rows+=1;ids.add(r['observation_id']);aircraft.add(r['icao24']);sources[r['source']]+=1;weather+=bool(r['weather_age_s']);airport+=bool(r['airport_id']);speed+=bool(r['vitesse_m_s'])
manifest=load(base/'bi/cube_manifest.json')
baseline=dict(position_count=rows,distinct_aircraft=len(aircraft),speed_count=speed,weather_matches=weather,airport_matches=airport)
assert baseline==manifest['baseline'] and sources==manifest['source_counts'] and rows==len(ids)
checks={}
for name in ['air_traffic_cube','air_traffic_rollup','air_traffic_grouping_sets']:
    totals=collections.Counter()
    for r in read(name):totals[r['grouping_mask']]+=int(r['position_count'])
    assert all(v==rows for v in totals.values())
    checks[name]=dict(totals)
dims={}
for name,key in [('dim_time','time_id'),('dim_region','region_id'),('dim_airport','airport_id'),('dim_aircraft','icao24')]:
    values=[r[key] for r in read(name)];assert len(values)==len(set(values));dims[key]=set(values)
for name in ['fact_flight_observation','fact_flight_anomalies','fact_air_traffic_hourly']:
    for r in read(name):
        for key in set(r)&set(dims):
            assert not r[key] or r[key] in dims[key],(name,key)
secrets=[line.split('=',1)[1].strip().strip('"').strip("'").encode() for line in (root/'.env').read_text(encoding='utf-8-sig').splitlines() if '=' in line and 'PASSWORD' in line and len(line.split('=',1)[1])>8]
hits=[];scanned=0
for directory in [root/'web-next/.next/static',root/'web-next/app',root/'web-next/components',root/'powerbi',root/'audit/sprint3/evidence']:
    for f in directory.rglob('*'):
        if f.is_file() and '.pbi' not in f.parts and f.suffix not in ('.png','.abf'):
            scanned+=1
            if any(s in f.read_bytes() for s in secrets if s):hits.append(str(f.relative_to(root)))
result={'baseline':baseline,'sources':dict(sources),'unique_observation_ids':len(ids),'cube_totals_by_mask':checks,'dimension_keys':{k:len(v) for k,v in dims.items()},'foreign_keys_valid':True,'secret_scan':{'files':scanned,'hits':hits},'metar_rows':sum(1 for _ in read('sprint3_metar')),'cdc_rows':len(load(base/'operations/web_index/cdc.json')),'indexed_aircraft':len(load(base/'operations/web_index/aircraft.json'))}
print(json.dumps(result,ensure_ascii=False,indent=2))
assert not hits
