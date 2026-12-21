"""Independent OLAP, catalogue and historical ML verification of one frozen run."""
import csv
import hashlib
import json
import math
import sys
from collections import defaultdict
from pathlib import Path

root=Path("data/delta/exports/bi")
cube_manifest=json.loads((root/"cube_manifest.json").read_text(encoding="utf-8"))
spec={
 "air_traffic_cube":(["jour_utc","region_id","source"],range(8)),
 "air_traffic_rollup":(["month_utc","jour_utc","time_id"],(0,1,3,7)),
 "air_traffic_grouping_sets":(["region_id","airport_id"],range(4))}
expected={name:defaultdict(lambda:{"n":0,"ids":set(),"speed_count":0,"speed_sum":0.0,"weather":0,"airport":0}) for name in spec}
with (root/"fact_flight_observation.csv").open(encoding="utf-8",newline="") as f:
    for r in csv.DictReader(f):
        d=r["position_at"][:10]
        values={"jour_utc":d,"month_utc":d[:7]+"-01","region_id":r["region_id"],"source":r["source"],"time_id":r["time_id"],"airport_id":r["airport_id"]}
        for name,(dims,masks) in spec.items():
            for mask in masks:
                key=(str(mask),*( "" if mask & (1<<(len(dims)-1-i)) else values[dim] for i,dim in enumerate(dims)))
                g=expected[name][key]
                g["n"]+=1;g["ids"].add(r["icao24"]);g["weather"]+=bool(r["station_id"]);g["airport"]+=bool(r["airport_id"])
                if r["vitesse_m_s"]:
                    g["speed_count"]+=1;g["speed_sum"]+=float(r["vitesse_m_s"])
results={}
for name,(dims,masks) in spec.items():
    dig=hashlib.sha256();n=0
    with (root/(name+".csv")).open(encoding="utf-8",newline="") as f:
        for row in csv.DictReader(f):
            key=(row["grouping_mask"],*(row[d] for d in dims))
            g=expected[name].pop(key)
            assert int(row["position_count"])==g["n"] and int(row["distinct_aircraft"])==len(g["ids"])
            assert int(row["speed_count"])==g["speed_count"] and int(row["weather_matches"])==g["weather"] and int(row["airport_matches"])==g["airport"]
            if g["speed_count"]:
                assert math.isclose(float(row["speed_sum_mps"]),g["speed_sum"],rel_tol=1e-9)
                assert math.isclose(float(row["average_speed_mps"]),g["speed_sum"]/g["speed_count"],rel_tol=1e-9)
            else:
                assert row["average_speed_mps"]=="" and row["speed_sum_mps"]==""
            for field in ("speed_sum_mps","average_speed_mps"):
                if row[field]:row[field]=format(float(row[field]),".8f")
            dig.update(json.dumps(row,sort_keys=True).encode()+b"\n");n+=1
    assert not expected[name] and n==cube_manifest["tables"][name]["rows"]
    results[name]={"rows":n,"fingerprint":dig.hexdigest()}
assert results["air_traffic_cube"]["rows"]==675
ml=json.loads((root/"historical_ml_summary.json").read_text(encoding="utf-8"))
assert ml["splits"]=={"train":144126,"validation":46938,"test":49268}
assert ml["reload_equal"] and ml["scored"]==49268 and ml["test_silhouette"] is not None
catalog=json.loads(Path("data/delta/exports/operations/catalog.json").read_text(encoding="utf-8"))
tables={r["table"]:r for r in catalog["tables"]}
assert len(tables)==len(catalog["tables"])
assert tables["bronze/cdc_alert_rules"]["rows"]>=23
assert tables["gold/historical_motion_features"]["rows"]==240332
assert tables["gold/historical_motion_scores"]["rows"]==49268
for name in ("opensky_history","opensky_stream","opensky_observations","airports","metar","flight_observations_enriched"):
    table=tables["silver/"+name]
    assert table["quality"]["status"]=="PUBLISHED" and all(c["success"] for c in table["quality"]["checks"])
result={"status":"PASS","olap":results,"historical_ml":ml,"catalog_tables":len(tables),"catalog_rows":{k:v["rows"] for k,v in tables.items()}}
Path(sys.argv[1]).write_text(json.dumps(result,indent=2),encoding="utf-8")
print(json.dumps({"status":"PASS","olap":results,"catalog_tables":len(tables),"historical_run":ml["run_id"]},indent=2))
