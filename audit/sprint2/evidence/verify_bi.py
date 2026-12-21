"""Independent CSV checks and canonical business fingerprints for the two DAG runs."""
import csv
import gzip
import xml.etree.ElementTree as ET
from datetime import datetime
import hashlib
import json
import math
import sys
from collections import defaultdict
from pathlib import Path

root=Path("data/delta/exports/bi")
manifest=json.loads((root/"manifest.json").read_text(encoding="utf-8"))
def rows(name):
    with (root/f"{name}.csv").open(encoding="utf-8",newline="") as source:
        yield from csv.DictReader(source)

def distance(a,b,c,d):
    rad=math.radians
    h=math.sin(rad(c-a)/2)**2+math.cos(rad(a))*math.cos(rad(c))*math.sin(rad(d-b)/2)**2
    return 6371.0088*2*math.asin(min(1,math.sqrt(max(0,h))))

hashes={}
dimensions={}
for name,info in manifest.items():
    if "rows" not in info:
        continue
    keys=set()
    digest=hashlib.sha256()
    for row in rows(name):
        key=tuple(row[k] for k in info["key"])
        assert all(key) and key not in keys,(name,key)
        keys.add(key)
        # Round continuous scores only to account for numerical reproducibility.
        for k in ("score_atypicite","average_speed_mps","speed_sum_mps"):
            if row.get(k):
                row[k]=format(float(row[k]),".8f")
        digest.update(json.dumps(row,sort_keys=True,ensure_ascii=False).encode())
        digest.update(b"\n")
    assert len(keys)==info["rows"],name
    hashes[name]={"rows":len(keys),"sha256":digest.hexdigest()}
    if name.startswith("dim_"):
        dimensions[name]=keys
metars={}
for path in (Path("data/raw/sprint2/metars.xml.gz"),Path("data/raw/sprint2/metars_recent.xml")):
    payload=gzip.decompress(path.read_bytes()) if path.suffix==".gz" else path.read_bytes()
    for report in ET.fromstring(payload).findall(".//METAR"):
        digest=hashlib.sha256(ET.tostring(report,encoding="unicode").encode()).hexdigest()
        metars[digest]=report
airport_coords={r["airport_id"]:(float(r["latitude"]),float(r["longitude"])) for r in rows("dim_airport")}
hourly=defaultdict(lambda:{"n":0,"aircraft":set(),"speed":[]})
coverage=defaultdict(lambda:{"positions":0,"weather":0,"airport":0,"flink":0})
observations=set()
for r in rows("fact_flight_observation"):
    observations.add(r["observation_id"])
    h=hourly[r["time_id"]]
    h["n"]+=1
    h["aircraft"].add(r["icao24"])
    if r["vitesse_m_s"]:
        h["speed"].append(float(r["vitesse_m_s"]))
    for dim,k in (("dim_time","time_id"),("dim_region","region_id"),("dim_airport","airport_id"),("dim_aircraft","icao24")):
        assert not r[k] or (r[k],) in dimensions[dim]
    counts=coverage[r["source"]]
    counts["positions"]+=1
    counts["flink"]+=bool(r["flink_decision"])
    if r["airport_id"]:
        counts["airport"]+=1
        a,b=airport_coords[r["airport_id"]]
        measured=distance(float(r["latitude"]),float(r["longitude"]),a,b)
        assert measured<=50.000001 and math.isclose(measured,float(r["airport_distance_km"]),abs_tol=1e-7)
    if r["station_id"]:
        counts["weather"]+=1
        assert r["source"]!="historique" and 0<=float(r["weather_age_s"])<=7200 and 0<=float(r["weather_distance_km"])<=100
        report=metars[r["weather_event_id"]]
        assert report.findtext("station_id")==r["station_id"]
        age=int(r["position_time"])-datetime.fromisoformat(report.findtext("observation_time").replace("Z","+00:00")).timestamp()
        actual_distance=distance(float(r["latitude"]),float(r["longitude"]),float(report.findtext("latitude")),float(report.findtext("longitude")))
        assert age==float(r["weather_age_s"]) and math.isclose(actual_distance,float(r["weather_distance_km"]),abs_tol=1e-7)
for r in rows("fact_air_traffic_hourly"):
    h=hourly.pop(r["time_id"])
    assert h["n"]==int(r["position_count"]) and len(h["aircraft"])==int(r["distinct_aircraft"]) and len(h["speed"])==int(r["speed_count"])
    if h["speed"]:
        assert math.isclose(sum(h["speed"])/len(h["speed"]),float(r["average_speed_mps"]),rel_tol=1e-9)
assert not hourly
anomalies=defaultdict(int)
for r in rows("fact_flight_anomalies"):
    assert r["observation_id"] in observations
    anomalies[r["anomaly_type"]]+=1
result={"status":"PASS","tables":hashes,"coverage":coverage,"anomalies":anomalies,
        "source_versions":manifest["source_versions"],
        "raw_checkpoint":Path("checkpoints/opensky_stream/offsets/4").read_text(encoding="utf-8").splitlines()[-1]}
Path(sys.argv[1]).write_text(json.dumps(result,indent=2),encoding="utf-8")
print(json.dumps(result,indent=2))
