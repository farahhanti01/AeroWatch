"""Independent geographic reconciliation against versioned Arrow exports."""
import collections
import json
import math
from pathlib import Path
import pyarrow.parquet as pq
from deltalake import DeltaTable
from geospatial_engine import query
from analytics_engine import query as analytic,PARQUET,DELTA,Invalid

OUT=Path(__file__).resolve().parents[2]/"audit/sprint3_5/evidence/geo_independent.json"
obs=pq.read_table(PARQUET/"fact_flight_observation.parquet",columns=["observation_id","icao24","position_time","position_at","latitude","longitude","source","region_id","altitude_m","vitesse_m_s"]).to_pylist()
result=[]
def check(name, request, verify):
    try:
        r=query(request);verify(r)
        result.append({"scenario":name,"status":"PASS","request":request,"total":r["total"],"returned":r["returned"],"query_ms":r["query_ms"],"prepare_ms":r["prepare_ms"]})
    except Exception as e:result.append({"scenario":name,"status":"FAIL","error":str(e)})
    OUT.write_text(json.dumps(result,indent=2,ensure_ascii=False,default=str),encoding="utf8")
    print(name,result[-1]["status"],result[-1].get("error",""))
def eq(a,b):assert a==b,(a,b)
def nearest(v):return math.floor(v+.5) if v>=0 else math.ceil(v-.5)
def hex_index(p,size):
    q=2*p["longitude"]/3/size
    r=(-p["longitude"]/3+math.sqrt(3)*p["latitude"]/3)/size
    y=-q-r
    qi,yi,ri=nearest(q),nearest(y),nearest(r)
    xd,yd,zd=abs(qi-q),abs(yi-y),abs(ri-r)
    if xd>yd and xd>zd:qi=-yi-ri
    elif yd>zd:yi=-qi-ri
    else:ri=-qi-yi
    return qi,ri
def square_index(p,size):return math.floor(p["longitude"]/size),math.floor(p["latitude"]/size)
def reconcile(shape,size,rows,r):
    groups=collections.defaultdict(list)
    for p in rows:groups[(hex_index if shape=="hex" else square_index)(p,size)].append(p["icao24"])
    expected={k:(len(v),len(set(v))) for k,v in groups.items()}
    actual={(v["q"],v["r"]):(v["observations"],v["aircraft"]) for v in r["items"]}
    eq(actual,expected);eq(r["total"]["observations"],len(rows));eq(r["total"]["aircraft"],len({p["icao24"] for p in rows}))
    assert all(v["polygon"][0]==v["polygon"][-1] for v in r["items"])
hist=[p for p in obs if p["source"]=="historique"]
flux=[p for p in obs if p["source"]=="flux"]
check("hex historical all",{"kind":"density","source":"historique","shape":"hex","size":1},lambda r:reconcile("hex",1,hist,r))
check("square all source",{"kind":"density","shape":"square","size":1},lambda r:reconcile("square",1,obs,r))
bounds=[-12,30,-6,36]
viewport=[p for p in flux if bounds[0]<=p["longitude"]<=bounds[2] and bounds[1]<=p["latitude"]<=bounds[3]]
check("viewport streaming 0.25 degree hex",{"kind":"density","source":"flux","shape":"hex","size":.25,"bounds":bounds},lambda r:reconcile("hex",.25,viewport,r))
filtered=[p for p in viewport if p["altitude_m"] is not None and p["altitude_m"]>=10000 and p["vitesse_m_s"] is not None and p["vitesse_m_s"]>=220]
check("viewport altitude speed UTC",{"kind":"density","source":"flux","shape":"square","size":.5,"bounds":bounds,"minAltitude":10000,"minSpeed":220,"start":"2026-12-17","end":"2026-12-17"},lambda r:reconcile("square",.5,filtered,r))
check("missing historical measured altitude",{"kind":"density","source":"historique","minAltitude":1},lambda r:eq(r["total"]["observations"],0))
def points(r):
    latest={}
    for p in hist:
        if p["icao24"] not in latest or p["position_time"]>latest[p["icao24"]]["position_time"]:latest[p["icao24"]]=p
    eq(r["total"]["aircraft"],len(latest));eq(r["returned"],100)
    assert all(v["position_time"]==latest[v["icao24"]]["position_time"] for v in r["items"])
check("latest bounded aircraft",{"kind":"points","source":"historique","limit":100},points)
airport=pq.read_table(PARQUET/"dim_airport.parquet",columns=["airport_id","latitude","longitude"]).to_pylist()
def airports(r):
    expected=[p for p in airport if p["latitude"] is not None and p["longitude"] is not None and bounds[0]<=p["longitude"]<=bounds[2] and bounds[1]<=p["latitude"]<=bounds[3]]
    eq(r["total"]["matched"],len(expected));eq(r["returned"],min(50,len(expected)))
check("bounded airports viewport",{"kind":"airports","bounds":bounds,"limit":50},airports)
def segments(r):
    exact={(p["icao24"],p["position_time"]):(p["latitude"],p["longitude"]) for p in obs}
    stream=DeltaTable(str(DELTA/"gold/opensky_trajectory_scores"),version=6).to_pyarrow_table().to_pylist()
    mapping={(p["icao24"],p["score_atypicite"]):(p["latitude_arrivee"],p["longitude_arrivee"]) for p in stream}
    eq(r["returned"],32)
    for p in r["items"]:
        expected=exact[p["icao24"],p["position_time"]] if p["source"]=="historique" else mapping[p["icao24"],p["score_atypicite"]]
        eq((p["latitude"],p["longitude"]),expected)
check("actual segment endpoints",{"kind":"segments","limit":100},segments)
def drill(r):
    cell=r["items"][0]
    a=analytic({"dataset":"observations","dimensions":[],"measures":[{"field":"positions","agg":"count"},{"field":"aircraft","agg":"distinct"}],"filters":{"source":"flux","geo_cell":cell["cell"],"geo_bbox":",".join(map(str,bounds)),"geo_min_alt":"10000","geo_min_speed":"220"},"start":"2026-12-17","end":"2026-12-17"})
    eq((a["rows"][0]["m0"],a["rows"][0]["m1"]),(cell["observations"],cell["aircraft"]))
check("same cell analytics reconciliation",{"kind":"density","source":"flux","bounds":bounds,"shape":"hex","size":.25,"minAltitude":10000,"minSpeed":220,"start":"2026-12-17","end":"2026-12-17"},drill)
for name,q in [("reject arbitrary SQL",{"kind":"density","sql":"DROP TABLE fact"}),("reject invalid bbox",{"kind":"density","bounds":[-300,0,180,80]}),("reject invalid size",{"kind":"density","size":13}),("reject limit above 500",{"kind":"points","limit":501})]:
    try:query(q);result.append({"scenario":name,"status":"FAIL","error":"Rejected input was accepted"})
    except Invalid:result.append({"scenario":name,"status":"PASS","expected_rejection":True})
    print(name,result[-1]["status"])
OUT.write_text(json.dumps(result,indent=2,ensure_ascii=False,default=str),encoding="utf8")
assert all(x["status"]=="PASS" for x in result),[x for x in result if x["status"]!="PASS"]
