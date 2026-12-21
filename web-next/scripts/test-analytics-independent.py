"""Independently reconcile the analytic engine against Arrow/NumPy snapshot rows."""
import collections
import datetime as dt
import json
import math
from pathlib import Path
import numpy as np
import pyarrow.parquet as pq
from deltalake import DeltaTable
from analytics_engine import query,Invalid,DELTA,PARQUET

OUT=Path(__file__).resolve().parents[2]/"audit/sprint3_4/evidence/independent_analytics.json"
obs=pq.read_table(PARQUET/"fact_flight_observation.parquet",columns=["icao24","source","position_at","vitesse_m_s","altitude_m","region_id","airport_id","weather_status"]).to_pylist()
result=[]
def make(dataset="observations",dimensions=None,measures=None,**kw):
    return {"dataset":dataset,"dimensions":dimensions or [],"measures":measures or [{"field":"positions","agg":"count"}],**kw}
def check(name,q,verify):
    try:
        r=query(q);verify(r)
        result.append({"scenario":name,"status":"PASS","query":q,"result_rows":r["count"],"sample":r["rows"][:4],"sql_ms":r["duration_ms"],"prepare_ms":r["prepare_ms"]})
    except Exception as e:
        result.append({"scenario":name,"status":"FAIL","error":str(e)})
    OUT.write_text(json.dumps(result,indent=2,ensure_ascii=False,default=str),encoding="utf8")
    print(result[-1]["scenario"],result[-1]["status"],result[-1].get("error",""))
def eq(a,b):
    assert a==b,(a,b)
def approx(a,b):
    assert math.isclose(a,b,rel_tol=1e-9,abs_tol=1e-9),(a,b)
def invalid(name,q):
    try:query(q);raise AssertionError("invalid accepted")
    except Invalid:result.append({"scenario":name,"status":"PASS","query":q,"expected_rejection":True})
    except Exception as e:result.append({"scenario":name,"status":"FAIL","error":str(e)})
    OUT.write_text(json.dumps(result,indent=2,ensure_ascii=False,default=str),encoding="utf8")
    print(name,result[-1]["status"])
check("total observations and global distinct",make(measures=[{"field":"positions","agg":"count"},{"field":"aircraft","agg":"distinct"}]),lambda r:eq((r["rows"][0]["m0"],r["rows"][0]["m1"]),(len(obs),len({p["icao24"] for p in obs}))))
by_source=collections.defaultdict(list)
for p in obs:by_source[p["source"]].append(p)
check("source multiple measures",make(dimensions=["source"],measures=[{"field":"positions","agg":"count"},{"field":"aircraft","agg":"distinct"}]),lambda r:eq({x["source"]:(x["m0"],x["m1"]) for x in r["rows"]},{k:(len(v),len({x["icao24"] for x in v})) for k,v in by_source.items()}))
joined=[p for p in obs if p["source"]=="flux" and p["region_id"]=="33:-8" and p["position_at"].date()==dt.date(2026,12,17)]
check("source region date",make(dimensions=["region"],filters={"source":"flux","region":"33:-8"},start="2026-12-17",end="2026-12-17"),lambda r:eq(r["rows"][0]["m0"],len(joined)))
days=collections.Counter((p["source"],str(p["position_at"].date())) for p in obs)
check("observed daily groups",make(dimensions=["source","day"],limit=500),lambda r:eq({(v["source"],v["day"]):v["m0"] for v in r["rows"]},dict(days)))
def rolling(r):
    for source in by_source:
        previous=[]
        for v in [x for x in r["rows"] if x["source"]==source]:
            eq(v["previous_observed_day"],previous[-1] if previous else None);previous.append(days[source,v["day"]]);approx(v["moving_avg"],sum(previous[-7:])/len(previous[-7:]))
check("moving average and lag",make(dimensions=["source","day"],analysis="rolling",limit=500),rolling)
check("historical measured speed missing",make(filters={"source":"historique"},measures=[{"field":"speed","agg":"avg"},{"field":"altitude","agg":"avg"}]),lambda r:eq([r["rows"][0][k] for k in ("m0","m1","n0","n1")],[None,None,0,0]))
speeds=[p["vitesse_m_s"] for p in by_source["flux"] if p["vitesse_m_s"] is not None]
def percent(r):
    for i,p in enumerate([.5,.95,.99]):approx(r["rows"][0]["m"+str(i)],np.quantile(speeds,p))
check("speed percentiles",make(filters={"source":"flux"},measures=[{"field":"speed","agg":p} for p in ["p50","p95","p99"]]),percent)
def coverage(r):
    for row in r["rows"]:
        x=by_source[row["source"]];w=sum(p["weather_status"]=="MATCHED" for p in x);a=sum(p["airport_id"] is not None for p in x)
        eq((row["matched0"],row["n0"],row["matched1"],row["n1"]),(w,len(x),a,len(x)));approx(row["m0"],100*w/len(x));approx(row["m1"],100*a/len(x))
check("coverage denominators",make(dimensions=["source"],measures=[{"field":"weather_matches","agg":"rate"},{"field":"airport_matches","agg":"rate"}]),coverage)
check("bound injection no matches",make(filters={"region":"33:-8' OR 1=1 --"}),lambda r:eq(r["rows"][0]["m0"],0))
check("visible values histogram",make(dimensions=["speed_bin"],filters={"source":"flux"},measures=[{"field":"speed","agg":"count"}]),lambda r:eq({x["speed_bin"]:x["m0"] for x in r["rows"]},dict(collections.Counter(math.floor(v/25)*25 for v in speeds))))
def compare(r):
    expected={}
    for k,a,b in [("Période A",dt.date(2019,7,1),dt.date(2019,7,7)),("Période B",dt.date(2019,7,8),dt.date(2019,7,14))]:expected[k]=sum(a<=p["position_at"].date()<=b for p in by_source["historique"])
    eq({v["period"]:v["m0"] for v in r["rows"]},expected)
check("compatible periods",make(filters={"source":"historique"},analysis="compare",start="2019-07-01",end="2019-07-07",compareStart="2019-07-08",compareEnd="2019-07-14"),compare)
an=pq.read_table(PARQUET/"fact_flight_anomalies.parquet").to_pylist()
check("Flink alert distribution",make("anomalies",["region"],[{"field":"events","agg":"count"}],filters={"type":"FLINK_SPEED"}),lambda r:eq(sum(x["m0"] for x in r["rows"]),sum(x["anomaly_type"]=="FLINK_SPEED" for x in an)))
scores=DeltaTable(str(DELTA/"gold/historical_motion_scores"),version=1).to_pyarrow_table(columns=["prediction","score_atypicite"]).to_pylist()
def box(r):
    for row in r["rows"]:
        s=[v["score_atypicite"] for v in scores if v["prediction"]==row["cluster"]]
        for i,p in enumerate([0,.25,.5,.75,1]):approx(row["m"+str(i)],np.quantile(s,p))
check("historical cluster quartiles",make("history_scores",["cluster"],[{"field":"score","agg":p} for p in ["min","p25","p50","p75","max"]]),box)
win=pq.read_table(PARQUET/"fact_flink_windows.parquet").to_pylist()
check("one window grain",make("windows",[],[{"field":"windows","agg":"count"}],filters={"window":"5"}),lambda r:eq(r["rows"][0]["m0"],sum(x["window_minutes"]==5 for x in win)))
hours=collections.Counter(p["position_at"].hour for p in by_source["historique"])
def ranking_hours(r):
    eq({v["hour_of_day"]:v["m0"] for v in r["rows"]},dict(hours))
    eq([x["m0"] for x in r["rows"]],sorted(hours.values(),reverse=True))
check("ranking hours",make(dimensions=["hour_of_day"],filters={"source":"historique"},analysis="rank",limit=24),ranking_hours)
regions=collections.Counter(p["region_id"] for p in by_source["historique"])
check("ranking regions",make(dimensions=["region"],filters={"source":"historique"},analysis="rank",limit=15),lambda r:eq([v["m0"] for v in r["rows"]],sorted(regions.values(),reverse=True)[:15]))
altitudes=[p["altitude_m"] for p in by_source["flux"] if p["altitude_m"] is not None]
check("altitude histogram",make(dimensions=["altitude_bin"],filters={"source":"flux"},measures=[{"field":"altitude","agg":"count"}]),lambda r:eq({x["altitude_bin"]:x["m0"] for x in r["rows"] if x["altitude_bin"] is not None},dict(collections.Counter(math.floor(v/1000)*1000 for v in altitudes))))
stream=DeltaTable(str(DELTA/"gold/opensky_trajectory_scores"),version=6).to_pyarrow_table(columns=["score_atypicite"]).to_pylist()
check("stream score histogram",make("stream_scores",["score_bin"],[{"field":"segments","agg":"count"}]),lambda r:eq({v["score_bin"]:v["m0"] for v in r["rows"]},dict(collections.Counter(math.floor(v["score_atypicite"]*2)/2 for v in stream))))
invalid("reject arbitrary dataset",make("read_parquet('secret')"))
invalid("reject arbitrary dimension",make(dimensions=["source;DROP TABLE foo"]))
invalid("reject SQL property",{**make(),"sql":"DROP TABLE foo"})
invalid("reject non-additive sum",make(measures=[{"field":"aircraft","agg":"sum"}]))
invalid("reject mixed windows",make("windows",[],[{"field":"windows","agg":"count"}]))
invalid("reject limit",make(limit=501))
assert all(x["status"]=="PASS" for x in result),[x for x in result if x["status"]!="PASS"]
