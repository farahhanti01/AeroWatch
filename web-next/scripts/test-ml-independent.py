"""Verify archived scores independently over every evaluated segment; no training."""
import json
import math
from pathlib import Path
import numpy as np
import pyarrow.parquet as pq
from deltalake import DeltaTable
from ml_explain import ROOT,DELTA,MODELS,dispatch,Invalid

OUT=ROOT/"audit/sprint3_6/evidence/ml_independent.json"
results=[]
def record(name,fn):
    try: result={"name":name,"status":"PASS",**fn()}
    except Exception as e:result={"name":name,"status":"FAIL","error":str(e)}
    results.append(result);OUT.write_text(json.dumps(results,indent=2,ensure_ascii=False,default=str),encoding="utf8");print(name,result["status"],result.get("error",""))
for name,spec in MODELS.items():
    stages=sorted((ROOT/"data/raw"/spec["folder"]/"models"/spec["run"]/"stages").iterdir())
    def metadata(p):return json.loads(next((p/"metadata").glob("part-*")).read_text(encoding="utf8"))
    features=metadata(stages[0])["paramMap"]["inputCols"]
    scale=pq.read_table(next((stages[1]/"data").glob("*.parquet"))).to_pylist()[0]
    mean=np.array(scale["mean"]["values"]);std=np.array(scale["std"]["values"])
    centers=np.array([r["clusterCenter"]["values"] for r in sorted(pq.read_table(next((stages[2]/"data").glob("*.parquet"))).to_pylist(),key=lambda r:r["clusterIdx"])])
    table=DeltaTable(str(DELTA/"gold"/spec["table"]),version=spec["version"]).to_pyarrow_table()
    raw=np.column_stack([table[k].to_numpy() for k in features])
    standardized=np.divide(raw-mean,std,out=np.zeros_like(raw,dtype=float),where=std!=0)
    all_dist=np.linalg.norm(standardized[:,None,:]-centers[None,:,:],axis=2)
    pred=table["prediction"].to_numpy().astype(int);scores=table["score_atypicite"].to_numpy()
    matching=all_dist[np.arange(len(pred)),pred]
    def complete():
        maximum=float(np.max(np.abs(scores-matching)));different=int(np.count_nonzero(np.argmin(all_dist,axis=1)!=pred))
        assert maximum<=1e-9 and different==0
        return {"rows":len(pred),"max_score_error":maximum,"assignment_mismatches":different}
    record(name+" all existing scores",complete)
    top=dispatch({"action":"list","model":name,"limit":1})["items"][0]
    e=dispatch({"action":"explain","model":name,"id":top["id"]})
    def individual():
        a=e["actual"];assert a["matches"] and abs(math.fsum(x["square"] for x in a["contributions"])-a["distance"]**2)<1e-9
        assert abs(sum(x["percentage"] for x in a["contributions"])-100)<1e-9
        if name=="historique":assert e["segment"]["segment_start"]==int(top["feature_id"].split(":")[1])
        return {"id":top["id"],"score":a["recorded_score"],"recomputed":a["distance"],"error":a["absolute_error"],"associated_alerts":len(e["alerts"])}
    record(name+" individual contributions",individual)
    def simulation():
        values={x["key"]:x["raw"] for x in e["actual"]["contributions"]}
        base=dispatch({"action":"simulate","model":name,"id":top["id"],"values":values})["simulation"]
        assert math.isclose(base["distance"],e["actual"]["recorded_score"],abs_tol=1e-9)
        values[features[0]]+=float(std[0])*2.0
        expected=np.linalg.norm((np.array([values[k] for k in features])-mean)/std-centers,axis=1)
        simulated=dispatch({"action":"simulate","model":name,"id":top["id"],"values":values})["simulation"]
        assert simulated["cluster"]==int(np.argmin(expected)) and math.isclose(simulated["distance"],float(expected.min()),abs_tol=1e-9)
        other=(e["actual"]["cluster"]+1)%len(centers)
        alternative={k:float(v) for k,v in zip(features,mean+centers[other]*std)}
        at_center=dispatch({"action":"simulate","model":name,"id":top["id"],"values":alternative})["simulation"]
        assert at_center["cluster"]==other and at_center["distance"]<1e-9
        return {"baseline":base["distance"],"changed_distance":simulated["distance"],"changed_cluster":simulated["cluster"],"alternate_center_simulation":{"cluster":other,"distance":at_center["distance"]}}
    record(name+" simulation baseline and changed vector",simulation)
    def filtered():
        page=dispatch({"action":"list","model":name,"cluster":top["prediction"],"icao24":top["icao24"],"minScore":top["score_atypicite"]-1e-10,"limit":10})
        expect=sum(1 for i,row in enumerate(table["icao24"].to_pylist()) if row==top["icao24"] and pred[i]==top["prediction"] and scores[i]>=top["score_atypicite"]-1e-10)
        assert page["total"]==expect and page["items"][0]["id"]==top["id"]
        return {"count":expect,"id":top["id"]}
    record(name+" filter and ranking",filtered)
    def pca():
        m=dispatch({"action":"overview","model":name});points=m["projection"]["sample"]
        assert all(p["id"] for p in points)
        return {"sample":len(points),"identified":sum(bool(p["id"]) for p in points)}
    record(name+" PCA identity join",pca)
def invalid():
    for q in [{"action":"explain","model":"flux","id":"../secret"},{"action":"list","model":"historique","icao24":"' OR 1=1"},{"action":"simulate","model":"flux","id":"x","values":None}]:
        try:dispatch(q)
        except Invalid:continue
        raise AssertionError("Invalid request accepted")
    return {"rejected":3}
record("invalid inputs rejected",invalid)
assert all(r["status"]=="PASS" for r in results),results
