"""Read-only explanations of the two archived Spark MLlib K-means pipelines."""
import datetime as dt
import json
import math
import re
import sys
from pathlib import Path
import pyarrow.parquet as pq
from deltalake import DeltaTable
from analytics_engine import Invalid,require

ROOT=Path(__file__).resolve().parents[2]
DELTA=ROOT/"data/delta"
EXPORT=DELTA/"exports"
MODELS={
 "historique":{"run":"25c948cd18ab421f919ceb2719a7e8e8","experiment":"597878063464127573","folder":"sprint25","table":"historical_motion_scores","version":1,"summary":EXPORT/"bi/historical_ml_summary.json","pca":"pca_history.json"},
 "flux":{"run":"8e15b36b4733487e94785606b7aa7d69","experiment":"213202884033903391","folder":"sprint2","table":"opensky_trajectory_scores","version":6,"summary":ROOT/"audit/sprint2_5/evidence/streaming_ml_run2.json","pca":"pca_stream.json"}
}
LABELS={
 "estimated_ground_speed_mps":("Vitesse sol estimée","m/s"),"bearing_sin":("Sinus du cap","—"),"bearing_cos":("Cosinus du cap","—"),"turn_deg":("Variation de direction","°"),"estimated_acceleration_mps2":("Accélération estimée","m/s²"),"duration_s":("Durée mesurée","s"),"interval_irregularity":("Irrégularité temporelle","—"),
 "vitesse_moyenne_m_s":("Vitesse moyenne observée","m/s"),"altitude_moyenne_m":("Altitude moyenne observée","m"),"variation_altitude_m":("Variation altitude","m"),"variation_cap_deg":("Variation cap","°"),"variation_vitesse_m_s":("Variation vitesse","m/s"),"duree_s":("Durée segment","s"),"distance_km":("Distance segment","km")
}
def read_json(p):return json.loads(p.read_text(encoding="utf8"))
def vector(v):
    if v["type"]==1:return list(v["values"])
    if v["type"]==0:
        out=[0.0]*v["size"]
        for k,value in zip(v["indices"],v["values"]):out[k]=value
        return out
    raise RuntimeError("Vector representation unavailable")
def metadata(stage):
    return read_json(next(p for p in (stage/"metadata").glob("part-*") if p.is_file()))
def stage_data(stage):
    return [r for p in sorted((stage/"data").glob("*.parquet")) for r in pq.read_table(p).to_pylist()]
def model(name):
    require(isinstance(name,str) and name in MODELS,"Modèle non autorisé")
    spec=MODELS[name]
    stages=sorted((ROOT/"data/raw"/spec["folder"]/"models"/spec["run"]/"stages").iterdir())
    assembler,scaler,kmeans=(metadata(s) for s in stages)
    features=assembler["paramMap"]["inputCols"]
    scaler_params={**scaler["defaultParamMap"],**scaler["paramMap"]}
    params={**kmeans["defaultParamMap"],**kmeans["paramMap"]}
    require(params["distanceMeasure"]=="euclidean" and scaler_params["withMean"] and scaler_params["withStd"],"Pipeline non compatible")
    scaling=stage_data(stages[1])[0]
    mean,std=vector(scaling["mean"]),vector(scaling["std"])
    centers={int(r["clusterIdx"]):vector(r["clusterCenter"]) for r in stage_data(stages[2])}
    require(len(features)==len(mean)==len(std) and all(len(v)==len(features) for v in centers.values()),"Dimensions du modèle incohérentes")
    require(len(centers)==params["k"],"Nombre de centres incohérent")
    summary=read_json(spec["summary"])
    require(summary["run_id"]==spec["run"],"Run incohérent")
    param_root=ROOT/"data/mlflow"/spec["experiment"]/spec["run"]/"params"
    run_params={p.name:p.read_text(encoding="utf8").strip() for p in param_root.iterdir() if p.name in {"seed","cutoff_epoch","delta_version","feature_version","train_before","validation_before","selected_k","k_retenu","filter"}}
    return {"source":name,"run_id":spec["run"],"experiment":spec["experiment"],"version":spec["version"],"table":spec["table"],"features":features,"mean":mean,"std":std,"centers":centers,"params":{"k":params["k"],"seed":params["seed"],"maxIter":params["maxIter"],"distanceMeasure":params["distanceMeasure"],"withMean":True,"withStd":True},"run_params":run_params,"summary":summary}
def iso(value):
    if isinstance(value,dt.datetime):
        if value.tzinfo is None:value=value.replace(tzinfo=dt.timezone.utc)
        return value.astimezone(dt.timezone.utc).isoformat().replace("+00:00","Z")
    return dt.datetime.fromtimestamp(value,dt.timezone.utc).isoformat().replace("+00:00","Z")
def canonical(r,name):
    if name=="historique":return r["feature_id"]
    return "|".join([r["icao24"],iso(r["debut_utc"]),iso(r["fin_utc"])])
def episode(r,name):
    start,end=(int(r["window_start"]),int(r["position_time"])) if name=="historique" else (int(r["debut_utc"].timestamp()),int(r["fin_utc"].timestamp()))
    return {"id":canonical(r,name),"source":name,"icao24":r["icao24"],"prediction":int(r["prediction"]),"score_atypicite":float(r["score_atypicite"]),"segment_start":start,"segment_end":end,"start_utc":iso(start),"end_utc":iso(end),"feature_id":r.get("feature_id"),"window_start":start if name=="historique" else None,"position_time":end,"debut_utc":iso(start) if name=="flux" else None,"fin_utc":iso(end) if name=="flux" else None}
def scores(name):
    spec=MODELS[name]
    d=DeltaTable(str(DELTA/"gold"/spec["table"]),version=spec["version"])
    return d.to_pyarrow_table().to_pylist()
def track_for(icao24,cache):
    require(isinstance(icao24,str) and re.fullmatch(r"[0-9a-f]{6}",icao24),"ICAO24 invalide")
    if icao24 not in cache:
        path=EXPORT/"operations/web_index"/(icao24+".json")
        cache[icao24]=read_json(path) if path.is_file() else []
    return cache[icao24]
def locate(r,name,cache):
    item=episode(r,name)
    track=track_for(item["icao24"],cache)
    end=next((p for p in track if p["position_time"]==item["segment_end"] and p["source"]==name),None)
    item.update(latitude=end["latitude"] if end else r.get("latitude_arrivee"),longitude=end["longitude"] if end else r.get("longitude_arrivee"),observation_id=end["observation_id"] if end else None,has_track=any(p["source"]==name and item["segment_start"]<=p["position_time"]<=item["segment_end"] for p in track))
    return item
def resolve(rows,name,ident):
    require(isinstance(ident,str) and 0<len(ident)<=160,"Identifiant du segment invalide")
    matches=[r for r in rows if canonical(r,name)==ident]
    if not matches and name=="historique":
        matches=[r for r in rows if "|".join([r["icao24"],str(r["position_time"])])==ident]
    require(len(matches)==1,"Segment absent ou identifiant ambigu")
    return matches[0]
def contributions(m,values,cluster=None):
    require(len(values)==len(m["features"]) and all(type(v) in (int,float) and math.isfinite(v) and abs(v)<=1e9 for v in values),"Vecteur numérique invalide")
    scaled=[(v-u)/s if s!=0 else 0.0 for v,u,s in zip(values,m["mean"],m["std"])]
    distances={k:math.sqrt(math.fsum((v-c)**2 for v,c in zip(scaled,center))) for k,center in m["centers"].items()}
    nearest=min(distances,key=lambda k:(distances[k],k))
    cluster=nearest if cluster is None else cluster
    require(cluster in m["centers"],"Cluster invalide")
    center=m["centers"][cluster]
    squares=[(v-c)**2 for v,c in zip(scaled,center)]
    total=math.fsum(squares)
    details=[]
    for i,f in enumerate(m["features"]):
        label,unit=LABELS.get(f,(f,"—"))
        details.append({"key":f,"label":label,"unit":unit,"raw":values[i],"mean":m["mean"][i],"std":m["std"][i],"standardized":scaled[i],"centroid":center[i],"difference":scaled[i]-center[i],"square":squares[i],"percentage":100*squares[i]/total if total else 0.0})
    return {"cluster":cluster,"nearest":nearest,"distance":math.sqrt(total),"squared_distance":total,"distances":distances,"contributions":details}
def explain(name,ident,simulation=None):
    m=model(name);r=resolve(scores(name),name,ident)
    values=[r[k] for k in m["features"]]
    actual=contributions(m,values,int(r["prediction"]))
    actual["recorded_score"]=float(r["score_atypicite"])
    actual["absolute_error"]=abs(actual["recorded_score"]-actual["distance"])
    actual["matches"]=actual["absolute_error"]<=1e-9 and actual["nearest"]==actual["cluster"]
    item=locate(r,name,{})
    track=track_for(r["icao24"],{})
    observed=[p for p in track if p["source"]==name and item["segment_start"]<=p["position_time"]<=item["segment_end"]]
    ids={p["observation_id"] for p in observed}
    alerts=[a for a in read_json(EXPORT/"operations/alerts.json") if a["observation_id"] in ids]
    response={"segment":item,"actual":actual,"features":m["features"],"run_id":m["run_id"],"version":m["version"],"alerts":alerts,"observed_positions":len(observed)}
    if simulation is not None:
        require(isinstance(simulation,dict) and set(simulation)==set(m["features"]),"Variables de simulation incompatibles")
        response["simulation"]=contributions(m,[simulation[k] for k in m["features"]])
    return response
def list_segments(name,q):
    rows=scores(name)
    cluster=q.get("cluster");ident=q.get("icao24");start=q.get("start");end=q.get("end");minimum=q.get("minScore");maximum=q.get("maxScore")
    require(cluster is None or type(cluster) is int and cluster in model(name)["centers"],"Cluster invalide")
    require(not ident or isinstance(ident,str) and re.fullmatch("[0-9a-f]{6}",ident),"ICAO24 invalide")
    for val in (minimum,maximum):require(val is None or type(val) in (int,float) and math.isfinite(val) and val>=0,"Score invalide")
    require(minimum is None or maximum is None or minimum<=maximum,"Bornes de score inversées")
    for val in (start,end):
        if val:
            try:require(isinstance(val,str) and len(val)==10 and dt.date.fromisoformat(val),"Date invalide")
            except ValueError:raise Invalid("Date invalide")
    require(not(start and end) or start<=end,"Période inversée")
    selected=[]
    for r in rows:
        if cluster is not None and r["prediction"]!=cluster or ident and r["icao24"]!=ident:continue
        if minimum is not None and r["score_atypicite"]<minimum or maximum is not None and r["score_atypicite"]>maximum:continue
        date=iso(r["position_time"] if name=="historique" else r["fin_utc"])[:10]
        if start and date<start or end and date>end:continue
        selected.append(r)
    selected.sort(key=lambda r:(-r["score_atypicite"],canonical(r,name)))
    page,limit=q.get("page",1),q.get("limit",20)
    require(type(page) is int and 1<=page<=10000 and type(limit) is int and 1<=limit<=100,"Pagination invalide")
    cache={}
    items=[locate(r,name,cache) for r in selected[(page-1)*limit:page*limit]]
    return {"items":items,"total":len(selected),"page":page,"limit":limit,"version":MODELS[name]["version"]}
def overview(name):
    m=model(name);r=scores(name)
    projection=read_json(EXPORT/"operations/web_index"/MODELS[name]["pca"])
    require(projection["version"]==m["version"],"Projection PCA incohérente")
    lookup={}
    for row in r:
        key=(row["icao24"],row["prediction"],row["score_atypicite"])
        lookup.setdefault(key,[]).append(row)
    enriched=[]
    for point in projection["sample"]:
        candidates=lookup.get((point["icao24"],point["prediction"],point["score"]),[])
        enriched.append({**point,"id":canonical(candidates[0],name) if len(candidates)==1 else None})
    projection["sample"]=enriched
    m["projection"]=projection
    m["scored_count"]=len(r)
    return m
def dispatch(q):
    require(isinstance(q,dict),"Requête invalide")
    action=q.get("action");name=q.get("model")
    require(isinstance(name,str) and name in MODELS,"Modèle non autorisé")
    allowed={"overview":{"action","model"},"list":{"action","model","cluster","icao24","start","end","minScore","maxScore","page","limit"},"explain":{"action","model","id"},"simulate":{"action","model","id","values"}}
    require(isinstance(action,str) and action in allowed and not set(q)-allowed[action],"Action invalide")
    if action=="overview":return overview(name)
    if action=="list":return list_segments(name,q)
    if action=="simulate":require(isinstance(q.get("values"),dict),"Variables manquantes")
    return explain(name,q.get("id"),q.get("values") if action=="simulate" else None)
if __name__=="__main__":
    try:print(json.dumps(dispatch(json.loads(sys.argv[1])),ensure_ascii=True,allow_nan=False,default=str))
    except Invalid as exc:print(json.dumps({"status":400,"error":str(exc)},ensure_ascii=True))
    except Exception as exc:
        print(type(exc).__name__+": "+str(exc),file=sys.stderr)
        print(json.dumps({"status":503,"error":"Artefact ML ou données de score indisponibles."}))
