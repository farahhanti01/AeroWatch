"""Bounded geographic queries over the same versioned Gold snapshots as Analytics Studio."""
import datetime as dt
import json
import math
import sys
import time
from analytics_engine import snapshot,Invalid,require
from geo_grid import SIZES,indices_sql,geometry

FIELDS={"kind","shape","size","bounds","source","start","end","region","icao24","minAltitude","maxAltitude","minSpeed","maxSpeed","limit"}
def filters(q):
    require(isinstance(q,dict) and not set(q)-FIELDS,"Paramètres géographiques invalides")
    bounds=q.get("bounds",[-180,-90,180,90])
    require(isinstance(bounds,list) and len(bounds)==4 and all(type(v) in (float,int) and math.isfinite(v) for v in bounds),"Emprise invalide")
    w,s,e,n=bounds
    require(-180<=w<=180 and -180<=e<=180 and -90<=s<n<=90,"Emprise invalide")
    clauses=["latitude BETWEEN ? AND ?", "(longitude>=? OR longitude<=?)" if w>e else "longitude BETWEEN ? AND ?"]
    params=[s,n,w,e]
    for key,column in (("source","source"),("region","region_id"),("icao24","icao24")):
        v=q.get(key)
        if v:
            require(isinstance(v,str) and len(v)<=80,"Filtre invalide")
            if key=="source":require(v in ("historique","flux"),"Source invalide")
            if key=="icao24":
                import re
                require(re.fullmatch("[0-9a-f]{6}",v) is not None,"ICAO24 invalide")
            clauses.append(column+" = ?");params.append(v)
    dates={}
    for key,op in (("start",">="),("end","<=")):
        if q.get(key):
            try:v=dt.date.fromisoformat(q[key])
            except (TypeError,ValueError):raise Invalid("Date UTC invalide")
            dates[key]=v;clauses.append("CAST(position_at AS DATE) "+op+" ?");params.append(v)
    require(not("start" in dates and "end" in dates) or dates["start"]<=dates["end"],"Période UTC inversée")
    for key,column,op in (("minAltitude","altitude_m",">="),("maxAltitude","altitude_m","<="),("minSpeed","vitesse_m_s",">="),("maxSpeed","vitesse_m_s","<=")):
        if q.get(key) is not None:
            v=q[key];require(type(v) in (int,float) and math.isfinite(v) and -1000<=v<=100000,"Borne physique invalide")
            clauses.append(column+" "+op+" ?");params.append(v)
    for lo,hi in (("minAltitude","maxAltitude"),("minSpeed","maxSpeed")):
        require(q.get(lo) is None or q.get(hi) is None or q[lo]<=q[hi],"Bornes inversées")
    return " AND ".join(clauses),params

def rows(con,sql,params=None):
    c=con.execute(sql,params or [])
    return [dict(zip([x[0] for x in c.description],r)) for r in c.fetchall()]

def query(q):
    import duckdb
    require(isinstance(q,dict),"Requête invalide")
    kind=q.get("kind")
    require(kind in ("density","points","airports","segments"),"Opération géographique invalide")
    if kind=="airports":require(not set(q)-{"kind","bounds","limit"},"Filtres aéroport incompatibles")
    if kind=="segments":require(not set(q)-{"kind","icao24","source","limit"},"Filtres de segment incompatibles")
    where,params=filters(q)
    limit=q.get("limit",500);require(type(limit) is int and 1<=limit<=500,"Limite hors bornes")
    started=time.perf_counter()
    con=duckdb.connect(":memory:",config={"threads":"2","memory_limit":"512MB","enable_external_access":"false"})
    try:
        con.execute("SET TimeZone='UTC'")
        versions=snapshot("observations",con)
        if kind=="segments":
            versions.update(snapshot("history_scores",con));versions.update(snapshot("stream_scores",con))
        preparation=time.perf_counter()
        if kind=="airports":
            # Airport viewport only; never use observation filters on the reference table.
            w,s,e,n=q.get("bounds",[-180,-90,180,90])
            clause="latitude BETWEEN ? AND ? AND "+("(longitude>=? OR longitude<=?)" if w>e else "longitude BETWEEN ? AND ?")
            values=[s,n,w,e]
            total=rows(con,"SELECT count(*) AS n FROM dim_airport WHERE "+clause,values)[0]["n"]
            data=rows(con,"SELECT airport_id,ident,name,type,latitude,longitude,iso_country FROM dim_airport WHERE "+clause+" ORDER BY CASE type WHEN 'large_airport' THEN 0 WHEN 'medium_airport' THEN 1 ELSE 2 END,airport_id LIMIT ?",values+[limit])
            meta={"matched":total}
        elif kind=="segments":
            ident=q.get("icao24")
            predicate=" WHERE icao24=?" if ident else ""
            ids=[ident] if ident else []
            h=rows(con,"WITH ranked AS (SELECT * FROM historical_motion_scores"+predicate+" ORDER BY score_atypicite DESC,feature_id LIMIT 25) SELECT h.icao24,h.window_start,h.position_time,h.duration_s,h.feature_id,h.prediction,h.score_atypicite,h.estimated_ground_speed_mps,o.latitude,o.longitude FROM ranked h LEFT JOIN fact_flight_observation o ON o.icao24=h.icao24 AND o.position_time=h.position_time ORDER BY h.score_atypicite DESC",ids)
            f=rows(con,"SELECT icao24,CAST(debut_utc AS TIMESTAMP) AS debut_utc,CAST(fin_utc AS TIMESTAMP) AS fin_utc,latitude_arrivee AS latitude,longitude_arrivee AS longitude,latitude_depart,longitude_depart,prediction,score_atypicite,vitesse_moyenne_m_s FROM opensky_trajectory_scores"+predicate+" ORDER BY score_atypicite DESC LIMIT 25",ids)
            data=[{**r,"source":"historique"} for r in h]+[{**r,"source":"flux"} for r in f]
            if q.get("source"):data=[r for r in data if r["source"]==q["source"]]
            data=sorted(data,key=lambda r:r["score_atypicite"],reverse=True)[:limit]
            matched=sum(r["latitude"] is not None and r["longitude"] is not None for r in data)
            meta={"matched":len(data),"geolocated":matched,"sampling":"25 scores les plus élevés par modèle (maximum)"}
        else:
            base=" FROM fact_flight_observation WHERE "+where
            totals=rows(con,"SELECT count(*) AS observations,count(distinct icao24) AS aircraft"+base,params)[0]
            meta=totals
            if kind=="points":
                data=rows(con,"SELECT * EXCLUDE(rn) FROM (SELECT observation_id,icao24,position_time,position_at,longitude,latitude,callsign,altitude_m,vitesse_m_s,cap_deg,source,region_id,station_id,observed_at,weather_status,flink_decision,threshold_mps,airport_id,airport_distance_km,temp_c,row_number() OVER(PARTITION BY icao24 ORDER BY position_time DESC,observation_id) AS rn"+base+") WHERE rn=1 ORDER BY position_time DESC,icao24 LIMIT ?",params+[limit])
                meta["sampling"]="Dernière position observée de chaque appareil dans le périmètre ; tri UTC décroissant."
            else:
                shape=q.get("shape","hex");size=q.get("size",1)
                require(shape in ("square","hex") and type(size) in (float,int) and size in SIZES,"Grille non autorisée")
                x,y=indices_sql(shape,size)
                sql=f"WITH assigned AS (SELECT icao24,{x} AS q,{y} AS r"+base+"), grouped AS (SELECT q,r,count(*) AS observations,count(distinct icao24) AS aircraft FROM assigned GROUP BY q,r) SELECT *,count(*) OVER() AS total_cells FROM grouped ORDER BY observations DESC,q,r LIMIT ?"
                data=rows(con,sql,params+[limit])
                meta["cells"]=data[0]["total_cells"] if data else 0
                for row in data:
                    lon,lat,polygon=geometry(shape,size,row["q"],row["r"])
                    row.update(longitude=lon,latitude=lat,polygon=polygon,cell=f"{shape}:{size}:{row['q']}:{row['r']}")
                meta.update(shape=shape,size=size)
        return {"engine":"DuckDB "+duckdb.__version__,"versions":versions,"items":data,"total":meta,"returned":len(data),"query_ms":round((time.perf_counter()-preparation)*1000,1),"prepare_ms":round((preparation-started)*1000,1)}
    finally:con.close()
if __name__=="__main__":
    try:print(json.dumps(query(json.loads(sys.argv[1])),ensure_ascii=True,default=lambda v:v.isoformat()+"Z" if isinstance(v,dt.datetime) and v.tzinfo is None else str(v),allow_nan=False))
    except Invalid as e:print(json.dumps({"status":400,"error":str(e)},ensure_ascii=True))
    except Exception as e:
        print(type(e).__name__+": "+str(e),file=sys.stderr)
        print(json.dumps({"status":503,"error":"Analyse géographique indisponible."}))
