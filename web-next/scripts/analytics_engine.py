"""Bounded read-only analytical queries over versioned AeroWatch snapshots."""
import datetime as dt
import json
import math
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DELTA = ROOT / "data/delta"
BI = DELTA / "exports/bi"
PARQUET = BI / "powerbi_parquet"
MAX_ROWS = 500

def dim(label, sql, kind="category"):
    return {"label": label, "sql": sql, "kind": kind}

def metric(label, sql, unit, ops):
    return {"label": label, "sql": sql, "unit": unit, "ops": ops}

NUMERIC = ["avg", "min", "max", "count", "p25", "p50", "p75", "p95", "p99"]
TEMPORAL = {
    "month": dim("Mois UTC", "strftime(ts, '%Y-%m')", "time"),
    "day": dim("Jour UTC", "strftime(ts, '%Y-%m-%d')", "time"),
    "hour": dim("Heure UTC", "strftime(ts, '%Y-%m-%d %H:00')", "time"),
    "hour_of_day": dim("Heure de la journée UTC", "extract(hour from ts)", "time"),
}
COMMON = {"source": dim("Source","source"), "icao24": dim("ICAO24","icao24")}
LOCATION = {"region": dim("Région 1°","region_id"), "airport": dim("Aéroport (ID)","airport_id")}
OBS = {
    "label": "Observations de vol · Gold", "grain": "Une observation unique",
    "table": "fact_flight_observation", "storage": "parquet",
    "from": "fact_flight_observation o LEFT JOIN dim_airport a ON o.airport_id = a.airport_id",
    "select": "o.*, o.position_at AS ts, a.iso_country AS airport_country, a.name AS airport_name",
    "dimensions": {**TEMPORAL, **COMMON, **LOCATION, "airport_country": dim("Pays de l’aéroport proche","airport_country"),
      "weather_status":dim("État météo","weather_status"),"station":dim("Station METAR","station_id"),
      "speed_bin":dim("Vitesse observée · classes 25 m/s","floor(vitesse_m_s/25)*25","bin"),
      "altitude_bin":dim("Altitude observée · classes 1 000 m","floor(altitude_m/1000)*1000","bin")},
    "measures": {
        "positions":metric("Observations","*","observations",["count"]),
        "aircraft":metric("Appareils distincts","icao24","appareils",["distinct"]),
        "speed":metric("Vitesse observée","vitesse_m_s","m/s",NUMERIC),
        "altitude":metric("Altitude observée","altitude_m","m",NUMERIC),
        "weather_matches":metric("Observations avec météo","CASE WHEN weather_status='MATCHED' THEN 1 ELSE 0 END","observations",["sum","rate"]),
        "airport_matches":metric("Observations avec aéroport","CASE WHEN airport_id IS NOT NULL THEN 1 ELSE 0 END","observations",["sum","rate"]),
        "temp":metric("Température associée","temp_c","°C",NUMERIC),
        "visibility":metric("Visibilité associée","visibility_m","m",NUMERIC),
    },
    "filters": {"source":"source","region":"region_id","icao24":"icao24","airport":"airport_id","airport_country":"airport_country","weather_status":"weather_status","station":"station_id","geo_cell":"geo_cell","geo_bbox":"geo_bbox","geo_min_alt":"altitude_m","geo_max_alt":"altitude_m","geo_min_speed":"vitesse_m_s","geo_max_speed":"vitesse_m_s"},
}
ANOM = {
    "label":"Anomalies · Gold", "grain":"Un événement anomalie", "table":"fact_flight_anomalies","storage":"parquet",
    "from":"fact_flight_anomalies n LEFT JOIN fact_flight_observation o ON n.observation_id=o.observation_id",
    "select":"n.*, coalesce(o.position_at, CAST(to_timestamp(n.time_id) AS TIMESTAMP)) AS ts, o.source AS source",
    "dimensions":{**TEMPORAL,**COMMON,**LOCATION,"type":dim("Type anomalie","anomaly_type")},
    "measures":{"events":metric("Événements","*","événements",["count"]),"aircraft":metric("Appareils distincts","icao24","appareils",["distinct"]),
                "speed":metric("Vitesse observée","observed_speed_mps","m/s",NUMERIC),"threshold":metric("Seuil Flink","threshold_mps","m/s",NUMERIC),
                "score":metric("Distance ML","score_atypicite","distance standardisée",NUMERIC)},
    "filters":{"source":"source","icao24":"icao24","region":"region_id","airport":"airport_id","type":"anomaly_type"}
}
WINDOWS = {
    "label":"Fenêtres Flink · Gold","grain":"Une fenêtre émise ; les distincts par fenêtre sont non additifs","table":"fact_flink_windows","storage":"parquet",
    "from":"fact_flink_windows","select":"*, CAST(to_timestamp(window_start_ms/1000.0) AS TIMESTAMP) AS ts",
    "dimensions":{**TEMPORAL,"zone":dim("Zone","zone"),"window":dim("Durée fenêtre (min)","window_minutes"),"origin":dim("Provenance","data_origin")},
    "measures":{"windows":metric("Fenêtres","*","fenêtres",["count"]),"positions":metric("Positions par fenêtre","position_count","observations/fenêtre",["avg","min","max","p50","p95"]),
                "aircraft":metric("Appareils par fenêtre","distinct_aircraft","appareils/fenêtre",["avg","min","max","p50","p95"]),
                "speed":metric("Vitesse moyenne par fenêtre","average_speed_mps","m/s",["avg","min","max","count"])},
    "filters":{"window":"window_minutes","zone":"zone","origin":"data_origin"}
}
def score_dataset(historical):
    table = "historical_motion_scores" if historical else "opensky_trajectory_scores"
    speed = "estimated_ground_speed_mps" if historical else "vitesse_moyenne_m_s"
    timestamp = "CAST(to_timestamp(position_time) AS TIMESTAMP)" if historical else "fin_utc"
    source = "historique" if historical else "flux"
    measures = {
        "segments":metric("Segments évalués","*","segments",["count"]),
        "aircraft":metric("Appareils distincts","icao24","appareils",["distinct"]),
        "score":metric("Distance au centroïde","score_atypicite","distance standardisée",NUMERIC),
        "speed":metric("Vitesse géodésique estimée" if historical else "Vitesse moyenne observée",speed,"m/s",NUMERIC),
        "duration":metric("Durée segment","duration_s" if historical else "duree_s","s",NUMERIC)
    }
    return {"label":"Scores ML historiques · Gold" if historical else "Scores ML streaming · Gold",
            "grain":"Un segment évalué par ce modèle","table":table,"storage":"delta",
            "from":table,"select":f"*, {timestamp} AS ts, '{source}' AS source",
            "dimensions":{**TEMPORAL,**COMMON,"cluster":dim("Cluster","prediction"),"score_bin":dim("Distance · classes de 0,5","floor(score_atypicite*2)/2","bin")},
            "measures":measures,"filters":{"source":"source","icao24":"icao24","cluster":"prediction"}}
DATASETS = {"observations":OBS,"anomalies":ANOM,"windows":WINDOWS,"history_scores":score_dataset(True),"stream_scores":score_dataset(False)}
AGG_LABELS={"count":"Nombre","distinct":"Distincts","sum":"Somme","avg":"Moyenne","min":"Minimum","max":"Maximum","p25":"P25","p50":"P50","p75":"P75","p95":"P95","p99":"P99","rate":"Taux"}
FILTER_LABELS={"source":"Source","icao24":"ICAO24","region":"Région (ex. 33:-8)","airport":"ID aéroport","airport_country":"Pays (ISO)","weather_status":"État météo","station":"Station ICAO","type":"Type anomalie","window":"Durée fenêtre (min)","zone":"Zone","origin":"Provenance","cluster":"Cluster","geo_cell":"Cellule géographique","geo_bbox":"Emprise W,S,E,N","geo_min_alt":"Altitude min (m)","geo_max_alt":"Altitude max (m)","geo_min_speed":"Vitesse min (m/s)","geo_max_speed":"Vitesse max (m/s)"}
allowed_fields={"dataset","dimensions","measures","filters","start","end","sort","limit","analysis","compareStart","compareEnd"}
class Invalid(ValueError):
    pass

def require(ok,message):
    if not ok: raise Invalid(message)

def catalog():
    return {"engine":"DuckDB", "maxRows":MAX_ROWS, "aggregations":AGG_LABELS,"filterLabels":FILTER_LABELS,
            "datasets":{key:{"label":d["label"],"grain":d["grain"],"table":d["table"],"dimensions":{k:{x:v[x] for x in ("label","kind")} for k,v in d["dimensions"].items()},
                             "measures":{k:{x:v[x] for x in ("label","unit","ops")} for k,v in d["measures"].items()},"filters":list(d["filters"])} for key,d in DATASETS.items()}}

def date_value(value):
    require(isinstance(value,str) and len(value)==10,"Date UTC invalide")
    try: return dt.date.fromisoformat(value)
    except ValueError: raise Invalid("Date UTC invalide")

def validate(q):
    require(isinstance(q,dict) and not set(q)-allowed_fields,"Paramètres de requête non autorisés")
    name=q.get("dataset")
    require(isinstance(name,str) and name in DATASETS,"Dataset non autorisé")
    d=DATASETS[name]
    dimensions=q.get("dimensions",[])
    require(isinstance(dimensions,list) and len(dimensions)<=3 and all(isinstance(k,str) and k in d["dimensions"] for k in dimensions) and len(set(dimensions))==len(dimensions),"Dimensions incompatibles")
    measures=q.get("measures",[])
    require(isinstance(measures,list) and 1<=len(measures)<=6,"Choisir une à six mesures")
    for m in measures:
        require(isinstance(m,dict) and set(m)=={"field","agg"} and isinstance(m["field"],str) and m["field"] in d["measures"],"Mesure non autorisée")
        require(m["agg"] in d["measures"][m["field"]]["ops"],"Agrégation incompatible")
    filters=q.get("filters",{})
    require(isinstance(filters,dict) and not set(filters)-set(d["filters"]),"Filtre incompatible")
    for k,v in filters.items():
        require(isinstance(v,str) and 0<len(v)<=100,"Valeur de filtre invalide")
        if k=="geo_bbox":
            try:w,s,e,n=map(float,v.split(","))
            except (ValueError,TypeError):raise Invalid("Emprise invalide")
            require(-180<=w<=180 and -180<=e<=180 and -90<=s<n<=90,"Emprise invalide")
        if k in ("geo_min_alt","geo_max_alt","geo_min_speed","geo_max_speed"):
            try: number=float(v)
            except ValueError:raise Invalid("Borne invalide")
            require(math.isfinite(number) and -1000<=number<=100000,"Borne invalide")
        if k=="icao24":
            import re
            require(re.fullmatch(r"[0-9a-f]{6}",v) is not None,"ICAO24 invalide")
        if k=="source":require(v in ("flux","historique"),"Source invalide")
        if k=="geo_cell":
            from geo_grid import SIZES
            try: shape,size,x,y=v.split(":");size=float(size);x=int(x);y=int(y)
            except (ValueError,TypeError):raise Invalid("Cellule géographique invalide")
            require(shape in ("hex","square") and size in SIZES and abs(x)<=2000 and abs(y)<=2000,"Cellule géographique invalide")
        if k=="window":require(v in ("5","15","60"),"Fenêtre invalide")
        if k in ("airport","cluster"):require(v.isdigit() and len(v)<=12,"Identifiant numérique invalide")
    if name=="windows":require("window" in filters,"Sélectionner une seule durée de fenêtre")
    start=date_value(q["start"]) if q.get("start") else None
    end=date_value(q["end"]) if q.get("end") else None
    require(not(start and end) or start<=end,"Période inversée")
    limit=q.get("limit",100);require(type(limit) is int and 1<=limit<=MAX_ROWS,"Top N hors limite")
    sort=q.get("sort","value_desc");require(sort in ("value_desc","value_asc","dimension_asc","dimension_desc"),"Tri non autorisé")
    analysis=q.get("analysis","group");require(analysis in ("group","rolling","compare","rank"),"Analyse non autorisée")
    if analysis=="rolling":
        require(name=="observations" and dimensions==["source","day"] and measures==[{"field":"positions","agg":"count"}],"Moyenne mobile : source, jour et nombre d’observations requis")
    if analysis=="compare":
        require(name=="observations" and not dimensions and "source" in filters and start and end,"Comparaison : même source et deux périodes requises")
        a,b=date_value(q.get("compareStart")),date_value(q.get("compareEnd"))
        require(a<=b and (end<a or b<start) and (end-start)==(b-a),"Périodes distinctes de même durée requises")
    return name,d,dimensions,measures,filters,start,end,limit,sort,analysis

def aggregate(m,d):
    spec=d["measures"][m["field"]];expr=spec["sql"];op=m["agg"]
    if op=="distinct":return f"COUNT(DISTINCT {expr})"
    if op=="rate":return f"100.0 * SUM({expr}) / NULLIF(COUNT(*),0)"
    if op.startswith("p"):return f"quantile_cont({expr}, {int(op[1:])/100})"
    return f"{op.upper()}({expr})"

def snapshot(name, con):
    import pyarrow.parquet as pq
    from deltalake import DeltaTable
    manifest=json.loads((BI/"manifest.json").read_text(encoding="utf8"))
    catalog_json=json.loads((DELTA/"exports/operations/catalog.json").read_text(encoding="utf8"))
    versions={}
    d=DATASETS[name]
    tables=[d["table"]]
    if name=="observations":tables.append("dim_airport")
    if name=="anomalies":tables.append("fact_flight_observation")
    for table in tables:
        if table in manifest:
            info=manifest[table];file=PARQUET/(table+".parquet");parquet=pq.ParquetFile(file)
            require(parquet.metadata.num_rows==info["rows"] and parquet.schema_arrow.names==[f[0] for f in info["schema"]],"Export incohérent avec son manifeste")
            data=parquet.read();versions[table]={"version":info["version"],"rows":info["rows"],"storage":"Parquet export versionné"}
        else:
            info=next(x for x in catalog_json["tables"] if x["table"]=="gold/"+table)
            delta=DeltaTable(str(DELTA/"gold"/table),version=info["version"])
            data=delta.to_pyarrow_table()
            require(data.num_rows==info["rows"],"Snapshot Delta incohérent")
            versions[table]={"version":delta.version(),"rows":data.num_rows,"storage":"Delta-rs"}
        con.register(table,data)
    return versions

def query(q):
    import duckdb
    name,d,dimensions,measures,filters,start,end,limit,sort,analysis=validate(q)
    started=time.perf_counter()
    con=duckdb.connect(":memory:",config={"threads":"2","memory_limit":"512MB","enable_external_access":"false"})
    try:
        con.execute("SET TimeZone='UTC'")
        versions=snapshot(name,con)
        setup=time.perf_counter()
        pieces=[];params=[]
        for k,v in filters.items():
            if k=="geo_cell":
                from geo_grid import indices_sql
                shape,size,x,y=v.split(":");qx,ry=indices_sql(shape,float(size))
                pieces.extend([f"{qx} = ?",f"{ry} = ?"]);params.extend([int(x),int(y)])
            elif k=="geo_bbox":
                w,s,e,n=map(float,v.split(","));pieces.extend(["latitude BETWEEN ? AND ?", "(longitude>=? OR longitude<=?)" if w>e else "longitude BETWEEN ? AND ?"]);params.extend([s,n,w,e])
            elif k in ("geo_min_alt","geo_max_alt","geo_min_speed","geo_max_speed"):
                op=">=" if "_min_" in k else "<=";pieces.append(f"{d['filters'][k]} {op} ?");params.append(float(v))
            else:
                pieces.append(f"{d['filters'][k]} = ?")
                params.append(int(v) if k in ("airport","cluster","window") else v)
        if analysis!="compare":
            if start:pieces.append("CAST(ts AS DATE) >= ?");params.append(start)
            if end:pieces.append("CAST(ts AS DATE) <= ?");params.append(end)
        cols=[{"key":k,"label":d["dimensions"][k]["label"],"kind":d["dimensions"][k]["kind"]} for k in dimensions]
        selectors=[d["dimensions"][k]["sql"]+' AS "'+k+'"' for k in dimensions]
        if analysis=="compare":
            a,b=date_value(q["compareStart"]),date_value(q["compareEnd"])
            selectors=["CASE WHEN CAST(ts AS DATE) BETWEEN ? AND ? THEN 'Période A' ELSE 'Période B' END AS period"]
            # CASE placeholder occurs before WHERE placeholders.
            params=[start,end]+params+[start,end,a,b]
            pieces.append("(CAST(ts AS DATE) BETWEEN ? AND ? OR CAST(ts AS DATE) BETWEEN ? AND ?)")
            dimensions=["period"];cols=[{"key":"period","label":"Période","kind":"category"}]
        for i,m in enumerate(measures):
            spec=d["measures"][m["field"]];key=f"m{i}";op=m["agg"]
            selectors.append(aggregate(m,d)+" AS "+key)
            cols.append({"key":key,"label":AGG_LABELS[op]+" · "+spec["label"],"unit":"%" if op=="rate" else ("lignes mesurées" if op=="count" and spec["sql"]!="*" else spec["unit"]),"kind":"measure"})
            if op not in ("count","distinct","rate","sum"):
                selectors.append(f"COUNT({spec['sql']}) AS n{i}")
                cols.append({"key":f"n{i}","label":"Effectif valide · "+spec["label"],"unit":"lignes","kind":"measure"})
            if op=="rate":
                selectors.extend([f"SUM({spec['sql']}) AS matched{i}",f"COUNT(*) AS n{i}"])
                cols.extend([{"key":f"matched{i}","label":"Numérateur · "+spec["label"],"unit":"observations","kind":"measure"},{"key":f"n{i}","label":"Dénominateur · "+spec["label"],"unit":"observations","kind":"measure"}])
        if analysis=="compare":
            selectors.append("COUNT(DISTINCT CAST(ts AS DATE)) AS observed_days")
            cols.append({"key":"observed_days","label":"Jours effectivement observés","unit":"jours","kind":"measure"})
        selectors.append("COUNT(*) AS row_count")
        cols.append({"key":"row_count","label":"Lignes du groupe","unit":"lignes","kind":"measure"})
        grouped="SELECT "+", ".join(selectors)+" FROM base"+(" WHERE "+" AND ".join(pieces) if pieces else "")+(" GROUP BY "+", ".join(str(i+1) for i in range(len(dimensions))) if dimensions else "")
        sql=f"WITH base AS (SELECT {d['select']} FROM {d['from']}), grouped AS ({grouped}) "
        if analysis=="rolling":
            sql+="SELECT *, AVG(m0) OVER(PARTITION BY source ORDER BY day ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) AS moving_avg, LAG(m0) OVER(PARTITION BY source ORDER BY day) AS previous_observed_day FROM grouped ORDER BY source,day LIMIT ?"
            cols.extend([{"key":"moving_avg","label":"Moyenne 7 jours observés","unit":"observations","kind":"measure"},{"key":"previous_observed_day","label":"Jour observé précédent","unit":"observations","kind":"measure"}])
        elif analysis=="rank":
            sql+="SELECT *, DENSE_RANK() OVER(ORDER BY m0 DESC NULLS LAST) AS rank FROM grouped ORDER BY rank LIMIT ?"
            cols.append({"key":"rank","label":"Rang","unit":"rang","kind":"measure"})
        else:
            order="m0 DESC NULLS LAST" if sort=="value_desc" else "m0 ASC NULLS LAST" if sort=="value_asc" else ", ".join(f'"{k}" '+("ASC" if sort=="dimension_asc" else "DESC")+" NULLS LAST" for k in dimensions) or "m0"
            sql+=f"SELECT * FROM grouped ORDER BY {order} LIMIT ?"
        params.append(limit)
        cursor=con.execute(sql,params)
        rows=[dict(zip([x[0] for x in cursor.description],row)) for row in cursor.fetchall()]
        if analysis=="compare" and len(rows)!=2:
            raise Invalid("Comparaison indisponible : une période ne contient aucune observation.")
        elapsed=time.perf_counter()
        return {"engine":"DuckDB "+duckdb.__version__,"versions":versions,"duration_ms":round((elapsed-setup)*1000,1),"prepare_ms":round((setup-started)*1000,1),
                "rows":rows,"columns":cols,"count":len(rows),"limit":limit,"sql":sql,"parameters":params,
                "note":"Fenêtre de sept jours observés (pas nécessairement consécutifs), séparée par source." if analysis=="rolling" else "Périodes de même durée, jours réellement observés affichés ; aucune extrapolation." if analysis=="compare" else "Les mesures sont calculées sur les lignes observées. Les valeurs nulles restent absentes."}
    finally:con.close()

def main():
    try:
        result=catalog() if sys.argv[1]=="--catalog" else query(json.loads(sys.argv[1]))
        print(json.dumps(result,ensure_ascii=True,default=str,allow_nan=False))
    except Invalid as exc:
        print(json.dumps({"error":str(exc),"status":400},ensure_ascii=True))
    except Exception as exc:
        # Technical details stay local, never return filesystem paths to callers.
        print(type(exc).__name__+": "+str(exc),file=sys.stderr)
        print(json.dumps({"error":"Analyse indisponible ou export incohérent.","status":503},ensure_ascii=True))
if __name__=="__main__":main()
