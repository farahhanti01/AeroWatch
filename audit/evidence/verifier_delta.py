"""Read-only independent Delta checks for the AeroWatch recipe."""
import sys
import json
from pathlib import Path
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("AeroWatch recipe checks").config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "8").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
base = "/app/data/delta"
def table(path):
    return spark.read.format("delta").load(f"{base}/{path}")
def version(path):
    return spark.sql(f"DESCRIBE HISTORY delta.`{base}/{path}`").select("version", "operation").first().asDict()
def fingerprint(frame):
    packed = F.to_json(F.struct(*[F.col(c) for c in frame.columns]), {"ignoreNullFields":"false"})
    return frame.select(F.xxhash64(packed).alias("hash")).agg(F.count("*").alias("n"), F.sum(F.col("hash").cast("decimal(38,0)")).alias("sum_hash"),F.min("hash").alias("min_hash"),F.max("hash").alias("max_hash")).first().asDict()
def diff(left, right):
    return left.exceptAll(right).count() + right.exceptAll(left).count()
mode = sys.argv[1]
result = {}
try:
    if mode == "batch":
        h = table("bronze/opensky_history")
        csv = spark.read.option("header",True).csv("/app/data/samples/opensky_aviation_dataset.csv")
        result = {"version": version("bronze/opensky_history"),"schema": h.dtypes, "csv_count": csv.count(),"bronze_count":h.count(),"metadata_count":h.filter("source_file = 'opensky_aviation_dataset.csv' and ingested_at is not null").count(),"csv_bronze_diff":diff(h.select(*csv.columns),csv),"fingerprint":fingerprint(h.select(*csv.columns))}
    elif mode == "stream":
        b = table("bronze/opensky_stream")
        result = {"version":version("bronze/opensky_stream"),"count":b.count(),"schema":b.dtypes,"duplicate_offsets":b.groupBy("topic","partition","offset").count().filter("count>1").count(),"offsets":[r.asDict() for r in b.groupBy("topic","partition").agg(F.min("offset").alias("min"),F.max("offset").alias("max"),F.count("*").alias("count")).collect()],"fingerprint":fingerprint(b)}
    elif mode == "lakehouse":
        for path in ["bronze/opensky_history","bronze/opensky_stream","silver/opensky_history","silver/opensky_stream","quarantine/opensky_history","quarantine/opensky_stream","silver/opensky_observations","gold/opensky_hourly_kpis","gold/opensky_hourly_zone_kpis","gold/opensky_trajectory_segments","gold/opensky_trajectory_scores","test/quarantine_check/silver","test/quarantine_check/rejets"]:
            if not Path(f"{base}/{path}/_delta_log").is_dir():
                result[path] = {"present":False}
                continue
            frame = table(path)
            result[path] = {"present":True,"version":version(path),"schema":frame.dtypes,"fingerprint":fingerprint(frame)}
        silver=table("silver/opensky_observations")
        result["silver_duplicates"]=silver.groupBy("icao24","position_time").count().filter("count>1").count()
        result["silver_sources"]=[r.asDict() for r in silver.groupBy("source").count().collect()]
        h=table("silver/opensky_history").select("icao24","position_time")
        s=table("silver/opensky_stream").select("icao24","position_time")
        result["union_distinct_keys"]=h.union(s).distinct().count()
        result["overlap_keys"]=h.distinct().intersect(s.distinct()).count()
        result["invalid_coordinates"]=silver.where("latitude is null or longitude is null or latitude < -90 or latitude > 90 or longitude < -180 or longitude > 180").count()
        hour = F.date_trunc("hour",F.col("position_at")).alias("heure_utc")
        for path, zones in [("gold/opensky_hourly_kpis",False),("gold/opensky_hourly_zone_kpis",True)]:
            if not Path(f"{base}/{path}/_delta_log").is_dir():
                continue
            group = [hour]
            if zones:
                group += [F.floor("latitude").cast("int").alias("latitude_sud"), F.floor("longitude").cast("int").alias("longitude_ouest")]
            ref=silver.groupBy(*group).agg(F.count("*").alias("nb_positions"),F.countDistinct("icao24").alias("nb_appareils_distincts"),F.count("vitesse_m_s").alias("nb_positions_avec_vitesse"),F.round(F.avg("vitesse_m_s"),2).alias("vitesse_moyenne_m_s"))
            actual=table(path)
            result[path]["independent_diff"]=diff(actual,ref.select(*actual.columns))
        if Path(f"{base}/gold/opensky_trajectory_segments/_delta_log").is_dir():
            segments=table("gold/opensky_trajectory_segments")
            complete=segments.dropna(subset=["vitesse_moyenne_m_s","altitude_moyenne_m","variation_altitude_m","variation_cap_deg"])
            result["complete_segments"]=complete.count()
            cut=complete.select(F.col("fin_utc").cast("long").alias("fin")).approxQuantile("fin",[0.8],0)
            if cut:
                result["cutoff"]=int(cut[0])
                result["train"]=complete.filter(F.col("fin_utc").cast("long")<int(cut[0])).count()
                result["test"]=complete.filter(F.col("debut_utc").cast("long")>=int(cut[0])).count()
        if len(sys.argv)>3:
            day=sys.argv[3]
            observations=silver.filter(F.to_date("position_at")==day)
            result["dashboard_reference"]=observations.agg(F.count("*").alias("positions"),F.countDistinct("icao24").alias("aircraft"),F.max("position_time").alias("latest")).first().asDict()
            result["dashboard_date"]=day
    else:
        raise ValueError(mode)
    Path(sys.argv[2]).write_text(json.dumps(result,default=str,indent=2),encoding="utf-8")
    print("RECIPE_RESULT", json.dumps(result,default=str))
finally:
    spark.stop()
