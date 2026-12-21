"""Publish dimensional Gold, verify reference integrity and export BI datasets."""
import csv
import json
from pathlib import Path
from pyspark.sql import SparkSession, functions as F

BASE = "/app/data/delta"
OUT = Path(f"{BASE}/exports/bi")
spark = SparkSession.builder.appName("AeroWatch dimensional Gold").config(
    "spark.sql.session.timeZone","UTC").config("spark.sql.shuffle.partitions","8").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

def read(layer,name):
    return spark.read.format("delta").load(f"{BASE}/{layer}/{name}")

def save(frame,name):
    frame.write.format("delta").mode("overwrite").option("overwriteSchema","true").save(f"{BASE}/gold/{name}")

def check_key(frame,keys):
    if frame.where(F.col(keys[0]).isNull()).take(1):
        raise ValueError(f"Null key {keys}")
    if frame.groupBy(*keys).count().where("count > 1").take(1):
        raise ValueError(f"Duplicate key {keys}")

def check_fk(fact,dimension,key):
    if fact.where(F.col(key).isNotNull()).select(key).distinct().join(dimension.select(key),key,"left_anti").take(1):
        raise ValueError(f"Unmatched foreign key {key}")

def export(frame,name,keys):
    temp=OUT/f"{name}.csv.tmp"
    with temp.open("w",encoding="utf-8",newline="") as output:
        writer=csv.writer(output)
        writer.writerow(frame.columns)
        for row in frame.orderBy(*keys).toLocalIterator():
            writer.writerow([value.isoformat()+"Z" if hasattr(value,"hour") else value for value in row])
    temp.replace(OUT/f"{name}.csv")

try:
    observations=read("silver","flight_observations_enriched").withColumn(
        "time_id",F.floor(F.col("position_time")/3600).cast("long")*3600).cache()
    dim_time=observations.select("time_id").distinct().withColumn("hour_utc",F.timestamp_seconds("time_id")).withColumn(
        "date_utc",F.to_date("hour_utc")).withColumn("year",F.year("hour_utc")).withColumn("month",F.month("hour_utc")).withColumn("day",F.dayofmonth("hour_utc")).withColumn("hour",F.hour("hour_utc"))
    dim_region=observations.select("region_id",F.floor("latitude").alias("lat_cell"),F.floor("longitude").alias("lon_cell")).distinct()
    dim_airport=read("silver","airports")
    dim_aircraft=observations.groupBy("icao24").agg(F.min("position_at").alias("first_seen"),F.max("position_at").alias("last_seen"))
    fact=observations
    hourly=fact.groupBy("time_id").agg(F.count("*").alias("position_count"),F.countDistinct("icao24").alias("distinct_aircraft"),
        F.count("vitesse_m_s").alias("speed_count"),F.sum("vitesse_m_s").alias("speed_sum_mps"),F.avg("vitesse_m_s").alias("average_speed_mps"),
        F.count("airport_id").alias("airport_matches"),F.count("station_id").alias("weather_matches"))
    # Flink windows retain their own independently defined grain.
    windows=read("bronze","flink_events/traffic_windows").where("data_origin='raw_topic'")
    alerts=read("bronze","flink_events/alerts").where("data_origin='raw_topic'").select(
        F.col("event_id").alias("anomaly_id"),"observation_id",F.lit("FLINK_SPEED").alias("anomaly_type"),
        F.col("speed_mps").alias("observed_speed_mps"),"threshold_mps",F.lit(None).cast("double").alias("score_atypicite"))
    scores=read("gold","opensky_trajectory_scores").select(F.concat_ws(":",F.lower("icao24"),F.col("fin_utc").cast("long")).alias("observation_id"),
        F.col("score_atypicite"),F.col("debut_utc").cast("long").alias("segment_start"))
    scores=scores.select(F.concat_ws(":","observation_id","segment_start",F.lit("ML")).alias("anomaly_id"),"observation_id",
        F.lit("ML_ATYPICALITY").alias("anomaly_type"),F.lit(None).cast("double").alias("observed_speed_mps"),
        F.lit(None).cast("double").alias("threshold_mps"),"score_atypicite")
    anomalies=alerts.unionByName(scores).join(fact.select("observation_id","time_id","icao24","region_id","airport_id"),"observation_id","left")
    tables={"dim_time":(dim_time,["time_id"]),"dim_region":(dim_region,["region_id"]),"dim_airport":(dim_airport,["airport_id"]),
        "dim_aircraft":(dim_aircraft,["icao24"]),"fact_flight_observation":(fact,["observation_id"]),
        "fact_air_traffic_hourly":(hourly,["time_id"]),"fact_flight_anomalies":(anomalies,["anomaly_id"]),
        "fact_flink_windows":(windows,["event_id"])}
    for name,(frame,keys) in tables.items():
        check_key(frame,keys)
        save(frame,name)
    for dim,key in ((dim_time,"time_id"),(dim_region,"region_id"),(dim_airport,"airport_id"),(dim_aircraft,"icao24")):
        check_fk(fact,dim,key)
    check_fk(anomalies,fact,"observation_id")
    if anomalies.where("time_id IS NULL").take(1):
        raise ValueError("Anomaly without observation")
    # Independently aggregate the original Silver at the same grain.
    raw=read("silver","opensky_observations")
    independent=raw.groupBy((F.floor(F.col("position_time")/3600).cast("long")*3600).alias("time_id")).agg(
        F.count("*").alias("position_count"),F.countDistinct("icao24").alias("distinct_aircraft"),F.count("vitesse_m_s").alias("speed_count"))
    actual=read("gold","fact_air_traffic_hourly").select(*independent.columns)
    if independent.exceptAll(actual).count() or actual.exceptAll(independent).count():
        raise ValueError("KPI mismatch")
    OUT.mkdir(parents=True,exist_ok=True)
    manifest={}
    for name,(_,keys) in tables.items():
        frame=read("gold",name)
        export(frame,name,keys)
        manifest[name]={"rows":frame.count(),"key":keys,"schema":frame.dtypes,
                        "version":spark.sql(f"DESCRIBE HISTORY delta.`{BASE}/gold/{name}`").select("version").first()[0]}
    # Recent operational exports are real observations only, ordered by event time.
    operational=Path(f"{BASE}/exports/operations")
    operational.mkdir(parents=True,exist_ok=True)
    recent=fact.where("source='flux'").orderBy("position_time","icao24")
    for name,frame in (("positions",recent),("alerts",alerts),("windows",windows),("scores",scores)):
        path=operational/f"{name}.json"
        temp=path.with_suffix(".tmp")
        temp.write_text("["+ ",".join(frame.toJSON().collect()) +"]",encoding="utf-8")
        temp.replace(path)
    manifest["source_versions"]={name:spark.sql(f"DESCRIBE HISTORY delta.`{BASE}/{name}`").select("version").first()[0] for name in
        ("silver/opensky_observations","silver/flight_observations_enriched","silver/metar","silver/airports","bronze/flink_events/alerts","gold/opensky_trajectory_scores")}
    temporary=OUT/"manifest.json.tmp"
    temporary.write_text(json.dumps(manifest,indent=2),encoding="utf-8")
    temporary.replace(OUT/"manifest.json")
    print("GOLD_RESULT",json.dumps({k:v["rows"] for k,v in manifest.items() if "rows" in v}))
finally:
    spark.stop()
