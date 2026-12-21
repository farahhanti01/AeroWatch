"""Materialize frozen public airport and METAR inputs in Bronze and Silver."""
import json
from pathlib import Path
from pyspark.sql import SparkSession, Window, functions as F
from quality_gate import publish_validated

ROOT = Path("/app/data")
BASE = ROOT / "delta"
RAW = ROOT / "raw/sprint2"
spark = SparkSession.builder.appName("AeroWatch reference ingestion").config(
    "spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "8").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

def save(frame, layer, name):
    frame.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(str(BASE / layer / name))

def read(layer, name):
    return spark.read.format("delta").load(str(BASE / layer / name))

def split_quality(frame, valid, name):
    good = frame.where(F.coalesce(valid, F.lit(False)))
    bad = frame.where(~F.coalesce(valid, F.lit(False)))
    save(bad, "quarantine", name)
    return good

def airports():
    meta = json.loads((RAW / "airports.csv.json").read_text(encoding="utf-8"))
    frame = spark.read.option("header", True).option("multiLine", True).option("escape", '"').csv(str(RAW / "airports.csv"))
    for key, val in meta.items():
        frame = frame.withColumn("source_" + key, F.lit(val))
    save(frame.withColumn("ingested_at", F.current_timestamp()), "bronze", "ourairports")
    airports = frame.select(
        F.col("id").cast("long").alias("airport_id"), "ident", "name", "type",
        F.col("latitude_deg").cast("double").alias("latitude"),
        F.col("longitude_deg").cast("double").alias("longitude"),
        F.col("icao_code") if "icao_code" in frame.columns else F.lit(None).cast("string").alias("icao_code"),
        "gps_code",
        "iata_code", "iso_country", "iso_region", "municipality", "source_url", "source_sha256", "source_retrieved_at")
    # The ICAO field is distinct from the GPS identifier.
    airports = airports.withColumn("icao_code", F.when(F.col("icao_code").rlike("^[A-Z]{4}$"), F.col("icao_code")))
    valid = F.col("airport_id").isNotNull() & F.col("ident").isNotNull() & F.col("name").isNotNull() & F.col("latitude").between(-90,90) & F.col("longitude").between(-180,180)
    good = split_quality(airports, valid, "ourairports")
    if good.groupBy("airport_id").count().where("count > 1").take(1):
        raise ValueError("Duplicate airport ID in official snapshot")
    publish_validated(good, "airports", str(BASE / "silver/airports"))

def weather():
    # The finite Kafka read consumes the entire available snapshot history.
    snapshot = RAW / "weather_offsets.json"
    ending_offsets = snapshot.read_text(encoding="utf-8-sig") if snapshot.exists() else "latest"
    raw = spark.read.format("kafka").option("kafka.bootstrap.servers", "kafka:9092").option(
        "subscribe", "aviation.weather.raw").option("startingOffsets", "earliest").option("endingOffsets", ending_offsets).load()
    raw = raw.selectExpr("CAST(value AS STRING) AS payload", "topic", "partition", "offset", "timestamp AS kafka_timestamp")
    # Retain all distinct transport offsets, including repeat publications.
    save(raw.withColumn("ingested_at", F.current_timestamp()), "bronze", "metar")
    keys = ["event_id","station_id","observation_time","latitude","longitude","temp_c","visibility_statute_mi",
            "wind_speed_kt","wind_dir_degrees","wind_gust_kt","altim_in_hg","sea_level_pressure_mb","wx_string",
            "flight_category","raw_text","raw_payload","source_url","retrieved_at","snapshot_sha256"]
    schema = ", ".join(name + " STRING" for name in keys)
    reports = raw.select(F.from_json("payload", schema).alias("r"), "topic","partition","offset","kafka_timestamp").select("r.*","topic","partition","offset","kafka_timestamp")
    reports = reports.withColumn("observed_at", F.to_timestamp("observation_time"))
    for name in ("latitude","longitude","temp_c","visibility_statute_mi","wind_speed_kt","wind_dir_degrees","wind_gust_kt","altim_in_hg","sea_level_pressure_mb"):
        reports = reports.withColumn(name,F.col(name).cast("double"))
    reports = reports.withColumn("visibility_m", F.col("visibility_statute_mi") * 1609.344).withColumn(
        "wind_speed_mps", F.col("wind_speed_kt") * 0.514444).withColumn("pressure_hpa", F.col("altim_in_hg") * 33.8638866667)
    valid = F.col("event_id").isNotNull() & F.col("station_id").rlike("^[A-Z0-9]{3,6}$") & F.col("observed_at").isNotNull() & F.col("latitude").between(-90,90) & F.col("longitude").between(-180,180)
    for name, lower, upper in (("temp_c",-100,70),("wind_speed_kt",0,300),("wind_dir_degrees",0,360),("visibility_statute_mi",0,200),("altim_in_hg",20,35)):
        valid = valid & (F.col(name).isNull() | F.col(name).between(lower,upper))
    good = split_quality(reports, valid, "metar")
    rank = Window.partitionBy("station_id","observed_at").orderBy(F.col("event_id").desc(), F.col("offset").asc())
    publish_validated(good.withColumn("rank", F.row_number().over(rank)).where("rank=1").drop("rank"), "metar", str(BASE / "silver/metar"))

try:
    airports()
    weather()
    for layer, name in (("bronze","ourairports"),("silver","airports"),("quarantine","ourairports"),("bronze","metar"),("silver","metar"),("quarantine","metar")):
        print(f"TABLE {layer}/{name} {read(layer,name).count()}")
finally:
    spark.stop()
