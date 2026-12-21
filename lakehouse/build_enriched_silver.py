"""Enrich Farah's reconciled observations with geographically and temporally valid context."""
from pyspark.sql import SparkSession, Window, functions as F
from quality_gate import publish_validated, check_enriched

BASE = "/app/data/delta"
spark = SparkSession.builder.appName("AeroWatch Silver enrichment").config(
    "spark.sql.session.timeZone","UTC").config("spark.sql.shuffle.partitions","8").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

def read(layer,name):
    return spark.read.format("delta").load(f"{BASE}/{layer}/{name}")

def cell(frame,lat,lon):
    return frame.withColumn("lat_cell",F.floor(lat)).withColumn("lon_cell",F.pmod(F.floor(lon)+180,360))

def candidates(frame,lat,lon,km):
    # A conservative longitude envelope, including dateline wrap and polar cells.
    degrees = km / 110.0
    width = F.least(F.lit(180), F.ceil(F.lit(degrees)/F.greatest(F.lit(0.00001), F.cos(F.radians(F.least(F.lit(90.0),F.abs(lat)+degrees)))))+1)
    return cell(frame,lat,lon).withColumn("lat_cell",F.explode(F.sequence(
        F.greatest(F.lit(-90),F.col("lat_cell")-F.lit(2)),F.least(F.lit(90),F.col("lat_cell")+F.lit(2))))).withColumn(
        "lon_delta",F.explode(F.sequence(-width.cast("long"),width.cast("long")))).withColumn("lon_cell",F.pmod(F.col("lon_cell")+F.col("lon_delta"),F.lit(360))).drop("lon_delta").dropDuplicates()

def distance(lat1,lon1,lat2,lon2):
    a = F.pow(F.sin(F.radians(lat2-lat1)/2),2)+F.cos(F.radians(lat1))*F.cos(F.radians(lat2))*F.pow(F.sin(F.radians(lon2-lon1)/2),2)
    return 6371.0088*2*F.asin(F.sqrt(F.least(F.lit(1.0),F.greatest(F.lit(0.0),a))))

try:
    pos = read("silver","opensky_observations").withColumn("observation_id",F.concat_ws(":",F.lower("icao24"),"position_time"))
    pos = pos.withColumn("icao24",F.lower("icao24"))
    flink = read("bronze","flink_events/enriched").where("data_origin='raw_topic'").select(
        "observation_id", F.col("decision").alias("flink_decision"), "rule_id","threshold_mps","source_offset")
    pos = pos.join(flink,"observation_id","left")
    geo = cell(pos,F.col("latitude"),F.col("longitude")).cache()
    airports = read("silver","airports").where("type <> 'closed'").select("airport_id",F.col("latitude").alias("airport_lat"),F.col("longitude").alias("airport_lon"))
    nearby = geo.join(candidates(airports,F.col("airport_lat"),F.col("airport_lon"),50),["lat_cell","lon_cell"]).withColumn(
        "airport_distance_km",distance(F.col("latitude"),F.col("longitude"),F.col("airport_lat"),F.col("airport_lon"))).where("airport_distance_km <= 50")
    nearest = nearby.withColumn("rank",F.row_number().over(Window.partitionBy("observation_id").orderBy("airport_distance_km","airport_id"))).where("rank=1").select("observation_id","airport_id","airport_distance_km")
    metar = read("silver","metar").select("station_id","observed_at",F.col("latitude").alias("station_lat"),F.col("longitude").alias("station_lon"),
        "temp_c","visibility_m","wind_speed_mps","wind_dir_degrees","pressure_hpa","wx_string","flight_category","event_id")
    weather_bounds = metar.agg(F.min("observed_at"),F.max("observed_at")).first()
    recent = geo.where(F.col("position_at") >= F.lit(weather_bounds[0])).where(F.col("position_at") <= F.lit(weather_bounds[1])+F.expr("INTERVAL 2 HOURS"))
    weather = recent.join(candidates(metar,F.col("station_lat"),F.col("station_lon"),100),["lat_cell","lon_cell"]).withColumn(
        "weather_age_s",F.col("position_at").cast("long")-F.col("observed_at").cast("long")).where("weather_age_s BETWEEN 0 AND 7200").withColumn(
        "weather_distance_km",distance(F.col("latitude"),F.col("longitude"),F.col("station_lat"),F.col("station_lon"))).where("weather_distance_km <= 100")
    weather = weather.withColumn("rank",F.row_number().over(Window.partitionBy("observation_id").orderBy("weather_distance_km","weather_age_s","event_id"))).where("rank=1").select(
        "observation_id","station_id","observed_at","weather_age_s","weather_distance_km","temp_c","visibility_m","wind_speed_mps","wind_dir_degrees","pressure_hpa","wx_string","flight_category",F.col("event_id").alias("weather_event_id"))
    enriched = pos.join(nearest,"observation_id","left").join(weather,"observation_id","left").withColumn(
        "region_id",F.concat_ws(":",F.floor("latitude"),F.floor("longitude"))).withColumn("weather_status",F.when(F.col("station_id").isNotNull(),"MATCHED").otherwise("NO_COMPATIBLE_REPORT"))
    publish_validated(enriched, "enriched", f"{BASE}/silver/flight_observations_enriched", lambda candidate: check_enriched(candidate, read("silver", "opensky_observations")))
    result = read("silver","flight_observations_enriched")
    result.groupBy("source").agg(F.count("*").alias("positions"),F.count("airport_id").alias("airport_matches"),F.count("station_id").alias("weather_matches"),F.count("flink_decision").alias("flink_matches")).show()
finally:
    spark.stop()
