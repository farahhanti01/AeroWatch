"""Historical geometry features from real sequential positions; no imputed measurements."""
from pyspark.sql import SparkSession, Window, functions as F

BASE = "/app/data/delta"
spark = SparkSession.builder.appName("AeroWatch historical motion features").config(
    "spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "8").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
try:
    points = spark.read.format("delta").load(f"{BASE}/gold/fact_flight_observation").where("source='historique'").select(
        "icao24", "position_time", "latitude", "longitude")
    order = Window.partitionBy("icao24").orderBy("position_time")
    pairs = points.withColumn("previous", F.lag(F.struct("position_time","latitude","longitude")).over(order))
    lat1, lat2 = F.radians("previous.latitude"), F.radians("latitude")
    dlon = F.radians(F.col("longitude")-F.col("previous.longitude"))
    h = F.pow(F.sin((lat2-lat1)/2),2) + F.cos(lat1)*F.cos(lat2)*F.pow(F.sin(dlon/2),2)
    pairs = pairs.withColumn("duration_s", F.col("position_time")-F.col("previous.position_time")).withColumn(
        "distance_km", 2*6371.0088*F.asin(F.sqrt(F.least(F.lit(1.0),F.greatest(F.lit(0.0),h))))).withColumn(
        "estimated_ground_speed_mps", F.when(F.col("duration_s")>0,F.col("distance_km")*1000/F.col("duration_s"))).withColumn(
        "bearing_deg", F.pmod(F.degrees(F.atan2(F.sin(dlon)*F.cos(lat2),F.cos(lat1)*F.sin(lat2)-F.sin(lat1)*F.cos(lat2)*F.cos(dlon)))+360,F.lit(360.0)))
    pairs = pairs.withColumn("valid", F.coalesce(
        F.col("duration_s").between(5,900) & (F.col("distance_km")>0.001) &
        (F.col("estimated_ground_speed_mps")>0) & (F.col("estimated_ground_speed_mps")<=400), F.lit(False)))
    # Lag before filtering to prevent bridging over a rejected interval.
    pairs = pairs.withColumn("prior", F.lag(F.struct(F.col("previous.position_time").alias("start"),"duration_s",
        "estimated_ground_speed_mps","bearing_deg","valid")).over(order))
    features = pairs.where(F.col("valid") & F.col("prior.valid")).select(
        "icao24", F.col("prior.start").alias("window_start"), "position_time",
        "duration_s","distance_km","estimated_ground_speed_mps","bearing_deg",
        F.sin(F.radians("bearing_deg")).alias("bearing_sin"), F.cos(F.radians("bearing_deg")).alias("bearing_cos"),
        F.abs(F.pmod(F.col("bearing_deg")-F.col("prior.bearing_deg")+180,F.lit(360.0))-180).alias("turn_deg"),
        ((F.col("estimated_ground_speed_mps")-F.col("prior.estimated_ground_speed_mps"))/
         ((F.col("duration_s")+F.col("prior.duration_s"))/2)).alias("estimated_acceleration_mps2"),
        (F.abs(F.col("duration_s")-F.col("prior.duration_s"))/
         F.greatest(F.col("duration_s"),F.col("prior.duration_s"))).alias("interval_irregularity")
    ).withColumn("feature_id", F.concat_ws(":","icao24","window_start","position_time"))
    first = F.unix_timestamp(F.lit("2019-07-19 00:00:00"))
    second = F.unix_timestamp(F.lit("2019-07-25 00:00:00"))
    features = features.withColumn("split", F.when(F.col("position_time")<first,"train").when(
        (F.col("window_start")>=first)&(F.col("position_time")<second),"validation").when(
        F.col("window_start")>=second,"test").otherwise("excluded_cross_boundary"))
    features.write.format("delta").mode("overwrite").option("overwriteSchema","true").save(f"{BASE}/gold/historical_motion_features")
    result = spark.read.format("delta").load(f"{BASE}/gold/historical_motion_features")
    summaries = result.groupBy("split").count().collect()
    print("HISTORICAL_FEATURES", result.count(), [(r.split,r["count"]) for r in summaries])
    print("ACCELERATION_RANGE",result.agg(F.min("estimated_acceleration_mps2"),F.max("estimated_acceleration_mps2")).first())
finally:
    spark.stop()
