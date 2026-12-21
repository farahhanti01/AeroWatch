from pyspark.sql import SparkSession, Window, functions as F


spark = (
    SparkSession.builder
    .appName("AeroWatch - Segments de trajectoire")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

base = "/app/data/delta"

try:
    positions = spark.read.format("delta").load(
        f"{base}/silver/opensky_observations"
    )

    ordre = Window.partitionBy("icao24").orderBy("position_time")
    position_precedente = F.lag(
        F.struct(
            "position_time", "position_at", "latitude", "longitude",
            "altitude_m", "vitesse_m_s","cap_deg"
        )
    ).over(ordre)
    ecart_cap = F.abs(F.col("cap_deg") - F.col("precedente.cap_deg"))
    haversine = F.pow(F.sin(F.radians(F.col("latitude") - F.col("precedente.latitude")) / 2), 2) + F.cos(F.radians("latitude")) * F.cos(F.radians(F.col("precedente.latitude"))) * F.pow(F.sin(F.radians(F.col("longitude") - F.col("precedente.longitude")) / 2), 2)
    segments = (
        positions.withColumn("precedente", position_precedente)
        .withColumn("duree_s", F.col("position_time") - F.col("precedente.position_time"))
        .filter(F.col("duree_s").between(1, 900))
        .select(
            "icao24",
            F.col("precedente.position_at").alias("debut_utc"),
            F.col("position_at").alias("fin_utc"),
            "duree_s",
            (6371.0088 * 2 * F.asin(F.sqrt(F.least(F.lit(1.0), F.greatest(F.lit(0.0), haversine))))).alias("distance_km"),
            (F.col("vitesse_m_s") - F.col("precedente.vitesse_m_s")).alias("variation_vitesse_m_s"),
            F.col("precedente.latitude").alias("latitude_depart"),
            F.col("precedente.longitude").alias("longitude_depart"),
            F.col("latitude").alias("latitude_arrivee"),
            F.col("longitude").alias("longitude_arrivee"),
            ((F.col("precedente.vitesse_m_s") + F.col("vitesse_m_s")) / 2)
            .alias("vitesse_moyenne_m_s"),
            (F.col("altitude_m") - F.col("precedente.altitude_m"))
            .alias("variation_altitude_m"),
            ((F.col("precedente.altitude_m") + F.col("altitude_m")) / 2)
            .alias("altitude_moyenne_m"),
            F.least(ecart_cap, 360 - ecart_cap).alias("variation_cap_deg"),
        )
    )

    destination = f"{base}/gold/opensky_trajectory_segments"
    segments.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(destination)

    resultat = spark.read.format("delta").load(destination)
    print(f"Segments créés : {resultat.count()}")

    variables_ml = [
        "vitesse_moyenne_m_s",
        "altitude_moyenne_m",
        "variation_altitude_m",
        "variation_cap_deg",
    ]
    print(f"Segments complets pour K-means : {resultat.dropna(subset=variables_ml).count()}")

    resultat.orderBy(F.col("fin_utc").desc()).show(5, truncate=False)
finally:
    spark.stop()