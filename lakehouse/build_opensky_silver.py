from pyspark.sql import SparkSession, Window, functions as F
spark = (
    SparkSession.builder
    .appName("AeroWatch - Silver commune")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

base = "/app/data/delta/silver"

try:
    historique = spark.read.format("delta").load(f"{base}/opensky_history")
    flux = spark.read.format("delta").load(f"{base}/opensky_stream")

    ordre_flux = Window.partitionBy("icao24", "position_time").orderBy(
        F.col("offset").desc()
    )

    flux = (
        flux.withColumn("rang", F.row_number().over(ordre_flux))
        .filter(F.col("rang") == 1)
        .drop("rang")
    )

    colonnes_communes = [
        "icao24", "position_time", "position_at", "longitude", "latitude"
    ]

    historique = historique.selectExpr(
        *colonnes_communes,
        "CAST(NULL AS STRING) AS callsign",
        "CAST(NULL AS DOUBLE) AS altitude_m",
        "CAST(NULL AS DOUBLE) AS vitesse_m_s",
        "'historique' AS source",
    )

    flux = flux.selectExpr(
        *colonnes_communes,
        "callsign",
        "altitude_m",
        "vitesse_m_s",
        "'flux' AS source",
    )

    observations_brutes = historique.unionByName(flux)
    observations = observations_brutes.dropDuplicates()

    cles_repetees = (
        observations.groupBy("icao24", "position_time")
        .count()
        .filter("count > 1")
    )

    if cles_repetees.take(1):
        cles_repetees.show(5, truncate=False)
        raise ValueError("Des observations différentes partagent la même clé.")

    print(f"Lignes en double retirées : {observations_brutes.count() - observations.count()}")

    output_path = f"{base}/opensky_observations"
    observations.write.format("delta").mode("overwrite").save(output_path)

    resultat = spark.read.format("delta").load(output_path)
    resultat.groupBy("source").count().orderBy("source").show()
    print(f"Total Silver : {resultat.count()}")

    doublons = (
        resultat.groupBy("icao24", "position_time")
        .count()
        .filter("count > 1")
    )
    from pyspark.sql import functions as F

    comparaison = (
        resultat.groupBy("icao24", "position_time")
        .agg(
            F.count("*").alias("nb_lignes"),
            F.countDistinct("longitude", "latitude").alias("nb_positions"),
            F.sort_array(F.collect_set("source")).alias("sources"),
        )
        .filter("nb_lignes > 1")
    )

    comparaison.groupBy("nb_positions", "sources").agg(
        F.count("*").alias("nb_cles"),
        F.sum(F.col("nb_lignes") - 1).alias("lignes_en_plus"),
    ).show(truncate=False)

    comparaison.filter("nb_positions > 1").show(5, truncate=False)
    print(f"Nombre de clés répétées : {doublons.count()}")
    doublons.orderBy("count", ascending=False).show(10, truncate=False)
finally:
    spark.stop()