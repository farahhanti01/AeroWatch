from quality_gate import publish_validated
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("AeroWatch - Historique vers Silver")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

try:
    bronze = spark.read.format("delta").load(
        "/app/data/delta/bronze/opensky_history"
    )

    historique = bronze.selectExpr(
        "lower(trim(icao24)) AS icao24",
        "try_cast(time AS BIGINT) AS position_time",
        "try_cast(lon AS DOUBLE) AS longitude",
        "try_cast(lat AS DOUBLE) AS latitude",
        "batch_num",
        "seq_num",
        "source_file",
        "ingested_at",
    )

    controle = (
        historique
        .withColumn(
            "motif_rejet",
            F.when(
                F.col("icao24").isNull() | (F.col("icao24") == ""),
                "identifiant manquant",
            )
            .when(
                F.col("position_time").isNull() | (F.col("position_time") <= 0),
                "horodatage de position manquant ou invalide",
            )
            .when(
                F.col("latitude").isNull()
                | F.col("longitude").isNull()
                | ~F.col("latitude").between(-90, 90)
                | ~F.col("longitude").between(-180, 180),
                "coordonnées manquantes ou invalides",
            ),
        )
        .withColumn("position_at", F.timestamp_seconds("position_time"))
    )

    silver = controle.filter(F.col("motif_rejet").isNull()).drop("motif_rejet")
    rejets = controle.filter(F.col("motif_rejet").isNotNull())

    rejets.write.format("delta").mode("overwrite").save(
        "/app/data/delta/quarantine/opensky_history"
    )
    publish_validated(silver, "opensky_history", "/app/data/delta/silver/opensky_history")


    print(f"Observations historiques valides : {silver.count()}")
    print(f"Observations historiques rejetées : {rejets.count()}")
    silver.select("icao24", "position_at", "longitude", "latitude").show(5)
finally:
    spark.stop()