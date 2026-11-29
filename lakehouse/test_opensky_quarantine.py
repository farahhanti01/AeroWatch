from pyspark.sql import functions as F

from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("AeroWatch - Aperçu Silver").config("spark.sql.session.timeZone", "UTC").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

try:
    bronze = spark.read.format("delta").load(
        "/app/data/delta/bronze/opensky_stream"
    )

    apercu = bronze.selectExpr(
        "offset",
        "get_json_object(payload, '$.state[0]') AS icao24",
        "trim(get_json_object(payload, '$.state[1]')) AS callsign",
        "try_cast(get_json_object(payload, '$.state[3]') AS BIGINT) AS position_time",
        "try_cast(get_json_object(payload, '$.state[5]') AS DOUBLE) AS longitude",
        "try_cast(get_json_object(payload, '$.state[6]') AS DOUBLE) AS latitude",
        "try_cast(get_json_object(payload, '$.state[7]') AS DOUBLE) AS altitude_m",
        "try_cast(get_json_object(payload, '$.state[9]') AS DOUBLE) AS vitesse_m_s",
    )
    apercu = apercu.limit(1).withColumn("latitude", F.lit(95.0))
    controle = (
        apercu
        .withColumn(
            "motif_rejet",
            F.when(
                F.col("icao24").isNull() | (F.trim(F.col("icao24")) == ""),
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

    base_test = "/app/data/delta/test/quarantine_check"
    silver.write.format("delta").mode("overwrite").save(f"{base_test}/silver")
    rejets.write.format("delta").mode("overwrite").save(f"{base_test}/rejets")

    rejets_relus = spark.read.format("delta").load(f"{base_test}/rejets")

    print(f"Observations valides : {silver.count()}")
    print(f"Observations rejetées : {rejets_relus.count()}")
    rejets_relus.select("icao24", "latitude", "motif_rejet").show(truncate=False)

finally:
    spark.stop()