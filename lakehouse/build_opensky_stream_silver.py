from pyspark.sql import functions as F
from pathlib import Path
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
        "try_cast(get_json_object(payload, '$.state[10]') AS DOUBLE) AS cap_deg",
    )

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

    silver.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
        "/app/data/delta/silver/opensky_stream"
    )
    rejets.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
        "/app/data/delta/quarantine/opensky_stream"
    )

    print(f"Observations valides : {silver.count()}")
    nombre_rejets = rejets.count()
    print(f"Observations rejetées : {nombre_rejets}")

    fichier = Path("/app/data/delta/exports/stream_rejects.txt")
    fichier.parent.mkdir(parents=True, exist_ok=True)
    temporaire = fichier.with_suffix(".tmp")
    temporaire.write_text(f"{nombre_rejets}\n", encoding="utf-8")
    temporaire.replace(fichier)
    silver.orderBy("offset").show(5, truncate=False)
finally:
    spark.stop()