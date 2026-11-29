from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("AeroWatch - Aperçu Silver").getOrCreate()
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

    apercu.orderBy("offset").show(5, truncate=False)
    apercu.printSchema()
finally:
    spark.stop()