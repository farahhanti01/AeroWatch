from pyspark.sql import SparkSession, functions as F
from quality_gate import assert_quality, validate, rules_for

spark = SparkSession.builder.appName("AeroWatch - Qualité Silver").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
try:
    silver = spark.read.format("delta").load("/app/data/delta/silver/opensky_observations")
    assert_quality(silver, "opensky_observations")
    latitude = next(rule for rule in rules_for("opensky_observations")
                    if getattr(rule, "column", None) == "latitude" and type(rule).__name__ == "ExpectColumnValuesToBeBetween")
    invalid = silver.limit(1).withColumn("latitude", F.lit(95.0))
    if validate(invalid, "latitude_fixture", [latitude])[0]["success"]:
        raise ValueError("Latitude 95 should fail")
    print("Test réussi : la latitude 95 a été détectée comme invalide.")
finally:
    spark.stop()
