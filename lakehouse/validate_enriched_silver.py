"""Retain post-publication validation alongside the critical pre-publication gate."""
from pyspark.sql import SparkSession
from quality_gate import assert_quality, check_enriched

spark = SparkSession.builder.appName("AeroWatch enrichment quality").config(
    "spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "8").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

def read(name):
    return spark.read.format("delta").load(f"/app/data/delta/silver/{name}")

try:
    for name, table in (("airports", "airports"), ("metar", "metar"), ("enriched", "flight_observations_enriched")):
        assert_quality(read(table), name)
    check_enriched(read("flight_observations_enriched"), read("opensky_observations"))
    print("QUALITY cardinality, temporal association, geographic bounds PASS")
finally:
    spark.stop()
