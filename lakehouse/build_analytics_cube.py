"""Materialize the multidimensional cube and independently usable OLAP aggregates."""
import csv
import json
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

BASE = "/app/data/delta"
BI = Path(f"{BASE}/exports/bi")
OPERATIONS = Path(f"{BASE}/exports/operations")
spark = SparkSession.builder.appName("AeroWatch Spark SQL OLAP").config(
    "spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "8").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

MEASURES = """
    count(*) AS position_count,
    count(DISTINCT icao24) AS distinct_aircraft,
    count(vitesse_m_s) AS speed_count,
    sum(vitesse_m_s) AS speed_sum_mps,
    avg(vitesse_m_s) AS average_speed_mps,
    count(station_id) AS weather_matches,
    count(airport_id) AS airport_matches
"""
QUERIES = {
    "air_traffic_cube": (["jour_utc", "region_id", "source"], "CUBE(jour_utc, region_id, source)", [0,1,2,3,4,5,6,7]),
    "air_traffic_rollup": (["month_utc", "jour_utc", "time_id"], "ROLLUP(month_utc, jour_utc, time_id)", [0,1,3,7]),
    "air_traffic_grouping_sets": (["region_id", "airport_id"], "GROUPING SETS ((region_id, airport_id), (region_id), (airport_id), ())", [0,1,2,3]),
}


def export(frame, name, keys):
    temporary = BI / (name + ".csv.tmp")
    with temporary.open("w", encoding="utf-8", newline="") as output:
        writer = csv.writer(output)
        writer.writerow(frame.columns)
        for row in frame.orderBy(*keys).toLocalIterator():
            writer.writerow([value.isoformat() if hasattr(value, "isoformat") else value for value in row])
    temporary.replace(BI / (name + ".csv"))
    path = OPERATIONS / (name + ".json")
    temporary = path.with_suffix(".tmp")
    temporary.write_text("[" + ",".join(frame.orderBy(*keys).toJSON().collect()) + "]", encoding="utf-8")
    temporary.replace(path)


try:
    fact = spark.read.format("delta").load(f"{BASE}/gold/fact_flight_observation").withColumn(
        "jour_utc", F.to_date("position_at")).withColumn("month_utc", F.trunc("jour_utc", "month")).cache()
    fact.createOrReplaceTempView("olap_detail")
    baseline = fact.agg(F.count("*").alias("position_count"), F.countDistinct("icao24").alias("distinct_aircraft"),
                        F.count("vitesse_m_s").alias("speed_count"), F.count("station_id").alias("weather_matches"),
                        F.count("airport_id").alias("airport_matches")).first().asDict()
    source_counts = {r.source:r["count"] for r in fact.groupBy("source").count().collect()}
    BI.mkdir(parents=True, exist_ok=True)
    OPERATIONS.mkdir(parents=True, exist_ok=True)
    manifest = {"source_version": spark.sql(f"DESCRIBE HISTORY delta.`{BASE}/gold/fact_flight_observation`").select("version").first()[0],
                "baseline": baseline, "source_counts": source_counts, "tables": {}}
    for name, (dimensions, group, masks) in QUERIES.items():
        columns = ", ".join(dimensions)
        result = spark.sql(f"SELECT {columns}, grouping_id({columns}) AS grouping_mask, {MEASURES} FROM olap_detail GROUP BY {group}").cache()
        sums = result.groupBy("grouping_mask").agg(F.count("*").alias("cells"), *[
            F.sum(key).alias(key) for key in ("position_count","speed_count","weather_matches","airport_matches")]).collect()
        if sorted(r.grouping_mask for r in sums) != masks:
            raise ValueError(f"Unexpected OLAP masks {name}")
        for row in sums:
            for key in ("position_count","speed_count","weather_matches","airport_matches"):
                if row[key] != baseline[key]:
                    raise ValueError(f"Subtotal mismatch {name} {key}")
        grand = result.where(F.col("grouping_mask") == max(masks)).first()
        if grand.distinct_aircraft != baseline["distinct_aircraft"]:
            raise ValueError(f"Global distinct mismatch {name}")
        path = f"{BASE}/gold/{name}"
        result.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(path)
        persisted = spark.read.format("delta").load(path)
        export(persisted, name, ["grouping_mask", *dimensions])
        manifest["tables"][name] = {"rows": persisted.count(), "key": ["grouping_mask", *dimensions],
                                    "schema": persisted.dtypes, "subtotals": [row.asDict() for row in sorted(sums,key=lambda r:r.grouping_mask)],
                                    "version": spark.sql(f"DESCRIBE HISTORY delta.`{path}`").select("version").first()[0]}
        result.unpersist()
    temporary = BI / "cube_manifest.json.tmp"
    temporary.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    temporary.replace(BI / "cube_manifest.json")
    print("OLAP_RESULT", json.dumps(manifest))
finally:
    spark.stop()
