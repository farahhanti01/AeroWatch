"""Independent Delta assertions used only during Sprint 1 recipe."""
import json
import sys
from pathlib import Path
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("Sprint 1 Delta verification").config(
    "spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "4").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
root, destination = sys.argv[1:3]
result = {}
try:
    for name in ("enriched", "alerts", "traffic_windows", "dlq"):
        path = f"{root}/{name}"
        if not Path(path, "_delta_log").is_dir():
            result[name] = {"present": False}
            continue
        frame = spark.read.format("delta").load(path)
        fingerprint = frame.select(F.xxhash64(F.to_json(F.struct(*frame.columns))).alias("hash")).agg(
            F.count("*").alias("count"),
            F.sum(F.col("hash").cast("decimal(38,0)")).alias("sum_hash"),
        ).first().asDict()
        result[name] = {
            "present": True,
            "schema": frame.dtypes,
            "fingerprint": fingerprint,
            "duplicates": frame.groupBy("event_id").count().filter("count > 1").count(),
            "null_ids": frame.filter("event_id IS NULL").count(),
            "version": spark.sql(f"DESCRIBE HISTORY delta.`{path}`").select("version").first()[0],
        }
        result[name]["origins"] = [r.asDict() for r in frame.groupBy("data_origin").count().collect()]
        if "source_topic" in frame.columns:
            result[name]["source_topics"] = [r.asDict() for r in frame.groupBy("source_topic").count().collect()]
        if name == "enriched":
            result[name]["decisions"] = [r.asDict() for r in frame.groupBy("decision").count().collect()]
        if name == "alerts":
            result[name]["fixture_alert_count"] = frame.filter("event_id = 'a0e001:1767225610:high_speed'").count()
        if name == "traffic_windows":
            result[name]["fixture_windows"] = [
                r.asDict() for r in frame.where("window_start_ms = 1767225600000 AND zone = '33:-7'")
                .select("window_minutes","position_count","distinct_aircraft","speed_count","average_speed_mps")
                .orderBy("window_minutes").collect()
            ]
        if name == "dlq":
            result[name]["reasons"] = [r.asDict() for r in frame.groupBy("reason").count().collect()]
    # Original Bronze is read independently to confirm Sprint 1 never rewrote it.
    base = "/app/data/delta/bronze"
    for name in ("opensky_history","opensky_stream"):
        path = f"{base}/{name}"
        f = spark.read.format("delta").load(path)
        result[name] = {"count": f.count(),
                        "version": spark.sql(f"DESCRIBE HISTORY delta.`{path}`").select("version").first()[0]}
    Path(destination).write_text(json.dumps(result,default=str,indent=2),encoding="utf-8")
    print("RESULT",json.dumps({k:{"count":v.get("fingerprint",{}).get("count",v.get("count")),"duplicates":v.get("duplicates"),"version":v.get("version")} for k,v in result.items()}))
finally:
    spark.stop()
