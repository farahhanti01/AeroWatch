"""Read-only byte-for-byte archive verification against the available Kafka range."""
import json
from pathlib import Path
from pyspark.sql import SparkSession, functions as F

spark=SparkSession.builder.appName("CDC archive validation").config("spark.sql.shuffle.partitions","4").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
try:
    archive=spark.read.format("delta").load("/app/data/delta/bronze/cdc_alert_rules")
    broker=spark.read.format("kafka").option("kafka.bootstrap.servers","kafka:9092").option(
        "subscribe","aerowatch.public.alert_rules").option("startingOffsets","earliest").option("endingOffsets","latest").option("includeHeaders","true").load()
    transport=["topic","partition","offset","key_bytes","value_bytes","headers","kafka_timestamp"]
    raw=broker.selectExpr("topic","partition","offset","key AS key_bytes","value AS value_bytes","headers","timestamp AS kafka_timestamp")
    # Compare JSON-encoded headers because Spark set operations with array of structs may vary.
    actual=archive.select(*transport)
    for side in (raw,actual):
        assert side.count()==27
    assert actual.exceptAll(raw).count()==0 and raw.exceptAll(actual).count()==0
    assert archive.groupBy("topic","partition","offset").count().where("count>1").count()==0
    probe=archive.where("rule_id='sprint25_archive_probe_security'").orderBy("offset")
    ops=[r.operation for r in probe.select("operation").collect()]
    assert ops==["c","u","d","tombstone"],ops
    assert probe.where("is_tombstone AND value_bytes IS NULL AND key_bytes IS NOT NULL").count()==1
    result={"status":"PASS","rows":archive.count(),"duplicate_offsets":0,"byte_equal":True,
            "operations":[r.asDict() for r in archive.groupBy("operation").count().collect()],
            "probe_operations":ops,"probe_offsets":[r.offset for r in probe.select("offset").collect()],
            "source_ts_non_null":archive.where("source_timestamp_ms IS NOT NULL").count(),
            "ingestion_ts_non_null":archive.where("ingested_at IS NOT NULL").count(),
            "version":spark.sql("DESCRIBE HISTORY delta.`/app/data/delta/bronze/cdc_alert_rules`").select("version").first()[0]}
    Path("/app/audit/sprint2_5/evidence/cdc_security_validation.json").write_text(json.dumps(result,indent=2))
    print("CDC_VALIDATION",json.dumps(result))
finally:
    spark.stop()
