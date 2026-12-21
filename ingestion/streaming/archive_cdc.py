"""Archive the Kafka transport record, including null tombstones, independently of Flink."""
import os
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import SparkSession, functions as F


def merge_batch(path, batch, batch_id):
    keys = ["topic", "partition", "offset"]
    records = batch.dropDuplicates(keys)
    session = batch.sparkSession
    if not Path(path, "_delta_log").is_dir():
        records.limit(0).write.format("delta").mode("errorifexists").save(path)
    DeltaTable.forPath(session, path).alias("target").merge(
        records.alias("source"),
        "target.topic = source.topic AND target.partition = source.partition AND target.offset = source.offset"
    ).whenNotMatchedInsertAll().execute()


def main():
    topic = os.getenv("AEROWATCH_RULES_TOPIC", "aerowatch.public.alert_rules")
    path = os.getenv("AEROWATCH_CDC_DELTA", "/app/data/delta/bronze/cdc_alert_rules")
    checkpoint = os.getenv("AEROWATCH_CDC_CHECKPOINT", "/app/checkpoints/cdc_alert_rules")
    spark = SparkSession.builder.appName("AeroWatch CDC archive").config(
        "spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "4").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        kafka = spark.readStream.format("kafka").option(
            "kafka.bootstrap.servers", "kafka:9092").option("subscribe", topic).option(
            "startingOffsets", "earliest").option("includeHeaders", "true").load()
        raw = kafka.select("topic", "partition", "offset", "timestampType", "headers",
                           F.col("timestamp").alias("kafka_timestamp"),
                           F.col("key").alias("key_bytes"), F.col("value").alias("value_bytes"),
                           F.col("key").cast("string").alias("key_json"),
                           F.col("value").cast("string").alias("payload"),
                           F.current_timestamp().alias("ingested_at"))
        raw = raw.withColumn("is_tombstone", F.col("value_bytes").isNull()).withColumn(
            "operation", F.when(F.col("is_tombstone"), "tombstone").otherwise(
                F.coalesce(F.get_json_object("payload", "$.payload.op"), F.get_json_object("payload", "$.op"))))
        for name, field in (("source_timestamp_ms", "source.ts_ms"), ("debezium_timestamp_ms", "ts_ms"),
                            ("source_database", "source.db"), ("source_schema", "source.schema"),
                            ("source_table", "source.table"), ("source_lsn", "source.lsn")):
            raw = raw.withColumn(name, F.coalesce(F.get_json_object("payload", "$.payload." + field),
                                                 F.get_json_object("payload", "$." + field)))
        raw = raw.withColumn("source_timestamp_ms", F.col("source_timestamp_ms").cast("long")).withColumn(
            "debezium_timestamp_ms", F.col("debezium_timestamp_ms").cast("long")).withColumn(
            "source_timestamp", F.timestamp_millis("source_timestamp_ms")).withColumn(
            "rule_id", F.coalesce(F.get_json_object("key_json", "$.payload.rule_id"),
                                  F.get_json_object("key_json", "$.rule_id"),
                                  F.get_json_object("payload", "$.payload.after.rule_id"),
                                  F.get_json_object("payload", "$.payload.before.rule_id"),
                                  F.get_json_object("payload", "$.after.rule_id"),
                                  F.get_json_object("payload", "$.before.rule_id")))
        raw = raw.withColumn("data_origin", F.when(F.col("rule_id").startswith("sprint25_archive_probe"),
                                                    "controlled_rule_test").otherwise("cdc_topic"))
        writer = raw.writeStream.queryName("cdc_archive").foreachBatch(
            lambda batch, batch_id: merge_batch(path, batch, batch_id)).option("checkpointLocation", checkpoint)
        if os.getenv("AEROWATCH_CDC_AVAILABLE_NOW") == "1":
            writer = writer.trigger(availableNow=True)
        else:
            writer = writer.trigger(processingTime="10 seconds")
        query = writer.start()
        query.awaitTermination()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
