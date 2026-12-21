"""Materialize each Flink result contract in its own checkpointed Delta table."""
import os
from pathlib import Path

from pyspark.sql import SparkSession, Window, functions as F
from pyspark.sql.types import (
    DoubleType, IntegerType, LongType, StringType, StructField, StructType,
)


def schema(fields):
    return StructType([StructField(name, kind()) for name, kind in fields])


COMMON = [
    ("schema_version", IntegerType), ("event_type", StringType),
    ("event_id", StringType), ("data_origin", StringType),
]
SOURCE = [
    ("source_topic", StringType), ("source_partition", IntegerType),
    ("source_offset", LongType), ("kafka_timestamp_ms", LongType),
]
OBSERVATION = [
    ("observation_id", StringType), ("icao24", StringType), ("callsign", StringType),
    ("position_time", LongType), ("event_time_ms", LongType), ("snapshot_time", LongType),
    ("latitude", DoubleType), ("longitude", DoubleType), ("altitude_m", DoubleType),
    ("speed_mps", DoubleType), ("heading_deg", DoubleType), ("zone", StringType),
    ("rule_id", StringType), ("threshold_mps", DoubleType), ("decision", StringType),
]
WINDOW = [
    ("zone", StringType), ("window_minutes", IntegerType),
    ("window_start_ms", LongType), ("window_end_ms", LongType),
    ("position_count", LongType), ("distinct_aircraft", LongType),
    ("speed_count", LongType), ("average_speed_mps", DoubleType),
]
CONTRACTS = [
    ("flights.enriched", "enriched", "enriched", schema(COMMON + SOURCE + OBSERVATION)),
    ("alerts", "alerts", "alert", schema(COMMON + SOURCE + OBSERVATION)),
    ("traffic.windows", "traffic_windows", "traffic_window", schema(COMMON + WINDOW)),
    ("dlq", "dlq", "dead_letter", schema(COMMON + SOURCE + [
        ("reason", StringType), ("payload", StringType),
    ])),
]


def merge_batch(table_path, expected_type, batch, batch_id):
    """Insert each logical event once, including after a partial failure or replay."""
    invalid = batch.filter(
        F.col("event_id").isNull()
        | (F.length(F.trim("event_id")) == 0)
        | F.col("event_type").isNull()
        | (F.col("event_type") != expected_type)
        | F.col("schema_version").isNull()
        | (F.col("schema_version") != 1)
        | F.col("data_origin").isNull()
    )
    if invalid.take(1):
        raise ValueError(f"Invalid Flink contract for {expected_type}, batch {batch_id}")

    ordering = Window.partitionBy("event_id").orderBy(
        "result_topic", "result_partition", "result_offset"
    )
    unique = batch.withColumn("_rank", F.row_number().over(ordering)).filter("_rank = 1").drop("_rank")
    session = batch.sparkSession
    if not Path(table_path, "_delta_log").is_dir():
        unique.limit(0).write.format("delta").mode("errorifexists").save(table_path)

    # Each stream has a separate SparkSession temp view name and target.
    view = f"flink_batch_{expected_type}"
    unique.createOrReplaceTempView(view)
    try:
        session.sql(f"""
            MERGE INTO delta.`{table_path}` AS target
            USING {view} AS source
            ON target.event_id = source.event_id
            WHEN NOT MATCHED THEN INSERT *
        """)
    finally:
        session.catalog.dropTempView(view)


def main():
    bootstrap = os.getenv("AEROWATCH_KAFKA_BOOTSTRAP", "kafka:9092")
    prefix = os.getenv("AEROWATCH_OUTPUT_PREFIX", "aviation")
    delta_root = os.getenv("AEROWATCH_FLINK_DELTA_ROOT", "/app/data/delta/bronze/flink_events")
    checkpoint_root = os.getenv("AEROWATCH_FLINK_RESULT_CHECKPOINT", "/app/checkpoints/flink_results")
    # Paths must be dedicated to this reader, separate from the existing raw stream.
    spark = (
        SparkSession.builder.appName("AeroWatch - Kafka résultats Flink vers Delta")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    queries = []
    try:
        for suffix, table, expected_type, event_schema in CONTRACTS:
            messages = (
                spark.readStream.format("kafka")
                .option("kafka.bootstrap.servers", bootstrap)
                .option("subscribe", f"{prefix}.{suffix}")
                .option("startingOffsets", "earliest")
                .load()
            )
            events = (
                messages.select(
                    F.from_json(F.col("value").cast("string"), event_schema).alias("event"),
                    F.col("topic").alias("result_topic"),
                    F.col("partition").alias("result_partition"),
                    F.col("offset").alias("result_offset"),
                    F.col("timestamp").alias("result_kafka_timestamp"),
                    F.current_timestamp().alias("ingested_at"),
                )
                .select("event.*", "result_topic", "result_partition", "result_offset",
                        "result_kafka_timestamp", "ingested_at")
            )
            expected_path = str(Path(delta_root, table))

            def write_batch(batch, batch_id, path=expected_path, kind=expected_type):
                merge_batch(path, kind, batch, batch_id)

            query = (
                events.writeStream.queryName(f"flink_{table}")
                .foreachBatch(write_batch)
                .option("checkpointLocation", str(Path(checkpoint_root, table)))
                .trigger(processingTime="10 seconds")
                .start()
            )
            queries.append(query)
        spark.streams.awaitAnyTermination()
    finally:
        for query in queries:
            query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
