from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("AeroWatch - Kafka vers Bronze")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

bronze_path = "/app/data/delta/bronze/opensky_stream"
checkpoint_path = "/app/checkpoints/opensky_stream"

try:
    kafka_messages = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "kafka:9092")
        .option("subscribe", "opensky.states.raw")
        .option("startingOffsets", "earliest")
        .load()
    )

    bronze = kafka_messages.selectExpr(
        "CAST(value AS STRING) AS payload",
        "topic",
        "partition",
        "offset",
        "timestamp AS kafka_timestamp",
        "current_timestamp() AS ingested_at",
    )

    query = (
        bronze.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint_path)
        .trigger(processingTime="10 seconds")
        .start(bronze_path)
    )
    query.awaitTermination()

    result = spark.read.format("delta").load(bronze_path)
    print(f"Total des messages dans Bronze : {result.count()}")
    result.select("partition", "offset", "payload").orderBy(
        "partition", "offset"
    ).show(5, truncate=False)
finally:
    spark.stop()