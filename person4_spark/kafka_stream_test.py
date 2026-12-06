from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("Bluesky-Streaming-Test")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "bluesky-languages")
    .option("startingOffsets", "earliest")
    .load()
)

messages = df.selectExpr(
    "CAST(value AS STRING) AS message"
)

query = (
    messages.writeStream
    .format("console")
    .outputMode("append")
    .option("truncate", "false")
    .option("checkpointLocation", "/tmp/chk/kafka_stream_test")
    .trigger(availableNow=True)
    .start()
)

query.awaitTermination()

spark.stop()
