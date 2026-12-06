from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("Kafka-Connection-Test")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

df = (
    spark.read
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "bluesky-languages")
    .option("startingOffsets", "earliest")
    .load()
)

print("KAFKA DATA RECEIVED SUCCESSFULLY")

df.selectExpr("CAST(value AS STRING)").show(truncate=False)

spark.stop()
