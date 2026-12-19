from analytics import window_counts, with_shares, ratios

import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, window, expr, count,
    sum as sum_, round as rnd, when,
    row_number, desc
)
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType
)
from pyspark.sql.window import Window

# 1. Create Spark Session
spark = (
    SparkSession.builder
    .appName("Bluesky-Language-Radar")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# 2. Define Explicit JSON Schema
schema = StructType([
    StructField("lang", StringType()),
    StructField("time_us", LongType()),
])

# 3. Read data from Kafka
raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", os.getenv("BSKY_KAFKA_BOOTSTRAP", "localhost:9092"))
    .option("subscribe", "bluesky-languages")
    .option("startingOffsets", "earliest")
    .load()
)

# 4. Parse JSON and prepare Event Time
df = (
    raw.select(
        from_json(col("value").cast("string"), schema).alias("r")
    )
    .select("r.*")
    .where(col("lang").isNotNull() & col("time_us").isNotNull())
    .withColumn("event_time", expr("timestamp_micros(time_us)"))
)

counts = window_counts(df)

# 6. Process each micro-batch
def show_batch(batch, batch_id):

    if batch.rdd.isEmpty():
        return

    last3 = (
        batch.select("window")
        .distinct()
        .orderBy(desc("window"))
        .limit(3)
    )

    recent = batch.join(last3, "window")

    shares = with_shares(recent)

    print(
        f"===== batch {batch_id}: language share "
        "(last 3 windows) ====="
    )

    (
        shares
        .where(
            (col("rank") <= 10) |
            col("lang").isin("ar", "en")
        )
        .orderBy("window", "rank")
        .select(
            "window", "rank", "lang",
            "posts", "total", "share_pct"
        )
        .show(100, truncate=False)
    )

    print("===== Arabic to English ratio =====")

    (
        ratios(recent)
        .orderBy("window")
        .show(truncate=False)
    )


# 7. Start Structured Streaming Query
query = (
    counts.writeStream
    .outputMode("append")
    .foreachBatch(show_batch)
    .option(
        "checkpointLocation",
        os.getenv("BSKY_CHECKPOINT", "/tmp/chk/bsky_languages")
    )
    .start()
)

query.awaitTermination()
