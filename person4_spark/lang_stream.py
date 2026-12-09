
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
    .option("kafka.bootstrap.servers", "localhost:9092")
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
    .withWatermark("event_time", "1 minute")
)

# 5. Count posts per language per minute
counts = (
    df.groupBy(window("event_time", "1 minute"), "lang")
    .agg(count("*").alias("posts"))
)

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

    w = Window.partitionBy("window")

    shares = (
        recent
        .withColumn("total", sum_("posts").over(w))
        .withColumn(
            "share_pct",
            rnd(col("posts") * 100 / col("total"), 4)
        )
        .withColumn(
            "rank",
            row_number().over(
                w.orderBy(desc("posts"), "lang")
            )
        )
    )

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
        recent.groupBy("window")
        .agg(
            sum_(
                when(col("lang") == "ar", col("posts"))
                .otherwise(0)
            ).alias("ar_posts"),

            sum_(
                when(col("lang") == "en", col("posts"))
                .otherwise(0)
            ).alias("en_posts")
        )
        .withColumn(
            "ar_to_en",
            when(
                col("en_posts") > 0,
                rnd(col("ar_posts") / col("en_posts"), 2)
            )
        )
        .orderBy("window")
        .show(truncate=False)
    )


# 7. Start Structured Streaming Query
query = (
    counts.writeStream
    .outputMode("update")
    .foreachBatch(show_batch)
    .option(
        "checkpointLocation",
        "/tmp/chk/bsky_languages_v3"
    )
    .start()
)

query.awaitTermination()
