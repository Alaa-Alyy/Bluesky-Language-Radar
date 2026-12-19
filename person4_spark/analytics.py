from pyspark.sql import functions as F
from pyspark.sql.window import Window


def window_counts(events):
    return (events.withWatermark("event_time", "1 minute")
            .groupBy(F.window("event_time", "1 minute"), "lang")
            .agg(F.count("*").alias("posts")))


def with_shares(counts):
    w = Window.partitionBy("window")
    return (counts.withColumn("total", F.sum("posts").over(w))
            .withColumn("share_pct", F.round(F.col("posts") * 100 / F.col("total"), 4))
            .withColumn("rank", F.row_number().over(w.orderBy(F.desc("posts"), "lang"))))


def ratios(counts):
    return (counts.groupBy("window").agg(
        F.sum(F.when(F.col("lang") == "ar", F.col("posts")).otherwise(0)).alias("ar_posts"),
        F.sum(F.when(F.col("lang") == "en", F.col("posts")).otherwise(0)).alias("en_posts"))
        .withColumn("ar_to_en", F.when(F.col("en_posts") > 0,
                    F.round(F.col("ar_posts") / F.col("en_posts"), 2))))
