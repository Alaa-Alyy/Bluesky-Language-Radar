"""Read a fixed Kafka offset range without changing a streaming checkpoint.
Supply Spark Kafka connector via spark-submit --packages.
Offsets are JSON objects in Spark Kafka source format, with exclusive end offsets.
"""
import argparse
import json
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType, LongType


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--start", required=True, help='e.g. {"bluesky-languages":{"0":0}}')
    p.add_argument("--end", required=True, help='exclusive end offsets in the same format')
    args = p.parse_args()
    spark = SparkSession.builder.appName("Radar-offset-reconciliation").getOrCreate()
    try:
        raw = (spark.read.format("kafka").option("kafka.bootstrap.servers", args.bootstrap)
               .option("startingOffsets", args.start).option("endingOffsets", args.end)
               .option("failOnDataLoss", "true").load())
        schema = StructType([StructField("lang", StringType()), StructField("time_us", LongType())])
        parsed = raw.withColumn("r", F.from_json(F.col("value").cast("string"), schema))
        valid = (F.col("r.lang").rlike("^[a-z]{2,3}$") &
                 ~F.col("r.lang").isin("und", "mul", "zxx", "mis") &
                 (F.col("r.time_us") > 0))
        totals = parsed.agg(F.count("*").alias("consumed"),
                            F.sum(F.when(valid, 1).otherwise(0)).alias("valid")).first()
        print(json.dumps({"start": json.loads(args.start), "end": json.loads(args.end),
                          "consumed": totals.consumed, "valid": totals.valid or 0,
                          "invalid_or_missing_fields": totals.consumed - (totals.valid or 0),
                          "late": None, "final_windows": None}))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
