"""Compare chronological and out-of-order replay with the actual Spark watermark."""
import json
import tempfile
from pathlib import Path
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType, LongType
from analytics import window_counts


def run(spark, root, order):
    source = root / "input"
    source.mkdir(parents=True)
    schema = StructType([StructField("lang", StringType()), StructField("time_us", LongType())])
    events = spark.readStream.schema(schema).json(str(source)).withColumn(
        "event_time", F.expr("timestamp_micros(time_us)"))
    rows = []
    def collect(batch, batch_id):
        rows.extend(r.asDict() for r in batch.collect())
    q = (window_counts(events).writeStream.outputMode("append").foreachBatch(collect)
         .option("checkpointLocation", str(root / "checkpoint")).start())
    base = 1796333400000000
    try:
        for i, seconds in enumerate(order + [300]):
            (source / f"{i}.json").write_text(json.dumps({"lang": "en", "time_us": base+seconds*1000000})+"\n")
            q.processAllAvailable()
        dropped = sum(op.get("numRowsDroppedByWatermark", 0)
                      for p in q.recentProgress for op in p.get("stateOperators", []))
        return sum(r["posts"] for r in rows), dropped
    finally:
        q.stop()


if __name__ == "__main__":
    spark = (SparkSession.builder.master("local[2]").appName("Radar-replay-test")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "2").getOrCreate())
    try:
        with tempfile.TemporaryDirectory() as tmp:
            ordered = run(spark, Path(tmp)/"ordered", [0, 10, 120])
            unordered = run(spark, Path(tmp)/"unordered", [0, 120, 10])
            print("ORDERED window posts, watermark drops:", ordered, flush=True)
            print("OUT_OF_ORDER window posts, watermark drops:", unordered, flush=True)
            assert ordered == (3, 0), ordered
            assert unordered == (2, 1), unordered
            print("PASS replay ordering comparison", flush=True)
    finally:
        spark.stop()
