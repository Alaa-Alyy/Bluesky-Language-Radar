"""Real Spark file-stream integration test. Requires PySpark 3.5.1 and Java."""
import json
import tempfile
from pathlib import Path
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType, LongType
from analytics import window_counts, with_shares, ratios


def main():
    spark = (SparkSession.builder.master("local[2]").appName("Radar-window-test")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "2").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    schema = StructType([StructField("lang", StringType()), StructField("time_us", LongType())])
    with tempfile.TemporaryDirectory(prefix="bsky-window-") as tmp:
        root = Path(tmp)
        source = root / "input"
        source.mkdir()
        events = (spark.readStream.schema(schema).option("maxFilesPerTrigger", 1)
                  .json(str(source)).withColumn("event_time", F.expr("timestamp_micros(time_us)")))
        counts = window_counts(events)
        results = []
        def capture(batch, batch_id):
            rows = [r.asDict() for r in with_shares(batch).collect()]
            results.extend(rows)
            if rows:
                print("FINAL_BATCH", batch_id, json.dumps(rows, default=str), flush=True)
        q = counts.writeStream.outputMode("append").foreachBatch(capture).option(
            "checkpointLocation", str(root / "checkpoint")).start()
        base = 1796333400000000
        try:
            for i, langs in enumerate([["en"]*100+["ar"]*50, ["en"]*20, ["ja"]*30+["ar"]*10]):
                records = [{"lang": l, "time_us": base + (i+1)*1000000} for l in langs]
                (source / f"{i}.json").write_text("\n".join(map(json.dumps, records))+"\n")
                q.processAllAvailable()
                print("INPUT_BATCH", i, len(records), flush=True)
            # Advance event time beyond window end plus watermark delay.
            (source / "3.json").write_text(json.dumps({"lang": "en", "time_us": base+181000000})+"\n")
            q.processAllAvailable()
            actual = {r["lang"]: (r["posts"], r["total"], r["share_pct"]) for r in results}
            assert actual == {"en": (120, 210, 57.1429), "ar": (60, 210, 28.5714),
                              "ja": (30, 210, 14.2857)}, actual
            print("PASS multi-microbatch", actual, flush=True)
            q.stop()
            previous = len(results)
            q = (counts.writeStream.outputMode("append").foreachBatch(capture)
                 .option("checkpointLocation", str(root / "checkpoint")).start())
            q.processAllAvailable()
            assert len(results) == previous, "Committed window replayed"
            print("PASS restart same checkpoint", flush=True)
            (source / "4.json").write_text(json.dumps({"lang": "ar", "time_us": base+1000000})+"\n")
            q.processAllAvailable()
            dropped = sum(op.get("numRowsDroppedByWatermark", 0)
                          for progress in q.recentProgress for op in progress.get("stateOperators", []))
            assert dropped >= 1, ("Expected late drop", dropped)
            assert len(results) == previous, "Late event altered finalized window"
            print("PASS late event dropped", dropped, flush=True)
        finally:
            q.stop()
            spark.stop()


if __name__ == "__main__":
    main()
