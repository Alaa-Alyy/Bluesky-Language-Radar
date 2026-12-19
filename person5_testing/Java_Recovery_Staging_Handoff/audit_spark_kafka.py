import json, os, subprocess, sys
from pathlib import Path
from pyspark.sql import SparkSession

root=Path(sys.argv[1])
if len(sys.argv)>2:
    spark=SparkSession.builder.master("local[2]").appName("Integrated-recovery-check").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        rows=(spark.read.format("kafka").option("kafka.bootstrap.servers","127.0.0.1:19092")
              .option("subscribe","bluesky-languages").option("startingOffsets",'{"bluesky-languages":{"0":5}}')
              .option("endingOffsets",'{"bluesky-languages":{"0":14}}').load().collect())
        values=[json.loads(r.value.decode()) for r in rows]
        assert len(values)==9 and len({v["time_us"] for v in values})==9
        assert all(set(v)=={"lang","time_us"} for v in values)
        print("PASS integrated Spark: 9 unique Kafka messages, exact payload contract",flush=True)
    finally:spark.stop()
    sys.exit(0)
spark=(SparkSession.builder.master("local[2]").appName("Person5-audit-kafka")
       .config("spark.sql.shuffle.partitions","2").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
seen=[]
def collect(batch, batch_id):
    seen.extend((r.partition,r.offset,r.value.decode()) for r in batch.collect())
def query():
    return (spark.readStream.format("kafka").option("kafka.bootstrap.servers","127.0.0.1:19092")
            .option("subscribe","bluesky-languages").option("startingOffsets","earliest").load()
            .select("partition","offset","value").writeStream.foreachBatch(collect)
            .option("checkpointLocation",str(root/"spark-checkpoint")).start())
try:
    q=query()
    try:q.processAllAvailable()
    finally:q.stop()
    assert len(seen)==3 and len({(p,o) for p,o,_ in seen})==3,seen
    first=len(seen)
    q=query()
    try:
        q.processAllAvailable()
        assert len(seen)==first,seen
        env=dict(os.environ,JAVA_HOME="/home/aya/orbitpulse-runtime/jdk-17.0.21.1+2-jre")
        producer="/home/aya/bluesky-tools/kafka_2.13-3.9.2/bin/kafka-console-producer.sh"
        subprocess.run([producer,"--bootstrap-server","127.0.0.1:19092","--topic","bluesky-languages"],
                       input='{"lang":"ar","time_us":1796333405000000}\n',text=True,env=env,check=True,
                       stdout=subprocess.DEVNULL,stderr=subprocess.PIPE,timeout=30)
        q.processAllAvailable()
        assert len(seen)==4 and len({(p,o) for p,o,_ in seen})==4,seen
    finally:q.stop()
    print("PASS Spark Kafka checkpoint: initial 3, restart replay 0, new 1; offsets",[(p,o) for p,o,_ in seen],flush=True)
finally:spark.stop()
