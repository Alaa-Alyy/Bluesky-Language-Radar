# Environment and run guide

The P3 README describes a Docker network named kafka-net. This topology has not been verified in the current session.

| Client | Location in P3 documentation | Bootstrap |
|---|---|---|
| NiFi | Docker container on kafka-net | kafka:29092 |
| Spark / CLI | host or WSL | localhost:9092 |

Kafka must advertise both addresses to their respective clients. Check Docker network inspect kafka-net and container environment KAFKA_LISTENERS and KAFKA_ADVERTISED_LISTENERS. Verify from each client before running.

For the documented Docker topology:

```bash
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --if-not-exists --topic bluesky-languages --partitions 1 --replication-factor 1
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --describe --topic bluesky-languages
```

Save describe output in person5_testing/evidence. Commands are instructions and were not executed here. RF=1 is a single-broker development setup.

Spark verified locally: 3.5.1, Scala 2.12 jars, Java 21, UTC. Kafka connector must match. Use a durable writable checkpoint directory for the continuous deployment. The default /tmp/chk/bsky_languages matches the team plan but /tmp may be cleared by the OS. Set BSKY_CHECKPOINT to a persistent location in production.

```bash
export BSKY_KAFKA_BOOTSTRAP=localhost:9092
export BSKY_CHECKPOINT=/path/to/persistent/chk/bsky_languages
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 person4_spark/lang_stream.py
```

Check spark-submit --version and use the installed matching connector. Restart with the same checkpoint and unchanged stateful query. The previous update-mode checkpoint is incompatible with the new append-mode query. Use a new checkpoint for this migration and plan the replay range explicitly. Never delete the old checkpoint as part of routine restart. Use separate temporary paths for tests.

```bash
python -m unittest discover -s person5_testing/tests -v
python person4_spark/test_streaming_windows.py
python person4_spark/test_replay_order.py
```

For a bounded offset audit use spark-submit with the matching connector and person4_spark/reconcile_kafka.py --start '{"bluesky-languages":{"0":0}}' --end '{"bluesky-languages":{"0":100}}'. Replace offsets with measured values. End offsets are exclusive. Compare with streaming progress and all finalized windows, accounting for open state.
