# Bluesky Language Radar

## Project Overview
A real-time language analytics system using Apache Kafka and Apache Spark Structured Streaming.

## Technologies
- Python
- Apache Kafka
- Apache Spark 3.5.1
- PySpark
- Docker
- Ubuntu 22.04 (WSL)

## Project Files
- kafka_test.py: Tests Kafka connectivity.
- kafka_stream_test.py: Tests Spark integration with Kafka.
- lang_stream.py: Main streaming analytics application.
- evidence/: Screenshots of execution results.

## Main Features
- Read streaming data from Kafka.
- Parse JSON messages.
- Extract language and event timestamps.
- Group posts into one-minute windows.
- Calculate language percentages.
- Rank languages by post count.
- Calculate Arabic-to-English ratio.

## Kafka Topic
bluesky-languages

## Run the Project

Start Kafka and make sure the topic exists.

Run the Kafka connectivity test:

```bash
python kafka_test.py
```

Run the main streaming job with spark-submit, passing the Kafka connector as a package
(required by the project brief instead of a pre-installed jar; confirm your Spark/Scala
build version with `pyspark --version` and adjust the `_2.12`/`_2.13` suffix if needed):

```bash
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 lang_stream.py


## Current behavior

The application uses append mode to emit complete finalized windows. It waits
for the one-minute watermark to advance. The shared functions in analytics.py
are exercised by test_streaming_windows.py and test_replay_order.py.
See ../ENVIRONMENT.md for checkpoint migration and runtime commands.
