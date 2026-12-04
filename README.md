# Bluesky Language Radar

Real-time pipeline that measures which languages people are posting in on Bluesky right
now, including the Arabic-to-English ratio. Built for the **Real-Time Data Pipeline
Projects** assignment (Selected Topics, Project #2).

```
Bluesky Jetstream (WebSocket) -> Apache NiFi (ingest + filter) -> Apache Kafka (bluesky-languages)
                                                                -> Apache Spark Structured Streaming -> Console
```

## Status

| Stage | Owner | Status |
|---|---|---|
| Ingestion (NiFi) | Person 1 | Done — tested live + fallback, see [`person1_ingestion/README.txt`](person1_ingestion/README.txt) |
| Filtering & normalization (NiFi) | Person 2 | Done — tested on sample, edge cases and 1200 real events, see [`person2_filtering/README.txt`](person2_filtering/README.txt) |
| Kafka publish | Person 3 | Done — tested end-to-end with Person 2's sample (9/9 messages), see [`person3_kafka/README.txt`](person3_kafka/README.txt) |
| Spark processing | Person 4 | Pending |
| Testing | Person 5 | Pending |
| Running / demo / docs | Person 6 | Pending |

## Environment

| Component | Version |
|---|---|
| Java | JDK 21 (`JAVA_HOME` set) |
| Apache NiFi | 1.28.1 |
| Apache Kafka | one broker (Docker, `apache/kafka`) |
| Apache Spark | local[*] mode, PySpark |
| Spark Kafka connector | `org.apache.spark:spark-sql-kafka-0-10_<scala>:<spark-version>` |
| OS | Kafka/NiFi run under WSL2 on Windows |

## Data source

Bluesky Jetstream, `app.bsky.feed.post` collection, no account or key needed:
```
wss://jetstream2.us-east.bsky.network/subscribe?wantedCollections=app.bsky.feed.post
```

## Privacy

Only `kind`, `time_us`, `commit.operation` and `commit.record.langs` ever leave the
Jolt transform right after the source. No DID, handle, post text or rkey is stored or
published at any stage; only aggregates are shown in the final output.

## Repository layout

- [`person1_ingestion/`](person1_ingestion/) — NiFi flow export, fallback recording (7263 events), setup/run instructions.
- [`person2_filtering/`](person2_filtering/) — NiFi flow export (built on Person 1's), filtering rule, test samples and evidence.
- [`person3_kafka/`](person3_kafka/) — NiFi flow export (built on Person 1+2's), PublishKafka_2_6 config, Kafka/Docker setup, test evidence.

Each subfolder's `README.txt` has full import/setup/run steps for that stage.

## Pipeline contract (shared by all roles)

Kafka message, one JSON record per post:
```json
{"lang":"en","time_us":1796333401000000}
```
- `lang`: normalized 2–3 letter lower-case language code (first tag only if a post has several).
- `time_us`: event time in microseconds (Jetstream's own timestamp), used as Spark event time.
- Kafka topic: `bluesky-languages`, brokers: `localhost:9092` (host/CLI) / `kafka:29092` (from NiFi's container).

Full field-by-field contract, naming conventions and the team's filtering rule are in
[`Bluesky-Language-Radar-Team-Plan.pdf`](.) (team plan) if present in the repo, otherwise
see `person2_filtering/README.txt`.
