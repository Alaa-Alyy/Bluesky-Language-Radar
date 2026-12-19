<p align="center">
  <img src="https://readme-typing-svg.demolab.com/?font=Fira+Code&weight=600&size=26&pause=1000&color=2E9EF7&center=true&vCenter=true&width=600&lines=Bluesky+Language+Radar;NiFi+%E2%86%92+Kafka+%E2%86%92+Spark+Structured+Streaming" alt="Bluesky Language Radar" />
</p>

Real-time pipeline that measures which languages people are posting in on Bluesky right
now, including the Arabic-to-English ratio. Built for the **Real-Time Data Pipeline
Projects** assignment (Selected Topics, Project #2).

<p align="center">
  <img src="assets/pipeline-animation.svg" alt="Pipeline flow: Bluesky Jetstream to Apache NiFi (ingest + filter) to Apache Kafka (bluesky-languages) to Apache Spark Structured Streaming to Console" width="100%" />
</p>

## Status

| Stage | Owner | Status |
|---|---|---|
| Ingestion (NiFi) | Person 1 | Done — tested live + fallback, see [`person1_ingestion/README.txt`](person1_ingestion/README.txt) |
| Filtering & normalization (NiFi) | Person 2 | Done — tested on sample, edge cases and 1200 real events, see [`person2_filtering/README.txt`](person2_filtering/README.txt) |
| Kafka publish | Person 3 | Done — tested end-to-end with Person 2's sample (9/9 messages), see [`person3_kafka/README.txt`](person3_kafka/README.txt) |
| Spark processing | Person 4 | Done — windowed language share + Arabic/English ratio, see [`person4_spark/README.md`](person4_spark/README.md) |
| Testing | Person 5 | Done — full test checklist incl. restart and back-pressure, see [`person5_testing/README.md`](person5_testing/README.md) |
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

The Jolt output selects kind, time_us, commit.operation and commit.record.langs.
Raw input reaches NiFi before this transformation and can reside in its content
repository. Historical settings disable content archiving and specify a seven-day
archive retention limit and a 30-day provenance limit. Current runtime settings
and permissions require verification. See person5_testing/TEST_REPORT.md.

## Verification status

See [the current verification report](person5_testing/TEST_REPORT.md) and
[environment guide](ENVIRONMENT.md). Historical PASS labels describe prior runs.
The Spark window logic was tested with real local streaming file input.
Isolated Java/NiFi/Kafka/Spark integration and recovery checks passed. See person5_testing/Java_Recovery_Staging_Handoff/Post_Merge_Validation.md for scope and limitations.

## Repository layout

- [`person1_ingestion/`](person1_ingestion/) — NiFi flow export, fallback recording (7263 events), setup/run instructions.
- [`person2_filtering/`](person2_filtering/) — NiFi flow export (built on Person 1's), filtering rule, test samples and evidence.
- [`person3_kafka/`](person3_kafka/) — NiFi flow export (built on Person 1+2's), PublishKafka_2_6 config, Kafka/Docker setup, test evidence.
- [`assets/`](assets/) — the animated pipeline diagram used above.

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
