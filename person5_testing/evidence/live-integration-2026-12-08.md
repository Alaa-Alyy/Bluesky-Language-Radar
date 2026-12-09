# Person 5 live integration test results

Date: 2026-12-08 (Africa/Cairo)

## Runtime

- NiFi 1.28.1 on Windows with JDK 21.0.13.1.
- Kafka 3.5.1 on Ubuntu 24.04 through WSL, using JDK 17.0.21.1.
- Spark / PySpark 3.5.1 on WSL with the matching Kafka connector.
- The Kafka test topic was `bluesky-languages-person5-live`; all test services were stopped after the checks.

## Results

| Check | Result | Evidence |
|---|---|---|
| Person 5 offline suite | PASS | 6/6 tests; see `offline-checks-2026-12-08.txt`. |
| NiFi fallback/filter/replay | PASS | Replayed 12 team-plan fixtures: 9 kept, 2 without language dropped, 1 team-rule drop. No extract/build/parse failure counters were recorded. |
| Kafka publish and payload contract | PASS | NiFi published 9 accepted fixtures. Spark read them and saw global counts en=4, ar=3, ja=1, pt=1. |
| Spark language windows and shares | PASS | Window A: en=3, ar=2, ja=1 (50%, 33.33%, 16.67%; ar/en=0.67). Window B: en=1, ar=1, pt=1 (33.33% each; ar/en=1.0). |
| Spark checkpoint restart | PASS | Restarting with the same checkpoint emitted no old batch again. A new English fallback event was then processed as a new batch (1 post, 100%). |
| Live Jetstream source smoke | PASS | The NiFi WebSocket client connected to Jetstream, accepted live events, and published only language/time fields. A 100-message Kafka sample had exactly the keys `lang` and `time_us`. |
| Spark on live NiFi output | PASS | Spark processed 2,967 language-bearing live posts in three event-time windows (537, 2,136, and 294 posts); percentages and ar/en ratios were emitted. |
| Fallback-source backpressure | PASS | With the downstream ControlRate stopped and queue threshold 5, `GetFile` left 7 files on disk and the queue stayed at 5 for 3 seconds. Restarting ControlRate drained the queue and processed all files. |
| Live-source `raw-events` backpressure | FAIL (reproduced 2026-12-09) | The first run with threshold 5 grew from 35 in 1 second to 1,893 within about 6 seconds. On retry, with only `ConnectWebSocket` running and Jolt stopped, the eight one-second samples were `0, 75, 129, 184, 253, 316, 373, 422`. The WebSocket source remained RUNNING; the queue did not pause at the configured threshold. The retry queue was dropped (427 FlowFiles), then verified empty; the threshold was restored to 10,000 and all test processors/services were stopped. |

## Final NiFi counters

- `lang.kept`: 2,986
- `lang.dropped_basic`: 2,562
- `lang.dropped_rule`: 2
- `PublishKafka Messages Sent`: 2,986
- All NiFi test queues were empty at cleanup; processors were stopped and the WebSocket/SSL services were disabled.

## Runtime notes

- Windows Spark batch reads worked, but Windows Structured Streaming checkpointing failed with Hadoop `NativeIO$Windows.access0`. Running Spark 3.5.1 in WSL avoided that Windows-only native-library issue.
- NiFi's initial Web API extraction omitted `WEB-INF/classes`; the missing same-version Web API files were restored from the NiFi 1.28.1 Maven Central WAR so its REST endpoints could run. This is only a local test-runtime repair.
- The `raw-events` backpressure failure was reproduced on 2026-12-09. It remains the one failed integration check; the separate fallback-source backpressure path passed. The local NiFi test runtime was stopped after cleanup.
