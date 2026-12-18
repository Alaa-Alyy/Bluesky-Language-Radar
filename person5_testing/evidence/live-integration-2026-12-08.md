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

## Follow-up checks (2026-12-09, Africa/Cairo)

| Check | Result | Evidence |
|---|---|---|
| Person 5 offline suite | PASS | Re-run after the Spark share precision adjustment: all 6 tests passed (`python -m unittest discover -s person5_testing/tests -v`). |
| 100-record fallback end-to-end | PASS | Copied the same first 100 recorded fallback files to the test input in ascending `time_us` order. NiFi read 100; independent filtering expected and observed 61 kept, 39 basic drops, 0 rule drops. Kafka topic end offset moved from 72 to 133 (61 records). Spark window totals were 6, 36, and 19, matching the independent expected counts and per-language breakdown. |
| Spark window shares | PASS | Spark reported per-language shares at four decimal places. The three windows summed to 100.0001%, 100.0002%, and 100.0002%, within the 0.01 tolerance. The first unordered UUID-filename replay exposed late-event loss under the one-minute watermark; ordering the test inputs by event time made the 61-record comparison deterministic. |
| NiFi + Spark restart with same checkpoint | PASS | Restarted NiFi and resumed Spark using the existing checkpoint. It began at next offset 71, did not replay the prior batch, processed one synthetic English probe at offset 71, and committed next offset 72. Spark showed one English post (100%) in the new window. |
| Live-source `raw-events` backpressure | FAIL (reproduced) | The previous test remains a failure: with threshold 5 the WebSocket source stayed RUNNING while the queue grew to 422 FlowFiles in eight seconds. Fallback-source backpressure passes; the source queue behavior needs follow-up by the NiFi/source owner. |

The end-to-end windows were: 2026-12-04 00:01–00:02 Cairo, 6 posts (es=3, ca/fr/ja=1 each); 00:02–00:03, 36 posts (en=28, de/es/ja/ko/ne/nl/pt/ru=1 each); and 00:03–00:04, 19 posts (en=12, es=2, da/de/ja/nl/tr=1 each). There were no Arabic posts in this sample, so the Arabic-to-English ratio was 0 for windows with English posts and undefined where the English denominator was zero.

The Spark output precision change is in `person4_spark/lang_stream.py`: shares now print four decimal places so the displayed per-window percentages satisfy the test tolerance.
