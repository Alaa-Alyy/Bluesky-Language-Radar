# Person 5 - Pipeline testing

This folder covers Person 5 from the team plan. The assigned work is to verify the source, filter, Kafka publish, 100-record end-to-end run, restart behavior, and back-pressure behavior, then pass the evidence and a short report to Person 6.

## Run the offline checks

From the repository root, using only Python's standard library:

```powershell
python -m unittest discover -s person5_testing/tests -v
```

The suite checks the actual 7,263-file fallback recording for its expected event counts and privacy-safe shape; runs both checked-in filter fixtures against the team rule; verifies the exact nine-message Kafka sample contract; recomputes the two sample windows, language shares, and Arabic-to-English ratios; and checks the Spark checkpoint/watermark settings and the exported NiFi fallback-rate/back-pressure path.

These are offline contract checks. They do not claim that NiFi, Kafka, Spark, or Jetstream were running during this session.

## Six live checks from the team plan

Run these on the WSL2/Docker setup documented by Persons 1-4. Capture the console output, NiFi queue/counter view, and Spark output for each check in `evidence/`.

1. **Source smoke test:** start only `ConnectWebSocket`. Confirm live events arrive, the `raw-events` queue drains into the Jolt transform, and the post-Jolt output contains only `kind`, `time_us`, `commit.operation`, and `commit.record.langs`. Do not capture raw personal data.
2. **Filter:** replay the 12 files from `person2_filtering/test_sample/`. Expect `lang.kept=9`, `lang.dropped_basic=2`, `lang.dropped_rule=1`, and zero extract/build failures.
3. **Kafka:** with the filter and publisher running, replay the sample and consume `bluesky-languages`. Expect nine JSON records: `en=4`, `ar=3`, `ja=1`, `pt=1`; `lang.publish_failed=0`.
4. **End-to-end:** copy any 100 known files from `fallback_master` to `fallback_in`, record the independent expected kept count and language counts before replay, then run NiFi through Spark. Confirm NiFi `lang.kept`, Kafka records, and Spark window totals agree; language percentages in each window sum to 100% (allowing 0.01 rounding), and there are no null windows/totals.
5. **Restart:** stop and restart Spark with the same checkpoint directory. Confirm already committed offsets are not counted again and new input is processed. For a fresh full replay, stop the query, use a new checkpoint directory, recreate the topic or reset offsets as appropriate, and replay the same files.
6. **Back-pressure:** set the `raw-events` connection's **Back Pressure Object Threshold** to `5` for this test. Stop `PublishKafka_2_6`, replay fallback input, and observe the queue reach the threshold and the upstream source pause. Restart the publisher and source; confirm the queue drains and processing resumes. Restore the normal threshold after the test.

## Current evidence and environment limits

A fresh live integration run was completed on 2026-12-08, and the live-source backpressure check was repeated on 2026-12-09. Results and runtime details are in [evidence/live-integration-2026-12-08.md](evidence/live-integration-2026-12-08.md). Fallback, filtering, Kafka, Spark windows, checkpoint restart, privacy schema, live Jetstream smoke, and fallback-source backpressure passed. The live `raw-events` backpressure check failed again: with the threshold set to five, the queue reached 422 FlowFiles in eight seconds while the WebSocket source remained running. The test queue was cleared, the normal threshold restored, and the test runtime stopped.

NiFi and Kafka test services were stopped after the run. Downloaded local runtimes remain under `.local-tools/` and are ignored by Git. Spark Structured Streaming ran in WSL because Windows checkpointing hit Hadoop's missing `NativeIO$Windows.access0` library. The NiFi Web API test runtime also needed missing `WEB-INF/classes` restored from the same-version WAR before its REST endpoints worked.

When recording later live output, include date/time, command or UI action, expected result, actual result, and PASS/FAIL. Avoid screenshots of unfiltered Jetstream content or identifiers.
