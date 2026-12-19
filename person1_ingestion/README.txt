Bluesky Language Radar — Person 1 Data Ingestion
================================================

Runtime and deployment
----------------------
NiFi 1.28.1 and Java 21 on Ubuntu WSL. Import Bluesky-Language-Radar.flow.json
as a new process group, then set live.spool.dir, fallback.in.dir and
fallback.master.dir for the NiFi service account. Keep fallback.recording=false
unless an approved recording is needed. The original ZIP contains the fallback
data. Copy replay samples into fallback.in.dir so GetFile can consume the copies.

As the NiFi service account, run:
    umask 077
    mkdir -m 700 -p /dev/shm/bsky-person1-live
    bash run-jetstream.sh /dev/shm/bsky-person1-live

Use a dedicated, private tmpfs path. Start the clean-path processors, counters,
and downstream first, then start the live GetFile and receiver. Provide an
active Person 2 consumer for the handoff. If the receiver runs under systemd
or another supervisor, configure the same account, umask and directory there.
For a graceful stop, stop the Java producer first, let GetFile and downstream
drain the directory and queues, then stop the processors. An unclean shutdown
can leave a hidden staging file. Inspect its presence by filename only and
manage it under the same raw-data retention rules. The spool is not a replay
log. A disconnect or restart may lose events, and oversized events are dropped.
The legacy ConnectWebSocket remains disabled. Its services are unnecessary for
the spool path. Use only one live source.

Flow and pressure
-----------------
* Live GetFile reads one file per trigger from the private spool into raw-events
  (5 files / 5 MB). Its scheduler gates execution under NiFi back-pressure.
* On the producer, at most 32 complete files of at most 1 MiB each are admitted.
  One private staging file is used for atomic publication. The WebSocket
  receiver stops requesting callbacks at capacity, and resumes when space is
  available. Transport and server buffers can still contain in-flight data.
  The receiver reconnects without a cursor when a disconnect is detected.
* Jolt success -> jolt-output -> ValidateJson. Valid output goes to clean-events
  (EvaluateJsonPath) and to-recording-gate. The optional record-fallback branch
  persists only the validated output.
* Jolt failure -> jolt-failure -> lang.parse_failed. ValidateJson invalid/failure
  -> schema-rejected -> the same parse counter. The queues identify the stage.
* EvaluateJsonPath matched -> ingested -> Person 2 handoff. EvaluateJsonPath
  failure/unmatched -> extract-failure -> lang.extract_failed.
* Fallback GetFile -> fallback-files -> ControlRate (20/s) -> fallback-rated ->
  EvaluateJsonPath. Replay only trusted, pre-cleaned recordings. This branch
  bypasses both Jolt and the live schema validator.
* Legacy ConnectWebSocket -> legacy-websocket-disabled. The original export
  used a 10,000-object threshold. Earlier live runs reported 1,893 in ~6 seconds
  and 422 in 8 seconds with a threshold of 5 and the processor still running.
  Fallback pressure results do not establish the live source behavior.

Privacy and retention
---------------------
Live raw bodies are held briefly in the private tmpfs spool and written by NiFi
to the active filesystem Content Repository, including while queued or until
the corresponding claim is eligible for cleanup. Jolt retains kind, time_us,
commit.operation and commit.record.langs. The schema requires kind/time_us and
operation for commits. langs is optional so nonlanguage events can still be
handled by Person 2. Identity, handle, post text and rkey are not output fields.

The installed NiFi was configured with a 7-day archive and a 50% disk usage
limit. Content archiving is now disabled on that installation. It still writes
content for active FlowFiles. Historical archive files can remain, and active
claims have no verified fixed time-to-purge. Archiving affects the whole
instance and may remove the ability to view/replay historical payloads once
claims are reclaimed. Review historic archives and audit requirements before
any cleanup. No manual repository purge was performed.

NiFi Provenance stays at 30 days / 10 GB for audit. It records event and
lineage metadata, FlowFile attributes, component IDs, relationships and
content references where available. It can expose the raw body via its
referenced Content Repository claim while that claim remains. Disabling
the archive does not disable Provenance or remove existing records.
The repository directories are owner-only (0700), nifi.properties is 0600,
and the original instance uses a loopback HTTPS endpoint and single-user
authorization. The Linux service account and privileged administrators can
access the files. Never open raw content or source provenance details for
screenshots. See privacy-settings.txt and VERIFICATION.md for evidence.

Verification
------------
run-test-nifi.sh starts a separate loopback-only NiFi instance on 8089.
verify-ingestion.py imports the corrected flow there, submits synthetic fixtures,
and runs the real Jetstream pause/restart experiment. It requires a fresh test
group, a dedicated empty spool, Python 3 and Java 21. It stops the processors it
starts. Review the separate result files before recording any outcome.

Recovery update: JetstreamSpool now writes sanitized JSON, keeps cursor and hashed identity state in .state, and requests a five-second overlap on reconnect. Keep .state and .lock in the private spool directory. Run with bash run-jetstream.sh. The per-event state rewrite needs sustained-load and crash testing before production.
