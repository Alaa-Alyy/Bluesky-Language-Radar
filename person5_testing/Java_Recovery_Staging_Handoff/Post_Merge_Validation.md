# Member 1 merge validation

Updated person1_ingestion/JetstreamSpool.java, added run-jetstream.sh and lib/ Jackson jars, updated README.txt and verify-ingestion.py. Original files are backed up in person1_ingestion/backup-before-recovery-20261219-231615.

## Results
- Integrated Java source from Member 1: controlled replay delivered 9 unique events through NiFi and Kafka; Spark verified the 9 exact payloads. Kafka offset 5 -> 14.
- Kafka retry/DLQ, full broker outage and restart, and Spark checkpoint restart passed in the isolated runtime.
- Real Jetstream comparison: independent reference observed 144 eligible events while Java was stopped. All 144 were in Java state after restart, 0 missing relative to that reference. Across all phases Java stored 799, reference observed 884; complete coverage of the entire run is unproven.

## Limitations
The receiver has not been deployed to the running team NiFi instance. The state file is rewritten per event and can grow substantially. Long-running throughput, disk-full and crash consistency remain to be tested. A server replay window limits recovery. Keep the original backup and use the new run-jetstream.sh wrapper with Java 21.

## Crash and pressure follow-up

The first 3,000-event controlled pressure run found one duplicate file after a forced kill. The receiver was corrected to persist a hidden staged event, commit the cursor and identity state, then publish the visible file. On restart it publishes committed pending files and removes uncommitted ones. A backup is in person1_ingestion/JetstreamSpool-before-crash-fix-20261219-233006.java.bak.

The repeat run stored 3,000/3,000 unique events, with zero observed duplicate files and peak queue 32. The complete isolated Java–NiFi–Kafka–Spark integration passed again after the fix. The test covers one forced kill and local filesystem conditions; it does not prove every crash point or sustained production throughput. The state file still grows and is rewritten per event.

## Extended follow-up
- Five-minute controlled soak: 6,000/6,000 events, 0 missing, 0 observed duplicates, peak spool 32, including a forced kill and restart.
- Simulated ENOSPC on the state write using /dev/full: no cursor committed during failure; after repair 10/10 events recovered.
- Pending recovery: committed staged file published on restart; uncommitted staged file removed.
- Full isolated Java/NiFi/Kafka/Spark integration passed again after the crash fix.

The disk failure was injected, not a full filesystem exhaustion. The multi-hour soak and isolated filesystem-full test results are recorded below. Target production filesystem behavior remains unverified. The per-event state rewrite remains a throughput and storage concern for long-running deployment.

## Extended validation

- Two-hour controlled WebSocket soak at one event per second: 7,200/7,200 unique events, 0 missing, 0 duplicate files, peak spool 32. One forced receiver kill and restart was included. Run audit_crash_load.py --soak on Ubuntu with Java 21 and Python websockets.
- A separate isolated 256 KiB tmpfs exhaustion test exercised actual ENOSPC and recovered 10/10 events after space was freed.
- These checks cover the controlled source and test filesystem. They do not guarantee complete recovery beyond the Jetstream replay window or establish production throughput.

## Live retention probe

A live request to jetstream2.us-east.bsky.network used a cursor two hours before connection. The first received event was 7199.97 seconds old and 0.03 seconds after the requested cursor. The probe sampled 20 events. It confirms access near the requested time during this run, without establishing completeness of the entire two-hour interval or a guaranteed retention period.

Run jetstream_retention_probe.py with Python and websockets to repeat the probe.
