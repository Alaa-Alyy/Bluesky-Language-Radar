Bluesky Language Radar (project 2) - Person 3: Kafka publish
==============================================================

Built on top of Person 2's export (person2_filtering/Bluesky-Language-Radar-P2.flow.json), inside
the SAME process group. Nothing belonging to Person 1 or Person 2 was changed.
NiFi 1.28.1, Kafka (apache/kafka Docker image), both running as Docker containers on Windows (WSL2).
Process group: Bluesky-Language-Radar-P2   Parameter context: Bluesky-Language-Radar-P2

2026-12-18 update: reworked the Kafka-publish stage after a team review flagged five issues
(bootstrap-address consistency, topic-creation evidence, replication-factor honesty, failure
handling, and duplicate/delivery-semantics documentation). Each is addressed below, with live
tests against the real Docker containers, not just a design description.

Files in this folder
--------------------
Bluesky-Language-Radar-P3.flow.json   Full flow export, re-downloaded 2026-12-18 after the failure-
                                       handling redesign below, so it matches the live canvas (now
                                       includes the retry/quarantine/DLQ-replay processors, not just
                                       PublishKafka_2_6 and the original UpdateCounter).
screenshots/01_publishkafka_properties.png   PublishKafka_2_6 Properties, from before the 2026-12-18
                                       redesign: Kafka Brokers=kafka:29092, Topic Name=
                                       bluesky-languages, Use Transactions=false, Delivery Guarantee=
                                       Guarantee Replicated Delivery (acks=all). Still accurate for
                                       these specific properties (Use Transactions was tried and
                                       reverted to false, see "Duplicates" below).
screenshots/02_flow_canvas_wiring.png  Full canvas from before the 2026-12-18 redesign (stale -
                                       shows the old direct auto-terminate/single-UpdateCounter
                                       wiring, not the current retry/quarantine chain). Kept for
                                       history; not retaken since the chain is fully described in
                                       text above and verified live against the running containers -
                                       re-screenshot before a live demo if a canvas picture is needed.

What Person 3 adds (starts at the "HANDOFF -> Person 3" funnel after connection "to-kafka")
---------------------------------------------------------------------------------------------
funnel --(unlabeled)--> PublishKafka_2_6
   Kafka Brokers (bootstrap.servers) = kafka:29092   (container-name address, see Environment doc below)
   Topic Name                        = bluesky-languages
   Use Transactions                  = false          (evaluated true, reverted - see "Duplicates" below)
   Delivery Guarantee (acks)         = all             ("Guarantee Replicated Delivery")
   Security Protocol                 = PLAINTEXT
   success  --success-->  Counter kafka_publish_success  --auto-terminate-->
   failure  --failure-->  Counter kafka_publish_failed (counter-name = kafka_publish_failed, delta = 1)
     --success--> Track retry count (UpdateAttribute: kafka.retry.count = previous value + 1, or 1
                  if this is the first attempt)
       --success--> Retry or quarantine (RouteOnAttribute, "Route to Property name"):
            property "retry" = ${kafka.retry.count:toNumber():lt(6)}   (true for attempts 1-5)
          --retry (true)--> Counter kafka_retry_count --success--> back to PublishKafka_2_6
            (bounded loop: at most 5 retries per record, then it is not "retry" anymore)
          --unmatched (6th failure)--> Counter kafka_quarantine_count
            --success--> Quarantine to DLQ (PutFile, Directory = #{kafka.dlq.dir} =
              /opt/nifi/data/kafka_dlq) -- the record is written to disk, never silently dropped.
   DLQ replay (GetFile, reads #{kafka.dlq.dir}, Keep Source File=false) -> same funnel that feeds
     PublishKafka_2_6. Left STOPPED by default (deliberately manual): start it only once Kafka is
     confirmed healthy again, to drain the quarantine directory back into the normal publish path;
     stop it again once the backlog is cleared, so it doesn't poll an always-empty directory forever.

Design note: why a bounded retry + disk quarantine, not an infinite loop or a silent drop
   The original design (failure -> count -> auto-terminate) silently dropped any record Kafka
   rejected, which a team review correctly flagged: a failure was counted but the data was gone
   for good. An unbounded retry loop was also rejected, for the opposite reason: if Kafka is down
   for an extended period, a loop with no exit would retry forever and never free up the connection
   queue. The design above is bounded (an explicit counter-based cap of 5 retries, enforced by the
   RouteOnAttribute "lt(6)" check, not NiFi's own scheduling) and persistent on give-up (quarantined
   to a real file on disk, reprocessable once Kafka is back, not discarded).

   Important, tested distinction between two different failure modes (see "Live failure-mode
   tests" below for the actual evidence):
   - Kafka broker totally unreachable (e.g. the container is stopped): NiFi's own Kafka client
     cannot even construct a producer (DNS/connect failure at a level below FlowFile routing). NiFi
     handles this itself by yielding PublishKafka_2_6 for ~1 sec and leaving the FlowFile safely
     queued upstream; every record already in flight stays queued and is published automatically
     the moment Kafka comes back, with ZERO data loss and none of the counters above incrementing.
     Confirmed live: stopped the kafka container, left a record queued, restarted kafka ~2 minutes
     later - it published on the next cycle, no manual action needed.
   - An individual publish attempt fails but the Kafka client itself is reachable (e.g. the topic or
     broker address the processor is configured with cannot actually be reached, but the hostname
     resolves) - this DOES route the FlowFile to the "failure" relationship and exercises the bounded
     retry/quarantine chain above. Confirmed live (see below): exactly 5 retries, then quarantine.

Environment / bootstrap-address documentation
   NiFi (PublishKafka_2_6) runs inside the "nifi" Docker container, on the same custom Docker
   network ("kafka-net") as the "kafka" container, and reaches it by container name: kafka:29092.
   Kafka's "kafka" container advertises two listeners: PLAINTEXT on :29092 for other containers on
   kafka-net, and PLAINTEXT_HOST on :9092, published to the Windows host. The Kafka CLI tools (used
   for manual checks below) and Person 4's Spark job run outside that Docker network (WSL2/Windows
   host), so they use localhost:9092, the host-published port, not the container-name address -
   kafka:29092 would not resolve there at all. This is two different network vantage points onto
   the same single broker and the same topic (bluesky-languages), not an inconsistency to make
   uniform; using the same address everywhere would actually break one side or the other.

   Verified directly, not just asserted: from inside the nifi container,
     docker exec nifi bash -c "timeout 3 bash -c 'echo > /dev/tcp/kafka/29092'"      -> connects
     docker exec nifi bash -c "timeout 3 bash -c 'echo > /dev/tcp/localhost/9092'"   -> connection refused
   and from the host/WSL2 side, `kafka-topics.sh --bootstrap-server localhost:9092 --describe
   --topic bluesky-languages` succeeds (see the --describe output below), confirming each component
   really does reach Kafka through the address documented for it, from where it actually runs.

Replication factor = 1 - what this does and does not mean
   acks=all ("Guarantee Replicated Delivery") with replication-factor=1 only means the single
   broker's leader (the only replica there is) durably wrote the record to disk before acking it.
   This is NOT high availability and NOT replicated storage: there is exactly one copy of every
   record, on one broker, in this single-broker development setup. If that broker's disk is lost,
   the data is lost. This is intentional and appropriate for a course-project dev environment, not
   a production claim, and is written here explicitly so it is not read as more than it is.

Kafka topic
   bluesky-languages, 1 partition, replication factor 1 (team plan values, single-broker dev setup,
   kept as-is). Created explicitly as required by the project brief ("Create the topic before you
   run the flow, using the kafka-topics script with --create"), not left to auto-create:

     docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
       --create --topic bluesky-languages --partitions 1 --replication-factor 1
     -> Created topic bluesky-languages.

     docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
       --describe --topic bluesky-languages
     -> Topic: bluesky-languages  TopicId: qZ6oe_bETPShl4eRKe6jsA  PartitionCount: 1
        ReplicationFactor: 1  Configs: min.insync.replicas=1
        Partition: 0  Leader: 1  Replicas: 1  Isr: 1

   (An earlier run had let auto.create.topics.enable create it implicitly on first publish; the
   topic was deleted and recreated with the explicit command above on 2026-12-18 so the project's
   "commands used to create them" requirement has direct evidence, not just an auto-created topic.)

Kafka setup used here (Docker, not WSL2-native)
   Both NiFi and Kafka run as separate Docker containers, connected to the same custom network, so
   they can resolve each other by container name. This also avoids a networking issue found while
   testing (see below): a WSL2-native Kafka broker and a Docker Desktop container do not reliably
   reach each other through host.docker.internal/localhost in this environment, even though each
   can reach a container's own published ports.

   docker network create kafka-net
   docker network connect kafka-net nifi        (nifi container was already running)
   docker run -d --name kafka --network kafka-net ^
     -p 9092:9092 ^
     -e KAFKA_NODE_ID=1 ^
     -e KAFKA_PROCESS_ROLES=broker,controller ^
     -e KAFKA_LISTENERS=PLAINTEXT://:29092,PLAINTEXT_HOST://:9092,CONTROLLER://:9093 ^
     -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://kafka:29092,PLAINTEXT_HOST://localhost:9092 ^
     -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT,CONTROLLER:PLAINTEXT ^
     -e KAFKA_INTER_BROKER_LISTENER_NAME=PLAINTEXT ^
     -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER ^
     -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@kafka:9093 ^
     -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 ^
     apache/kafka:latest

   - kafka:29092   is what PublishKafka_2_6 (inside the nifi container) connects to.
   - localhost:9092 (published to the Windows host) is what kafka-topics.sh / the console
     producer/consumer, run from WSL2, connect to for manual checks.

   kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic bluesky-languages
     -> PartitionCount: 1, ReplicationFactor: 1

Message published (one JSON record per FlowFile, unchanged from Person 2's "to-kafka" output):
   {"lang":"en","time_us":1796333401000000}

HOW TO IMPORT AND RUN THE TEST ON YOUR MACHINE
==============================================
1. Import
   Drag "Process Group" onto the canvas, click the upload icon, choose Bluesky-Language-Radar-P3.flow.json.
   This already contains Person 1 + Person 2 + Person 3's processors (it is their group, extended).
   Same parameter-context note as Person 2's README: NiFi reuses a context with the same name if
   you already have one. Check Configure > General > Process Group Parameter Context.

2. Start Kafka and NiFi as containers on a shared Docker network (commands above). Create the
   topic ahead of time if you want to, or just let auto-create handle it on first publish.

3. Set PublishKafka_2_6's "Kafka Brokers" property to match your Kafka container's name/port on
   that network (kafka:29092 here). Do not use localhost/host.docker.internal from inside the NiFi
   container for a Dockerized broker - see the networking problem below.

4. Run the same plan-sample filter test as Person 2 (person2_filtering/README.txt, steps 2-4), but
   also start PublishKafka_2_6 and UpdateCounter before copying the test files into fallback_in.

5. Check the result
   kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic bluesky-languages \
     --from-beginning --timeout-ms 5000
   Expect 9 messages, matching Person 2's documented plan-sample result exactly:
     en x4, ar x3, ja x1, pt x1
   Counters page: kafka_publish_success = 9, kafka_publish_failed / kafka_retry_count /
     kafka_quarantine_count = 0 (none of the failure path should trigger on a healthy run).
     The old counter name lang.publish_failed was renamed in place to kafka_publish_failed
     (same processor, same failure relationship, new name) - it will not appear separately.

Test results here (2026-12-04)
------------------------------
Plan sample (same 12 files as Person 2's test): 9 messages published to bluesky-languages, consumed
   and counted as en=4, ar=3, ja=1, pt=1 - an exact match to Person 2's documented expected counts
   for this sample (lang.kept=9). lang.publish_failed = 0. This also serves as the project's
   end-to-end test (NiFi ingest/filter -> Kafka), since it runs the full chain from fallback replay
   through to a Kafka consumer.

Problems found while testing (all in the test/dev environment, not in the flow logic)
   - org.apache.kafka.common.errors.TimeoutException: Topic bluesky-languages not present in
     metadata after 5000 ms, from PublishKafka_2_6, on every first attempt.
     Cause: a classic advertised.listeners mismatch at first (tried a WSL2-native Kafka broker with
     advertised.listeners pointed at host.docker.internal); after fixing that it STILL failed.
     Real cause: a WSL2-native process and a Docker Desktop container do not reliably reach each
     other over host.docker.internal/localhost on this machine, even though both can independently
     reach a container's own published port. Confirmed with:
       docker exec nifi bash -c "timeout 3 bash -c 'echo > /dev/tcp/host.docker.internal/9092'"
         -> connection refused / unreachable from inside the nifi container
       Test-NetConnection -ComputerName localhost -Port 9092   (from Windows PowerShell)
         -> succeeded, but over a different network path (::1) than the container was using.
     Fix: moved Kafka into Docker too, on a custom network shared with the nifi container
     (docker network connect), addressed by container name (kafka:29092). This fully resolved it.
   - First attempt to create the topic manually returned TopicExistsException - auto-create had
     already created it (with the correct partitions=1/replication=1) from an earlier failed
     publish attempt. No action needed; verified with --describe.
   - GetFile (Person 1/2's fallback replay) deletes its source files after reading, so the 12
     sample files had to be re-copied into fallback_in for every retest during the networking
     troubleshooting above.

Re-verification (2026-12-18)
   After restarting the nifi/kafka Docker containers and recreating the topic explicitly (see
   above), re-ran the same plan-sample test with no other changes: 9/9 messages on
   bluesky-languages, same distribution as before (en 4, ar 3, ja 1, pt 1). Confirms the pipeline
   survives a container restart and an explicit topic re-create without any flow changes.

Failure-handling redesign (2026-12-18) - live tests of the retry/quarantine chain
-----------------------------------------------------------------------------------
Counters before any of this: kafka_publish_success did not exist yet (success was auto-terminated
uncounted). After adding the chain described above and restarting the affected processors:

Test 1 - Kafka entirely unreachable (container stopped)
   docker stop kafka, then copied one test record into fallback_in. The record stayed queued
   upstream of PublishKafka_2_6 (NiFi's Kafka client could not even construct a producer -
   "Failed to obtain Kafka Producer", DNS/connect failure below FlowFile routing - confirmed in
   nifi-app.log). None of kafka_publish_failed/kafka_retry_count/kafka_quarantine_count moved.
   docker start kafka, waited ~15s: kafka_publish_success incremented on the next cycle with no
   manual intervention. Zero data loss, zero manual steps, for a total-outage scenario.

Test 2 - Kafka reachable but this one publish cannot succeed (misconfigured bootstrap.servers)
   Temporarily pointed PublishKafka_2_6's Kafka Brokers at kafka:9999 (resolves, but nothing is
   listening), copied one test record into fallback_in, waited. Result, read from the Counters
   page afterwards: kafka_publish_failed=6, kafka_retry_count=5, kafka_quarantine_count=1 - exactly
   one initial failure plus 5 bounded retries, then quarantine, as designed. The record appeared in
   /opt/nifi/data/kafka_dlq/ on disk (not lost). Reverted Kafka Brokers back to kafka:29092,
   restarted the processor, confirmed normal publishing resumed (kafka_publish_success incremented
   on a fresh test record).

Test 3 - Reprocessing a quarantined record
   Started "DLQ replay (GetFile)" (normally left stopped) with the quarantined file still in
   /opt/nifi/data/kafka_dlq/. Within one scheduling cycle the file was removed from the quarantine
   directory and a matching message appeared on the bluesky-languages topic via the console
   consumer. Stopped the processor again afterwards. This is the documented way to drain the DLQ:
   start "DLQ replay (GetFile)" once Kafka is confirmed healthy, let it empty the directory, stop it.

Transactions (Use Transactions=true) - evaluated and reverted
   Enabling Kafka transactions (Use Transactions=true, Transactional Id Prefix=bsky-p3-) was tried
   as a way to reduce duplicate-on-retry risk (see "Duplicates" below), since acks=all was already
   satisfied as NiFi requires. Tested live against a stopped Kafka container: with transactions on,
   PublishKafka_2_6's single processing thread blocked for several minutes inside
   producer.initTransactions() trying to reach the (unreachable) transaction coordinator, ignoring
   max.block.ms/ack.wait.time entirely, and only resumed once Kafka came back - during that time the
   processor's thread was stuck and the failure/retry/quarantine chain above never engaged at all,
   which defeats its purpose. This is a worse failure mode than the one being fixed, so Use
   Transactions was reverted to false. Documented here instead of silently dropped, since it is a
   real, tested finding: Kafka transactions and the bounded fail-fast retry design built here do not
   combine safely against this processor/client version during a full broker outage.

Duplicates / delivery semantics (no personal identifier added, no exactly-once claim)
   This pipeline is at-least-once: a record that fails to publish is retried (bounded, as above);
   if the retry actually reached Kafka but the acknowledgment was lost in transit, the record could
   be sent again, producing a duplicate on the topic. There is no claim of exactly-once delivery,
   and none is implemented - transactions were evaluated for this specifically and rejected for the
   operational reason above, not because duplicates don't matter.
   The message contract (lang + time_us only) has no dedicated unique event id, so Spark/Person 4 or
   any downstream consumer cannot currently de-duplicate by an explicit key. Fixing this with a
   stable event identifier would mean adding one to the message upstream (Person 1/2's territory,
   not done here) - and it will NOT be a personal identifier (no DID/handle): per the project's own
   privacy-stripping requirement (Person 1's Jolt transform already removes personal data before
   this stage), no such identifier belongs in this message at all. This is a known, documented
   limitation, not a hidden gap: duplicates are possible but rare (only on the narrow window where a
   send succeeds but its ack is lost), and the system does not overclaim beyond at-least-once.

Not tested / not done
   - A sustained live run from the real Jetstream source through to Kafka (only the fallback-replay
     test sample was used here; Person 1/2's live-source controller services are disabled in this
     copy of the flow, same as in person2_filtering).
   - Multi-broker / multi-partition Kafka (team plan uses 1 partition, replication factor 1, by
     design, for this single-broker dev setup - see "Replication factor = 1" above for what this
     does and does not provide).
   - Spark consuming from this topic (Person 4): not started from here (see person4_spark/README.md
     for Person 4's own Kafka-consumption testing).
   - A stable, unique per-event id for downstream de-duplication (see "Duplicates" above - would
     require an upstream change outside this folder's scope).
