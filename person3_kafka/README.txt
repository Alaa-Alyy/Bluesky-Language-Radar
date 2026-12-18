Bluesky Language Radar (project 2) - Person 3: Kafka publish
==============================================================

Built on top of Person 2's export (person2_filtering/Bluesky-Language-Radar-P2.flow.json), inside
the SAME process group: added two processors (PublishKafka_2_6, UpdateCounter) and one connection
to the existing "HANDOFF -> Person 3" funnel. Nothing belonging to Person 1 or Person 2 was changed.
NiFi 1.28.1, Kafka (apache/kafka Docker image), both running as Docker containers on Windows (WSL2).
Process group: Bluesky-Language-Radar-P2   Parameter context: Bluesky-Language-Radar-P2

Files in this folder
--------------------
Bluesky-Language-Radar-P3.flow.json   Full flow: Person 1 ingestion + Person 2 filtering + Person 3
                                       Kafka publish. Same export, now including PublishKafka_2_6
                                       and UpdateCounter. Sensitive values are not exported.
screenshots/01_publishkafka_properties.png   PublishKafka_2_6 Properties: Kafka Brokers=kafka:29092,
                                       Topic Name=bluesky-languages, Use Transactions=false,
                                       Delivery Guarantee=Guarantee Replicated Delivery (acks=all).
screenshots/02_flow_canvas_wiring.png  Full canvas: funnel "to-kafka" -> PublishKafka_2_6
                                       --failure--> UpdateCounter (lang.publish_failed), alongside
                                       Person 1/2's processors.

What Person 3 adds (starts at the "HANDOFF -> Person 3" funnel after connection "to-kafka")
---------------------------------------------------------------------------------------------
funnel --(unlabeled)--> PublishKafka_2_6
   Kafka Brokers (bootstrap.servers) = kafka:29092   (container-name address, see Kafka setup below)
   Topic Name                        = bluesky-languages
   Use Transactions                  = false          (team plan value, kept as-is)
   Delivery Guarantee (acks)         = all             ("Guarantee Replicated Delivery")
   Security Protocol                 = PLAINTEXT
   success  --auto-terminate-->  (nothing to do once Kafka accepts the record)
   failure  --failure-->  UpdateCounter (counter-name = lang.publish_failed, delta = 1)
   UpdateCounter success --auto-terminate-->

Design note: no retry/loop-back on failure
   The team plan's generic design loops failed records back to be retried. That was deliberately
   NOT implemented here: looping PublishKafka_2_6's own "failure" relationship back into itself (or
   back upstream) can retry forever if Kafka is down, which would never drain the queue and would
   hide the real problem. Instead, a failed publish is counted once (lang.publish_failed) and the
   FlowFile is dropped (auto-terminated on UpdateCounter's success). If lang.publish_failed is ever
   > 0 in a real run, that means Kafka was unreachable and should be investigated directly (broker
   logs), not retried blindly from inside the flow.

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
   Counters page: lang.publish_failed = 0.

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

Not tested / not done
   - A sustained live run from the real Jetstream source through to Kafka (only the fallback-replay
     test sample was used here; Person 1/2's live-source controller services are disabled in this
     copy of the flow, same as in person2_filtering).
   - Multi-broker / multi-partition Kafka (team plan uses 1 partition, replication factor 1, by
     design, for this single-broker dev setup).
   - Spark consuming from this topic (Person 4): not started.
