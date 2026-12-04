Bluesky Language Radar (project 2) - Person 1: Ingestion
=========================================================

NiFi 1.28.1 on Ubuntu (WSL2), https://localhost:8443/nifi/
Process Group: Bluesky-Language-Radar   Parameter Context: Bluesky-Language-Radar

Files in this folder
--------------------
Bluesky-Language-Radar.flow.json  NiFi flow definition: process group, its 2 controller services
                                  and its parameter context. Sensitive values are NOT exported.
fallback_master/                  7263 cleaned Jetstream events, one JSON per file (Jolt output only).
README.txt                        this file (kept outside fallback_master so GetFile never reads it).


AFTER IMPORTING THE FLOW ON ANOTHER MACHINE (must do)
=====================================================
1. Import: drag "Process Group" onto the canvas, click the upload icon, choose
   Bluesky-Language-Radar.flow.json, Add. The parameter context is created with it.
   (If a context with the same name already exists, NiFi may name the new one "... (1)".)

2. Create the folders. Use absolute Linux paths: "~" is NOT expanded by NiFi.
   The user that runs NiFi must be able to read and write them.
     mkdir -p /home/<you>/bsky/fallback_master /home/<you>/bsky/fallback_in
     cp person1_ingestion/fallback_master/* /home/<you>/bsky/fallback_master/

3. Edit the parameters: hamburger menu > Parameter Contexts > Bluesky-Language-Radar > edit.
   parameter             value here                                                   change?
   fallback.master.dir   /home/rahma/bsky/fallback_master                             YES: your path
   fallback.in.dir       /home/rahma/bsky/fallback_in                                 YES: your path
   truststore.path       /usr/lib/jvm/java-21-openjdk-amd64/lib/security/cacerts      check it
   truststore.type       JKS                                                          check it
   truststore.password   (sensitive, empty after import)                              YES: changeit
   fallback.recording    false                                                        leave false
   Find your JDK 21 truststore and its type:
     readlink -f "$(dirname "$(readlink -f "$(which java)")")/../lib/security/cacerts"
     head -c 4 <that file> | xxd     ->  "feed feed" = JKS, anything else = PKCS12
   (Ubuntu's openjdk-21 file is JKS; Oracle/Temurin JDKs ship PKCS12.)

4. Enable the controller services: right-click the group > Configure > Controller Services.
   Enable "Jetstream SSL (JDK cacerts)" first, then "Jetstream WebSocket client".
   If the SSL service is invalid, the truststore path/type/password is wrong.

5. Nothing to change in the processors themselves: every path and the truststore come from parameters.


Fallback recording
------------------
Files:     7263
Recorded:  2026-12-04 00:01:56 -> 00:03:26 (UTC+02:00, Cairo), about 90 seconds
Source:    wss://jetstream2.us-east.bsky.network/subscribe?wantedCollections=app.bsky.feed.post
Content:   kind commit 4963, identity 2256, account 44.
           3978 of them are new posts (commit/create) with a language tag.
Shape:     {"kind":"commit","time_us":<micros>,"commit":{"operation":"create","record":{"langs":["en"]}}}
           identity/account events keep only {"kind":...,"time_us":...}.
           No DID, handle, post text or rkey in any file (checked on all 7263 files).

Flow (inside the process group)
-------------------------------
Controller services
  Jetstream SSL (JDK cacerts)   StandardRestrictedSSLContextService, truststore from #{truststore.*}
  Jetstream WebSocket client    JettyWebSocketClient, URI above, Max Text Message Size 1 MB

Live path
  1 Jetstream live (ConnectWebSocket)   client id bsky; only "text message" goes on
        --raw-events-->
  2 Strip personal data (Jolt)          shift: kind, time_us, commit.operation, commit.record.langs
        --clean-events-->  3 Extract 4 attributes (EvaluateJsonPath)
        --to-recording-gate-->  Recording gate (RouteOnAttribute)
                                  record = ${#{fallback.recording}:equals('true')}
                                  unmatched (recording off) is auto-terminated
              --record-fallback-->  Record fallback (PutFile) -> #{fallback.master.dir}
        --jolt-failure-->  Counter lang.parse_failed
Fallback path (replaces only the live source)
  1b Fallback replay (GetFile, #{fallback.in.dir}, Keep Source File=false)
        --fallback-files--> 1b Fallback rate 20/s (ControlRate: flowfile count, 20, 1 sec;
                                                    yield 100 ms, see test results)
        --fallback-rated--> 3 Extract 4 attributes (EvaluateJsonPath)
Extraction
  3 EvaluateJsonPath  Destination=flowfile-attribute, Path Not Found=ignore
        kind=$.kind  operation=$.commit.operation  lang_raw=$.commit.record.langs[0]  time_us=$.time_us
        --ingested (matched)--> funnel "HANDOFF -> Person 2"
        --extract-failure (failure, unmatched)--> Counter lang.extract_failed

Error counters (Person 1 only, separate from Person 2's filter rejects):
  lang.parse_failed    Jolt failure. WIRED BUT NOT YET TESTED: no malformed live event occurred
                       and the fallback path does not pass through Jolt.
  lang.extract_failed  EvaluateJsonPath failure or unmatched (tested).
A counter only appears on the Counters page after it has been incremented at least once.
Events without a language (identity, account, delete, posts without langs) are NOT dropped
here: they reach "ingested" with an empty lang_raw and Person 2 filters them.

How to run
----------
Live:
  1. Services enabled, fallback.recording = false.
  2. Start Jolt, EvaluateJsonPath, Recording gate, PutFile and the two counters, then ConnectWebSocket.
     Gate and PutFile can stay running: with recording off, nothing reaches PutFile and the
     record-fallback queue stays empty.
  3. Watch "raw-events": it should stay at or near 0. Jetstream sends about 80-90 events/s, so
     stop the source when done: nothing consumes "ingested" until Person 2 connects the funnel
     (default back-pressure there is 10000 FlowFiles).
Record a new fallback:
  Set parameter fallback.recording = true (NiFi restarts the gate by itself; the live source keeps
  running). Wait 1-2 minutes, then set it back to false.
  Every recorded file is added to #{fallback.master.dir}. Update the count above if you record again.
Fallback replay:
  1. cp /home/rahma/bsky/fallback_master/* /home/rahma/bsky/fallback_in/
     Full set: 7263 files / 20 per s = about 6 minutes. Copy fewer for a quick run.
  2. Start EvaluateJsonPath, the extract counter, ControlRate, then GetFile.
     GetFile deletes what it reads; the master copy is never touched.
Before each repeated test: empty the queues (right-click > Empty Queue) and reset counters.

Test results
------------
2026-12-03/04, first round
  Smoke test    Jetstream reachable over TLS; events arrive with commit.record.langs.
  Live, 35 s    3102 events reached ingested; raw-events stayed at 0. Sample of 100: no DID/text/rkey,
                time_us numeric 100/100.
  Recording     90 s: 7263 files, all clean JSON; raw-events peaked at 6.
  Fallback      100 files: attributes equal to the live run for the same events 100/100;
                content equal to the recorded file 100/100.
  Error path    A non-JSON file in fallback_in -> lang.extract_failed = 1, nothing on ingested.
2026-12-04, recording gate and ControlRate
  Gate, live source kept running for 55 s, PutFile running the whole time (files went to a
  temporary test folder, deleted afterwards; fallback_master stayed at 7263):
    recording OFF 20 s   ingested 0 -> 1689, record-fallback 0, files written 0
    recording ON  20 s   1483 files written, all clean; record-fallback 0, raw-events 0
    recording OFF 15 s   ingested kept growing (-> 4456), files written 0, record-fallback 0
    ConnectWebSocket stayed RUNNING through both parameter changes.
  ControlRate   1200 files: with the default 1 s yield, 17.1 files/s (70.4 s).
                After setting yield to 100 ms: 19.9 files/s (60.3 s), which matches 20/s.
                The first second can pass up to 20 at once (burst), then it is steady.
                Attributes of replayed files equal the values in the files 100/100 (sampled).

Privacy note
------------
Jolt runs right after the source, and only Jolt output is ever written to disk by this flow.
NiFi's own content/provenance repositories still keep the raw events temporarily under the
global retention settings, which were left unchanged (archive 7 days, provenance 30 days).
Do not open content on the "raw-events" queue or ConnectWebSocket provenance in screenshots.
