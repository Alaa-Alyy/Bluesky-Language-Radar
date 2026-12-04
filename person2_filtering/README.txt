Bluesky Language Radar (project 2) - Person 2: Filtering and normalization
==========================================================================

Built on top of Person 1's export (person1_ingestion/Bluesky-Language-Radar.flow.json), imported
as a SEPARATE process group. The original group and the person1_ingestion folder were not changed.
NiFi 1.28.1 on Ubuntu (WSL2), https://localhost:8443/nifi/
Process group: Bluesky-Language-Radar-P2   Parameter context: Bluesky-Language-Radar-P2

Files in this folder
--------------------
Bluesky-Language-Radar-P2.flow.json   Full flow: Person 1 ingestion + Person 2 filtering, 2 controller
                                      services, parameter context. Sensitive values are not exported.
test_sample/s01..s12.json             The plan's filter-test sample (section 7, page 13), REBUILT from the
                                      table because sample_events.zip was not available. Shape = Jolt
                                      output; time_us = 2026-12-03 23:30:00 Cairo + the table offset.
test_sample/_expected_routes.json     Expected route per file (test key only, never copy it into fallback_in).
test_edge_cases/e01..e14.json         14 extra files written for Person 2's own rule (not from the plan).
test_edge_cases/_expected_routes.json Expected route per file.
test_evidence/01_sample_filter_test.txt   Plan sample: expected vs actual, per file.  PASS 12/12
test_evidence/02_edge_case_test.txt       Edge cases: expected vs actual, per file.   PASS 14/14
test_evidence/03_real_data_test.txt       1200 real recorded events vs independent computation. PASS
test_evidence/04_exported_flow_summary.txt What is inside the exported flow.
Note: copy only the sNN/eNN .json files into fallback_in, NOT the _expected_routes.json files
(GetFile would read them as events; they would show up as one extra dropped_basic).

What Person 2 adds (starts at Person 1's funnel after connection "ingested")
---------------------------------------------------------------------------
funnel --from-ingested--> 4 has_lang (RouteOnAttribute)
   has_lang = ${kind:equals('commit'):and(${operation:equals('create')}):and(${lang_raw:isEmpty():not()})}
   unmatched --dropped-basic--> Counter lang.dropped_basic   (deletes, updates, identity/account
                                                               events, posts without a language)
   has_lang --has-lang--> 5 Normalize lang (UpdateAttribute)
   lang = ${lang_raw:trim():toLower():substringBefore('-'):substringBefore('_')}
          en-US, EN, en_GB, " en " -> en ;  ar-EG, AR -> ar ;  pt-BR -> pt ;  zh-Hant -> zh
   --normalized--> 6 Team rule valid (RouteOnAttribute)
   valid = ${lang:matches('[a-z]{2,3}'):and(${lang:matches('und|mul|zxx|mis'):not()}):and(${time_us:matches('[0-9]+')})}
   unmatched --dropped-rule--> Counter lang.dropped_rule
   valid --valid--> 7 Counter lang.kept --kept--> 8 Build Kafka message (ReplaceText)
   Replacement Strategy = Always Replace, Evaluation Mode = Entire text
   Replacement Value    = {"lang":"${lang}","time_us":${time_us}}
   success --to-kafka--> funnel "HANDOFF -> Person 3"
   failure --build-failure--> Counter lang.build_failed   (added: not in the plan; it should stay 0)

Message handed to Person 3 on "to-kafka" (one JSON record per FlowFile):
   {"lang":"en","time_us":1796333401000000}
   lang = string, 2-3 lower-case letters; time_us = number (no quotes), microseconds.
Person 3 connects the "HANDOFF -> Person 3" funnel to PublishKafka_2_6 (topic bluesky-languages).

Counters
   Person 2 filter:  lang.kept, lang.dropped_basic, lang.dropped_rule
                     rejected total = lang.dropped_basic + lang.dropped_rule
   Data preparation errors (Person 1, kept separate): lang.parse_failed, lang.extract_failed
   Output build error: lang.build_failed
   A counter appears on the Counters page only after it has been incremented once.

Team rule - paragraph for the report
------------------------------------
After normalization we keep a post only if its language code is 2 or 3 lower-case letters, it is
not one of the special ISO 639 codes und (undetermined), mul (multiple), zxx (no linguistic content)
or mis (uncoded), and its time_us is a whole number. The special codes are not real languages, so
counting them would distort the percentages. The letters-only check rejects odd values (for example
"english" or a value containing a quote). This also guarantees that ReplaceText always builds valid
JSON and that Spark can parse time_us as a long. A post with several language tags is counted once,
by its first tag, so the shares add up to 100%. The tag is the one the user's app sets; it is not
detected from the text. Report this as a limitation.
Observed: in the 7263 real events recorded by Person 1 (90 s), the rule rejected 0 events (no
und/mul/zxx/mis appeared). Its effect is shown by the plan sample (s11 = und) and the edge cases.


HOW TO IMPORT AND RUN THE TEST ON YOUR MACHINE
==============================================
1. Import
   Drag "Process Group" onto the canvas, click the upload icon, choose Bluesky-Language-Radar-P2.flow.json.
   You can type the team name "Bluesky-Language-Radar" in the name field if you do not already have
   a group with that name.
   Note: NiFi reuses an existing parameter context with the same name ("Bluesky-Language-Radar-P2") if
   you have one. That is how the first import here ended up sharing Person 1's context.
   Check under Configure > General > Process Group Parameter Context.

2. Folders: absolute Linux paths. NiFi does not expand "~".
     mkdir -p /home/<you>/bsky/p2/fallback_in /home/<you>/bsky/p2/fallback_master

3. Parameters: hamburger menu > Parameter Contexts > Bluesky-Language-Radar-P2 > edit
     fallback.in.dir       -> /home/<you>/bsky/p2/fallback_in
     fallback.master.dir   -> /home/<you>/bsky/p2/fallback_master
     truststore.password   -> changeit   (sensitive: it is empty after import)
     truststore.path/type  -> only needed for the live source. See person1_ingestion/README.txt step 3.
     fallback.recording    -> leave false
   The filter test does NOT need the controller services (it uses the GetFile path).
   Enable them only for a live run.

4. Run the plan-sample filter test
   a. Right-click the group > Empty all queues. Counters page: reset the lang.* counters of this group.
   b. Start, inside the group: "3 Extract 4 attributes", "Counter lang.extract_failed", and all Person 2
      processors (4 has_lang, 5 Normalize lang, 6 Team rule valid, 7 Counter lang.kept,
      8 Build Kafka message, Counter lang.dropped_basic, Counter lang.dropped_rule, Counter lang.build_failed).
      Leave "Counter lang.dropped_basic/rule" STOPPED if you want to see WHICH files were rejected:
      the rejected FlowFiles then wait on dropped-basic / dropped-rule, where you can List queue them.
   c. cp test_sample/s*.json /home/<you>/bsky/p2/fallback_in/
   d. Start "1b Fallback rate 20/s (ControlRate)", then "1b Fallback replay (GetFile)". It takes about a second.
   e. Stop GetFile and ControlRate.

5. Check the result
   Counters page (hamburger menu > Counters):
     lang.kept = 9   lang.dropped_basic = 2   lang.dropped_rule = 1
     lang.extract_failed = 0   lang.build_failed = 0
   Connection "to-kafka": 9 FlowFiles. List queue > eye icon (view content):
     s01 {"lang":"en","time_us":1796333401000000}   s06 {"lang":"ja","time_us":1796333425000000}
     s02 {"lang":"en","time_us":1796333405000000}   s07 {"lang":"en","time_us":1796333461000000}
     s03 {"lang":"en","time_us":1796333410000000}   s08 {"lang":"ar","time_us":1796333470000000}
     s04 {"lang":"ar","time_us":1796333415000000}   s09 {"lang":"pt","time_us":1796333480000000}
     s05 {"lang":"ar","time_us":1796333420000000}
   Rejected: s10 (no langs) and s12 (delete) -> basic ; s11 (und) -> rule.
   Per minute (what Person 4 must get): 23:30 window en 3, ar 2, ja 1 (total 6);
                                        23:31 window en 1, ar 1, pt 1 (total 3).
   Attributes tab on any to-kafka FlowFile: lang_raw = original tag, lang = normalized code.
   Repeat with test_edge_cases/e*.json (NOT _expected_routes.json): kept 4, basic 3, rule 7.

Test results here (2026-12-04)
------------------------------
Plan sample   12/12 files routed as expected. kept 9, dropped_basic 2, dropped_rule 1; errors 0.
              9 messages exactly {"lang","time_us"}, time_us unchanged and numeric.
Edge cases    14/14 as expected. kept 4, dropped_basic 3, dropped_rule 7; errors 0.
Real data     1200 recorded live events: kept 641, dropped_basic 559, dropped_rule 0, all equal to an
              independent Python computation. 641 messages on to-kafka; the 100 NiFi can list were
              checked one by one, 100/100 exact. Top languages: en 455, ja 48, es 47, pt 19, de 18.

Problems found while testing (all in the test setup, not the flow)
  - First import shared Person 1's parameter context. The copy now has its own context and folders.
  - "cp e*.json" also copied expected.json (its name starts with "e"), which counted as one
    extra dropped_basic. Renamed to _expected_routes.json and reran.
  - Reject counters left running from a previous run hid which file took which route. The test now
    stops them first and lists the dropped-basic / dropped-rule queues before counting.

Not tested / not done
  - Live Jetstream through this copy: its controller services are left DISABLED. Person 2 only reads
    attributes, so live and fallback FlowFiles are identical at "ingested" (shown in Person 1's tests).
  - Screenshots of processor settings and the Counters page: take them in the NiFi UI. They could not
    be captured from the command line.
  - Kafka publishing (Person 3) and Spark (Person 4): not started.
  - The original sample_events.zip: not available, so the sample was rebuilt from the table on page 13.
  - lang.parse_failed (Person 1): still wired and untested.
