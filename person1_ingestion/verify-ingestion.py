import csv
import importlib
import json
import os
import pathlib
import signal
import subprocess
import time
import uuid

os.environ["PERSON1_ISOLATED_TEST"] = "1"
nifi = importlib.import_module("nifi-local")
api = nifi.api
root = api("/flow/process-groups/root")["processGroupFlow"]["id"]
group = nifi.install(root, os.environ.get("PERSON1_TEST_GROUP", "Bluesky-Language-Radar Person 1 Verified"))
directory = pathlib.Path("/dev/shm/bsky-person1-live")
artifacts = pathlib.Path(__file__).resolve().parent
os.umask(0o077)


def component_state(processor_id, state):
    path = f"/processors/{processor_id}"
    revision = api(path)["revision"]
    api(path + "/run-status", "PUT", json.dumps({"revision": revision, "state": state}).encode())


def snapshots():
    status = api(f"/flow/process-groups/{group}/status?recursive=true")["processGroupStatus"]["aggregateSnapshot"]
    queues = {x["connectionStatusSnapshot"]["name"]: x["connectionStatusSnapshot"]["flowFilesQueued"] for x in status["connectionStatusSnapshots"]}
    run = {x["processorStatusSnapshot"]["name"]: x["processorStatusSnapshot"]["runStatus"] for x in status["processorStatusSnapshots"]}
    return queues, run


def processor(name):
    return next(x for x in api(f"/process-groups/{group}/processors")["processors"] if x["component"]["name"].startswith(name))


def counter():
    data = api("/counters")["counters"]["aggregateSnapshot"]["counters"]
    return sum(int(item["valueCount"]) for item in data
               if item["name"] == "lang.parse_failed" and item["context"].endswith(f"({parse_processor})"))


def wait_until(check, timeout=20):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = check()
        if result:
            return result
        time.sleep(0.2)
    raise RuntimeError("Timed out waiting for NiFi to reach expected state")


def inject(content):
    pending = directory / ".fixture"
    pending.write_bytes(content)
    pending.rename(directory / f"{uuid.uuid4()}.json")


assert not list(directory.glob("*.json")), "Test requires an empty, dedicated spool"
starts = ["Counter lang.parse_failed", "Counter lang.extract_failed", "3 Extract", "Recording gate", "Validate cleaned", "2 Strip", "1 Jetstream live spool"]
jolt = processor("2 Strip")["id"]
get_file = processor("1 Jetstream live spool")["id"]
parse_processor = processor("Counter lang.parse_failed")["id"]
with (artifacts / "verification.jsonl").open("w", buffering=1) as results:
    def record(**evidence):
        line = json.dumps(evidence)
        print(line, flush=True)
        results.write(line + "\n")

    for name in starts:
        entity = processor(name)
        assert entity["component"]["validationStatus"] == "VALID", entity["component"].get("validationErrors")
        component_state(entity["id"], "RUNNING")
    try:
        initial = snapshots()[0]["ingested"]
        begin = counter()
        for case, relationship, event in [
            ("malformed", "jolt-failure", b'{"kind":'),
            ("missing_required", "schema-rejected", b'{"kind":"commit"}')
        ]:
            component_state(parse_processor, "STOPPED")
            inject(event)
            wait_until(lambda: snapshots()[0][relationship] == 1)
            record(case=case, observed_queue=relationship, queued=1, processor_status=snapshots()[1])
            component_state(parse_processor, "RUNNING")
            wait_until(lambda: counter() == begin + 1)
            assert snapshots()[0]["ingested"] == initial
            record(case=case, parse_failed_delta=counter()-begin, ingested_delta=0)
            begin += 1
        inject(b'{"kind":"commit","time_us":123456789,"did":"did:example:synthetic","handle":"synthetic.invalid","commit":{"operation":"create","rkey":"private","record":{"langs":["ar"],"text":"private fixture","extra":{"did":"synthetic"}}}}')
        wait_until(lambda: snapshots()[0]["ingested"] == initial + 1)
        ingested = next(x for x in api(f"/process-groups/{group}/connections")["connections"] if x["component"]["name"] == "ingested")["id"]
        listing = api(f"/flowfile-queues/{ingested}/listing-requests", "POST")["listingRequest"]["id"]
        try:
            listing_path = f"/flowfile-queues/{ingested}/listing-requests/{listing}"
            listed = wait_until(lambda: api(listing_path)["listingRequest"].get("flowFileSummaries"))
            assert len(listed) == 1, "This check requires a fresh isolated ingested queue"
            content = api(f"/flowfile-queues/{ingested}/flowfiles/{listed[0]['uuid']}/content", raw=True)
            assert json.loads(content) == {"kind":"commit","time_us":123456789,"commit":{"operation":"create","record":{"langs":["ar"]}}}
            record(case="synthetic_privacy", ingested_delta=1, exact_allowlist=True)
        finally:
            api(listing_path, "DELETE")

        with (artifacts / "live-spool-status.log").open("w") as live_log, (artifacts / "live-pressure.csv").open("w") as samples:
            receiver = subprocess.Popen(["java", "-cp", str(artifacts / "lib" / "*"), str(artifacts / "JetstreamSpool.java"), str(directory)], stdout=live_log, stderr=subprocess.STDOUT)
            writer = csv.writer(samples)
            writer.writerow(["phase", "elapsed_seconds", "spool_count", "raw_events", "getfile", "websocket_native", "jolt", "ingested"])
            start = time.monotonic()
            def sample(phase, seconds):
                rows = []
                for _ in range(seconds):
                    counts, run = snapshots()
                    pending = len(list(directory.glob("*.json")))
                    row = [phase, round(time.monotonic()-start, 2), pending, counts["raw-events"], run["1 Jetstream live spool (GetFile)"], run["1 Jetstream live (ConnectWebSocket)"], run["2 Strip personal data (Jolt)"], counts["ingested"]]
                    writer.writerow(row)
                    samples.flush()
                    rows.append(row)
                    time.sleep(1)
                return rows
            try:
                wait_until(lambda: snapshots()[0]["ingested"] > initial + 10, timeout=40)
                before = sample("before", 3)
                component_state(jolt, "STOPPED")
                blocked = sample("blocked", int(os.environ.get("PERSON1_HOLD_SECONDS", "20")))
                assert max(r[2] for r in blocked) == 32
                assert max(r[3] for r in blocked) <= 5
                assert all(r[2:4] == [32, 5] for r in blocked[-5:])
                component_state(jolt, "RUNNING")
                recovered = sample("recovery", 8)
                assert recovered[-1][-1] > blocked[-1][-1]
            finally:
                receiver.send_signal(signal.SIGTERM)
                receiver.wait(timeout=10)
            drained = sample("drain", 5)
            assert drained[-1][2:4] == [0, 0]
            record(case="live_pressure", before=before[-1], blocked=blocked[-1], recovered=recovered[-1], drained=drained[-1])
    finally:
        for name in starts[::-1]:
            component_state(processor(name)["id"], "STOPPED")
