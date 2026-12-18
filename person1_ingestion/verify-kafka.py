import importlib
import json
import os
from pathlib import Path
import subprocess
import time
import uuid

os.environ["PERSON1_ISOLATED_TEST"] = "1"
nifi = importlib.import_module("nifi-local")
api = nifi.api
root = api("/flow/process-groups/root")["processGroupFlow"]["id"]
spool = Path("/dev/shm/bsky-person1-live")
assert not list(spool.glob("*.json")), "An empty isolated spool is required"
os.umask(0o077)
servers = "127.0.0.1:19092"
topic = "person1-synthetic-" + uuid.uuid4().hex[:10]
cli = Path.home() / "iss-tools/kafka_2.13-3.9.2/bin"


def kafka(command, *args):
    return subprocess.check_output([str(cli / f"kafka-{command}.sh"),
                                    "--bootstrap-server", servers, *args],
                                   text=True, timeout=30)


def post(path, component):
    return api(path, "POST", json.dumps({"revision": {"version": 0}, "component": component}).encode())


def set_state(pid, state):
    path = f"/processors/{pid}"
    revision = api(path)["revision"]
    api(path + "/run-status", "PUT", json.dumps({"revision": revision, "state": state}).encode())


def wait(check):
    for _ in range(70):
        if check():
            return
        time.sleep(0.2)
    raise RuntimeError("Expected processor state was not reached")


def inject(content):
    staged = spool / ".kafka-fixture"
    staged.write_bytes(content)
    staged.rename(spool / (str(uuid.uuid4()) + ".json"))


def offset():
    return int(kafka("get-offsets", "--topic", topic).strip().split(":")[-1])


kafka("topics", "--create", "--topic", topic, "--partitions", "1", "--replication-factor", "1")
group = nifi.install(root, "Bluesky Person 1 Kafka verification " + topic[-6:])
path = f"/process-groups/{group}"
publisher = post(path + "/processors", {
    "type": "org.apache.nifi.processors.kafka.pubsub.PublishKafka_2_6",
    "bundle": {"group": "org.apache.nifi", "artifact": "nifi-kafka-2-6-nar", "version": "1.28.1"},
    "name": "Publish synthetic verification to Kafka",
    "position": {"x": 350,"y": 1050},
    "config": {"properties": {"bootstrap.servers": servers, "topic": topic, "use-transactions": "false"},
               "autoTerminatedRelationships": ["success", "failure"]},
})["id"]
handoff = next(c["component"]["destination"] for c in api(path + "/connections")["connections"]
               if c["component"]["name"] == "ingested")
post(path + "/connections", {
    "name": "test-kafka",
    "source": handoff,
    "destination": {"id": publisher, "groupId": group, "type": "PROCESSOR"},
})
processors = {x["component"]["name"]: x["id"] for x in api(path + "/processors")["processors"]}
parse = processors["Counter lang.parse_failed"]


def counter():
    return next((int(c["valueCount"]) for c in api("/counters")["counters"]["aggregateSnapshot"]["counters"]
                 if c["name"] == "lang.parse_failed" and c["context"].endswith(f"({parse})")), 0)


started = []
result = {"topic": topic, "cases": []}
try:
    for pid in [publisher, parse, processors["Counter lang.extract_failed"],
                processors["3 Extract 4 attributes (EvaluateJsonPath)"],
                processors["Recording gate (RouteOnAttribute)"],
                processors["Validate cleaned event (ValidateJson)"],
                processors["2 Strip personal data (Jolt)"],
                processors["1 Jetstream live spool (GetFile)"]]:
        set_state(pid, "RUNNING")
        started.append(pid)
    initial = offset()
    for case, fixture in [("malformed", b'{"kind":'), ("missing_required", b'{"kind":"commit"}')]:
        baseline = counter()
        inject(fixture)
        wait(lambda: counter() == baseline + 1)
        after = offset()
        assert after == initial
        result["cases"].append({"case": case, "counter_delta": 1, "offset_before": initial, "offset_after": after})
    inject(b'{"kind":"commit","time_us":123456789,"did":"did:example:synthetic","commit":{"operation":"create","record":{"langs":["ar"],"text":"synthetic"}}}')
    wait(lambda: api(f"/processors/{publisher}")["status"]["aggregateSnapshot"]["flowFilesIn"] == 1)
    after = offset()
    assert after == initial + 1
    result["cases"].append({"case": "positive_control", "offset_before": initial, "offset_after": after})
    evidence = json.dumps(result, indent=2)
    Path(__file__).with_name("kafka-verification.json").write_text(evidence + "\n")
    print(evidence)
finally:
    for pid in reversed(started):
        set_state(pid, "STOPPED")
