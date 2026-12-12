import json
import os
import pathlib
import ssl
import urllib.error
import urllib.parse
import urllib.request
import uuid

TEST_INSTANCE = os.environ.get("PERSON1_ISOLATED_TEST") == "1"
BASE = "http://127.0.0.1:8089/nifi-api" if TEST_INSTANCE else "https://127.0.0.1:8443/nifi-api"
TLS = ssl._create_unverified_context()  # The local WSL instance uses a self-signed certificate.
TOKEN = None


def api(path, method="GET", body=None, content_type="application/json", raw=False):
    headers = {}
    if TOKEN:
        headers["Authorization"] = f"Bearer {TOKEN}"
    if body is not None:
        headers["Content-Type"] = content_type
    request = urllib.request.Request(BASE + path, body, headers, method=method)
    try:
        with urllib.request.urlopen(request, context=TLS, timeout=20) as response:
            data = response.read()
            return data if raw else json.loads(data)
    except urllib.error.HTTPError as error:
        raise RuntimeError(f"{method} {path}: HTTP {error.code}") from None


def login():
    global TOKEN
    username = os.environ.get("NIFI_USERNAME")
    password = os.environ.get("NIFI_PASSWORD")
    if not username or not password:
        raise RuntimeError("Set NIFI_USERNAME and NIFI_PASSWORD in the local shell")
    TOKEN = api("/access/token", "POST", urllib.parse.urlencode({"username":username,"password":password}).encode(), "application/x-www-form-urlencoded", raw=True).decode()


def install(root, name):
    current = api(f"/flow/process-groups/{root}")["processGroupFlow"]["flow"]["processGroups"]
    for group in current:
        if group["component"]["name"] == name:
            return group["id"]
    definition = json.loads(pathlib.Path(__file__).with_name("Bluesky-Language-Radar.flow.json").read_text())
    definition["flowContents"]["name"] = name
    definition["flowContents"]["parameterContextName"] = next(iter(definition["parameterContexts"])) + " Verified"
    context = next(iter(definition["parameterContexts"].values()))
    context["name"] = definition["flowContents"]["parameterContextName"]
    definition["parameterContexts"] = {context["name"]: context}
    boundary = uuid.uuid4().hex
    fields = {"groupName": name, "positionX": "650", "positionY": "450", "clientId": str(uuid.uuid4()), "disconnectedNodeAcknowledged": "false"}
    body = b""
    for field, value in fields.items():
        body += f'--{boundary}\r\nContent-Disposition: form-data; name="{field}"\r\n\r\n{value}\r\n'.encode()
    body += f'--{boundary}\r\nContent-Disposition: form-data; name="file"; filename="flow.json"\r\nContent-Type: application/json\r\n\r\n'.encode()
    body += json.dumps(definition).encode() + f"\r\n--{boundary}--\r\n".encode()
    return api(f"/process-groups/{root}/process-groups/upload", "POST", body, f"multipart/form-data; boundary={boundary}")["id"]


if __name__ == "__main__":
    if not TEST_INSTANCE:
        login()
    root = api("/flow/process-groups/root")["processGroupFlow"]["id"]
    print(install(root, "Bluesky-Language-Radar Person 1 Verified"))
