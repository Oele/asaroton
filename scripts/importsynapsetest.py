#!/usr/bin/env python3
"""`asaroton import-synapse` end to end, into PostgreSQL, SQLite and MySQL.

A real Synapse with its own PostgreSQL server runs in two containers. Two accounts use it for a
while; then it stops and its database is imported three times: straight into PostgreSQL, and into
SQLite and MySQL by way of a staging database. Checked for each: `compare-synapse.py` finds no
differences, and the clients go on with the sessions they had on Synapse: rooms, messages, thread,
redaction, search, alias, filter, account data, upload, keys, password and signing key. The room
directory of an application service comes along when the configuration has its registration, and
the service goes on after the events that were imported.

Needs a binary with both backends and Docker. SYNAPSE_IMAGE names another Synapse.
"""
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.parse
import urllib.request
import uuid
from contextlib import contextmanager
from pathlib import Path

from nacl.signing import SigningKey

import fedlab
from convertdbtest import Storage, q, raw, send
from fedlab import check, wait_for
from storagesynctest import request

IMAGE = os.environ.get("SYNAPSE_IMAGE", "ghcr.io/element-hq/synapse:v1.167.1")
NAME = "import.test"
CONFIG = """
server_name: "import.test"
pid_file: /tmp/synapse.pid
listeners:
  - {port: 8008, type: http, tls: false, bind_addresses: ["0.0.0.0"], resources: [{names: [client]}]}
database:
  name: psycopg2
  args: {user: postgres, password: lab, dbname: synapse, host: 127.0.0.1, cp_min: 1, cp_max: 5}
media_store_path: /data/media_store
signing_key_path: /data/signing.key
macaroon_secret_key: lab
form_secret: lab
enable_registration: true
enable_registration_without_verification: true
report_stats: false
trusted_key_servers: []
app_service_config_files: [/data/bridge.yaml, /data/forgotten.yaml]
rc_message: {per_second: 1000, burst_count: 1000}
rc_registration: {per_second: 1000, burst_count: 1000}
rc_login:
  address: {per_second: 1000, burst_count: 1000}
  account: {per_second: 1000, burst_count: 1000}
"""


def registration(service):
    """Of an application service that has nothing but a name and a user."""
    return json.dumps({"id": service, "url": None, "as_token": f"as_{service}", "hs_token": f"hs_{service}",
                       "sender_localpart": f"{service}-bot", "namespaces": {}})


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True).strip()


def published(container, port):
    return int(docker("port", container, f"{port}/tcp").splitlines()[0].rsplit(":", 1)[1])


class Synapse:
    """As much of `fedlab.Homeserver` as the helpers here use."""

    req = fedlab.Homeserver.req
    register = fedlab.Homeserver.register
    tls_context = fedlab.UNCHECKED_TLS

    def __init__(self, url, database, container):
        self.url, self.database, self.container = url, database, container

    def up(self):
        try:
            urllib.request.urlopen(self.url + "/_matrix/client/versions", timeout=2).read()
            return True
        except OSError:
            return False


@contextmanager
def synapse(data):
    tag = f"asaroton-import-{os.getpid()}"
    postgres = docker(
        "run", "--detach", "--rm", "--name", f"{tag}-db", "--publish", "127.0.0.1::5432", "--publish", "127.0.0.1::8008",
        "--env", "POSTGRES_PASSWORD=lab", "--env", "POSTGRES_DB=synapse",
        "--env", "POSTGRES_INITDB_ARGS=--encoding=UTF8 --locale=C", "postgres:16-alpine", "-c", "fsync=off")
    containers = [postgres]
    try:
        database = f"postgresql://postgres:lab@127.0.0.1:{published(postgres, 5432)}/synapse"
        ready = lambda: subprocess.run(["psql", "-qXAt", database, "-c", "SELECT 1"], capture_output=True).returncode == 0
        # The image starts a server of its own to initialize, which has no TCP port.
        assert wait_for(ready, 60, 0.3), "Synapse's PostgreSQL did not start"
        # Root in the container of a rootless Docker is the user who runs this.
        container = docker("run", "--detach", "--name", f"{tag}-synapse", "--network", f"container:{postgres}",
                           "--mount", f"type=bind,source={data},target=/data", "--env", "UID=0", "--env", "GID=0",
                           "--env", "SYNAPSE_CONFIG_PATH=/data/homeserver.yaml", IMAGE)
        containers.append(container)
        server = Synapse(f"http://127.0.0.1:{published(postgres, 8008)}", database, container)
        if not wait_for(server.up, 90, 0.5):
            print(docker("logs", "--tail", "40", container))
            raise SystemExit("Synapse did not start")
        yield server
    finally:
        for container in reversed(containers):
            subprocess.run(["docker", "rm", "--force", "--volumes", container], stdout=subprocess.DEVNULL,
                           stderr=subprocess.DEVNULL)


def live(server):
    """Two people use Synapse. What they leave behind."""
    alice, a = server.register("alice")
    bob, b = server.register("bob")
    me = q(alice)
    room = request(server, "POST", "/createRoom", a, {
        "preset": "public_chat", "room_alias_name": "moving", "name": "Moving house"})["room_id"]
    request(server, "POST", f"/join/{q(room)}", b, {})
    first = send(server, a, room, "the walrus was running", "t1")
    reply = send(server, b, room, "in the thread", "t2", **{"m.relates_to": {"rel_type": "m.thread", "event_id": first}})
    gone = send(server, a, room, "a secret pelican", "t3")
    request(server, "PUT", f"/rooms/{q(room)}/redact/{q(gone)}/t4", a, {})
    # Synapse also keeps a redaction by someone who may not redact the event it names: Bob's
    # is made to name a message of Alice.
    own = send(server, b, room, "bob takes this back", "t5")
    by_bob = request(server, "PUT", f"/rooms/{q(room)}/redact/{q(own)}/t6", b, {})["event_id"]
    kept = send(server, a, room, "alice keeps this", "t7")
    subprocess.run(["psql", "-qX", "-v", "ON_ERROR_STOP=1", server.database, "-c",
                    f"UPDATE redactions SET redacts = '{kept}' WHERE event_id = '{by_bob}'"], check=True)
    request(server, "PUT", f"/user/{me}/account_data/org.example.box", a, {"label": "kitchen \U0001f95e"})
    request(server, "PUT", f"/user/{me}/rooms/{q(room)}/tags/m.favourite", a, {"order": 0.5})
    chosen = request(server, "POST", f"/user/{me}/filter", a, {"room": {"timeline": {"limit": 7}}})["filter_id"]
    request(server, "PUT", "/pushrules/global/content/box", a, {"actions": ["notify"], "pattern": "box"})
    request(server, "PUT", f"/profile/{me}/displayname", a, {"displayname": "Alice \U0001f433"})
    keys = {f"signed_curve25519:K{n}": {"key": f"key{n}", "signatures": {}} for n in range(5)}
    request(server, "POST", "/keys/upload", a, {"one_time_keys": keys})
    upload = json.loads(raw(server, "POST", "/_matrix/media/v3/upload?filename=box.bin", a, b"\x00box\xff"))
    box = send(server, a, room, "box.bin", "t8", msgtype="m.file", url=upload["content_uri"])
    request(server, "POST", f"/rooms/{q(room)}/receipt/m.read/{q(first)}", b, {})
    for service, network in (("bridge", "irc"), ("bridge", "xmpp"), ("forgotten", "irc")):
        request(server, "PUT", f"/directory/list/appservice/{network}/{q(room)}", f"as_{service}", {"visibility": "public"})
    device = request(server, "GET", "/account/whoami", b)["device_id"]
    request(server, "PUT", f"/sendToDevice/m.test/{uuid.uuid4().hex}", a, {"messages": {bob: {device: {"box": 1}}}})
    return dict(alice=alice, a=a, b=b, room=room, first=first, reply=reply, gone=gone, kept=kept, box=box, filter=chosen,
                media=urllib.parse.urlsplit(upload["content_uri"]))


def verify(hs, left, key, where):
    say = lambda ok, what: check(ok, f"{where}: {what}")
    a, b, room, me = left["a"], left["b"], left["room"], q(left["alice"])
    ours, theirs = request(hs, "GET", "/sync?timeout=0", a), request(hs, "GET", "/sync?timeout=0", b)
    seen = [event["content"].get("body") for event in ours["rooms"]["join"][room]["timeline"]["events"]
            if event["type"] == "m.room.message"]
    say(seen == ["the walrus was running", "in the thread", None, "bob takes this back",
                   "alice keeps this", "box.bin"], f"the session of before, with the messages ({seen})")
    inbox = [event["content"] for event in theirs.get("to_device", {}).get("events", [])]
    say(inbox == [{"box": 1}], "the to-device message that was waiting")
    new = send(hs, b, room, "from the new house", "n1")
    later = request(hs, "GET", f"/sync?timeout=0&since={q(ours['next_batch'])}", a)
    say([event["event_id"] for event in later["rooms"]["join"][room]["timeline"]["events"]] == [new],
        "a new message comes after all that, alone")
    found = lambda words: [r["result"]["event_id"] for r in request(hs, "POST", "/search", a, {"search_categories": {
        "room_events": {"search_term": words}}})["search_categories"]["room_events"]["results"]]
    say(found("walrus run") == [left["first"]] and found("pelican") == [], "search")
    say(request(hs, "GET", f"/rooms/{q(room)}/event/{q(left['gone'])}", a)["content"] == {}, "the redaction holds")
    say(request(hs, "GET", f"/rooms/{q(room)}/event/{q(left['kept'])}", a)["content"]["body"] == "alice keeps this",
        "a redaction by someone who may not redact the event does nothing")
    status, thread = hs.req("GET", f"/_matrix/client/v1/rooms/{q(room)}/relations/{q(left['first'])}/m.thread", None, a)
    say(status == 200 and [e["event_id"] for e in thread["chunk"]] == [left["reply"]], "the thread")
    say(request(hs, "GET", f"/directory/room/{q('#moving:' + NAME)}", a)["room_id"] == room, "the alias")
    listed = lambda network: [r["room_id"] for r in request(
        hs, "POST", "/publicRooms", a, {"third_party_instance_id": network})["chunk"]]
    got = [listed(network) for network in ("bridge|irc", "bridge|xmpp", "bridge|other")]
    say(got == [[room], [room], []], f"the room directories of the application service ({got})")
    say(request(hs, "GET", f"/user/{me}/filter/{left['filter']}", a)["room"]["timeline"] == {"limit": 7}, "the filter")
    say(request(hs, "GET", f"/user/{me}/account_data/org.example.box", a) == {"label": "kitchen \U0001f95e"}, "account data")
    say("m.favourite" in request(hs, "GET", f"/user/{me}/rooms/{q(room)}/tags", a)["tags"], "the tag")
    say(request(hs, "GET", "/pushrules/global/content/box", a)["pattern"] == "box", "the push rule")
    say(request(hs, "GET", f"/profile/{me}/displayname", a)["displayname"] == "Alice \U0001f433", "the display name")
    say(request(hs, "POST", "/keys/upload", a, {})["one_time_key_counts"]["signed_curve25519"] == 5, "one-time keys")
    data = raw(hs, "GET", f"/_matrix/client/v1/media/download/{left['media'].netloc}{left['media'].path}", a)
    say(data == b"\x00box\xff", "the uploaded file")
    delete = lambda: hs.req(
        "DELETE", f"/_matrix/client/unstable/org.matrix.msc2278/media/{left['media'].netloc}{left['media'].path}", None, a)
    status, answer = delete()
    say(status == 409, f"the uploaded file stays while a message shows it ({status} {answer.get('errcode')})")
    request(hs, "PUT", f"/rooms/{q(room)}/redact/{q(left['box'])}/n2", a, {})
    say(wait_for(lambda: delete()[0] == 200, 20, 0.3), "and can be deleted after that is redacted")
    login = request(hs, "POST", "/login", None, {"type": "m.login.password", "password": "pwpwpwpw",
                    "identifier": {"type": "m.id.user", "user": "alice"}})
    say(login["user_id"] == left["alice"], "the password logs in")
    with urllib.request.urlopen(hs.fed + "/_matrix/key/v2/server", timeout=10) as answer:
        keys = json.load(answer)["verify_keys"]
    say(keys == {key[0]: {"key": key[1]}}, "Synapse's signing key")


def bring_over(source, data, kind, work, storages, left, key):
    target = Storage(kind, work, f"asaroton_fedlab_{os.getpid()}_{kind}")
    storages.append(target)
    config = Path(work) / "import.toml"
    services = f'\n[appservices]\nregistration_files = ["{data}/bridge.yaml"]\n'
    config.write_text(
        f'server_name = "{NAME}"\ndatabase_url = {json.dumps(target.url)}\ndata_dir = "{work}/data"\n{services}')
    command = [fedlab.BINARY, "--config", str(config), "import-synapse", "--from", source.database,
               "--signing-key", str(data / "signing.key"), "--media-src", str(data / "media_store")]
    compared = target
    if kind != "postgres":
        compared = Storage("postgres", work, f"{target.name}_staging")
        storages.append(compared)
        command += ["--staging", compared.url]
    started = time.monotonic()
    done = subprocess.run(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=180)
    check(done.returncode == 0, f"{kind}: imported in {time.monotonic() - started:.0f} s")
    if done.returncode:
        print(done.stdout[-3000:])
        return
    check("no registration with that ID" in done.stdout and '"forgotten"' in done.stdout,
          f"{kind}: the import names the application service that is not configured")
    check("may not redact the event: 1\n" in done.stdout, f"{kind}: the import counts the redaction it left out")
    script = Path(__file__).with_name("compare-synapse.py")
    done = subprocess.run([sys.executable, str(script), source.database, compared.url], stdout=subprocess.PIPE,
                          stderr=subprocess.STDOUT, text=True, timeout=60)
    check(done.returncode == 0 and "OK" in done.stdout, f"{kind}: compare-synapse.py finds no differences")
    if done.returncode:
        print(done.stdout[-3000:])
    rows = subprocess.check_output(["psql", "-qXAt", compared.url, "-c", '''SELECT appservice_id, stream_ordering =
        (SELECT max(stream_ordering) FROM events) FROM appservice_positions'''], text=True).split()
    check(rows == ["bridge|t"], f"{kind}: the application service goes on after the events that came along ({rows})")
    hs = fedlab.Homeserver(work, [fedlab.Peer("unused")], server_name=NAME, extra_config=services)
    hs.storage_url = target.url
    try:
        hs.start()
        verify(hs, left, key, kind)
    finally:
        hs.stop()


def main():
    if "convert-database" not in subprocess.check_output([fedlab.BINARY, "--help"], text=True):
        raise SystemExit(f"{fedlab.BINARY} has no convert-database: build it with SQLite and MySQL")
    root = Path(tempfile.mkdtemp(prefix="fedlab-"))
    data = root / "synapse"
    data.mkdir()
    (data / "homeserver.yaml").write_text(CONFIG)
    for service in ("bridge", "forgotten"):
        (data / f"{service}.yaml").write_text(registration(service))
    seed = SigningKey.generate()
    key = ("ed25519:a_lab", fedlab.b64(seed.verify_key.encode()))
    (data / "signing.key").write_text(f"ed25519 a_lab {fedlab.b64(seed.encode())}\n")
    storages = []
    done = False
    try:
        with synapse(data) as source:
            left = live(source)
            docker("stop", source.container)
            for kind in fedlab.BACKENDS:
                work = root / kind
                work.mkdir()
                bring_over(source, data, kind, str(work), storages, left, key)
        done = True
    finally:
        if not done or fedlab.failures or fedlab.KEEP:
            print("kept:", root, *(s.name for s in storages))
        else:
            for one in storages:
                one.drop()
            shutil.rmtree(root, ignore_errors=True)
    print("\nFAILED" if fedlab.failures else "\nall passed")
    sys.exit(1 if fedlab.failures else 0)


if __name__ == "__main__":
    main()
