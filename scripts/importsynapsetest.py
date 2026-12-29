#!/usr/bin/env python3
"""`asaroton import-synapse` end to end, into PostgreSQL, SQLite and MySQL.

A real Synapse with its own PostgreSQL server runs in two containers. Two accounts use it for a
while; then it stops and its database is imported three times: straight into PostgreSQL, and into
SQLite and MySQL by way of a staging database. Checked for each: `compare-synapse.py` finds no
differences, and the clients go on with the sessions they had on Synapse: rooms, messages, thread,
redaction, search, alias, filter, account data, upload, keys, password and signing key. The room
directory of an application service comes along when the configuration has its registration, and
the service goes on after the events that were imported.

And what is easily forgotten:
  * a mock server invites a user, and takes a knock: both are still open after the move, with the
    name of the room, and can be ended; an invitation that was declined stays declined;
  * a room that everybody here left can be read back, one that was left and forgotten not, and one
    that was forgotten and joined again is there;
  * the email address signs in, and the link to a sign-in provider that the configuration names is
    there; the picture that a deactivated account put in a room is too;
  * an account with a capital in its name signs in with it in any case, and nobody else gets that
    name; of two that differ only in that each signs in with exactly its own (tracker #751);
  * a password signs in also when Synapse hashed another form of it than was typed (tracker #757),
    and after that in each of its forms (tracker #800);
  * what a ban hid in a room stays hidden;
  * into PostgreSQL it is done twice: over an import goes the same copy of Synapse's database again,
    and not a later one. A database that is refused keeps the schema of its version (tracker #801);
  * an account that waits for approval is locked, and an administrator can let it in;
  * who is locked, suspended, shadow banned or a bot is so here; quarantined files stay away, also
    those of another server; reports, registration tokens, blocked rooms and rate limits;
  * an upload that Synapse gave only with an access token needs one here, and an older one still
    does not (tracker #750);
  * messages between devices that wait for a server that does not answer reach it, in their order;
  * a scheduled event can be restarted, sent and cancelled, and one whose time has passed is sent,
    also those of Synapse 1.128, which keeps their content in another form (tracker #771);
  * a NUL in a name, in keys, in settings or in a message between devices is left out, and the rest
    of it comes along (tracker #644);
  * messages between devices that wait for a client come after those that it had, whatever position
    it knows from Synapse (tracker #759);
  * who goes on from a sync on Synapse looks at everybody's devices again, once (tracker #752);
  * who was reading back in a room on Synapse can go on from there;
  * a room of a version that this server does not know is left out, and named (tracker #756);
  * on PostgreSQL the server was started once before the import: it has Synapse's signing key then,
    and not the one that it made (tracker #772);
  * of two signing keys the one signs with which Synapse signed, and the other is published as an
    earlier one (tracker #796);
  * the import says how much it left behind;
  * the database of a Synapse that is too old is refused before anything is written (tracker #758),
    and so it is when the role that reads it may not read the sequences: the import says which right
    it needs, and with that it goes on. All imports here are done with that role (tracker #801);
  * nothing goes over an import that was cut short, also not with --force (tracker #801).

At last an import into MySQL with an event that cannot be read: a number with a fraction in the
state of a room of version 5. It is left out with the entries of the state that name it, the import
says so, and somebody can go on in that room.

Needs a binary with both backends, Docker and `openssl`. SYNAPSE_IMAGE names another Synapse:
what that one does not have yet (bans that hide messages, reports of users, threads to follow) is
not checked then.
"""
import json
import os
import re
import shutil
import socketserver
import subprocess
import sys
import tempfile
import threading
import time
import unicodedata
import urllib.error
import urllib.parse
import urllib.request
import uuid
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace

from nacl.signing import SigningKey

import fedlab
from convertdbtest import Storage, q, raw, send
from fedlab import check, signed_event, wait_for
from pendingleavetest import Resident
from storagesynctest import request

IMAGE = os.environ.get("SYNAPSE_IMAGE", "ghcr.io/element-hq/synapse:v1.167.1")
MAY_LACK = "SYNAPSE_IMAGE" in os.environ
NAME = "import.test"
CONFIG = """
server_name: "import.test"
pid_file: /tmp/synapse.pid
listeners:
  - {port: 8008, type: http, tls: false, bind_addresses: ["0.0.0.0"], resources: [{names: [client, federation]}]}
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
max_event_delay_duration: 24h
federation_verify_certificates: false
ip_range_blacklist: []
experimental_features: {msc2697_enabled: false, msc3814_enabled: true, msc4293_enabled: true, msc4306_enabled: true}
app_service_config_files: [/data/bridge.yaml, /data/forgotten.yaml]
rc_message: {per_second: 1000, burst_count: 1000}
rc_registration: {per_second: 1000, burst_count: 1000}
rc_login:
  address: {per_second: 1000, burst_count: 1000}
  account: {per_second: 1000, burst_count: 1000}
"""
# The mock server listens on this machine, and speaks no TLS. In the container of Synapse this
# stands at its address, and passes everything on.
RELAY = """
import asyncio, pathlib, ssl, sys

async def pump(reader, writer):
    try:
        while data := await reader.read(65536):
            writer.write(data)
            await writer.drain()
    except OSError:
        pass
    finally:
        writer.close()

async def serve(reader, writer):
    there = await asyncio.open_unix_connection("/data/there.sock")
    await asyncio.gather(pump(reader, there[1]), pump(there[0], writer))

async def main():
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain("/data/there.pem")
    server = await asyncio.start_server(serve, "127.0.0.1", int(sys.argv[1]), ssl=context)
    pathlib.Path("/data/relay.ready").touch()
    await server.serve_forever()

asyncio.run(main())
"""
ISSUER = "https://id.example.org"
PROVIDER = f"""
[oauth]
enabled = true
[[oauth.oidc_providers]]
id = "work"
label = "Work"
issuer = "{ISSUER}"
client_id = "matrix"
"""
LATER = "$" + "L" * 43
STRANGE = "org.matrix.msc3757.11"
SPELLED = "cafe\u0301 5 \u00b5m\u00b2"
DEHYDRATED = "/_matrix/client/unstable/org.matrix.msc3814.v1/dehydrated_device"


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
        # With which the import reads it.
        self.reader = database

    def up(self):
        try:
            urllib.request.urlopen(self.url + "/_matrix/client/versions", timeout=2).read()
            return True
        except OSError:
            return False


@contextmanager
def within_reach(there, data):
    """`there` answers on a socket in `data` too, where the relay in the container finds it."""
    subprocess.run(["openssl", "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes",
                    "-days", "2", "-subj", "/CN=there", "-keyout", data / "there.key", "-out", data / "there.crt"],
                   check=True, capture_output=True)
    (data / "there.pem").write_text((data / "there.key").read_text() + (data / "there.crt").read_text())
    (data / "relay.py").write_text(RELAY)
    server = socketserver.ThreadingUnixStreamServer(str(data / "there.sock"), there.httpd.RequestHandlerClass)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        yield
    finally:
        server.shutdown()
        server.server_close()


@contextmanager
def synapse(data, there):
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
        docker("exec", "--detach", container, "python3", "/data/relay.py", str(there.port))
        assert wait_for((data / "relay.ready").exists, 30, 0.1), "the relay to the mock server did not start"
        yield server
    finally:
        for container in reversed(containers):
            subprocess.run(["docker", "rm", "--force", "--volumes", container], stdout=subprocess.DEVNULL,
                           stderr=subprocess.DEVNULL)


def sql(server, statement):
    subprocess.run(["psql", "-qX", "-v", "ON_ERROR_STOP=1", server.database, "-c", statement], check=True)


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
    redaction = request(server, "PUT", f"/rooms/{q(room)}/redact/{q(gone)}/t4", a, {"reason": "private"})["event_id"]
    # Synapse also keeps a redaction by someone who may not redact the event it names: Bob's
    # is made to name a message of Alice.
    own = send(server, b, room, "bob takes this back", "t5")
    by_bob = request(server, "PUT", f"/rooms/{q(room)}/redact/{q(own)}/t6", b, {})["event_id"]
    kept = send(server, a, room, "alice keeps this", "t7")
    sql(server, f"UPDATE redactions SET redacts = '{kept}' WHERE event_id = '{by_bob}'")
    # And one of an event that did not come yet.
    early = request(server, "PUT", f"/rooms/{q(room)}/redact/{q(gone)}/t9", a, {})["event_id"]
    sql(server, f"UPDATE redactions SET redacts = '{LATER}' WHERE event_id = '{early}'")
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
    return dict(alice=alice, a=a, bob=bob, b=b, room=room, first=first, reply=reply, gone=gone, redaction=redaction, kept=kept, box=box,
                filter=chosen, media=urllib.parse.urlsplit(upload["content_uri"]))


def outside(server, there, left):
    """The rooms that Alice is not in, or not any more."""
    a, b, me = left["a"], left["b"], left["alice"]
    theirs = {name: f"!{name}:{there.name}" for name in ("invited", "declined", "knocked")}
    inviter = f"@inviter:{there.name}"
    for name in ("invited", "declined"):
        room = theirs[name]
        event_id, event = signed_event(there.name, there.key, "ed25519:k1", {
            "type": "m.room.member", "room_id": room, "sender": inviter, "state_key": me,
            "content": {"membership": "invite"}, "auth_events": [], "prev_events": [], "depth": 5,
            "origin_server_ts": int(time.time() * 1000)})
        shown = [{"type": kind, "state_key": "", "sender": inviter, "content": content} for kind, content in (
            ("m.room.create", {"room_version": "11"}), ("m.room.name", {"name": "Their party"}))]
        status, answer = there.fed(server.url, "PUT", f"/_matrix/federation/v2/invite/{q(room)}/{q(event_id)}",
                                   {"room_version": "11", "event": event, "invite_room_state": shown})
        assert status == 200, (status, answer)
    request(server, "POST", f"/rooms/{q(theirs['declined'])}/leave", a, {})
    request(server, "POST", f"/knock/{q(theirs['knocked'])}?server_name={q(there.name)}", a, {"reason": "please"})

    rooms = {}
    for name, token in (("alone", a), ("forgotten", a), ("behind", b), ("back", b)):
        rooms[name] = room = request(server, "POST", "/createRoom", token, {"preset": "public_chat", "name": name})["room_id"]
        if token == b:
            request(server, "POST", f"/join/{q(room)}", a, {})
        send(server, token, room, f"before in {name}", "o1")
        request(server, "POST", f"/rooms/{q(room)}/leave", a, {})
        if token == b:
            send(server, b, room, f"after in {name}", "o2")
        if name in ("forgotten", "back"):
            request(server, "POST", f"/rooms/{q(room)}/forget", a, {})
    request(server, "POST", f"/join/{q(rooms['back'])}", a, {})
    left.update(theirs=theirs, rooms=rooms)


def hall(server, left):
    """What a client sees of the room with the bans: of each event the content and what hid it."""
    chunk = request(server, "GET", f"/rooms/{q(left['hall'])}/messages?dir=b&limit=100", left["b"])["chunk"]
    return {e["event_id"]: (e["type"], e["content"], e.get("unsigned", {}).get("redacted_because", {}).get("event_id")) for e in chunk}


def bans(server, left):
    """Bob bans two people with all that they said, and lets one in again; a third he kicks. Alice
    may ban, and may not redact: she bans somebody whose words stay."""
    a, b = left["a"], left["b"]
    people = {name: server.register(name) for name in ("mallory", "trudy", "nell", "victor")}
    left["hall"] = room = request(server, "POST", "/createRoom", b, {
        "preset": "public_chat", "name": "hall", "room_version": "11", "power_level_content_override": {
            "users": {left["bob"]: 100, left["alice"]: 50}, "ban": 50, "redact": 75, "events": {"m.room.topic": 0}}})["room_id"]
    request(server, "POST", f"/join/{q(room)}", a, {})
    remove = lambda how, token, name: request(server, "POST", f"/rooms/{q(room)}/{how}", token, {
        "user_id": people[name][0], "reason": "enough", "org.matrix.msc4293.redact_events": True})
    for name, how, by in (("mallory", "ban", b), ("trudy", "ban", b), ("nell", "kick", b), ("victor", "ban", a)):
        token = people[name][1]
        request(server, "POST", f"/join/{q(room)}", token, {})
        send(server, token, room, f"ptarmigan of {name}", "h1")
        request(server, "PUT", f"/rooms/{q(room)}/state/m.room.topic", token, {"topic": f"topic of {name}"})
        send(server, a, room, f"what is this, {name}?", f"h{name}")
        remove(how, by, name)
    request(server, "POST", f"/rooms/{q(room)}/unban", b, {"user_id": people["trudy"][0]})
    request(server, "POST", f"/join/{q(room)}", people["trudy"][1], {})
    send(server, people["trudy"][1], room, "trudy is sorry", "h2")
    left["seen in the hall"] = seen = hall(server, left)
    hidden = [kind for kind, _, by in seen.values() if by]
    said = {content.get("body") for _, content, _ in seen.values()}
    print("in Synapse, bans hid:", ", ".join(sorted(hidden)))
    assert said >= {"ptarmigan of victor", "trudy is sorry"}, seen
    left["bans hide"] = bool(hidden)
    if hidden or not MAY_LACK:
        assert hidden and not said & {f"ptarmigan of {name}" for name in ("mallory", "trudy", "nell")}, seen


def without_token(server, pictures):
    """What the old addresses of these pictures answer."""
    got = {}
    for name in ("old", "safe"):
        try:
            with urllib.request.urlopen(f"{server.url}/_matrix/media/v3/download/{pictures[name]}", timeout=10) as answer:
                got[name] = answer.read().decode()
        except urllib.error.HTTPError as error:
            got[name] = error.code
    return got


def accounts(server, there, left):
    """What administrators and providers have to do with the accounts, and pictures."""
    a, b, back = left["a"], left["b"], left["rooms"]["back"]
    root, left["root"] = server.register("root")
    sql(server, f"UPDATE users SET admin = 1 WHERE name = '{root}'")

    def admin(method, path, body=None):
        status, answer = server.req(method, "/_synapse/admin" + path, body, left["root"])
        assert status in (200, 201), (method, path, status, answer)
        return answer

    def upload(token, data):
        answer = json.loads(raw(server, "POST", "/_matrix/media/v3/upload?filename=picture.png", token, data))
        return answer["content_uri"].removeprefix("mxc://")

    names = ("carol", "dora", "lena", "sven", "shady", "robot", "wendy", "nora")
    left.update({name: server.register(name) for name in names})
    account = lambda name: q(left[name][0])
    admin("PUT", f"/v2/users/{account('carol')}", {
        "threepids": [{"medium": "email", "address": "carol@example.org"}, {"medium": "msisdn", "address": "31600000000"}],
        "external_ids": [{"auth_provider": "oidc-work", "external_id": "carol-1"},
                         {"auth_provider": "saml", "external_id": "carol-2"}]})
    admin("PUT", f"/v2/users/{account('nora')}", {"password": SPELLED})
    # Synapse makes no names with capitals any more.
    for name in ("Carla", "Twin", "tWin"):
        sql(server, f"INSERT INTO users SELECT (jsonb_populate_record(u, jsonb_build_object('name', '@{name}:{NAME}'))).* "
                    f"FROM users u WHERE u.name = '{left['carol'][0]}'")
    admin("PUT", f"/v2/users/{account('lena')}", {"locked": True})
    admin("PUT", f"/v1/suspend/{account('sven')}", {"suspend": True})
    sql(server, f"UPDATE users SET approved = false WHERE name = '{left['wendy'][0]}'")
    admin("POST", f"/v1/users/{account('shady')}/shadow_ban", {})
    admin("PUT", f"/v2/users/{account('robot')}", {"user_type": "bot"})
    admin("POST", f"/v1/users/{account('robot')}/override_ratelimit", {"messages_per_second": 7, "burst_count": 9})
    admin("POST", "/v1/registration_tokens/new", {"token": "open-sesame", "uses_allowed": 3})
    admin("PUT", f"/v1/rooms/{q('!blocked:' + there.name)}/block", {"block": True})

    left["pictures"] = pictures = {name: upload(token, name.encode()) for name, token in (
        ("dora's", left["dora"][1]), ("bad", b), ("safe", a), ("old", a))}
    # Of before Synapse asked for a token.
    sql(server, "UPDATE local_media_repository SET authenticated = false, created_ts = created_ts - 31536000000 "
                f"WHERE media_id = '{pictures['old'].split('/')[1]}'")
    left["given without a token on Synapse"] = without_token(server, pictures)
    request(server, "POST", f"/join/{q(back)}", left["dora"][1], {})
    shown = send(server, left["dora"][1], back, "dora's", "p1", msgtype="m.image", url="mxc://" + pictures["dora's"])
    request(server, "POST", "/account/deactivate", left["dora"][1], {
        "auth": {"type": "m.login.password", "password": "pwpwpwpw", "identifier": {"type": "m.id.user", "user": "dora"}}})
    there.serve_media({name: ("image/png", name.encode()) for name in ("elsewhere", "bad")})
    for name in ("elsewhere", "bad"):
        pictures["their " + name] = f"{there.name}/{name}"
        assert raw(server, "GET", f"/_matrix/client/v1/media/download/{there.name}/{name}", a) == name.encode()
    for name in ("bad", "their bad"):
        admin("POST", f"/v1/media/quarantine/{pictures[name]}", {})
    admin("POST", f"/v1/media/protect/{pictures['safe'].split('/')[1]}", {})
    request(server, "POST", f"/rooms/{q(back)}/report/{q(shown)}", a, {"reason": "not nice", "score": -50})
    request(server, "POST", f"/rooms/{q(back)}/report", a, {"reason": "a bad room"})
    status, answer = server.req("POST", f"/_matrix/client/v3/users/{account('shady')}/report", {"reason": "a bad user"}, a)
    left["reported"] = status == 200
    assert status == 200 or MAY_LACK and status == 404, (status, answer)

    request(server, "POST", "/pushers/set", a, {
        "kind": "http", "app_id": "org.example.app", "pushkey": "key", "app_display_name": "App", "lang": "en",
        "device_display_name": "Device", "data": {"url": "https://push.invalid/_matrix/push/v1/notify"}})
    # Synapse takes one for mails only when it can send them.
    sql(server, "INSERT INTO pushers SELECT (jsonb_populate_record(p, jsonb_build_object('id', p.id + 100, 'kind', 'email', 'app_id', 'm.email', "
                "'pushkey', 'alice@example.org', 'data', '{}'))).* FROM pushers p WHERE p.app_id = 'org.example.app' "
                f"AND p.user_name = '{left['alice']}'")
    sql(server, "UPDATE pushers SET enabled = false")
    status, answer = server.req("PUT", f"/_matrix/client/unstable/io.element.msc4306/rooms/{q(left['room'])}/thread/"
                                f"{q(left['first'])}/subscription", {}, a)
    left["follows"] = status == 200
    assert status == 200 or MAY_LACK and status == 404, (status, answer)
    status, answer = server.req("PUT", DEHYDRATED, {
        "device_id": "WAITING", "initial_device_display_name": "Waiting", "device_data": {"algorithm": "org.matrix.msc3814.v2", "device_pickle": "pickle", "nonce": "bm9uY2U"},
        "device_keys": {"user_id": left["alice"], "device_id": "WAITING", "dehydrated": True, "algorithms": ["m.olm.v1.curve25519-aes-sha2"],
                        "keys": {"curve25519:WAITING": "c", "ed25519:WAITING": "e"}, "signatures": {left["alice"]: {"ed25519:WAITING": "s"}}},
    }, a)
    assert status == 200, (status, answer)


def old_room(server, left):
    """Its last event is one of its state."""
    room = request(server, "POST", "/createRoom", left["b"], {"room_version": "5"})["room_id"]
    left["old message"] = send(server, left["b"], room, "before", "r1")
    event = request(server, "PUT", f"/rooms/{q(room)}/state/org.example.level", left["b"], {"level": 1})["event_id"]
    left["old room"] = room, event


def strange_room(server, left):
    """Of an experimental version, with an address."""
    left["strange room"] = request(server, "POST", "/createRoom", left["b"], {
        "room_version": STRANGE, "preset": "public_chat", "room_alias_name": "strange"})["room_id"]


def nuls(server, left):
    """Synapse takes a NUL in all of these."""
    zero, token = left["zero"] = server.register("zero")
    me, text = q(zero), "ze\0ro"
    device = request(server, "GET", "/account/whoami", token)["device_id"]
    room = left["null island"] = request(server, "POST", "/createRoom", token, {"preset": "public_chat", "name": text})["room_id"]
    request(server, "PUT", f"/rooms/{q(room)}/state/m.room.member/{me}", token, {"membership": "join", "displayname": text})
    send(server, token, room, text, "z1")
    request(server, "PUT", f"/user/{me}/account_data/org.example.zero", token, {text: [text]})
    request(server, "PUT", f"/user/{me}/rooms/{q(room)}/account_data/org.example.zero", token, {"box": text})
    left["zero filter"] = request(server, "POST", f"/user/{me}/filter", token, {"event_fields": [text]})["filter_id"]
    request(server, "PUT", "/pushrules/global/content/zero", token, {"actions": ["notify"], "pattern": text})
    request(server, "POST", "/pushers/set", token, {
        "kind": "http", "app_id": "org.example.zero", "pushkey": "key", "app_display_name": "App", "lang": "en",
        "device_display_name": "Device", "data": {"url": "https://push.invalid/_matrix/push/v1/notify", "box": text}})
    signed = lambda **more: {**more, "box": text, "signatures": {zero: {f"ed25519:{device}": "s"}}}
    request(server, "POST", "/keys/upload", token, {
        "device_keys": signed(user_id=zero, device_id=device, algorithms=["m.olm.v1.curve25519-aes-sha2"], keys={f"ed25519:{device}": "e"}),
        "one_time_keys": {"signed_curve25519:Z": signed(key="z")}, "fallback_keys": {"signed_curve25519:F": signed(key="f")}})
    request(server, "POST", "/room_keys/version", token, {"algorithm": "m.megolm_backup.v1", "auth_data": {"box": text}})
    request(server, "PUT", f"/sendToDevice/m.test/{uuid.uuid4().hex}", token, {"messages": {zero: {device: {"box": text}}}})


def verify_nuls(hs, left, say):
    (zero, token), room = left["zero"], q(left["null island"])
    me = q(zero)
    seen = request(hs, "GET", "/sync?timeout=0", token)
    names = [e["content"]["displayname"] for part in ("state", "timeline") for e in seen["rooms"]["join"][left["null island"]][part]["events"]
             if e["type"] == "m.room.member"]
    say(names[-1:] == ["ze\0ro"], f"a NUL in a name: the event is as it was ({names})")
    inbox = [e["content"] for e in seen.get("to_device", {}).get("events", [])]
    got = {
        "message": inbox == [{"box": "zero"}],
        "account data": request(hs, "GET", f"/user/{me}/account_data/org.example.zero", token) == {"zero": ["zero"]},
        "of a room": request(hs, "GET", f"/user/{me}/rooms/{room}/account_data/org.example.zero", token) == {"box": "zero"},
        "filter": request(hs, "GET", f"/user/{me}/filter/{left['zero filter']}", token)["event_fields"] == ["zero"],
        "push rule": request(hs, "GET", "/pushrules/global/content/zero", token)["pattern"] == "zero",
        "pusher": request(hs, "GET", "/pushers", token)["pushers"][0]["data"]["box"] == "zero",
        "key backup": request(hs, "GET", "/room_keys/version", token)["auth_data"] == {"box": "zero"},
        "one-time keys": request(hs, "POST", "/keys/upload", token, {})["one_time_key_counts"]["signed_curve25519"] == 1,
        "device keys": [keys["box"] for keys in request(hs, "POST", "/keys/query", token, {"device_keys": {zero: []}})[
            "device_keys"][zero].values()] == ["zero"],
    }
    say(all(got.values()), f"and is left out of the rest ({[what for what, ok in got.items() if not ok]})")


def waiting(server, there, left):
    """What Synapse has still to send when it stops."""
    refuse = re.compile(r"/_matrix/federation/v1/send/"), lambda handler, _m, _body: handler.answer(503, {"errcode": "M_UNKNOWN"})
    there.put_routes.insert(0, refuse)
    left["far"] = far = f"@far:{there.name}"
    for n in range(3):
        request(server, "PUT", f"/sendToDevice/m.test/{uuid.uuid4().hex}", left["a"], {"messages": {far: {"FAR": {"n": n}}}})
    request(server, "PUT", f"/sendToDevice/m.zero/{uuid.uuid4().hex}", left["zero"][1], {"messages": {far: {"FAR": {"n": "ze\0ro"}}}})
    room = q(left["rooms"]["back"])
    left["later"] = {name: request(server, "PUT", f"/rooms/{room}/send/m.room.message/{name}?org.matrix.msc4140.delay=3600000",
                                   left["a"], {"msgtype": "m.text", "body": name})["delay_id"] for name in ("overdue", "wanted", "unwanted")}

    def stopped():
        there.put_routes.remove(refuse)
        # As when the move takes two hours.
        sql(server, f"UPDATE delayed_events SET send_ts = send_ts - 7200000 WHERE delay_id = '{left['later']['overdue']}'")
    return stopped


def inbox(server, token, since=None):
    """The messages between devices after `since`, and the position after them, by sliding sync."""
    status, answer = server.req("POST", "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync?timeout=0", {
        "conn_id": uuid.uuid4().hex, "extensions": {"to_device": {"enabled": True, **({"since": since} if since else {})}}}, token)
    assert status == 200, (status, answer)
    got = answer["extensions"]["to_device"]
    return [event["content"].get("n") for event in got.get("events", [])], got["next_batch"]


def places(server, left):
    """Where the clients are when Synapse stops."""
    device = request(server, "GET", "/account/whoami", left["a"])["device_id"]
    tell = lambda n: request(server, "PUT", f"/sendToDevice/m.test/{uuid.uuid4().hex}", left["b"], {
        "messages": {left["alice"]: {device: {"n": n}}}})
    tell("had")
    got, left["had"] = inbox(server, left["a"])
    assert got == ["had"] and inbox(server, left["a"], left["had"])[0] == [], got
    for n in range(12):
        tell(n)
    left["since"] = request(server, "GET", "/sync?timeout=0", left["a"])["next_batch"]
    left["read back"] = page = f"/rooms/{q(left['room'])}/messages?dir=b&limit=3"
    left["read to"] = end = request(server, "GET", page, left["a"])["end"]
    left["and then"] = [e["event_id"] for e in request(server, "GET", f"{page}&from={q(end)}", left["a"])["chunk"]]
    request(server, "POST", "/login", None, {"type": "m.login.password", "password": "pwpwpwpw",
            "identifier": {"type": "m.id.user", "user": "bob"}, "initial_device_display_name": "New"})


def verify_places(hs, left, say):
    a, since = left["a"], left["since"]
    got, after = inbox(hs, a, left["had"])
    say(got == list(range(12)) and int(after) > int(left["had"]),
        f"the messages between devices since position {left['had']} on Synapse ({got}, now at {after})")
    changed, after = [], since
    for _ in range(2):
        seen = request(hs, "GET", f"/sync?timeout=0&since={q(after)}", a)
        changed.append(seen.get("device_lists", {}).get("changed", []))
        after = seen["next_batch"]
    say(left["bob"] in changed[0] and left["alice"] in changed[0] and changed[1] == [],
        f"who goes on from a sync on Synapse looks at the devices of everybody again, once ({changed})")
    status, answer = hs.req("GET", f"/_matrix/client/v3/keys/changes?from={q(since)}&to={q(after)}", None, a)
    say(status == 200 and sorted(answer["changed"]) == sorted(changed[0]), f"and is told so when asking for the changes ({status} {answer})")
    status, answer = hs.req("GET", f"/_matrix/client/v3{left['read back']}&from={q(left['read to'])}", None, a)
    got = [e["event_id"] for e in answer.get("chunk", [])]
    say(status == 200 and got == left["and then"] and len(got) == 3,
        f"reading back in a room goes on where it was on Synapse, at {left['read to']} ({status} {got})")


def verify_waiting(hs, left, there, since, say):
    def reached():
        edus = [edu for r in there.requests(since) for edu in r["body"].get("edus", []) if edu["edu_type"] == "m.direct_to_device"]
        return [(e["content"]["sender"], e["content"]["type"], e["content"]["messages"][left["far"]]["FAR"]["n"]) for e in edus]
    wait_for(lambda: len(reached()) >= 4, 20, 0.2)
    say(reached() == [*((left["alice"], "m.test", n) for n in range(3)), (left["zero"][0], "m.zero", "zero")],
        f"the messages for a device on another server reach it, in their order ({reached()})")

    a, later, path = left["a"], left["later"], "/_matrix/client/unstable/org.matrix.msc4140/delayed_events"
    back = f"/_matrix/client/v3/rooms/{q(left['rooms']['back'])}/messages?dir=b&limit=20"
    chunk = lambda: hs.req("GET", back, None, a)[1].get("chunk", [])
    said = lambda: [e["content"].get("body") for e in chunk() if e["content"].get("body") in later]
    planned = lambda: {e["delay_id"]: e["delay"] for e in hs.req("GET", path, None, a)[1]["delayed_events"]}
    say(wait_for(lambda: said() == ["overdue"], 20, 0.2), f"a scheduled event whose time has passed is sent ({said()})")
    got = planned()
    say(got == {later["wanted"]: 3600000, later["unwanted"]: 3600000}, f"the others are planned still ({got})")
    did = [hs.req("POST", f"{path}/{later[name]}", {"action": action}, a)[0]
           for name, action in (("wanted", "restart"), ("wanted", "send"), ("unwanted", "cancel"))]
    say(did == [200] * 3 and wait_for(lambda: said() == ["wanted", "overdue"], 20, 0.2) and planned() == {},
        f"and can be restarted, sent and cancelled ({did}, {said()}, {planned()})")


def verify_outside(hs, left, resident, say):
    a, theirs, rooms = left["a"], left["theirs"], left["rooms"]
    everything = q(json.dumps({"room": {"include_leave": True}}))
    sync = lambda: request(hs, "GET", f"/sync?timeout=0&filter={everything}", a)["rooms"]
    seen = sync()
    shown = lambda kind, name: [e["content"].get("name") for e in seen.get(kind, {}).get(theirs[name], {}).get(
        f"{kind}_state", {}).get("events", []) if e["type"] == "m.room.name"]
    got = shown("invite", "invited"), shown("knock", "knocked")
    say(got == (["Their party"], ["Theirs"]), f"the open invitation and the open knock, with the name of the room ({got})")
    say(theirs["declined"] not in seen.get("invite", {}), "not the invitation that was declined")
    ended = {}
    for name in ("invited", "knocked"):
        known = len(resident.left(theirs[name]))
        status, _ = hs.req("POST", f"/_matrix/client/v3/rooms/{q(theirs[name])}/leave", {}, a)
        ended[name] = status, len(resident.left(theirs[name])) - known
    say(ended == {"invited": (200, 1), "knocked": (200, 1)}, f"both can be ended, and the other server hears it ({ended})")
    now = sync()
    say(theirs["invited"] not in now.get("invite", {}) and theirs["knocked"] not in now.get("knock", {}), "and are gone then")

    def read(name):
        status, answer = hs.req("GET", f"/_matrix/client/v3/rooms/{q(rooms[name])}/messages?dir=b&limit=50", None, a)
        return [e["content"]["body"] for e in answer["chunk"] if "body" in e["content"]] if status == 200 else status

    say(read("alone") == ["before in alone"], f"a room that everybody here left can be read back ({read('alone')})")
    status, state = hs.req("GET", f"/_matrix/client/v3/rooms/{q(rooms['alone'])}/state/m.room.name", None, a)
    say(status == 200 and state == {"name": "alone"}, f"with its state ({status} {state})")
    status, _ = hs.req("GET", f"/_matrix/client/v3/rooms/{q(left['strange room'])}/messages?dir=b", None, left["b"])
    joined = request(hs, "GET", "/sync?timeout=0", left["b"])["rooms"]["join"]
    say(status == 403 and left["strange room"] not in joined, f"no room of a version that is not known here ({status})")
    say(read("behind") == ["before in behind"], f"one that others are in still, up to the leave ({read('behind')})")
    say(read("forgotten") == 403, f"one that was forgotten not ({read('forgotten')})")
    where = {name: [kind for kind in ("join", "leave") if room in seen.get(kind, {})] for name, room in rooms.items()}
    say(where == {"alone": ["leave"], "forgotten": [], "behind": ["leave"], "back": ["join"]}, f"and a sync has them ({where})")


def verify_accounts(hs, left, say):
    a, root = left["a"], left["root"]
    about = lambda name: hs.req("GET", f"/_synapse/admin/v2/users/{q(left[name][0])}", None, root)[1]
    status, answer = hs.req("POST", "/_matrix/client/v3/login", {"type": "m.login.password", "password": "pwpwpwpw", "identifier": {
        "type": "m.id.thirdparty", "medium": "email", "address": "carol@example.org"}})
    say(status == 200 and answer["user_id"] == left["carol"][0], f"the email address logs in ({status} {answer.get('error')})")
    got = [hs.req("POST", "/_matrix/client/v3/login", {"type": "m.login.password", "password": password, "identifier": {
        "type": "m.id.user", "user": "nora"}})[0] for password in ("cafe 5 um2", SPELLED, unicodedata.normalize("NFKC", SPELLED), SPELLED)]
    say(got == [403, 200, 200, 200], f"a password with letters that can be written in several ways logs in, again and again, and in another of them ({got})")
    def sign_in(name):
        status, answer = hs.req("POST", "/_matrix/client/v3/login", {"type": "m.login.password", "password": "pwpwpwpw", "identifier": {
            "type": "m.id.user", "user": name}})
        return answer["user_id"].split(":")[0] if status == 200 else status
    got = {name: sign_in(name) for name in ("Carla", "carla", f"@CARLA:{NAME}", "Twin", "tWin", "twin")}
    say(got == {"Carla": "@Carla", "carla": "@Carla", f"@CARLA:{NAME}": "@Carla", "Twin": "@Twin", "tWin": "@tWin", "twin": 403},
        f"an account with a capital in its name signs in with it in any case, two such each with their own ({got})")
    got = [hs.req("GET", f"/_matrix/client/v3/register/available?username={name}")[1].get("errcode") for name in ("carla", "Carla", "twin", "carl")]
    say(got == ["M_USER_IN_USE"] * 3 + [None], f"and nobody else gets that name ({got})")
    links = about("carol")["external_ids"]
    say(links == [{"auth_provider": ISSUER, "external_id": "carol-1"}], f"the link to the sign-in provider ({links})")
    refused = {name: hs.req("POST", "/_matrix/client/v3/createRoom", {}, left[name][1])[1].get("errcode") for name in ("lena", "sven")}
    say(refused == {"lena": "M_USER_LOCKED", "sven": "M_USER_SUSPENDED"}, f"the locked and the suspended account are so ({refused})")
    create = lambda name: hs.req("POST", "/_matrix/client/v3/createRoom", {}, left[name][1])
    before, _ = create("wendy")
    hs.req("PUT", f"/_synapse/admin/v2/users/{q(left['wendy'][0])}", {"locked": False}, root)
    after, _ = create("wendy")
    say((before, after) == (401, 200), f"an account that waits for approval is locked until it gets that ({before}, {after})")
    marks = about("shady")["shadow_banned"], about("robot")["user_type"]
    say(marks == (True, "bot"), f"the shadow ban and the type of account ({marks})")
    say(about("dora")["deactivated"] is True, "the deactivated account is so")

    def picture(name):
        try:
            return raw(hs, "GET", f"/_matrix/client/v1/media/download/{left['pictures'][name]}", a).decode()
        except urllib.error.HTTPError as error:
            return error.code
    got = picture("dora's")
    say(got == "dora's", f"the picture that an account put in a room before it was deactivated ({got})")
    got = picture("bad"), picture("their bad")
    say(got == (404, 404), f"files in quarantine stay away, also those of another server ({got})")
    say(picture("their elsewhere") == "elsewhere", "another file of that server is fetched again")
    got = without_token(hs, left["pictures"])
    say(got == left["given without a token on Synapse"] == {"old": "old", "safe": 404} and picture("safe") == "safe",
        f"without a token the picture that Synapse gave so, and no other ({got})")
    got = {}
    for of, server in (("event", "_synapse"), ("user", "_synapse"), ("room", "_asaroton")):
        waiting = hs.req("GET", f"/{server}/admin/v1/{of}_reports", None, root)[1][f"{of}_reports"]
        got[of] = [(r["user_id"], r["reason"], *(r[k] for k in ("score", "sender", "target_user_id") if k in r)) for r in waiting]
    say(got == {"event": [(left["alice"], "not nice", -50, left["dora"][0])], "room": [(left["alice"], "a bad room")],
                "user": [(left["alice"], "a bad user", left["shady"][0])] * left["reported"]}, f"the reports that wait ({got})")
    status, answer = hs.req("GET", "/_matrix/client/v1/register/m.login.registration_token/validity?token=open-sesame")
    say(answer.get("valid") is True, f"the registration token ({status} {answer})")
    status, answer = hs.req("GET", DEHYDRATED, None, a)
    say(status == 200 and answer["device_id"] == "WAITING" and answer["device_data"]["device_pickle"] == "pickle",
        f"the dehydrated device ({status})")
    status, answer = hs.req("GET", f"/_matrix/client/unstable/io.element.msc4306/rooms/{q(left['room'])}/thread/"
                            f"{q(left['first'])}/subscription", None, a)
    say(status == 200 and answer == {"automatic": False} if left["follows"] else status == 404,
        f"the thread that she follows ({status} {answer})")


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
    now, then = hall(hs, left), left["seen in the hall"]
    wrong = {event_id: (then.get(event_id), now.get(event_id)) for event_id in then.keys() | now.keys()
             if then.get(event_id) != now.get(event_id)}
    say(not wrong, f"what bans hid in a room is as it was on Synapse ({wrong})")
    if left["bans hide"]:
        say(len(found("ptarmigan")) == 1, f"and search does not find it ({found('ptarmigan')})")
    gone = request(hs, "GET", f"/rooms/{q(room)}/event/{q(left['gone'])}", a)
    say(gone["content"] == {}, "the redaction holds")
    by = gone.get("unsigned", {}).get("redacted_because", {})
    got = by.get("event_id"), by.get("sender"), by.get("content", {}).get("reason")
    say(got == (left["redaction"], left["alice"], "private"), f"and the event says who did it, and why ({got})")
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
        keys = json.load(answer)
    say(keys["verify_keys"] == {key[0]: {"key": key[1]}} and left["signed with"] == [key[0]],
        f"the signing key is the one with which Synapse signed ({[*keys['verify_keys']]}, {left['signed with']})")
    earlier = {key_id: old["key"] for key_id, old in keys["old_verify_keys"].items()}
    say(left["other key"].items() <= earlier.items(), f"and its other one is published as an earlier one ({[*earlier]})")


def run_import(source, data, kind, work, storages, name, services="", tried=None, until=None):
    """What the import said, the database, and the one that compare-synapse.py can read. With `tried`,
    a mock server, the new server was started before, on that database. The import is stopped when
    `until` says so."""
    target = Storage(kind, work, f"asaroton_fedlab_{os.getpid()}_{name}")
    storages.append(target)
    if tried:
        hs = fedlab.Homeserver(work, [tried], server_name=NAME)
        hs.storage_url = target.url
        hs.start()
        hs.stop()
    config = Path(work) / "import.toml"
    config.write_text(
        f'server_name = "{NAME}"\ndatabase_url = {json.dumps(target.url)}\ndata_dir = "{work}/data"\n{services}')
    command = [fedlab.BINARY, "--config", str(config), "import-synapse", "--from", source.reader,
               "--signing-key", str(data / "signing.key"), "--media-src", str(data / "media_store")]
    compared = target
    if kind != "postgres":
        compared = Storage("postgres", work, f"{target.name}_staging")
        storages.append(compared)
        command += ["--staging", compared.url]
    if until:
        with (Path(work) / "import.log").open("w+") as log, subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT) as process:
            reached = wait_for(lambda: until() or process.poll() is not None, 60, 0.1)
            process.kill()
            process.wait()
            log.seek(0)
            done = subprocess.CompletedProcess(command, process.returncode, log.read())
        assert reached, done
    else:
        done = subprocess.run(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=180)
    return done, target, compared


def in_postgres(target, statement):
    return subprocess.check_output(["psql", "-qXAt", "-v", "ON_ERROR_STOP=1", target.url, "-c", statement], text=True).strip()


def again(source, data, work, target):
    """Over the import that has just been made."""
    def once_more(*options):
        done = subprocess.run([fedlab.BINARY, "--config", str(Path(work) / "import.toml"), "import-synapse", "--from", source.reader,
                               "--signing-key", str(data / "signing.key"), "--media-src", str(data / "media_store"), *options],
                              stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=180)
        return done.returncode, done.stdout
    status, said = once_more()
    check(status != 0 and "--force" in said, f"an import over an import has to be asked for ({said.strip()[-200:]!r})")
    sql(source, "INSERT INTO access_tokens (id, user_id, token) SELECT max(id) + 1, min(user_id), 'later' FROM access_tokens")
    status, said = once_more("--force")
    sql(source, "DELETE FROM access_tokens WHERE token = 'later'")
    check(status != 0 and "another copy of Synapse's database" in said, f"a later copy does not go over it ({said.strip()[-200:]!r})")
    # As if the import was of the version before.
    versions = lambda: in_postgres(target, "SELECT max(version) FROM _sqlx_migrations")
    newest = versions()
    in_postgres(target, f"CREATE TABLE newest AS SELECT * FROM _sqlx_migrations WHERE version = {newest}; "
                        f"DELETE FROM _sqlx_migrations WHERE version = {newest}")
    status, said = once_more()
    before = versions()
    in_postgres(target, "INSERT INTO _sqlx_migrations SELECT * FROM newest ON CONFLICT DO NOTHING; DROP TABLE newest")
    check(status != 0 and "--force" in said and int(before) < int(newest), f"a database that is refused stays of its version ({before} of {newest}: {said.strip()[-200:]!r})")
    status, said = once_more("--force")
    check(status == 0, f"the same copy does ({'' if status == 0 else said[-3000:]})")


def bring_over(source, data, kind, work, storages, left, key, resident):
    services = f'\n[appservices]\nregistration_files = ["{data}/bridge.yaml"]\n{PROVIDER}'
    started = time.monotonic()
    # An operator tries the configuration first, or not.
    tried = resident.peer if kind == "postgres" else None
    done, target, compared = run_import(source, data, kind, work, storages, kind, services, tried)
    check(done.returncode == 0, f"{kind}: imported in {time.monotonic() - started:.0f} s")
    if done.returncode:
        print(done.stdout[-3000:])
        return
    check("no registration with that ID" in done.stdout and '"forgotten"' in done.stdout,
          f"{kind}: the import names the application service that is not configured")
    check("may not redact the event: 1\n" in done.stdout, f"{kind}: the import counts the redaction it left out")
    waiting = done.stdout.partition("accounts that wait for approval, and are locked for that: ")[2].splitlines()
    check(waiting[:1] and waiting[0].startswith("1. ") and waiting[1] == f"  {left['wendy'][0]}",
          f"{kind}: the import names the account that waits for approval ({waiting[:2]})")
    check(f'left out: {left["strange room"]}, of the version "{STRANGE}"' in done.stdout,
          f"{kind}: the import names the room of a version that is not known here")
    behind = done.stdout.partition("left behind in Synapse:\n")[2]
    says = {what: what in behind for what in ("  1 rooms of a version", "  1 addresses of rooms", "  1 phone numbers", "  1 notifications by email", "  1 copies of files of other servers",
                                             "  1 links to accounts of the sign-in provider \"saml\"")}
    check(all(says.values()), f"{kind}: the import says what it left behind ({says})")
    script = Path(__file__).with_name("compare-synapse.py")
    done = subprocess.run([sys.executable, str(script), source.database, compared.url], stdout=subprocess.PIPE,
                          stderr=subprocess.STDOUT, text=True, timeout=60)
    check(done.returncode == 0 and "OK" in done.stdout, f"{kind}: compare-synapse.py finds no differences")
    if done.returncode:
        print(done.stdout[-3000:])
    rows = subprocess.check_output(["psql", "-qXAt", compared.url, "-c", "SELECT redacts, reach FROM waiting_redactions"], text=True)
    check(rows == f"{LATER}|room\n", f"{kind}: the redaction that came before its event waits for it ({rows!r})")
    rows = subprocess.check_output(["psql", "-qXAt", compared.url, "-c", '''SELECT appservice_id, stream_ordering =
        (SELECT max(stream_ordering) FROM events) FROM appservice_positions'''], text=True).split()
    check(rows == ["bridge|t"], f"{kind}: the application service goes on after the events that came along ({rows})")
    if kind == "postgres":
        again(source, data, work, target)
    # An email address signs in on a server that sends mail, and a registration token is good on one
    # that asks for it.
    mail = Path(work) / "mail"
    mail.mkdir()
    services += f'\n[email]\nenabled = true\nfrom = "Lab <lab@import.test>"\ntransport = "directory"\ndirectory = "{mail}"\n'
    hs = fedlab.Homeserver(work, [resident.peer], server_name=NAME, extra_config=services)
    hs.storage_url = target.url
    try:
        since = resident.peer.count()
        hs.start(registration="enabled = true\nrequire_token = true")
        say = lambda ok, what: check(ok, f"{kind}: {what}")
        verify_waiting(hs, left, resident.peer, since, say)
        verify_places(hs, left, say)
        verify_outside(hs, left, resident, say)
        verify_accounts(hs, left, say)
        verify_nuls(hs, left, say)
        verify(hs, left, key, kind)
    finally:
        hs.stop()


def too_old(source, data, work, storages):
    """Synapse 1.127 has no hashes of uploads."""
    rename = lambda a, b: sql(source, f"ALTER TABLE local_media_repository RENAME COLUMN {a} TO {b}")
    rename("sha256", "unknown")
    try:
        done, target, _ = run_import(source, data, "postgres", work, storages, "too_old")
    finally:
        rename("unknown", "sha256")
    tables = subprocess.check_output(["psql", "-qXAt", target.url, "-c", "SELECT count(*) FROM pg_tables WHERE schemaname = 'public'"], text=True)
    check(done.returncode != 0 and "Synapse 1.128 or newer" in done.stdout and tables == "0\n",
          f"the database of a Synapse that is too old is refused, and nothing is written ({done.stdout.strip()[-200:]!r}, {tables.strip()} tables)")


def tables_only(source, data, work, storages):
    """From here on the import reads with a role of its own."""
    sql(source, "CREATE ROLE \"synapse-reader\" LOGIN PASSWORD 'reads'")
    sql(source, "GRANT USAGE ON SCHEMA public TO \"synapse-reader\"; GRANT SELECT ON ALL TABLES IN SCHEMA public TO \"synapse-reader\"")
    source.reader = source.database.replace("postgres:lab@", "synapse-reader:reads@")
    done, target, _ = run_import(source, data, "postgres", work, storages, "tables_only")
    tables = in_postgres(target, "SELECT count(*) FROM pg_tables WHERE schemaname = 'public'")
    grant = re.search(r"^GRANT .*;$", done.stdout, re.M)
    check(done.returncode != 0 and grant and tables == "0",
          f"a role that may read no more than the tables is refused, and nothing is written ({done.stdout.strip()[-300:]!r}, {tables} tables)")
    # Without it nothing below can be imported.
    sql(source, grant[0] if grant else 'GRANT SELECT ON ALL SEQUENCES IN SCHEMA public TO "synapse-reader"')
    print("given:", grant and grant[0])


def cut_short(source, data, work, storages):
    """One is stopped while it reads the receipts, for which it has to wait here."""
    holds = subprocess.Popen(["psql", "-qX", source.database], stdin=subprocess.PIPE, text=True)
    holds.stdin.write("BEGIN; LOCK TABLE receipts_linearized;\n")
    holds.stdin.flush()
    locks = lambda granted: in_postgres(SimpleNamespace(url=source.database), f"""SELECT count(*) FROM pg_locks
        WHERE relation = 'receipts_linearized'::regclass AND granted = {granted}""") != "0"
    try:
        assert wait_for(lambda: locks("true"), 10, 0.1), "the receipts are not locked"
        done, target, _ = run_import(source, data, "postgres", work, storages, "cut_short", until=lambda: locks("false"))
    finally:
        holds.communicate("ROLLBACK;\n", timeout=10)
    users = in_postgres(target, "SELECT count(*) FROM users")
    assert done.returncode < 0 and int(users) > 0, (done, users)
    for options in ([], ["--force"]):
        done = subprocess.run([*done.args[:3], "import-synapse", "--from", source.reader, *options],
                              stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=180)
        check(done.returncode != 0 and "was cut short: import into a fresh database" in done.stdout and "or use --force" not in done.stdout,
              f"nothing goes over an import that was cut short, {options or 'without --force'} ({done.stdout.strip()[-200:]!r})")


def unreadable(source, data, work, storages, left, resident):
    """The state of a room of version 5 can have a fraction, which this server does not read. As
    everything there refers to that event, MySQL is the database that would refuse it."""
    room, event = left["old room"]
    sql(source, f"UPDATE event_json SET json = jsonb_set(json::jsonb, '{{content,level}}', '1.5')::text WHERE event_id = '{event}'")
    done, target, _ = run_import(source, data, "mysql", work, storages, "unreadable")
    check(done.returncode == 0, "an event that cannot be read: imported into MySQL")
    if done.returncode:
        print(done.stdout[-3000:])
        return
    said = f"{event}: unparsable JSON" in done.stdout, f"WARNING: {room} goes on without its org.example.level" in done.stdout
    behind = re.search(r"  1 events that this server cannot read, named above, and (\d+) entries", done.stdout)
    check(all(said) and behind and int(behind[1]) >= 2, f"the import names it, and counts what refers to it ({said}, {behind and behind[0]})")
    hs = fedlab.Homeserver(work, [resident.peer], server_name=NAME)
    hs.storage_url = target.url
    try:
        hs.start()
        new = send(hs, left["b"], room, "and on", "u1")
        status, _ = hs.req("GET", f"/_matrix/client/v3/rooms/{q(room)}/state/org.example.level", None, left["b"])
        seen = request(hs, "GET", f"/rooms/{q(room)}/messages?dir=b&limit=3", left["b"])["chunk"]
        got = status, [e["event_id"] for e in seen][:2]
        check(got == (404, [new, left["old message"]]), f"the room goes on without it ({got})")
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
    seed, other = SigningKey.generate(), SigningKey.generate()
    key = ("ed25519:b_new", fedlab.b64(seed.verify_key.encode()))
    (data / "signing.key").write_text(f"ed25519 b_new {fedlab.b64(seed.encode())}\ned25519 a_old {fedlab.b64(other.encode())}\n")
    there = fedlab.Peer("there")
    there.destination = NAME
    resident = Resident(None, there)
    storages = []
    done = False
    try:
        with within_reach(there, data), synapse(data, there) as source:
            left = live(source)
            old_room(source, left)
            strange_room(source, left)
            nuls(source, left)
            outside(source, there, left)
            bans(source, left)
            accounts(source, there, left)
            stopped = waiting(source, there, left)
            places(source, left)
            docker("stop", source.container)
            stopped()
            left["other key"] = {"ed25519:a_old": fedlab.b64(other.verify_key.encode())}
            left["signed with"] = subprocess.check_output(["psql", "-qXAt", source.database, "-c", f"""SELECT
                jsonb_object_keys(json::jsonb->'signatures'->'{NAME}') FROM event_json WHERE event_id = '{left["first"]}'"""], text=True).split()
            work = root / "too old"
            work.mkdir()
            too_old(source, data, str(work), storages)
            for refused in (tables_only, cut_short):
                work = root / refused.__name__
                work.mkdir()
                refused(source, data, str(work), storages)
            for kind in fedlab.BACKENDS:
                work = root / kind
                work.mkdir()
                bring_over(source, data, kind, str(work), storages, left, key, resident)
            work = root / "unreadable"
            work.mkdir()
            unreadable(source, data, str(work), storages, left, resident)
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
