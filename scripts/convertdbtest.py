#!/usr/bin/env python3
"""`asaroton convert-database` end to end: one homeserver moves from PostgreSQL to SQLite, to MySQL
and back to PostgreSQL. In each place its clients go on with the sessions and sync positions they
had. Needs a binary with SQLite and MySQL support, and Docker for MySQL.

Checked after every move:
  * a sync from the position of before the move brings exactly what was sent since: the messages,
    the to-device message, the account data; nothing twice, and later messages come after it
  * search finds old messages, relations and redactions hold, a repeated transaction ID gives the
    same event, the room's alias, filters, push rules, one-time keys and key backup are there
  * media can be downloaded, the password still logs in, the signing key is the same
  * a message for a server that was unreachable is delivered from the new database, and a new name
    that was not in the user's rooms yet comes there
And: the command refuses a database with content in it and a source in use, but waits a moment for
connections that are about to go; the server refuses the target of a conversion that did not finish.
"""
import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import urllib.parse
import urllib.request
from pathlib import Path

import fedlab
from fedlab import check, wait_for
from storagesynctest import register_and_login, request

ORDER = ("postgres", "sqlite", "mysql", "postgres")
q = lambda text: urllib.parse.quote(text, safe="")


class Storage:
    """An empty database of the given kind for a lab server."""

    def __init__(self, kind, work, name):
        self.kind, self.name, self.file, self.mysql = kind, name, None, None
        if kind == "sqlite":
            self.file = Path(work) / f"{name}.sqlite"
            self.url = f"sqlite://{urllib.parse.quote(str(self.file))}"
        elif kind == "mysql":
            self.mysql = fedlab.mysql_server()
            self.mysql.sql(f"CREATE DATABASE `{name}`")
            self.url = self.mysql.url(name)
        else:
            fedlab.psql(f"CREATE DATABASE {name}")
            self.url = fedlab.database_url(name)

    def drop(self):
        if self.kind == "mysql":
            self.mysql.sql(f"DROP DATABASE IF EXISTS `{self.name}`")
        elif self.kind == "postgres":
            fedlab.psql(f"DROP DATABASE IF EXISTS {self.name} WITH (FORCE)")


def convert(hs, source, target):
    """Run the command as an operator would: the new database in the configuration."""
    config = Path(hs.work) / "convert.toml"
    text = (Path(hs.work) / "asaroton.toml").read_text()
    lines = [f"database_url = {json.dumps(target.url)}" if line.startswith("database_url") else line
             for line in text.splitlines()]
    config.write_text("\n".join(lines))
    # A database can still show the connections of a server that has just stopped.
    until = time.monotonic() + 30
    while True:
        result = subprocess.run([fedlab.BINARY, "--config", str(config), "convert-database"],
                                env={**os.environ, "NO_COLOR": "1", "ASAROTON_CONVERT_FROM": source.url},
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=120)
        if "other connections to the source are open" not in result.stdout or time.monotonic() > until:
            return result
        time.sleep(0.5)


def use(hs, storage):
    hs.storage_url = storage.url


def sync(hs, token, since=None):
    path = "/sync?timeout=0" + (f"&since={q(since)}" if since else "")
    return request(hs, "GET", path, token)


def bodies(answer, room):
    timeline = answer.get("rooms", {}).get("join", {}).get(room, {}).get("timeline", {})
    return [event["content"].get("body") for event in timeline.get("events", [])
            if event["type"] == "m.room.message"]


def send(hs, token, room, body, txn, **more):
    path = f"/rooms/{q(room)}/send/m.room.message/{q(txn)}"
    return request(hs, "PUT", path, token, {"msgtype": "m.text", "body": body, **more})["event_id"]


def raw(hs, method, path, token, data=None, kind="application/octet-stream"):
    req = urllib.request.Request(hs.url + path, data=data, method=method,
                                 headers={"Authorization": f"Bearer {token}", "Content-Type": kind})
    with urllib.request.urlopen(req, timeout=30) as answer:
        return answer.read()


def signing_key(hs):
    with urllib.request.urlopen(hs.fed + "/_matrix/key/v2/server", timeout=10) as answer:
        return json.load(answer)["verify_keys"]


class Scene:
    """What the clients set up on the first database, and look for on every next one."""

    def __init__(self, hs, peer):
        self.hs, self.peer = hs, peer
        self.alice, self.bob = register_and_login(hs, "alice"), register_and_login(hs, "bob")
        self.a, self.b = self.alice["access_token"], self.bob["access_token"]
        a = self.a
        self.room = request(hs, "POST", "/createRoom", a, {
            "preset": "public_chat", "room_version": "11", "room_alias_name": "moving",
            "name": "Moving house", "topic": "Boxes"})["room_id"]
        request(hs, "POST", f"/join/{q(self.room)}", self.b, {})
        peer.join(hs.fed, self.room, "carol")
        self.first = send(hs, a, self.room, "the walrus was running", "t1")
        self.reply = send(hs, self.b, self.room, "in the thread", "t2", **{
            "m.relates_to": {"rel_type": "m.thread", "event_id": self.first}})
        gone = send(hs, a, self.room, "a secret pelican", "t3")
        request(hs, "PUT", f"/rooms/{q(self.room)}/redact/{q(gone)}/t4", a, {})
        self.gone = gone
        self.user = q(self.alice["user_id"])
        self.filter = request(hs, "POST", f"/user/{self.user}/filter", a, {"room": {"timeline": {"limit": 7}}})["filter_id"]
        request(hs, "PUT", f"/user/{self.user}/account_data/org.example.box", a, {"label": "kitchen \U0001f95e"})
        request(hs, "PUT", "/pushrules/global/content/box", a, {"actions": ["notify"], "pattern": "box"})
        keys = {f"signed_curve25519:K{n}": {"key": f"key{n}", "signatures": {}} for n in range(5)}
        request(hs, "POST", "/keys/upload", a, {"one_time_keys": keys})
        self.claimed = 0
        self.backup = request(hs, "POST", "/room_keys/version", a, {
            "algorithm": "m.megolm_backup.v1.curve25519-aes-sha2", "auth_data": {"public_key": "abc"}})["version"]
        request(hs, "PUT", f"/room_keys/keys/{q(self.room)}/session?version={self.backup}", a, {
            "first_message_index": 1, "forwarded_count": 0, "is_verified": True, "session_data": {"ciphertext": "x"}})
        upload = json.loads(raw(hs, "POST", "/_matrix/media/v3/upload?filename=box.bin", a, b"\x00box\xff"))
        self.media = urllib.parse.urlsplit(upload["content_uri"])
        request(hs, "POST", f"/rooms/{q(self.room)}/receipt/m.read/{q(self.first)}", self.b, {})
        self.key = signing_key(hs)
        self.since_a, self.since_b = sync(hs, a)["next_batch"], sync(hs, self.b)["next_batch"]
        self.moves = 0
        # Nothing here makes one: scripts/heldbantest.py does.
        hs.query(f"INSERT INTO held_bans (room_id, user_id, event_id, is_ban, depth)"
                 f" VALUES ('{self.room}', '@mal:{peer.name}', '$ban', TRUE, 7)")

    def before(self):
        """What happens between the last sync and the move."""
        hs, n = self.hs, self.moves
        self.waiting = [f"before move {n}, message {m}" for m in range(3)]
        # The other server takes the request and hangs up: the message stays queued for it.
        check(wait_for(lambda: hs.query("SELECT count(*) FROM federation_outbox") == [["0"]], 60, 0.1),
              f"nothing is queued for the other server before move {n}")
        self.peer.script.extend(["drop"] * 50)
        at_peer = len(self.peer.requests())
        self.repeated = [send(hs, self.a, self.room, body, f"m{n}-{m}") for m, body in enumerate(self.waiting)]
        request(hs, "PUT", f"/sendToDevice/m.test/{n}", self.a, {"messages": {
            self.bob["user_id"]: {self.bob["device_id"]: {"move": n}}}})
        request(hs, "PUT", f"/user/{self.user}/account_data/org.example.move", self.a, {"move": n})
        check(wait_for(lambda: len(self.peer.requests()) > at_peer, 20, 0.1), "the other server hangs up")

    def reachable(self):
        """The other server works again, with Asaroton stopped: from here on it takes what it gets.
        Bob's new name was stored, and is not in his room yet."""
        self.peer.script.clear()
        self.at_peer = len(self.peer.requests())
        bob = f"WHERE user_id = '{self.bob['user_id']}'"
        self.hs.query(f"UPDATE users SET display_name = 'Bob {self.moves}' {bob}")
        self.hs.query(f"INSERT INTO unfinished_profiles (user_id, events_at, change_no, since_ts)"
                      f" SELECT user_id, (SELECT MAX(stream_ordering) FROM events), 1, {int(time.time() * 1000)} FROM users {bob}")

    def after(self, where):
        hs, a, b, n = self.hs, self.a, self.b, self.moves
        self.moves += 1
        say = lambda ok, what: check(ok, f"{where}: {what}")
        ours, theirs = sync(hs, a, self.since_a), sync(hs, b, self.since_b)
        say(bodies(ours, self.room) == self.waiting and bodies(theirs, self.room) == self.waiting,
            "both clients get what was sent since their last sync")
        inbox = [event["content"] for event in theirs.get("to_device", {}).get("events", [])]
        say(inbox == [{"move": n}], f"the to-device message arrives once ({inbox})")
        moved = [event["content"] for event in ours.get("account_data", {}).get("events", [])
                 if event["type"] == "org.example.move"]
        say(moved == [{"move": n}], "changed account data arrives")
        echo = [event.get("unsigned", {}).get("transaction_id")
                for event in ours["rooms"]["join"][self.room]["timeline"]["events"] if event["type"] == "m.room.message"]
        say(echo == [f"m{n}-{m}" for m in range(3)], f"the sender sees its transaction IDs ({echo})")
        again = send(hs, a, self.room, self.waiting[0], f"m{n}-0")
        say(again == self.repeated[0], "a repeated request gives the same event")
        send(hs, b, self.room, f"after move {n}", f"after{n}")
        next_a, next_b = sync(hs, a, ours["next_batch"]), sync(hs, b, theirs["next_batch"])
        say(bodies(next_a, self.room) == [f"after move {n}"] == bodies(next_b, self.room)
            and not next_b.get("to_device", {}).get("events"), "a new message comes after all that, alone")
        self.since_a, self.since_b = next_a["next_batch"], next_b["next_batch"]

        found = request(hs, "POST", "/search", a, {"search_categories": {"room_events": {"search_term": "walrus run"}}})
        results = found["search_categories"]["room_events"]["results"]
        say([r["result"]["event_id"] for r in results] == [self.first], "search finds an old message by its words")
        found = request(hs, "POST", "/search", a, {"search_categories": {"room_events": {"search_term": "pelican"}}})
        say(found["search_categories"]["room_events"]["results"] == [], "and not a redacted one")
        say(request(hs, "GET", f"/rooms/{q(self.room)}/event/{q(self.gone)}", a)["content"] == {}, "the redaction holds")
        status, thread = hs.req("GET", f"/_matrix/client/v1/rooms/{q(self.room)}/relations/{q(self.first)}/m.thread", None, a)
        say(status == 200 and [e["event_id"] for e in thread["chunk"]] == [self.reply], "the thread is there")
        names = request(hs, "GET", f"/rooms/{q(self.room)}/joined_members", a)["joined"]
        say(len(names) == 3, "the room has its three members")
        say(request(hs, "GET", f"/directory/room/{q('#moving:' + hs.name)}", a)["room_id"] == self.room, "the alias")
        say(request(hs, "GET", f"/user/{self.user}/filter/{self.filter}", a) == {"room": {"timeline": {"limit": 7}}}, "the filter")
        say(request(hs, "GET", f"/user/{self.user}/account_data/org.example.box", a) == {"label": "kitchen \U0001f95e"}, "account data")
        rule = request(hs, "GET", "/pushrules/global/content/box", a)
        say(rule["pattern"] == "box", "the push rule")
        self.claimed += 1
        counts = request(hs, "POST", "/keys/claim", b, {"one_time_keys": {
            self.alice["user_id"]: {self.alice["device_id"]: "signed_curve25519"}}})
        left = request(hs, "POST", "/keys/upload", a, {})["one_time_key_counts"]["signed_curve25519"]
        say(counts["one_time_keys"] and left == 5 - self.claimed, f"one-time keys: {left} left")
        kept = request(hs, "GET", f"/room_keys/keys/{q(self.room)}/session?version={self.backup}", a)
        say(kept["session_data"] == {"ciphertext": "x"} and kept["is_verified"], "the key backup")
        data = raw(hs, "GET", f"/_matrix/client/v1/media/download/{self.media.netloc}{self.media.path}", a)
        say(data == b"\x00box\xff", "the uploaded file")
        login = request(hs, "POST", "/login", None, {"type": "m.login.password", "password": "pwpwpwpw",
                        "identifier": {"type": "m.id.user", "user": "alice"}, "device_id": f"NEW{n}"})
        say(login["user_id"] == self.alice["user_id"], "the password logs in")
        say(signing_key(hs) == self.key, "the server's signing key")

        def delivered():
            got = [pdu["content"].get("body") for request in self.peer.requests()[self.at_peer:]
                   for pdu in request["body"]["pdus"]]
            return set(self.waiting) <= set(got)
        say(wait_for(delivered, 60, 0.2), "what waited for the unreachable server is delivered")
        member = f"/rooms/{q(self.room)}/state/m.room.member/{q(self.bob['user_id'])}"
        say(wait_for(lambda: request(hs, "GET", member, a).get("displayname") == f"Bob {n}", 20, 0.2)
            and hs.query("SELECT count(*) FROM unfinished_profiles") == [["0"]], "a new name that was not in its room yet comes there")
        held = hs.query("SELECT user_id, event_id, depth FROM held_bans")
        say(held == [[f"@mal:{self.peer.name}", "$ban", "7"]], f"a ban that is not in the state of its room yet is still held ({held})")


def refusals(hs, storage, filled):
    """`storage` belongs to the running server."""
    hs.stop()
    result = convert(hs, storage, filled)
    check(result.returncode != 0 and "use an empty database" in result.stdout, "a target with content is refused")
    last = query(filled, "SELECT max(version) FROM _sqlx_migrations")[0][0]
    query(filled, f"CREATE TABLE newest AS SELECT * FROM _sqlx_migrations WHERE version = {last}")
    query(filled, f"DELETE FROM _sqlx_migrations WHERE version = {last}")
    result = convert(hs, storage, filled)
    now = query(filled, "SELECT max(version) FROM _sqlx_migrations")[0][0]
    check(result.returncode != 0 and "use an empty database" in result.stdout and int(now) < int(last),
          f"one of an older version is refused and stays that ({now} of {last}: {result.stdout.strip().splitlines()[-1]})")
    query(filled, "INSERT INTO _sqlx_migrations SELECT * FROM newest")
    query(filled, "DROP TABLE newest")
    query(filled, "INSERT INTO server_settings (name,value) VALUES ('conversion_unfinished','1')")
    config = Path(hs.work) / "convert.toml"
    result = subprocess.run([fedlab.BINARY, "--config", str(config), "serve"], stdout=subprocess.PIPE,
                            stderr=subprocess.STDOUT, text=True, timeout=30)
    check(result.returncode != 0 and "was not finished" in result.stdout,
          "the server does not start on an unfinished conversion")


def main():
    if "convert-database" not in subprocess.check_output([fedlab.BINARY, "--help"], text=True):
        raise SystemExit(f"{fedlab.BINARY} has no convert-database: build it with SQLite and MySQL")
    storages = []
    work = tempfile.mkdtemp(prefix="fedlab-")
    peer = fedlab.Peer("other")
    hs = fedlab.Homeserver(work, [peer])
    done = False
    try:
        def storage(kind):
            storages.append(Storage(kind, work, f"asaroton_fedlab_{os.getpid()}_{len(storages)}"))
            return storages[-1]
        first = current = storage(ORDER[0])
        use(hs, current)
        hs.query = lambda sql: query(current, sql)
        hs.start()
        scene = Scene(hs, peer)
        for kind in ORDER[1:]:
            # First, as a MySQL server takes a while to start: each failed delivery until the move
            # doubles the time to the next one, which the new database goes on with.
            following = storage(kind)
            scene.before()
            result = convert(hs, current, following)
            check(result.returncode != 0 and "stop Asaroton" in result.stdout, f"{current.kind} in use is refused")
            hs.stop()
            scene.reachable()
            leaving = still_there(current)
            result = convert(hs, current, following)
            if leaving:
                leaving.join()
            check(result.returncode == 0 and "are the same in both databases" in result.stdout,
                  f"{current.kind} to {kind}: {result.stdout.strip().splitlines()[-1]}")
            if result.returncode:
                break
            current = following
            use(hs, current)
            hs.start()
            scene.after(kind)
        else:
            refusals(hs, current, first)
        done = True
    finally:
        hs.stop()
        if not done or fedlab.failures or fedlab.KEEP:
            print("kept:", work, *(s.name for s in storages))
        else:
            for one in storages:
                one.drop()
            shutil.rmtree(work, ignore_errors=True)
    print("\nFAILED" if fedlab.failures else "\nall passed")
    sys.exit(1 if fedlab.failures else 0)


def still_there(storage):
    """A connection that goes away in two seconds, as those of a server that has just stopped can be
    there for a moment on a busy machine. SQLite has none: a program that ends has let go."""
    look = {"postgres": ("SELECT pg_sleep(2)", "SELECT count(*) FROM pg_stat_activity WHERE query='SELECT pg_sleep(2)' AND datname=current_database()"),
            "mysql": ("SELECT SLEEP(2)", "SELECT COUNT(*) FROM information_schema.processlist WHERE state='User sleep' AND db=DATABASE()")}
    if storage.kind not in look:
        return None
    sleep, count = look[storage.kind]
    leaving = threading.Thread(target=query, args=(storage, sleep))
    leaving.start()
    check(wait_for(lambda: query(storage, count) == [["1"]], 2, 0.05), "a connection of before is still there")
    return leaving


def query(storage, sql):
    if storage.kind == "sqlite":
        return fedlab._sqlite_query(storage.file, sql)
    if storage.kind == "mysql":
        return [line.split("\t") for line in storage.mysql.sql(f"USE `{storage.name}`; {sql}").splitlines()]
    out = subprocess.run(["psql", "-qXAt", "-F", "\t", storage.url, "-c", sql], check=True,
                         capture_output=True, text=True).stdout
    return [line.split("\t") for line in out.splitlines()]


if __name__ == "__main__":
    main()
