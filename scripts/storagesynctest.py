#!/usr/bin/env python3
"""Exercise two Matrix clients during local and federated writes, then restart their homeserver.

Run `python3 scripts/storagesynctest.py` with the disposable PostgreSQL pair from fedlab.
It restores the primary's offline dump into a fresh database and resumes the original
password-login sessions from their last sync cursors.
Use --backend sqlite for a file-backed primary or --backend mysql for a disposable MySQL
8.4 Docker primary. Build the matching pilot feature. Both keep the same PostgreSQL peer.
Other storage fixtures can call run() with their own pair and an optional restore callback.
The callback runs while the first homeserver is stopped and must restore its last backup
to a fresh database before that server starts again. Event and session checks use the client API.
"""
import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.parse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path
from threading import Barrier, Event

import fedlab
from loadtest import percentiles
from mysql_lab import disposable_mysql

API = "/_matrix/client/v3"
PER_SENDER = 12


def request(server, method, path, token, body=None):
    status, response = server.req(method, API + path, body, token)
    if status != 200:
        raise AssertionError(f"{method} {path}: HTTP {status}, {response}")
    return response


def register_and_login(server, name):
    user, registration_token = server.register(name)
    device = f"STORAGE_{name.upper()}"
    login = request(server, "POST", "/login", None, {
        "type": "m.login.password", "identifier": {"type": "m.id.user", "user": user},
        "password": "pwpwpwpw", "device_id": device,
    })
    if login["user_id"] != user or login["device_id"] != device:
        raise AssertionError(f"password login did not return the requested account and device for {user}")
    if login["access_token"] == registration_token:
        raise AssertionError(f"password login reused the registration token for {user}")
    return login


def verify_sessions(server, sessions):
    for session in sessions:
        identity = request(server, "GET", "/account/whoami", session["access_token"])
        if (identity["user_id"], identity["device_id"]) != (session["user_id"], session["device_id"]):
            raise AssertionError(f"wrong identity for the password-login device {session['device_id']}")


def send(server, token, room, label):
    path = f"/rooms/{urllib.parse.quote(room, safe='')}/send/m.room.message/{label}"
    result = request(server, "PUT", path, token, {"msgtype": "m.text", "body": label})
    return (room, result["event_id"], label)


class Reader:
    def __init__(self, server, token, rooms):
        self.server = server
        self.token = token
        self.params = {"filter": json.dumps({"room": {"rooms": rooms, "timeline": {"limit": 100}}}),
                       "timeout": 0}
        self.seen = Counter()
        self.samples = []
        self.sync()  # Acquire a cursor before the first send.

    def sync(self):
        start = time.monotonic()
        result = request(self.server, "GET", "/sync?" + urllib.parse.urlencode(self.params), self.token)
        if "since" in self.params:
            self.samples.append(time.monotonic() - start)
        self.params["since"] = result["next_batch"]
        for room, state in result.get("rooms", {}).get("join", {}).items():
            timeline = state.get("timeline", {})
            if timeline.get("limited"):
                raise AssertionError(f"workload exceeded its timeline window in {room}")
            self.seen.update((room, ev["event_id"], ev["content"]["body"])
                             for ev in timeline.get("events", []) if ev["type"] == "m.room.message")

    def read_until(self, count, halfway=None):
        deadline = time.monotonic() + 30
        while len(self.seen) < count:
            self.sync()
            if halfway is not None and not halfway.is_set():
                authors = {label.split("-")[0] for _, _, label in self.seen}
                if authors == {"alice", "bob", "remote"}:
                    halfway.set()
            if len(self.seen) >= count:
                return
            if time.monotonic() >= deadline:
                raise AssertionError(f"only {len(self.seen)} of {count} messages reached the client")
            time.sleep(0.01)

    def verify(self, expected):
        self.sync()  # A further incremental response must not replay the last batch.
        if self.seen != expected:
            raise AssertionError(f"missing: {expected - self.seen}, extra/duplicates: {self.seen - expected}")
        if len({event_id for _, event_id, _ in self.seen}) != sum(expected.values()):
            raise AssertionError("different sends were acknowledged with the same event ID")


def run(server, peer, *, restore=None):
    sessions = [register_and_login(server, name) for name in ("alice", "bob")]
    verify_sessions(server, sessions)
    alice, bob = (session["access_token"] for session in sessions)
    remote = peer.register("remote")[1]
    rooms = []
    for _ in range(2):
        room = request(server, "POST", "/createRoom", alice, {"preset": "public_chat"})["room_id"]
        join = "/join/" + urllib.parse.quote(room, safe="")
        request(server, "POST", join, bob, {})
        request(peer, "POST", join + "?" + urllib.parse.urlencode({"server_name": server.name}), remote, {})
        rooms.append(room)

    readers = [Reader(server, token, rooms) for token in (alice, bob)]
    ready = Barrier(5, timeout=30)
    halfway = [Event(), Event()]

    def write(origin, token, label, destinations):
        written, times = [], []
        ready.wait()
        for n in range(PER_SENDER):
            # Keep writers active until both readers have seen local and federated messages.
            if n == PER_SENDER // 2 and not all(event.wait(30) for event in halfway):
                raise AssertionError("a client did not see all three writers during the run")
            start = time.monotonic()
            written.append(send(origin, token, destinations[n % len(destinations)], f"{label}-{n}"))
            times.append(time.monotonic() - start)
        return written, times

    def read(reader, marker):
        ready.wait()
        reader.read_until(3 * PER_SENDER, marker)

    expected, send_times = Counter(), []
    with ThreadPoolExecutor(max_workers=5) as pool:
        reads = [pool.submit(read, reader, marker) for reader, marker in zip(readers, halfway)]
        writes = [pool.submit(write, server, alice, "alice", rooms[:1]),
                  pool.submit(write, server, bob, "bob", rooms[1:]),
                  pool.submit(write, peer, remote, "remote", rooms)]
        for future in writes:
            written, times = future.result()
            expected.update(written)
            send_times.extend(times)
        for future in reads:
            future.result()
    sync_times = [sample for reader in readers for sample in reader.samples]
    for reader in readers:
        reader.verify(expected)
    print(f"Both clients observed all {len(expected)} messages exactly once across two rooms. "
          f"Send ({len(send_times)} samples): {percentiles(send_times, 95)}; "
          f"incremental sync, timeout=0 ({len(sync_times)} samples): {percentiles(sync_times, 95)}.")

    # Keep both cursors unchanged across the last acknowledged write and the stop.
    expected.update([send(server, alice, rooms[0], "before-stop")])
    server.stop()
    if restore is not None:
        restore(server)
    server.start()
    verify_sessions(server, sessions)
    expected.update([send(server, bob, rooms[0], "after-start"),
                     send(peer, remote, rooms[1], "after-start-remote")])
    for reader in readers:
        reader.read_until(len(expected))
        reader.verify(expected)
    print(f"Both password-login sessions resumed from their cursors and saw all {len(expected)} messages "
          f"exactly once, including the last write before shutdown.")


def run_postgres():
    with ExitStack() as cleanup:
        def restore(server):
            archive = Path(server.work) / "before-restart.dump"
            subprocess.run(["pg_dump", "--format=custom", "--file", archive,
                            fedlab.database_url(server.database)], check=True)
            restored = server.database + "_restored"
            subprocess.run(["createdb", "--maintenance-db", fedlab.ADMIN_DB, restored], check=True)
            if fedlab.KEEP:
                print("kept restore database:", restored)
            else:
                cleanup.callback(fedlab.drop_database, restored)
            subprocess.run(["pg_restore", "--single-transaction", "--dbname",
                            fedlab.database_url(restored), archive], check=True)
            server.database = restored
            print(f"Restored a {archive.stat().st_size}-byte dump into a fresh database.")

        fedlab.run_pair(lambda server, peer: run(server, peer, restore=restore))


def restore_sqlite(server):
    work = Path(server.work)
    archive = work / "before-restart.sqlite"
    restored = work / "restored.sqlite"
    subprocess.run([sys.executable, "-I", Path(__file__).with_name("sqlite-backup.py"),
                    server.sqlite_file, archive], check=True)
    with archive.open("rb") as source, os.fdopen(
            os.open(restored, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "wb") as target:
        shutil.copyfileobj(source, target)
    server.sqlite_file = restored
    print(f"Restored a {archive.stat().st_size}-byte snapshot into a fresh SQLite file.")


def run_mysql():
    with tempfile.TemporaryDirectory(prefix="asaroton-sync-mysql-") as directory:
        with disposable_mysql(Path(directory)) as db:
            db.sql("CREATE DATABASE sync_primary")

            def restore(server):
                # --keep retains the native archive in the homeserver's private work directory.
                archive = Path(server.work) / "before-restart.sql"
                db.restore("sync_primary", "sync_restored", archive=archive)
                server.storage_url = db.url("sync_restored")
                print(f"Restored a {archive.stat().st_size}-byte MySQL dump into a fresh database.")

            fedlab.run_pair(lambda server, peer: run(server, peer, restore=restore),
                            primary_storage_url=db.url("sync_primary"))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--backend", choices=("postgres", "sqlite", "mysql"), default="postgres",
                        help="primary storage backend (the peer always uses PostgreSQL)")
    parser.add_argument("--keep", action="store_true",
                        help="keep the lab directories, including any MySQL dump, and the PostgreSQL databases")
    backend = parser.parse_args().backend
    if backend == "mysql":
        run_mysql()
    elif backend == "sqlite":
        fedlab.run_pair(lambda server, peer: run(server, peer, restore=restore_sqlite),
                        sqlite_primary=True)
    else:
        run_postgres()
