#!/usr/bin/env python3
"""Exercise a stopped homeserver's pre-upgrade database and media backup over HTTP.

The candidate opens the original database in place. Each binary then opens a fresh
restore of the same pre-upgrade backup. With the base binary, clients that go on from a
position of the candidate miss no event and no message between devices after the step of
"Going back to an earlier version" in docs/deployment.md, however many the base has written,
and a one-time key that the candidate gave out is not given out again. A base that numbers
events and messages from the backup on must miss some without it. Supply separately built
homeserver binaries with the selected backend enabled. The MySQL fixture starts a disposable
container.
"""
import argparse
import hashlib
import json
import re
import shutil
import subprocess
import tempfile
import urllib.error
import urllib.parse
import urllib.request
import uuid
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

from nacl.signing import VerifyKey

import fedlab
from storage_upgrade_backends import sha256, storage_fixture
from storagesynctest import API, register_and_login, request, send, verify_sessions


def inventory(directory):
    return {path.relative_to(directory): sha256(path) for path in directory.rglob("*") if path.is_file()}


def migration_list(text):
    versions = [int(value) for value in text.strip().split(",")]
    if versions != sorted(set(versions)):
        raise ValueError("expected a comma-separated list of distinct migrations in ascending order")
    return versions


def manifest(binary, backend):
    # PostgreSQL is the default even on releases that predate --database.
    command = [binary, "migration-versions"]
    if backend != "postgres":
        command.extend(["--database", backend])
    output = subprocess.check_output(command, text=True)
    return migration_list(output)


def base_manifest(binary, backend, historical):
    if historical is None:
        return manifest(binary, backend)
    if backend == "postgres":
        help_text = subprocess.check_output([binary, "--help"], text=True)
        if "migration-versions" not in help_text:
            print("Base binary predates migration-versions; checking its journal against the supplied source manifest.")
            return historical
    actual = manifest(binary, backend)
    if actual != historical:
        raise ValueError("the supplied base manifest disagrees with the base binary")
    return actual


@contextmanager
def running(work, binary, db_url):
    work.mkdir(exist_ok=True)
    server = fedlab.Homeserver(str(work), [], server_name="upgrade.test")
    server.storage_url = db_url
    try:
        server.start(binary=binary)
        process = server.proc
        yield server
    finally:
        server.stop()
    if process.returncode != 0:
        raise AssertionError(f"{binary.name} did not shut down cleanly (exit {process.returncode})")


def signing_identity(server):
    with urllib.request.urlopen(server.fed + "/_matrix/key/v2/server", timeout=10) as response:
        document = json.load(response)
    if document["server_name"] != server.name or len(document["verify_keys"]) != 1:
        raise AssertionError("the disposable homeserver must publish its own signing key")
    key_id, key = next(iter(document["verify_keys"].items()))
    signature = document.pop("signatures")[server.name][key_id]
    document.pop("unsigned", None)
    if not key_id.startswith("ed25519:"):
        raise AssertionError("unexpected signing key type")
    VerifyKey(fedlab.unb64(key["key"])).verify(fedlab.canonical(document), fedlab.unb64(signature))
    return key_id, key["key"]


@dataclass
class FileMessage:
    event_id: str
    content: dict
    payload: bytes


def component(value):
    return urllib.parse.quote(value, safe="")


def send_file(server, token, room, filename, payload):
    req = urllib.request.Request(server.url + "/_matrix/media/v3/upload?" +
                                 urllib.parse.urlencode({"filename": filename}), data=payload,
                                 headers={"Authorization": "Bearer " + token,
                                          "Content-Type": "application/octet-stream"})
    with urllib.request.urlopen(req, timeout=30) as response:
        uri = json.load(response)["content_uri"]
    mxc = urllib.parse.urlsplit(uri)
    if mxc.scheme != "mxc" or mxc.netloc != server.name or mxc.path.count("/") != 1 or len(mxc.path) <= 1:
        raise AssertionError("upload returned an invalid local media URI")
    content = {"msgtype": "m.file", "body": filename, "url": uri,
               "info": {"mimetype": "application/octet-stream", "size": len(payload)}}
    path = f"/rooms/{component(room)}/send/m.room.message/{component(filename)}"
    return FileMessage(request(server, "PUT", path, token, content)["event_id"], content, payload)


def download(server, token, message):
    mxc = urllib.parse.urlsplit(message.content["url"])
    path = f"/_matrix/client/v1/media/download/{component(mxc.netloc)}/{component(mxc.path[1:])}"
    req = urllib.request.Request(server.url + path, headers={"Authorization": "Bearer " + token})
    try:
        with urllib.request.urlopen(req, timeout=30) as response:
            return response.status, response.read()
    except urllib.error.HTTPError as error:
        return error.code, json.load(error).get("errcode")


def sync(server, token, room, since=None):
    query = {"timeout": 0, "filter": json.dumps({"room": {"rooms": [room], "timeline": {"limit": 20}}})}
    if since is not None:
        query["since"] = since
    result = request(server, "GET", "/sync?" + urllib.parse.urlencode(query), token)
    timeline = result.get("rooms", {}).get("join", {}).get(room, {}).get("timeline", {})
    if timeline.get("limited"):
        raise AssertionError("the room timeline was truncated")
    messages = [event for event in timeline.get("events", []) if event["type"] == "m.room.message"]
    return result["next_batch"], messages


def verify_recovery(server, session, identity, room, cursor, expected, absent=None):
    verify_sessions(server, [session])
    if signing_identity(server) != identity:
        raise AssertionError("the server's signing identity changed")
    token = session["access_token"]
    event_path = f"/rooms/{component(room)}/event/"
    next_cursor, messages = sync(server, token, room, cursor)
    if [event["event_id"] for event in messages] != [file.event_id for file in expected]:
        raise AssertionError("saved sync cursor did not return exactly the acknowledged messages, in order")
    for event, file in zip(messages, expected):
        stored = request(server, "GET", event_path + component(file.event_id), token)
        for received in (event, stored):
            if (received["event_id"], received["sender"], received["type"], received["content"]) != (
                    file.event_id, session["user_id"], "m.room.message", file.content):
                raise AssertionError("message did not match its original event, sender and content")
        if download(server, token, file) != (200, file.payload):
            raise AssertionError("media did not match the originally uploaded bytes")
    if sync(server, token, room, next_cursor)[1]:
        raise AssertionError("a second incremental sync replayed a message")
    if absent is not None:
        status, body = server.req("GET", API + event_path + component(absent.event_id), token=token)
        if (status, body.get("errcode")) != (404, "M_NOT_FOUND"):
            raise AssertionError("restored timeline did not return M_NOT_FOUND for the later event")
        if download(server, token, absent) != (404, "M_NOT_FOUND"):
            raise AssertionError("restored media did not return M_NOT_FOUND for the later upload")


# The device that asks each of them for its messages.
DEVICE_SYNCS = {"/v3/sync": "STORAGE_V3", "/v4/sync": "STORAGE_V4"}


def log_in_device(server, user, device):
    login = request(server, "POST", "/login", None, {
        "type": "m.login.password", "identifier": {"type": "m.id.user", "user": user},
        "password": "pwpwpwpw", "device_id": device})
    return login["access_token"]


def send_to_devices(server, session, devices, mark):
    messages = {session["user_id"]: {DEVICE_SYNCS[way]: {"mark": mark} for way in devices}}
    request(server, "PUT", f"/sendToDevice/m.test.mark/{mark}", session["access_token"], {"messages": messages})


def device_messages(server, way, token, since=None):
    """The marks that a sync of a device brings and its next position, or the error and None."""
    if way == "/v3/sync":
        query = {"timeout": 0, **({"since": since} if since else {})}
        status, body = server.req("GET", API + "/sync?" + urllib.parse.urlencode(query), token=token)
        events, after = body.get("to_device", {}).get("events", []), body.get("next_batch")
    else:
        section = {"enabled": True, **({"since": since} if since else {})}
        status, body = server.req("POST", "/_matrix/client/v4/sync",
                                  {"conn_id": uuid.uuid4().hex, "extensions": {"to_device": section}}, token)
        section = body.get("extensions", {}).get("to_device", {})
        events, after = section.get("messages", []), section.get("next_batch")
    if status != 200:
        return f"{status} {body.get('errcode')}", None
    return [event["content"]["mark"] for event in events], after


def expect_mark(server, devices, positions, mark, when):
    """Each device gets this message and nothing else. Returns the positions after it."""
    after = {}
    for way, token in devices.items():
        got, after[way] = device_messages(server, way, token, positions.get(way))
        if got != [mark]:
            raise AssertionError(f"{way} {when}: {got} instead of the message {mark!r}")
    return after


def numbers(position):
    """How far each stream is in a `/v3/sync` position, the events first."""
    return [int(number) for number in position[1:].split("_")]


def events_after(server, token, room, position):
    """The messages in the room that a client gets that goes on from `position`."""
    return [event["event_id"] for event in sync(server, token, room, position)[1]]


def claim_key(server, session):
    """The IDs of what is given out when a one-time key of the session's device is claimed."""
    user, device = session["user_id"], session["device_id"]
    claimed = request(server, "POST", "/keys/claim", session["access_token"],
                      {"one_time_keys": {user: {device: "signed_curve25519"}}})
    return list(claimed["one_time_keys"].get(user, {}).get(device, {}))


def sliding_sync(server, token, position=None):
    """The next position of a connection, or the error."""
    body = {"conn_id": "upgrade", **({"pos": position} if position else {})}
    status, answer = server.req("POST", "/_matrix/client/v4/sync", body, token)
    return answer["pos"] if status == 200 else f"{status} {answer.get('errcode')}"


def going_back(backend):
    """What docs/deployment.md has for the restored database: the statements, and the files to
    remove from the data directory."""
    text = Path(__file__).resolve().parents[1].joinpath("docs/deployment.md").read_text()
    section = text.partition("\n### Going back to an earlier version\n")[2].partition("\n### ")[0]
    name = {"postgres": "PostgreSQL", "sqlite": "SQLite", "mysql": "MySQL"}[backend]
    statements = re.search(rf"^-- {name}\n(.+?;)\n(?:-- |```$)", section, re.MULTILINE | re.DOTALL)
    files = re.findall(r"`([\w-]+\.json)`", section)
    if statements is None or not files:
        raise AssertionError(f"docs/deployment.md lacks the statements for {name}, or the file to remove, under going back")
    return statements[1], files


def check_versions(db, label, expected):
    installed = db.versions(label)
    if installed != expected:
        raise AssertionError(f"{label} migration journal {installed} differs from binary manifest {expected}")


def run(backend, old, new, old_migrations=None):
    if old == new:
        raise ValueError("supply the separate base and candidate build paths")
    versions = {old: base_manifest(old, backend, old_migrations), new: manifest(new, backend)}
    for label, binary in (("base", old), ("candidate", new)):
        print(f"{backend} {label} sha256={sha256(binary)} migrations={versions[binary]}", flush=True)
    with tempfile.TemporaryDirectory(prefix="asaroton-storage-upgrade-") as temp:
        work = Path(temp)
        source = work / "source-server"
        media_backup = work / "data-backup"
        with storage_fixture(backend, work) as db:
            with running(source, old, db.source_url) as server:
                check_versions(db, "source", versions[old])
                session = register_and_login(server, "upgrade")
                token = session["access_token"]
                identity = signing_identity(server)
                room = request(server, "POST", "/createRoom", token, {"preset": "private_chat"})["room_id"]
                cursor, _ = sync(server, token, room)
                before = send_file(server, token, room, "before.bin", bytes(range(256)) * 67)
                devices = {way: log_in_device(server, session["user_id"], name) for way, name in DEVICE_SYNCS.items()}
                one_time_key = {"key": "k" * 43, "signatures": {session["user_id"]: {f"ed25519:{session['device_id']}": "s" * 86}}}
                request(server, "POST", "/keys/upload", token, {"one_time_keys": {"signed_curve25519:ONLY": one_time_key}})
                at_backup, _ = sync(server, token, room, cursor)

            db_digest = db.snapshot()
            shutil.copytree(source / "data", media_backup)
            saved_files = inventory(media_backup)
            if hashlib.sha256(before.payload).hexdigest() not in saved_files.values():
                raise AssertionError("the offline data backup lacks the original media file")
            print(f"Stopped base writer; database backup sha256={db_digest}, data files={len(saved_files)}")

            with running(source, new, db.source_url) as server:
                check_versions(db, "source", versions[new])
                verify_recovery(server, session, identity, room, cursor, [before])
                # How far the devices are with the candidate, before the event that no backup has:
                # a position behind that is refused as a whole, and the device starts over.
                send_to_devices(server, session, devices, "candidate")
                positions = expect_mark(server, devices, {}, "candidate", "with the candidate")
                after = send_file(server, token, room, "after.bin", b"after the backup\x00\xff" * 47)
                if before.event_id == after.event_id or before.content["url"] == after.content["url"]:
                    raise AssertionError("second write did not create a distinct event and upload")
                verify_recovery(server, session, identity, room, cursor, [before, after])
                for n in range(2):
                    send(server, token, room, f"candidate-{n}")
                # Clients that have had all of it.
                ahead, _ = sync(server, token, room, cursor)
                connection = sliding_sync(server, devices["/v4/sync"])
                if (keys := claim_key(server, session)) != ["signed_curve25519:ONLY"]:
                    raise AssertionError(f"the candidate gave out {keys} for the only one-time key")
            later = numbers(ahead)[0] - numbers(at_backup)[0]
            if not 3 <= later < 100:
                raise AssertionError(f"the candidate's three events took it from {at_backup} to {ahead}")
            print("In-place upgrade retained the session, cursor, signing key and media, and accepted the later file message.")

            for label, binary in (("old", old), ("new", new)):
                restored = work / ("restored-server-" + label)
                url = db.restore(label)
                check_versions(db, label, versions[old])  # Both copies start at the pre-upgrade schema.
                shutil.copytree(media_backup, restored / "data")
                if inventory(restored / "data") != saved_files:
                    raise AssertionError("restored data directory differs from the offline backup")
                with running(restored, binary, url) as server:
                    check_versions(db, label, versions[binary])
                    verify_recovery(server, session, identity, room, cursor, [before], absent=after)
                    # A number from the clock has thirteen digits. The other kind goes on from the backup.
                    reached = positions
                    counts_on = int(device_messages(server, "/v4/sync", devices["/v4/sync"])[1]) < 10**12
                    send_to_devices(server, session, devices, "first")
                    if counts_on:
                        got = {way: device_messages(server, way, token, positions[way])[0] for way, token in devices.items()}
                        if got != {"/v3/sync": [], "/v4/sync": "400 M_INVALID_PARAM"}:
                            raise AssertionError(f"without the statement the {label} binary should miss the message, got {got}")
                    else:
                        reached = expect_mark(server, devices, positions, "first", f"on the {label} restore")
                    if label == "old":
                        # As many events as the candidate wrote: its last number was given out here too.
                        first = [send(server, token, room, f"first-{n}")[1] for n in range(later)]
                        missed = numbers(sync(server, token, room, cursor)[0])[0] < 10**12
                        got = events_after(server, token, room, ahead)
                        if (got != first) is not missed:
                            raise AssertionError(f"without the statements the {label} binary gave {got} of {first}")
                if label == "old":
                    statements, files = going_back(backend)
                    db.change(label, statements)
                    # As when only the database is put back: these are the candidate's.
                    for left in (source / "data").glob("*.json"):
                        shutil.copy2(left, restored / "data")
                    for name in files:
                        (restored / "data" / name).unlink()
                    with running(restored, binary, url) as server:
                        got = sliding_sync(server, devices["/v4/sync"], connection)
                        if got != "400 M_UNKNOWN_POS":
                            raise AssertionError(f"a sliding sync connection of the candidate should start over, got {got}")
                        if keys := claim_key(server, session):
                            raise AssertionError(f"after the statements for going back {keys} is given out a second time")
                        position, _ = sync(server, token, room, ahead)
                        if min(numbers(position)) < 10**12:
                            raise AssertionError(f"the statements leave a stream behind the clock: {position}")
                        second = []
                        for n in range(later):
                            second.append(send(server, token, room, f"second-{n}")[1])
                            got = events_after(server, token, room, ahead)
                            if got != second:
                                raise AssertionError(f"after the statements for going back: {got} instead of {second}")
                        send_to_devices(server, session, devices, "second")
                        expect_mark(server, devices, reached, "second", "after the statements for going back")
                    print("Clients of the candidate missed nothing after the step for going back. Without it: "
                          f"events{' ' if missed else ' not '}missed, messages between devices{' ' if counts_on else ' not '}missed.")
                elif counts_on:
                    raise AssertionError("the candidate goes on from the number in the backup")
                print(f"Fresh {label} restore served the last file message once and excluded the later event and media.")
            if inventory(media_backup) != saved_files:
                raise AssertionError("the offline data backup changed during restore")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--backend", required=True, choices=("postgres", "sqlite", "mysql"))
    parser.add_argument("--old-bin", required=True, type=Path)
    parser.add_argument("--new-bin", required=True, type=Path)
    parser.add_argument("--old-migrations", type=migration_list, metavar="1,2,...",
                        help="cross-check base migration versions against its checkout, including pre-manifest PostgreSQL releases")
    args = parser.parse_args()
    run(args.backend, args.old_bin.resolve(strict=True), args.new_bin.resolve(strict=True), args.old_migrations)
