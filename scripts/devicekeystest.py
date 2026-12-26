#!/usr/bin/env python3
"""The keys of a device belong to that device, and go when it goes (tracker #547, #550).

Bob is on the second server, alice on the first shares a room with him and asks for his keys:

  * he signs out everywhere, changes his password, or an administrator resets it: the devices that
    are signed out are gone for both servers, alice is told, and no one-time keys are left of them;
    for however many devices, his server sends hers one message;
  * keys that were left of a device that is gone are removed at the next start;
  * a one-time key that was given out does not come back with a repeated upload;
  * a device that lost its keys and signs in under the same ID gives out its new one-time keys only,
    with its own signature;
  * a signature on a master key goes with that key.

Needs what scripts/fedlab.py needs. Takes about half a minute.

Usage: scripts/devicekeystest.py
"""
import os, time, urllib.parse

from nacl.signing import SigningKey

from fedlab import b64, base, canonical, check, run_pair, wait_for

KIND = "signed_curve25519"
q = lambda s: urllib.parse.quote(s, safe="")


def run(here, there):
    alice, a = here.register("alice")
    bob, b = there.register("bob")
    root, r = there.register("root")
    password = "pwpwpwpw"

    def call(hs, method, path, body=None, token=None, base="/_matrix/client/v3"):
        st, r = hs.req(method, base + path, body, token)
        assert st == 200, (path, st, r)
        return r

    def login(device=None):
        body = {"type": "m.login.password", "identifier": {"type": "m.id.user", "user": bob}, "password": password}
        got = call(there, "POST", "/login", body | ({"device_id": device} if device else {}))
        return got["access_token"], got["device_id"]

    def keys_of(device):
        return {
            "user_id": bob, "device_id": device, "algorithms": ["m.olm.v1.curve25519-aes-sha2"],
            "keys": {f"{kind}:{device}": b64(os.urandom(32)) for kind in ("ed25519", "curve25519")},
            "signatures": {bob: {f"ed25519:{device}": b64(os.urandom(64))}},
        }

    def once(owner, *names):
        return {f"{KIND}:{n}": {"key": b64(os.urandom(32)), "signatures": {bob: {f"ed25519:{owner}": b64(os.urandom(64))}}} for n in names}

    def upload(token, device, names="AB"):
        body = {"device_keys": keys_of(device), "one_time_keys": once(device, *names)}
        return body, call(there, "POST", "/keys/upload", body, token)["one_time_key_counts"][KIND]

    def new_device():
        token, device = login()
        upload(token, device)
        return token, device

    def devices(hs, token):
        return sorted(call(hs, "POST", "/keys/query", {"device_keys": {bob: []}}, token)["device_keys"].get(bob, {}))

    def claim(device):
        got = call(here, "POST", "/keys/claim", {"one_time_keys": {bob: {device: KIND}}}, a)
        return got["one_time_keys"].get(bob, {}).get(device, {})

    def messages():
        return len([line for line in here.log_lines("asaroton::request") if "/federation/v1/send/" in line])

    def told(since):
        end = time.time() + 8
        while time.time() < end:
            r = call(here, "GET", f"/sync?timeout=2000&since={q(since)}", token=a)
            since = r["next_batch"]
            if bob in r.get("device_lists", {}).get("changed", []):
                return True, since
        return False, since

    def gone(what, left, since, before):
        heard, since = told(since)
        same = wait_for(lambda: devices(here, a) == sorted(left) and devices(there, r) == sorted(left), 5)
        check(heard and same, f"{what}: alice is told, and the devices are gone on both servers ({len(devices(there, r))} and {len(devices(here, a))} left of {len(left)})")
        time.sleep(1)
        check(messages() - before <= 1, f"with one message to her server ({messages() - before})")
        return since

    first = call(there, "GET", "/account/whoami", token=b)["device_id"]
    upload(b, first)
    room = call(here, "POST", "/createRoom", {"preset": "public_chat"}, a)["room_id"]
    for token in (b, r):
        call(there, "POST", f"/join/{q(room)}?server_name={q(here.name)}", {}, token)
    wait_for(lambda: bob in call(here, "GET", f"/rooms/{q(room)}/joined_members", token=a)["joined"], 10)
    extra = [new_device() for _ in range(3)]
    everything = sorted([first] + [device for _, device in extra])
    assert wait_for(lambda: devices(here, a) == everything, 10), (devices(here, a), everything)
    time.sleep(1)
    since = call(here, "GET", "/sync?timeout=0", token=a)["next_batch"]

    before = messages()
    call(there, "POST", "/logout/all", {}, b)
    since = gone("signed out everywhere", [], since, before)
    check(claim(first) == {}, "and nobody can claim a one-time key of them")

    kept, mine = new_device()
    for _ in range(2):
        new_device()
    assert wait_for(lambda: len(devices(here, a)) == 3, 10)
    time.sleep(1)
    since = call(here, "GET", "/sync?timeout=0", token=a)["next_batch"]
    before = messages()
    auth = {"type": "m.login.password", "identifier": {"type": "m.id.user", "user": bob}, "password": password}
    password = "a new password"
    st, got = there.req("POST", "/_matrix/client/v3/account/password", {"new_password": password}, kept)
    call(there, "POST", "/account/password", {"new_password": password, "auth": auth | {"session": got["session"]}}, kept)
    since = gone("the password changed", [mine], since, before)

    # What an earlier version left, or a request that was going on.
    token, late = new_device()
    assert wait_for(lambda: late in devices(here, a), 10)
    since = call(here, "GET", "/sync?timeout=0", token=a)["next_batch"]
    there.stop()
    there.query(f"DELETE FROM {base('devices', there)} WHERE device_id = '{late}'")
    before = messages()
    there.start()
    wait_for(lambda: late not in devices(there, r), 10)
    since = gone("keys without a device, at the next start", [mine], since, before)

    # The answer got lost: once more.
    token, device = login()
    body, count = upload(token, device, "ABC")
    out = claim(device)
    again = call(there, "POST", "/keys/upload", body, token)["one_time_key_counts"][KIND]
    rest = [claim(device), claim(device), claim(device)]
    check((count, again) == (3, 2) and out not in rest and rest[2] == {}, f"a key that was given out does not come back with a repeated upload ({count}, then {again})")

    # The same name, and another device: its client lost what it had.
    token, device = login("BOT")
    upload(token, device, "ABCD")
    old = claim("BOT")
    token, device = login("BOT")
    body, count = upload(token, device, "AB")
    given = [claim("BOT"), claim("BOT"), claim("BOT")]
    mine_now = [{k: v} for k, v in body["one_time_keys"].items()]
    check(count == 2 and old and sorted(map(str, given)) == sorted(map(str, mine_now + [{}])), f"a device that starts anew under its old ID gives out its new keys only ({count} counted)")

    # Some clients send the device's own signature along when they sign it.
    signs = {kind: SigningKey.generate() for kind in ("master", "self_signing", "new")}
    master, signing, new = (b64(bytes(key.verify_key)) for key in signs.values())
    cross = lambda kind, key: {"user_id": bob, "usage": [kind], "keys": {f"ed25519:{key}": key}}
    by = lambda who, key, obj: obj | {"signatures": {bob: {f"ed25519:{key}": b64(signs[who].sign(canonical(obj)).signature)}}}
    call(there, "POST", "/keys/device_signing/upload", {
        "master_key": cross("master", master),
        "self_signing_key": by("master", master, cross("self_signing", signing)),
    }, token)
    signed = body["device_keys"] | {"signatures": {bob: body["device_keys"]["signatures"][bob] | {f"ed25519:{signing}": b64(os.urandom(64))}}}
    failed = call(there, "POST", "/keys/signatures/upload", {bob: {"BOT": signed}}, token).get("failures")
    shown = call(there, "POST", "/keys/query", {"device_keys": {bob: ["BOT"]}}, r)["device_keys"][bob]["BOT"]
    check(not failed and shown["signatures"] == signed["signatures"], f"a device is shown with its owner's signature and its own ({len(shown['signatures'][bob])})")
    token, _ = login("BOT")
    body, _ = upload(token, "BOT", "E")
    shown = call(there, "POST", "/keys/query", {"device_keys": {bob: ["BOT"]}}, r)["device_keys"][bob]["BOT"]
    check(shown["signatures"] == body["device_keys"]["signatures"], "and once its keys are others, with none of what was made on the old ones")

    # The master key signed by a device, and then another master key.
    by_device = {bob: {"ed25519:BOT": b64(os.urandom(64))}}
    call(there, "POST", "/keys/signatures/upload", {bob: {master: cross("master", master) | {"signatures": by_device}}}, token)
    query = lambda: call(there, "POST", "/keys/query", {"device_keys": {bob: []}}, token)["master_keys"][bob]
    assert query().get("signatures") == by_device, query()
    body = {"master_key": cross("master", new), "self_signing_key": by("new", new, cross("self_signing", signing))}
    st, got = there.req("POST", "/_matrix/client/v3/keys/device_signing/upload", body, token)
    if st == 401:
        call(there, "POST", "/keys/device_signing/upload", body | {"auth": auth | {"password": password, "session": got["session"]}}, token)
    shown = query()
    check(new in shown["keys"].values() and not shown.get("signatures"), f"a new master key has none of the signatures on the old one ({shown.get('signatures')})")


if __name__ == "__main__":
    run_pair(run)
