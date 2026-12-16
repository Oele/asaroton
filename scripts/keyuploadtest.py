#!/usr/bin/env python3
"""Regression test: a new device is announced only once its one-time keys can be claimed.

    scripts/keyuploadtest.py [URL] [ROUNDS]     (a server with open registration; without URL it starts its own)

Carol and Dave share a room. Each round Dave signs in on a new device and uploads its device
keys together with 50 one-time keys in a single request, while Carol waits in /sync. The
moment Carol hears of the device (`device_lists.changed`, then `/keys/query` shows it) she
claims a one-time key for it, as a client that is about to send a message does. The claim
must return exactly one of the 50 uploaded one-time keys. A fallback key could otherwise
hide a device announcement that arrived too early.
"""
import base64, json, os, secrets, sys, time, urllib.error, urllib.parse, urllib.request
from concurrent.futures import ThreadPoolExecutor

from fedlab import serve_url

DEFAULT_ROUNDS = 25


def call(method, path, body=None, token=None, timeout=40):
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    req = urllib.request.Request(HS + path, data=None if body is None else json.dumps(body).encode(), method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return json.load(r)
    except urllib.error.HTTPError as e:
        sys.exit(f"{method} {path}: {e.code} {e.read().decode()[:300]}")


def b64():
    return base64.b64encode(os.urandom(32)).decode().rstrip("=")


def register(name):
    password = secrets.token_urlsafe(16)
    r = call("POST", "/_matrix/client/v3/register", {"username": f"{name}{secrets.token_hex(4)}", "password": password, "auth": {"type": "m.login.dummy"}})
    return r["user_id"], r["access_token"], password


def main(rounds=DEFAULT_ROUNDS):
    if rounds < 1:
        sys.exit("expected at least one round")
    carol, carol_token, _ = register("carol")
    dave, dave_token, dave_password = register("dave")
    room = call("POST", "/_matrix/client/v3/createRoom", {"preset": "public_chat"}, carol_token)["room_id"]
    call("POST", f"/_matrix/client/v3/rooms/{urllib.parse.quote(room)}/join", {}, dave_token)
    since = call("GET", "/_matrix/client/v3/sync?timeout=0", None, carol_token)["next_batch"]

    empty, slowest = 0, 0.0
    for n in range(rounds):
        login = call("POST", "/_matrix/client/v3/login", {"type": "m.login.password", "identifier": {"type": "m.id.user", "user": dave}, "password": dave_password})
        device, token = login["device_id"], login["access_token"]
        # Let whatever the login itself announces pass.
        since = call("GET", f"/_matrix/client/v3/sync?timeout=0&since={since}", None, carol_token)["next_batch"]

        def watch(since, device):
            deadline = time.monotonic() + 20
            while time.monotonic() < deadline:
                r = call("GET", f"/_matrix/client/v3/sync?timeout=5000&since={since}", None, carol_token)
                since = r["next_batch"]
                if dave not in r.get("device_lists", {}).get("changed", []):
                    continue
                seen = call("POST", "/_matrix/client/v3/keys/query", {"device_keys": {dave: []}}, carol_token)
                if device not in seen.get("device_keys", {}).get(dave, {}):
                    continue
                heard = time.monotonic()
                claimed = call("POST", "/_matrix/client/v3/keys/claim", {"one_time_keys": {dave: {device: "signed_curve25519"}}}, carol_token)
                return since, heard, claimed.get("one_time_keys", {}).get(dave, {}).get(device, {})
            sys.exit(f"round {n + 1}: Carol never heard of the new device")

        signature = {dave: {f"ed25519:{device}": b64() + b64()}}
        upload = {
            "device_keys": {
                "user_id": dave,
                "device_id": device,
                "algorithms": ["m.olm.v1.curve25519-aes-sha2", "m.megolm.v1.aes-sha2"],
                "keys": {f"curve25519:{device}": b64(), f"ed25519:{device}": b64()},
                "signatures": signature,
            },
            "one_time_keys": {f"signed_curve25519:{secrets.token_hex(3)}{i:02d}": {"key": b64(), "signatures": signature} for i in range(50)},
            "fallback_keys": {f"signed_curve25519:fb{secrets.token_hex(3)}": {"key": b64(), "fallback": True, "signatures": signature}},
        }
        with ThreadPoolExecutor(max_workers=1) as pool:
            watcher = pool.submit(watch, since, device)
            time.sleep(0.2)  # Carol is waiting in /sync now
            started = time.monotonic()
            counts = call("POST", "/_matrix/client/v3/keys/upload", upload, token)
            took = time.monotonic() - started
            since, heard, keys = watcher.result(timeout=25)
        slowest = max(slowest, took)
        if not keys:
            empty += 1
            print(f"round {n + 1}: /keys/claim came back empty {(heard - started) * 1000:.0f} ms into an upload that took {took * 1000:.0f} ms")
        elif not isinstance(keys, dict) or len(keys) != 1 or not keys.items() <= upload["one_time_keys"].items():
            sys.exit(f"round {n + 1}: expected exactly one uploaded one-time key from /keys/claim")
        if counts.get("one_time_key_counts", {}).get("signed_curve25519") != 50:
            sys.exit(f"round {n + 1}: unexpected key counts {counts}")

    print(f"{rounds} rounds, slowest upload {slowest * 1000:.0f} ms, empty claims: {empty}")
    if empty:
        print("FAIL: a device was announced before its one-time keys could be claimed")
    sys.exit(1 if empty else 0)


if __name__ == "__main__":
    HS = serve_url()  # the URL given, or a throwaway server of its own
    main(int(sys.argv[2]) if len(sys.argv) > 2 else DEFAULT_ROUNDS)
