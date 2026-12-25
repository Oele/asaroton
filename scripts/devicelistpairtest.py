#!/usr/bin/env python3
"""Device lists between two Asaroton servers: what the one sends is what the other needs.

Bob is on the second server, alice on the first asks for his keys. Whatever he does to his
devices, she is told and gets what his own server has, for hardly any requests to his server:
a new device, a new name, a master key, a logout, changes while alice's server is down, and
changes between leaving and coming back. His server is set to share the names of devices.

Needs what scripts/fedlab.py needs. Takes about half a minute.

Usage: scripts/devicelistpairtest.py
"""
import os, time, urllib.parse

from fedlab import b64, check, run_pair, wait_for

q = lambda s: urllib.parse.quote(s, safe="")


def run(here, there):
    alice, a = here.register("alice")
    bob, b = there.register("bob")

    def call(hs, method, path, body=None, token=None):
        st, r = hs.req(method, f"/_matrix/client/v3{path}", body, token)
        assert st == 200, (path, st, r)
        return r

    def upload(token):
        me = call(there, "GET", "/account/whoami", token=token)["device_id"]
        keys = {
            "user_id": bob, "device_id": me, "algorithms": ["m.olm.v1.curve25519-aes-sha2"],
            "keys": {f"{kind}:{me}": b64(os.urandom(32)) for kind in ("ed25519", "curve25519")},
            "signatures": {bob: {f"ed25519:{me}": b64(os.urandom(64))}},
        }
        call(there, "POST", "/keys/upload", {"device_keys": keys}, token)
        return me

    def login():
        return call(there, "POST", "/login", {"type": "m.login.password", "identifier": {"type": "m.id.user", "user": bob}, "password": "pwpwpwpw"})["access_token"]

    def ask(hs, token):
        r = call(hs, "POST", "/keys/query", {"device_keys": {bob: []}}, token)
        return {k: r.get(k, {}).get(bob) for k in ("device_keys", "master_keys", "self_signing_keys")}

    def requests():
        return len([line for line in there.log_lines("asaroton::request") if "/user/devices/" in line or "/user/keys/query" in line])

    def told(since, wait=8):
        end = time.time() + wait
        while True:
            left = max(0, end - time.time())
            r = call(here, "GET", f"/sync?timeout={int(left * 1000)}&since={q(since)}", token=a)
            since = r["next_batch"]
            if bob in r.get("device_lists", {}).get("changed", []) or left == 0:
                return left > 0, since

    def follows(what, since):
        got, since = told(since)
        theirs = ask(there, b)
        same = wait_for(lambda: ask(here, a) == theirs, 5)
        check(got and same, f"{what}: alice is told, and gets what bob's own server has ({sorted(theirs['device_keys'])})")
        return since

    phone = upload(b)
    room = call(here, "POST", "/createRoom", {"preset": "public_chat"}, a)["room_id"]
    call(there, "POST", f"/join/{q(room)}?server_name={q(here.name)}", {}, b)
    wait_for(lambda: bob in call(here, "GET", f"/rooms/{q(room)}/joined_members", token=a)["joined"], 10)
    # Whatever his server says of his devices when he joins.
    time.sleep(2)
    since = call(here, "GET", "/sync?timeout=0", token=a)["next_batch"]
    check(ask(here, a) == ask(there, b), "alice gets bob's device")
    since = told(since, 1)[1]
    first = requests()

    second = login()
    laptop = upload(second)
    since = follows("a new device", since)
    call(there, "PUT", f"/devices/{laptop}", {"display_name": "Laptop"}, second)
    since = follows("a new name", since)
    key = b64(os.urandom(32))
    call(there, "POST", "/keys/device_signing/upload", {"master_key": {"user_id": bob, "usage": ["master"], "keys": {f"ed25519:{key}": key}}}, b)
    since = follows("a master key", since)
    call(there, "POST", "/logout", {}, second)
    since = follows("a device that is gone", since)
    extra = requests() - first
    check(extra <= 1, f"at most the new master key made alice's server ask ({extra} requests)")

    before = requests()
    for _ in range(5):
        assert ask(here, a)["device_keys"]
    check(requests() == before, "asking again makes no requests")

    here.stop()
    third = login()
    tablet = upload(third)
    here.start()
    check(tablet in ask(here, a)["device_keys"], "a device from while alice's server was down is there at once")

    call(there, "POST", f"/rooms/{q(room)}/leave", {}, b)
    wait_for(lambda: bob not in call(here, "GET", f"/rooms/{q(room)}/joined_members", token=a)["joined"], 10)
    call(there, "POST", "/logout", {}, third)
    call(there, "POST", f"/join/{q(room)}?server_name={q(here.name)}", {}, b)
    wait_for(lambda: bob in call(here, "GET", f"/rooms/{q(room)}/joined_members", token=a)["joined"], 10)
    check(sorted(ask(here, a)["device_keys"]) == [phone], "a device that went while no room was shared is gone")


def configure(_here, there):
    there.federation_extra = "share_device_names = true"


if __name__ == "__main__":
    run_pair(run, configure=configure)
