#!/usr/bin/env python3
"""A change to a user's keys is stored together with the news of it.

Whoever follows a user hears of new keys, signatures and deleted devices through a row in the
stream of device list changes (syncs) and an EDU in the queue (other servers). A client that sends
the same keys again changes nothing, so news that was lost would never come. On a throwaway server
where writing the row or the EDU fails once, for a user's device keys, cross-signing keys, a
signature on a device, a signature on somebody else's key, and a device that is deleted:

  * the request fails, and nothing of it is stored;
  * the same request again succeeds, and then a member of a room with the user and another server
    there hear of it, the server with the keys and the signature;
  * for a device that is deleted the next start of the server does the rest.

Needs what scripts/fedlab.py needs. Takes about fifteen seconds.

Usage: scripts/keyannouncetest.py [--keep]
"""
import json, urllib.parse

from fedlab import BACKEND, check, create_trigger, drop_trigger, failure, query, run_lab, wait_for

API = "/_matrix/client/v3"
B64 = "A" * 42
q = lambda s: urllib.parse.quote(s, safe="")


def run(hs, peers):
    peer = peers["peer"]
    alice, a = hs.register("alice")
    bob, b = hs.register("bob")
    device = hs.req("GET", f"{API}/account/whoami", None, a)[1]["device_id"]
    st, r = hs.req("POST", f"{API}/createRoom", {"preset": "public_chat", "room_version": "11"}, a)
    room = r["room_id"]
    assert hs.req("POST", f"{API}/rooms/{q(room)}/join", {}, b)[0] == 200
    peer.join(hs.fed, room, "x")
    if BACKEND == "postgres":
        query("CREATE FUNCTION lab_fail() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'lab'; END $$")

    def fail_on(table):
        if BACKEND == "postgres":
            query(f"CREATE TRIGGER lab_fail BEFORE INSERT ON {table} FOR EACH ROW EXECUTE FUNCTION lab_fail()")
        else:
            create_trigger("lab_fail", "BEFORE INSERT", table, "1=1", failure("lab"))

    def edus(kind):
        return [edu["content"] for request in peer.requests() for edu in request["body"].get("edus", []) if edu["edu_type"] == kind]

    def changed_for(token, since, user):
        st, r = hs.req("GET", f"{API}/sync?timeout=0&since={since}", None, token)
        return user in r.get("device_lists", {}).get("changed", [])

    def now(token):
        return hs.req("GET", f"{API}/sync?timeout=0", None, token)[1]["next_batch"]

    def case(what, path, body, token, user, follower, told=None):
        for table in ("device_list_changes",) + (("federation_outbox",) if told else ()):
            heard = lambda: sum(told[1](content, table) for content in edus(told[0]))
            since, before = now(follower), heard() if told else 0
            fail_on(table)
            st, r = hs.req("POST", path, body(table), token)
            drop_trigger("lab_fail", table)
            check(st == 500, f"{what}: an error in {table} fails the request ({st})")
            check(not changed_for(follower, since, user), f"{what}: and nobody is told")
            st, r = hs.req("POST", path, body(table), token)
            check(st == 200 and not r.get("failures"), f"{what}: the same request again is taken ({st} {r})")
            check(wait_for(lambda: changed_for(follower, since, user), 5), f"{what}: a sync tells of it")
            if told:
                check(wait_for(lambda: heard() > before, 8),
                      f"{what}: the other server is told, with all of it")

    def device_keys(table):
        key = B64 + table[0]
        return {"device_keys": {
            "user_id": alice, "device_id": device, "algorithms": ["m.olm.v1.curve25519-aes-sha2"],
            "keys": {f"curve25519:{device}": key, f"ed25519:{device}": key}, "signatures": {alice: {f"ed25519:{device}": "S" * 86}},
        }}

    def signing(user, usage, key):
        return {"user_id": user, "usage": [usage], "keys": {f"ed25519:{key}": key}}

    case("device keys", f"{API}/keys/upload", device_keys, a, alice, b,
         ("m.device_list_update", lambda c, table: c.get("keys", {}).get("keys") == device_keys(table)["device_keys"]["keys"]))
    case("cross-signing keys", f"{API}/keys/device_signing/upload",
         lambda table: {"master_key": signing(alice, "master", B64 + "M")}, a, alice, b,
         ("m.signing_key_update", lambda c, table: c.get("master_key", {}).get("keys") == {f"ed25519:{B64}M": B64 + "M"}))
    st, r = hs.req("POST", f"{API}/keys/device_signing/upload", {"master_key": signing(bob, "master", B64 + "B")}, b)
    assert st == 200, r

    def on_device(table):
        return {alice: {device: {"signatures": {alice: {f"ed25519:{B64}M": table[0] * 86}}}}}

    case("a signature on a device", f"{API}/keys/signatures/upload", on_device, a, alice, b,
         ("m.device_list_update", lambda c, table: c.get("keys", {}).get("signatures", {}).get(alice, {}).get(f"ed25519:{B64}M") == table[0] * 86))
    case("a signature on another user's key", f"{API}/keys/signatures/upload",
         lambda table: {bob: {B64 + "B": {"signatures": {alice: {f"ed25519:{B64}M": "T" * 86}}}}}, a, bob, a)

    st, r = hs.req("POST", f"{API}/login", {"type": "m.login.password", "identifier": {"type": "m.id.user", "user": "alice"}, "password": "pwpwpwpw"})
    second, c = r["device_id"], r["access_token"]
    body = json.loads(json.dumps(device_keys("x")).replace(device, second))
    assert hs.req("POST", f"{API}/keys/upload", body, c)[0] == 200
    fail_on("device_list_changes")
    st, r = hs.req("POST", f"{API}/logout", {}, c)
    drop_trigger("lab_fail", "device_list_changes")
    gone = lambda: any(e["device_id"] == second and e.get("deleted") for e in edus("m.device_list_update"))
    check(not gone(), f"a deleted device: when that fails nobody is told ({st})")
    since = now(b)
    hs.stop()
    hs.start()
    check(wait_for(gone, 15), "a deleted device: the other server is told after the next start")
    check(changed_for(b, since, alice), "a deleted device: and so is a sync")


if __name__ == "__main__":
    run_lab(["peer"], run)
