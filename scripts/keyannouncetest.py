#!/usr/bin/env python3
"""A change to a user's keys is stored together with the news of it.

Whoever follows a user hears of new keys, signatures and deleted devices through a row in the
stream of device list changes (syncs) and an EDU in the queue (other servers). A client that sends
the same keys again changes nothing, so news that was lost would never come. On a throwaway server
where writing the row or the EDU fails once, for a user's device keys, cross-signing keys, a
signature on a device, a signature on somebody else's key, a dehydrated device that is replaced or
deleted, a password reset by email, and a device that is deleted:

  * the request fails, and nothing of it is stored;
  * the same request again succeeds (the reset with a new code), and then a member of a room with
    the user and another server there hear of it, the server with the keys and the signature;
  * for a device that is deleted the next start of the server does the rest;
  * for the reset, a page of the OAuth server, the log says what failed.

Needs what scripts/fedlab.py needs. Takes about half a minute.

Usage: scripts/keyannouncetest.py [--keep]
"""
import json, urllib.parse
from pathlib import Path

from fedlab import BACKEND, base, check, create_trigger, drop_trigger, failure, query, run_lab, wait_for
from oauthemailtest import ADDRESS, read_code, submit
from oauthtest import Browser

API = "/_matrix/client/v3"
DEHYDRATED = "/_matrix/client/unstable/org.matrix.msc3814.v1/dehydrated_device"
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

    def case(what, path, body, token, user, follower, told=None, method="POST", before_it=None, kept=lambda: None):
        for table in ("device_list_changes",) + (("federation_outbox",) if told else ()):
            if before_it:
                before_it(table)
            heard = lambda: sum(told[1](content, table) for content in edus(told[0]))
            since, before, had = now(follower), heard() if told else 0, kept()
            fail_on(table)
            st, r = hs.req(method, path, body(table), token)
            drop_trigger("lab_fail", table)
            check(st == 500, f"{what}: an error in {table} fails the request ({st})")
            check(not changed_for(follower, since, user) and kept() == had, f"{what}: nothing changed, and nobody is told")
            st, r = hs.req(method, path, body(table), token)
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

    def dehydrated(table):
        name = f"WAITING_{table[0]}"
        keys = {**device_keys(table)["device_keys"], "device_id": name, "keys": {f"ed25519:{name}": B64 + table[0]}}
        return {"device_id": name, "device_data": {"algorithm": "x"}, "device_keys": keys}

    def leave(table):
        st, r = hs.req("PUT", DEHYDRATED, dehydrated(table), a)
        assert st == 200, r

    of_dehydrated = lambda c, table: c["device_id"] == f"WAITING_{table[0]}"
    left = lambda: hs.req("GET", DEHYDRATED, None, a)
    leave("first")
    case("a dehydrated device in the place of another", DEHYDRATED, dehydrated, a, alice, b,
         ("m.device_list_update", lambda c, table: of_dehydrated(c, table) and "keys" in c), "PUT", kept=left)
    check(any(e["device_id"] == "WAITING_d" and e.get("deleted") for e in edus("m.device_list_update")),
          "a dehydrated device in the place of another: the other server is told that that one is gone")
    case("a deleted dehydrated device", DEHYDRATED, lambda table: None, a, alice, b,
         ("m.device_list_update", lambda c, table: of_dehydrated(c, table) and c.get("deleted")), "DELETE", leave, left)

    def sign_in(password):
        return hs.req("POST", f"{API}/login", {"type": "m.login.password", "identifier": {"type": "m.id.user", "user": "alice"}, "password": password})

    st, r = sign_in("pwpwpwpw")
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
    mail = Path(hs.work, "mail")
    mail.mkdir()
    hs.start('[oauth]\nenabled = true\n[email]\nenabled = true\nfrom = "Lab <matrix@sender.test>"\n'
             f'transport = "directory"\ndirectory = {json.dumps(str(mail))}\n')
    check(wait_for(gone, 15), "a deleted device: the other server is told after the next start")
    check(changed_for(b, since, alice), "a deleted device: and so is a sync")

    owner = ("user_pk", f"(SELECT id FROM {base('users')} WHERE user_id = '{alice}')") if BACKEND == "mysql" else ("user_id", f"'{alice}'")
    query(f"INSERT INTO {base('user_threepids')} ({owner[0]}, medium, address, validated_at, added_at)"
          f" VALUES ({owner[1]}, 'email', '{ADDRESS}', 0, 0)")
    page = hs.req("GET", "/_matrix/client/v1/auth_metadata")[1]["issuer"] + "recover"

    def reset(password):
        browser, sent = Browser(), set(mail.glob("*.eml"))
        submit(browser, browser.open(page), {"address": ADDRESS}, "request")
        code = read_code(mail, sent, page, "")
        return submit(browser, browser.open(page), {"code": code, "new": password, "new2": password}, "reset")[0]

    password = "pwpwpwpw"
    for table in ("device_list_changes", "federation_outbox"):
        devices = [sign_in(password)[1] for _ in range(2)]
        # All that she has go, also the ones from before, and any of them can be the one that is named.
        names = {d["device_id"] for d in hs.req("GET", f"{API}/devices", None, devices[0]["access_token"])[1]["devices"]}
        gone = lambda: sum(e.get("deleted", False) and e["device_id"] in names for e in edus("m.device_list_update"))
        signed_in = lambda: {hs.req("GET", f"{API}/account/whoami", None, d["access_token"])[0] for d in devices}
        since, password = now(b), f"another password for {table}"
        told_why = len(hs.log_lines("a request to the OAuth server failed"))
        fail_on(table)
        st = reset(password)
        drop_trigger("lab_fail", table)
        check(st == 503, f"a password reset: an error in {table} fails it ({st})")
        log = hs.log_lines("a request to the OAuth server failed")
        check(len(log) == told_why + 1 and "resetting a password" in log[-1] and "lab" in log[-1] and password not in log[-1],
              f"a password reset: the log says why ({log[-1:]})")
        check(signed_in() == {200} and not changed_for(b, since, alice), "a password reset: nobody is signed out, and nobody is told")
        st = reset(password)
        check(st == 200 and signed_in() == {401} and sign_in(password)[0] == 200, f"a password reset: another code does it ({st})")
        check(wait_for(lambda: changed_for(b, since, alice), 5), "a password reset: a sync tells that the devices are gone")
        check(wait_for(gone, 8) and gone() == 1, f"a password reset: the other server is told once ({gone()})")


if __name__ == "__main__":
    run_lab(["peer"], run)
