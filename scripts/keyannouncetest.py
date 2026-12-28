#!/usr/bin/env python3
"""A change to a user's keys is stored together with the news of it.

Whoever follows a user hears of new keys, signatures and deleted devices through a row in the
stream of device list changes (syncs) and an EDU in the queue (other servers). A client that sends
the same keys again changes nothing, so news that was lost would never come. On a throwaway server
where writing the row or the EDU fails once, for a user's device keys, cross-signing keys, a
signature on a device, a signature on somebody else's key, a dehydrated device that is replaced or
deleted, and everything that ends sessions and deletes devices (a sign-out, of one or of all;
devices by name; a new password, also from an administrator or with a code by email; a
deactivation):

  * the request fails, and nothing of it is stored: nobody is signed out;
  * the same request again succeeds (the reset with a new code), and then a member of a room with
    the user and another server there hear of it, the server with the keys and the signature, and
    once for all devices that went together;
  * for the reset, a page of the OAuth server, the log says what failed.

Needs what scripts/fedlab.py needs. Takes about a minute.

Usage: scripts/keyannouncetest.py [--keep]
"""
import json, urllib.parse
from pathlib import Path

from fedlab import BACKEND, base, check, create_trigger, drop_trigger, failure, query, run_lab, wait_for
from oauthemailtest import ADDRESS, read_code, submit
from oauthtest import Browser
from roomadminfedtest import admin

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
        lists = r.get("device_lists", {})
        return user in lists.get("changed", []) + lists.get("left", [])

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

    def sign_in(user=alice, password=None):
        st, r = hs.req("POST", f"{API}/login", {"type": "m.login.password", "identifier": {"type": "m.id.user", "user": user},
                                                "password": password or passwords[user]})
        return r if st == 200 else None

    def statuses(sessions):
        return {hs.req("GET", f"{API}/account/whoami", None, s["access_token"])[0] for s in sessions}

    def of_deleted(names):
        return sum(e.get("deleted", False) and e["device_id"] in names for e in edus("m.device_list_update"))

    def goes(what, request, user=alice, tables=("device_list_changes", "federation_outbox"), keeps=False):
        """`request` gives the method, path, body and token of what ends two sessions of `user`, or with
        `keeps` just the second. It is also given a new password."""
        for table in tables:
            both = [sign_in(user) for _ in range(2)]
            for s in both:
                body = json.loads(json.dumps(device_keys("x")).replace(device, s["device_id"]).replace(alice, user))
                assert hs.req("POST", f"{API}/keys/upload", body, s["access_token"])[0] == 200
            # Those from before can go too, and any of them can be the one that is named.
            names = {d["device_id"] for d in hs.req("GET", f"{API}/devices", None, both[0]["access_token"])[1]["devices"]}
            ending = both[1:] if keeps else both
            new = passwords[user] + "w"
            method, path, body, token = request(*both, new)
            if body and "auth" in body:
                st, r = hs.req(method, path, {**body, "auth": None}, token)
                body["auth"] = {"type": "m.login.password", "identifier": {"type": "m.id.user", "user": user},
                                "password": passwords[user], "session": r["session"]}
            since = now(b)
            fail_on(table)
            st, r = hs.req(method, path, body, token)
            drop_trigger("lab_fail", table)
            check(st == 500 and statuses(ending) == {200}, f"{what}: an error in {table} fails it, and nobody is signed out ({st})")
            check(not changed_for(b, since, user) and not sign_in(user, new), f"{what}: nobody is told, and the password is what it was")
            st, r = hs.req(method, path, body, token)
            check(st == 200 and statuses(ending) == {401}, f"{what}: the same request again is taken ({st} {r})")
            check(wait_for(lambda: changed_for(b, since, user), 5), f"{what}: a sync tells of it")
            check(wait_for(lambda: of_deleted(names), 8) and of_deleted(names) == 1, f"{what}: the other server is told once ({of_deleted(names)})")
            if keeps:
                check(statuses(both[:1]) == {200}, f"{what}: the other session stays")
            if "new_password" in (body or {}):
                passwords[user] = new
                check(sign_in(user), f"{what}: the new password is good")

    operator, op = admin(hs)
    passwords, users = {alice: "pwpwpwpw"}, "/_synapse/admin/v2/users"
    goes("a sign-out", lambda one, two, new: ("POST", f"{API}/logout", {}, two["access_token"]), keeps=True)
    goes("a deleted device", lambda one, two, new:
         ("DELETE", f"{API}/devices/{two['device_id']}", {"auth": None}, one["access_token"]), keeps=True)
    goes("two deleted devices", lambda one, two, new:
         ("POST", f"{API}/delete_devices", {"devices": [one["device_id"], two["device_id"]], "auth": None}, one["access_token"]))
    goes("a sign-out everywhere", lambda one, two, new: ("POST", f"{API}/logout/all", {}, one["access_token"]))
    goes("a new password", lambda one, two, new:
         ("POST", f"{API}/account/password", {"new_password": new, "auth": None}, one["access_token"]), keeps=True)
    goes("a device deleted by an administrator", lambda one, two, new:
         ("DELETE", f"{users}/{q(alice)}/devices/{two['device_id']}", None, op), keeps=True)
    goes("two devices deleted by an administrator", lambda one, two, new:
         ("POST", f"{users}/{q(alice)}/delete_devices", {"devices": [one["device_id"], two["device_id"]]}, op))
    goes("a new password from an administrator", lambda one, two, new:
         ("POST", f"/_synapse/admin/v1/reset_password/{q(alice)}", {"new_password": new}, op))
    # An account can be deactivated once.
    for name, table in (("carol", "device_list_changes"), ("dave", "federation_outbox")):
        user, token = hs.register(name)
        passwords[user] = "pwpwpwpw"
        assert hs.req("POST", f"{API}/rooms/{q(room)}/join", {}, token)[0] == 200
        goes("a deactivation", lambda one, two, new: ("POST", f"/_synapse/admin/v1/deactivate/{q(user)}", {}, op), user, (table,))

    hs.stop()
    mail = Path(hs.work, "mail")
    mail.mkdir()
    hs.start('[oauth]\nenabled = true\n[email]\nenabled = true\nfrom = "Lab <matrix@sender.test>"\n'
             f'transport = "directory"\ndirectory = {json.dumps(str(mail))}\n')
    owner = ("user_pk", f"(SELECT id FROM {base('users')} WHERE user_id = '{alice}')") if BACKEND == "mysql" else ("user_id", f"'{alice}'")
    query(f"INSERT INTO {base('user_threepids')} ({owner[0]}, medium, address, validated_at, added_at)"
          f" VALUES ({owner[1]}, 'email', '{ADDRESS}', 0, 0)")
    page = hs.req("GET", "/_matrix/client/v1/auth_metadata")[1]["issuer"] + "recover"

    def reset(password):
        browser, sent = Browser(), set(mail.glob("*.eml"))
        submit(browser, browser.open(page), {"address": ADDRESS}, "request")
        code = read_code(mail, sent, page, "")
        return submit(browser, browser.open(page), {"code": code, "new": password, "new2": password}, "reset")[0]

    for table in ("device_list_changes", "federation_outbox"):
        devices = [sign_in() for _ in range(2)]
        # All that she has go, also the ones from before, and any of them can be the one that is named.
        names = {d["device_id"] for d in hs.req("GET", f"{API}/devices", None, devices[0]["access_token"])[1]["devices"]}
        since, password = now(b), f"another password for {table}"
        told_why = len(hs.log_lines("a request to the OAuth server failed"))
        fail_on(table)
        st = reset(password)
        drop_trigger("lab_fail", table)
        check(st == 503, f"a password reset: an error in {table} fails it ({st})")
        log = hs.log_lines("a request to the OAuth server failed")
        check(len(log) == told_why + 1 and "resetting a password" in log[-1] and "lab" in log[-1] and password not in log[-1],
              f"a password reset: the log says why ({log[-1:]})")
        check(statuses(devices) == {200} and not changed_for(b, since, alice), "a password reset: nobody is signed out, and nobody is told")
        st = reset(password)
        check(st == 200 and statuses(devices) == {401} and sign_in(alice, password), f"a password reset: another code does it ({st})")
        passwords[alice] = password
        check(wait_for(lambda: changed_for(b, since, alice), 5), "a password reset: a sync tells that the devices are gone")
        check(wait_for(lambda: of_deleted(names), 8) and of_deleted(names) == 1, f"a password reset: the other server is told once ({of_deleted(names)})")


if __name__ == "__main__":
    run_lab(["peer"], run)
