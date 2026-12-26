#!/usr/bin/env python3
"""What a user stores is about their own room, thread, key or phone.

On a throwaway server with a mock homeserver:

  * a receipt is for an event of the room, and for the main timeline or a thread that the room
    has; from a client another one is refused, from another server it is left out;
  * a signature on somebody's key is by a device or a cross-signing key of whoever uploads it;
  * whether a room is in the directory is up to those who may set its main address;
  * a phone that somebody else logs in on gets no more pushes for the one before, unless the app
    says that it has several accounts.

Needs what scripts/fedlab.py needs. Takes about five seconds.

Usage: scripts/ownplacetest.py
"""
import time, urllib.parse

from fedlab import b64, check, query, run_lab, wait_for

API = "/_matrix/client/v3"


def q(text):
    return urllib.parse.quote(text, safe="")


def run(hs, peers):
    remote = peers["remote"]
    alice, a = hs.register("alice")
    bob, b = hs.register("bob")
    count = iter(range(1000))

    def call(method, path, body, token, status=200):
        st, r = hs.req(method, API + path, body, token)
        assert st == status, (method, path, st, r)
        return r

    def create(token, **more):
        return call("POST", "/createRoom", {"preset": "public_chat", "room_version": "11", **more}, token)["room_id"]

    def say(room, token, **more):
        return call("PUT", f"/rooms/{q(room)}/send/m.room.message/{next(count)}", {"msgtype": "m.text", "body": "hello", **more}, token)["event_id"]

    room, other = create(a), create(a)
    root, elsewhere = say(room, a), say(other, a)
    answer = say(room, a, **{"m.relates_to": {"rel_type": "m.thread", "event_id": root}})
    call("POST", f"/join/{q(room)}", {}, b)

    print("-- receipts")
    made_up = "$" + "A" * 43
    for what, event_id, thread, status in (
            ("for an event of another room", elsewhere, None, 400), ("in a thread that nobody made", answer, made_up, 400),
            ("in the thread of a message without replies", answer, answer, 400), ("in the thread of another room", answer, elsewhere, 400),
            ("in the thread it is in", answer, root, 200), ("in the main timeline", root, "main", 200), ("without a thread", root, None, 200)):
        st, r = hs.req("POST", f"{API}/rooms/{q(room)}/receipt/m.read/{q(event_id)}", {"thread_id": thread} if thread else {}, b)
        check(st == status, f"a receipt {what}: {st} {r.get('errcode', '')}")
    st, r = hs.req("POST", f"{API}/rooms/{q(room)}/read_markers", {"m.read": elsewhere, "m.fully_read": root}, b)
    check(st == 400, f"a read marker for an event of another room: {st}")
    check(call("GET", f"/user/{q(bob)}/rooms/{q(room)}/account_data/m.fully_read", None, b, 404) is not None, "and nothing of it is kept")

    # Bob is told of a message in such a thread all the same, and has to be able to read it.
    def unread():
        joined = call("GET", f"/sync?filter={q('{"room":{"timeline":{"unread_thread_notifications":true}}}')}", None, b)["rooms"]["join"][room]
        return {thread: n["notification_count"] for thread, n in joined.get("unread_thread_notifications", {}).items()}

    for what, thread in (("of another room", elsewhere), ("that does not exist", made_up)):
        stray = say(room, a, **{"m.relates_to": {"rel_type": "m.thread", "event_id": thread}})
        was = unread().get(thread)
        call("POST", f"/rooms/{q(room)}/receipt/m.read/{q(stray)}", {"thread_id": thread}, b)
        check(was == 1 and not unread().get(thread), f"a message in a thread {what} counts as unread there, and can be read ({was}, {unread()})")

    mallory = remote.join(hs.fed, room, "mallory")

    def kept():
        return sorted((thread or "", event) for thread, event in query(f"SELECT thread_id, event_id FROM receipts WHERE user_id = '{mallory}'"))

    def remote_receipt(event_id, thread):
        st, r = remote.fed(hs.fed, "PUT", f"/_matrix/federation/v1/send/{time.time_ns()}", {
            "origin": remote.name, "origin_server_ts": int(time.time() * 1000), "pdus": [], "edus": [{"edu_type": "m.receipt", "content": {
                room: {"m.read": {mallory: {"event_ids": [event_id], "data": {"ts": 1, **({"thread_id": thread} if thread else {})}}}}}}]})
        assert st == 200, (st, r)

    for n in range(5):
        remote_receipt(answer, "$" + str(n) * 43)
    remote_receipt(elsewhere, None)
    remote_receipt(answer, root)
    check(wait_for(lambda: kept() == [(root, answer)], 5), f"of another server's receipts only the one in a real thread is kept ({len(kept())})")

    print("-- signatures")
    device = {u: call("GET", "/account/whoami", None, t)["device_id"] for u, t in ((alice, a), (bob, b))}
    keys = {"user_id": alice, "device_id": device[alice], "algorithms": ["m.olm.v1.curve25519-aes-sha2"],
            "keys": {f"ed25519:{device[alice]}": b64(b"e" * 32), f"curve25519:{device[alice]}": b64(b"c" * 32)}, "signatures": {alice: {f"ed25519:{device[alice]}": b64(b"s" * 64)}}}
    st, r = hs.req("POST", f"{API}/keys/upload", {"device_keys": keys}, a)
    print(f"     alice uploads her device's keys: {st} {r.get('error', '')}")

    def sign(key_ids, signature=b64(b"s" * 64)):
        r = call("POST", "/keys/signatures/upload", {alice: {device[alice]: {**keys, "signatures": {bob: dict.fromkeys(key_ids, signature)}}}}, b)
        return bool(r.get("failures")), sorted(row[0] for row in query(f"SELECT signing_key_id FROM key_signatures WHERE target_user_id = '{alice}' AND signing_user_id = '{bob}'"))

    own = f"ed25519:{device[bob]}"
    check(sign([f"ed25519:made-up-{n}" for n in range(50)]) == (True, []), "a signature by keys that the signer does not have is refused")
    check(sign([own], "x" * 5000) == (True, []), "and one that is no signature")
    check(sign([own, "ed25519:made-up"]) == (False, [own]), "one by the signer's own device is kept, and nothing beside it")

    def announced():
        return len(query(f"SELECT stream_id FROM device_list_changes WHERE user_id = '{alice}'"))

    told = announced()
    sign([own])
    check(announced() == told, "the same signature once more is no news")
    sign([own], b64(b"t" * 64))
    check(announced() == told + 1, "another one is")

    print("-- the directory")
    for what, token, status in (("a member without power", b, 403), ("the owner", a, 200)):
        st, r = hs.req("PUT", f"{API}/directory/list/room/{q(room)}", {"visibility": "public"}, token)
        now = call("GET", f"/directory/list/room/{q(room)}", None, token)["visibility"]
        check(st == status and now == ("public" if status == 200 else "private"), f"{what} puts the room in the directory: {st}, now {now}")

    print("-- pushers")

    def push(token, **more):
        call("POST", "/pushers/set", {"kind": "http", "app_id": "test.app", "pushkey": "the-phone", "lang": "en", "app_display_name": "Test",
                                      "device_display_name": "Phone", "data": {"url": "http://127.0.0.1:9/_matrix/push/v1/notify"}, **more}, token)
        return [len(call("GET", "/pushers", None, t)["pushers"]) for t in (a, b)]

    check(push(a) == [1, 0], "alice has a pusher for a phone")
    check(push(b, append=True) == [1, 1], "an app with several accounts keeps both")
    check(push(b) == [0, 1], "after somebody else logged in on it, hers is gone")
    check(hs.proc.poll() is None, "the server is still running")


if __name__ == "__main__":
    run_lab(["remote"], run)
