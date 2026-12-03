#!/usr/bin/env python3
"""A server ACL with a pattern of many stars costs no time.

Server ACL globs were matched by a recursive matcher that tried every way of splitting a
server name between the stars: a deny pattern of k stars followed by a character that never
matches cost about C(n+k, k) steps against a name of n characters. One m.room.server_acl event
could stall the server, because the ACL is checked for every server an event goes to and for
every event and EDU that comes in (tracker #143, after Synapse's GHSA-5chr). On a throwaway
server, in a room with a member on a mock server (named 127.0.0.1:PORT, so its host is
127.0.0.1):

  * an ACL denying "*" x 60 + "#" is set at once (it goes out to the mock server, so the ACL is
    checked for it);
  * a message after it reaches the mock server at once;
  * a typing notice from the mock server is taken at once;
  * the ACL still works: denying "127.0.0.?" shuts the mock server out.

Needs what scripts/fedlab.py needs. Takes about ten seconds; without the fix, minutes.

Usage: scripts/aclglobtest.py [--keep]     (--keep leaves the work directory and database)
"""
import threading, time, urllib.parse

from fedlab import check, run_lab, wait_for

q = urllib.parse.quote


def main():
    run_lab(["remote"], run)


def run(hs, peers):
    remote = peers["remote"]
    alice, a = hs.register("alice")
    st, r = hs.req("POST", "/_matrix/client/v3/createRoom", {"preset": "public_chat", "room_version": "11"}, a)
    assert st == 200, r
    room = r["room_id"]
    bob = remote.join(hs.fed, room, "bob")

    def req(method, path, body, timeout_after=10):
        """hs.req, but a request the server does not answer within `timeout_after` seconds is
        reported as such instead of ending the script."""
        result = []
        thread = threading.Thread(target=lambda: result.append(hs.req(method, path, body, a)), daemon=True)
        thread.start()
        thread.join(timeout_after)
        return result[0] if result else ("no answer", {})

    def acl(deny):
        started = time.time()
        st, r = req("PUT", f"/_matrix/client/v3/rooms/{q(room)}/state/m.room.server_acl/", {"allow": ["*"], "deny": deny, "allow_ip_literals": True})
        return st, r, time.time() - started

    def typing_from_remote():
        txn = {"origin": remote.name, "origin_server_ts": int(time.time() * 1000), "pdus": [],
               "edus": [{"edu_type": "m.typing", "content": {"room_id": room, "user_id": bob, "typing": True}}]}
        started = time.time()
        st, r = remote.fed(hs.fed, "PUT", f"/_matrix/federation/v1/send/{time.time_ns()}", txn)
        return st, time.time() - started

    def typing_seen():
        st, r = hs.req("GET", "/_matrix/client/v3/sync?timeout=0", None, a)
        joined = r.get("rooms", {}).get("join", {}).get(room, {})
        return any(bob in e.get("content", {}).get("user_ids", []) for e in joined.get("ephemeral", {}).get("events", []))

    st, r, took = acl(["*" * 60 + "#"])
    check(st == 200 and took < 3, f"an ACL denying sixty stars and a # is set at once ({st}, {took:.1f} s)")

    since = len(remote.requests())
    started = time.time()
    st, r = req("PUT", f"/_matrix/client/v3/rooms/{q(room)}/send/m.room.message/m1", {"msgtype": "m.text", "body": "after the ACL"})
    arrived = st == 200 and wait_for(lambda: any(b"after the ACL" in x["raw"] for x in remote.requests(since)), 5, 0.1)
    check(arrived, f"a message after it reaches the mock server at once ({st}, {time.time() - started:.1f} s)")
    if st != 200:
        return

    st, took = typing_from_remote()
    check(st == 200 and took < 3 and wait_for(typing_seen, 3, 0.2), f"a typing notice from the mock server is taken at once ({st}, {took:.1f} s)")

    st, r, took = acl(["127.0.0.?"])
    assert st == 200, r
    since = len(remote.requests())
    st, r = req("PUT", f"/_matrix/client/v3/rooms/{q(room)}/send/m.room.message/m2", {"msgtype": "m.text", "body": "after the deny"})
    assert st == 200, r
    time.sleep(2)
    check(not any(b"after the deny" in x["raw"] for x in remote.requests(since)), "the ACL still works: denying 127.0.0.? shuts the mock server out")
    check(hs.proc.poll() is None, "the server is still running")


if __name__ == "__main__":
    main()
