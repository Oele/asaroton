#!/usr/bin/env python3
"""To-device messages are kept only for devices that exist, and go with their device.

A to-device message is deleted when its device syncs past it. One for a device that does not
exist, or no longer does, was never fetched and so kept forever: any server, or a local user,
could grow the table without bound (tracker #138). On a throwaway server, with a mock server
that sends to its users:

  * a local user's message to a named device of bob's that does not exist is not kept, the one
    to his real device is, and a message to all his devices (`*`) reaches each of them;
  * the same for a message from another server (`m.direct_to_device`);
  * a device that is signed out takes its waiting messages with it;
  * bob's device gets what was meant for it, in order.
  * retrying a remote message that matched no devices cannot reach a later login.

Needs what scripts/fedlab.py needs. Takes about ten seconds.

Usage: scripts/todevicekepttest.py [--keep]     (--keep leaves the work directory and database)
"""
import time, urllib.parse, uuid

from fedlab import check, query, run_lab, sql_json

q = urllib.parse.quote


def main():
    run_lab(["remote"], run)


def run(hs, peers):
    remote = peers["remote"]
    alice, a = hs.register("alice")
    bob, b1 = hs.register("bob")
    st, r = hs.req("GET", "/_matrix/client/v3/account/whoami", None, b1)
    assert st == 200, r
    dev1 = r["device_id"]
    st, r = hs.req("POST", "/_matrix/client/v3/login", {"type": "m.login.password", "identifier": {"type": "m.id.user", "user": "bob"}, "password": "pwpwpwpw"})
    assert st == 200, r
    b2, dev2 = r["access_token"], r["device_id"]

    def waiting():
        """The messages kept for bob, as (device, marker), oldest first."""
        rows = query(f"SELECT device_id, {sql_json('content', 'marker')} FROM to_device_messages WHERE user_id = '{bob}' ORDER BY stream_id")
        return [tuple(r) for r in rows]

    def send(messages):
        st, r = hs.req("PUT", f"/_matrix/client/v3/sendToDevice/m.test.marker/{uuid.uuid4().hex}", {"messages": {bob: messages}}, a)
        assert st == 200, r

    send({dev1: {"marker": "local-1"}, "NOSUCHDEVICE": {"marker": "local-ghost"}})
    check(waiting() == [(dev1, "local-1")], f"a local message to a device that does not exist is not kept, to a real one it is ({waiting()})")
    send({"*": {"marker": "local-all"}})
    check(sorted(d for d, m in waiting() if m == "local-all") == sorted([dev1, dev2]), f"a message to all devices reaches each of them ({waiting()})")

    def receive(message_id, messages):
        edu = {"edu_type": "m.direct_to_device", "content": {
            "sender": f"@carol:{remote.name}", "type": "m.test.marker", "message_id": message_id,
            "messages": {bob: messages},
        }}
        # A fresh transaction each time exercises deduplication by the EDU's message ID.
        st, r = remote.fed(hs.fed, "PUT", f"/_matrix/federation/v1/send/{uuid.uuid4().hex}", {
            "origin": remote.name, "origin_server_ts": int(time.time() * 1000), "pdus": [], "edus": [edu],
        })
        assert st == 200, (st, r)

    receive(uuid.uuid4().hex, {dev1: {"marker": "remote-1"}, "GHOSTDEVICE": {"marker": "remote-ghost"}})
    markers = [m for _, m in waiting()]
    check("remote-1" in markers and "remote-ghost" not in markers, f"from another server too: kept for the real device only ({waiting()})")

    # Device 2 is signed out with a message waiting.
    check(any(d == dev2 for d, _ in waiting()), "device 2 has a message waiting")
    st, r = hs.req("POST", "/_matrix/client/v3/logout", {}, b2)
    assert st == 200, r
    check(not any(d == dev2 for d, _ in waiting()), f"signed out, its waiting messages go with it ({waiting()})")

    st, r = hs.req("GET", "/_matrix/client/v3/sync?timeout=0", None, b1)
    assert st == 200, r
    got = [e["content"].get("marker") for e in r.get("to_device", {}).get("events", [])]
    check(got == ["local-1", "local-all", "remote-1"], f"bob's device gets what was meant for it, in order ({got})")

    # First target the signed-out device, then all devices after the last logout.
    named = (uuid.uuid4().hex, {dev2: {"marker": "old-named"}})
    wildcard = (uuid.uuid4().hex, {"*": {"marker": "old-all"}})
    receive(*named)
    st, r = hs.req("POST", "/_matrix/client/v3/logout", {}, b1)
    assert st == 200, r
    receive(*wildcard)
    check(waiting() == [], "neither remote message left a waiting copy")

    st, r = hs.req("POST", "/_matrix/client/v3/login", {
        "type": "m.login.password", "identifier": {"type": "m.id.user", "user": "bob"},
        "password": "pwpwpwpw", "device_id": dev2,
    })
    assert st == 200 and r["device_id"] == dev2
    receive(*named)
    receive(*wildcard)
    check(waiting() == [], f"retries leave the new login alone ({waiting()})")
    receive(uuid.uuid4().hex, {dev2: {"marker": "fresh-named"}})
    receive(uuid.uuid4().hex, {"*": {"marker": "fresh-all"}})
    check(waiting() == [(dev2, "fresh-named"), (dev2, "fresh-all")],
          f"both fresh messages reach the new login once ({waiting()})")


if __name__ == "__main__":
    main()
