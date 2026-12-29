#!/usr/bin/env python3
"""A device gets every message that is sent to it after the server's database was put back from a
copy, though the device was further than the copy.

Asaroton numbers the messages between devices, and a device says with each sync up to which number
it has them; those are then deleted. A copy that is put back is behind the devices that synced since
it was made. On a throwaway server, with one device each on `/v3/sync`, on the unstable sliding sync
and on `/v4/sync`:

  * the numbering is put back to where it was some messages ago while the server is stopped. Of what
    is sent after the start each device gets everything, once, with the position from before it;
  * so also when more is sent than there was between the copy and that position;
  * without that, each start goes on with higher numbers, and what waited over it still comes.

Needs what scripts/fedlab.py needs. Takes about twenty seconds.

Usage: scripts/todevicerestoretest.py [--keep]     (--keep leaves the work directory and database)
"""
import uuid

from fedlab import BACKEND, base, changed, check, query, run_lab

V4 = "/_matrix/client/v4/sync"
UNSTABLE = "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync"


def numbered():
    """The number that the last message was given."""
    table = "SELECT last_value FROM to_device_seq" if BACKEND == "postgres" else f"SELECT position FROM {base('sync_stream_positions')} WHERE name = 'to_device'"
    return int(query(table)[0][0])


def put_back(number):
    if BACKEND == "postgres":
        query(f"SELECT setval('to_device_seq', {number})")
    else:
        changed(f"UPDATE {base('sync_stream_positions')} SET position = {number} WHERE name = 'to_device'")


def run(hs, peers):
    alice, _ = hs.register("alice")
    _, b = hs.register("bob")

    def login():
        st, r = hs.req("POST", "/_matrix/client/v3/login", {"type": "m.login.password", "identifier": {"type": "m.id.user", "user": "alice"}, "password": "pwpwpwpw"})
        assert st == 200, r
        return r["access_token"], r["device_id"]

    devices = {way: login() for way in ("/v3/sync", "the unstable endpoint", "/v4/sync")}
    since = {}

    def send(marks):
        for mark in marks:
            messages = {alice: {device: {"mark": mark} for _, device in devices.values()}}
            st, r = hs.req("PUT", f"/_matrix/client/v3/sendToDevice/m.test.mark/{uuid.uuid4().hex}", {"messages": messages}, b)
            assert st == 200, r

    def ask(way):
        """One sync of the device, as a client that starts over but keeps how far it has its messages:
        the marks that come. On an error that, and its position stays."""
        token = devices[way][0]
        at = since.get(way)
        if way == "/v3/sync":
            st, r = hs.req("GET", "/_matrix/client/v3/sync?timeout=0" + (f"&since={at}" if at else ""), None, token)
            events, after = r.get("to_device", {}).get("events", []), r.get("next_batch")
        else:
            section = {"enabled": True, **({"since": at} if at else {})}
            st, r = hs.req("POST", V4 if way == "/v4/sync" else UNSTABLE, {"conn_id": uuid.uuid4().hex, "extensions": {"to_device": section}}, token)
            section = r.get("extensions", {}).get("to_device", {})
            events, after = section.get("messages", section.get("events", [])), section.get("next_batch")
        if st != 200:
            return f"{st} {r.get('errcode')}"
        since[way] = after
        return [event["content"]["mark"] for event in events]

    def all_get(marks, when):
        for way in devices:
            got = ask(way)
            check(got == marks, f"{way}: {when} ({got})")
            check(ask(way) == [], f"{way}: and nothing twice")

    send(range(3))
    all_get([0, 1, 2], "three messages come")
    for more in (3, 60):
        copied = numbered()
        send(range(100, 120))
        all_get(list(range(100, 120)), "what was sent after the copy was made")
        hs.stop()
        put_back(copied)
        hs.start()
        send(range(more))
        all_get(list(range(more)), f"the {more} messages sent after the copy was put back")

    send(["waits"])
    before = numbered()
    hs.stop()
    hs.start()
    check(numbered() > before, "a start goes on with higher numbers")
    send(["new"])
    all_get(["waits", "new"], "what waited over a restart and what came after it")


if __name__ == "__main__":
    run_lab(["unused"], run)
