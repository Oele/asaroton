#!/usr/bin/env python3
"""A reply that another server sends late is judged by when it was said, not by when it came in.

In a room where members see only what was said since they joined, a reply in a thread was sent
before a user of this server joined, and arrives after it. On a throwaway server with a mock
homeserver, for the user who was there and for the one who joined in between:

  * paging back shows the reply to the first and not to the second;
  * the thread of its message has it as the latest reply for the first; for the second the latest
    is what they may read, or nothing;
  * a reply said after they joined is the latest for both.

Needs what scripts/fedlab.py needs. Takes about five seconds.

Usage: scripts/latereplytest.py
"""
import time, urllib.parse

from fedlab import check, query, run_lab, signed_event


def q(text):
    return urllib.parse.quote(text, safe="")


def run(hs, peers):
    far = peers["far"]
    alice, a = hs.register("alice")
    carol, c = hs.register("carol")
    bob = f"@bob:{far.name}"
    st, r = hs.req("POST", "/_matrix/client/v3/createRoom", {
        "preset": "public_chat", "room_version": "11", "initial_state": [
            {"type": "m.room.history_visibility", "state_key": "", "content": {"history_visibility": "joined"}}]}, a)
    assert st == 200, (st, r)
    room = r["room_id"]
    here = f"/_matrix/client/v3/rooms/{q(room)}"
    far.join(hs.fed, room, "bob")
    st, state = hs.req("GET", f"{here}/state", None, a)
    ids = {(e["type"], e["state_key"]): e["event_id"] for e in state}
    auth = [ids[("m.room.create", "")], ids[("m.room.power_levels", "")], ids[("m.room.member", bob)]]
    depth = iter(range(100, 1000, 10))

    def ends():
        return sorted(row[0] for row in query(f"SELECT event_id FROM forward_extremities WHERE room_id = '{room}'"))

    def reply(body, prev):
        event_id, ev = signed_event(far.name, far.key, "ed25519:k1", {
            "type": "m.room.message", "room_id": room, "sender": bob, "prev_events": prev, "auth_events": auth,
            "content": {"msgtype": "m.text", "body": body, "m.relates_to": {"rel_type": "m.thread", "event_id": root}},
            "depth": next(depth), "origin_server_ts": int(time.time() * 1000)})
        st, r = far.fed(hs.fed, "PUT", f"/_matrix/federation/v1/send/{time.time_ns()}",
                        {"origin": far.name, "origin_server_ts": int(time.time() * 1000), "pdus": [ev], "edus": []})
        assert r["pdus"].get(event_id) == {}, (st, r)
        return event_id

    def look(token):
        """The replies that paging back shows, and the latest one that stands with the message."""
        st, r = hs.req("GET", f"{here}/messages?dir=b&limit=50", None, token)
        assert st == 200, (st, r)
        read = [e["event_id"] for e in r["chunk"] if "m.relates_to" in e.get("content", {})]
        thread = root_as_read(token).get("unsigned", {}).get("m.relations", {}).get("m.thread", {})
        return read, thread.get("latest_event", {}).get("event_id")

    def root_as_read(token):
        st, r = hs.req("GET", f"{here}/messages?dir=b&limit=50", None, token)
        return next((e for e in r["chunk"] if e["event_id"] == root), {})

    def join():
        st, r = hs.req("POST", f"{here}/join", {}, c)
        assert st == 200, (st, r)

    join()
    st, r = hs.req("PUT", f"{here}/send/m.room.message/1", {"msgtype": "m.text", "body": "root"}, a)
    root = r["event_id"]
    # Carol, who read the message, is away for a moment, and in that moment the reply is sent.
    hs.req("POST", f"{here}/leave", {}, c)
    then = ends()
    join()
    late = reply("said while she was away", then)
    read, latest = look(a)
    check(read == [late] and latest == late, f"who was there reads the late reply, also as the latest ({len(read)}, {latest == late})")
    read, latest = look(c)
    check(root_as_read(c) and read == [] and latest is None, f"who was away reads it nowhere ({len(read)}, {latest})")
    after = reply("said when she was back", ends())
    for who, token, wanted in (("who was there", a, {late, after}), ("who was away", c, {after})):
        read, latest = look(token)
        check(set(read) == wanted and latest == after, f"{who} has the next reply as the latest ({len(read)}, {latest == after})")


if __name__ == "__main__":
    run_lab(["far"], run)
