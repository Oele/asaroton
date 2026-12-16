#!/usr/bin/env python3
"""Sliding sync connections and presence survive an orderly restart (a deploy).

Before this, every restart answered every client's next request with 400 M_UNKNOWN_POS, and
each app started over from scratch. Now a stopping server saves its connections and the next
process takes them back. On a throwaway server, with `/v4/sync`:

  * after a restart (SIGTERM), the position from before it still works: the next answer holds
    what came since, not the room from scratch, and the server says it took the connection back;
  * whoever was typing went with the old process: the first answer after the restart tells
    the room nobody types, so no app keeps showing someone typing;
  * a status message set before the restart is still there after it (presence used to live
    only in memory);
  * the saved files are gone once they were read, so after a crash (SIGKILL: nothing saved) the
    old position gets M_UNKNOWN_POS and the status message is gone, as before, instead of a
    state that was overtaken meanwhile. A fresh sync returns the same earlier messages
    in order, and the next sync delivers only the new message.

Needs what scripts/fedlab.py needs. Takes about ten seconds.

Usage: scripts/ssrestarttest.py [--keep]     (--keep leaves the work directory and database)
"""
import os, urllib.parse

from fedlab import check, run_lab

V4 = "/_matrix/client/v4/sync"
FILE = "sliding-sync-connections.json"
PRESENCE_FILE = "presence.json"


def main():
    run_lab(["unused"], run)


def run(hs, peers):
    q = urllib.parse.quote
    alice, a = hs.register("alice")
    bob, b = hs.register("bob")

    def request(method, path, body, token):
        status, reply = hs.req(method, path, body, token)
        if status != 200:
            raise AssertionError(f"{method} {path}: HTTP {status}")
        return reply

    room = request("POST", "/_matrix/client/v3/createRoom", {"preset": "public_chat", "name": "Restarts"}, a)["room_id"]
    request("POST", f"/_matrix/client/v3/join/{q(room)}", {}, b)
    sent = set()

    def say(user, token, word):
        path = f"/_matrix/client/v3/rooms/{q(room)}/send/m.room.message/m{len(sent) + 1}"
        event_id = request("PUT", path, {"msgtype": "m.text", "body": word}, token)["event_id"]
        if not isinstance(event_id, str) or not event_id or event_id in sent:
            raise AssertionError(f"invalid or reused event ID for {word}")
        sent.add(event_id)
        return event_id, user, word

    def sync(pos):
        body = {
            "conn_id": "main",
            "lists": {"all": {"ranges": [[0, 10]], "timeline_limit": 10, "required_state": []}},
            "extensions": {"typing": {"enabled": True}},
            "timeout": 0,
        }
        if pos is not None:
            body["pos"] = pos
        return hs.req("POST", V4, body, a)

    positions = set()

    def read(pos, expected, phase):
        status, answer = sync(pos)
        if status != 200:
            raise AssertionError(f"{phase}: HTTP {status} {answer.get('errcode')}")
        next_pos = answer.get("pos")
        if not isinstance(next_pos, str) or not next_pos or next_pos in positions:
            raise AssertionError(f"{phase}: missing or repeated sync position")
        positions.add(next_pos)
        result = answer.get("rooms", {}).get(room, {})
        got = [(e.get("event_id"), e.get("sender"), e["content"].get("body"))
               for e in result.get("timeline", []) if e.get("type") == "m.room.message"]
        initial = result.get("initial", False)
        expected_initial = pos is None
        check(got == expected and initial is expected_initial,
              f"{phase} returned the expected messages ({got}, initial {initial})")
        typing = answer.get("extensions", {}).get("typing", {}).get("rooms", {}).get(room)
        return next_pos, typing

    presence = f"/_matrix/client/v3/presence/{q(bob)}/status"
    request("PUT", presence, {"presence": "online", "status_msg": "on leave"}, b)

    before = say(alice, a, "before")
    pos, _ = read(None, [before], "initial sync")
    hs.typing(b, room, bob, True)
    pos, typing = read(pos, [], "typing update")
    check(typing == {"user_ids": [bob]}, f"Bob types before the restart ({typing})")

    # An orderly restart saves both snapshots and consumes them on startup.
    hs.stop()
    snapshots = [os.path.join(hs.work, "data", name) for name in (FILE, PRESENCE_FILE)]
    for path in snapshots:
        check(os.path.exists(path) and os.stat(path).st_mode & 0o777 == 0o600,
              f"{path} was saved with permissions 0600")
    hs.start()
    check(not any(os.path.exists(path) for path in snapshots), "both snapshots are gone once read")
    status = request("GET", presence, None, a)
    check(status.get("status_msg") == "on leave" and status.get("presence") == "online",
          "Bob's status message and presence outlast the restart")
    for what, count in (("presence", "users=2"), ("sliding sync connections", "connections=1")):
        lines = hs.log_lines(f"took back the {what}")
        check(len(lines) == 1 and count in lines[0].split(), f"restored {what} with {count} ({lines})")

    after = say(bob, b, "after")
    pos, typing = read(pos, [after], "resumed sync")
    check(typing == {"user_ids": []}, f"the first update clears typing ({typing})")
    pos, typing = read(pos, [], "follow-up sync")
    check(typing is None, f"the next update omits typing ({typing})")

    # A crash leaves no snapshot. Restart the client from scratch after M_UNKNOWN_POS.
    hs.proc.kill()
    hs.proc.wait()
    hs.proc = None
    check(not any(os.path.exists(path) for path in snapshots), "a killed server saved neither snapshot")
    hs.start()
    st, reply = sync(pos)
    check(st == 400 and reply.get("errcode") == "M_UNKNOWN_POS",
          f"after a crash the old position is unknown ({st} {reply.get('errcode')})")
    status = request("GET", presence, None, a)
    check(status.get("presence") == "offline" and status.get("status_msg") is None,
          "Bob is offline without the old status message")

    pos, _ = read(None, [before, after], "fresh sync after the crash")
    reconnected = say(bob, b, "reconnected")
    read(pos, [reconnected], "incremental sync after reconnecting")


if __name__ == "__main__":
    main()
