#!/usr/bin/env python3
"""A server that is silent for a moment while we join a room is not left out of it for good
(tracker #618).

The state of a room that is joined counts by the signatures of the servers that sent it. The events
of a server that does not answer for its keys just then, and of which the notary has none, are left
out, with all that rests on them. On a throwaway server with mock servers:

  * when such a server answers again, its members are in the room after all, with those who came in
    through them and the settings that they made: clients are told, and it gets what is said here;
  * when it sends something before that, this is looked at right away, and what it had said is
    there too;
  * what has changed in the room since is not turned back;
  * it goes the same way after a restart, where nobody here may send messages, and where the
    settings of the room itself were left out;
  * where nobody here may send messages, the membership of a user goes out again for it: with the
    new name if that was still to come there, and with the name they chose for that room alone;
  * a server that stays silent is asked a few more times, and then no more. One that does not give
    its keys and sends one event after the other does not have us look each time;
  * an event with a wrong signature stays out, and is not asked for again.

Needs what scripts/fedlab.py needs. Takes about two minutes, for the pauses. Runs on every storage
(ASAROTON_LAB_BACKEND).

Usage: scripts/joinagaintest.py
"""
import re
import time
import uuid
from urllib.parse import quote, unquote

from nacl.signing import SigningKey

from fedlab import b64, check, run_lab, signed_event, wait_for
from slowjointest import DeadServer, Room, serve_joins

RETRY_SECS = 1
# How long a server is not asked again for keys that it did not give, at least.
KEY_PAUSE = 5
# The tries come 1, 4, 16 and 64 pauses after each other.
TRIES = 4
ALL_TRIES = (1 + 4 + 16 + 64) * RETRY_SECS
SILENT = 503, {"errcode": "M_UNKNOWN", "error": "mock"}


def run(hs, peers):
    resident, one = peers["resident"], peers["one"]
    alice, a = hs.register("alice")
    rooms, fetched, states, known = {}, [], [], {}
    serve_joins(resident, rooms)

    def event(handler, match):
        fetched.append(unquote(match[1]))
        found = [room.events[fetched[-1]] for room in rooms.values() if fetched[-1] in room.events]
        handler.answer(200 if found else 404, {"origin": resident.name, "origin_server_ts": 1, "pdus": found})

    def state(handler, match):
        room = rooms[unquote(match[1])]
        states.append(room.id)
        handler.answer(200, {"pdus": room.at_join, "auth_chain": room.state})

    api = r"/_matrix/federation/v1"
    resident.routes.append((re.compile(rf"{api}/event/([^/?]+)"), event))
    resident.routes.append((re.compile(rf"{api}/state/([^/?]+)\?"), state))

    def as_notary(handler, match):
        handler.answer(200, {"server_keys": known.get(unquote(match[1]), [])})
    resident.routes.append((re.compile(r"/_matrix/key/v2/query/([^/?]+)"), as_notary))

    def client(method, room, path, body=None):
        status, answer = hs.req(method, f"/_matrix/client/v3/rooms/{quote(room.id)}/{path}", body, a)
        assert status == 200, (path, status, answer)
        return answer

    def members(room):
        return set(client("GET", room, "joined_members")["joined"])

    def setting(room, kind):
        return hs.req("GET", f"/_matrix/client/v3/rooms/{quote(room.id)}/state/m.room.{kind}", None, a)[1]

    def said(room):
        return [event["content"].get("body") for event in client("GET", room, "messages?dir=b&limit=100")["chunk"] if event["type"] == "m.room.message"]

    def say(room, body):
        return client("PUT", room, f"send/m.room.message/{uuid.uuid4().hex}", {"msgtype": "m.text", "body": body})["event_id"]

    def sync(since=None):
        status, answer = hs.req("GET", f"/_matrix/client/v3/sync?timeout=0{f'&since={since}' if since else ''}", None, a)
        assert status == 200, (status, answer)
        return answer

    def levels(room, content, server, sender):
        create, _, rules = room.auth
        room.auth = [create, room.add("m.room.power_levels", content, room.auth_of(sender), server=server, sender=sender), rules]

    def made(name, server):
        """A room with a member on `one` and two on `server`, the first of whom let in another
        user of `one` and set the topic."""
        room = rooms[f"!{name}:{resident.name}"] = Room(resident, name, [one])
        room.lou, room.quiet, room.guest = f"@lou:{server.name}", f"@quiet:{server.name}", f"@guest:{one.name}"
        levels(room, {"users": {room.owner: 100, room.lou: 50}}, resident, room.owner)
        for user in (room.lou, room.quiet):
            room.add("m.room.member", {"membership": "join"}, room.auth, user, server=server, sender=user)
        invite = room.add("m.room.member", {"membership": "invite"}, room.auth_of(room.lou), room.guest, server=server, sender=room.lou)
        room.add("m.room.member", {"membership": "join"}, [*room.auth, invite], room.guest, server=one, sender=room.guest)
        room.add("m.room.topic", {"topic": "set by Lou"}, room.auth_of(room.lou), server=server, sender=room.lou)
        room.first = {alice, room.owner, f"@member:{one.name}"}
        room.all = {*room.first, room.lou, room.quiet, room.guest}
        return room

    def join(room):
        room.at_join = room.current()
        status, answer = hs.req("POST", f"/_matrix/client/v3/join/{quote(room.id)}?server_name={quote(resident.name)}", {}, a)
        check(status == 200 and members(room) == room.first, f"Alice joins, and who could not be checked is not there ({status} {answer}, {len(members(room))} members)")
        room.joined = client("GET", room, "messages?dir=b&limit=1")["chunk"][0]["event_id"]

    def push(server, room, sender, kind, content, **more):
        """Sends an event that builds on Alice's join, as its server knew no later one then."""
        event_id, event = signed_event(server.name, server.key, "ed25519:k1", {
            "type": kind, "room_id": room.id, "sender": sender, "content": content, "auth_events": room.auth_of(sender),
            "prev_events": [room.joined], "depth": 100, "origin_server_ts": int(time.time() * 1000), **more})
        status, answer = server.fed(hs.fed, "PUT", f"/_matrix/federation/v1/send/{uuid.uuid4().hex}", {
            "origin": server.name, "origin_server_ts": int(time.time() * 1000), "pdus": [event], "edus": []})
        return status, answer.get("pdus", {}).get(event_id)

    def got(server, event_id):
        """Whether a server was sent an event: by its text, as it does not say its ID."""
        return any(event_id in str(request["body"]["pdus"]) for request in server.requests())

    print("-- servers that stay silent")
    gone = DeadServer()
    old = made("old", gone)
    old.add("m.room.member", {"membership": "join"}, old.auth, f"@forged:{one.name}", server=one, sender=f"@forged:{one.name}")
    forged = old.last
    old.events[forged]["signatures"][one.name]["ed25519:k1"] = b64(SigningKey.generate().sign(b"something else").signature)
    began = time.monotonic()
    join(old)
    check(gone.asked == 1, f"the silent server was asked once ({gone.asked})")

    # The notary has a key of this one, but not the one that signed what is in the room.
    talks = peers["talks"]
    talks.keys_answer = SILENT
    keys = talks.server_keys()
    signatures = keys.pop("signatures")
    known[talks.name] = [{**keys, "signatures": {**signatures, resident.name: {"ed25519:k1": resident.sign(keys)}}}]
    loud = made("loud", talks)
    for event in loud.state:
        if talks.name in event["signatures"]:
            event["signatures"][talks.name] = {"ed25519:k0": event["signatures"][talks.name]["ed25519:k1"]}
    join(loud)
    # They say nothing of being in the room, or their own join would be asked for each time.
    says = [push(talks, loud, loud.lou, "m.room.message", {"msgtype": "m.text", "body": f"{n}"}, auth_events=loud.auth[:2]) for n in range(30)]
    with open(hs.log) as log:
        looks = sum("as its server sent something" in line and loud.id in line for line in log)
    check(all(status == 200 for status, _ in says) and 1 <= looks <= 4, f"30 events of a server that does not give its keys: {looks} looks")
    check(members(loud) == loud.first, "which bring nothing")

    print("-- one that answers again")
    late = peers["late"]
    late.keys_answer = SILENT
    room = made("late", late)
    join(room)
    token = sync()["next_batch"]
    say(room, "before they were there")
    status, answer = push(resident, room, room.owner, "m.room.member", {"membership": "ban"}, state_key=room.quiet)
    check((status, answer) == (200, {}), f"the owner bans one of those who are not there ({status} {answer})")
    late.keys_answer = None
    room.all.remove(room.quiet)
    came = wait_for(lambda: members(room) == room.all, 20)
    check(came, f"its member is in the room after all, and who was let in by them ({members(room) ^ room.all})")
    check(setting(room, "topic") == {"topic": "set by Lou"}, "the topic they set is there")
    check(setting(room, f"member/{quote(room.quiet)}").get("membership") == "ban", "who was banned meanwhile stays out")
    news = sync(token)
    changed = news["rooms"]["join"].get(room.id, {})
    told = {event["state_key"] for event in changed.get("state", {}).get("events", []) if event["type"] == "m.room.member"}
    check({room.lou, room.guest} <= told, f"a client is told who is there ({told})")
    check({room.lou, room.guest} <= set(news.get("device_lists", {}).get("changed", [])), "and whose devices to ask for")
    seen = [event["type"] for event in changed.get("timeline", {}).get("events", [])]
    check("org.matrix.dummy_event" not in seen, f"and sees no event that is not for it ({seen})")
    again = sync(news["next_batch"]).get("rooms", {}).get("join", {}).get(room.id)
    check(again is None, f"once ({again})")
    say(room, "now that they are there")
    check(wait_for(lambda: got(late, "now that they are there"), 10), "their server gets what is said here")
    status, answer = push(late, room, room.lou, "m.room.message", {"msgtype": "m.text", "body": "hello"})
    check(status == 200 and wait_for(lambda: "hello" in said(room), 5), f"and what they say on top of our join is heard ({status} {answer})")

    print("-- one that speaks first")
    spoke = peers["spoke"]
    spoke.keys_answer = SILENT
    room = made("spoke", spoke)
    join(room)
    tries = lambda room: hs.query(f"SELECT tries FROM events_awaiting_auth WHERE event_id = '{room.joined}'")
    # The next one is a while off then.
    check(wait_for(lambda: tries(room) == [["2"]], 20), f"it was silent for two tries ({tries(room)})")
    # A try is counted before it is over, and the pause begins after it.
    time.sleep(KEY_PAUSE + 3)
    spoke.keys_answer = None
    status, answer = push(spoke, room, room.lou, "m.room.message", {"msgtype": "m.text", "body": "I was away"})
    check(status == 200, f"Lou says something ({status} {answer})")
    check(wait_for(lambda: "I was away" in said(room), 5), f"which is there a moment later ({said(room)})")
    check(members(room) == room.all, f"as are all others ({members(room) ^ room.all})")

    print("-- where nobody here may write, and the settings of the room were left out")
    strict = peers["strict"]
    strict.keys_answer = SILENT
    room = made("strict", strict)
    strictly_for = lambda room: {"users": {room.owner: 100, room.lou: 50}, "events_default": 50}
    strictly = strictly_for(room)
    levels(room, strictly, strict, room.lou)
    # What rests on that is left out as well, whoever sent it.
    room.add("m.room.member", {"membership": "join"}, room.auth, f"@after:{one.name}", server=one, sender=f"@after:{one.name}")
    join(room)
    strict.keys_answer = None
    room.all.add(f"@after:{one.name}")
    check(wait_for(lambda: members(room) == room.all, 20), f"everyone is in the room ({members(room) ^ room.all})")
    check(setting(room, "power_levels") == strictly, "with the settings")
    status, answer = hs.req("PUT", f"/_matrix/client/v3/rooms/{quote(room.id)}/send/m.room.message/1", {"msgtype": "m.text", "body": "no"}, a)
    check(status == 403, f"which hold for Alice ({status} {answer})")

    print("-- where nobody here may write, and a new name of Alice is still to come")
    shy = peers["shy"]
    shy.keys_answer, one.policy_mode, one.policy_refusal_status = SILENT, "sign", 503
    waits, alone = here = made("waits", shy), made("alone", shy)
    for room in here:
        room.add("m.room.policy", one.policy_content(), room.auth_of(room.owner))
        levels(room, strictly_for(room), shy, room.lou)
        join(room)
    check(wait_for(lambda: all(tries(room) == [["2"]] for room in here), 20), "their server was silent for two tries")
    time.sleep(KEY_PAUSE + 3)
    one.policy_mode = "refuse"
    status, answer = hs.req("PUT", f"/_matrix/client/v3/profile/{quote(alice)}/displayname", {"displayname": "Alicia"}, a)
    # The request tries it in both rooms, and then the worker, which waits ten seconds after that.
    late_names = lambda: hs.log_lines("a new name or picture is not in this room yet")
    check(status == 200 and wait_for(lambda: len(late_names()) >= 4, 10), f"two rooms cannot get it just then ({status} {answer}, {len(late_names())})")
    one.policy_mode = "sign"
    client("PUT", alone, f"state/m.room.member/{quote(alice)}", {"membership": "join", "displayname": "Only here"})
    shy.keys_answer = None
    for room in here:
        status, answer = push(shy, room, room.lou, "m.room.message", {"msgtype": "m.text", "body": "I was away"})
        check(status == 200, f"Lou says something ({status} {answer})")
    check(wait_for(lambda: all(members(room) == room.all for room in here), 8), f"everyone is in both rooms ({[members(room) ^ room.all for room in here]})")
    check(wait_for(lambda: hs.query("SELECT user_id FROM unfinished_profiles") == [], 30), "nothing is left to be done for the name")
    names = lambda room: [event["content"].get("displayname") for event in client("GET", room, "messages?dir=f&limit=100")["chunk"] if event.get("state_key") == alice]
    check(names(waits)[1:] == ["Alicia"], f"the one has the new name, by the event that brought the others in ({names(waits)})")
    check(names(alone)[1:] == ["Only here"] * 2, f"and the other keeps the name that she chose for it alone ({names(alone)})")

    print("-- after a restart")
    asleep = peers["asleep"]
    asleep.keys_answer = SILENT
    room = made("asleep", asleep)
    join(room)
    states.clear()
    hs.stop()
    asleep.keys_answer = None
    hs.start()
    check(wait_for(lambda: members(room) == room.all, 30), f"everyone is in the room ({members(room) ^ room.all})")
    check(states.count(room.id) == 1, f"the state was asked for once more ({states.count(room.id)})")

    print("-- the servers that stayed silent")
    kept = lambda: hs.query(f"SELECT tries FROM events_awaiting_auth WHERE event_id = '{old.joined}'")
    check(wait_for(lambda: not kept(), max(0, began + ALL_TRIES + 30 - time.monotonic())), f"are given up in the end ({kept()})")
    time.sleep(KEY_PAUSE)
    asked = gone.asked
    check(2 <= asked <= 1 + TRIES, f"after a few more requests ({asked})")
    time.sleep(3 * RETRY_SECS)
    check(gone.asked == asked and members(old) == old.first, f"and then no more ({gone.asked})")
    check(f"@forged:{one.name}" not in members(old) and forged not in fetched, "the event with a wrong signature is not there, and was not asked for")
    listed = lambda: hs.query("SELECT event_id FROM events_awaiting_auth")
    check(wait_for(lambda: listed() == [], 60), f"nothing waits any more ({listed()})")
    check(hs.proc.poll() is None, "the server is still running")


if __name__ == "__main__":
    run_lab(["resident", "one", "talks", "late", "spoke", "strict", "shy", "asleep"], run,
            f'unchecked_event_retry_secs = {RETRY_SECS}\nallowed_internal_ranges = ["127.0.0.0/8"]')
