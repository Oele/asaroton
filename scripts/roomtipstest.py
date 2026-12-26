#!/usr/bin/env python3
"""The loose ends of a room are tied up, and the room goes on as it was.

An event that no other names yet is a tip of its room, and the state of the room is worked out
over all tips. On a throwaway server with a mock homeserver whose user is an ordinary member:

  * of 60 messages that all follow one event, and of 60 changes of a name that do, never more
    than about twenty are tips: this server ties them up with an event of its own, which names
    at most twenty, goes to the other server and can be had from here;
  * clients do not get to see that event, and it makes nothing unread;
  * where nobody of this server may write, tips are left out that others make superfluous, or a
    member's own membership ties them up;
  * the name that counts at the end is one of those sent, the ban that comes after them holds
    whatever that server sends then, and messages go on in both directions;
  * an event that follows several others does not get another copy of the room's state when one
    of those had it.

Needs what scripts/fedlab.py needs. Takes about half a minute.

Usage: scripts/roomtipstest.py
"""
import json, re, time, urllib.parse

from fedlab import check, query, run_lab, signed_event, wait_for

TIE = "org.matrix.dummy_event"
MANY = 60


def q(text):
    return urllib.parse.quote(text, safe="")


class Room:
    """A room of Alice's with Mallory of the mock server in it."""

    def __init__(self, hs, far, alice, token, **levels):
        self.hs, self.far, self.alice, self.token = hs, far, alice, token
        self.mallory = f"@mallory:{far.name}"
        st, r = hs.req("POST", "/_matrix/client/v3/createRoom", {
            "preset": "public_chat", "room_version": "11",
            "power_level_content_override": {"users": {alice: 100, self.mallory: 0}} | levels}, token)
        assert st == 200, (st, r)
        self.id = r["room_id"]
        far.join(hs.fed, self.id, "mallory")
        self.depth = iter(range(100, 10_000))

    def state(self):
        st, state = self.hs.req("GET", f"/_matrix/client/v3/rooms/{q(self.id)}/state", None, self.token)
        assert st == 200, (st, state)
        return {(e["type"], e["state_key"]): e for e in state}

    def tips(self):
        return [row[0] for row in query(f"SELECT event_id FROM forward_extremities WHERE room_id = '{self.id}'")]

    def event(self, kind, content, prev, auth, **more):
        return signed_event(self.far.name, self.far.key, "ed25519:k1", {
            "type": kind, "room_id": self.id, "sender": self.mallory, "content": content, "prev_events": prev,
            "auth_events": auth, "depth": next(self.depth), "origin_server_ts": int(time.time() * 1000), **more})

    def push(self, *event, **more):
        event_id, ev = self.event(*event, **more)
        st, r = self.far.fed(self.hs.fed, "PUT", f"/_matrix/federation/v1/send/{time.time_ns()}", {
            "origin": self.far.name, "origin_server_ts": int(time.time() * 1000), "pdus": [ev], "edus": []})
        assert st == 200, (st, r)
        return event_id, r["pdus"].get(event_id)

    def auth(self, state):
        kinds = (("m.room.create", ""), ("m.room.join_rules", ""), ("m.room.power_levels", ""), ("m.room.member", self.mallory))
        return {kind: state[kind]["event_id"] for kind in kinds}

    def flood(self, names):
        """MANY events of Mallory after the one tip there is, and the most tips there were."""
        [prev], auth, most, sent = self.tips(), self.auth(self.state()), 0, []
        for n in range(MANY):
            if names:
                name = {"membership": "join", "displayname": f"mallory {n}"}
                sent.append(self.push("m.room.member", name, [prev], list(auth.values()), state_key=self.mallory))
            else:
                auth.pop(("m.room.join_rules", ""), None)
                sent.append(self.push("m.room.message", {"msgtype": "m.text", "body": f"{n}"}, [prev], list(auth.values())))
            most = max(most, len(self.tips()))
        refused = [answer for _, answer in sent if answer != {}]
        check(not refused, f"all {MANY} are taken in ({refused[:2]})")
        return most, [event_id for event_id, _ in sent]

    def ties(self, kind):
        """The events of this server of this type that the mock server got, by ID."""
        found = {}
        for request in self.far.requests():
            for ev in request["body"].get("pdus", []):
                if ev["room_id"] == self.id and ev["type"] == kind and ev["sender"] == self.alice:
                    found[json.dumps(ev["hashes"])] = ev
        return list(found.values())


def run(hs, peers):
    far = peers["far"]
    alice, a = hs.register("alice")
    sync = lambda since="": hs.req("GET", f"/_matrix/client/v3/sync?timeout=0{since and '&since=' + since}", None, a)[1]

    room = Room(hs, far, alice, a)
    hs.message(a, room.id, "before")
    st, r = hs.req("POST", f"/_matrix/client/v3/rooms/{q(room.id)}/read_markers", {"m.read": room.tips()[0]}, a)
    assert st == 200, (st, r)
    since = sync()["next_batch"]
    copies = lambda: int(query(f"SELECT COUNT(*) FROM state_groups WHERE room_id = '{room.id}'")[0][0])
    states = copies()
    most, sent = room.flood(names=False)
    check(1 < most <= 21, f"of {MANY} messages after one event at most about twenty are tips ({most}, then {len(room.tips())})")
    check(copies() == states, f"they and what ties them up leave the state as it was ({states} and {copies()} groups)")
    check(wait_for(lambda: len(room.ties(TIE)) >= 3, 10), f"the other server gets what ties them up ({len(room.ties(TIE))})")
    ties = room.ties(TIE)
    check(all(1 < len(ev["prev_events"]) <= 20 for ev in ties), f"each names at most twenty ({[len(ev['prev_events']) for ev in ties]})")
    st, r = far.fed(hs.fed, "GET", f"/_matrix/federation/v1/backfill/{q(room.id)}?limit=30" + "".join(f"&v={q(tip)}" for tip in room.tips()))
    got = [ev["type"] for ev in r.get("pdus", [])]
    check(st == 200 and TIE in got, f"and can have them when it asks for the history ({st}, {got.count(TIE)} of {len(got)})")

    new = sync(since)["rooms"]["join"][room.id]
    seen = [ev["type"] for ev in new["timeline"]["events"]]
    check(seen and set(seen) == {"m.room.message"}, f"a sync shows the messages only ({seen})")
    check(new["unread_notifications"]["notification_count"] == MANY, f"and {MANY} unread ({new['unread_notifications']})")
    st, r = hs.req("GET", f"/_matrix/client/v3/rooms/{q(room.id)}/messages?dir=b&limit=100", None, a)
    check(TIE not in [ev["type"] for ev in r["chunk"]], "nor does paging back show it")

    # Alice's message ties up what is left, so that there is one tip to start from.
    hs.message(a, room.id, "between")
    most, sent = room.flood(names=True)
    check(1 < most <= 21, f"of {MANY} names after one event at most about twenty are tips ({most}, then {len(room.tips())})")
    state = room.state()
    member = state[("m.room.member", room.mallory)]
    check(member["event_id"] in sent, f"one of the names counts ({member['content']})")
    before = room.auth(state)
    st, r = hs.req("POST", f"/_matrix/client/v3/rooms/{q(room.id)}/ban", {"user_id": room.mallory}, a)
    assert st == 200, (st, r)
    old = sent[0]
    for n in range(50):
        room.push("m.room.member", {"membership": "join", "displayname": f"again {n}"}, [old], list(before.values()), state_key=room.mallory)
    membership = room.state()[("m.room.member", room.mallory)]["content"]["membership"]
    check(membership == "ban", f"a ban holds, whatever that server sends then ({membership})")

    room = Room(hs, far, alice, a)
    most, _ = room.flood(names=True)
    last, answer = room.push("m.room.message", {"msgtype": "m.text", "body": "all of it"}, room.tips()[:20],
                             [v for k, v in room.auth(room.state()).items() if k[0] != "m.room.join_rules"])
    check(answer == {}, f"a message that follows several of them is taken in ({answer})")
    since = hs.message(a, room.id, "and on")
    check(wait_for(lambda: any(ev["content"].get("body") == "and on" for ev in room.ties("m.room.message")), 10), "the room goes on in both directions")

    # The same names, which this server first has to ask for: three messages name twenty each, and
    # the one that is sent names those three.
    room = Room(hs, far, alice, a)
    [first], auth, missed = room.tips(), list(room.auth(room.state()).values()), {}
    for n in range(MANY):
        event_id, ev = room.event("m.room.member", {"membership": "join", "displayname": f"mallory {n}"}, [first], auth, state_key=room.mallory)
        missed[event_id] = ev
    names, middle = list(missed), []
    talk = room.auth(room.state())
    del talk[("m.room.join_rules", "")]
    for n in range(0, MANY, 20):
        event_id, ev = room.event("m.room.message", {"msgtype": "m.text", "body": "in between"}, names[n:n + 20], list(talk.values()))
        missed[event_id] = ev
        middle.append(event_id)

    def history(handler, _m, body):
        look, found = list(body["latest_events"]), []
        last = {ev for ev in look if ev not in missed}
        look = middle if last else [prev for ev in look for prev in missed[ev]["prev_events"]]
        while look and len(found) < body["limit"]:
            event_id = look.pop(0)
            if event_id in missed and event_id not in found:
                found.append(event_id)
                look += missed[event_id]["prev_events"]
        handler.answer(200, {"events": [missed[event_id] for event_id in reversed(found)]})

    far.put_routes[:] = [(re.compile("/_matrix/federation/v1/get_missing_events/"), history)]
    _, answer = room.push("m.room.message", {"msgtype": "m.text", "body": "after them"}, middle, list(talk.values()))
    far.put_routes.clear()
    known = int(query(f"SELECT COUNT(*) FROM events WHERE room_id = '{room.id}' AND event_type = 'm.room.member' AND sender = '{room.mallory}'")[0][0])
    ties = int(query(f"SELECT COUNT(*) FROM events WHERE room_id = '{room.id}' AND event_type = '{TIE}'")[0][0])
    check(answer == {} and known == MANY + 1, f"names that were missed are asked for and taken in ({answer}, {known - 1})")
    check(ties >= 1 and len(room.tips()) <= 21, f"and tied up on the way, before there are more than forty ({ties} times, then {len(room.tips())} tips)")

    for names in (False, True):
        room = Room(hs, far, alice, a, events={}, events_default=50, state_default=10, users={alice: 10, f"@mallory:{far.name}": 50})
        most, _ = room.flood(names)
        check(20 < most <= 40, f"where Alice may not write, there are at most forty ({most}, {'names' if names else 'messages'})")
        check(not room.ties(TIE), "without an event that she may not send")

    # Here each tip has a part of the room's state that no other has: none can be left out.
    guests = [f"guest{n}" for n in range(50)]
    for guest in guests:
        far.join(hs.fed, room.id, guest)
    hers = room.state()[("m.room.member", alice)]
    room.push("m.room.message", {"msgtype": "m.text", "body": "between"}, room.tips()[:20], [v for k, v in room.auth(room.state()).items() if k[0] != "m.room.join_rules"])
    state = room.state()
    prev, most, names = room.tips()[:1], 0, {}
    for guest in guests:
        user = f"@{guest}:{far.name}"
        auth = room.auth(state) | {("m.room.member", room.mallory): state[("m.room.member", user)]["event_id"]}
        names[user], answer = room.push("m.room.member", {"membership": "join", "displayname": f"{guest} by name"}, prev, list(auth.values()), sender=user, state_key=user)
        assert answer == {}, answer
        most = max(most, len(room.tips()))
    check(most <= 41, f"nor when each comes from another user ({most}, then {len(room.tips())})")
    check(wait_for(lambda: room.ties("m.room.member"), 10), "with an event of her membership")
    state = room.state()
    check(all(state[("m.room.member", user)]["event_id"] == name for user, name in names.items()), "each user has the new name")
    now = state[("m.room.member", alice)]
    check(now["event_id"] != hers["event_id"] and now["content"] == hers["content"], f"and she is in the room as before ({now['content']})")


if __name__ == "__main__":
    run_lab(["far"], run)
