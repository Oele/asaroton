#!/usr/bin/env python3
"""The state of a room is never that of another room.

A server is an ordinary member of a public room, and in a second room its user has every power.
Events can lead from the one room to the other in ways that naming an event of another room
directly (scripts/crossroomtest.py) does not cover. On a throwaway server with a mock homeserver,
once for each of these:

  * an event names an event that was refused, and that one names an event which was not here at
    the time and turns out to be in the other room;
  * the state at an event of the other room that is not here was asked for, and an event of this
    room names the same one;

after which the public room has the state it had, in what its members read and in what may be
done in it: its owner can still change the topic and the stranger cannot. And where an event
has the state of the other room, as PostgreSQL could store it before, the log says so at the
start and nothing is built on it. Further:

  * an event of the public room that another server gives as the answer to a question about its
    own room (`/timestamp_to_event`) is not stored;
  * in rooms of version 2, where the sender chooses the ID of an event, one with the ID of an
    event in another room is refused, and that other one stays as it was; a room with such an
    event in its state can be joined, without that event.

Needs what scripts/fedlab.py needs. Takes about fifteen seconds.

Usage: scripts/foreignstatetest.py
"""
import re, time, urllib.parse

from fedlab import BACKEND, check, query, reference_v1, run_lab, signed_event, signed_event_v1, wait_for


def q(text):
    return urllib.parse.quote(text, safe="")


def run(hs, peers):
    far = peers["far"]
    alice, a = hs.register("alice")
    carol, c = hs.register("carol")
    mallory = f"@mallory:{far.name}"
    known = {}       # event ID -> event, what the mock gives when asked
    before = {}      # event ID -> the events that get_missing_events gives before it
    state_at = {}    # event ID -> (state, auth chain), event IDs
    counter = iter(range(100, 10_000, 10))

    far.routes.append((re.compile(r"/_matrix/federation/v1/event/([^?]+)"), lambda h, m: h.answer(
        *((200, {"origin": far.name, "origin_server_ts": 1, "pdus": [known[urllib.parse.unquote(m[1])]]})
          if urllib.parse.unquote(m[1]) in known else (404, {"errcode": "M_NOT_FOUND", "error": "mock"})))))

    def state_ids(h, m):
        ids = state_at.get(urllib.parse.unquote(urllib.parse.parse_qs(h.path.split("?", 1)[1])["event_id"][0]))
        h.answer(*((200, {"pdu_ids": ids[0], "auth_chain_ids": ids[1]}) if ids else (404, {"errcode": "M_NOT_FOUND", "error": "mock"})))
    far.routes.append((re.compile(r"/_matrix/federation/v1/state_ids/"), state_ids))
    far.put_routes.append((re.compile(r"/_matrix/federation/v1/get_missing_events/"), lambda h, m, body: h.answer(
        200, {"events": [known[e] for last in body["latest_events"] for e in before.get(last, [])]})))

    class Room:
        def __init__(self, owner, token, name, power):
            self.token = token
            self.version = "11"
            st, r = hs.req("POST", "/_matrix/client/v3/createRoom", {
                "preset": "public_chat", "room_version": "11", "name": name, "topic": f"topic of {name}",
                "power_level_content_override": {"users": {owner: 100, mallory: power}}}, token)
            assert st == 200, (st, r)
            self.id = r["room_id"]
            self.path = f"/_matrix/client/v3/rooms/{q(self.id)}"
            far.join(hs.fed, self.id, "mallory")
            self.ids = self.state()
            self.auth = [self.ids[k] for k in (("m.room.create", ""), ("m.room.power_levels", ""), ("m.room.member", mallory))]

        def state(self):
            st, r = hs.req("GET", f"{self.path}/state", None, self.token)
            assert st == 200, (st, r)
            return {(e["type"], e["state_key"]): e["event_id"] for e in r}

        def last(self):
            return sorted(row[0] for row in query(f"SELECT event_id FROM forward_extremities WHERE room_id = '{self.id}'"))

        def event(self, prev, kind="m.room.message", **content):
            """An event of Mallory's, signed and not sent."""
            event_id, ev = signed_event(far.name, far.key, "ed25519:k1", {
                "type": kind, "room_id": self.id, "sender": mallory, "content": content or {"msgtype": "m.text", "body": "hello"},
                "prev_events": prev, "auth_events": self.auth, "depth": next(counter), "origin_server_ts": int(time.time() * 1000)})
            known[event_id] = ev
            return event_id

    def push(event_id):
        st, r = far.fed(hs.fed, "PUT", f"/_matrix/federation/v1/send/{time.time_ns()}", {
            "origin": far.name, "origin_server_ts": int(time.time() * 1000), "pdus": [known[event_id]], "edus": []})
        assert st == 200, (st, r)
        return r["pdus"].get(event_id)

    def same(room, was, what):
        now = room.state()
        other = {f"{t} {k}".strip() for t, k in set(was) | set(now) if was.get((t, k)) != now.get((t, k))}
        check(not other, f"{what}: the public room has the state it had (changed: {sorted(other)})")
        st, r = hs.req("GET", f"{room.path}/joined_members", None, a)
        check(st == 200 and set(r["joined"]) == {alice, mallory}, f"{what}: and the members it had ({st}, {sorted(r.get('joined', []))})")

    def rights(room, what):
        st, r = hs.req("PUT", f"{room.path}/state/m.room.topic/", {"topic": f"after: {what}"}, a)
        check(st == 200, f"{what}: its owner can still change the topic ({st}, {r.get('error', '')})")
        # The stranger's own topic, built on all that is there.
        prev = room.last()
        event_id, ev = signed_event(far.name, far.key, "ed25519:k1", {
            "type": "m.room.topic", "state_key": "", "room_id": room.id, "sender": mallory, "content": {"topic": "taken over"},
            "prev_events": prev, "auth_events": room.auth, "depth": next(counter), "origin_server_ts": int(time.time() * 1000)})
        known[event_id] = ev
        push(event_id)
        st, r = hs.req("GET", f"{room.path}/state/m.room.topic", None, a)
        check(r.get("topic") == f"after: {what}", f"{what}: and the stranger cannot ({r})")

    def rooms():
        return Room(alice, a, "public", 0), Room(carol, c, "own", 100)

    # ---------------------------------------------------------------- by way of a refused event
    what = "through a refused event"
    public, own = rooms()
    was = public.state()
    hidden = own.event(own.last())
    refused = public.event([hidden], kind="x" * 300)
    answer = push(refused)
    check("error" in answer, f"{what}: an event of a type that is too long is refused ({str(answer)[:100]})")
    answer = push(hidden)
    check(answer == {}, f"{what}: the event of the other room is taken there ({answer})")
    answer = push(public.event([refused]))
    print(f"     the event after the refused one: {answer}")
    same(public, was, what)
    rights(public, what)

    # ---------------------------------------------------------------- by way of what was asked before
    what = "through the state asked for elsewhere"
    public, own = rooms()
    was = public.state()
    nowhere = own.event(["$" + "A" * 43])
    # What the mock says of the state there: in both rooms that of its own room.
    chain = [own.ids[k] for k in (("m.room.create", ""), ("m.room.power_levels", ""), ("m.room.member", mallory))]
    state_at[nowhere] = (list(own.state().values()), chain)
    for room in (own, public):
        gap = room.event([nowhere])
        after = room.event([gap])
        before[after] = [gap]
        answer = push(after)
        check((answer == {}) == (room is own), f"{what}: an event after it is {'taken in its own' if room is own else 'refused in the public'} room ({str(answer)[:100]})")
    same(public, was, what)
    rights(public, what)

    # ---------------------------------------------------------------- stored before
    if BACKEND == "postgres":  # the others never stored it
        what = "an event stored with another room's state"
        public, own = rooms()
        was = public.state()
        wrong = public.event(public.last())
        check(push(wrong) == {}, f"{what}: an ordinary event")
        last = own.last()[0]
        query(f"UPDATE events SET state_group = (SELECT state_group FROM events WHERE event_id = '{last}') WHERE event_id = '{wrong}'")
        hs.stop()
        hs.start()
        said = "the state of this room holds that of another room"
        check(wait_for(lambda: [public.id in line for line in hs.log_lines(said)] == [True], 5), f"{what}: the log names the room")
        answer = push(public.event([wrong]))
        check("of another room" in answer.get("error", ""), f"{what}: an event after it is refused ({str(answer)[:100]})")
        same(public, was, what)
    # ---------------------------------------------------------------- the answer to a question
    public, own = rooms()
    offered = public.event(public.last())
    far.routes.append((re.compile(r"/_matrix/federation/v1/timestamp_to_event/"), lambda h, m: h.answer(
        200, {"event_id": offered, "origin_server_ts": known[offered]["origin_server_ts"]})))
    st, r = hs.req("GET", f"/_matrix/client/v1/rooms/{q(own.id)}/timestamp_to_event?dir=f&ts={int(time.time() * 1000) + 3_600_000}", None, c)
    check(st == 404, f"an event of another room is no answer to which event was near a time ({st})")
    check(not query(f"SELECT 1 FROM events WHERE event_id = '{offered}'"), "and it is not stored")

    # ---------------------------------------------------------------- one ID in two rooms
    def old_room(token, name):
        st, r = hs.req("POST", "/_matrix/client/v3/createRoom", {"preset": "public_chat", "room_version": "2", "name": name}, token)
        assert st == 200, (st, r)
        room = r["room_id"]
        st, r = far.fed(hs.fed, "GET", f"/_matrix/federation/v1/make_join/{q(room)}/{q(mallory)}?ver=2")
        assert st == 200, (st, r)
        join = signed_event_v1(far.name, far.key, "ed25519:k1", {
            **{k: v for k, v in r["event"].items() if k not in ("event_id", "hashes", "signatures", "unsigned")}, "origin_server_ts": int(time.time() * 1000)})
        st, r = far.fed(hs.fed, "PUT", f"/_matrix/federation/v2/send_join/{q(room)}/{q(join['event_id'])}", join)
        assert st == 200, (st, r)
        # A join cites the join rules, a message does not.
        st, now = hs.req("GET", f"/_matrix/client/v3/rooms/{q(room)}/state", None, token)
        rules = next(e["event_id"] for e in now if e["type"] == "m.room.join_rules")
        auth = [e for e in join["auth_events"] if e[0] != rules] + [reference_v1(join)]

        def send(body, event_id):
            ev = signed_event_v1(far.name, far.key, "ed25519:k1", {
                "event_id": event_id, "type": "m.room.message", "room_id": room, "sender": mallory, "content": {"msgtype": "m.text", "body": body},
                "prev_events": [reference_v1(join)], "auth_events": auth, "depth": join["depth"] + 1, "origin_server_ts": int(time.time() * 1000)})
            st, r = far.fed(hs.fed, "PUT", f"/_matrix/federation/v1/send/{time.time_ns()}", {
                "origin": far.name, "origin_server_ts": int(time.time() * 1000), "pdus": [ev], "edus": []})
            assert st == 200, (st, r)
            return r["pdus"].get(event_id)
        return room, send

    one, send_one = old_room(c, "one")
    two, send_two = old_room(a, "two")
    same_id = f"$chosen:{far.name}"
    check(send_one("in the first room", same_id) == {}, "version 2: an event with an ID of its sender's choice")
    answer = send_two("in the second room", same_id)
    check("same ID" in answer.get("error", ""), f"version 2: another with that ID in another room is refused ({str(answer)[:100]})")
    rows = query(f"SELECT event_id FROM events WHERE event_id = '{same_id}'")
    st, r = hs.req("GET", f"/_matrix/client/v3/rooms/{q(one)}/event/{q(same_id)}", None, c)
    check(len(rows) == 1 and r.get("content", {}).get("body") == "in the first room", f"version 2: and the first is as it was ({len(rows)}, {st})")

    # A room of the other server, with that ID in its state, on a side branch: what comes after
    # an event that is not taken is not taken either.
    theirs, made = f"!theirs:{far.name}", []

    def add(kind, state_key, content, auth, event_id=None, sender=mallory):
        ev = signed_event_v1(far.name, far.key, "ed25519:k1", {
            **({"event_id": event_id} if event_id else {}), "type": kind, "state_key": state_key, "room_id": theirs, "sender": sender, "content": content,
            "prev_events": [reference_v1(made[-1])] if made else [], "auth_events": [reference_v1(e) for e in auth],
            "depth": len(made) + 1, "origin_server_ts": int(time.time() * 1000)})
        made.append(ev)
        return ev

    create = add("m.room.create", "", {"creator": mallory, "room_version": "2"}, [])
    joined = add("m.room.member", mallory, {"membership": "join"}, [create])
    levels = add("m.room.power_levels", "", {"users": {mallory: 100}}, [create, joined])
    rules = add("m.room.join_rules", "", {"join_rule": "public"}, [create, joined, levels])
    topic = add("m.room.topic", "", {"topic": "theirs"}, [create, joined, levels])
    add("m.room.name", "", {"name": "theirs"}, [create, joined, levels], same_id)
    far.routes.append((re.compile(r"/_matrix/federation/v1/make_join/[^/]+/([^?]+)"), lambda h, m: h.answer(200, {"room_version": "2", "event": {
        "type": "m.room.member", "state_key": urllib.parse.unquote(m[1]), "room_id": theirs, "sender": urllib.parse.unquote(m[1]), "content": {"membership": "join"},
        "prev_events": [reference_v1(topic)], "auth_events": [reference_v1(e) for e in (create, levels, rules)],
        "depth": len(made) + 1, "origin_server_ts": int(time.time() * 1000)}})))
    far.put_routes.append((re.compile(r"/_matrix/federation/v2/send_join/"), lambda h, m, body: h.answer(200, {
        "origin": far.name, "event": body, "state": made, "auth_chain": [create, joined, levels, rules]})))
    st, r = hs.req("POST", f"/_matrix/client/v3/join/{q(theirs)}?via={q(far.name)}&server_name={q(far.name)}", {}, c)
    check(st == 200, f"version 2: a room with such an event in its state can be joined ({st}, {r.get('error', '')})")
    st, now = hs.req("GET", f"/_matrix/client/v3/rooms/{q(theirs)}/state", None, c)
    kinds = sorted({e["type"].removeprefix("m.room.") for e in now}) if st == 200 else now
    check(kinds == ["create", "join_rules", "member", "power_levels", "topic"], f"version 2: and has the rest of its state ({kinds})")
    st, r = hs.req("GET", f"/_matrix/client/v3/rooms/{q(one)}/event/{q(same_id)}", None, c)
    check(r.get("content", {}).get("body") == "in the first room", f"version 2: and the event of the other room is still as it was ({st})")
    check(hs.proc.poll() is None, "the server is still running")


if __name__ == "__main__":
    run_lab(["far"], run)
