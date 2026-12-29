#!/usr/bin/env python3
"""Rooms of version 1 and 2 between servers: joins, leaves, invitations and messages.

In these versions an event's ID is chosen by its sender, so events refer to each other with a
pair: the ID and the event's reference hash. The templates of `make_join` and `make_leave`
gave bare IDs instead, and this server's own events that were built from another server's
template lost the hashes too. With two real servers and a mock one, for both versions:

  * `make_join` and `make_leave` give pairs, with the hash of the event that is named (worked out
    here from the events themselves);
  * the mock server's user joins (over both versions of `send_join`), talks and leaves with them;
  * a user of the second server joins, talks and leaves, and refuses an invitation: every event
    that comes of it refers to others by pairs with the right hashes;
  * invitations between the two servers in both directions, each followed by a join and a message
    both ways;
  * knocking does not exist here: `make_knock` is refused;
  * where the room has two branches, a ban on one of them holds, also when the other comes last;
  * a member's server that gives a state of its own making with its events, with the power levels
    that it likes or without any, changes nothing in the state of the room;
  * both times the two real servers have the same state afterwards, also when they got the
    branches the other way round;
  * the room is upgraded to version 11 and 12; the other server's user finds the way from the
    tombstone to the new room, and from its create event back to the tombstone.

Rooms of version 3, 6, 11 and 12 still get bare IDs, for joins, leaves and (from 7) knocks.

Needs what scripts/fedlab.py needs. Takes about three quarters of a minute.

Usage: scripts/oldroomstest.py [--keep]     (--keep leaves the work directories and databases)
"""
import itertools, re, time, urllib.parse, uuid

from fedlab import Peer, check, reference_v1, run_pair, signed_event_v1, wait_for

API, FED = "/_matrix/client/v3", "/_matrix/federation"
HASH = re.compile(r"[A-Za-z0-9+/]{43}")


def q(text):
    return urllib.parse.quote(text, safe="")


def is_pair(ref):
    return isinstance(ref, list) and len(ref) == 2 and isinstance(ref[0], str) and isinstance(ref[1], dict) and HASH.fullmatch(str(ref[1].get("sha256"))) is not None


def run(hs1, hs2, mock):
    mock.destination = hs1.name
    alice, a = hs1.register("alice")
    ann, n = hs1.register("ann")
    bob, b = hs2.register("bob")
    ben, e = hs2.register("ben")

    def make_room(hs, token, version, **extra):
        st, r = hs.req("POST", API + "/createRoom", {"preset": "public_chat", "room_version": version, "name": "Old hall", **extra}, token)
        assert st == 200, r
        return r["room_id"]

    # What the mock server gives when it is asked: events, the state before one, and what is missing
    # before one.
    theirs, states, missing = {}, {}, {}

    def give(table, answer):
        def serve(handler, m):
            found = table.get(urllib.parse.unquote(m[1]))
            handler.answer(*((200, answer(found)) if found else (404, {"errcode": "M_NOT_FOUND", "error": "mock"})))
        return serve

    ids = lambda state: [ev["event_id"] for ev in state]
    mock.routes.append((re.compile(rf"{FED}/v1/event/([^/?]+)"), give(theirs, lambda ev: {"origin": mock.name, "origin_server_ts": 0, "pdus": [ev]})))
    mock.routes.append((re.compile(rf"{FED}/v1/state_ids/[^/?]+\?event_id=([^&]+)"), give(states, lambda state: {"pdu_ids": ids(state), "auth_chain_ids": ids(state)})))
    mock.put_routes.append((re.compile(rf"{FED}/v1/get_missing_events/"), lambda handler, _m, body: handler.answer(200, {"events": missing.get(body["latest_events"][0], [])})))

    def act(hs, token, room, what, body=None, via=None):
        return hs.req("POST", f"{API}/rooms/{q(room)}/{what}" + (f"?via={q(via.name)}&server_name={q(via.name)}" if via else ""), body or {}, token)

    def join(hs, token, room, via):
        return hs.req("POST", f"{API}/join/{q(room)}?via={q(via.name)}&server_name={q(via.name)}", {}, token)

    def membership(hs, token, room, user):
        st, r = hs.req("GET", f"{API}/rooms/{q(room)}/state/m.room.member/{q(user)}", None, token)
        return r.get("membership") if st == 200 else r.get("errcode")

    def bodies(hs, token, room):
        st, r = hs.req("GET", f"{API}/rooms/{q(room)}/messages?dir=b&limit=50", None, token)
        return [ev["content"].get("body") for ev in r.get("chunk", []) if ev["type"] == "m.room.message"]

    def arrives(hs, token, room, body):
        return wait_for(lambda: body in bodies(hs, token, room), 15, 0.2)

    def invited(hs, token, room):
        def seen():
            st, r = hs.req("GET", API + "/sync", None, token)
            return room in r.get("rooms", {}).get("invite", {})
        return wait_for(seen, 10, 0.2)

    def talk(what, room, *people):
        """Each of `people` (server, token) says something, and all the others get it."""
        for speaker in people:
            body = f"hello {uuid.uuid4().hex[:8]}"
            speaker[0].message(speaker[1], room, body)
            missing = [listener[0].name for listener in people if not arrives(*listener[:2], room, body)]
            check(not missing, f"{what}: a message from {speaker[2]} reaches everyone ({missing})")

    for version in ("1", "2"):
        what = f"version {version}"
        print(f"-- {what}: a mock server's users")
        room = make_room(hs1, a, version)
        events = {}  # what the mock server has seen of the room, by ID

        def refs_of(event):
            """Whether all references of an event are pairs with the right hash; else what is wrong."""
            refs = [("auth", r) for r in event.get("auth_events", [])] + [("prev", r) for r in event.get("prev_events", [])]
            if not refs:
                return "none"
            for kind, ref in refs:
                if not is_pair(ref):
                    return f"{kind}: {ref}"
                if ref[0] not in events:
                    st, r = mock.fed(hs1.fed, "GET", f"{FED}/v1/event/{q(ref[0])}")
                    if st != 200:
                        return f"{kind}: no event {ref[0]} ({st})"
                    events[ref[0]] = r["pdus"][0]
                if ref != reference_v1(events[ref[0]]):
                    return f"{kind}: {ref}, not {reference_v1(events[ref[0]])}"
            return True

        def template(kind, user, versions="?ver=1&ver=2"):
            return mock.fed(hs1.fed, "GET", f"{FED}/v1/make_{kind}/{q(room)}/{q(user)}{versions}")

        def signed(event, sender):
            """A template of a membership event as `sender`'s own server sends it."""
            event["origin_server_ts"] = int(time.time() * 1000)
            event["sender"] = sender
            return signed_event_v1(mock.name, mock.key, "ed25519:k1", event)

        dave, carol = f"@dave:{mock.name}", f"@carol:{mock.name}"
        templates = {}
        for user, api in ((dave, "v2"), (carol, "v1")):
            st, r = template("join", user)
            check(st == 200 and r.get("room_version") == version, f"make_join for a room of {what} ({st}, {r.get('room_version')})")
            templates[user] = {k: list(r["event"][k]) for k in ("auth_events", "prev_events")}
            event = signed(r["event"], user)
            st, r = mock.fed(hs1.fed, "PUT", f"{FED}/{api}/send_join/{q(room)}/{q(event['event_id'])}", event)
            check(st == 200, f"{user.split(':')[0]} joins with it over {api} ({st}, {r if st != 200 else ''})")
            answer = r[1] if api == "v1" and st == 200 else r
            for ev in answer.get("state", []) + answer.get("auth_chain", []):
                events[ev["event_id"]] = ev
            events[event["event_id"]] = event
            check(refs_of(templates[user]) is True, f"its template refers to events by ID and hash ({refs_of(templates[user])})")
        ours = [ev for ev in events.values() if ev["sender"] == alice and ev["type"] != "m.room.create"]
        wrong = [refs_of(ev) for ev in ours if refs_of(ev) is not True]
        check(len(ours) >= 5 and not wrong, f"so do the room's own events ({len(ours)}, {wrong[:1]})")

        st, r = template("leave", carol, "")
        check(st == 200 and refs_of(r["event"]) is True, f"make_leave alike ({st}, {refs_of(r.get('event', {}))})")
        event = signed(r["event"], carol)
        st, r = mock.fed(hs1.fed, "PUT", f"{FED}/v2/send_leave/{q(room)}/{q(event['event_id'])}", event)
        check(st == 200 and membership(hs1, a, room, carol) == "leave", f"carol leaves with it ({st}, {membership(hs1, a, room, carol)})")
        events[event["event_id"]] = event

        text = f"from the mock server in {what}"
        st, state = mock.fed(hs1.fed, "GET", f"{FED}/v1/state/{q(room)}?event_id={q(event['event_id'])}")
        assert st == 200, state
        for ev in state["pdus"] + state["auth_chain"]:
            events[ev["event_id"]] = ev
        now = {(ev["type"], ev["state_key"]): ev for ev in state["pdus"]}
        message = signed({"type": "m.room.message", "room_id": room, "content": {"msgtype": "m.text", "body": text},
                          "auth_events": [reference_v1(now[k]) for k in (("m.room.create", ""), ("m.room.power_levels", ""), ("m.room.member", dave))],
                          "prev_events": [reference_v1(event)], "depth": event["depth"] + 1}, dave)
        st, r = mock.fed(hs1.fed, "PUT", f"{FED}/v1/send/{uuid.uuid4().hex}", {"origin": mock.name, "origin_server_ts": message["origin_server_ts"], "pdus": [message], "edus": []})
        check(st == 200 and arrives(hs1, a, room, text), f"dave's message is taken ({st}, {r})")
        events[message["event_id"]] = message
        hs1.message(a, room, "an answer")
        sent = lambda: [p for t in mock.requests() for p in t["body"].get("pdus", []) if p["room_id"] == room and p["content"].get("body") == "an answer"]
        check(wait_for(sent, 10) and refs_of(sent()[0]) is True and sent()[0]["prev_events"] == [reference_v1(message)],
              f"alice's answer names it by ID and hash ({[p.get('prev_events') for p in sent()]})")

        st, r = template("knock", carol, "?ver=1&ver=2")
        check(st in (400, 403), f"make_knock is refused, there is no knocking in {what} ({st}, {r.get('errcode')})")

        def entered(levels, *users):
            """A new room of alice with bob and these users of the mock server in it. Its ID, its
            last event, and its state by then."""
            room = make_room(hs1, a, version)
            for user in users:
                st, r = mock.fed(hs1.fed, "GET", f"{FED}/v1/make_join/{q(room)}/{q(user)}?ver={version}")
                assert st == 200, r
                event = signed(r["event"], user)
                st, r = mock.fed(hs1.fed, "PUT", f"{FED}/v2/send_join/{q(room)}/{q(event['event_id'])}", event)
                assert st == 200, r
            st, r = join(hs2, b, room, hs1)
            assert st == 200, r
            st, r = hs1.req("PUT", f"{API}/rooms/{q(room)}/state/m.room.power_levels/", {"users": levels}, a)
            assert st == 200, r
            st, r = hs1.req("PUT", f"{API}/rooms/{q(room)}/send/m.room.message/last", {"msgtype": "m.text", "body": "the last"}, a)
            assert arrives(hs2, b, room, "the last")
            last = mock.fed(hs1.fed, "GET", f"{FED}/v1/event/{q(r['event_id'])}")[1]["pdus"][0]
            st, state = mock.fed(hs1.fed, "GET", f"{FED}/v1/state/{q(room)}?event_id={q(last['event_id'])}")
            return room, last, {(ev["type"], ev["state_key"]): ev for ev in state["pdus"]}

        def push(event, hs=hs1):
            """What a server says of an event."""
            mock.destination = hs.name
            st, r = mock.fed(hs.fed, "PUT", f"{FED}/v1/send/{uuid.uuid4().hex}", {"origin": mock.name, "origin_server_ts": event["origin_server_ts"], "pdus": [event], "edus": []})
            mock.destination = hs1.name
            return r["pdus"][event["event_id"]]

        def state(room, hs=hs1, token=a):
            st, r = hs.req("GET", f"{API}/rooms/{q(room)}/state", None, token)
            return {(ev["type"], ev["state_key"]): ev["event_id"] for ev in r} if st == 200 else r

        def differ(room):
            """What the two servers have apart in the state of a room, after a message that both have."""
            text = f"to all {uuid.uuid4().hex[:8]}"
            hs1.message(a, room, text)
            if not arrives(hs2, b, room, text):
                return "no message"
            return sorted(state(room).items() ^ state(room, hs2, b).items())

        for ban_last in (True, False):
            order = "the ban last" if ban_last else "the ban first"
            print(f"-- {what}: two branches, {order}")
            forked, fork, now = entered({alice: 100, dave: 100}, dave, carol)

            def branch(user, kind, content, auth=(), **more):
                """An event after the fork, which knows of no other."""
                keys = [("m.room.create", ""), ("m.room.power_levels", ""), ("m.room.member", user), *auth]
                return signed({"type": kind, "room_id": forked, "content": content, "auth_events": [reference_v1(now[k]) for k in keys],
                               "prev_events": [reference_v1(fork)], "depth": fork["depth"] + 1, **more}, user)

            both = [branch(carol, "m.room.message", {"msgtype": "m.text", "body": "one branch"}),
                    branch(dave, "m.room.member", {"membership": "ban"}, [("m.room.member", carol)], state_key=carol)]
            both = both if ban_last else both[::-1]
            answers = [push(event) for event in both]
            check(answers == [{}, {}] and membership(hs1, a, forked, carol) == "ban", f"the ban holds in the room ({answers}, {membership(hs1, a, forked, carol)})")
            answers = [push(event, hs2) for event in both[::-1]]
            check(answers == [{}, {}] and membership(hs2, b, forked, carol) == "ban", f"and on the other server, which got it {'first' if ban_last else 'last'} ({answers}, {membership(hs2, b, forked, carol)})")
            apart = differ(forked)
            check(not apart and membership(hs1, a, forked, carol) == "ban", f"after they came together both have the same state, with the ban ({apart}, {membership(hs1, a, forked, carol)})")

        for levels in ({"users": {carol: 100, alice: 0}}, None):
            print(f"-- {what}: a state of its own, {'with its own' if levels else 'without'} power levels")
            taken, last, now = entered({alice: 100}, dave, carol)

            before = state(taken)
            given = [now["m.room.create", ""], now["m.room.member", carol]]
            nowhere = [f"$nowhere:{mock.name}", {"sha256": "A" * 43}]
            if levels:
                # Older than those of the room, and nearer to its beginning.
                given.append(signed_event_v1(mock.name, mock.key, "ed25519:k1", {
                    "type": "m.room.power_levels", "state_key": "", "room_id": taken, "sender": carol, "content": levels,
                    "auth_events": [reference_v1(ev) for ev in given], "prev_events": [nowhere], "depth": 0,
                    "origin_server_ts": now["m.room.create", ""]["origin_server_ts"]}))

            # Its events refer to those of the room itself.
            auth = [reference_v1(now[k]) for k in (("m.room.create", ""), ("m.room.power_levels", ""), ("m.room.member", carol))]

            def after(ref, kind="m.room.message", **more):
                depth = last["depth"] + len(theirs) + 1
                event = signed({"type": kind, "room_id": taken, "content": {"msgtype": "m.text", "body": f"at {depth}"},
                                "auth_events": auth, "prev_events": [ref], "depth": depth, **more}, carol)
                theirs[event["event_id"]] = event
                return event

            theirs.update((ev["event_id"], ev) for ev in given)
            far = after(nowhere)
            near = after(reference_v1(far))
            pushed = after(reference_v1(near))
            states[far["event_id"]] = given
            missing[pushed["event_id"]] = [near]
            answer = push(pushed)
            check(answer == {} and arrives(hs1, a, taken, pushed["content"]["body"]), f"an event after a gap is taken ({answer})")
            check(state(taken) == before, f"the state of the room stays ({len(before)} before, now {state(taken)})")
            answer = push(pushed, hs2)
            check(answer == {} and state(taken, hs2, b) == before, f"on the other server too ({answer}, {state(taken, hs2, b)})")
            apart = differ(taken)
            check(not apart and state(taken) == before, f"and after they came together ({apart})")
            answer = push(after(reference_v1(pushed), "m.room.member", state_key=alice, content={"membership": "ban"},
                                auth_events=[*auth, reference_v1(now["m.room.member", alice])]))
            check(state(taken) == before, f"its user cannot ban the creator ({answer})")
            st, r = hs1.req("PUT", f"{API}/rooms/{q(taken)}/state/m.room.topic/", {"topic": "still here"}, a)
            check(st == 200, f"who still has the say ({st}, {r.get('error', '')})")

        print(f"-- {what}: two servers")

        def stored(user, value):
            """`user`'s membership event as the first server has it, once it says `value`."""
            wait_for(lambda: membership(hs1, a, room, user) == value, 10, 0.2)
            st, state = hs1.req("GET", f"{API}/rooms/{q(room)}/state", None, a)
            found = [ev for ev in state if ev["type"] == "m.room.member" and ev["state_key"] == user and ev["content"]["membership"] == value]
            if not found:
                return {}
            st, r = mock.fed(hs1.fed, "GET", f"{FED}/v1/event/{q(found[0]['event_id'])}")
            return r["pdus"][0] if st == 200 else {}

        st, r = join(hs2, b, room, hs1)
        check(st == 200, f"bob joins from the other server ({st}, {r.get('error', '')})")
        check(refs_of(stored(bob, "join")) is True, f"his join refers to events by ID and hash ({refs_of(stored(bob, 'join'))})")
        talk(what, room, (hs1, a, "alice"), (hs2, b, "bob"))
        st, r = act(hs2, b, room, "leave")
        check(st == 200 and refs_of(stored(bob, "leave")) is True, f"he leaves ({st}, {refs_of(stored(bob, 'leave'))})")

        # Ben's server is not in this room: it leaves through the server that is.
        st, r = act(hs1, a, room, "invite", {"user_id": ben})
        check(st == 200 and invited(hs2, e, room), f"ben of the other server is invited ({st}, {r.get('error', '')})")
        check(refs_of(stored(ben, "invite")) is True, f"by an event that refers by ID and hash ({refs_of(stored(ben, 'invite'))})")
        st, r = act(hs2, e, room, "leave")
        check(st == 200 and refs_of(stored(ben, "leave")) is True, f"he declines, with a leave that does ({st}, {refs_of(stored(ben, 'leave'))})")

        private = make_room(hs1, a, version, preset="private_chat")
        st, r = act(hs1, a, private, "invite", {"user_id": ben})
        check(st == 200 and invited(hs2, e, private), f"invited into a private room ({st}, {r.get('error', '')})")
        st, r = join(hs2, e, private, hs1)
        check(st == 200, f"he joins it ({st}, {r.get('error', '')})")
        st, r = act(hs2, e, private, "invite", {"user_id": ann})
        check(st == 200 and invited(hs1, n, private), f"and invites ann of the first server ({st}, {r.get('error', '')})")
        st, r = join(hs1, n, private, hs2)
        check(st == 200, f"who joins ({st}, {r.get('error', '')})")
        talk(f"{what}, private", private, (hs1, a, "alice"), (hs2, e, "ben"), (hs1, n, "ann"))

        away = make_room(hs2, b, version, preset="private_chat")
        st, r = act(hs2, b, away, "invite", {"user_id": alice})
        check(st == 200 and invited(hs1, a, away), f"alice is invited into a room of the other server ({st}, {r.get('error', '')})")
        st, r = join(hs1, a, away, hs2)
        check(st == 200, f"and joins ({st}, {r.get('error', '')})")
        talk(f"{what}, the other server's room", away, (hs1, a, "alice"), (hs2, b, "bob"))

        print(f"-- {what}: upgraded")
        for target in ("11", "12"):
            old = make_room(hs1, a, version)
            assert join(hs2, b, old, hs1)[0] == 200
            st, r = act(hs1, a, old, "upgrade", {"new_version": target})
            check(st == 200, f"to version {target} ({st}, {r.get('error', '')})")
            new = r.get("replacement_room", "")
            tomb = lambda: hs2.req("GET", f"{API}/rooms/{q(old)}/state/m.room.tombstone", None, b)
            check(wait_for(lambda: tomb()[1].get("replacement_room") == new, 10, 0.2), f"bob's server gets a tombstone that names the new room ({tomb()})")
            st, r = join(hs2, b, new, hs1)
            check(st == 200, f"he follows it ({st}, {r.get('error', '')})")
            st, create = hs2.req("GET", f"{API}/rooms/{q(new)}/state/m.room.create", None, b)
            named = create.get("predecessor", {}).get("event_id")
            if target == "12":
                check(create["predecessor"] == {"room_id": old}, f"and back: the new room names the old one ({create})")
            else:
                st, r = hs2.req("GET", f"{API}/rooms/{q(old)}/event/{q(str(named))}", None, b)
                check(st == 200 and r["type"] == "m.room.tombstone", f"and back: the new room names the tombstone ({st}, {named})")
            talk(f"version {version} to {target}", new, (hs1, a, "alice"), (hs2, b, "bob"))

    print("-- newer rooms")
    knock_rule = [{"type": "m.room.join_rules", "state_key": "", "content": {"join_rule": "knock"}}]
    for version in ("3", "6", "7", "11", "12"):
        room = make_room(hs1, a, version)
        user = f"@erin:{mock.name}"
        answers = [mock.fed(hs1.fed, "GET", f"{FED}/v1/make_join/{q(room)}/{q(user)}?ver={version}")]
        kinds = "join"
        if int(version) >= 7:
            knocked = make_room(hs1, a, version, initial_state=knock_rule)
            answers.append(mock.fed(hs1.fed, "GET", f"{FED}/v1/make_knock/{q(knocked)}/{q(user)}?ver={version}"))
            kinds = "join and make_knock"
        refs = list(itertools.chain.from_iterable(r["event"][k] for st, r in answers if st == 200 for k in ("auth_events", "prev_events")))
        check([st for st, _ in answers] == [200] * len(answers) and refs and all(isinstance(r, str) and re.fullmatch(r"\$[A-Za-z0-9+/_-]{43}", r) for r in refs),
              f"version {version}: make_{kinds} give bare IDs ({[st for st, _ in answers]}, {refs[:1]})")
        st, r = join(hs2, b, room, hs1)
        check(st == 200, f"version {version}: bob joins ({st}, {r.get('error', '')})")
        talk(f"version {version}", room, (hs1, a, "alice"), (hs2, b, "bob"))


def main():
    mock = Peer("mock")
    run_pair(lambda hs1, hs2: run(hs1, hs2, mock), hs1_peers=[mock], configure=lambda _, hs2: hs2.peers.append(mock))


if __name__ == "__main__":
    main()
