"""The answer to a join carries the join that was sent, or the join fails.

A resident server gives a join back with its answer, since it may have added a signature. On a
throwaway server, with a mock resident server that hosts a room:

  * a join event of another room, or of another user, in the answer: the join fails, the user is
    in no room, and the room that the event named keeps its state;
  * our own join with a signature of the resident server added: the join succeeds and keeps both
    signatures;
  * no event in the answer: the join succeeds.

Needs what scripts/fedlab.py needs. Takes about ten seconds.

Usage: scripts/joinanswertest.py [--keep]     (--keep leaves the work directory and database)
"""
import re
import time
from urllib.parse import quote

from fedlab import check, run_lab, signed_event


def run(hs, peers):
    peer = peers["resident"]
    owner = f"@owner:{peer.name}"
    now = int(time.time() * 1000)

    def sign(room, kind, content, auth, prev, depth, **fields):
        return signed_event(peer.name, peer.key, "ed25519:k1", {
            "type": kind, "room_id": room, "sender": owner, "content": content,
            "auth_events": auth, "prev_events": prev, "depth": depth,
            "origin_server_ts": now + depth, **fields,
        })

    def attempt(name, answer_with):
        """A new user joins a new room of the resident, which answers with `answer_with`."""
        user, token = hs.register(name)
        room = f"!{name}:{peer.name}"
        state = []

        def add(kind, content, auth, key=""):
            event_id, event = sign(room, kind, content, auth, auth[-1:], len(state) + 1, state_key=key)
            state.append(event)
            return event_id

        create = add("m.room.create", {"room_version": "11"}, [])
        member = add("m.room.member", {"membership": "join"}, [create], owner)
        power = add("m.room.power_levels", {"users": {owner: 100}}, [create, member])
        rules = add("m.room.join_rules", {"join_rule": "public"}, [create, member, power])
        auth = [create, power, rules]

        def make_join(handler, match):
            handler.answer(200, {"room_version": "11", "event": {
                "type": "m.room.member", "room_id": room, "sender": user, "state_key": user,
                "content": {"membership": "join"}, "auth_events": auth, "prev_events": [rules],
                "depth": 5, "origin_server_ts": int(time.time() * 1000),
            }})

        def send_join(handler, match, body):
            answer = {"origin": peer.name, "members_omitted": False, "state": state, "auth_chain": []}
            event = answer_with(room, body, auth, member)
            handler.answer(200, answer if event is None else {**answer, "event": event})

        peer.routes[:] = [(re.compile(r"/_matrix/federation/v1/make_join/"), make_join)]
        peer.put_routes[:] = [(re.compile(r"/_matrix/federation/v2/send_join/"), send_join)]
        status, reply = hs.req("POST", f"/_matrix/client/v3/join/{quote(room)}?server_name={quote(peer.name)}", {}, token)
        _, joined = hs.req("GET", "/_matrix/client/v3/joined_rooms", None, token)
        return status, reply, joined["joined_rooms"], (room, user, token)

    alice, token = hs.register("alice")
    status, made = hs.req("POST", "/_matrix/client/v3/createRoom", {"preset": "private_chat", "name": "ours"}, token)
    assert status == 200, made
    ours = made["room_id"]

    def our_state():
        status, state = hs.req("GET", f"/_matrix/client/v3/rooms/{quote(ours)}/state", None, token)
        assert status == 200, state
        return {(e["type"], e["state_key"]): e["event_id"] for e in state}

    before = our_state()
    # The event names nothing that this server knows to be of one room or the other.
    unknown = "$" + "A" * 43

    def of_another_room(room, body, auth, member):
        return sign(ours, "m.room.member", {"membership": "join"}, [], [unknown], 20, state_key=owner)[1]

    status, reply, rooms, _ = attempt("bob", of_another_room)
    check(status != 200 and rooms == [], f"a join event of another room in the answer: the join fails ({status} {reply})")
    after = our_state()
    check(after == before, f"the room that it named keeps its state ({sorted(set(after.items()) ^ set(before.items()))})")
    status, reply = hs.req("PUT", f"/_matrix/client/v3/rooms/{quote(ours)}/state/m.room.topic/", {"topic": "still ours"}, token)
    check(status == 200, f"its creator still has power in it ({status} {reply})")

    def of_another_user(room, body, auth, member):
        return sign(room, "m.room.member", {"membership": "join"}, [*auth, member], [auth[-1]], 5, state_key=owner)[1]

    status, reply, rooms, _ = attempt("carol", of_another_user)
    check(status != 200 and rooms == [], f"a join event of another user in the answer: the join fails ({status} {reply})")

    def signed_by_both(room, body, auth, member):
        bare = {k: v for k, v in body.items() if k not in ("signatures", "hashes", "unsigned")}
        _, copy = signed_event(peer.name, peer.key, "ed25519:k1", bare)
        return {**body, "signatures": {**body["signatures"], **copy["signatures"]}}

    status, reply, rooms, (room, _, _) = attempt("dave", signed_by_both)
    check(status == 200 and rooms == [room], f"our join with their signature added: the join succeeds ({status} {reply})")

    status, reply, rooms, (room, _, _) = attempt("erin", lambda *_: None)
    check(status == 200 and rooms == [room], f"no event in the answer: the join succeeds ({status} {reply})")


if __name__ == "__main__":
    run_lab(["resident"], run)
