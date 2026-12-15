#!/usr/bin/env python3
"""A resident sends a message after accepting our join but before returning the room state.

Hold the send_join response until the incoming transaction has reached the join wait
or already returned. Fail the first join and try again in the same room. The successful
join must make the message visible without another event or transaction retry.

Usage: scripts/joininboxtest.py [--keep]
"""
import re
import threading
import time
from concurrent.futures import Future, ThreadPoolExecutor
from urllib.parse import quote, unquote

from fedlab import check, query, run_lab, signed_event, wait_for


def run(hs, peers):
    peer = peers["resident"]
    user, token = hs.register("alice")
    room = f"!inbox:{peer.name}"
    owner = f"@owner:{peer.name}"
    state = []
    now = int(time.time() * 1000)

    def sign(kind, content, auth, prev, depth, **fields):
        return signed_event(peer.name, peer.key, "ed25519:k1", {
            "type": kind, "room_id": room, "sender": owner, "content": content,
            "auth_events": auth, "prev_events": prev, "depth": depth,
            "origin_server_ts": now + depth, **fields,
        })

    def add(kind, content, auth, key=""):
        event_id, event = sign(kind, content, auth, auth[-1:], len(state) + 1, state_key=key)
        state.append(event)
        return event_id

    create = add("m.room.create", {"room_version": "11"}, [])
    member = add("m.room.member", {"membership": "join"}, [create], owner)
    power = add("m.room.power_levels", {"users": {owner: 100}}, [create, member])
    rules = add("m.room.join_rules", {"join_rule": "public"}, [create, member, power])

    def make_join(handler, match):
        handler.answer(200, {"room_version": "11", "event": {
            "type": "m.room.member", "room_id": room, "sender": user, "state_key": user,
            "content": {"membership": "join"}, "auth_events": [create, power, rules],
            "prev_events": [rules], "depth": 5, "origin_server_ts": int(time.time() * 1000),
        }})

    peer.routes.append((re.compile(r"/_matrix/federation/v1/make_join/"), make_join))
    path = f"/_matrix/client/v3/join/{quote(room)}?server_name={quote(peer.name)}"

    def send(txn, event):
        return peer.fed(hs.fed, "PUT", f"/_matrix/federation/v1/send/{txn}", {
            "origin": peer.name, "origin_server_ts": now + 6, "pdus": [event], "edus": [],
        })

    def waiting():
        return [line for line in hs.log_lines("waiting for a remote join before processing incoming events")
                if room in line]

    def attempt(txn, succeed):
        accepted = Future()
        release = threading.Event()

        def send_join(handler, match, body):
            accepted.set_result(unquote(match.group(1)))
            if not release.wait(20):
                return handler.answer(500, {"errcode": "M_UNKNOWN", "error": "lab barrier timed out"})
            # A response without the create event fails validation before persistence.
            handler.answer(200, {"origin": peer.name, "event": body, "members_omitted": False,
                                 "state": state if succeed else [], "auth_chain": []})

        peer.put_routes[:] = [(re.compile(r"/_matrix/federation/v2/send_join/[^/]+/([^/?]+)"), send_join)]
        before = len(waiting())
        with ThreadPoolExecutor(max_workers=3) as pool:
            join = pool.submit(hs.req, "POST", path, {}, token)
            try:
                parent = accepted.result(timeout=10)
                event_id, event = sign("m.room.message", {"msgtype": "m.text", "body": txn},
                                       [create, power, member], [parent], 6)
                delivery = pool.submit(send, txn, event)
                wait_for(lambda: delivery.done() or len(waiting()) > before, 8)
                check(len(waiting()) > before and not delivery.done(),
                      f"the message waits for the {txn} join to finish")
                if succeed:
                    # A wire event ID lets the receiver report an error even in an unknown room.
                    foreign = {"room_id": f"!other:{peer.name}", "event_id": f"$other:{peer.name}"}
                    status, reply = pool.submit(send, "other", foreign).result(timeout=5)
                    error = reply.get("pdus", {}).get(foreign["event_id"], {}).get("error", "")
                    check(status == 200 and "not known" in error,
                          "an unrelated unknown room is refused while the join is paused")
            finally:
                release.set()
            status, reply = join.result(timeout=10)
            if succeed:
                check(status == 200 and reply.get("room_id") == room, f"the second join succeeds ({status})")
            else:
                check(status == 502 and "m.room.create" in reply.get("error", ""),
                      f"the first join fails because the create event is missing ({status})")
            result = delivery.result(timeout=5)
        return event_id, event, result

    failed_id, _, (status, reply) = attempt("failed", False)
    check(status == 200 and reply.get("pdus") == {} and not query(f"SELECT 1 FROM rooms WHERE room_id = '{room}'"),
          "the unsuccessful join releases the transaction without accepting its message")
    event_id, event, result = attempt("successful", True)
    check(result[0] == 200 and result[1].get("pdus") == {event_id: {}},
          f"the message immediately following the join is accepted ({result})")

    def messages():
        status, reply = hs.req("GET", "/_matrix/client/v3/sync", None, token)
        assert status == 200, reply
        timeline = reply["rooms"]["join"][room]["timeline"]["events"]
        return [(e["event_id"], e["content"].get("body")) for e in timeline if e["type"] == "m.room.message"]

    check(messages() == [(event_id, "successful")], "the joining user sees exactly one message before any retry")
    check(send("successful", event) == result, "a retry gets the same transaction result")
    check(messages() == [(event_id, "successful")], "the timeline still contains exactly one copy after retry")
    check(not query(f"SELECT 1 FROM events WHERE event_id = '{failed_id}'"),
          "the new join did not import the message from the failed attempt")


if __name__ == "__main__":
    run_lab(["resident"], run)
