#!/usr/bin/env python3
"""A policy server that takes its time holds nobody up for longer than it has to.

The events of a transaction that lack the signature of their room's policy server are asked about
before the first of them is taken in, several side by side, and no room is locked meanwhile. On a
throwaway server with mock servers for Carol, who sends, and for the policy servers:

  * twelve messages at two seconds each take a few of those together, not twelve; they are there in
    their order, the message in another room of the same transaction does not wait for all of them in
    turn, and neither does Alice, who sends in the same room;
  * each is asked about once, and a refusal stands;
  * when an event of the transaction gives the room another policy server, that one is asked, and what
    the one before said does not count;
  * a policy server that takes one event at a time gets no more than it can answer, or is asked again:
    no message is lost;
  * nothing is asked about an event that is here, or whose sender may not send. Somebody who comes in
    with the same transaction may: their messages are asked about with the rest, until the policy
    server refuses to let them in;
  * one that is down is asked once.

Needs what scripts/fedlab.py needs. Takes about a minute.

Usage: scripts/slowpolicytest.py [--keep]     (--keep leaves the work directory and database)
"""
import json
import threading
import time
import uuid
from contextlib import nullcontext
from urllib.parse import quote

from fedlab import SQL_TRUE, Peer, RoomThere, check, query, run_lab

API = "/_matrix/client/v3"


def takes(peer, seconds, one_at_a_time=False):
    """From now on this policy server signs after so many seconds."""
    turn = threading.Lock() if one_at_a_time else nullcontext()

    def answer(handler, pdu):
        with turn:
            time.sleep(seconds)
        Peer.policy_answer(peer, handler, pdu)

    peer.policy_mode, peer.policy_answer = "sign", answer
    peer.policy_requests.clear()


def run(hs, peers):
    far, slow, other, down = (peers[name] for name in ("far", "slow", "other", "down"))
    _, alice = hs.register("alice")

    def guarded(by):
        by.policy_mode = "sign"
        there, carol = RoomThere.made(far, hs, alice, "carol")
        for peer in (slow, other, down):
            peer.join(hs.fed, there.room_id, "bot")
        st, r = hs.req("PUT", f"{API}/rooms/{quote(there.room_id)}/state/m.room.policy/", by.policy_content(), alice)
        assert st == 200, r
        there.look()
        return there, carol

    def send(*events):
        """One transaction with these events, as (room, event ID); the seconds until it is answered."""
        begun = time.monotonic()
        st, r = far.fed(hs.fed, "PUT", f"/_matrix/federation/v1/send/{uuid.uuid4().hex}", {
            "origin": far.name, "origin_server_ts": int(time.time() * 1000), "pdus": [there.events[i] for there, i in events], "edus": []})
        assert st == 200, r
        return time.monotonic() - begun

    def kept(event_id):
        """Whether the event is in its room, and which policy servers it has a signature of."""
        rows = query(f"SELECT json, soft_failed, rejected FROM events WHERE event_id = '{event_id}'")
        if not rows:
            return None
        signed = {name for peer in (slow, other, down) for name in [peer.label] if peer.policy_signed(json.loads(rows[0][0]))}
        return SQL_TRUE not in rows[0][1:], signed

    print("-- twelve messages, and a policy server that takes two seconds")
    there, carol = guarded(slow)
    # The rooms of a transaction are worked through by their IDs.
    while True:
        beside, carol_there = RoomThere.made(far, hs, alice, "carol")
        if beside.room_id > there.room_id:
            break
    takes(slow, 2)
    many = [there.say(carol, f"slow {n}") for n in range(12)]
    behind = beside.say(carol_there, "behind them")
    took = {}

    def transaction():
        took["all"] = send(*((there, i) for i in many), (beside, behind))

    working = threading.Thread(target=transaction)
    working.start()
    time.sleep(0.3)
    begun = time.monotonic()
    st, r = hs.req("PUT", f"{API}/rooms/{quote(there.room_id)}/send/m.room.message/a1", {"msgtype": "m.text", "body": "Alice"}, alice)
    waited = time.monotonic() - begun
    check(st == 200 and waited < 3, f"Alice waits for the signature of her own message alone ({st}, {waited:.1f} s)")
    working.join()
    check(took["all"] < 14, f"the transaction takes {took['all']:.1f} s")
    said = there.said()
    check([body for body in said if body != "Alice"] == [f"slow {n}" for n in range(12)] and "Alice" in said, f"all are there, in their order ({said})")
    check(beside.said() == ["behind them"], "and so is the one in the other room")
    check({str(kept(i)) for i in many} == {str((True, {"slow"}))}, "each with its signature")
    asked = [pdu["content"].get("body") for pdu in slow.policy_asked()]
    check(sorted(asked) == sorted(["Alice", *(f"slow {n}" for n in range(12))]), f"each was asked about once ({len(asked)})")

    print("-- what is not asked about")
    there.look()
    takes(slow, 0)
    new = there.say(carol, "new")
    gone = there.say(f"@nobody:{far.name}", "I am not in the room")
    send((there, many[0]), (there, many[1]), (there, new), (there, gone))
    asked = [pdu["content"].get("body") for pdu in slow.policy_asked()]
    check(asked == ["new"], f"neither what is here nor what may not be sent ({asked})")
    there.last = new
    dave = f"@dave:{far.name}"
    came = there.member(dave, "join")
    hello = there.say(dave, "hello")
    slow.policy_requests.clear()
    send((there, came), (there, hello))
    asked = [pdu["type"] for pdu in slow.policy_asked()]
    check(asked == ["m.room.member", "m.room.message"] and kept(hello) == (True, {"slow"}),
          f"somebody comes and says something in one transaction: both are signed ({asked}, {kept(hello)})")

    print("-- somebody who comes in with eleven messages")
    there.look(), beside.look()
    takes(slow, 2)
    erin, frank = f"@erin:{far.name}", f"@frank:{far.name}"
    came = there.member(erin, "join")
    many = [there.say(erin, f"erin {n}") for n in range(11)]
    behind = beside.say(carol_there, "behind her")
    took = send((there, came), *((there, i) for i in many), (beside, behind))
    asked = len(slow.policy_asked())
    check(took < 14 and asked == 12 and {str(kept(i)) for i in [came, *many]} == {str((True, {"slow"}))}, f"are asked about side by side ({took:.1f} s, {asked})")
    check([body for body in there.said() if "erin" in body] == [f"erin {n}" for n in range(11)] and beside.said()[-1] == "behind her",
          "they are there in their order, and so is the one in the other room")
    takes(slow, 0)
    slow.policy_mode = "refuse"
    came = there.member(frank, "join")
    many = [there.say(frank, f"frank {n}") for n in range(11)]
    send((there, came), *((there, i) for i in many))
    asked = len(slow.policy_asked())
    check(asked == 1 and {str(kept(i)) for i in [came, *many]} == {str((False, set()))} and frank not in there.joined(),
          f"when he is refused, nobody is asked about his messages ({asked}, {kept(came)}, {kept(many[0])})")

    print("-- refusals")
    slow.policy_mode = "refuse"
    slow.policy_requests.clear()
    refused = [there.say(carol, f"refused {n}") for n in range(8)]
    send(*((there, i) for i in refused))
    asked = len(slow.policy_asked())
    check({str(kept(i)) for i in refused} == {str((False, set()))} and asked == 8, f"stand after one question each ({asked})")
    check(not any("refused" in body for body in there.said()), "and nobody sees those messages")

    print("-- another policy server in between")
    takes(slow, 0), takes(other, 0)
    there.look()
    first = there.say(carol, "under the first")
    change = there.write(carol, "m.room.policy", other.policy_content(), state_key="")
    second = [there.say(carol, f"under the second {n}") for n in range(3)]
    send(*((there, i) for i in (first, change, *second)))
    check(kept(first) == (True, {"slow"}) and kept(change) == (True, set()), f"what came before has the signature of the first ({kept(first)}, {kept(change)})")
    check({str(kept(i)) for i in second} == {str((True, {"other"}))}, f"what comes after it that of the second ({[kept(i) for i in second]})")
    slow.policy_mode = "refuse"
    back = there.write(carol, "m.room.policy", slow.policy_content(), state_key="")
    third = there.say(carol, "signed by who does not matter any more")
    send((there, back), (there, third))
    check(kept(third) == (False, set()), f"and back to the first, which refuses: a signature of the second does not help ({kept(third)})")

    print("-- one that takes one event at a time")
    there, carol = guarded(other)
    takes(other, 1, one_at_a_time=True)
    many = [there.say(carol, f"queue {n}") for n in range(14)]
    took = send(*((there, i) for i in many))
    check(there.said() == [f"queue {n}" for n in range(14)], f"no message is lost ({len(there.said())} of 14, {took:.1f} s)")

    print("-- one that is down")
    there, carol = guarded(down)
    takes(down, 8)
    many = [there.say(carol, f"lost {n}") for n in range(12)]
    took = send(*((there, i) for i in many))
    time.sleep(4)
    asked = len(down.policy_asked())
    check(took < 8 and asked == 1 and {str(kept(i)) for i in many} == {str((False, set()))}, f"is asked once, and not waited for again ({asked}, {took:.1f} s)")


if __name__ == "__main__":
    run_lab(["far", "slow", "other", "down"], run)
