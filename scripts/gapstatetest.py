#!/usr/bin/env python3
"""The state of a room after an event that is missing here.

What another server tells of the state at an event is the state before it (`/state_ids`), and what
the missing event itself changes is added to that. On a throwaway server with mock servers that know
the true state at every event:

  * a page of history that starts just after someone's join has that person's messages, and other
    servers get the right state there;
  * a gap that ends just after a ban, a leave, a join, new power levels or a topic: all of them hold,
    and who was banned is not heard any more. It costs one request for the event and one for the
    state;
  * the same with several events missing, on two branches;
  * an event that builds on a state event which is here without its place in the room;
  * a missing event that was not allowed, or that its server never signed, changes nothing, and the
    room goes on after it; so does a message that nobody can verify any more;
  * when the missing event cannot be had, its state is not made up: what comes after it waits;
  * a missing event of another room ends it;
  * an event that is part of the state and turns out not to be allowed in its place is still good
    for the events that rest on it, without a restart.

Needs what scripts/fedlab.py needs. Takes about twenty seconds.

Usage: scripts/gapstatetest.py
"""
import urllib.parse

from fedlab import RoomThere, check, run_lab

q = lambda text: urllib.parse.quote(text, safe="")


def run(hs, peers):
    far, gone = peers["far"], peers["gone"]
    alice, a = hs.register("alice")
    fresh = lambda *others: RoomThere.made(far, hs, a, "bob", *others)

    print("-- a page of history that starts after a join")
    there, bob = fresh()
    carol = f"@carol:{far.name}"
    for n in range(3):
        there.say(bob, f"bob {n}")
    join = there.member(carol, "join")
    first = there.say(carol, "carol 0")
    for n in range(1, 6):
        there.say(carol, f"carol {n}")
    there.most = 1
    check(there.push(there.last) == {}, "the newest message is taken")
    there.most = 4
    seen = there.said()
    check([t for t in seen if t.startswith("carol")] == [f"carol {n}" for n in range(6)], f"paging back gives all that carol said ({seen})")
    check([t for t in seen if t.startswith("bob")] == [f"bob {n}" for n in range(3)], "and what came before she joined")
    st, r = far.fed(hs.fed, "GET", f"/_matrix/federation/v1/state_ids/{q(there.room_id)}?event_id={q(first)}")
    check(st == 200 and set(r["pdu_ids"]) == set(there.before[first].values()), f"another server is told that she was in the room at her first message ({st}, {join in r.get('pdu_ids', [])})")

    print("-- a gap that ends after a change of the state")
    for what in ("ban", "leave", "join", "power", "topic"):
        there, bob, mal = fresh("mal")
        new = f"@new:{far.name}"
        there.say(bob, "in the gap")
        if what == "ban":
            change = there.member(bob, "ban", mal)
        elif what == "leave":
            change = there.member(mal, "leave")
        elif what == "join":
            change = there.member(new, "join")
        elif what == "power":
            change = there.write(bob, "m.room.power_levels", {"users": {alice: 100, bob: 100}, "events_default": 50}, state_key="")
        else:
            change = there.write(bob, "m.room.topic", {"topic": "new"}, state_key="")
        took = there.after_gap(bob)
        check(took == {} and there.here() == there.after[there.last], f"{what}: it holds after the gap ({took})")
        asked = (there.count("event", change), there.count("state_ids"))
        check(asked == (1, 1), f"{what}: the event is asked for once, and so is the state {asked}")
        # Its server goes on as if nothing had happened.
        for prev, told in ((there.pushed, "after it"), (there.events[change]["prev_events"][0], "from before it")):
            heard = there.say(mal, f"mal {told}", [prev], auth=there.before[change])
            there.push(heard)
        expected = {"ban": [], "power": [], "leave": []}.get(what, ["mal after it", "mal from before it"])
        got = [text for text in there.said() if text.startswith("mal")]
        check(got == expected, f"{what}: what mal says next is {'heard' if expected else 'not heard'} ({got})")

    print("-- two branches that are both missing")
    there, bob, mal, eve = fresh("mal", "eve")
    last = there.last
    one = there.member(bob, "ban", mal, [last])
    two = there.write(bob, "m.room.topic", {"topic": "new"}, [last], state_key="")
    took = there.after_gap(bob, one, two)
    check(took == {} and there.here() == there.after[there.last], f"what either changes holds ({took})")
    check(there.count("event", one) == there.count("event", two) == 1 and there.count("state_ids") == 2, "with one request each")

    print("-- an event after a state event that is here without its place")
    there, bob = fresh()
    dan = f"@dan:{far.name}"
    join = there.member(dan, "join")
    there.say(bob, "in the gap")
    took = there.after_gap(bob)
    check(took == {} and dan in there.joined(), f"dan came in during a gap ({took})")
    there.asked.clear()
    took = there.push(there.say(dan, "dan speaks", [join]))
    check(took == {} and "dan speaks" in there.said(), f"his message right after his join is heard ({took})")
    check(there.count("state_ids") == 0, "without asking for a state that is known here")
    there.say(bob, "in the gap")
    left = there.member(dan, "leave")
    took = there.after_gap(bob)
    check(took == {} and there.here() == there.after[there.last], f"and that he left in the next one is known ({took})")
    there.push(there.say(dan, "dan is gone", [left], auth=there.before[left]))
    check("dan is gone" not in there.said(), "what he says after that is not heard")

    print("-- a missing event that does not count")
    there, bob, mal = fresh("mal")
    bad = there.write(mal, "m.room.topic", {"topic": "mal was here"}, state_key="")
    there.after[bad] = there.before[bad]
    took = there.after_gap(bob)
    check(took == {} and there.here() == there.after[there.last], f"one that was not allowed: the room goes on without it ({took})")
    there, bob, mal = fresh("mal")
    bad = there.member(bob, "ban", mal)
    there.after[bad] = there.before[bad]
    there.events[bad]["signatures"][far.name]["ed25519:k1"] = far.sign({"something": "else"})
    took = there.after_gap(bob)
    check(took == {} and there.here() == there.after[there.last], f"one with a signature that is wrong: also ({took})")

    print("-- a missing event of a server that is gone")
    there, bob = fresh()
    gus = f"@gus:{gone.name}"
    there.say(gus, "gus", by=gone)
    took = there.after_gap(bob)
    check(took == {} and there.here() == there.after[there.last], f"its message: the room goes on ({took})")
    there, bob = fresh()
    there.member(gus, "join", by=gone)
    took = there.after_gap(bob)
    check(bool(took.get("error")), f"its join: what comes after it waits ({took})")

    print("-- a missing event that cannot be had")
    there, bob, mal = fresh("mal")
    ban = there.member(bob, "ban", mal)
    for how, status in (("not found", 404), ("an error", 500)):
        there.instead[("event", ban)] = lambda handler, status=status: handler.answer(status, {"errcode": "M_UNKNOWN", "error": "mock"})
        took = there.after_gap(bob, ban)
        now = there.here()
        check(bool(took.get("error")) and now == there.state, f"{how}: what comes after it is not taken ({str(took)[:120]})")
    there.instead.clear()
    took = there.push(there.say(bob, "again"))
    check(took == {} and there.here() == there.after[there.last], f"once it can be had it all comes in ({took})")

    print("-- a missing event of another room")
    elsewhere, _ = fresh()
    other = elsewhere.say(bob, "elsewhere")
    there, bob = fresh()
    there.before[other] = there.state
    took = there.after_gap(bob, other)
    check(bool(took.get("error")) and there.here() == there.state, f"what names it is not taken ({str(took)[:120]})")

    print("-- a state event that is not allowed in its place")
    there, bob = fresh()
    base, zed = there.last, f"@zed:{far.name}"
    there.member(dan, "join")
    invite = there.member(dan, "invite", zed, [base], auth=there.after[there.last])
    there.say(bob, "in the gap", [there.last])
    there.after[there.last] = there.before[there.last] = {**there.after[there.last], ("m.room.member", zed): invite}
    took = there.after_gap(bob)
    check(took == {} and invite in there.here().values(), f"it came in as part of the state ({took})")
    there.push(invite)
    took = there.push(there.member(zed, "join", prevs=[there.pushed]))
    now = zed in there.joined()
    check(took == {} and now, f"who was invited by it can still come in ({took}, {now})")
    check(hs.proc.poll() is None, "the server is still running")


def configured(hs, peers):
    # A server whose keys nobody has.
    peers["gone"].httpd.shutdown()
    peers["gone"].httpd.server_close()
    run(hs, peers)


if __name__ == "__main__":
    run_lab(["far", "gone"], configured)
