#!/usr/bin/env python3
"""A state of which a part cannot be fetched is not the state of the room.

After a gap the state comes from another server: a list of event IDs, and then the events that are
not here, one by one. On a throwaway server with mock servers:

  * when one of those events cannot be had for a reason that passes (too many requests, an error of
    the server, a connection that breaks, a key that cannot be fetched now), what comes after the
    gap waits. The next event brings the room up to date, and what had arrived is not
    fetched again;
  * a server that does not answer for its keys is such a reason also when the notary answers that it
    has none. What rests on an event of that server waits with it, and when the room goes on without
    them after a while, a warning names each, and a later look at that state brings them in. An event
    with a wrong signature, or without one, is left out at once;
  * a server to which nothing has got through for more than a day is not waited for: the room goes on
    at once, with the same warnings, and a later look at that state brings in what belongs to it. It
    is waited for when it has been failing for an hour, or when nothing was ever sent to it;
  * a room does not wait for ever when the state lacks another such event each time;
  * in a quiet room, where no next event comes, this server asks again by itself for what had to
    wait, also after a restart, and when the other server could not say what came before it, but
    not a server that the room shuts out by then, nor about a room that nobody here is in;
  * an event that the other server does not have is left out at once, and one that stays out of
    reach after a while: the room goes on;
  * the depth that is written in the events does not count: a state, an auth chain and a page of
    history are whole when it is the same everywhere, or runs backwards.

Needs what scripts/fedlab.py needs. Takes about two minutes.

Usage: scripts/partialstatetest.py
"""
import re, socket, time

from fedlab import RoomThere, base, changed, check, run_lab, wait_for

RETRY_SECS = 2
# How long an event that cannot be had holds up a room: five times as long.
PATIENCE = 5 * RETRY_SECS
# How long a server is not asked again for keys that it did not give.
KEY_PAUSE = 5
NO_KEYS = 503, {"errcode": "M_UNKNOWN", "error": "mock"}
HAS_NONE = 200, {"server_keys": []}
LABELS = "far", "late", "quiet", "silent", "mute", "gone"


def hang_up(handler):
    handler.close_connection = True
    try:
        handler.connection.shutdown(socket.SHUT_RDWR)
    except OSError:
        pass


def fails(status, code="M_UNKNOWN"):
    return lambda handler: handler.answer(status, {"errcode": code, "error": "mock"})


def failing(server, hours):
    """Nothing that is sent to it has got through for so long; the next try is an hour away."""
    now = int(time.time() * 1000)
    changed(f"INSERT INTO {base('federation_destinations')} (destination, failure_ts, retry_last_ts, retry_interval_ms)"
            f" VALUES ('{server.name}', {now - hours * 3_600_000}, {now}, 3600000)")


def run(hs, peers):
    # The first is the notary too.
    far, late, quiet, silent, mute, gone = (peers[label] for label in LABELS)
    notary = [NO_KEYS]
    far.routes.append((re.compile(r"/_matrix/key/v2/query/"), lambda handler, _match: handler.answer(*notary[0])))
    alice, a = hs.register("alice")
    fresh = lambda *others: RoomThere.made(far, hs, a, "bob", *others)
    new = f"@new:{far.name}"

    print("-- a part that cannot be had now")
    for how, instead in (("too many requests", fails(429, "M_LIMIT_EXCEEDED")), ("an error", fails(503)), ("no answer", hang_up)):
        there, bob, mal = fresh("mal")
        ban, join = there.member(bob, "ban", mal), there.member(new, "join")
        there.say(bob, "in the gap")
        there.instead[("event", ban)] = instead
        took = there.after_gap(bob)
        check(bool(took.get("error")) and there.here() == there.state, f"{how}: what comes after the gap waits ({str(took)[:100]})")
        check(there.count("event", join) == 1, f"{how}: the rest of the state is fetched")
        there.instead.clear()
        there.asked.clear()
        took = there.push(there.say(bob, "next"))
        check(took == {} and there.here() == there.after[there.last], f"{how}: the next event brings all of it ({took})")
        check((there.count("event", ban), there.count("event", join)) == (1, 0), f"{how}: only what was missing is fetched again")
        check(there.said()[-3:] == ["just after the gap", "pushed", "next"], f"{how}: and what was said ({there.said()})")
        there.push(there.say(mal, "mal", auth=there.before[ban]))
        check("mal" not in there.said(), f"{how}: who was banned in the gap is not heard")

    def with_silent(server):
        """Two users of a server that does not answer for its keys came in during a gap, and one of
        them was banned in it. What the server says of the event after the gap."""
        server.keys_answer = NO_KEYS
        there, bob = fresh()
        lou, rae = f"@lou:{server.name}", f"@rae:{server.name}"
        joins = [there.member(user, "join", by=server) for user in (lou, rae)]
        ban = there.member(bob, "ban", rae)
        there.member(new, "join")
        there.gap = there.say(bob, "in the gap")
        return there, bob, lou, rae, [*joins, ban], there.after_gap(bob)

    print("-- a key that cannot be fetched now")
    for server, how, answer in ((late, "no notary answers", NO_KEYS), (quiet, "the notary has none", HAS_NONE)):
        notary[0] = answer
        there, bob, lou, rae, events, took = with_silent(server)
        check(bool(took.get("error")) and there.here() == there.state, f"{how}: what comes after the gap waits ({str(took)[:100]})")
        server.keys_answer = None
        time.sleep(KEY_PAUSE)
        took = there.push(there.say(bob, "next"))
        check(took == {} and there.here() == there.after[there.last], f"{how}: the next event brings all of it ({took})")
        took = there.push(there.say(lou, "lou", by=server))
        check(took == {} and "lou" in there.said(), f"{how}: and who came in during the gap is heard ({took})")
        there.push(there.say(rae, "rae", by=server, auth=there.before[events[2]]))
        check("rae" not in there.said(), f"{how}: who was banned in it is not")

    failing(silent, hours=1)
    there, bob, lou, rae, events, took = with_silent(silent)
    check(bool(took.get("error")), f"a server that stays silent: the room waits ({str(took)[:100]})")
    came = wait_for(lambda: new in there.joined(), 3 * PATIENCE)
    check(came and lou not in there.joined(), f"but not for good ({came})")
    warned = hs.log_lines("going on without an event of the state after a gap")
    named = [any(event in line for line in warned) for event in events]
    check(named == [True] * 3, f"the log names what is left out, the ban too ({named})")
    silent.keys_answer = None
    time.sleep(KEY_PAUSE)
    # The same gap once more. What was told of the state there was not all of it.
    took = there.after_gap(bob, there.gap)
    state = there.here()
    here = [state.get(("m.room.member", user)) for user in (lou, rae)]
    check(took == {} and here == [events[0], events[2]], f"its server answers: they come in with the next look at that state ({took}, {here})")

    print("-- a server that has been gone for long")
    failing(gone, hours=30)
    for server in (gone, mute):
        for how in ("its own event", "the ban of its user"):
            there, bob = fresh()
            server.keys_answer = NO_KEYS
            rae = f"@rae:{server.name}"
            there.member(new, "join")
            at_gap = there.member(rae, "join", by=server)
            if how != "its own event":
                at_gap = there.member(bob, "ban", rae)
            took = there.after_gap(bob)
            if server is mute:
                check(bool(took.get("error")) and there.here() == there.state, f"{how} at the gap, nothing known of the server: the room waits ({str(took)[:100]})")
                continue
            joined = there.joined()
            check(took == {} and new in joined and rae not in joined, f"{how} at the gap: the room goes on at once ({took})")
            check(any(at_gap in line for line in hs.log_lines("going on without an event of the state after a gap")), f"{how}: and the log names it")
    there, bob, lou, rae, events, took = with_silent(gone)
    joined = there.joined()
    check(took == {} and new in joined and lou not in joined, f"in the state after the gap: the room goes on at once ({took})")
    warned = hs.log_lines("going on without an event of the state after a gap")
    named = [any(event in line for line in warned) for event in events]
    check(named == [True] * 3, f"the log names what is left out ({named})")
    gone.keys_answer = None
    time.sleep(KEY_PAUSE)
    took = there.after_gap(bob, there.gap)
    state = there.here()
    here = [state.get(("m.room.member", user)) for user in (lou, rae)]
    check(took == {} and here == [events[0], events[2]], f"its server answers after all: they come in with the next look at that state ({took}, {here})")

    print("-- a signature that is wrong, or that is not there")
    for how, server in (("wrong", quiet), ("not there", mute)):
        there, bob = fresh()
        join = there.member(f"@eve:{server.name}", "join", by=server)
        if server is quiet:
            there.events[join]["signatures"][server.name]["ed25519:k1"] = server.sign({"something": "else"})
        else:
            server.keys_answer = NO_KEYS
            there.events[join]["signatures"][server.name] = {}
        there.member(new, "join")
        there.say(bob, "in the gap")
        took = there.after_gap(bob)
        joined = there.joined()
        check(took == {} and new in joined and f"@eve:{server.name}" not in joined, f"{how}: that event is left out at once ({took})")

    print("-- another part that cannot be had, each time")
    there, bob = fresh()
    began, waited, n = time.monotonic(), 0, 0
    while waited < 4 * PATIENCE:
        there.member(f"@user{n}:{mute.name}", "join", by=mute)
        there.say(bob, "in the gap")
        took = there.after_gap(bob)
        waited, n = time.monotonic() - began, n + 1
        if took == {}:
            break
        time.sleep(PATIENCE / 5)
    check(took == {} and n > 2 and waited > PATIENCE, f"the room goes on after {waited:.0f} s and {n} of them ({took})")

    print("-- nothing else is said")
    for how, kind, answer in (("the state", "state_ids", fails(503)), ("a part of it", "ban", fails(429, "M_LIMIT_EXCEEDED")), ("what came before", "missing", hang_up)):
        there, bob, mal = fresh("mal")
        ban = there.member(bob, "ban", mal)
        there.say(bob, "in the gap")
        there.instead[("event", ban) if kind == "ban" else kind] = answer
        took = there.after_gap(bob)
        check(bool(took.get("error")) and there.here() == there.state, f"{how} cannot be had: the last message waits ({str(took)[:100]})")
        if kind == "ban":
            hs.stop()
            hs.start()
        there.instead.clear()
        came = wait_for(lambda: there.said()[-2:] == ["just after the gap", "pushed"], 15)
        check(came and there.here() == there.after[there.last], f"{how}: it comes by itself later ({there.said()})")
        there.asked.clear()
        time.sleep(3 * RETRY_SECS)
        check(there.count("event", there.last) == 0, f"{how}: and is not asked for again")

    for how, method, path, body in (
        ("shut out by then", "PUT", "state/m.room.server_acl/", {"allow": ["*"], "deny": ["127.0.0.1"], "allow_ip_literals": True}),
        ("nobody here is in the room any more", "POST", "leave", {}),
    ):
        there, bob = fresh()
        there.say(bob, "in the gap")
        there.instead["state_ids"] = fails(503)
        took = there.after_gap(bob)
        check(bool(took.get("error")), f"{how}: the last message waits ({str(took)[:100]})")
        st, r = hs.req(method, f"{there._path}/{path}", body, a)
        assert st == 200, (st, r)
        # A try that was under way ends.
        time.sleep(RETRY_SECS)
        there.instead.clear()
        there.asked.clear()
        time.sleep(4 * RETRY_SECS)
        check(there.count("event") == 0 and "pushed" not in there.said(), f"{how}: that server is not asked again ({there.asked})")

    print("-- a part that cannot be had at all")
    there, bob, mal = fresh("mal")
    ban = there.member(bob, "ban", mal)
    there.member(new, "join")
    there.say(bob, "in the gap")
    there.instead[("event", ban)] = fails(404, "M_NOT_FOUND")
    took = there.after_gap(bob)
    check(took == {} and new in there.joined(), f"the other server does not have it: the room goes on ({took})")
    there, bob, mal = fresh("mal")
    ban = there.member(bob, "ban", mal)
    there.member(new, "join")
    there.say(bob, "in the gap")
    there.instead[("event", ban)] = fails(503)
    took = there.after_gap(bob)
    check(bool(took.get("error")), f"it is out of reach: the room waits ({str(took)[:100]})")
    time.sleep(PATIENCE + 1)
    took = there.push(there.say(bob, "next"))
    check(took == {} and new in there.joined(), f"but not for good ({took})")

    print("-- depths that say nothing")
    for how, depths in (("all the same", [7] * 40), ("backwards", range(90, 50, -1))):
        there, bob = fresh()
        depth = iter(depths)
        there.write(bob, "m.room.power_levels", {"users": {alice: 100, bob: 100}, "users_default": 1}, state_key="", depth=next(depth))
        there.write(bob, "m.room.join_rules", {"join_rule": "public", "n": 1}, state_key="", depth=next(depth))
        for _ in range(4):
            there.member(new, "join", depth=next(depth))
        there.say(bob, "in the gap", depth=next(depth))
        took = there.after_gap(bob)
        check(took == {} and there.here() == there.after[there.last], f"{how}: the state is whole ({took}, {there.here().items() ^ there.after[there.last].items()})")
        # What the state does not have, but the events in it rest on.
        there, bob = fresh()
        old = there.state
        for n in range(5):
            there.say(bob, f"history {n}", depth=next(depth))
            there.member(f"@h{n}:{far.name}", "join", depth=next(depth))
            there.say(f"@h{n}:{far.name}", f"h{n}", depth=next(depth))
        took = there.after_gap(bob)
        there.most = 100
        said = there.said()
        expected = [text for n in range(5) for text in (f"history {n}", f"h{n}")]
        check(took == {} and [text for text in said if text.startswith("h")] == expected, f"{how}: the history is whole and in its order ({said})")
        check(old != there.here() == there.after[there.last], f"{how}: and so is the state")
    check(hs.proc.poll() is None, "the server is still running")


if __name__ == "__main__":
    run_lab(list(LABELS), run, f"unchecked_event_retry_secs = {RETRY_SECS}")
