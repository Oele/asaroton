#!/usr/bin/env python3
"""What could not be checked of the state after a gap comes in later.

A server passes on what comes after a gap, and what the state of the room is there. Part of that
state was written on another server, which does not answer for its keys, and a notary has none of
it, or does not answer either. After a while the room goes on without that part: somebody who came
in, a moderator, whom that one banned and put out, and the topic. On a throwaway server with mock
servers:

  * once that server answers and sends something, all of it is in the room: who was banned is not
    heard any more, a user of this server who was put out is told, and what was refused for want of
    it is accepted. One event of this server brings it in;
  * so it goes in a quiet room, in which nothing comes, and after a restart, also when a client that
    read back brought a part of it meanwhile. What was refused for good reason stays refused;
  * a topic that is newer stays, and a ban holds also against who left and joined since;
  * so it goes also when the first event after the gap is refused;
  * after a second gap that has the same in it, nothing is sent for what is there already;
  * a second gap brings what nothing waits for any more, also what was refused meanwhile;
  * when many servers begin to answer, one after another, this server does not send an event for
    each.

Needs what scripts/fedlab.py needs. Takes about six minutes, for the pauses. Runs on every storage
(ASAROTON_LAB_BACKEND).

Usage: scripts/latestatetest.py [--keep]
"""
import re
import time

from fedlab import RoomThere, changed, check, run_lab, wait_for
from partialstatetest import HAS_NONE, KEY_PAUSE, NO_KEYS, PATIENCE, RETRY_SECS

TIE = "org.matrix.dummy_event"
MEMBER = "m.room.member"
TOPIC = "m.room.topic", ""
# The tries for what waits: after the first pause, and then after pauses that are four times as long.
TRIES = [RETRY_SECS * n for n in (1, 5, 21, 85)]
MANY = [f"many{n}" for n in range(5)]


def run(hs, peers):
    # The first is the notary too.
    far = peers["far"]
    notary = [NO_KEYS]
    far.routes.append((re.compile(r"/_matrix/key/v2/query/"), lambda handler, _match: handler.answer(*notary[0])))
    alice, a = hs.register("alice")
    carol, c = hs.register("carol")

    def ties(there):
        """How many events this server sent to the room that say nothing."""
        pdus = [pdu for request in far.requests() for pdu in request["body"].get("pdus", ())]
        return sum(pdu["type"] == TIE and pdu["room_id"] == there.room_id for pdu in pdus)

    def goes_on(there, bob, **first):
        """Pushes what comes after the gap. The room waits, and then it goes on."""
        took = there.after_gap(bob, **first)
        waited = bool(took.get("error"))
        return waited and wait_for(lambda: there.pushed in seen(there), 4 * PATIENCE)

    def seen(there):
        return [e["event_id"] for e in hs.req("GET", f"{there._path}/messages?dir=b&limit=100", None, a)[1]["chunk"]]

    def brought_together(there):
        """Alice writes something: that comes after what is known here from before the gap, and after
        what came since. Returns its ID."""
        body = {"msgtype": "m.text", "body": "from here"}
        st, r = hs.req("PUT", f"{there._path}/send/m.room.message/{time.time_ns()}", body, a)
        assert st == 200, (st, r)
        return r["event_id"]

    def without(server):
        """A room that went on without what users of a server did in a gap. Returns what that is, by
        its place in the state."""
        server.keys_answer = NO_KEYS
        there, bob, mal, tim = RoomThere.made(far, hs, a, "bob", "mal", "tim")
        st, r = hs.req("POST", f"{there._path}/join", {}, c)
        assert st == 200, (st, r)
        there.look()
        lou, mod = f"@lou:{server.name}", f"@mod:{server.name}"
        late = {(MEMBER, user): there.member(user, "join", by=server) for user in (lou, mod)}
        there.write(bob, "m.room.power_levels", {"users": {alice: 100, bob: 100, mod: 50}}, state_key="")
        late[MEMBER, mal] = there.member(mod, "ban", mal, by=server)
        late[MEMBER, carol] = there.member(mod, "leave", carol, by=server)
        # Its own signature can be checked, and that of what it rests on cannot.
        there.member(f"@pat:{server.name}", "join", by=server)
        late[MEMBER, f"@pat:{server.name}"] = there.member(bob, "ban", f"@pat:{server.name}")
        # Tim has no power for this. The state there has it all the same, on no branch that a client
        # comes by when it reads back.
        last = there.last
        there.refused = there.write(tim, "m.room.name", {"name": "of tim"}, state_key="")
        there.last, there.after[last] = last, there.after[there.refused]
        late[TOPIC] = there.write(mod, "m.room.topic", {"topic": "late"}, state_key="", by=server)
        there.say(bob, "in the gap")
        went = goes_on(there, bob)
        check(went and not has(there, late), "the room waits, and goes on without what cannot be checked")
        return there, bob, mal, tim, lou, late

    def first_refused(server):
        """A room that went on without a join in a gap. The first event after that is refused: its
        sender is not in the room."""
        server.keys_answer = NO_KEYS
        there, bob = RoomThere.made(far, hs, a, "bob")
        lou = f"@lou:{server.name}"
        late = {(MEMBER, lou): there.member(lou, "join", by=server)}
        there.say(bob, "in the gap")
        went = goes_on(there, bob, first=f"@nobody:{far.name}")
        refused = "just after the gap" not in there.said()
        check(went and refused and not has(there, late), "a room goes on after an event that is refused")
        return there, late

    def refused(there, late):
        """Which of the late events, and of the one without the power for it, are stored as refused."""
        ids = ", ".join(f"'{event}'" for event in (*late.values(), there.refused))
        rows = hs.query(f"SELECT event_id FROM events WHERE rejected AND event_id IN ({ids})")
        return {row[0] for row in rows}

    def has(there, late):
        state = there.here()
        return [place for place, event in late.items() if state.get(place) == event]

    def comes(there, late, timeout):
        return wait_for(lambda: len(has(there, late)) == len(late), timeout, 0.2)

    def answers(server):
        server.keys_answer = None
        time.sleep(KEY_PAUSE)

    def out_of(there, user, token, since):
        """Whether the user is told that they are out of the room."""
        st, r = hs.req("GET", f"/_matrix/client/v3/sync?timeout=0&since={since}", None, token)
        return there.room_id in r.get("rooms", {}).get("leave", {})

    for label, how, answer in (("first", "no notary answers", NO_KEYS), ("second", "the notary has none", HAS_NONE)):
        print(f"-- {how}, and later the server says something")
        notary[0], server = answer, peers[label]
        there, bob, mal, tim, lou, late = without(server)
        ours, last = brought_together(there), there.last
        took = there.push(there.say(mal, "mal goes on", [ours], auth=there.state))
        check(took == {} and "mal goes on" in there.said(), f"who was banned is heard as long as nothing is known of it ({took})")
        there.last = last
        since = hs.req("GET", "/_matrix/client/v3/sync?timeout=0", None, c)[1]["next_batch"]
        answers(server)
        before = ties(there)
        there.push(there.say(lou, "lou is here", by=server))
        check(comes(there, late, 15), f"all of it is in the room ({len(has(there, late))} of {len(late)})")
        check(wait_for(lambda: "lou is here" in there.said(), 5), "and so is what was refused for want of it")
        last = there.last
        there.push(there.say(mal, "mal once more", [ours], auth=there.state))
        check("mal once more" not in there.said(), "who was banned is not heard any more")
        there.last = last
        check(carol not in there.joined() and out_of(there, carol, c, since), "a user of this server is told that they are out")
        time.sleep(2 * RETRY_SECS)
        check(ties(there) - before == 1, f"one event of this server brought it ({ties(there) - before})")

        print("-- a second gap, with the same in it")
        before, asked = ties(there), len(there.asked)
        there.member(f"@new:{far.name}", "join")
        there.say(bob, "in the second gap")
        took = there.after_gap(bob)
        check(took == {} and f"@new:{far.name}" in there.joined(), f"nothing has to wait ({took}, {there.asked[asked:]})")
        check(len(has(there, late)) == len(late) and ties(there) == before, "what is there stays, and nothing is sent")

    print("-- in a quiet room, against what came since")
    server = peers["third"]
    other, others = first_refused(server)
    there, bob, mal, tim, lou, late = without(server)
    brought_together(there)
    # The new topic has to rest on the power levels that the late one rests on.
    there.look()
    left = there.member(mal, "leave")
    back = there.member(mal, "join")
    newer = there.write(bob, "m.room.topic", {"topic": "newer"}, state_key="")
    took = there.push(left, back, newer)
    check(took == [{}, {}, {}], f"who was banned comes back, and there is a new topic ({took})")
    here = there.here()
    check((here[MEMBER, mal], here[TOPIC]) == (back, newer), "both are in the state")
    server.keys_answer = None
    rest = {place: event for place, event in late.items() if place not in ((MEMBER, mal), TOPIC)}
    check(comes(there, rest, TRIES[2] + 15), f"the rest comes by itself ({len(has(there, rest))} of {len(rest)})")
    check(comes(other, others, TRIES[3] + 15), "and so it does in the other room")
    here = there.here()
    # The topic that is there was written after the late one.
    check(here[TOPIC] == newer, "the newer topic stays")
    check(here[MEMBER, mal] == late[MEMBER, mal], "a ban that nobody took back holds, also against who left and joined")

    print("-- after a restart")
    server = peers["fourth"]
    other, others = first_refused(server)
    there, bob, mal, tim, lou, late = without(server)
    pat = f"@pat:{server.name}"
    ban = late[MEMBER, pat]

    there.most = 20
    check(wait_for(lambda: there.said() and refused(there, late) == {ban, there.refused}, 15), "a client that reads back brings the ban that cannot be judged yet")
    hs.stop()
    hs.start()
    there.asked.clear()
    check(wait_for(lambda: there.count("state_ids"), TRIES[2] + 15), "the state is asked for once more")
    time.sleep(RETRY_SECS)
    server.keys_answer = None
    check(comes(there, late, TRIES[2] + 15), f"all of it comes by itself ({len(has(there, late))} of {len(late)})")
    check(comes(other, others, TRIES[3] + 15), "and so it does in the other room")
    check(refused(there, late) == {there.refused}, "only what was refused for good reason stays so")
    check(there.count("state_ids") == 1, f"the server that told the state is asked for it once more ({there.count('state_ids')})")
    there.look()
    unban = there.member(bob, "leave", pat)
    check(there.push(unban) == {} and there.here()[MEMBER, pat] == unban, "what cites the ban is accepted")
    check(there.count("event", there.refused) == 1, f"what was refused is looked at once ({there.count('event', there.refused)})")

    print("-- nothing waits any more, and there is a second gap")
    server = peers["sixth"]
    there, bob, mal, tim, lou, late = without(server)
    pat = f"@pat:{server.name}"
    ban = late[MEMBER, pat]
    there.most = 20
    check(wait_for(lambda: there.said() and refused(there, late) == {ban, there.refused}, 15), "a client that reads back brings the ban that cannot be judged yet")
    hs.stop()
    changed("DELETE FROM events_awaiting_auth")
    hs.start()
    answers(server)
    there.say(bob, "in the second gap")
    took = there.after_gap(bob)
    check(took == {} and len(has(there, late)) == len(late), f"all of it comes with the state there ({took}, {len(has(there, late))} of {len(late)})")
    check(refused(there, late) == {there.refused}, "only what was refused for good reason stays so")
    asked = [there.count("event", event) for event in (ban, there.refused)]
    check(asked == [0, 0], f"what is here already is not asked for ({asked})")

    print("-- two gaps")
    server = peers["fifth"]
    there, bob, mal, tim, lou, late = without(server)
    sue = f"@sue:{server.name}"
    late[MEMBER, sue] = there.member(sue, "join", by=server)
    there.say(bob, "in the second gap")
    check(goes_on(there, bob) and not has(there, late), "the room goes on after both, without what cannot be checked")
    before = ties(there)
    answers(server)
    there.push(there.say(sue, "sue is here", by=server))
    check(comes(there, late, TRIES[2] + 15), f"what was lost in both comes in ({len(has(there, late))} of {len(late)})")
    time.sleep(2 * RETRY_SECS)
    check(1 <= ties(there) - before <= 2, f"an event for each at most ({ties(there) - before})")

    print("-- many servers, one after another")
    many = [peers[label] for label in MANY]
    for server in many:
        server.keys_answer = NO_KEYS
    there, bob = RoomThere.made(far, hs, a, "bob")
    users = {server: f"@user:{server.name}" for server in many}
    late = {(MEMBER, user): there.member(user, "join", by=server) for server, user in users.items()}
    there.say(bob, "in the gap")
    check(goes_on(there, bob), "the room goes on")
    before = ties(there)
    for server in many:
        server.keys_answer = None
    time.sleep(KEY_PAUSE)
    for server, user in users.items():
        there.push(there.say(user, "hello", by=server))
        time.sleep(0.5)
    check(comes(there, late, TRIES[2] + 15), f"all of them come in ({len(has(there, late))} of {len(late)})")
    check(1 <= ties(there) - before <= 3, f"with fewer events than there are servers ({ties(there) - before})")
    check(hs.proc.poll() is None, "the server is still running")


if __name__ == "__main__":
    run_lab(["far", "first", "second", "third", "fourth", "fifth", "sixth", *MANY], run, f"unchecked_event_retry_secs = {RETRY_SECS}")
