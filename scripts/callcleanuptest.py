#!/usr/bin/env python3
"""Who may not be in a call and is in it all the same, is found there within ten minutes.

A participant is taken out of the SFU when something bars them, and when they turn up again. What
misses that is found by the clean-up, which looks at everybody who is connected: 75 seconds after
the start of the server, and every ten minutes from then on. Two throwaway servers at the same time,
one with an SFU beside it that the test plays (scripts/sfulab.py) and one with the SFU in the
process. On both

  * one member of a call is banned without an event about it, as when the state of the room is
    resolved to a ban from another server, and another loses their account in the same way: both are
    taken out;
  * everybody else stays, also in a call of hundreds, for which the SFU is asked once.

Beside the server: somebody was locked while the SFU was away, and is taken out when it is back. Who
handed their leave to the server is looked at every fifteen seconds: they are out sooner, and the
leave is sent. A call that the SFU says nothing of stays as it is, and so does who came with a token of another
service. In the process nobody can have come with such a token: they are taken out.

Needs what scripts/fedlab.py needs. Takes about a minute and a half.

Usage: scripts/callcleanuptest.py
"""
import time

import sfulab
from calladmissiontest import Caller, ok
from calldevicestest import Device, listed, open_call
from fedlab import BACKEND, base, check, run_pair, wait_for
from roomadminfedtest import admin
from sfulab import Call, Sfu, q

# Seconds from the start of the server.
FIRST_LOOK = 75
MANY = 400


def true():
    return {"postgres": "TRUE"}.get(BACKEND, "1")


def behind_its_back(hs, call, banned, deactivated):
    """Changes that the server has in its database and heard nothing of."""
    if BACKEND == "mysql":
        room = f"room_pk = (SELECT id FROM {base('rooms', hs)} WHERE room_id = '{call.room}')"
    else:
        room = f"room_id = '{call.room}'"
    hs.query(f"UPDATE {base('room_memberships', hs)} SET membership = 'ban' WHERE user_id = '{banned.user}' AND {room}")
    hs.query(f"UPDATE {base('users', hs)} SET is_deactivated = {true()} WHERE user_id = '{deactivated.user}'")


def scenario(played, own):
    began, sfu = time.time(), PLAYED
    _, operator = admin(played)

    # Beside the server.
    call = open_call(played, sfu)
    host = call.user, call.token
    ann, bob, cas, dot, eve = (Caller(name, played, played, call, "MSC4195") for name in ("ann", "bob", "cas", "dot", "eve"))
    for caller in (ann, bob, cas, dot, eve):
        sfu.put(call.lk_room, caller.identity)
    kim = Device(call, played.register("kim")[0], "phone")
    kim.identity = kim.member.identity
    kim.member.joins()
    sfu.put(call.lk_room, "of another service")
    many = [f"somebody {i}" for i in range(MANY)]
    for identity in many:
        sfu.put(call.lk_room, identity)
    table = "rtc_participants" if BACKEND != "mysql" else base("rtc_participants", played)
    issued = int(time.time() * 1000)
    played.query(f"INSERT INTO {table} (lk_room, lk_identity, user_id, room_id, issued_ts) VALUES "
                 + ", ".join(f"('{call.lk_room}', '{identity}', '{ann.user}', '{call.room}', {issued})" for identity in many))
    away = Call(played, *host, sfu)
    fay = Caller("fay", played, played, away, "MSC4195")
    sfu.put(away.lk_room, fay.identity)
    sfu.broken.add(away.lk_room)
    member = Call(played, *host, sfu).member("host")
    member.joins()

    behind_its_back(played, call, bob, cas)
    behind_its_back(played, away, fay, cas)
    sfu.down = True
    ok(played.req("PUT", f"/_matrix/client/v1/admin/lock/{q(dot.user)}", {"locked": True}, operator))
    sfu.down = False
    there = lambda c, caller: caller.identity in sfu.rooms[c.lk_room]
    check(there(call, dot), "somebody is locked while the SFU is away, and stays in the call")
    played.query(f"UPDATE {base('users', played)} SET is_locked = {true()} WHERE user_id = '{kim.user}'")
    check(wait_for(lambda: not there(call, kim) and not listed(call, kim), 20), "who handed over their leave and is locked without a word is soon out, and the leave is sent")

    # In the process.
    inside = Call(own, *own.register("host"))
    gil, hal, ida, jon = (Caller(name, own, own, inside, "MSC4195") for name in ("gil", "hal", "ida", "jon"))
    # Not long before: the SFU does not wait long for the media of a client.
    time.sleep(max(0, began + FIRST_LOOK - 9 - time.time()))
    got = [caller.connects(caller.first) for caller in (gil, hal, ida, jon)]
    assert got == [101] * 4, got
    behind_its_back(own, inside, hal, ida)
    own.query(f"DELETE FROM {base('rtc_participants', own)} WHERE user_id = '{jon.user}'")

    asked = lambda: [b["room"] for m, b in list(sfu.calls) if m == "ListParticipants"].count(call.lk_room)
    before = asked()
    gone = wait_for(lambda: not any(there(call, caller) for caller in (bob, cas, dot)), 15, 0.1)
    left = [name for name, caller in (("banned", bob), ("deactivated", cas), ("locked", dot)) if there(call, caller)]
    check(gone, f"who may not be in a call is taken out of it (still there: {left})")
    stay = there(call, ann) and there(call, eve) and all(identity in sfu.rooms[call.lk_room] for identity in many)
    # The worker may have asked too.
    check(stay and asked() - before <= 4, f"everybody else stays, and the SFU was asked a few times, not for each of them ({asked() - before})")
    check("of another service" in sfu.rooms[call.lk_room], "who came with a token of another service stays")
    check(there(away, fay), "nobody is taken out of a call that the SFU says nothing of")
    check(member.listed() and member.identity in sfu.rooms[member.call.lk_room], "and nothing happens in a call where all is well")

    # This server started after the other, on MySQL about ten seconds, and looks as much later. An SFU
    # that hears no media ends every connection some time after: that is not what is meant here.
    for caller, what in ((hal, "banned"), (ida, "deactivated"), (jon, "without a record")):
        gone = wait_for(lambda c=caller: not c.connection.is_open(), 20)
        check(gone and gil.connection.is_open(), f"in the process: who is {what} is taken out")
    check(gil.connection.is_open(), "and who may be there stays")


PLAYED = Sfu()

if __name__ == "__main__":
    run_pair(scenario, hs1_config=PLAYED.config, hs2_config=sfulab.in_process())
