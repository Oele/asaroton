#!/usr/bin/env python3
"""When an administrator deletes a room, its calls end for everybody.

A call on the SFU in the process of a throwaway server, with one of its own users and two of a
second server, who got their tokens in different ways. The room is deleted with everything there is
of it, and another one without that:

  * the SFU ends the connections of all three, also of those who are still members of the room on
    their own server, and their tokens get them back in no more;
  * the calls of the same people in another room go on.

A server that has left a room is not told any more who is in it. Its last member leaves: nobody gets
into the call there any more either.

Needs what scripts/fedlab.py needs. Takes about half a minute.

Usage: scripts/calldeletedroomtest.py
"""
import sfulab
from calladmissiontest import ADMIN, Caller, ok
from fedlab import check, run_pair, wait_for
from roomadminfedtest import admin
from sfulab import Call, q, validate

SOON = 5


def scenario(hs1, hs2):
    _, operator = admin(hs1)
    host = hs1.register("host")
    ways = (("ann", hs1, "MSC4195"), ("bob", hs2, "MSC4195"), ("cas", hs2, "OpenID token"))
    number = 0

    def call_of_three():
        nonlocal number
        number += 1
        call = Call(hs1, *host)
        callers = [Caller(f"{name}{number}", home, hs1, call, way) for name, home, way in ways]
        got = [caller.connects(caller.first) for caller in callers]
        assert got == [101] * 3, got
        return call, callers

    _, others = call_of_three()
    for how, body in (("deleted", {}), ("closed, and not removed", {"purge": False})):
        call, callers = call_of_three()
        ok(hs1.req("DELETE", f"{ADMIN}/rooms/{q(call.room)}", body, operator))
        for caller in callers:
            out = wait_for(lambda c=caller: not c.connection.is_open(), SOON)
            got = [caller.connects(caller.first), validate(hs1, caller.first)]
            check(out and got == [403, 403], f"the room is {how}: {caller} is out of the call and does not get back in ({out}, {got})")
    going_on = [caller.connection.is_open() for caller in others] + [caller.connects(caller.first) for caller in others]
    check(going_on == [True] * 3 + [101] * 3, f"the call in another room goes on ({going_on})")

    call, callers = call_of_three()
    ok(hs1.req("POST", f"/_matrix/client/v3/rooms/{q(call.room)}/leave", {}, callers[0].auth))
    check(callers[1].connects(callers[1].first) == 101, "a call goes on when one leaves the room")
    ok(hs1.req("POST", f"/_matrix/client/v3/rooms/{q(call.room)}/leave", {}, call.token))
    got = [caller.connects(caller.first) for caller in callers]
    check(got == [403] * 3, f"nobody gets into it when the server has left the room ({got})")


if __name__ == "__main__":
    run_pair(scenario, hs1_config=sfulab.in_process())
