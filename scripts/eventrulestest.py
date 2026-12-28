#!/usr/bin/env python3
"""An event is judged by the rules for its own type, and by nothing that means something in another
one only.

On a throwaway server with a room that a mock server is in: events that name in their content who let
their sender in, as a member event does in a restricted room, need no signature for that; a redaction
that names no event is an event like any other. So is a member event with a `third_party_invite` that
is no object, which counts in its ID and signatures no more than its display name. What comes after
them is taken in as well. A member event that names somebody of another server is still refused
without that server's signature. A client that pages back past what cannot be taken in has this
server ask for no history from nowhere.

Needs what scripts/fedlab.py needs. Takes some seconds.

Usage: scripts/eventrulestest.py
"""
import urllib.parse

import fedlab
from fedlab import RoomThere, check, run_lab

LET_IN = "join_authorised_via_users_server"
# Room version 11 keeps it of a redaction; the other scripts sign none.
fedlab.KEPT_CONTENT["m.room.redaction"] = ("redacts",)


def run(hs, peers):
    far = peers["far"]
    alice, a = hs.register("alice")
    there, bob, carl = RoomThere.made(far, hs, a, "bob", "carl")

    def taken(what, event_id):
        """The event was taken in, and so is a message after it."""
        said = there.push(event_id)
        st, seen = hs.req("GET", f"{there._path}/event/{urllib.parse.quote(event_id, safe='')}", None, a)
        check(said == {} and st == 200, f"{what} is taken in ({said}, {st})")
        said = there.push(there.say(carl, f"after {what}"))
        check(said == {} and there.said()[-1:] == [f"after {what}"], f"what comes after {what} is taken in ({said})")
        return seen

    for value in ("@dora:elsewhere.test", 5, "nobody"):
        extra = {LET_IN: value}
        taken(f"a message with {value!r}", there.write(carl, "m.room.message", {"msgtype": "m.text", "body": "hello", **extra}))
        topic = there.write(bob, "m.room.topic", {"topic": f"about {value}", **extra}, state_key="")
        taken(f"a topic with {value!r}", topic)
        check(there.here()["m.room.topic", ""] == topic, f"the topic with {value!r} is that of the room")
        levels = there.write(bob, "m.room.power_levels", {"users": {alice: 100, bob: 100}, **extra}, state_key="")
        taken(f"power levels with {value!r}", levels)

    for value in ("nothing", "$x:", 5):
        seen = taken(f"a redaction of {value!r}", there.write(carl, "m.room.redaction", {"redacts": value}))
        check("redacts" not in seen and "redacts" not in seen.get("content", {}), f"clients get no target of a redaction of {value!r} ({seen})")

    for n, value in enumerate(("x", None, 5, [1])):
        extra = {"third_party_invite": value}
        joined = there.write(carl, "m.room.member", {"membership": "join", "displayname": f"carl {value}", **extra}, state_key=carl)
        seen = taken(f"a member event with the invite {value!r}", joined)
        check(there.here()["m.room.member", carl] == joined and seen.get("content", {}).get("displayname") == f"carl {value}",
              f"the member event with the invite {value!r} is that of the room, with all of its content ({seen})")
        away = f"@away{n}:elsewhere.test"
        ban = there.write(bob, "m.room.member", {"membership": "ban", **extra}, state_key=away)
        taken(f"a ban with the invite {value!r}", ban)
        check(there.here()["m.room.member", away] == ban, f"the ban with the invite {value!r} is that of the room")

    before, member = there.last, there.here()["m.room.member", carl]
    unsigned = there.write(carl, "m.room.member", {"membership": "join", LET_IN: "@dora:elsewhere.test"}, state_key=carl)
    said = there.push(unsigned)
    check("error" in said and there.here()["m.room.member", carl] == member, f"a member event without the signature that it needs is refused ({said})")
    said = there.push(there.say(carl, "the end", [before]))
    check(said == {} and there.said()[-1:] == ["the end"], f"the room goes on ({said})")
    # The one that was refused is just before this one.
    there.push(there.say(carl, "after the refused one", [unsigned]))
    there.push(there.say(carl, "and one more"))
    there.said()
    asked = [what for kind, what, _ in there.asked if kind == "backfill"]
    check(all("v=" in what for what in asked), f"history is asked for from some event ({asked})")


if __name__ == "__main__":
    run_lab(["far"], run)
