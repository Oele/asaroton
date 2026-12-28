#!/usr/bin/env python3
"""Numbers in rooms of versions 1 to 5 that later versions do not allow.

Since room version 6 an event has integers up to 2^53 - 1 only. An older room can have events with
fractions and with larger numbers. On a throwaway server with a mock homeserver, which hands such
events over when it is asked for what this server missed, for the versions 4, 5 and 6 (the last one
for comparison):

  * a message with a fraction or a large number in its content is taken in its redacted form, and
    what follows it is taken;
  * so is a state event, and a membership with such a number beside it counts;
  * where only `unsigned` has such a number, the event is as it was;
  * one that a client gets to by paging back is taken as well;
  * power levels with a fraction are left out: a redaction keeps those;
  * in version 6 none of these is taken.

Needs what scripts/fedlab.py needs. Takes about twenty seconds.

Usage: scripts/oldnumberstest.py [--keep]     (--keep leaves the work directory and database)
"""
import urllib.parse

from fedlab import RoomThere, check, run_lab

API = "/_matrix/client/v3"


def q(text):
    return urllib.parse.quote(text, safe="")


def run(hs, peers):
    far = peers["far"]
    alice, token = hs.register("alice")

    def content(room, event_id):
        st, r = hs.req("GET", f"{API}/rooms/{q(room.room_id)}/event/{q(event_id)}", None, token)
        return r["content"] if st == 200 else st

    for version in ("4", "5", "6"):
        print(f"-- version {version}")
        old = version != "6"

        def missed(what, kind, sent, kept, **more):
            """An event that this server has to ask for: what it has of it, and of the next one."""
            room, mallory = RoomThere.made(far, hs, token, "mallory", room_version=version)
            if kind == "m.room.member":
                more["state_key"] = mallory
            event_id = room.write(mallory, kind, sent, **more)
            if what.startswith("unsigned"):
                room.events[event_id]["unsigned"] = {"age": 1.5}
            next_one = room.say(mallory, "the next")
            answer, got = room.push(next_one), content(room, event_id)
            said = content(room, next_one)
            if old and kept is not None:
                check((answer, got) == ({}, kept) and said == {"msgtype": "m.text", "body": "the next"}, f"{what}: it is here as {got}, and so is the next ({answer})")
            else:
                check(got == 404, f"{what}: left out ({got}, {answer})")
            return room, mallory

        text = {"msgtype": "m.text", "body": "ratio"}
        for what, number in (("a fraction", 1.5), ("2^53", 2**53), ("one with an exponent, deeper in it", {"a": [1e300]})):
            missed(f"a message with {what}", "m.room.message", {**text, "org.example.ratio": number}, {})
        missed("unsigned with a fraction", "m.room.message", text, text)
        missed("a state event with one", "org.example.screen", {"ratio": 1.5}, {}, state_key="")
        room, mallory = missed("a membership with one beside it", "m.room.member", {"membership": "join", "org.example.ratio": 1.5}, {"membership": "join"})
        check(mallory in room.joined(), "who has that membership is in the room")
        room, mallory = RoomThere.made(far, hs, token, "mallory", room_version=version)
        levels = room.here()[("m.room.power_levels", "")]
        missed("power levels with one", "m.room.power_levels", {"users": {alice: 100, mallory: 100}, "ban": 50.5}, None, state_key="")
        check(room.here()[("m.room.power_levels", "")] == levels, "the levels are as they were")
        if old:
            hidden = room.write(mallory, "m.room.message", {**text, "org.example.ratio": 1.5})
            answer = room.after_gap(mallory, hidden)
            room.most = 20
            said = room.said()
            check(answer == {} and content(room, hidden) == {} and said[-1] == "pushed", f"one that a client gets to by paging back ({answer}, {content(room, hidden)}, {said[-3:]})")


if __name__ == "__main__":
    run_lab(["far"], run)
