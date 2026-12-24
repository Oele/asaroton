#!/usr/bin/env python3
"""Redacted messages stay redacted when they are purged and come back from another server.

An administrator purges history up to a point between messages and their redactions: the messages
go, the redactions stay. Then a server sends an event that follows one of those messages, as one
that was away for a while does. Asaroton asks for what is missing and gets the message again, with
its text if that server knows of no redaction. The redaction is still here, so it has to count: one
by the sender, and one by a user with the power for it (tracker #469). In rooms of version 1 and 11.

Needs what scripts/fedlab.py needs. Takes about fifteen seconds.

Usage: scripts/purgedredactiontest.py [--keep]     (--keep leaves the work directory and database)
"""
import re, uuid

from fedlab import check, run_lab, wait_for
from redactionordertest import FED, SECRET, Room, q, reason
from roomadminfedtest import admin, ok


def scenario(hs, peers):
    far = peers["far"]
    _, a = admin(hs)
    missing = {}

    def serve_missing(handler, m, body):
        handler.answer(200, {"events": [e for i in body["latest_events"] for e in missing.get(i, [])]})

    far.put_routes.append((re.compile(rf"{FED}/v1/get_missing_events/"), serve_missing))
    for version in ("1", "11"):
        print(f"\n== room version {version}")
        room = Room(hs, version, a)
        bob = room.join(far, "bob")
        own, moderated, plain = (room.message(far, bob, body=text) for text in (SECRET, SECRET, "for all"))
        room.push(far, own, moderated, plain)
        boundary = room.message(far, bob, [own, moderated, plain], "boundary")
        room.push(far, boundary)
        redactions = {own: room.redaction(far, bob, own)}
        room.push(far, redactions[own])
        redactions[moderated] = room.ask("PUT", f"{room.path}/redact/{q(moderated)}/{uuid.uuid4().hex}", {})["event_id"]
        assert all(room.redacted_by(event) == by for event, by in redactions.items())

        task = ok(hs, "POST", f"/_synapse/admin/v1/purge_history/{q(room.id)}/{q(boundary)}", {"delete_local_events": True}, a)["purge_id"]
        assert wait_for(lambda: ok(hs, "GET", f"/_synapse/admin/v1/purge_history_status/{task}", token=a)["status"] == "complete", 10)
        assert all(room.quiet(event) for event in (own, moderated, plain)), "the purge left them"
        room.told.clear()

        for event, what in ((own, "redacted by its sender"), (moderated, "redacted by a moderator"), (plain, "not redacted")):
            late = room.message(far, bob, [event], "late")
            missing[late] = [room.pdus[event]]
            errors = room.push(far, late)
            assert errors == {} and room.seen(late), errors
            if event == plain:
                check(room.whole(event), f"a message that was {what} is back as it was ({reason(room.seen(event))})")
                continue
            got = room.redacted_by(event)
            check(got == redactions[event], f"a message that was {what} is back as redacted ({got})")
        check(not any(room.quiet(by) for by in redactions.values()), "the redactions are still there")
        told = [t for t in room.told if SECRET in t]
        check(not told, f"no client was given the text of what was redacted ({len(told)} answers)")


if __name__ == "__main__":
    run_lab(["far"], scenario)
