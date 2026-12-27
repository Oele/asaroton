#!/usr/bin/env python3
"""Purging by time deletes what is older than the limit, and nothing else.

The time in an event is what its sender's server says. A message counts as old when that time lies
before the limit and it also came here before the limit. In a room with a mock server:

  * an administrator purges up to a time. Old messages go, also one whose time lies before that of
    a message that came earlier. What came after the limit stays, whatever its time, and so does a
    message dated after the limit. The status counts what went. Without `delete_local_events` the
    messages of this server stay;
  * a purge up to an event goes by the order of the room, as before;
  * message retention deletes a message that has reached the room's age, and none that has not,
    also when the policy of another room cannot be read.

Needs what scripts/fedlab.py needs. Takes a bit more than a minute: a server looks for
what is too old once a minute at most.

Usage: scripts/purgetimetest.py [--keep]     (--keep leaves the work directory and database)
"""
import time

from fedlab import check, query, run_lab, wait_for
from redactionordertest import Room, q
from roomadminfedtest import admin, ok

PURGE = "/_synapse/admin/v1/purge_history"
LIFETIME = 30_000


def now():
    return int(time.time() * 1000)


def purge(hs, token, where, body):
    """Purges, and waits for the end: the status then."""
    task = ok(hs, "POST", f"{PURGE}/{where}", body, token)["purge_id"]

    def status():
        return ok(hs, "GET", f"{PURGE}_status/{task}", token=token)

    assert wait_for(lambda: status()["status"] != "active", 60)
    return status()


def scenario(hs, peers):
    started = time.time()
    far = peers["far"]
    _, a = admin(hs)

    def dated(room, sender, ts, body):
        event = room.event(far, sender, "m.room.message", {"msgtype": "m.text", "body": body}, origin_server_ts=ts)
        assert room.push(far, event) == {}
        return event

    def local(room, body):
        return room.ask("PUT", f"{room.path}/send/m.room.message/{body.replace(' ', '')}{now()}", {"msgtype": "m.text", "body": body})["event_id"]

    def left(room, events):
        there = room.history()
        return [name for name, event in events.items() if event in there and room.seen(event)]

    kept_short = Room(hs, "11", a)
    cas = kept_short.join(far, "cas")
    kept_short.ask("PUT", f"{kept_short.path}/state/m.room.retention/", {"max_lifetime": LIFETIME})
    first = {"first": local(kept_short, "first")}
    # Its turn is before that of the room above.
    unreadable = Room(hs, "11", a)
    while unreadable.id > kept_short.id:
        unreadable = Room(hs, "11", a)
    policy = unreadable.ask("PUT", f"{unreadable.path}/state/m.room.retention/", {"max_lifetime": LIFETIME})["event_id"]
    query(f"UPDATE events SET json = '[]' WHERE event_id = '{policy}'")

    print("\n== an administrator purges up to a time")
    room = Room(hs, "11", a)
    bob = room.join(far, "bob")
    start = now()
    old = {"old": dated(room, bob, start - 60_000, "old"), "older, came later": dated(room, bob, start - 90_000, "older"),
           "old of this server": local(room, "old here")}
    ahead = {"dated after the limit": dated(room, bob, start + 3_600_000, "ahead")}
    time.sleep(0.1)
    limit = now()
    time.sleep(0.1)
    new = {"new of this server": local(room, "new here"), "new": dated(room, bob, now(), "new"),
           "came after the limit, dated before": dated(room, bob, limit - 10, "late")}
    dated(room, bob, now(), "the last one always stays")

    r = purge(hs, a, q(room.id), {"purge_up_to_ts": limit})
    kept = left(room, {**old, **ahead, **new})
    check(kept == ["old of this server", *ahead, *new], f"without delete_local_events the old ones of other servers go ({kept})")
    check(r["deleted_events"] == 2, f"and the status says how many ({r['deleted_events']})")
    r = purge(hs, a, q(room.id), {"purge_up_to_ts": limit, "delete_local_events": True})
    kept = left(room, {**old, **ahead, **new})
    check(kept == [*ahead, *new] and r["deleted_events"] == 1, f"with it, those of this server too ({kept}, {r['deleted_events']})")
    r = purge(hs, a, q(room.id), {"purge_up_to_ts": limit, "delete_local_events": True})
    check(r["deleted_events"] == 0, f"a second time there is nothing left to delete ({r['deleted_events']})")

    print("\n== and up to an event")
    room = Room(hs, "11", a)
    bob = room.join(far, "bob")
    events = {"new": dated(room, bob, now(), "new"), "boundary": dated(room, bob, start, "boundary"), "after": dated(room, bob, start - 90_000, "after")}
    dated(room, bob, now(), "the last one always stays")
    r = purge(hs, a, f"{q(room.id)}/{q(events['boundary'])}", {"delete_local_events": True})
    kept = left(room, events)
    check(kept == ["boundary", "after"] and r["deleted_events"] == 1, f"what came before it goes ({kept}, {r['deleted_events']})")

    print("\n== message retention, a minute after the start")
    time.sleep(max(0, started + 45 - time.time()))
    young = {"second": local(kept_short, "second"), "dated long ago": dated(kept_short, cas, now() - LIFETIME - 50, "late")}
    came = now()
    local(kept_short, "the last one always stays")
    gone = wait_for(lambda: not left(kept_short, first), 60)
    age, kept = now() - came, left(kept_short, young)
    assert age < LIFETIME, "too slow to tell"
    check(gone and kept == list(young), f"the first message goes, and those after it are still there {age / 1000:.1f} s after they came ({kept})")


if __name__ == "__main__":
    run_lab(["far"], scenario, extra_config="[retention]\nenabled = true\ninterval_secs = 1\nallowed_lifetime_min_ms = 0\n")
