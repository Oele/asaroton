#!/usr/bin/env python3
"""Contact from a destination ends the sender's backoff towards it.

A server that comes back after an outage usually talks to us before our next retry: its own
queue, a key query, a join. That contact must end our backoff, or what we queued for it waits
up to an hour. Against mock destination servers:

  * "back" fails four times (backoff 2, 4, 8, then 16 s); a signed request from it brings the
    queued message at once instead of after the 16 s;
  * "quiet" fails the same way and never contacts us: its retry still waits the 16 s;
  * "oneway" reaches us but we cannot reach it: the try its contact brings forward fails, and
    the interval doubles from where it was (32 s), it does not start over at 2 s; a second
    contact soon after does not bring the next try forward;
  * "asked" answers 429 with Retry-After 12; a signed request from it does not bring the
    retry forward;
  * "restart" fails three times and refuses the fourth try (the message is dropped, the
    backoff stays); after a restart of the homeserver it contacts us before anything new is
    queued: the next message goes out at once.

Needs what scripts/fedlab.py needs. Takes about a minute.

Usage: scripts/fedcontacttest.py [--keep]     (--keep leaves the work directory and database)
"""
import time, urllib.parse

from fedlab import check, run_lab, wait_for

FAIL = (500, {"errcode": "M_UNKNOWN", "error": "mock: down"})


def contact(hs, peer, user_id):
    """A signed request from the mock server, as a server that came back would make."""
    st, r = peer.fed(hs.fed, "GET", f"/_matrix/federation/v1/query/profile?user_id={urllib.parse.quote(user_id)}")
    check(st == 200, f"{peer.label}: its signed request is answered ({st} {r})")
    return time.time()


def main():
    run_lab(["back", "quiet", "asked", "oneway", "restart"], run)


def run(hs, peers):
    alice, token = hs.register("alice")
    p = peers
    limit = {"errcode": "M_LIMIT_EXCEEDED", "error": "Too Many Requests"}
    p["back"].script += [FAIL] * 4
    p["quiet"].script += [FAIL] * 4
    p["asked"].script += [(429, limit, {"Retry-After": "12"})]
    p["oneway"].script += [FAIL] * 5
    for label in ["back", "quiet", "asked", "oneway"]:
        hs.to_device(token, p[label], f"{label}-1")

    # "asked" contacts us while the delay it asked for runs.
    wait_for(lambda: p["asked"].count() >= 1, 5)
    contact(hs, p["asked"], alice)

    # "back" contacts us early in its 16 s wait.
    check(wait_for(lambda: p["back"].count() >= 4, 25), f"back: failed four times ({p['back'].count()} requests)")
    contacted = contact(hs, p["back"], alice)
    wait_for(lambda: p["back"].count() >= 5, 20)
    r = p["back"].requests()
    check(len(r) == 5, f"back: delivered on the fifth try ({len(r)} requests)")
    if len(r) >= 5:
        check(r[4]["t"] - contacted < 3, f"back: the retry follows the contact at once ({r[4]['t'] - contacted:.1f} s), not after the 16 s backoff")
        check(r[4]["txn"] == r[0]["txn"], "back: the retry is the same transaction")

    # "oneway" contacts us in its 16 s wait; the early try fails too.
    check(wait_for(lambda: p["oneway"].count() >= 4, 25), f"oneway: failed four times ({p['oneway'].count()} requests)")
    contacted = contact(hs, p["oneway"], alice)
    check(wait_for(lambda: p["oneway"].count() >= 5, 5), "oneway: its contact brings a try forward")
    time.sleep(2)
    contact(hs, p["oneway"], alice)

    wait_for(lambda: p["quiet"].count() >= 5, 25)
    r = p["quiet"].requests()
    check(len(r) == 5, f"quiet: delivered on the fifth try ({len(r)} requests)")
    if len(r) >= 5:
        gap = r[4]["t"] - r[3]["t"]
        check(gap >= 14, f"quiet: without contact the backoff of 16 s holds ({gap:.1f} s)")

    wait_for(lambda: p["asked"].count() >= 2, 15)
    r = p["asked"].requests()
    check(len(r) == 2, f"asked: delivered on the second try ({len(r)} requests)")
    if len(r) >= 2:
        gap = r[1]["t"] - r[0]["t"]
        check(gap >= 11.5, f"asked: contact does not cut short the Retry-After of 12 s ({gap:.1f} s)")

    wait_for(lambda: p["oneway"].count() >= 6, 40)
    r = p["oneway"].requests()
    check(len(r) == 6, f"oneway: delivered on the sixth try ({len(r)} requests)")
    if len(r) >= 6:
        gap = r[5]["t"] - r[4]["t"]
        check(gap >= 30, f"oneway: after the early try failed, the interval doubled to 32 s ({gap:.1f} s), it did not start over")

    lines = hs.log_lines("the destination contacted us")
    names = sorted(peer for peer in ("back", "oneway") for line in lines if p[peer].name in line)
    check(names == ["back", "oneway"], f"one log line each for back and oneway ({len(lines)} lines: {names})")

    # ---- contact that comes before the worker exists: after a restart, with nothing queued
    p["restart"].script += [FAIL] * 3 + [(400, {"errcode": "M_BAD_JSON", "error": "mock"})]
    hs.to_device(token, p["restart"], "restart-1")
    check(wait_for(lambda: p["restart"].count() >= 4, 25), f"restart: tried four times ({p['restart'].count()} requests)")
    refused = time.time()
    hs.stop()
    hs.start()
    contact(hs, p["restart"], alice)
    queued = hs.to_device(token, p["restart"], "restart-2")
    backoff_ends = refused + 16
    check(queued < backoff_ends - 4, f"restart: queued while the 16 s backoff still runs ({backoff_ends - queued:.1f} s left)")
    wait_for(lambda: p["restart"].count() >= 5, 25)
    r = p["restart"].requests()
    check(len(r) == 5, f"restart: the new message arrives ({len(r)} requests)")
    if len(r) >= 5:
        check(r[4]["t"] - queued < 3, f"restart: it goes out at once ({r[4]['t'] - queued:.1f} s after queueing)")


if __name__ == "__main__":
    main()
