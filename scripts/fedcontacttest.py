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
  * "resumed" makes its second contact after the homeserver restarts. The same 32 s
    deadline still holds and the original transaction arrives;
  * "asked" answers 429 with Retry-After 12; a signed request from it does not bring the
    retry forward;
  * "restart" fails three times and refuses the fourth try (the message is dropped, the
    backoff stays); after a restart of the homeserver it contacts us before anything new is
    queued: the next message goes out at once.
  * "header" and "body" ask for a 10 s delay via Retry-After or retry_after_ms. After the
    same restart, contact must not bring either queued transaction forward.

Needs what scripts/fedlab.py needs. Takes about a minute.

Usage: scripts/fedcontacttest.py [--keep]     (--keep leaves the work directory and database)
"""
import time, urllib.parse

from fedlab import check, query, run_lab, wait_for
from fedsendertest import markers, same_transaction, wait_for_delivery

FAIL = (500, {"errcode": "M_UNKNOWN", "error": "mock: down"})


def saved_backoff(peer, attempts, seconds, *, queued=1, timeout=25):
    # The mock counts a request before it replies. Wait for the sender to save
    # the failure and, for a refusal, to remove the original outbox row too.
    deadline = None

    def ready():
        nonlocal deadline
        if peer.count() < attempts:
            return False
        rows = query(f"""SELECT retry_last_ts, retry_interval_ms FROM federation_destinations
                         WHERE destination = '{peer.name}' AND retry_last_ts IS NOT NULL
                         AND retry_interval_ms = {seconds * 1000}
                         AND (SELECT count(*) FROM federation_outbox
                              WHERE destination = '{peer.name}') = {queued}""")
        if not rows:
            return False
        failed, interval = map(int, rows[0])
        deadline = (failed + interval) / 1000
        # A contact in the same millisecond does not count as a later request.
        return int(time.time() * 1000) > failed

    assert wait_for(ready, timeout, 0.2), (peer.label, attempts, seconds, queued, peer.count())
    assert peer.count() == attempts, (peer.label, attempts, peer.count())
    return deadline


def contact(hs, peer, user_id, deadline):
    """A signed request from the mock server, as a server that came back would make."""
    started = time.time()
    check(deadline - started > 4, f"{peer.label}: contact during backoff ({deadline - started:.1f} s left)")
    st, r = peer.fed(hs.fed, "GET", f"/_matrix/federation/v1/query/profile?user_id={urllib.parse.quote(user_id)}")
    check(st == 200, f"{peer.label}: its signed request is answered ({st} {r})")
    return started


def fail_early_retry(hs, peer, user_id):
    """Contact during the 16 s wait brings forward a fifth attempt, which fails too."""
    deadline = saved_backoff(peer, 4, 16)
    contacted = contact(hs, peer, user_id, deadline)
    doubled_until = saved_backoff(peer, 5, 32, timeout=5)
    gap = peer.requests()[4]["t"] - contacted
    check(0 <= gap < 5, f"{peer.label}: its contact brings a try forward ({gap:.1f} s)")
    return doubled_until


def main():
    run_lab(["back", "quiet", "asked", "oneway", "resumed", "restart", "header", "body"], run)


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
    asked_until = saved_backoff(p["asked"], 1, 12, timeout=5)
    contact(hs, p["asked"], alice, asked_until)

    # "back" contacts us early in its 16 s wait.
    deadline = saved_backoff(p["back"], 4, 16)
    contacted = contact(hs, p["back"], alice, deadline)
    wait_for(lambda: p["back"].count() >= 5, 20)
    r = p["back"].requests()
    check(len(r) == 5, f"back: delivered on the fifth try ({len(r)} requests)")
    if len(r) >= 5:
        gap = r[4]["t"] - contacted
        check(0 <= gap < 3, f"back: the retry follows the contact at once ({gap:.1f} s)")
        check(r[4]["txn"] == r[0]["txn"], "back: the retry is the same transaction")

    # "oneway" contacts us in its 16 s wait; the early try fails too.
    doubled_until = fail_early_retry(hs, p["oneway"], alice)
    contact(hs, p["oneway"], alice, doubled_until)

    # Stagger the two 32 s waits so that "oneway" finishes before the restart
    # while "resumed" still has about 14 s left for its second contact.
    resumed = p["resumed"]
    resumed.script += [FAIL] * 5
    hs.to_device(token, resumed, "resumed-1")
    resumed_until = fail_early_retry(hs, resumed, alice)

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
        check(r[1]["t"] >= asked_until, f"asked: contact does not cut short the Retry-After of 12 s ({gap:.1f} s)")

    # Let the refusal build up its own backoff while "oneway" finishes.
    peer = p["restart"]
    peer.script += [FAIL] * 3 + [(400, {"errcode": "M_BAD_JSON", "error": "mock"})]
    hs.to_device(token, peer, "restart-1")

    wait_for(lambda: p["oneway"].count() >= 6, 40)
    r = p["oneway"].requests()
    check(len(r) == 6, f"oneway: delivered on the sixth try ({len(r)} requests)")
    if len(r) >= 6:
        gap = r[5]["t"] - r[4]["t"]
        check(r[5]["t"] >= doubled_until, f"oneway: the second contact respects the 32 s backoff ({gap:.1f} s)")

    lines = hs.log_lines("the destination contacted us")
    names = sorted(label for label in ("back", "oneway") for line in lines if p[label].name in line)
    check(names == ["back", "oneway"], f"one log line each for back and oneway ({len(lines)} lines: {names})")

    # ---- contact that comes before the worker exists: after a restart, with nothing queued
    deadline = saved_backoff(peer, 4, 16, queued=0)
    refused = peer.requests()
    same_transaction(refused, "restart")
    check(markers(refused[0]) == ["restart-1"], "restart: the first message was refused")

    # Leave two pending transactions with explicit delays at the same restart.
    p["header"].script.append((429, limit, {"Retry-After": "10"}))
    p["body"].script.append((503, {"errcode": "M_UNKNOWN", "error": "busy", "retry_after_ms": 10000}))
    delayed = [p["header"], p["body"]]
    for dest in delayed:
        hs.to_device(token, dest, dest.label)
    deadlines = {dest: saved_backoff(dest, 1, 10, timeout=5) for dest in delayed}
    hs.stop()
    hs.start()
    for dest, until in deadlines.items():
        check(saved_backoff(dest, 1, 10, timeout=5) == until, f"{dest.label}: the original deadline survives")
        contact(hs, dest, alice, until)

    check(saved_backoff(resumed, 5, 32, timeout=5) == resumed_until, "resumed: the original deadline survives")
    contact(hs, resumed, alice, resumed_until)

    check(saved_backoff(peer, 4, 16, queued=0, timeout=5) == deadline, "restart: the original deadline survives")
    contact(hs, peer, alice, deadline)
    started = time.time()
    hs.to_device(token, peer, "restart-2")
    check(deadline - started > 4, f"restart: sent during the original backoff ({deadline - started:.1f} s left)")

    r = wait_for_delivery(peer, 5)
    check(len(r) == 5, f"restart: one more request ({len(r)} requests total)")
    if len(r) >= 5:
        check(markers(r[4]) == ["restart-2"] and r[4]["txn"] != refused[0]["txn"],
              "restart: only the new message arrives in a fresh transaction")
        gap = r[4]["t"] - started
        check(0 <= gap < 3, f"restart: the new message goes out at once ({gap:.1f} s)")

    for dest, until in deadlines.items():
        r = wait_for_delivery(dest, 2)
        check(len(r) == 2, f"{dest.label}: one retry after restart ({len(r)} requests total)")
        if len(r) >= 2:
            gap = r[1]["t"] - r[0]["t"]
            check(r[1]["t"] >= until, f"{dest.label}: contact respects the requested 10 s delay ({gap:.1f} s)")
            # A restart rebuilds the request with a new origin_server_ts.
            check(r[1]["txn"] == r[0]["txn"] and markers(r[0]) == markers(r[1]) == [dest.label],
                  f"{dest.label}: the retry keeps the original transaction ID and message")

    r = wait_for_delivery(resumed, 6)
    check(len(r) == 6, f"resumed: one retry after restart ({len(r)} requests total)")
    if len(r) >= 6:
        gap = r[5]["t"] - r[4]["t"]
        check(r[5]["t"] >= resumed_until, f"resumed: the second contact respects the 32 s backoff ({gap:.1f} s)")
        check(markers(r[0]) == ["resumed-1"] and len({req["txn"] for req in r}) == 1
              and all(req["body"]["edus"] == r[0]["body"]["edus"] for req in r),
              "resumed: every attempt carries the original transaction ID and message")


if __name__ == "__main__":
    main()
