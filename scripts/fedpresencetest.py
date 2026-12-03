#!/usr/bin/env python3
"""Presence fan-out over federation stays bounded: two devices of one user on hs1 disagree about
their presence on every sync, and hs2 must receive only a handful of m.presence EDUs.

Runs on two throwaway servers (scripts/fedlab.py's run_pair). Needs what scripts/fedlab.py
needs. Takes about half a minute.

Usage: scripts/fedpresencetest.py [--keep]     (--keep leaves the work directories and databases)
"""
import time, urllib.parse

from fedlab import check, run_pair


def main():
    run_pair(run)


def presence_edus(hs1, hs2):
    """Transactions from hs1 to hs2 that carried presence, from hs1's debug log."""
    return sum(1 for line in hs1.log_lines("transaction sent") if f"destination={hs2.name}" in line and "m.presence" in line)


def run(hs1, hs2):
    q = urllib.parse.quote
    alice, phone = hs1.register("alice")
    st, r = hs1.req("POST", "/_matrix/client/v3/login", {"type": "m.login.password", "identifier": {"type": "m.id.user", "user": alice}, "password": "pwpwpwpw", "initial_device_display_name": "second device"})
    assert st == 200, r
    web = r["access_token"]
    bob, btok = hs2.register("bob")
    st, r = hs1.req("POST", "/_matrix/client/v3/createRoom", {"preset": "public_chat"}, phone)
    assert st == 200, r
    room = r["room_id"]
    st, r = hs2.req("POST", f"/_matrix/client/v3/join/{q(room)}?server_name={q(hs1.name)}", {}, btok)
    check(st == 200, f"bob (hs2) joined alice's room ({st} {r if st != 200 else ''})")
    time.sleep(2)
    before = presence_edus(hs1, hs2)

    # Thirty rounds of disagreement, as fast as the server answers.
    for _ in range(30):
        hs1.req("GET", "/_matrix/client/v3/sync?timeout=0&set_presence=online", None, phone)
        hs1.req("GET", "/_matrix/client/v3/sync?timeout=0&set_presence=unavailable", None, web)
    st, r = hs1.req("GET", f"/_matrix/client/v3/presence/{q(alice)}/status", None, phone)
    check(r.get("presence") == "online", f"alice stays online while one device says unavailable ({r.get('presence')})")
    time.sleep(20)  # the spacing interval plus the worker tick
    sent = presence_edus(hs1, hs2) - before
    check(1 <= sent <= 3, f"presence EDUs hs1 -> hs2 during 60 flapping syncs: {sent} (expected 1..3)")
    st, r = hs2.req("GET", f"/_matrix/client/v3/presence/{q(alice)}/status", None, btok)
    check(r.get("presence") == "online", f"hs2 sees alice online ({r.get('presence')})")


if __name__ == "__main__":
    main()
