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
    """Count each presence EDU, including several sent in a single transaction."""
    sent = 0
    for line in hs1.log_lines("transaction sent"):
        fields = dict(part.split("=", 1) for part in line.split() if "=" in part)
        if fields.get("destination") == hs2.name:
            sent += fields["edu_types"].split(",").count("m.presence")
    return sent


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
    for iteration in range(1, 31):
        for token, state in ((phone, "online"), (web, "unavailable")):
            st, r = hs1.req("GET", f"/_matrix/client/v3/sync?timeout=0&set_presence={state}", None, token)
            batch = r.get("next_batch") if isinstance(r, dict) else None
            if st != 200 or not isinstance(batch, str) or not batch:
                raise AssertionError(f"round {iteration}, set_presence={state}: expected HTTP 200 and next_batch (HTTP {st})")
    st, r = hs1.req("GET", f"/_matrix/client/v3/presence/{q(alice)}/status", None, phone)
    check(st == 200 and r.get("presence") == "online",
          f"alice stays online while one device says unavailable (HTTP {st}, {r.get('presence')})")
    time.sleep(20)  # the spacing interval plus the worker tick
    sent = presence_edus(hs1, hs2) - before
    check(1 <= sent <= 3, f"presence EDUs hs1 -> hs2 during 60 flapping syncs: {sent} (expected 1..3)")
    st, r = hs2.req("GET", f"/_matrix/client/v3/presence/{q(alice)}/status", None, btok)
    check(st == 200 and r.get("presence") == "online", f"hs2 sees alice online (HTTP {st}, {r.get('presence')})")


if __name__ == "__main__":
    main()
