#!/usr/bin/env python3
"""A server that starts sharing a room with someone who is already online learns it at once,
without waiting for that person's presence to change.

Two directions, on two throwaway servers (scripts/fedlab.py's run_pair):
- alice (hs1) is online with a status message before anyone of hs2 shares a room with her;
  bob (hs2) joins her room, and hs2 then shows alice online with her message;
- carol (hs2) is online before she shares a room with anyone of hs1; she joins dave's room
  on hs1, and hs1 then shows carol online.

Before this, both servers kept showing the other's user offline until that user's presence
changed (seen 2026-12-11 with a server that joined a busy room late).

Needs what scripts/fedlab.py needs. Takes about half a minute.

Usage: scripts/fedpresencejointest.py [--keep]     (--keep leaves the work directories and databases)
"""
import urllib.parse

from fedlab import check, run_pair, wait_for

q = urllib.parse.quote


def main():
    run_pair(run)


def presence(hs, user, token):
    st, r = hs.req("GET", f"/_matrix/client/v3/presence/{q(user)}/status", None, token)
    return r if st == 200 else {"status": st}


def set_online(hs, user, token, msg=None):
    body = {"presence": "online"}
    if msg:
        body["status_msg"] = msg
    st, r = hs.req("PUT", f"/_matrix/client/v3/presence/{q(user)}/status", body, token)
    check(st == 200, f"{user} sets presence online ({st} {r if st != 200 else ''})")


def run(hs1, hs2):
    # A server whose first member joins one of our rooms is told who of ours is online there.
    alice, atok = hs1.register("alice")
    bob, btok = hs2.register("bob")
    set_online(hs1, alice, atok, "at the lab")
    st, r = hs1.req("POST", "/_matrix/client/v3/createRoom", {"preset": "public_chat"}, atok)
    assert st == 200, r
    room = r["room_id"]
    before = presence(hs2, alice, btok)
    check(before.get("presence") != "online", f"hs2 knows nothing of alice before sharing a room ({before})")
    st, r = hs2.req("POST", f"/_matrix/client/v3/join/{q(room)}?server_name={q(hs1.name)}", {}, btok)
    check(st == 200, f"bob (hs2) joined alice's room ({st} {r if st != 200 else ''})")
    ok = wait_for(lambda: presence(hs2, alice, btok).get("presence") == "online", 15, 0.2)
    seen = presence(hs2, alice, btok)
    check(ok, f"hs2 shows alice online after bob joined, without a change of hers ({seen})")
    check(seen.get("status_msg") == "at the lab", f"with her status message ({seen.get('status_msg')!r})")
    st, r = hs2.req("GET", "/_matrix/client/v3/sync?timeout=0", None, btok)
    events = [e for e in (r.get("presence") or {}).get("events", []) if e.get("sender") == alice]
    check(st == 200 and any(e.get("content", {}).get("presence") == "online" for e in events),
          f"bob's sync carries alice's presence ({events})")

    # A local user who joins a room of another server tells that server her presence.
    carol, ctok = hs2.register("carol")
    dave, dtok = hs1.register("dave")
    set_online(hs2, carol, ctok)
    st, r = hs1.req("POST", "/_matrix/client/v3/createRoom", {"preset": "public_chat"}, dtok)
    assert st == 200, r
    room2 = r["room_id"]
    before = presence(hs1, carol, dtok)
    check(before.get("presence") != "online", f"hs1 knows nothing of carol before she shares a room ({before})")
    st, r = hs2.req("POST", f"/_matrix/client/v3/join/{q(room2)}?server_name={q(hs1.name)}", {}, ctok)
    check(st == 200, f"carol (hs2) joined dave's room ({st} {r if st != 200 else ''})")
    ok = wait_for(lambda: presence(hs1, carol, dtok).get("presence") == "online", 15, 0.2)
    check(ok, f"hs1 shows carol online after she joined, without a change of hers ({presence(hs1, carol, dtok)})")


if __name__ == "__main__":
    main()
