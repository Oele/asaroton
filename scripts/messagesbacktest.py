#!/usr/bin/env python3
"""`unsigned.prev_content`, `prev_sender` and `replaces_state` on `/messages` pages in both
directions, with gaps and without.

A page backwards (`dir=b`) comes newest first. It used to take one lookup of the state before
each state event, seconds for a page of 30 call memberships under load (Smaltino's test,
2026-12-19); it now gets the same answers from one lookup for the page, as a page forwards did.

- Two state keys of one type, set in turns by Alice and Bob, with messages between: on a whole
  page backwards and forwards every state event names the event of the same key before it
  (`replaces_state`), its sender and its content; the oldest of each key names the state before
  the page, which the page does not show.
- A page with a `senders` filter leaves Bob's events out: Alice's events still name Bob's, the
  ones the page skips, as what they replaced, in both directions.
- A page that starts in the middle (`limit`, then `end` as `from`) agrees with the whole page.
- `unsigned.transaction_id` on a page backwards: on each of the reader's own messages, the
  transaction ID it was sent with; on no one else's.
- `unsigned.membership` on pages backwards, as Carol, who joins, leaves and joins again in
  between: each event has Carol's membership before it (her own membership events their new
  one), also on a filtered page and on two pages. Like the state before, this is now worked
  out once for the page instead of once for each state event.

Needs what scripts/fedlab.py needs. Takes a few seconds.

Usage: scripts/messagesbacktest.py [--keep]
"""
import json
import urllib.parse

from fedlab import check, run_lab

q = urllib.parse.quote
API = "/_matrix/client/v3"
TYPE = "org.example.counter"


def run(hs, peers):
    alice, a = hs.register("alice")
    bob, b = hs.register("bob")
    st, r = hs.req("POST", API + "/createRoom", {"preset": "public_chat"}, a)
    room = r["room_id"]
    path = f"{API}/rooms/{q(room, safe='')}"
    hs.req("POST", path + "/join", {}, b)
    # Raise Bob so that he may set the room's state too.
    st, levels = hs.req("GET", path + "/state/m.room.power_levels", None, a)
    levels.setdefault("users", {})[bob] = 50
    hs.req("PUT", path + "/state/m.room.power_levels", levels, a)

    # Before the page: one value for each key.
    history = {}  # key -> [(event_id, sender, content)] in order
    def set_state(key, n, who, token):
        content = {"n": n}
        st, r = hs.req("PUT", f"{path}/state/{TYPE}/{key}", content, token)
        check(st == 200, f"set {key}={n} as {who} ({st}, {r})")
        history.setdefault(key, []).append((r["event_id"], who, content))
    set_state("left", 0, alice, a)
    set_state("right", 0, bob, b)
    sent = [0]
    txns = {}  # event_id -> (sender, transaction ID)
    def say(body, token):
        sent[0] += 1
        st, r = hs.req("PUT", f"{path}/send/m.room.message/m{sent[0]}", {"msgtype": "m.text", "body": body}, token)
        txns[r["event_id"]] = (alice if token == a else bob if token == b else None, f"m{sent[0]}")
        return r["event_id"]
    start_marker = say("page starts", a)
    page_first = {key: len(events) for key, events in history.items()}
    for n in range(1, 13):
        who, token = (alice, a) if n % 2 else (bob, b)
        set_state("left" if n % 3 else "right", n, who, token)
        say(f"message {n}", token)

    def expected(event_id):
        """(prev_content, prev_sender, replaces_state) for one of the state events."""
        for key, events in history.items():
            for i, (eid, _, _) in enumerate(events):
                if eid == event_id:
                    return (events[i - 1][2], events[i - 1][1], events[i - 1][0]) if i else (None, None, None)
        return None

    def got(event):
        u = event.get("unsigned", {})
        return (u.get("prev_content"), u.get("prev_sender"), u.get("replaces_state"))

    def page(direction, limit, filt=None, frm=None):
        query = {"dir": direction, "limit": str(limit)}
        if filt is not None:
            query["filter"] = json.dumps(filt)
        if frm is not None:
            query["from"] = frm
        st, r = hs.req("GET", f"{path}/messages?{urllib.parse.urlencode(query)}", None, a)
        check(st == 200, f"/messages {query} answers ({st})")
        return r

    def ours(chunk):
        return [e for e in chunk if e.get("type") == TYPE]

    def verify(label, events):
        wrong = [(e["event_id"], got(e), expected(e["event_id"])) for e in events if got(e) != expected(e["event_id"])]
        check(events and not wrong, f"{label}: {len(events)} state events, each names what it replaced ({wrong[:2]})")

    backward = page("b", 100)
    ids_back = [e["event_id"] for e in backward["chunk"]]
    check(start_marker in ids_back, "the backward page reaches back before the turns")
    in_turns = [e for e in ours(backward["chunk"]) if ids_back.index(e["event_id"]) < ids_back.index(start_marker)]
    verify("whole page backwards", in_turns)
    oldest = {key: history[key][page_first[key]][0] for key in history}
    firsts = [e for e in in_turns if e["event_id"] in oldest.values()]
    check(len(firsts) == 2 and all(got(e)[2] == history[e["state_key"]][page_first[e["state_key"]] - 1][0] for e in firsts),
          "the oldest event of each key in the turns names the state before them")

    forward = page("f", 100)
    verify("whole page forwards", ours(forward["chunk"]))
    check([e["event_id"] for e in ours(forward["chunk"])] == [e["event_id"] for e in reversed(ours(backward["chunk"]))],
          "forwards and backwards give the same state events")

    alices = page("b", 100, {"senders": [alice]})
    verify("backwards, Alice's events only (Bob's left out)", ours(alices["chunk"]))
    check(any(got(e)[1] == bob for e in ours(alices["chunk"])),
          "... some of them name an event of Bob's that the page left out")

    alices_forward = page("f", 100, {"senders": [alice]})
    verify("forwards, Alice's events only (Bob's left out)", ours(alices_forward["chunk"]))

    first = page("b", 7)
    rest = page("b", 100, frm=first["end"])
    verify("two pages backwards, the second from the first's end", ours(first["chunk"]) + ours(rest["chunk"]))

    def txn_of(event):
        return event.get("unsigned", {}).get("transaction_id")
    mine = [e for e in backward["chunk"] if txns.get(e["event_id"], (None,))[0] == alice]
    others = [e for e in backward["chunk"] if e["sender"] != alice and txn_of(e) is not None]
    check(mine and all(txn_of(e) == txns[e["event_id"]][1] for e in mine) and not others,
          f"backwards: Alice's {len(mine)} messages carry their transaction IDs, no one else's events do")

    # Carol joins, leaves and joins again, with state and messages in between.
    carol, c = hs.register("carol")
    say("before Carol", a)
    for n in range(3):
        st, _ = hs.req("POST", path + "/join", {}, c)
        check(st == 200, f"Carol joins ({n + 1})")
        set_state("left", 100 + 2 * n, alice, a)
        say(f"Carol in ({n + 1})", b)
        if n < 2:
            st, _ = hs.req("POST", path + "/leave", {}, c)
            check(st == 200, f"Carol leaves ({n + 1})")
            set_state("right", 101 + 2 * n, bob, b)
            say(f"Carol out ({n + 1})", a)
    say("after Carol", a)

    def carol_page(direction, limit, filt=None, frm=None):
        query = {"dir": direction, "limit": str(limit)}
        if filt is not None:
            query["filter"] = json.dumps(filt)
        if frm is not None:
            query["from"] = frm
        st, r = hs.req("GET", f"{path}/messages?{urllib.parse.urlencode(query)}", None, c)
        check(st == 200, f"/messages as Carol {query} answers ({st})")
        return r

    # What Carol's membership was before each event, worked out from the whole room forwards.
    whole = carol_page("f", 500)["chunk"]
    want, current = {}, "leave"
    for e in whole:
        if e["type"] == "m.room.member" and e.get("state_key") == carol:
            current = e["content"]["membership"]
        want[e["event_id"]] = current
    check({"join", "leave"} <= set(want.values()), "Carol's membership changes inside the room's history")

    def memberships(label, chunk):
        wrong = [(e["event_id"], e["type"], e.get("unsigned", {}).get("membership"), want.get(e["event_id"]))
                 for e in chunk if e.get("unsigned", {}).get("membership") != want.get(e["event_id"])]
        check(chunk and not wrong, f"{label}: {len(chunk)} events, each with Carol's membership at it ({wrong[:2]})")

    memberships("as Carol, the whole room forwards", whole)
    memberships("as Carol, the whole room backwards", carol_page("b", 500)["chunk"])
    memberships("as Carol, Alice's events backwards", carol_page("b", 500, {"senders": [alice]})["chunk"])
    memberships("as Carol, state events backwards", carol_page("b", 500, {"types": [TYPE, "m.room.member"]})["chunk"])
    head = carol_page("b", 9)
    tail = carol_page("b", 500, frm=head["end"])
    memberships("as Carol, two pages backwards", head["chunk"] + tail["chunk"])


if __name__ == "__main__":
    run_lab([], run)
