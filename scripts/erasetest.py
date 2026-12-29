#!/usr/bin/env python3
"""Account erasure: `erase: true` on `/account/deactivate` (Matrix v1.10).

"Any users (or servers) which join the room after the erasure request are served redacted
copies of the events sent by this account. Users which had visibility on those events prior to
the erasure are still able to see unredacted copies. No redactions are sent and the erasure
request is not shared over federation." And the account's other data goes.

The lab: Alice and Bob share a room (and the mock server `early` is in it). Alice names it,
sets a topic that Bob replaces, sends messages (one edited, one sticky), and keeps account
data, a push rule, a filter, an email address, a display name and a custom profile field.
Then she deactivates with `erase: true`, and:

- Bob, who was there, still gets her messages as they were: `/messages`, `/event`, `/sync`,
  the bundled edit, the old topic in `prev_content`.
- Carol, who joins afterwards, gets redacted copies of them (same event IDs, content gone) in
  `/sync`, sliding sync, `/messages`, `/event` and `/context`, no bundled edit, the old topic
  redacted in `prev_content`, Alice's old membership without her display name; `/search` does
  not find them, and her sticky event is not in Carol's sticky section. The room's name, set by
  Alice and still the room's state, stays.
- Alice's account data, push rules, filters, receipts, thread subscriptions, email addresses and
  profile are gone.
- On `/event`, `/backfill` and `/get_missing_events`, the server `early` still sees both
  sticky messages. The server `mock` joins after erasure and gets a redacted copy of
  Alice's message even while it is sticky. Only Bob's sticky message is pushed to it.
- Nothing is sent: no redaction events, here or to the mock servers.
- Dave deactivates without `erase`: Carol, joining afterwards, sees his messages as they were.
- Deactivation itself (tracker #107, #108): Alice and Dave leave their rooms, Dave's open
  invite is rejected, and the delayed message he scheduled before is cancelled, never sent.

- An administrator gives Alice her account back. What she writes then goes out as it is, also to
  who joined after the erasure and to their servers, and is found; what was erased stays
  redacted for them, also as history that was fetched back. After a second erasure whoever
  joins gets all of it redacted, and Carol, who was there before that, only the older part.

Needs what scripts/fedlab.py needs. Takes a few seconds.

Usage: scripts/erasetest.py [--keep]
"""
import json, time, urllib.parse, uuid

from fedlab import BACKEND, base, check, query, run_lab
from roomadminfedtest import admin

q = urllib.parse.quote
SLIDING = "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync"


def check_sticky_history(hs, room, early, late, alice, bob, alice_sticky, bob_sticky, bob_topic):
    """Erasure takes precedence over the sticky exception to history visibility."""
    base = "/_matrix/federation/v1"
    # These messages are consecutive. Backfill includes Bob's message, while the
    # missing-events walk starts just before the topic update that followed it.
    backfill = f"{base}/backfill/{q(room)}?v={q(bob_sticky)}&limit=2"
    missing = {"latest_events": [bob_topic], "earliest_events": [], "limit": 2, "min_depth": 0}
    messages = [(alice_sticky, alice, "alice sticky secret"), (bob_sticky, bob, "bob sticky")]

    def message(pdu):
        return pdu.get("sender"), pdu.get("content")

    def valid(pdu):
        return (pdu.get("type") == "m.room.message"
                and (not pdu.get("content") or pdu.get("msc4354_sticky") == {"duration_ms": 600000})
                and "redacted_because" not in pdu.get("unsigned", {}))

    # A v11 PDU omits event_id. Use the original hashes from the early server's
    # single-event requests to identify copies across peers and in either order.
    hashes = {}
    for peer, joined in [(early, "before"), (late, "after")]:
        expected = {}
        for event_id, sender, body in messages:
            st, r = peer.fed(hs.fed, "GET", f"{base}/event/{q(event_id)}")
            assert st == 200 and len(r.get("pdus", [])) == 1, (joined, event_id, st, r)
            pdu = r["pdus"][0]
            digest = pdu["hashes"]["sha256"]
            if peer is early:
                hashes[event_id] = digest
            content = {} if peer is late and sender == alice else {"msgtype": "m.text", "body": body}
            expected[hashes[event_id]] = (sender, content)
            check(valid(pdu) and digest == hashes[event_id] and message(pdu) == (sender, content),
                  f"/event for {sender} on the server that joined {joined} erasure ({message(pdu)})")

        for route, key, (st, r) in [
            ("backfill", "pdus", peer.fed(hs.fed, "GET", backfill)),
            ("get_missing_events", "events", peer.fed(hs.fed, "POST", f"{base}/get_missing_events/{q(room)}", missing)),
        ]:
            events = r.get(key, [])
            got = {p["hashes"]["sha256"]: message(p) for p in events}
            check(st == 200 and len(events) == len(got) == 2 and got == expected and all(valid(p) for p in events),
                  f"/{route} returns both sticky messages to the server that joined {joined} erasure ({st}, {got})")


def run(hs, peers):
    mock, early = peers["mock"], peers["early"]
    alice, a = hs.register("alice")
    bob, b = hs.register("bob")
    carol, c = hs.register("carol")
    dave, d = hs.register("dave")
    _, d2 = hs.register("dora")
    _, f = hs.register("fay")
    _, operator = admin(hs)

    def ok(st, r, what):
        assert st == 200, (what, st, r)
        return r

    def send(token, room_id, content, event_type="m.room.message", query=""):
        path = f"/_matrix/client/v3/rooms/{q(room_id)}/send/{q(event_type)}/{uuid.uuid4().hex}"
        st, r = hs.req("PUT", path + (f"?{query}" if query else ""), content, token)
        return ok(st, r, "send")["event_id"]

    def text(token, room_id, body, query=""):
        return send(token, room_id, {"msgtype": "m.text", "body": body}, query=query)

    def join(token, room_id):
        st, r = hs.req("POST", f"/_matrix/client/v3/join/{q(room_id)}", {}, token)
        ok(st, r, "join")

    def messages(token, room_id):
        st, r = hs.req("GET", f"/_matrix/client/v3/rooms/{q(room_id)}/messages?dir=b&limit=100", None, token)
        return {e["event_id"]: e for e in ok(st, r, "messages")["chunk"]}

    def event(token, room_id, event_id):
        st, r = hs.req("GET", f"/_matrix/client/v3/rooms/{q(room_id)}/event/{q(event_id)}", None, token)
        return ok(st, r, "event")

    def deactivate(token, user, erase):
        body = {"erase": True} if erase else {}
        st, r = hs.req("POST", "/_matrix/client/v3/account/deactivate", body, token)
        body["auth"] = {"type": "m.login.password", "session": r.get("session"),
                        "identifier": {"type": "m.id.user", "user": user}, "password": "pwpwpwpw"}
        st, r = hs.req("POST", "/_matrix/client/v3/account/deactivate", body, token)
        return st, r

    def body_of(ev):
        return ev.get("content", {}).get("body")

    # ---------------------------------------------------------------- before the erasure
    st, r = hs.req("POST", "/_matrix/client/v3/createRoom",
                   {"preset": "public_chat", "room_version": "11", "name": "Erasure lab",
                    "power_level_content_override": {"events": {"m.room.topic": 0}}}, a)
    room = ok(st, r, "createRoom")["room_id"]
    join(b, room)
    early.join(hs.fed, room, "eve")
    ok(*hs.req("PUT", f"/_matrix/client/v3/profile/{q(alice)}/displayname", {"displayname": "Alice Example"}, a), "displayname")
    ok(*hs.req("PUT", f"/_matrix/client/v3/profile/{q(alice)}/m.tz", {"m.tz": "Europe/Amsterdam"}, a), "m.tz")
    st, r = hs.req("PUT", f"/_matrix/client/v3/rooms/{q(room)}/state/m.room.topic/", {"topic": "alice's topic"}, a)
    alice_topic = ok(st, r, "topic")["event_id"]
    first = text(a, room, "alice secret one")
    second = text(a, room, "alice secret two")
    edit = send(a, room, {"msgtype": "m.text", "body": "* alice secret edited",
                          "m.new_content": {"msgtype": "m.text", "body": "alice secret edited"},
                          "m.relates_to": {"rel_type": "m.replace", "event_id": first}})
    alice_sticky = text(a, room, "alice sticky secret", "org.matrix.msc4354.sticky_duration_ms=600000")
    bob_sticky = text(b, room, "bob sticky", "org.matrix.msc4354.sticky_duration_ms=600000")
    st, r = hs.req("PUT", f"/_matrix/client/v3/rooms/{q(room)}/state/m.room.topic/", {"topic": "bob's topic"}, b)
    bob_topic = ok(st, r, "topic")["event_id"]
    last_before = text(b, room, "bob after alice")

    # Alice's other data.
    ok(*hs.req("PUT", f"/_matrix/client/v3/user/{q(alice)}/account_data/net.example.private", {"secret": 1}, a), "account data")
    ok(*hs.req("PUT", f"/_matrix/client/v3/user/{q(alice)}/rooms/{q(room)}/account_data/net.example.room", {"secret": 2}, a), "room account data")
    ok(*hs.req("PUT", f"/_matrix/client/v3/user/{q(alice)}/rooms/{q(room)}/tags/u.secret", {}, a), "tag")
    ok(*hs.req("PUT", "/_matrix/client/v3/pushrules/global/override/net.example.rule",
               {"actions": [], "conditions": [{"kind": "event_match", "key": "content.body", "pattern": "secret"}]}, a), "push rule")
    ok(*hs.req("POST", f"/_matrix/client/v3/user/{q(alice)}/filter", {"room": {"timeline": {"limit": 5}}}, a), "filter")
    for kind in ("m.read", "m.read.private"):
        ok(*hs.req("POST", f"/_matrix/client/v3/rooms/{q(room)}/receipt/{kind}/{q(last_before)}", {}, a), kind)
    ok(*hs.req("PUT", f"/_matrix/client/unstable/io.element.msc4306/rooms/{q(room)}/thread/{q(second)}/subscription", {}, a), "thread subscription")
    user = ("user_pk", f"(SELECT id FROM {base('users')} WHERE user_id = '{alice}')") if BACKEND == "mysql" else ("user_id", f"'{alice}'")
    query(f"INSERT INTO {base('user_threepids')} ({user[0]}, medium, address, validated_at, added_at)"
          f" VALUES ({user[1]}, 'email', 'alice@example.org', 0, 0)")
    st, r = hs.req("GET", "/_matrix/client/v3/account/3pid", None, a)
    check(st == 200 and len(r.get("threepids", [])) == 1, f"Alice has an email address before ({r})")

    # Dave, deactivated without erase, in a room of his own with Bob.
    st, r = hs.req("POST", "/_matrix/client/v3/createRoom", {"preset": "public_chat", "room_version": "11"}, d)
    control = ok(st, r, "createRoom")["room_id"]
    join(b, control)
    dave_said = text(d, control, "dave keeps his words")
    # A room of Bob's that Alice is in, for the state of a room left (at the end).
    st, r = hs.req("POST", "/_matrix/client/v3/createRoom", {"preset": "public_chat", "room_version": "11"}, b)
    third = ok(st, r, "createRoom")["room_id"]
    join(a, third)
    # Dave has a delayed message pending and an invite open when he deactivates: deactivation
    # cancels the one (tracker #107) and rejects the other (#108).
    st, r = hs.req("PUT", f"/_matrix/client/v3/rooms/{q(control)}/send/m.room.message/later-{uuid.uuid4().hex}"
                   "?org.matrix.msc4140.delay=4000", {"msgtype": "m.text", "body": "dave from beyond"}, d)
    check(st == 200 and r.get("delay_id"), f"Dave schedules a delayed message ({st}, {r})")
    delay_id = r.get("delay_id")
    st, r = hs.req("POST", "/_matrix/client/v3/createRoom", {"preset": "private_chat", "invite": [dave]}, b)
    invited = ok(st, r, "createRoom with Dave invited")["room_id"]

    def alice_rows():
        return {t: query(f"SELECT count(*) FROM {t} WHERE user_id = '{alice}'")[0][0]
                for t in ("account_data", "push_rules", "filters", "receipts", "thread_subscriptions", "user_threepids", "pushers")}

    before = alice_rows()
    check(before["account_data"] != "0" and before["push_rules"] == "1" and before["filters"] != "0"
          and before["receipts"] == "2" and before["thread_subscriptions"] == "1",
          f"Alice has account data, a push rule, a filter, receipts and a thread subscription before ({before})")

    # ---------------------------------------------------------------- the erasure
    marks = {p: p.count() for p in (mock, early)}
    st, r = deactivate(a, "alice", erase=True)
    check(st == 200 and r.get("id_server_unbind_result") == "success", f"deactivation with erase: true succeeds ({st}, {r})")
    st, r = deactivate(d, "dave", erase=False)
    check(st == 200, f"deactivation without erase succeeds ({st}, {r})")
    deactivated_at = time.time()
    erased = query("SELECT user_id FROM erased_users")
    check(erased == [[alice]], f"Alice is marked as erased, Dave is not ({erased})")

    after = alice_rows()
    check(all(n == "0" for n in after.values()),
          f"Alice's account data, push rules, filters, receipts, thread subscriptions, email addresses and pushers are gone ({after})")
    st, r = hs.req("GET", f"/_matrix/client/v3/profile/{q(alice)}", None, b)
    check("displayname" not in r and "avatar_url" not in r and "m.tz" not in r, f"her profile is empty ({st}, {r})")

    def membership(room_id, user):
        st, r = hs.req("GET", f"/_matrix/client/v3/rooms/{q(room_id)}/state/m.room.member/{q(user)}", None, b)
        return r.get("membership") if st == 200 else st
    m = (membership(room, alice), membership(control, dave), membership(invited, dave))
    check(m == ("leave", "leave", "leave"), f"deactivation left Alice's and Dave's rooms and rejected Dave's invite ({m})")
    pending = query(f"SELECT count(*) FROM delayed_events WHERE delay_id = '{delay_id}' AND finalised_ts IS NULL")
    check(pending == [["0"]], f"Dave's delayed message is no longer pending ({pending})")
    time.sleep(max(0.0, deactivated_at + 6 - time.time()))
    bodies = [body_of(e) for e in messages(b, control).values()]
    check("dave from beyond" not in bodies, f"and it is not sent when its time comes ({bodies})")

    # Carol joins both rooms after the erasure; so does a user of the mock server.
    join(c, room)
    join(c, control)
    mock.join(hs.fed, room, "mallory")
    mock.join(hs.fed, control, "mallory")

    # ---------------------------------------------------------------- Bob, who was there
    print("-- Bob, who was there before")
    seen = messages(b, room)
    check(body_of(seen.get(first, {})) == "alice secret one" and body_of(seen.get(second, {})) == "alice secret two",
          "/messages: Bob still gets Alice's messages as they were")
    check(seen.get(first, {}).get("unsigned", {}).get("m.relations", {}).get("m.replace", {}).get("event_id") == edit,
          "and the bundled edit")
    check(seen.get(bob_topic, {}).get("unsigned", {}).get("prev_content") == {"topic": "alice's topic"},
          f"and Alice's topic as the prev_content of Bob's ({seen.get(bob_topic, {}).get('unsigned')})")
    check(body_of(event(b, room, second)) == "alice secret two", "/event: the original")
    st, r = hs.req("GET", "/_matrix/client/v3/sync?timeout=0&filter=" + q(json.dumps({"room": {"timeline": {"limit": 50}}})), None, b)
    timeline = {e["event_id"]: e for e in r.get("rooms", {}).get("join", {}).get(room, {}).get("timeline", {}).get("events", [])}
    check(body_of(timeline.get(second, {})) == "alice secret two", "/sync: the original")
    names = [e.get("content", {}).get("displayname") for e in seen.values()
             if e.get("type") == "m.room.member" and e.get("state_key") == alice]
    check("Alice Example" in names, f"and Alice's old membership with her display name ({names})")

    # ---------------------------------------------------------------- Carol, who joined after
    print("-- Carol, who joined after the erasure")
    seen = messages(c, room)
    for event_id, what in ((first, "the first message"), (second, "the second"), (edit, "the edit"), (alice_sticky, "the sticky one")):
        ev = seen.get(event_id)
        check(ev is not None and ev.get("content") == {} and ev.get("sender") == alice,
              f"/messages: {what} is there, redacted ({ev and ev.get('content')})")
    check(body_of(seen.get(last_before, {})) == "bob after alice", "Bob's messages are not")
    check("m.replace" not in seen.get(first, {}).get("unsigned", {}).get("m.relations", {}),
          f"no bundled edit ({seen.get(first, {}).get('unsigned', {}).get('m.relations')})")
    alice_topic_ev = seen.get(alice_topic, {})
    check(alice_topic_ev.get("content") == {}, f"Alice's old topic is redacted ({alice_topic_ev.get('content')})")
    prev = seen.get(bob_topic, {}).get("unsigned", {}).get("prev_content")
    check(seen.get(bob_topic, {}).get("content") == {"topic": "bob's topic"} and prev is not None and "topic" not in prev,
          f"Bob's topic is there, its prev_content redacted ({prev})")
    name = [e for e in seen.values() if e.get("type") == "m.room.name"]
    create = [e for e in seen.values() if e.get("type") == "m.room.create"]
    check(name and name[0].get("content") == {"name": "Erasure lab"} and name[0].get("sender") == alice,
          f"the room's name, set by Alice and still the room's state, stays ({name and name[0].get('content')})")
    check(create and create[0].get("content", {}).get("room_version") == "11", "so does the create event")
    names = [e.get("content", {}).get("displayname") for e in seen.values()
             if e.get("type") == "m.room.member" and e.get("state_key") == alice]
    check(names and not any(names), f"Alice's memberships carry no display name ({names})")

    ev = event(c, room, second)
    check(ev.get("event_id") == second and ev.get("content") == {}, f"/event: redacted ({ev.get('content')})")
    # Clients (ruma, so matrix-rust-sdk, and matrix-js-sdk) tell a redacted event by
    # unsigned.redacted_because; without it an empty message fails to parse.
    because = ev.get("unsigned", {}).get("redacted_because", {})
    check(because.get("type") == "m.room.redaction" and because.get("sender") == alice
          and because.get("redacts") == second and because.get("content", {}).get("redacts") == second
          and str(because.get("event_id", "")).startswith("$") and because.get("event_id") != second,
          f"/event: the copy carries a redacted_because from Alice for it ({because})")
    st, r = hs.req("GET", f"/_matrix/client/v3/rooms/{q(room)}/context/{q(second)}?limit=10", None, c)
    around = {e["event_id"]: e for e in r.get("events_before", []) + r.get("events_after", [])}
    check(st == 200 and r.get("event", {}).get("content") == {} and around.get(first, {}).get("content") == {},
          f"/context: the event and those around it redacted ({st}, {r.get('event', {}).get('content')})")
    st, r = hs.req("GET", "/_matrix/client/v3/sync?timeout=0&filter=" + q(json.dumps({"room": {"timeline": {"limit": 50}}})), None, c)
    joined = r.get("rooms", {}).get("join", {}).get(room, {})
    timeline = {e["event_id"]: e for e in joined.get("timeline", {}).get("events", [])}
    check(second in timeline and timeline[second].get("content") == {}, f"/sync: redacted ({timeline.get(second, {}).get('content')})")
    check(timeline.get(second, {}).get("unsigned", {}).get("redacted_because", {}).get("event_id") == because.get("event_id"),
          "/sync: the same redacted_because as /event")
    check(body_of(timeline.get(last_before, {})) == "bob after alice", "with Bob's messages as they are")
    sticky = [e["event_id"] for e in joined.get("msc4354_sticky", {}).get("events", []) + joined.get("timeline", {}).get("events", [])
              if e.get("event_id") in (alice_sticky, bob_sticky) and body_of(e)]
    check(alice_sticky not in sticky and bob_sticky in sticky, f"her sticky event is not handed out as sticky, Bob's is ({sticky})")
    body = {"conn_id": "carol", "lists": {"all": {"ranges": [[0, 9]], "timeline_limit": 50, "required_state": []}}}
    st, r = hs.req("POST", f"{SLIDING}?timeout=0", body, c)
    ss = {e["event_id"]: e for e in r.get("rooms", {}).get(room, {}).get("timeline", [])}
    check(second in ss and ss[second].get("content") == {}, f"sliding sync: redacted ({ss.get(second, {}).get('content')})")
    st, r = hs.req("GET", f"/_matrix/client/v1/rooms/{q(room)}/relations/{q(first)}", None, c)
    rel = {e["event_id"]: e for e in r.get("chunk", [])}
    check(rel.get(edit, {}).get("content") == {}, f"/relations: the edit redacted ({rel.get(edit, {}).get('content')})")

    def search(token):
        st, r = hs.req("POST", "/_matrix/client/v3/search", {"search_categories": {"room_events": {"search_term": "secret"}}}, token)
        return [h["result"]["event_id"] for h in r.get("search_categories", {}).get("room_events", {}).get("results", [])]

    hits_c, hits_b = search(c), search(b)
    check(not ({first, second} & set(hits_c)), f"/search does not find her messages for Carol ({len(hits_c)} hits)")
    check({first, second} <= set(hits_b), f"but does for Bob ({len(hits_b)} hits)")

    # Rendered state: /members at the point just before Alice's leave has her join, with her
    # display name: redacted for Carol (superseded state of an erased account, like in a
    # timeline), as it was for Bob.
    st, r = hs.req("GET", f"/_matrix/client/v3/rooms/{q(room)}/messages?dir=b&limit=100", None, c)
    chrono = list(reversed(ok(st, r, "messages")["chunk"]))
    leave_at = next((i for i, e in enumerate(chrono) if e.get("type") == "m.room.member"
                     and e.get("state_key") == alice and e.get("content", {}).get("membership") == "leave"), None)
    check(leave_at is not None, "Carol sees Alice's leave in the timeline")
    limit = len(chrono) - (leave_at or 0)
    flt = {"room": {"timeline": {"limit": limit}, "rooms": [room]}}
    st, r = hs.req("GET", "/_matrix/client/v3/sync?timeout=0&filter=" + q(json.dumps(flt)), None, c)
    joined = r.get("rooms", {}).get("join", {}).get(room, {})
    tl = joined.get("timeline", {}).get("events", [])
    starts_at_leave = bool(tl) and tl[0].get("state_key") == alice and tl[0].get("content", {}).get("membership") == "leave"
    in_state = [e for e in joined.get("state", {}).get("events", []) if e.get("type") == "m.room.member" and e.get("state_key") == alice]
    # The `state` section leaves out what the timeline has, so for a joined room it holds only
    # current state (served as it is); superseded state shows up for a room left, below.
    hers_anywhere = [e.get("content", {}) for e in joined.get("state", {}).get("events", []) + tl
                     if e.get("type") == "m.room.member" and e.get("state_key") == alice]
    check(starts_at_leave and not in_state and all("displayname" not in c_ for c_ in hers_anywhere),
          f"a limited /sync starting at her leave carries no display name of hers ({hers_anywhere})")
    prev_batch = joined.get("timeline", {}).get("prev_batch")
    st, r = hs.req("GET", f"/_matrix/client/v3/rooms/{q(room)}/members?at={q(prev_batch or '')}", None, c)
    hers = [e for e in r.get("chunk", []) if e.get("state_key") == alice]
    check(st == 200 and len(hers) == 1 and hers[0].get("content", {}).get("membership") == "join"
          and "displayname" not in hers[0].get("content", {}),
          f"/members at that point: her join, redacted ({st}, {[e.get('content') for e in hers]})")
    st, r = hs.req("GET", f"/_matrix/client/v3/rooms/{q(room)}/members?at={q(prev_batch or '')}", None, b)
    hers = [e for e in r.get("chunk", []) if e.get("state_key") == alice]
    check(hers and hers[0].get("content", {}).get("displayname") == "Alice Example",
          f"but as it was for Bob ({[e.get('content') for e in hers]})")

    # ---------------------------------------------------------------- other servers
    print("-- other servers")

    def fed_event(peer, event_id):
        st, r = peer.fed(hs.fed, "GET", f"/_matrix/federation/v1/event/{q(event_id)}")
        pdus = r.get("pdus", [])
        return st, pdus[0] if pdus else {}

    st, pdu = fed_event(mock, second)
    check(st == 200 and pdu.get("content") == {} and pdu.get("sender") == alice,
          f"/event: a server that joined after gets the redacted copy ({st}, {pdu.get('content')})")
    check("redacted_because" not in pdu.get("unsigned", {}),
          "over federation the copy carries no redacted_because (servers redact by the algorithm)")
    st, pdu = fed_event(early, second)
    check(st == 200 and body_of(pdu) == "alice secret two", f"one that was there before, the original ({st}, {pdu.get('content')})")
    st, r = mock.fed(hs.fed, "GET", f"/_matrix/federation/v1/backfill/{q(room)}?v={q(last_before)}&limit=50")
    got = [(p.get("sender"), p.get("type"), p.get("content")) for p in r.get("pdus", [])]
    alices = [g for g in got if g[0] == alice and g[1] == "m.room.message"]
    check(st == 200 and len(alices) >= 3 and all(g[2] == {} for g in alices),
          f"/backfill: her messages redacted ({st}, {[g[2] for g in alices]})")
    check(any(g[0] == bob and (g[2] or {}).get("body") == "bob sticky" for g in got), "Bob's as they are")
    check_sticky_history(hs, room, early, mock, alice, bob, alice_sticky, bob_sticky, bob_topic)
    time.sleep(1.5)
    pushed = [p.get("content", {}).get("body") for req in mock.requests(marks[mock]) for p in req["body"].get("pdus", [])]
    check("alice sticky secret" not in pushed and "bob sticky" in pushed,
          f"the joining server is pushed Bob's sticky event, not Alice's ({pushed})")

    print("-- nothing sent")
    redactions = query(f"SELECT count(*) FROM events WHERE room_id IN ('{room}', '{control}') AND event_type = 'm.room.redaction'")
    check(redactions == [["0"]], f"no redaction events ({redactions})")
    sent = [p.get("type") for peer in (mock, early) for req in peer.requests(marks[peer]) for p in req["body"].get("pdus", [])]
    check("m.room.redaction" not in sent, f"none sent to other servers ({sorted(set(sent))})")

    # ---------------------------------------------------------------- without erase
    print("-- deactivation without erase")
    seen = messages(c, control)
    check(body_of(seen.get(dave_said, {})) == "dave keeps his words", "Carol, joining after, sees Dave's message as it was")
    check(body_of(event(c, control, dave_said)) == "dave keeps his words", "also with /event")
    st, pdu = fed_event(mock, dave_said)
    check(st == 200 and body_of(pdu) == "dave keeps his words", f"and so does a server that joined after ({st})")


    # ---------------------------------------------------------------- a room left
    # Carol joins Bob's room after the erasure and leaves; then Bob bans Alice, which
    # supersedes her leave. Carol's sync of the left room has the state at her leave: Alice's
    # leave, which the deactivation sent after the erasure.
    print("-- the state of a room Carol left")
    join(c, third)
    ok(*hs.req("POST", f"/_matrix/client/v3/rooms/{q(third)}/leave", {}, c), "Carol leaves")
    ok(*hs.req("POST", f"/_matrix/client/v3/rooms/{q(third)}/ban", {"user_id": alice}, b), "Bob bans Alice afterwards")
    flt = {"room": {"include_leave": True, "timeline": {"limit": 1}, "rooms": [third]}}
    st, r = hs.req("GET", "/_matrix/client/v3/sync?timeout=0&filter=" + q(json.dumps(flt)), None, c)
    left = r.get("rooms", {}).get("leave", {}).get(third, {})
    hers = [e for e in left.get("state", {}).get("events", []) if e.get("type") == "m.room.member" and e.get("state_key") == alice]
    check(st == 200 and len(hers) == 1 and hers[0].get("content") == {"membership": "leave"},
          f"sync's `state` of the left room: Alice's superseded leave, which came after the erasure, as it is ({hers})")

    # ---------------------------------------------------------------- an account given back
    print("-- Alice gets her account back")
    account = f"/_synapse/admin/v2/users/{q(alice)}"
    ok(*hs.req("PUT", account, {"deactivated": False, "password": "pwpwpwpw"}, operator), "reactivation")

    def back():
        st, r = hs.req("POST", "/_matrix/client/v3/login", {
            "type": "m.login.password", "identifier": {"type": "m.id.user", "user": alice}, "password": "pwpwpwpw"})
        token = ok(st, r, "login")["access_token"]
        join(token, room)
        return token

    a = back()
    again = text(a, room, "alice again, no secret")
    again_edit = send(a, room, {"msgtype": "m.text", "body": "* alice edited again",
                                "m.new_content": {"msgtype": "m.text", "body": "alice edited again"},
                                "m.relates_to": {"rel_type": "m.replace", "event_id": again}})
    join(d2, room)

    def looks(token, room_id=room):
        """What this user gets as the bodies of the old and of the new message, everywhere."""
        flt = q(json.dumps({"room": {"timeline": {"limit": 100}, "rooms": [room_id]}}))
        st, r = hs.req("GET", f"/_matrix/client/v3/sync?timeout=0&filter={flt}", None, token)
        in_sync = {e["event_id"]: e for e in r["rooms"]["join"][room_id]["timeline"]["events"]}
        body = {"conn_id": uuid.uuid4().hex, "lists": {"all": {"ranges": [[0, 9]], "timeline_limit": 100, "required_state": []}}}
        st, r = hs.req("POST", f"{SLIDING}?timeout=0", body, token)
        sliding = {e["event_id"]: e for e in r["rooms"][room_id]["timeline"]}
        places = {"messages": messages(token, room_id), "sync": in_sync, "sliding sync": sliding,
                  "event": {i: event(token, room_id, i) for i in (second, again)}}
        found = search(token)
        return {**{where: [body_of(seen.get(i, {})) for i in (second, again)] for where, seen in places.items()},
                "search": [second in found, again in found]}

    old, new = "alice secret two", "alice again, no secret"
    everywhere = ("messages", "sync", "sliding sync", "event")
    whole = {**dict.fromkeys(everywhere, [old, new]), "search": [True, True]}
    part = {**dict.fromkeys(everywhere, [None, new]), "search": [False, True]}
    none = {**dict.fromkeys(everywhere, [None, None]), "search": [False, False]}
    check(looks(b) == whole, f"Bob gets both her old message and her new one ({looks(b)})")
    check(looks(c) == part, f"Carol, there since the erasure, gets the new one as it is and the old one redacted ({looks(c)})")
    check(looks(d2) == part, f"and so does who joins now ({looks(d2)})")
    check(looks(a) == whole, f"Alice herself gets both ({looks(a)})")
    bundle = event(c, room, again).get("unsigned", {}).get("m.relations", {}).get("m.replace", {}).get("event_id")
    check(bundle == again_edit, f"the edit of the new one comes with it ({bundle})")
    both = [body_of(fed_event(mock, i)[1]) for i in (second, again)]
    check(both == [None, new], f"/event: the server that joined after the erasure gets the same ({both})")

    print("-- history that was fetched back")
    places = {i: query(f"SELECT stream_ordering FROM events WHERE event_id = '{i}'")[0][0] for i in (second, again)}
    for position, event_id in enumerate(places, -2_000_000):
        query(f"UPDATE events SET stream_ordering = {position} WHERE event_id = '{event_id}'")
    got = {who: [body_of(event(token, room, i)) for i in (second, again)] for who, token in (("bob", b), ("carol", c))}
    check(got == {"bob": [old, new], "carol": [None, new]}, f"/event goes by when it was sent ({got})")
    found = search(c)
    check(second not in found and again in found, "and so does /search")
    for event_id, position in places.items():
        query(f"UPDATE events SET stream_ordering = {position} WHERE event_id = '{event_id}'")

    print("-- Alice is erased again")
    st, r = deactivate(a, "alice", erase=True)
    check(st == 200, f"a second erasure succeeds ({st}, {r})")
    join(f, room)
    check(looks(f) == none, f"who joins after it gets both redacted ({looks(f)})")
    check(looks(c) == part, f"Carol, who was there, still gets only the older one redacted ({looks(c)})")
    check(looks(b) == whole, f"and Bob none ({looks(b)})")


if __name__ == "__main__":
    run_lab(["mock", "early"], run)
