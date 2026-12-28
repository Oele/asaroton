#!/usr/bin/env python3
"""Small points of the specification, each of which a Sytest test found wrong.

  * `PUT /typing` without a `timeout`, which is optional, and the other server hears that a typing
    notice ran out;
  * a receipt of a type that does not exist: 400, and nothing is stored;
  * `/context` with `lazy_load_members`: the members who sent the events that are shown, and the
    rest of the state; its `limit` is for the events before and after together, also 0; its filter
    goes for those and for the state, which is that of the last event in the answer;
  * a user's tags go along to the room that replaces an upgraded one, for whoever upgrades it and
    for whoever follows, but not over tags they gave the new room;
  * the error code another server gives for a join reaches the client, unless the client would
    take it to be about its own session;
  * a federation request with a fraction in its body, which cannot be signed: 400 M_BAD_JSON;
  * a transaction of more than 50 PDUs or 100 EDUs: 400;
  * the notary looks for a key it is asked for and does not hold, also when it holds another;
  * a room joined and left between two syncs comes with its state as of the leave;
  * `/register` with `inhibit_login` answers with the user ID and does not mention a device;
  * `createRoom` that invites somebody by e-mail address, which Asaroton cannot do, is refused
    as `/invite` is, and makes no room;
  * a room is reported by anybody who came across it, an event only by a member of its room;
  * `/members` with a membership to pick and one to leave out gives whoever passes one of the two;
  * a thread does not start from an event that belongs to another; from a plain reply it does;
  * a room that an administrator closed takes no knocks, here or on another server;
  * the first device update after the ones that a join sent names one of them as the one before.

Needs what scripts/fedlab.py needs. Takes about fifteen seconds.

Usage: scripts/specdetailstest.py [--keep]     (--keep leaves the work directory and database)
"""
import json
import re
import time
import uuid
from urllib.parse import quote

from nacl.signing import SigningKey

from fedlab import b64, check, run_lab, wait_for
from roomadminfedtest import admin

API, FED = "/_matrix/client/v3", "/_matrix/federation"


def scenario(hs, peers):
    remote = peers["remote"]
    q = lambda s: quote(s, safe="")
    ann, a = hs.register("ann")
    ben, b = hs.register("ben")
    cat, c = hs.register("cat")

    def ok(method, path, body=None, token=a):
        st, r = hs.req(method, API + path, body, token)
        assert st == 200, (method, path, st, r)
        return r

    def say(room, token, text):
        return ok("PUT", f"/rooms/{q(room)}/send/m.room.message/{uuid.uuid4().hex}", {"msgtype": "m.text", "body": text}, token)["event_id"]

    room = ok("POST", "/createRoom", {"preset": "public_chat", "room_version": "10", "name": "Details"})["room_id"]
    for token in (b, c):
        ok("POST", f"/join/{q(room)}", {}, token)

    print("-- typing")
    path = f"{API}/rooms/{q(room)}/typing/{q(ann)}"

    def typing():
        rooms = ok("GET", "/sync?timeout=0", None, b)["rooms"]["join"]
        return [u for e in rooms[room]["ephemeral"]["events"] if e["type"] == "m.typing" for u in e["content"]["user_ids"]]

    st, r = hs.req("PUT", path, {"typing": True}, a)
    check(st == 200 and typing() == [ann], f"without a timeout ({st} {r.get('errcode', '')})")
    st, _ = hs.req("PUT", path, {"typing": False}, a)
    check(st == 200 and typing() == [], f"and no longer ({st})")
    st, _ = hs.req("PUT", path, {"typing": True, "timeout": 20000}, a)
    check(st == 200 and typing() == [ann], f"with a timeout ({st})")
    st, _ = hs.req("PUT", path, {"timeout": 20000}, a)
    check(st == 400, f"without `typing` it is refused ({st})")
    shared = ok("POST", "/createRoom", {"preset": "public_chat", "room_version": "11"})["room_id"]
    remote.join(hs.fed, shared, "ria")
    ok("POST", f"/join/{q(shared)}", {}, b)
    ok("PUT", f"/rooms/{q(shared)}/typing/{q(ann)}", {"typing": True, "timeout": 1500})
    told = lambda: [e["content"]["typing"] for r in remote.requests() for e in r["body"].get("edus", [])
                    if e["edu_type"] == "m.typing" and e["content"]["room_id"] == shared]
    # Longer than the start can be held back at the sender, a second after Ben's join was sent. Ben's
    # client keeps asking who types, also in the moment that Ann's time is up.
    wait_for(lambda: ok("GET", "/sync?timeout=0", None, b) and told() == [True, False], 8, 0.02)
    check(told() == [True, False], f"the other server hears when it runs out ({told()})")

    print("-- receipts")
    event = say(room, a, "one")
    for kind, want in (("m.read", 200), ("m.read.private", 200), ("m.fully_read", 200), ("m.example", 400), ("org.example.read", 400)):
        st, r = hs.req("POST", f"{API}/rooms/{q(room)}/receipt/{kind}/{q(event)}", {}, b)
        check(st == want, f"{kind}: {st} {r.get('errcode', '')}")
    seen = json.dumps(ok("GET", "/sync?timeout=0", None, b))
    check("m.example" not in seen and "org.example.read" not in seen, "the unknown ones are not kept")

    print("-- context")
    middle = say(room, b, "two")
    say(room, a, "three")

    def context(event_filter):
        r = ok("GET", f"/rooms/{q(room)}/context/{q(middle)}?limit=2&filter={q(json.dumps(event_filter))}")
        members = sorted(e["state_key"] for e in r["state"] if e["type"] == "m.room.member")
        return members, sorted(e["type"] for e in r["state"] if e["type"] != "m.room.member")

    everyone, others = context({})
    check(everyone == sorted([ann, ben, cat]), f"every member without lazy loading ({len(everyone)})")
    lazily, same = context({"lazy_load_members": True})
    check(lazily == sorted([ann, ben]) and same == others and "m.room.create" in same, f"the senders with it, and all other state ({lazily}, {len(same)})")

    place = ok("POST", "/createRoom", {"preset": "public_chat", "room_version": "11", "name": "Then"})["room_id"]
    ok("POST", f"/join/{q(place)}", {}, b)
    said = [say(place, a if n % 2 else b, str(n)) for n in range(6)]
    ok("PUT", f"/rooms/{q(place)}/state/m.room.name/", {"name": "Later"})
    ok("POST", f"/join/{q(place)}", {}, c)
    said += [say(place, c, str(n)) for n in range(6, 9)]

    def around(event, limit, token=a, **event_filter):
        r = ok("GET", f"/rooms/{q(place)}/context/{q(event)}?limit={limit}&filter={q(json.dumps(event_filter))}", None, token)
        state = {(e["type"], e["state_key"]): e["content"].get("name", e["content"].get("membership")) for e in r["state"]}
        body = lambda e: e["content"].get("body", e["type"])
        # An empty list is left out of the answer.
        return [body(e) for e in r.get("events_before", [])][::-1], body(r["event"]), [body(e) for e in r.get("events_after", [])], state, r

    for limit in (0, 1, 2, 5, 20):
        before, event, after, _, r = around(said[3], limit)
        check((event, len(before), len(after)) == ("3", limit // 2, min(limit - limit // 2, 7)) and r["start"] and r["end"],
              f"limit {limit}: {len(before)} events before it and {len(after)} after it")
    name, member = ("m.room.name", ""), lambda user: ("m.room.member", user)
    for event, limit, last, called, there in ((1, 2, "2", "Then", False), (1, 0, "1", "Then", False), (5, 2, "m.room.name", "Later", False), (7, 2, "8", "Later", True)):
        for lazy in (False, True):
            _, event_there, after, state, _ = around(said[event], limit, lazy_load_members=lazy)
            check([event_there, *after][-1] == last and state.get(name) == called and (member(cat) in state) == there and ("m.room.create", "") in state,
                  f"the state is that of the last event, {last}: the name is {state.get(name)}, Cat is {state.get(member(cat))}{', lazily' if lazy else ''}")
    before, event, after, state, _ = around(said[5], 10, types=["m.room.name", "m.room.create"])
    check((before, event, after) == ([], "5", ["m.room.name"]) and set(state) == {name, ("m.room.create", "")}, f"a filter goes for what is around it and for the state, not for the event ({before}, {event}, {after}, {sorted(state)})")
    before, event, after, state, _ = around(said[5], 10, not_senders=[ann])
    check((before, event, after) == (["m.room.member", "0", "2", "4"][-len(before):], "5", ["m.room.member", "6", "7", "8"]) and set(state) == {member(ben), member(cat)}, f"also by sender ({before}, {event}, {after}, {sorted(state)})")
    ok("POST", f"/rooms/{q(place)}/leave", {}, b)
    ok("PUT", f"/rooms/{q(place)}/state/m.room.name/", {"name": "After Ben"})
    _, _, _, state, _ = around(said[8], 20, b)
    check(state.get(name) == "Later" and state.get(member(ben)) == "leave", f"for who left, the state goes no further than the leave ({state.get(name)}, {state.get(member(ben))})")
    _, _, _, state, _ = around(said[1], 2, b)
    check(state.get(name) == "Then" and state.get(member(ben)) == "join", f"and before that it is that of the event as well ({state.get(name)}, {state.get(member(ben))})")

    print("-- tags")
    tags = lambda room, user, token: ok("GET", f"/user/{q(user)}/rooms/{q(room)}/tags", None, token)["tags"]
    for user, token in ((ann, a), (ben, b), (cat, c)):
        ok("PUT", f"/user/{q(user)}/rooms/{q(room)}/tags/u.work", {"order": 0.5}, token)
    new = ok("POST", f"/rooms/{q(room)}/upgrade", {"new_version": "11"})["replacement_room"]
    check(tags(new, ann, a) == {"u.work": {"order": 0.5}}, f"for who upgrades the room ({tags(new, ann, a)})")
    ok("POST", f"/join/{q(new)}", {}, b)
    check(tags(new, ben, b) == {"u.work": {"order": 0.5}}, f"for who follows ({tags(new, ben, b)})")
    ok("PUT", f"/user/{q(cat)}/rooms/{q(new)}/tags/u.new", {}, c)
    ok("POST", f"/join/{q(new)}", {}, c)
    check(tags(new, cat, c) == {"u.new": {}}, f"not over newer ones ({tags(new, cat, c)})")

    print("-- joined and left between two syncs")
    token = ok("GET", "/sync?timeout=0", None, c)["next_batch"]
    short = ok("POST", "/createRoom", {"preset": "public_chat", "room_version": "11", "name": "Then"})["room_id"]
    ok("POST", f"/join/{q(short)}", {}, b)
    ok("POST", f"/join/{q(short)}", {}, c)
    ok("POST", f"/rooms/{q(short)}/leave", {}, c)
    ok("PUT", f"/rooms/{q(short)}/state/m.room.name/", {"name": "Later"})
    say(short, a, "after the leave")

    def left(event_filter):
        r = ok("GET", f"/sync?timeout=0&since={token}&filter={q(json.dumps(event_filter))}", None, c)
        part = r["rooms"]["leave"][short]
        events = part["state"]["events"] + part["timeline"]["events"]
        state = {(e["type"], e["state_key"]): e["content"] for e in events if "state_key" in e}
        return part, state

    part, state = left({"room": {"timeline": {"limit": 1}}})
    check(state.get(("m.room.name", "")) == {"name": "Then"} and ("m.room.create", "") in state, f"its state is there ({len(state)} events)")
    check([state.get(("m.room.member", u), {}).get("membership") for u in (ann, ben, cat)] == ["join", "join", "leave"], "with its members, and one's own leave")
    check("Later" not in json.dumps(part) and "after the leave" not in json.dumps(part), "and nothing from after the leave")
    part, state = left({"room": {"timeline": {"limit": 1}, "state": {"lazy_load_members": True}}})
    check([k[1] for k in state if k[0] == "m.room.member"] == [cat], f"lazily: only the members it needs ({[k[1] for k in state if k[0] == 'm.room.member']})")
    token = ok("GET", "/sync?timeout=0", None, c)["next_batch"]
    ok("POST", f"/rooms/{q(short)}/invite", {"user_id": cat})
    ok("POST", f"/rooms/{q(short)}/leave", {}, c)
    part, state = left({})
    check(set(state) <= {("m.room.member", cat)}, f"a declined invitation gives no state ({sorted(k[0] for k in state)})")

    print("-- registration without a login")
    account = {"password": "pwpwpwpw", "auth": {"type": "m.login.dummy"}}
    st, r = hs.req("POST", f"{API}/register", {"username": "eve", "inhibit_login": True, **account})
    check(st == 200 and list(r) == ["user_id"], f"only the user ID ({st}, {sorted(r)})")
    st, r = hs.req("POST", f"{API}/register", {"username": "fay", **account})
    check(st == 200 and r.get("device_id") and r.get("access_token"), f"and with one, a device and its token ({st}, {sorted(r)})")

    print("-- inviting by e-mail address")
    before = ok("GET", "/joined_rooms")
    person = {"id_server": "id.example.org", "id_access_token": "x", "medium": "email", "address": "someone@example.org"}
    for what, path, body in (("/invite", f"/rooms/{q(room)}/invite", person), ("createRoom", "/createRoom", {"name": "For two", "invite_3pid": [person]})):
        st, r = hs.req("POST", API + path, body, a)
        check((st, r.get("errcode")) == (403, "M_THREEPID_DENIED"), f"{what}: {st} {r.get('errcode')}")
    check(ok("GET", "/joined_rooms") == before, "and no room was made")
    ok("POST", "/createRoom", {"name": "For one", "invite_3pid": []})

    print("-- reports")
    club = ok("POST", "/createRoom", {"name": "Club"})["room_id"]
    said = say(club, a, "something bad")
    report = lambda path, token: hs.req("POST", f"{API}/rooms/{path}/report" if "/" not in path else f"{API}/rooms/{path}", {"reason": "bad"}, token)
    st, _ = report(q(club), c)
    check(st == 200, f"a room by somebody who is not in it ({st})")
    st, r = report(q("!nowhere:" + remote.name), c)
    check((st, r.get("errcode")) == (404, "M_NOT_FOUND"), f"but not one that is not known here ({st} {r.get('errcode')})")
    event = f"{q(club)}/report/{q(said)}"
    got = [report(event, c)[0]]
    ok("POST", f"/rooms/{q(club)}/invite", {"user_id": cat})
    got.append(report(event, c)[0])
    ok("POST", f"/join/{q(club)}", {}, c)
    got.append(report(event, c)[0])
    ok("POST", f"/rooms/{q(club)}/leave", {}, c)
    got.append(report(event, c)[0])
    check(got == [404, 404, 200, 404], f"an event by a member, and not before or after that ({got})")
    st, _ = report(q(club), c)
    check(st == 200, f"the room also after leaving it ({st})")

    print("-- the two filters of /members")
    ok("POST", f"/rooms/{q(club)}/invite", {"user_id": ben})
    for filters, expected in (("membership=join", {ann}), ("not_membership=join", {ben, cat}), ("membership=join&not_membership=leave", {ann, ben}),
                              ("membership=invite&not_membership=invite", {ann, ben, cat}), ("", {ann, ben, cat})):
        found = {e["state_key"] for e in ok("GET", f"/rooms/{q(club)}/members?{filters}")["chunk"]}
        check(found == expected, f"{filters or 'neither'}: {sorted(found)}")

    print("-- where a thread starts")

    def relate(relation, body="an answer"):
        st, r = hs.req("PUT", f"{API}/rooms/{q(club)}/send/m.room.message/{uuid.uuid4().hex}", {"msgtype": "m.text", "body": body, "m.relates_to": relation}, a)
        return st, r.get("errcode"), r.get("event_id")

    thread = lambda root: {"rel_type": "m.thread", "event_id": root}
    replied, edited, first = relate({"m.in_reply_to": {"event_id": said}}), relate({"rel_type": "m.replace", "event_id": said}), relate(thread(said))
    check((replied[0], edited[0], first[0]) == (200, 200, 200), "from a message")
    got = relate(thread(replied[2]))
    check(got[0] == 200, f"from a reply to one ({got[:2]})")
    for what, root in (("an edit", edited[2]), ("a message in a thread", first[2])):
        got = relate(thread(root))
        check(got[:2] == (400, "M_UNKNOWN"), f"not from {what} ({got[:2]})")
    got = relate({**thread(said), "m.in_reply_to": {"event_id": first[2]}}), relate(thread("$not-here"))
    check([g[0] for g in got] == [200, 200], f"a second answer, and one to what is not here, are sent ({[g[:2] for g in got]})")

    print("-- a room that was closed")
    _, operator = admin(hs)
    door = ok("POST", "/createRoom", {"initial_state": [{"type": "m.room.join_rules", "state_key": "", "content": {"join_rule": "knock"}}]})["room_id"]
    asked = []
    remote.routes.append((re.compile(FED + "/v1/make_knock/"), lambda handler, m: (asked.append(1), handler.answer(403, {"errcode": "M_FORBIDDEN", "error": "mock"}))))
    for what, there, via in (("here", door, ""), ("on another server", "!knock:" + remote.name, f"?via={q(remote.name)}")):
        got = []
        for closed in (True, False):
            st, r = hs.req("PUT", f"/_synapse/admin/v1/rooms/{q(there)}/block", {"block": closed}, operator)
            assert st == 200, r
            got.append(hs.req("POST", f"{API}/knock/{q(there)}{via}", {}, c)[0])
            got.append(len(asked))
        expected = [403, 0, 200, 0] if there == door else [403, 0, 403, 1]
        check(got == expected, f"{what}: no knock while it is closed ({got})")
    remote.routes.pop()

    print("-- another server's error codes")
    answer = {}
    remote.routes.append((re.compile(FED + "/v1/make_join/"), lambda handler, m: handler.answer(answer["status"], answer["body"])))
    for code, status, want in (
            ("M_EXAMPLE_REASON", 403, "M_EXAMPLE_REASON"), ("ORG.EXAMPLE.REASON", 400, "ORG.EXAMPLE.REASON"), ("M_FORBIDDEN", 403, "M_FORBIDDEN"),
            ("M_UNKNOWN_TOKEN", 403, "M_UNKNOWN"), ("M_USER_LOCKED", 403, "M_UNKNOWN"), ("M_UNRECOGNIZED", 404, "M_UNKNOWN"), ("no code\n", 400, "M_UNKNOWN")):
        answer.update(status=status, body={"errcode": code, "error": "because"})
        st, r = hs.req("POST", f"{API}/join/{q('!x:' + remote.name)}?via={q(remote.name)}&server_name={q(remote.name)}", {}, a)
        check(st == status and r.get("errcode") == want, f"{code!r} becomes {r.get('errcode')} ({st})")
    remote.routes.pop()

    print("-- a fraction in a federation request")
    invite = {"room_version": "11", "event": {"type": "m.room.member", "content": {"membership": "invite", "x": 1.5}}, "invite_room_state": []}
    for what, method, uri in (
            ("invite", "PUT", f"{FED}/v2/invite/{q('!x:' + remote.name)}/{q('$x')}"),
            ("send_join", "PUT", f"{FED}/v2/send_join/{q(new)}/{q('$x')}"),
            ("send_leave", "PUT", f"{FED}/v2/send_leave/{q(new)}/{q('$x')}")):
        st, r = remote.fed(hs.fed, method, uri, invite)
        check((st, r.get("errcode")) == (400, "M_BAD_JSON"), f"{what}: {st} {r.get('errcode')}")
    other = SigningKey.generate()
    remote.key, kept = other, remote.key
    st, r = remote.fed(hs.fed, "GET", f"{FED}/v1/query/profile?user_id={q(ann)}")
    remote.key = kept
    check(st == 401, f"a request with a wrong signature is still 401 ({st} {r.get('errcode')})")

    print("-- transactions")

    def send(pdus, edus):
        body = {"origin": remote.name, "origin_server_ts": int(time.time() * 1000), "pdus": [{}] * pdus, "edus": [{"edu_type": "org.example", "content": {}}] * edus}
        return remote.fed(hs.fed, "PUT", f"{FED}/v1/send/{uuid.uuid4().hex}", body)[0]

    for pdus, edus, want in ((50, 100, 200), (51, 0, 400), (0, 101, 400)):
        st = send(pdus, edus)
        check(st == want, f"{pdus} PDUs and {edus} EDUs ({st})")

    print("-- the notary")

    def held(key_id):
        st, r = remote.fed(hs.fed, "POST", "/_matrix/key/v2/query", {"server_keys": {remote.name: {key_id: {"minimum_valid_until_ts": 0}}}})
        assert st == 200, r
        return sorted({k for doc in r["server_keys"] for k in doc["verify_keys"]})

    check(held("ed25519:k1") == ["ed25519:k1"], "it holds the server's key")
    second, first_keys = SigningKey.generate(), remote.server_keys

    def both_keys():
        obj = {k: v for k, v in first_keys().items() if k != "signatures"}
        obj["verify_keys"]["ed25519:k2"] = {"key": b64(bytes(second.verify_key))}
        obj["signatures"] = {remote.name: {"ed25519:k1": remote.sign(obj)}}
        return obj

    remote.server_keys = both_keys
    check(held("ed25519:k1") == ["ed25519:k1"], "it does not look again for that one")
    got = held("ed25519:k2")
    check("ed25519:k2" in got, f"it looks for another one of that server ({got})")

    print("-- device updates")
    dan, d = hs.register("dan")
    remote.join(hs.fed, new, "rob")

    def updates():
        edus = [e for request in remote.requests() for e in request["body"].get("edus", [])]
        return [e["content"] for e in edus if e["edu_type"] == "m.device_list_update" and e["content"]["user_id"] == dan]

    ok("POST", f"/join/{q(new)}", {}, d)
    check(wait_for(lambda: len(updates()) == 1, 10) and updates()[0]["prev_id"] == [], "the join sends the device, with nothing before it")
    device = updates()[0]["device_id"]
    ok("PUT", f"/devices/{q(device)}", {"display_name": "Kitchen"}, d)
    wait_for(lambda: len(updates()) == 2, 10)
    check([u["prev_id"] for u in updates()[1:]] == [[updates()[0]["stream_id"]]], f"the next one names it ({[u['prev_id'] for u in updates()[1:]]})")


if __name__ == "__main__":
    run_lab(["remote"], scenario)
