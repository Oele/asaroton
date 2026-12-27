#!/usr/bin/env python3
"""What goes to other servers has a canonical form, and one bad row holds up nothing.

A request between servers is signed over canonical JSON: that has integers up to 2^53 - 1 and no
fractions, and what reads it gives up at some depth. On a throwaway server:

  * a client that puts a fraction, a larger number or JSON nested too deep in a to-device message,
    device, one-time or cross-signing keys, a dehydrated device or an event is told so (400
    M_BAD_JSON), and what others send meanwhile arrives; also deep JSON in account data, a profile
    field or a push rule is refused, and in the join of a user of another server;
  * what is just within the limits arrives at the other server unchanged;
  * a queue for another server with rows that cannot be sent or not even read goes on without them,
    with a line in the log for each, and the rows are gone;
  * a room with an event that is nested deeper than one that could arrive can be read, and written
    in; a user with such a push rule can sync.

Needs what scripts/fedlab.py needs. Takes about half a minute.

Usage: scripts/canonicaltest.py [--keep]
"""
import json, urllib.parse, uuid

from fedlab import base, changed, check, query, run_lab, signed_event, wait_for

API = "/_matrix/client/v3"
DEHYDRATED = "/_matrix/client/unstable/org.matrix.msc3814.v1/dehydrated_device"
DELAYED = "/_matrix/client/unstable/org.matrix.msc4140"
SLIDING = "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync"
B64 = "A" * 43
LEVELS = 64
q = lambda s: urllib.parse.quote(s, safe="")


def nested(levels):
    value = {"leaf": 1}
    for _ in range(levels - 1):
        value = {"a": value}
    return value


def run(hs, peers):
    one, two = peers["one"], peers["two"]
    alice, a = hs.register("alice")
    bob, b = hs.register("bob")
    device = hs.req("GET", f"{API}/account/whoami", None, a)[1]["device_id"]

    def ask(method, path, body=None, token=a):
        try:
            return hs.req(method, path, body, token)
        except OSError as error:  # a request that got no answer at all
            return 0, {"error": repr(error)}

    def room():
        st, r = ask("POST", f"{API}/createRoom", {"preset": "public_chat", "room_version": "11"})
        assert st == 200, r
        return r["room_id"]

    def send(room_id, content, kind="m.room.message", token=a):
        return ask("PUT", f"{API}/rooms/{q(room_id)}/send/{kind}/{uuid.uuid4().hex}", content, token)

    def to_device(peer, content, user="x"):
        name = user if user.startswith("@") else f"@{user}:{peer.name}"
        return ask("PUT", f"{API}/sendToDevice/m.test/{uuid.uuid4().hex}", {"messages": {name: {"*": content}}})

    def arrived(peer, wanted):
        """Whether an event or to-device message with this content has arrived."""
        for request in peer.requests():
            contents = [pdu["content"] for pdu in request["body"].get("pdus", [])]
            for edu in request["body"].get("edus", []):
                contents += [c for by in edu["content"].get("messages", {}).values() for c in by.values()]
            if wanted in contents:
                return True
        return False

    shared = room()
    one.join(hs.fed, shared, "x")

    print("-- what cannot be sent is refused")

    def keys(owner, extra):
        return {
            "user_id": alice, "device_id": owner, "algorithms": ["m.olm.v1.curve25519-aes-sha2"],
            "keys": {f"curve25519:{owner}": B64, f"ed25519:{owner}": B64},
            "signatures": {alice: {f"ed25519:{owner}": "S" * 86}}, **extra,
        }

    def signing(usage, extra):
        key = B64[:-1] + usage[0]
        return {"user_id": alice, "usage": [usage], "keys": {f"ed25519:{key}": key}, **extra}

    def signed_key(extra):
        return {"signed_curve25519:K1": {"key": B64, "signatures": {alice: {f"ed25519:{device}": "S" * 86}}, **extra}}

    ways = {
        "a to-device message for another server": lambda bad: to_device(one, bad),
        "a to-device message for this server": lambda bad: to_device(one, bad, bob),
        "device keys": lambda bad: ask("POST", f"{API}/keys/upload", {"device_keys": keys(device, bad)}),
        "a one-time key": lambda bad: ask("POST", f"{API}/keys/upload", {"one_time_keys": signed_key(bad)}),
        "a fallback key": lambda bad: ask("POST", f"{API}/keys/upload", {"fallback_keys": signed_key(bad)}),
        "a master key": lambda bad: ask("POST", f"{API}/keys/device_signing/upload", {"master_key": signing("master", bad)}),
        "a self-signing key": lambda bad: ask("POST", f"{API}/keys/device_signing/upload", {
            "master_key": signing("master", {}), "self_signing_key": signing("self_signing", bad)}),
        "a dehydrated device": lambda bad: ask("PUT", DEHYDRATED, {
            "device_id": "DEHYDRATED", "device_data": {"algorithm": "a"}, "device_keys": keys("DEHYDRATED", bad)}),
        "an event": lambda bad: send(shared, bad),
        "a state event": lambda bad: ask("PUT", f"{API}/rooms/{q(shared)}/state/org.test/", bad),
        "the state of a new room": lambda bad: ask("POST", f"{API}/createRoom", {
            "initial_state": [{"type": "org.test", "state_key": "", "content": bad}]}),
    }
    own = {
        "a delayed event": lambda bad: ask("PUT", f"{DELAYED}/rooms/{q(shared)}/delayed_event/org.test/{uuid.uuid4().hex}", {
            "delay_ms": 600000, "content": bad}),
        "account data": lambda bad: ask("PUT", f"{API}/user/{q(alice)}/account_data/org.test", bad),
        "a profile field": lambda bad: ask("PUT", f"{API}/profile/{q(alice)}/org.test", {"org.test": bad}),
        "a push rule": lambda bad: ask("PUT", f"{API}/pushrules/global/override/org.test", {
            "actions": [], "conditions": [{"kind": "org.test", "value": bad}]}),
    }

    def refused(what, how, bad, says):
        st, r = how(bad)
        check(st == 400 and r.get("errcode") == "M_BAD_JSON" and says in r.get("error", ""),
              f"{what}: refused ({st} {r.get('errcode')} {r.get('error', '')[:90]})")

    for what, how in ways.items():
        says = "float" if "event" in what or "room" in what else "1.5"
        refused(f"{what} with a fraction", how, {"n": [1.5]}, says)
    refused("a to-device message with 2^53", ways["a to-device message for another server"], {"n": 2**53}, str(2**53))
    refused("a to-device message with -(2^53)", ways["a to-device message for another server"], {"n": -(2**53)}, str(-(2**53)))
    for what, how in (ways | own).items():
        refused(f"{what} nested too deep", how, {"n": nested(LEVELS)}, "deep")
    # In a text it is no nesting, and after it nothing is overlooked.
    refused("a NUL character behind deep JSON", own["account data"], {"n": nested(LEVELS - 2), "z": "\0"}, "NUL")
    st, r = ask("PUT", f"{API}/user/{q(alice)}/account_data/org.test", {"n": 1.5, "text": "[{" * 200})
    check(st == 200, f"account data stays here, and may have a fraction ({st})")

    def join_with(name, levels):
        """The join of a user of the first server, with content of that many levels."""
        user, _, event = one.make_join_event(hs.fed, shared, name)
        for key in ("hashes", "signatures"):
            event.pop(key)
        event["content"]["org.test"] = nested(levels - 1)
        event_id, event = signed_event(one.name, one.key, "ed25519:k1", event)
        return one.fed(hs.fed, "PUT", f"/_matrix/federation/v2/send_join/{q(shared)}/{q(event_id)}", event), user

    for levels in (LEVELS + 1, 125):
        (st, r), user = join_with(f"deep{levels}", levels)
        check(st == 400 and r.get("errcode") == "M_BAD_JSON", f"another server's join with content of {levels} levels: refused ({st} {r.get('errcode')} {r.get('error', '')[:70]})")
        st, r = ask("GET", f"{API}/rooms/{q(shared)}/joined_members")
        check(st == 200 and user not in r["joined"], "and that user is not in the room")
    (st, r), user = join_with("within", LEVELS)
    check(st == 200, f"one with {LEVELS} levels is taken ({st} {r if st != 200 else ''})")

    print("-- and holds up nothing")
    most = {"n": [2**53 - 1, -(2**53) + 1], "text": "1.5", "deep": nested(LEVELS - 4)}
    st, r = to_device(one, most)
    check(st == 200 and wait_for(lambda: arrived(one, most), 10), f"a message just within the limits arrives unchanged ({st} {r})")
    deepest = nested(LEVELS)
    st, r = send(shared, deepest)
    check(st == 200 and wait_for(lambda: arrived(one, deepest), 10), f"and so does an event ({st} {r})")

    print("-- a queue with rows that cannot be sent")
    other = room()
    two.join(hs.fed, other, "x")
    two.script.extend([(500, {})] * 1000)
    outbox = f"FROM federation_outbox WHERE destination = '{two.name}'"
    rows = {}
    for name in ("fraction", "large", "deep", "unreadable"):
        before = {row[0] for row in query(f"SELECT id {outbox}")}
        assert to_device(two, {"was": name})[0] == 200
        (rows[name],) = {row[0] for row in query(f"SELECT id {outbox}")} - before
    st, sent = send(other, {"body": "deep", "msgtype": "m.text"})
    assert st == 200, sent
    after = {"body": "after", "msgtype": "m.text"}
    assert send(other, after)[0] == 200 and to_device(two, after)[0] == 200
    hs.stop()

    def bad_edu(content):
        return json.dumps({"edu_type": "m.direct_to_device", "content": {
            "sender": alice, "type": "m.test", "message_id": uuid.uuid4().hex, "messages": {f"@x:{two.name}": {"*": content}}}})

    for name, content in (("fraction", {"n": 1.5}), ("large", {"n": 2**60}), ("deep", nested(122)), ("unreadable", nested(140))):
        assert changed(f"UPDATE {base('federation_outbox')} SET edu_json = '{bad_edu(content)}' WHERE id = {rows[name]}") == 1

    def deepen(event_id, levels):
        """What stands in the database of an event becomes one with this deep content."""
        ((stored,),) = query(f"SELECT json FROM events WHERE event_id = '{event_id}'")
        event = json.loads(stored)
        event["content"]["org.test"] = nested(levels - 1)
        text = json.dumps(event, separators=(",", ":")).replace("'", "''")
        assert changed(f"UPDATE {base('events')} SET json = '{text}' WHERE event_id = '{event_id}'") == 1

    deepen(sent["event_id"], 125)
    two.script.clear()
    hs.start()
    check(wait_for(lambda: arrived(two, after), 20), "the events and to-device messages behind them arrive")
    check(wait_for(lambda: query(f"SELECT count(*) {outbox}") == [["0"]], 5), f"the queue is empty ({query(f'SELECT id {outbox}')})")
    told = hs.log_lines("is left out")
    check(all(any(f"row={row} " in line and (name == "unreadable" or 'kind="m.direct_to_device"' in line) for line in told) for name, row in rows.items())
          and any('kind="event"' in line for line in told),
          f"the log names the row and the type of each that was left out ({len(told)} lines)")
    check(to_device(two, {"was": "later"})[0] == 200 and wait_for(lambda: arrived(two, {"was": "later"}), 10), "and later ones arrive as well")

    print("-- a room with an event that is nested deeper than one that could arrive")
    st, joined = ask("POST", f"{API}/rooms/{q(other)}/join", {}, b)
    assert st == 200, joined
    st, message = send(other, {"body": "odd", "msgtype": "m.text"})
    st, topic = ask("PUT", f"{API}/rooms/{q(other)}/state/m.room.topic/", {"topic": "odd"})
    st, member = ask("PUT", f"{API}/rooms/{q(other)}/state/m.room.member/{q(alice)}", {"membership": "join", "displayname": "odd"})
    assert st == 200, member
    st, r = ask("PUT", f"{API}/pushrules/global/override/org.test", {"actions": [], "conditions": [{"kind": "org.test", "value": 7}]}, b)
    assert st == 200, r
    hs.stop()
    events = [message["event_id"], topic["event_id"], member["event_id"]]
    for event_id in events:
        deepen(event_id, 127)
    hs.start()

    for who, token in (("who sent it", a), ("another member", b)):
        st, r = ask("GET", f"{API}/sync?timeout=0", None, token)
        timeline = r.get("rooms", {}).get("join", {}).get(other, {}).get("timeline", {}).get("events", [])
        ids = [e["event_id"] for e in timeline]
        check(st == 200 and set(events) <= set(ids), f"/sync of {who} has the events ({st} {r.get('error', '')})")
        st, r = ask("GET", f"{API}/rooms/{q(other)}/messages?dir=b&limit=50", None, token)
        ids = [e["event_id"] for e in r.get("chunk", [])]
        check(st == 200 and set(events) <= set(ids), f"/messages of {who} has the events ({st})")
        st, r = ask("POST", f"{SLIDING}?timeout=0", {"lists": {"all": {"ranges": [[0, 9]], "timeline_limit": 20, "required_state": [["*", "*"]]}}}, token)
        ids = [e["event_id"] for e in r.get("rooms", {}).get(other, {}).get("timeline", [])]
        check(st == 200 and set(events) <= set(ids), f"and sliding sync ({st})")
    for path in (f"event/{q(events[0])}", f"context/{q(events[0])}", "state", "members", "joined_members", "state/m.room.topic/"):
        st, r = ask("GET", f"{API}/rooms/{q(other)}/{path}")
        check(st == 200, f"GET {path.split('/')[0]} is answered ({st})")
    carol, c = hs.register("carol")
    st, r = ask("POST", f"{API}/rooms/{q(other)}/join", {}, c)
    check(st == 200, f"another user can join ({st} {r})")
    last = {"body": "last", "msgtype": "m.text"}
    st, r = send(other, last, token=b)
    check(st == 200 and wait_for(lambda: arrived(two, last), 10), f"and a member can send, which arrives at the other server ({st})")
    for event_id in events[:2]:
        st, r = ask("PUT", f"{API}/rooms/{q(other)}/redact/{q(event_id)}/{uuid.uuid4().hex}", {})
        st2, shown = ask("GET", f"{API}/rooms/{q(other)}/event/{q(event_id)}")
        check(st == 200 and st2 == 200 and "org.test" not in shown["content"], f"the event can be redacted ({st} {st2})")

    print("-- a push rule like that")
    hs.stop()
    ((rules,),) = query(f"SELECT ruleset FROM push_rules WHERE user_id = '{bob}'")
    rules = json.loads(rules)
    for rule in rules["override"]:
        for condition in rule.get("conditions", []):
            if condition["kind"] == "org.test":
                condition["value"] = nested(125)
    # MySQL checks this column with a reader that gives up at 100 levels.
    deep_rules = json.dumps(rules).replace("'", "''")
    try:
        assert changed(f"UPDATE {base('push_rules')} SET ruleset = '{deep_rules}' WHERE user_id = '{bob}'") == 1
    except RuntimeError as error:
        print(f"     (this database does not take one: {str(error)[:100]})")
    hs.start()
    st, r = ask("GET", f"{API}/sync?timeout=0", None, b)
    check(st == 200, f"the user can sync ({st})")
    st, r = ask("PUT", f"{API}/pushrules/global/override/other", {"actions": ["notify"], "conditions": []}, b)
    st2, r2 = ask("GET", f"{API}/pushrules/", None, b)
    names = [rule["rule_id"] for rule in r2.get("global", {}).get("override", [])]
    check(st == 200 and st2 == 200 and {"other", "org.test"} <= set(names), f"the rules are there and can be changed ({st} {st2})")
    # The library that evaluates push rules gives up on such an event: that is caught.
    odd = hs.log_lines("panicked at crates/") + hs.log_lines("ERROR asaroton_api")
    check(not odd, f"nothing of ours panicked and no request met an internal error ({odd[:2]})")


if __name__ == "__main__":
    run_lab(["one", "two"], run)
