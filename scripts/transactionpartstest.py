#!/usr/bin/env python3
"""One bad part of another server's transaction holds up nothing else in it.

A server sends its transactions one after another, and one that is not answered with 200 again
and again: whatever a user there can put in one event or message must not get a transaction
refused. On a throwaway server with a mock homeserver, whose transactions have an ordinary event
and to-device message behind each of these:

  * JSON of any depth in a to-device message, device keys, an event or an EDU of an unknown type;
  * texts and keys that are rare: empty, long, with control characters, a NUL or half a character;
  * an object with a key twice: an EDU with one is left out, of an event the last one counts;
  * a hundred to-device messages with as many small values as fit in them;
  * events and EDUs that are something else than an event or EDU, or have something else in a
    field than belongs there;
  * IDs, names and lists that are too long;
  * one that makes this server panic (on purpose, in a debug build).

What is wrong with the transaction itself is refused as ever: too many events or EDUs in it, a
body that is no JSON or too large, another origin, a bad signature.

Needs what scripts/fedlab.py needs, and a debug build. Takes about half a minute. That a failure
of the database does get a transaction sent again is in `scripts/localfailuretest.py`.

Usage: scripts/transactionpartstest.py [--keep]
"""
import json, os, time, urllib.parse, uuid

from nacl.signing import SigningKey

from fedlab import canonical, check, run_lab
from oddnumberstest import API, Sender

os.environ["ASAROTON_TEST_LOCAL_FAILURES"] = "1"
LEVELS = 64  # of what our own users may send


def run(hs, peers):
    far = peers["far"]
    sender = Sender(hs, far)
    room, mallory, direct = sender.room, sender.mallory, sender.direct

    def nested(levels, leaf="1"):
        return "[" * levels + leaf + "]" * levels

    def edu(kind, content):
        content = content if isinstance(content, str) else canonical(content).decode()
        return f'{{"content":{content},"edu_type":"{kind}"}}'

    def keys(value):
        return edu("m.device_list_update", f'{{"device_id":"D","keys":{{"algorithms":[],"device_id":"D","keys":{{}},"n":{value},"signatures":{{}},"user_id":"{mallory}"}},"prev_id":[],"stream_id":5,"user_id":"{mallory}"}}')

    print("-- depth")
    got = sender.beside("a message as deep as one of our users'", edus=[direct(f'{{"n":{nested(LEVELS - 1)}}}')])
    check(len(got) == 1, "that arrives")
    for levels in (LEVELS, 100, 130, 200, 3000, 50_000):
        got = sender.beside(f"a message of {levels + 1} levels", edus=[direct(f'{{"n":{nested(levels)}}}')])
        check(got == [], "that does not")
    sender.beside("a message of 9000 objects in each other", edus=[direct('{"b":' * 9000 + "1" + "}" * 9000)])
    for levels in (90, 130, 3000):
        sender.beside(f"device keys of {levels} levels", edus=[keys(nested(levels))])
        sender.beside(f"an unknown EDU of {levels} levels", edus=[edu("org.example.unknown", nested(levels))])
        event_id, event = sender.message({"msgtype": "m.text", "body": "deep"})
        event["content"]["n"] = "HERE"
        sender.beside(f"an event of {levels} levels", [canonical(event).decode().replace('"HERE"', nested(levels))])
        check(not sender.here(event_id), "that is not taken")

    print("-- texts")
    for what, text, arrives in (
            ("U+FFFF", '"\uffff"', True), ("U+FFFD", '"\ufffd"', True), ("characters beyond 16 bits", '"\U0001f600"', True), ("control characters", '"\\u0001\\u001f\\b\\f\\u000b\x7f\x85\u2028"', True),
            ("an empty key", '{"":"x"}', True), ("a key of 60 kB", f'{{"{"k" * 60_000}":"x"}}', True), ("keys that look alike", '{"e\u0301":"y","\u00e9":"x"}', True),
            ("a NUL", '"a\\u0000b"', False), ("a key with a NUL", '{"\\u0000":"x"}', False), ("half a character", '"\\ud800"', False), ("a key with half a character", '{"\\udc00":"x"}', False)):
        got = sender.beside(f"a message with {what}", edus=[direct(f'{{"n":{text}}}')])
        check(got == ([json.loads(f'{{"n":{text}}}')] if arrives else []), "that arrives as it was sent" if arrives else "that does not arrive")
        event_id, event = sender.message({"msgtype": "m.text", "body": "text"})
        event["content"]["n"] = "HERE"
        sender.beside(f"an event with {what}", [canonical(event).decode().replace('"HERE"', text)])

    print("-- a key twice")
    message = direct('{"n":1}')
    for what, part in (
            ("the content", direct('{"n":1,"n":2}')), ("an object in it", direct('{"o":[{"n":1,"\\u006e":2}]}')), ("the sender", message.replace('"sender":', '"sender":"@nobody:nobody.invalid","sender":')),
            ("the list of users", message.replace('"messages":', '"messages":{},"messages":')), ("the user", message.replace(f'"{sender.device}":', f'"{sender.device}":{{}},"{sender.device}":')), ("the EDU itself", message.replace('"edu_type":', '"edu_type":"m.typing","edu_type":'))):
        check(part != message, f"{what} has a key twice")
        check(sender.beside(f"a message where {what} has it", edus=[part]) == [], "that does not arrive")
    for what, old, new in (("the content", '"body":"last"', '"body":"first","body":"last"'), ("an object in it", '"o":{"n":2}', '"o":{"n":1,"\\u006e":2}'),
                           ("the type", '"type":', '"type":"org.example.first","type":'), ("the sender", '"sender":', f'"sender":"@nobody:{far.name}","sender":')):
        event_id, event = sender.message({"msgtype": "m.text", "body": "last", "o": {"n": 2}})
        text = canonical(event).decode()
        check(old in text, f"{what} has a key twice")
        sender.beside(f"an event where {what} has it", [text.replace(old, new)])
        st, got = hs.req("GET", f"{API}/rooms/{urllib.parse.quote(room)}/event/{urllib.parse.quote(event_id)}", None, sender.token)
        check(st == 200 and all(got[field] == event[field] for field in ("type", "sender", "content")), f"that is taken with the last of the two, which its hash and signature are over ({st}, {got})")
    event_id, event = sender.message({"msgtype": "m.text", "body": "last"})
    sender.beside("an event with two rooms", [canonical(event).decode().replace('"room_id":', '"room_id":"!nowhere:nobody.invalid","room_id":')])
    check(not sender.here(event_id), "that is not taken")

    print("-- many values")
    for what, item, n in (("small objects", '{"":0}', 8500), ("empty objects", "{}", 20_000), ("lists of one", "[0]", 15_000), ("numbers", "0", 30_000)):
        content = f'{{"n":[{",".join([item] * n)}]}}'
        start = time.time()
        got = sender.beside(f"99 messages of {len(content) // 1000} kB with {what}", edus=[direct(content) for _ in range(99)])
        check(len(got) == 99, f"those arrive ({len(got)}, {time.time() - start:.1f} s)")
    many = ",".join(f'"@u{n}:{hs.name}":{{"*":{{}}}}' for n in range(100_000, 200_000))
    sender.beside("one message to 100,000 users", edus=[edu("m.direct_to_device", f'{{"message_id":"{uuid.uuid4().hex}","messages":{{{many}}},"sender":"{mallory}","type":"org.example"}}')])

    print("-- what is no event, or no EDU")
    odd = ["5", "1.5", "null", '"text"', "[]", "{}", "[{}]"]
    for part in odd:
        sender.beside(f"an event that is {part}", [part])
        sender.beside(f"an EDU that is {part}", edus=[part])
        sender.beside(f"an EDU with {part} for its type", edus=[f'{{"content":{{}},"edu_type":{part}}}'])
        sender.beside(f"EDUs with {part} for their contents", edus=[edu(kind, part) for kind in (
            "m.typing", "m.receipt", "m.presence", "m.direct_to_device", "m.device_list_update", "m.signing_key_update", "org.example")])
        for field in ("type", "room_id", "sender", "content", "state_key", "depth", "prev_events", "auth_events", "origin_server_ts", "hashes", "signatures", "unsigned", "redacts", "event_id", "origin"):
            _, event = sender.message({"msgtype": "m.text", "body": "odd"})
            event[field] = "HERE"
            sender.beside(f"an event with {part} for its {field}", [canonical(event).decode().replace('"HERE"', part)])

    print("-- events that are signed, with other contents")
    contents = {
        "m.room.member": {"membership": 5}, "m.room.power_levels": {"users": 5}, "m.room.join_rules": {"join_rule": []}, "m.room.create": {"room_version": 5}, "m.room.aliases": {"aliases": 5},
        "m.room.canonical_alias": {"alias": 5, "alt_aliases": {}}, "m.room.server_acl": {"allow": 5}, "m.room.history_visibility": {"history_visibility": 5}, "m.room.encryption": {"algorithm": 5},
        "m.room.third_party_invite": {"public_keys": 5}, "m.room.tombstone": {"replacement_room": 5}, "m.room.redaction": {"redacts": 5}, "m.room.policy": {"via": 5}, "m.room.pinned_events": {"pinned": 5},
        "m.space.child": {"via": 5}, "m.call.member": {"memberships": 5}, "org.matrix.msc3401.call.member": {"focus_active": 5}, "m.reaction": {"m.relates_to": 5}, "m.poll.start": {"m.poll": 5}}
    for kind, content in contents.items():
        _, state = sender.message(content, type=kind, state_key=mallory if "member" in kind else "")
        _, event = sender.message(content, type=kind)
        sender.beside(f"{kind} with {content}", [state, event])
    for what, more in {
            "a type of 300 characters": {"type": "t" * 300}, "a type with a NUL": {"type": "a\0b"}, "a state key of 300 characters": {"type": "org.example", "state_key": "k" * 300}, "a state key with a NUL": {"type": "org.example", "state_key": "\0"},
            "a sender of 300 characters": {"sender": f"@{'a' * 300}:{far.name}"}, "a sender on a server of nobody": {"sender": "@a:nobody.invalid"}, "no predecessors": {"prev_events": []}, "a predecessor that nobody has": {"prev_events": ["$" + "A" * 43]},
            "30 predecessors": {"prev_events": ["$" + str(n % 10) * 43 for n in range(30)]}, "30 events for its rights": {"auth_events": ["$" + str(n % 10) * 43 for n in range(30)]}, "a negative depth": {"depth": -1}, "a depth of 2^53 - 1": {"depth": 2**53 - 1},
            "a time before 1970": {"origin_server_ts": -1}, "a time of 2^53 - 1": {"origin_server_ts": 2**53 - 1}, "a room that is not here": {"room_id": "!nowhere:nobody.invalid"}, "a room ID of 5000 characters": {"room_id": "!" + "r" * 5000 + ":x"}}.items():
        _, event = sender.message({"msgtype": "m.text", "body": "odd"}, **more)
        sender.beside(f"an event with {what}", [event])
    for size in (70_000, 600_000):
        _, event = sender.message({"msgtype": "m.text", "body": "x" * size})
        sender.beside(f"an event of {size // 1000} kB", [event])

    print("-- EDUs with too much in them")
    long, event_id = "x" * 5000, sender.last
    for what, kind, content in (
            ("a device ID of 5000 characters", "m.device_list_update", {"user_id": mallory, "device_id": long, "stream_id": 6, "prev_id": []}),
            ("a device name of 1 MB", "m.device_list_update", {"user_id": mallory, "device_id": "D", "stream_id": 7, "prev_id": [], "device_display_name": "x" * 1_000_000}),
            ("a stream ID of 2^53 - 1", "m.device_list_update", {"user_id": mallory, "device_id": "D", "stream_id": 2**53 - 1, "prev_id": [2**53 - 1] * 5000}),
            ("a thread of 5000 characters", "m.receipt", {room: {"m.read": {mallory: {"data": {"ts": 1, "thread_id": "$" + long}, "event_ids": [event_id]}}}}),
            ("an event ID of 5000 characters", "m.receipt", {room: {"m.read": {mallory: {"data": {"ts": 1}, "event_ids": ["$" + long]}}}}),
            ("5000 event IDs", "m.receipt", {room: {"m.read": {mallory: {"data": {"ts": 1}, "event_ids": [f"${n}" for n in range(5000)]}}}}),
            ("receipts for 5000 rooms", "m.receipt", {f"!{n}:x": {"m.read": {mallory: {"data": {"ts": 1}, "event_ids": [event_id]}}} for n in range(5000)}),
            ("a status of 1 MB", "m.presence", {"push": [{"user_id": mallory, "presence": "online", "status_msg": "x" * 1_000_000}]}),
            ("5000 users", "m.presence", {"push": [{"user_id": f"@u{n}:{far.name}", "presence": "online"} for n in range(5000)]}),
            ("a room that is not here", "m.typing", {"room_id": "!nowhere:nobody.invalid", "user_id": mallory, "typing": True}),
            ("a message ID of 5000 characters", "m.direct_to_device", {"message_id": long, "messages": {sender.alice: {"*": {}}}, "sender": mallory, "type": "org.example"}),
            ("a type of 5000 characters", "m.direct_to_device", {"message_id": "m1", "messages": {sender.alice: {"*": {}}}, "sender": mallory, "type": long}),
            ("a content of 1 MB", "m.direct_to_device", {"message_id": "m2", "messages": {sender.alice: {"*": {"n": "x" * 1_000_000}}}, "sender": mallory, "type": "org.example"}),
            ("5000 devices", "m.direct_to_device", {"message_id": "m3", "messages": {sender.alice: {f"D{n}": {} for n in range(5000)}}, "sender": mallory, "type": "org.example"}),
            ("keys of 9 MB", "m.signing_key_update", {"user_id": mallory, "master_key": {"user_id": mallory, "usage": ["master"], "keys": {"ed25519:A": "A" * 9_000_000}}})):
        sender.beside(f"{kind} with {what}", edus=[edu(kind, content)])

    print("-- a panic")
    panic = '{"asaroton_test_panic":true}'
    sender.beside("a message that makes this server panic", edus=[direct(panic)])
    event_id, event = sender.message(json.loads(panic))
    sender.beside("an event that makes this server panic", [event])
    check(not sender.here(event_id) and len(hs.log_lines("a panic made on purpose")) >= 2, "it did, and only what made it is not taken")

    print("-- what is wrong with the transaction itself")
    ordinary = [sender.message({"msgtype": "m.text", "body": f"{n}"})[1] for n in range(51)]
    messages = [direct("{}") for _ in range(101)]
    good = sender.text([], messages[:1])
    values = sender.text([], messages[:1], x=[{"": 0}] * 900_000).replace(" ", "")
    for what, status, request in (
            ("51 events", 400, dict(signed=sender.text(ordinary))), ("101 EDUs", 400, dict(signed=sender.text([], messages))),
            ("another origin", 401, dict(signed=sender.text([], messages[:1], origin="nobody.invalid"))), ("a time that is a text", 400, dict(signed=sender.text([], messages[:1], origin_server_ts="now"))),
            ("two lists of EDUs", 400, dict(signed=good.replace('"edus":', '"edus":[],"edus":'))), ("events that are no list", 400, dict(signed=good.replace('"pdus":[]', '"pdus":{}'))), ("no JSON", 400, dict(signed=good[:-1])), ("many values in a text that has to be read to check its signature", 413, dict(signed=values, sent=values + " ")),
            ("the signature of another key", 401, dict(signed=good, key=SigningKey.generate())), ("the signature of another body", 401, dict(signed=good, sent=good.replace("{}", '{"n":1}'))),
            ("more than 20 MB", 413, dict(signed=sender.text([], [edu("org.example", '"' + "x" * 21_000_000 + '"')])))):
        st, r = sender.put(**request)
        check((st == status or status == 413 and st is None) and sender.synced() == [], f"{what}: refused ({st}, {r.get('errcode')} {r.get('error', '')[:90]})")
    st, r = sender.put(sender.text(ordinary[:50], messages[:100]))
    check(st == 200 and len(r["pdus"]) == 50 and len(sender.synced()) == 100, f"50 events and 100 EDUs are taken ({st}, {len(r.get('pdus', []))})")


if __name__ == "__main__":
    run_lab(["far"], run)
