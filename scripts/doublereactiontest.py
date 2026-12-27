#!/usr/bin/env python3
"""A user annotates an event once with the same type and key (tracker #622).

The specification ("Avoiding duplicate annotations") has the server refuse the second one with
400 `M_DUPLICATE_ANNOTATION`, unless the first was redacted. Alice reacts to a message:

  * the same reaction again is refused, also from her other device, as a sticky event and as a
    delayed one: sent by hand it stays scheduled, when it is due it ends with that error;
  * of eight at the same moment one is sent;
  * a retry with the transaction ID of the first gives the ID of the first;
  * another key, another type, another message and another user are fine, and an annotation
    without a key, or with one that is not a string, goes as often as it is sent;
  * an encrypted event counts by what it has in the clear;
  * a reaction that was redacted, rejected or soft-failed does not count;
  * what a user on another server sends twice is taken twice.

Needs what scripts/fedlab.py needs. Takes a few seconds.

Usage: scripts/doublereactiontest.py [--keep]
"""
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import quote
import uuid

from fedlab import BACKEND, RoomThere, base, changed, check, run_lab, wait_for

API = "/_matrix/client/v3"
DELAYED = "/_matrix/client/v1/delayed_events"
REFUSED = (400, "M_DUPLICATE_ANNOTATION")
TRUE = "TRUE" if BACKEND == "postgres" else "1"


def about(event_id, **more):
    return {"m.relates_to": {"rel_type": "m.annotation", "event_id": event_id, **more}}


def run(hs, peers):
    alice, a = hs.register("alice")
    _, b = hs.register("bob")
    there, carol = RoomThere.made(peers["mock"], hs, a, "carol")
    room = f"{API}/rooms/{quote(there.room_id, safe='')}"

    def ask(method, path, body=None, token=a):
        st, r = hs.req(method, path, body, token)
        assert st == 200, (path, st, r)
        return r

    ask("POST", f"{API}/join/{quote(there.room_id, safe='')}", {}, b)
    other = ask("POST", f"{API}/login", {"type": "m.login.password", "password": "pwpwpwpw",
                                         "identifier": {"type": "m.id.user", "user": "alice"}})["access_token"]

    def send(content, token=a, kind="m.reaction", txn=None, query=""):
        """The ID of the event, or the status and code of the refusal."""
        st, r = hs.req("PUT", f"{room}/send/{kind}/{txn or uuid.uuid4().hex}{query}", content, token)
        return r["event_id"] if st == 200 else (st, r.get("errcode"))

    sent = lambda got: isinstance(got, str)

    def say(body):
        return send({"msgtype": "m.text", "body": body}, kind="m.room.message")

    message, another = say("a message"), say("another one")
    like = about(message, key="👍")

    print("-- the same again")
    first = send(like, txn="first")
    check(sent(first), f"Alice reacts to a message ({first})")
    got = send(like)
    check(got == REFUSED, f"the same reaction again is refused ({got})")
    got = send(like, txn="first")
    check(got == first, f"a retry with the first transaction ID gives the first event ({got})")
    got = send(like, other)
    check(got == REFUSED, f"her other device is refused too ({got})")
    got = send(like, query="?sticky_duration_ms=60000")
    check(got == REFUSED, f"and so is a sticky event ({got})")
    with ThreadPoolExecutor(max_workers=8) as pool:
        got = list(pool.map(lambda n: send(about(message, key="🎉"), (a, other)[n % 2]), range(8)))
    check(sum(map(sent, got)) == 1 and got.count(REFUSED) == 7, f"of eight at once one is sent ({got})")

    print("-- something else")
    for what, got in (("another key", send(about(message, key="👎"))),
                      ("another type", send(like, kind="org.example.reaction")),
                      ("another message", send(about(another, key="👍"))),
                      ("another user", send(like, b))):
        check(sent(got), f"{what} is fine ({got})")
    for what, content in (("without a key", about(message)), ("with a number for a key", about(message, key=1)),
                          ("that is a reference", {"m.relates_to": {**like["m.relates_to"], "rel_type": "m.reference"}})):
        got = [send(content) for _ in range(2)]
        check(all(map(sent, got)), f"one {what} goes twice ({got})")
    secret = {"algorithm": "m.megolm.v1.aes-sha2", "ciphertext": "AwgAEnAC", "session_id": "session", **like}
    got = [send({**secret, "ciphertext": text}, kind="m.room.encrypted") for text in ("AwgAEnAC", "AwgBEnAC")]
    check(sent(got[0]) and got[1] == REFUSED, f"an encrypted one is refused the second time ({got})")

    print("-- the first does not count")
    ask("PUT", f"{room}/redact/{quote(first, safe='')}/gone", {})
    got = [send(like) for _ in range(2)]
    check(sent(got[0]) and got[1] == REFUSED, f"after a redaction it can be sent once more ({got})")
    for verdict in ("soft_failed", "rejected"):
        content = about(message, key=verdict)
        hidden = send(content)
        assert changed(f"UPDATE {base('events')} SET {verdict} = {TRUE} WHERE event_id = '{hidden}'") == 1
        got = [send(content) for _ in range(2)]
        check(sent(got[0]) and got[1] == REFUSED, f"and after one that is {verdict} ({got})")

    print("-- with a delay")

    def schedule(key, delay_ms):
        return ask("PUT", f"{room}/delayed_event/m.reaction/{uuid.uuid4().hex}",
                   {"delay_ms": delay_ms, "content": about(message, key=key)})["delay_id"]

    finalised = lambda delay_id: ask("GET", f"{DELAYED}/{quote(delay_id, safe='')}").get("finalised")
    by_hand = schedule("👍", 60000)
    st, r = hs.req("POST", f"{DELAYED}/{quote(by_hand, safe='')}/send", {}, a)
    check((st, r.get("errcode")) == REFUSED and finalised(by_hand) is None, f"sent by hand it is refused and stays scheduled ({st}, {r})")
    one, two = schedule("later", 300), schedule("later", 600)
    wait_for(lambda: finalised(one) and finalised(two), 15)
    ends = [finalised(one) or {}, finalised(two) or {}]
    check("event_id" in ends[0], f"when it is due the first is sent ({ends[0]})")
    check("event_id" not in ends[1] and ends[1].get("error", {}).get("errcode") == REFUSED[1], f"and the second ends with the error ({ends[1]})")

    print("-- from another server")
    there.look()
    twice = [there.write(carol, "m.reaction", like) for _ in range(2)]
    got = there.push(*twice)
    check(got == [{}, {}], f"what Carol sends twice is taken twice ({got})")
    shown = ask("GET", f"/_matrix/client/v1/rooms/{quote(there.room_id, safe='')}/relations/{quote(message, safe='')}/m.annotation/m.reaction?limit=100")["chunk"]
    check(sorted(e["event_id"] for e in shown if e["sender"] == carol) == sorted(twice), "and both are among the relations of the message")
    keys = [e["content"]["m.relates_to"].get("key") for e in shown if e["sender"] == alice]
    check(all(keys.count(key) == 1 for key in ("👍", "🎉", "👎", "later")), f"while each of Alice's is there once ({keys})")


if __name__ == "__main__":
    run_lab(["mock"], run)
