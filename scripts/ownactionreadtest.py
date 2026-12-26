#!/usr/bin/env python3
"""What a user does marks as read what they did it to, and nothing more.

Bo leaves Ada a mention in the main timeline and one in a thread. Neither goes away when the
server writes something in Ada's name (her new name in the room, a delayed event when its time
comes) or when her app tells the room that she is in a call. A reaction, an edit, a reference
to an edit or a deletion in the thread marks the thread as read and not the main timeline. A
reaction in the main timeline, or a new topic, marks the main timeline as read and not the
thread.

What was read by it stays read when what she did is taken back, by her or by Bo, and nothing
else becomes so. A client sees nothing of where it was (tracker #560).

Each count is asked per thread and for the room, in classic and sliding sync, as it was kept
and worked out anew. No receipt is sent.

Usage: scripts/ownactionreadtest.py [--keep]
"""
import uuid
from urllib.parse import quote

from fedlab import check, run_lab, wait_for
from ownsendreadtest import request
from redactreadtest import verify_counts

API = "/_matrix/client/v3"
CALL = "org.matrix.msc3401.call.member"


def scenario(hs, peers):
    ada, reader = hs.register("ada")
    _, writer = hs.register("bo")
    levels = {"events": {CALL: 0, "m.room.topic": 0}}
    room = request(hs, "POST", API + "/createRoom",
                   {"preset": "public_chat", "power_level_content_override": levels}, writer)["room_id"]
    path = f"{API}/rooms/{quote(room, safe='')}"
    request(hs, "POST", path + "/join", {}, reader)

    def put(token, kind, rest, content, query=""):
        return request(hs, "PUT", f"{path}/{kind}/{rest}{query}", content, token).get("event_id")

    def send(token, content, kind="m.room.message", query=""):
        return put(token, "send", f"{kind}/{uuid.uuid4().hex}", content, query)

    def text(body, **extra):
        return {"msgtype": "m.text", "body": body, **extra}

    def related(kind, event, **extra):
        return {"m.relates_to": {"rel_type": kind, "event_id": event, **extra}}

    def newest():
        return request(hs, "GET", path + "/messages?dir=b&limit=1", token=reader)["chunk"][0]

    ignored = 0

    def verify(latest, what, main, threads):
        nonlocal ignored
        verify_counts(hs, reader, room, latest, what, main, threads)
        # Someone else on Ada's ignore list makes the server count anew.
        ignored += 1
        request(hs, "PUT", f"{API}/user/{quote(ada, safe='')}/account_data/m.ignored_user_list",
                {"ignored_users": {f"@nobody{ignored}:elsewhere.test": {}}}, reader)
        verify_counts(hs, reader, room, latest, f"{what}, counted anew", main, threads)

    to_ada = {"m.mentions": {"user_ids": [ada]}}
    root = send(writer, text("a root"))
    send(writer, text("Ada, a question", **to_ada))

    def mention(body):
        return send(writer, text(body, **to_ada, **related("m.thread", root)))

    asked = mention("Ada, in the thread")
    main, thread = (2, 1), {root: (1, 1)}
    verify(asked, "Bo's mentions", main, thread)

    print("-- what is not of her doing")
    request(hs, "PUT", f"{API}/profile/{quote(ada, safe='')}/displayname", {"displayname": "Augusta"}, reader)
    event = newest()
    check(event["type"] == "m.room.member" and event["content"].get("displayname") == "Augusta", "Ada has another name")
    verify(event["event_id"], "after her new name", main, thread)

    delay = "?org.matrix.msc4140.delay=300"
    hers = f"{CALL}/{quote('_' + ada + '_PHONE', safe='')}"
    put(reader, "state", hers, {}, delay)
    check(wait_for(lambda: newest()["type"] == CALL, 10), "her delayed call leave is sent")
    verify(newest()["event_id"], "after her delayed call leave", main, thread)
    send(reader, text("said later"), query=delay)
    check(wait_for(lambda: newest()["content"].get("body") == "said later", 10), "her delayed message is sent")
    verify(newest()["event_id"], "after her delayed message", main, thread)
    verify(put(reader, "state", hers, {"application": "m.call"}), "after her call membership", main, thread)

    print("-- what she does in the thread")
    verify(send(reader, related("m.annotation", asked, key="+1"), "m.reaction"), "after her reaction there", main, {})
    answer = send(reader, text("an answer", **related("m.thread", root)))
    verify(mention("Ada, more"), "after a new mention", main, thread)
    edit = text("* a better answer", **{"m.new_content": text("a better answer")}, **related("m.replace", answer))
    verify(send(reader, edit), "after her edit there", main, {})
    more = mention("Ada, and this")
    edited = send(writer, text("* and that", **{"m.new_content": text("and that")}, **related("m.replace", more)))
    verify(edited, "after another mention", main, thread)
    verify(send(reader, text("see that", **related("m.reference", edited))), "after her reference to Bo's edit", main, {})
    verify(mention("Ada, are you there"), "after yet another mention", main, thread)
    gone = put(reader, "redact", f"{quote(answer, safe='')}/{uuid.uuid4().hex}", {})
    verify(gone, "after deleting her answer", main, {})

    print("-- what she does in the main timeline")
    verify(mention("Ada, last one"), "after a last mention", main, thread)
    verify(send(reader, related("m.annotation", root, key="+1"), "m.reaction"), "after her reaction to the root", (0, 0), thread)
    verify(send(writer, text("Ada, here again", **to_ada)), "after a mention there", (1, 1), thread)
    verify(put(reader, "state", "m.room.topic/", {"topic": "answers"}), "after her new topic", (0, 0), thread)

    print("-- what is taken back")

    def take_back(token, event):
        return put(token, "redact", f"{quote(event, safe='')}/{uuid.uuid4().hex}", {})

    def taken_back(what, event, main, threads, by=writer):
        verify(event, f"after {what}", main, threads)
        verify(take_back(by, event), f"after {what} is taken back", main, threads)
        shown = request(hs, "GET", f"{path}/event/{quote(event, safe='')}", token=reader)
        check(shown["content"] == {} and root not in str(shown), f"a client does not see where {what} was ({shown['content']})")

    def reaction(event):
        return send(reader, related("m.annotation", event, key="+1"), "m.reaction")

    send(writer, text("Ada, one here", **to_ada))
    asked = mention("Ada, one there")
    verify(asked, "after a mention in each", (1, 1), {root: (2, 2)})
    taken_back("her reaction in the thread", reaction(asked), (1, 1), {})
    asked = mention("Ada, again")
    taken_back("her reaction there, by herself,", reaction(asked), (1, 1), {}, by=reader)
    mention("Ada, and again")
    edit = text("* a last answer", **{"m.new_content": text("a last answer")})
    taken_back("her edit in the thread", send(reader, {**edit, **related("m.replace", send(reader, text("an answer", **related("m.thread", root))))}), (1, 1), {})
    mention("Ada, are you still there")
    taken_back("her reaction to Bo's edit there", reaction(edited), (1, 1), {})
    lost = mention("Ada, never mind")
    asked = mention("Ada, or do")
    verify(take_back(writer, lost), "after Bo takes one of two mentions back", (1, 1), thread)
    taken_back("her reaction to what he took back", reaction(lost), (1, 1), {})
    mention("Ada, the last one there")
    here = send(writer, text("Ada, the last one here", **to_ada))
    verify(here, "after another mention in each", (2, 2), thread)
    taken_back("her reaction in the main timeline", reaction(here), (0, 0), thread)
    here = send(writer, text("Ada, once more", **to_ada))
    taken_back("her edit in the main timeline", send(reader, {**edit, **related("m.replace", send(reader, text("yes")))}), (0, 0), thread)


if __name__ == "__main__":
    run_lab([], scenario)
