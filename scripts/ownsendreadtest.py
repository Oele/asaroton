#!/usr/bin/env python3
"""Sending an event marks what came before it as read, in its thread or in the main timeline.

The spec ("Marking notifications as read"): when the user updates their read receipt, "either by
using the API or by sending an event", notifications prior to and including that event MUST be
marked as read. smaltino found asaroton kept counting: Bo sends two messages, Ada's count is 2;
Ada answers and it stays 2, and Bo's next message makes it 3 (expected 0, then 1).

Bo and Ada share a room; Ada's counts come from a full sync, with per-thread counts asked for:
- Bo sends two messages, the second mentioning Ada: Ada has 2 unread, 1 highlighted.
- Ada sends a message: 0 and 0. Bo sends one more: 1.
- Bo replies in a thread on his last message: the main timeline has 1, the thread 1.
- Ada sends in the main timeline: the main timeline has 0, the thread still 1.
- Ada replies in the thread: the thread has 0 too, and the room 0.
- Without per-thread counts the room's count is the total (here 0). Bo, who sends no receipt
  either, counts Ada's a2 and a3 but not a1: his own b3 came after it.
No read receipt of Ada's appears: only the counts change.

Needs what scripts/fedlab.py needs. Takes a few seconds.

Usage: scripts/ownsendreadtest.py [--keep]
"""
import json, urllib.parse, uuid

from fedlab import check, run_lab, wait_for

THREADED = urllib.parse.quote(json.dumps({"room": {"timeline": {"unread_thread_notifications": True}}}))


def send(hs, token, room_id, body, thread_root=None, mention=None):
    content = {"msgtype": "m.text", "body": body}
    if mention:
        content["m.mentions"] = {"user_ids": [mention]}
    if thread_root:
        content["m.relates_to"] = {"rel_type": "m.thread", "event_id": thread_root, "is_falling_back": True,
                                   "m.in_reply_to": {"event_id": thread_root}}
    st, r = hs.req("PUT", f"/_matrix/client/v3/rooms/{urllib.parse.quote(room_id)}/send/m.room.message/{uuid.uuid4().hex}",
                   content, token)
    assert st == 200, r
    return r["event_id"]


def counts(hs, token, room_id, threaded=True):
    """(notification, highlight) for the room's main timeline (with per-thread counts asked for)
    or the whole room (without), each thread's (notification, highlight), the event ids in the
    timeline and Ada's receipts in the room."""
    path = "/_matrix/client/v3/sync?timeout=0" + (f"&filter={THREADED}" if threaded else "")
    st, r = hs.req("GET", path, token=token)
    assert st == 200, r
    room = r.get("rooms", {}).get("join", {}).get(room_id, {})
    un = room.get("unread_notifications", {})
    threads = {k: (v.get("notification_count", 0), v.get("highlight_count", 0))
               for k, v in room.get("unread_thread_notifications", {}).items()}
    timeline = [e.get("event_id") for e in room.get("timeline", {}).get("events", [])]
    receipts = [e for e in room.get("ephemeral", {}).get("events", []) if e.get("type") == "m.receipt"]
    return (un.get("notification_count", 0), un.get("highlight_count", 0)), threads, timeline, receipts


def scenario(hs, peers):
    ada, ada_token = hs.register("ada")
    bo, bo_token = hs.register("bo")
    st, r = hs.req("POST", "/_matrix/client/v3/createRoom", {"preset": "private_chat", "invite": [ada]}, bo_token)
    assert st == 200, r
    room_id = r["room_id"]
    st, r = hs.req("POST", f"/_matrix/client/v3/join/{urllib.parse.quote(room_id)}", {}, ada_token)
    assert st == 200, r

    def settle(event_id, token=ada_token):
        # The count is worked out up to what the sync has seen: wait until it holds the event.
        check(wait_for(lambda: event_id in counts(hs, token, room_id)[2], 10), f"Ada's sync has {event_id}")

    send(hs, bo_token, room_id, "b1")
    b2 = send(hs, bo_token, room_id, "b2, for Ada", mention=ada)
    settle(b2)
    main, threads, _, _ = counts(hs, ada_token, room_id)
    check(main == (2, 1), f"after Bo's b1 and b2 Ada has 2 unread, 1 highlighted ({main})")

    a1 = send(hs, ada_token, room_id, "a1")
    settle(a1)
    main, threads, _, receipts = counts(hs, ada_token, room_id)
    check(main == (0, 0), f"after Ada's own a1 nothing is unread ({main})")
    check(not any(ada in json.dumps(e) for e in receipts), "no read receipt of Ada's appears")

    b3 = send(hs, bo_token, room_id, "b3")
    settle(b3)
    main, threads, _, _ = counts(hs, ada_token, room_id)
    check(main == (1, 0), f"after Bo's b3 Ada has 1 unread ({main})")

    t1 = send(hs, bo_token, room_id, "t1 in the thread", thread_root=b3)
    settle(t1)
    main, threads, _, _ = counts(hs, ada_token, room_id)
    check(main == (1, 0) and threads == {b3: (1, 0)},
          f"Bo's thread reply: main timeline 1, the thread 1 ({main}, {threads})")

    a2 = send(hs, ada_token, room_id, "a2")
    settle(a2)
    main, threads, _, _ = counts(hs, ada_token, room_id)
    check(main == (0, 0) and threads == {b3: (1, 0)},
          f"Ada in the main timeline: main 0, the thread still 1 ({main}, {threads})")

    a3 = send(hs, ada_token, room_id, "a3 in the thread", thread_root=b3)
    settle(a3)
    main, threads, _, _ = counts(hs, ada_token, room_id)
    check(main == (0, 0) and not threads, f"Ada in the thread: nothing unread anywhere ({main}, {threads})")
    total, _, _, _ = counts(hs, ada_token, room_id, threaded=False)
    check(total == (0, 0), f"without per-thread counts the room has 0 too ({total})")

    settle(a3, bo_token)
    bo_counts, _, _, _ = counts(hs, bo_token, room_id, threaded=False)
    # Bo's own b3 (main timeline) cleared Ada's a1; his thread reply t1 came before a3 in it.
    check(bo_counts == (2, 0), f"Bo, who sent no receipt, counts Ada's a2 and a3, not a1 ({bo_counts})")


if __name__ == "__main__":
    run_lab([], scenario)
