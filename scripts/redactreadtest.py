#!/usr/bin/env python3
"""Compare cached and fresh unread counts when messages are redacted.

Bo removes a thread mention and then a separate main message. The thread
root should remain unread. Ada syncs before each redaction, while Cy and
Eve first sync after the first and second redactions respectively.
In another room Bo moderates Zoe's own sends. The messages she read
by replying should stay read only on the timeline where she replied.

Usage: scripts/redactreadtest.py [--keep]
"""
import uuid
from urllib.parse import quote

from fedlab import check, run_lab
from ownsendreadtest import CLASSIC, SLIDING, THREADED, counts, request, snapshot


def verify_counts(hs, token, room, latest, stage, main, threads):
    """Check thread counts and the corresponding room totals in both sync APIs."""
    split = snapshot(hs, token, room, latest, THREADED)
    actual = counts(split["unread_notifications"])
    by_root = {k: counts(v) for k, v in split.get("unread_thread_notifications", {}).items()}
    check((actual, by_root) == (main, threads),
          f"{stage}: main {actual}, threads {by_root}, expected {main} and {threads}")

    total = tuple(sum(column) for column in zip(main, *threads.values()))
    plain = snapshot(hs, token, room, latest, CLASSIC)
    combined = counts(plain["unread_notifications"])
    check(combined == total and "unread_thread_notifications" not in plain,
          f"{stage}: classic total {combined}, expected {total}")

    sliding = snapshot(hs, token, room, latest, SLIDING)
    top = counts(sliding)
    nested = counts(sliding["unread_notifications"])
    check(top == nested == total, f"{stage}: sliding totals {top} and {nested}, expected {total}")


def scenario(hs, peers):
    _, writer = hs.register("bo")
    ada, warm = hs.register("ada")
    cy, first = hs.register("cy")
    eve, second = hs.register("eve")
    api = "/_matrix/client/v3"
    room = request(hs, "POST", api + "/createRoom", {"preset": "public_chat"}, writer)["room_id"]
    path = api + "/rooms/" + quote(room, safe="")
    for token in (warm, first, second):
        request(hs, "POST", path + "/join", {}, token)

    def send(text, extra, token=writer):
        body = {"msgtype": "m.text", "body": text, **extra}
        url = f"{path}/send/m.room.message/{uuid.uuid4().hex}"
        return request(hs, "PUT", url, body, token)["event_id"]

    def event(target, token):
        return request(hs, "GET", path + "/event/" + quote(target, safe=""), token=token)

    def redact(target, label, reader):
        url = f"{path}/redact/{quote(target, safe='')}/{uuid.uuid4().hex}"
        redaction = request(hs, "PUT", url, {}, writer)["event_id"]
        data = event(target, reader)
        cause = data.get("unsigned", {}).get("redacted_because", {})
        check(data["content"] == {} and cause.get("event_id") == redaction,
              f"{label}: Bo's redaction removed the target content")
        return redaction

    root = send("root", {})
    main = send("main", {})
    reply = send("reply", {
        "m.mentions": {"user_ids": [ada, cy, eve]},
        "m.relates_to": {"rel_type": "m.thread", "event_id": root, "is_falling_back": True,
                         "m.in_reply_to": {"event_id": root}},
    })
    verify_counts(hs, warm, room, reply, "warm cache", (2, 0), {root: (1, 1)})

    removed = redact(reply, "thread reply", warm)
    verify_counts(hs, warm, room, removed, "after reply redaction, cached", (2, 0), {})
    verify_counts(hs, first, room, removed, "after reply redaction, fresh", (2, 0), {})

    removed = redact(main, "main message", warm)
    verify_counts(hs, warm, room, removed, "after main redaction, cached", (1, 0), {})
    verify_counts(hs, second, room, removed, "after main redaction, fresh", (1, 0), {})
    check(event(root, warm)["content"].get("body") == "root", "the original thread root is intact")

    # Zoe joins only this room. Her own reply clears a thread mention but not
    # the main message. Her next main send must leave a newer thread reply unread.
    zoe, reader = hs.register("zoe")
    room = request(hs, "POST", api + "/createRoom",
                   {"preset": "private_chat", "invite": [zoe]}, writer)["room_id"]
    path = api + "/rooms/" + quote(room, safe="")
    request(hs, "POST", path + "/join", {}, reader)
    root = send("another root", {})
    thread = {"m.relates_to": {"rel_type": "m.thread", "event_id": root, "is_falling_back": True,
                               "m.in_reply_to": {"event_id": root}}}
    mention = send("question", {**thread, "m.mentions": {"user_ids": [zoe]}})
    verify_counts(hs, reader, room, mention, "before own thread reply", (1, 0), {root: (1, 1)})

    # Changing the ignore list for someone outside this room forces a new
    # scan even if the server failed to invalidate its cache on redaction.
    ignore = api + "/user/" + quote(zoe, safe="") + "/account_data/m.ignored_user_list"

    def moderate(target, label, main, threads, ignored):
        verify_counts(hs, reader, room, target, f"before moderating {label}", main, threads)
        removed = redact(target, label, reader)
        verify_counts(hs, reader, room, removed, f"after moderating {label}", main, threads)
        request(hs, "PUT", ignore, {"ignored_users": ignored}, reader)
        verify_counts(hs, reader, room, removed, f"after rescanning {label}", main, threads)

    moderate(send("answer", thread, reader), "own thread reply", (1, 0), {}, {cy: {}})
    next_reply = send("follow-up", thread)
    verify_counts(hs, reader, room, next_reply, "before own main message", (1, 0), {root: (1, 0)})
    moderate(send("main answer", {}, reader), "own main message", (0, 0), {root: (1, 0)}, {})


if __name__ == "__main__":
    run_lab([], scenario)
