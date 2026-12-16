#!/usr/bin/env python3
"""Check unread counts on a second homeserver after federated redactions.

Bo sends a thread mention and then removes the reply and the root in turn.
Ada syncs before either removal. Cy first syncs after the reply is removed.
Neither reader sends a receipt or changes settings to force a fresh count.

Usage: scripts/fedredactreadtest.py [--keep]
"""
import uuid
from urllib.parse import quote

from fedlab import check, run_pair, wait_for
from ownsendreadtest import THREADED, counts, request, snapshot
from redactreadtest import verify_counts


def scenario(origin, remote):
    bo, writer = origin.register("bo")
    ada, warm = remote.register("ada")
    cy, fresh = remote.register("cy")
    api = "/_matrix/client/v3"
    room = request(origin, "POST", api + "/createRoom",
                   {"room_version": "11", "preset": "public_chat"}, writer)["room_id"]
    encoded = quote(room, safe="")
    path = api + "/rooms/" + encoded
    join = f"{api}/join/{encoded}?server_name={quote(origin.name, safe='')}"
    for token in (warm, fresh):
        request(remote, "POST", join, {}, token)

    def observe(hs, token, endpoint, expected, label):
        def ready():
            status, data = hs.req("GET", path + endpoint, token=token)
            return status == 200 and expected(data)

        seen = wait_for(ready, 10)
        check(seen, f"{hs.name} observed {label}")
        if not seen:
            raise AssertionError(f"{hs.name} did not observe {label}")

    # The second reader joined locally. Wait until the writer also sees that join.
    for hs, token in ((origin, writer), (remote, warm)):
        for user in (bo, ada, cy):
            observe(hs, token, "/state/m.room.member/" + quote(user, safe=""),
                    lambda data: data.get("membership") == "join", f"{user} joined")

    def send(text, extra):
        body = {"msgtype": "m.text", "body": text, **extra}
        url = f"{path}/send/m.room.message/{uuid.uuid4().hex}"
        event = request(origin, "PUT", url, body, writer)["event_id"]
        for hs, token in ((origin, writer), (remote, warm)):
            observe(hs, token, "/event/" + quote(event, safe=""),
                    lambda data: data.get("event_id") == event and data["content"].get("body") == text,
                    f"Bo's {text}")
        return event

    def redact(target, label, expected):
        since = request(remote, "GET", THREADED, token=warm)["next_batch"]
        url = f"{path}/redact/{quote(target, safe='')}/{uuid.uuid4().hex}"
        removal = request(origin, "PUT", url, {}, writer)["event_id"]

        # Wait on the target itself, never on a count eventually becoming correct.
        def removed(data):
            cause = data.get("unsigned", {}).get("redacted_because", {})
            return data["content"] == {} and cause.get("event_id") == removal

        for hs, token in ((origin, writer), (remote, warm)):
            observe(hs, token, "/event/" + quote(target, safe=""), removed, f"redaction of {label}")

        delta = snapshot(remote, warm, room, removal, THREADED + "&since=" + quote(since, safe=""))
        events = delta["timeline"]["events"]
        check(len(events) == 1 and events[0]["type"] == "m.room.redaction"
              and events[0]["sender"] == bo and events[0]["content"].get("redacts") == target,
              f"{label}: only Bo's redaction arrived in Ada's incremental sync")
        main = counts(delta["unread_notifications"])
        threads = delta.get("unread_thread_notifications", {})
        check(main == expected and not threads,
              f"{label}: incremental main {main}, threads {threads}, expected {expected} and no unread threads")
        verify_counts(remote, warm, room, removal, f"{label} removed, Ada", expected, {})
        verify_counts(remote, fresh, room, removal, f"{label} removed, Cy", expected, {})

    root = send("root", {})
    reply = send("reply", {
        "m.mentions": {"user_ids": [ada, cy]},
        "m.relates_to": {"rel_type": "m.thread", "event_id": root, "is_falling_back": True,
                         "m.in_reply_to": {"event_id": root}},
    })
    verify_counts(remote, warm, room, reply, "Ada before redactions", (1, 0), {root: (1, 1)})
    redact(reply, "thread reply", (1, 0))
    intact = request(remote, "GET", path + "/event/" + quote(root, safe=""), token=warm)
    check(intact["content"].get("body") == "root", "the remote thread root is still intact")
    redact(root, "thread root", (0, 0))


if __name__ == "__main__":
    run_pair(scenario)
