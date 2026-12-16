#!/usr/bin/env python3
"""Room account data alone must not reset member counts, heroes or unread messages.

Ada has an unread mention and a thread reply. She changes her room settings
without sending any new room events. Compare both classic sync filters at
the same positions and keep an unrelated room idle throughout.

Usage: scripts/roomdatareadtest.py [--keep]
"""
import urllib.parse
import uuid

from fedlab import check, run_lab
from ownsendreadtest import CLASSIC, THREADED, counts, request, snapshot


def scenario(hs, peers):
    ada, reader = hs.register("ada")
    bo, writer = hs.register("bo")
    cy, _ = hs.register("cy")
    api = "/_matrix/client/v3"
    quote = urllib.parse.quote
    spare = request(hs, "POST", api + "/createRoom", {"preset": "private_chat"}, reader)["room_id"]
    room = request(hs, "POST", api + "/createRoom",
                   {"preset": "private_chat", "invite": [ada, cy]}, writer)["room_id"]
    path = "/rooms/" + quote(room, safe="")
    request(hs, "POST", api + path + "/join", {}, reader)

    def send(text, extra):
        body = {"msgtype": "m.text", "body": text, **extra}
        url = f"{api}{path}/send/m.room.message/{uuid.uuid4().hex}"
        return request(hs, "PUT", url, body, writer)["event_id"]

    root = send("for Ada", {"m.mentions": {"user_ids": [ada]}})
    reply = send("reply", {"m.relates_to": {"rel_type": "m.thread", "event_id": root,
                                            "is_falling_back": True, "m.in_reply_to": {"event_id": root}}})
    snapshot(hs, reader, room, reply, CLASSIC)

    key = "test.room.settings"
    setting = "/user/" + quote(ada, safe="") + path + "/account_data/" + key

    def sync(view, since):
        url = view if since is None else view + "&" + urllib.parse.urlencode({"since": since})
        result = request(hs, "GET", url, token=reader)
        return result["rooms"].get("join", {}), result["next_batch"]

    def verify(stage, since, content):
        for view in (CLASSIC, THREADED):
            threaded = view == THREADED
            label = f"{stage}, {'threaded' if threaded else 'combined'}"
            joined, token = sync(view, since)
            if not threaded:
                next_batch = token
            data = joined.get(room, {})
            events = data.get("account_data", {}).get("events")
            timeline = data.get("timeline", {}).get("events")
            if since is None:
                messages = [e["event_id"] for e in timeline or [] if e["type"] == "m.room.message"]
                check(spare in joined and messages == [root, reply] and events == [],
                      f"{label}: initial messages {messages}, account data {events}")
            else:
                check(set(joined) == {room} and timeline == [] and events == [{"type": key, "content": content}],
                      f"{label}: rooms {list(joined)}, timeline {timeline}, account data {events}")

            summary = data.get("summary", {})
            members = summary.get("m.joined_member_count"), summary.get("m.invited_member_count")
            heroes = summary.get("m.heroes", [])
            check(all(type(n) is int for n in members) and members == (2, 1) and sorted(heroes) == sorted([bo, cy]),
                  f"{label}: members {members}, heroes {heroes}, expected two joined and Cy invited")
            try:
                main = counts(data.get("unread_notifications", {}))
                threads = {k: counts(v) for k, v in data.get("unread_thread_notifications", {}).items()}
            except (AssertionError, AttributeError) as error:
                check(False, f"{label}: {error}")
                continue
            expected = ((1, 1), {root: (1, 0)}) if threaded else ((2, 1), {})
            check((main, threads) == expected and ("unread_thread_notifications" in data) == threaded,
                  f"{label}: unread {(main, threads)}, expected {expected}")
        return next_batch

    since = verify("before settings", None, None)
    for stage, value in (("create", "quiet"), ("overwrite", "normal")):
        content = {"mode": value}
        request(hs, "PUT", api + setting, content, reader)
        since = verify(stage, since, content)
    request(hs, "DELETE", "/_matrix/client/unstable/org.matrix.msc3391" + setting, token=reader)
    since = verify("delete", since, {})
    for view in (CLASSIC, THREADED):
        joined, _ = sync(view, since)
        check(joined == {}, f"no further changes with {view}: joined rooms {list(joined)}")


if __name__ == "__main__":
    run_lab([], scenario)
