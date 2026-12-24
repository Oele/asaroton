#!/usr/bin/env python3
"""An invitation from another server can always be declined.

Declining tells the inviter's server, which gives a template for the leave and takes it. Asaroton
stopped there when that server did not: the user got the error, and the invitation stayed for good.
Think of a server that no longer exists, or of one that only sends spam. The lab: a mock server
that invites a user, and answers the decline in different ways.

  * a server that takes the leave gets it, and the invitation is gone;
  * a server that says 403, 404 or 500, that takes the template request and not the leave, or that
    hangs up: the invitation is gone as well, for classic and for sliding sync, at once for a sync
    that is waiting;
  * a new invitation to the same room is shown again, and can be declined again;
  * a declined room can be forgotten;
  * in rooms of version 1 and 12 too.

Needs what scripts/fedlab.py needs. Takes about ten seconds.

Usage: scripts/declineinvitetest.py [--keep]     (--keep leaves the work directory and database)
"""
import re
import threading
import time
import urllib.parse

from fedlab import SERVER_NAME, check, run_lab, signed_event, signed_event_v1

API, FED = "/_matrix/client/v3", "/_matrix/federation"
q = lambda s: urllib.parse.quote(s, safe="")


def scenario(hs, peers):
    remote = peers["remote"]
    ann, a = hs.register("ann")
    mode, leaves = ["take"], []

    def make_leave(handler, m):
        if mode[0] == "hang up":
            handler.close_connection = True
            return handler.connection.close()
        if mode[0].isdigit():
            return handler.answer(int(mode[0]), {"errcode": "M_FORBIDDEN", "error": "no"})
        handler.answer(200, {"room_version": "11", "event": {"type": "m.room.member", "room_id": urllib.parse.unquote(m.group(1)), "sender": ann, "state_key": ann,
                       "content": {"membership": "leave"}, "depth": 9, "origin_server_ts": int(time.time() * 1000), "prev_events": ["$" + "a" * 43], "auth_events": ["$" + "a" * 43]}})

    def send_leave(handler, m, body):
        if mode[0] == "refuse the leave":
            return handler.answer(403, {"errcode": "M_FORBIDDEN", "error": "no"})
        leaves.append(body)
        handler.answer(200, {})

    remote.routes.append((re.compile(FED + r"/v1/make_leave/([^/]+)/"), make_leave))
    remote.put_routes.append((re.compile(FED + r"/v2/send_leave/([^/]+)/"), send_leave))

    def invite(room, version="11"):
        event = {"type": "m.room.member", "room_id": room, "sender": f"@spam:{remote.name}", "state_key": ann, "content": {"membership": "invite"},
                 "auth_events": [], "prev_events": [], "depth": 5, "origin_server_ts": int(time.time() * 1000)}
        state = [{"type": "m.room.name", "state_key": "", "sender": event["sender"], "content": {"name": "Free coins"}}]
        if version == "12":
            state.append({"type": "m.room.create", "state_key": "", "sender": event["sender"], "content": {"room_version": "12"}, "event_id": "$" + room[1:]})
        if version == "1":
            event = signed_event_v1(remote.name, remote.key, "ed25519:k1", event)
            event_id = event["event_id"]
        else:
            event_id, event = signed_event(remote.name, remote.key, "ed25519:k1", event)
        st, r = remote.fed(hs.fed, "PUT", f"{FED}/v2/invite/{q(room)}/{q(event_id)}", {"room_version": version, "event": event, "invite_room_state": state})
        assert st == 200, (st, r)

    def sync(since=None, timeout=0):
        st, r = hs.req("GET", f"{API}/sync?timeout={timeout}" + (f"&since={since}" if since else ""), None, a)
        assert st == 200, r
        return r

    def sliding():
        st, r = hs.req("POST", "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync", {"lists": {"all": {"ranges": [[0, 50]], "timeline_limit": 1, "required_state": []}}}, a)
        assert st == 200, r
        return [room for room, data in r["rooms"].items() if "invite_state" in data or "stripped_state" in data]

    def decline(room):
        return hs.req("POST", f"{API}/rooms/{q(room)}/leave", {}, a)

    def declined(room, what):
        invited = room in sync()["rooms"].get("invite", {}) and room in sliding()
        waiting, since = [], sync()["next_batch"]
        thread = threading.Thread(target=lambda: waiting.extend((sync(since, 20000), time.time())))
        thread.start()
        time.sleep(0.5)
        early = bool(waiting)
        st, r = decline(room)
        done = time.time()
        thread.join()
        told, at = waiting
        left = room in told["rooms"].get("leave", {})
        gone = room not in sync()["rooms"].get("invite", {}) and room not in sliding()
        check(invited and st == 200 and gone, f"{what}: it is gone (invited before: {invited}, {st} {r.get('error', '')})")
        check(left and not early and at - done < 3, f"and a waiting sync hears it at once ({left}, {at - done:.1f} s)")

    room = f"!room:{remote.name}"
    invite(room)
    declined(room, "a server that takes the leave")
    check([(ev["sender"], ev["content"]) for ev in leaves] == [(ann, {"membership": "leave"})], f"which is told ({len(leaves)})")
    for how in ("403", "404", "500", "refuse the leave", "hang up"):
        mode[0] = how
        invite(room)
        declined(room, f"a server that answers {how!r}")
    check(len(leaves) == 1, "none of these took a leave")
    st, r = hs.req("POST", f"{API}/rooms/{q(room)}/forget", {}, a)
    check(st == 200, f"the room can be forgotten ({st})")
    invite(room)
    check(room in sync()["rooms"]["invite"], "and a new invitation is shown after that")
    st, r = decline(room)
    check(st == 200, f"and declined ({st})")
    st, r = decline(room)
    check(st in (200, 403), f"declining twice does no harm ({st}, {r})")

    mode[0] = "404"
    for version, room in (("1", f"!one:{remote.name}"), ("12", "!" + "c" * 43)):
        invite(room, version)
        declined(room, f"a room of version {version}")


if __name__ == "__main__":
    run_lab(["remote"], scenario)
