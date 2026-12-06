#!/usr/bin/env python3
"""Knocking as a knocker's sliding sync sees it: the room in the lists as stripped state with its
name, and the end of the knock (let in, refused, withdrawn) reaching the knocker at once.

The lab: Roos runs a room with join rule `knock`, "Glaze course"; Siem and Tijn knock. Roos lets
Siem in and refuses Tijn; Tijn knocks again and withdraws. The knockers' sliding sync is what
matrix-rust-sdk asks for: a list over all rooms, with their own membership and the room name.
Vera knocks from another server and lists a nonresident server twice before Roos's server.

Needs what scripts/fedlab.py needs. Takes a few seconds.

Usage: scripts/knocktest.py [--keep]
"""
import re
import urllib.parse

from fedlab import Peer, check, run_pair

SLIDING = "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync"


def run(knocking, hs, nonresident):
    q = urllib.parse.quote
    roos, r_token = hs.register("roos")
    siem, s_token = hs.register("siem")
    tijn, t_token = hs.register("tijn")
    st, created = hs.req("POST", "/_matrix/client/v3/createRoom",
                         {"room_version": "11", "name": "Glaze course", "initial_state": [
                             {"type": "m.room.join_rules", "state_key": "", "content": {"join_rule": "knock"}}]}, r_token)
    assert st == 200, created
    room_id = created["room_id"]

    class Conn:
        def __init__(self, token):
            self.token, self.pos = token, None

        def sync(self):
            body = {"lists": {"all": {"ranges": [[0, 20]], "timeline_limit": 1,
                                      "required_state": [["m.room.member", "$ME"], ["m.room.name", ""], ["m.room.join_rules", ""]]}}}
            st, r = hs.req("POST", f"{SLIDING}?timeout=0" + (f"&pos={self.pos}" if self.pos else ""), body, self.token)
            assert st == 200, r
            self.pos = r["pos"]
            return r.get("rooms", {}).get(room_id)

    def own_membership(room, user):
        """The user's membership as the answer shows it: in the stripped state or required_state."""
        for ev in (room or {}).get("invite_state", []) + (room or {}).get("required_state", []):
            if ev.get("type") == "m.room.member" and ev.get("state_key") == user:
                return ev.get("content", {}).get("membership")
        return None

    siem_conn, tijn_conn = Conn(s_token), Conn(t_token)
    siem_conn.sync()
    tijn_conn.sync()

    # Siem knocks: his lists show the room as stripped state, with its name.
    st, r = hs.req("POST", f"/_matrix/client/v3/knock/{q(room_id)}", {"reason": "I'd like to learn glazing"}, s_token)
    assert st == 200, r
    room = siem_conn.sync()
    names = [e.get("content", {}).get("name") for e in (room or {}).get("invite_state", []) if e.get("type") == "m.room.name"]
    check(room is not None and own_membership(room, siem) == "knock",
          f"the knocker's lists show the room as knocked ({own_membership(room, siem)})")
    check(names == ["Glaze course"] and (room or {}).get("name") == "Glaze course",
          f"with the room's name, in the stripped state and as the room's name ({names}, {(room or {}).get('name')})")

    # Roos lets him in: he joins (an invite answers a knock).
    st, r = hs.req("POST", f"/_matrix/client/v3/rooms/{q(room_id)}/invite", {"user_id": siem}, r_token)
    assert st == 200, r
    room = siem_conn.sync()
    check(own_membership(room, siem) == "invite", f"a knock let in comes to the knocker as an invite ({own_membership(room, siem)})")

    # Tijn knocks and is refused.
    st, r = hs.req("POST", f"/_matrix/client/v3/knock/{q(room_id)}", {"reason": "please"}, t_token)
    assert st == 200, r
    room = tijn_conn.sync()
    check(own_membership(room, tijn) == "knock", f"Tijn's lists show his knock ({own_membership(room, tijn)})")
    st, r = hs.req("POST", f"/_matrix/client/v3/rooms/{q(room_id)}/kick", {"user_id": tijn, "reason": "full"}, r_token)
    assert st == 200, r
    room = tijn_conn.sync()
    check(room is not None and own_membership(room, tijn) == "leave",
          f"a refused knock reaches the knocker at once, as his leave ({own_membership(room, tijn)})")

    # Tijn knocks again and withdraws.
    st, r = hs.req("POST", f"/_matrix/client/v3/knock/{q(room_id)}", {"reason": "again"}, t_token)
    assert st == 200, r
    room = tijn_conn.sync()
    check(own_membership(room, tijn) == "knock", f"a second knock shows again ({own_membership(room, tijn)})")
    st, r = hs.req("POST", f"/_matrix/client/v3/rooms/{q(room_id)}/leave", {}, t_token)
    assert st == 200, r
    room = tijn_conn.sync()
    check(room is not None and own_membership(room, tijn) == "leave", f"a withdrawn knock reaches him as his leave ({own_membership(room, tijn)})")
    room = tijn_conn.sync()
    check(room is None, "and the room is not sent again after that")

    # An invited room carries its name too.
    lotte, l_token = hs.register("lotte")
    lotte_conn = Conn(l_token)
    lotte_conn.sync()
    st, r = hs.req("POST", f"/_matrix/client/v3/rooms/{q(room_id)}/invite", {"user_id": lotte}, r_token)
    assert st == 200, r
    room = lotte_conn.sync()
    check(own_membership(room, lotte) == "invite" and (room or {}).get("name") == "Glaze course",
          f"an invited room is named as well ({(room or {}).get('name')})")

    vera, v_token = knocking.register("vera")
    requested = []

    def unknown_room(handler, match):
        requested.append(urllib.parse.unquote(match[1]))
        handler.answer(404, {"errcode": "M_NOT_FOUND", "error": "Unknown room"})

    nonresident.routes.append((re.compile(r"/_matrix/federation/v1/make_knock/([^/]+)/"), unknown_room))
    via = urllib.parse.urlencode([("via", nonresident.name), ("via", nonresident.name), ("via", hs.name)])
    reason = "I'd like to join the next course"
    st, r = knocking.req("POST", f"/_matrix/client/v3/knock/{q(room_id)}?{via}", {"reason": reason}, v_token)
    assert st == 200 and r["room_id"] == room_id, (st, r)
    check(requested == [room_id], f"the repeated via server receives one make_knock ({len(requested)} received)")
    st, content = hs.req("GET", f"/_matrix/client/v3/rooms/{q(room_id)}/state/m.room.member/{q(vera)}", None, r_token)
    check(st == 200 and content.get("membership") == "knock" and content.get("reason") == reason,
          f"Roos sees Vera's federated knock and its reason ({st}, {content})")


if __name__ == "__main__":
    nonresident = Peer("nonresident")
    run_pair(lambda hs1, hs2: run(hs1, hs2, nonresident), hs1_peers=[nonresident])
