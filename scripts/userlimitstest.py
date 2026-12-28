#!/usr/bin/env python3
"""What a user sends and whom they invite is counted per user, whatever the access token.

On a throwaway server that lets a user send four messages, invite five people and join two rooms at
once:

  * alice's fifth message is too many, also after a refresh of her token and on another device,
    while bob still sends his;
  * the people invited along with a new room count as invitations: after five of them neither
    another room with somebody in it nor `/invite` is let through, and no room is made; one without
    invitations is;
  * a room with six people at once is refused as such, before it is made; naming somebody twice, or
    oneself, does not count;
  * people invited in the `initial_state` of a room are counted with those, and so is an invitation
    that is sent as a state event, now or with a delay;
  * a knock counts as a join;
  * setting one's presence is counted, and so are the changes to one's profile, whatever the field:
    each apart from the other and from the messages. Reading them is not;
  * an account that an administrator freed is not counted.

Needs what scripts/fedlab.py needs. Takes a few seconds.

Usage: scripts/userlimitstest.py [--keep]     (--keep leaves the work directory and database)
"""
import urllib.parse

from fedlab import base, check, query, run_lab

API = "/_matrix/client/v3"
q = lambda s: urllib.parse.quote(s, safe="")


def run(hs, peers):
    _, b = hs.register("bob")
    root, admin = hs.register("root")
    query(f"UPDATE {base('users')} SET is_admin = true WHERE user_id = '{root}'")
    guests = [hs.register(f"guest{n}")[0] for n in range(6)]
    users = {}
    for name in ("alice", "carol", "erin", "frank", "grace"):
        user, token = hs.register(name)
        _, r = hs.req("POST", API + "/createRoom", {}, token)
        users[name] = user, token, r["room_id"]
    _, r = hs.req("POST", API + "/createRoom", {}, b)
    bobs = r["room_id"]
    hs.stop()
    hs.start(rate_limits="enabled = true\n[rate_limiting.messages]\nper_second = 0.01\nburst = 4\n"
                         "[rate_limiting.invites]\nper_second = 0.01\nburst = 5\n"
                         "[rate_limiting.joins]\nper_second = 0.01\nburst = 2")
    alice, _, room = users["alice"]
    count = 0

    def login():
        st, r = hs.req("POST", API + "/login", {"type": "m.login.password", "identifier": {"type": "m.id.user", "user": alice},
                                                "password": "pwpwpwpw", "refresh_token": True})
        assert st == 200, r
        return r

    def send(token, to):
        nonlocal count
        count += 1
        st, r = hs.req("PUT", f"{API}/rooms/{q(to)}/send/m.room.message/t{count}", {"msgtype": "m.text", "body": "hello"}, token)
        return st

    phone = login()
    sent = [send(phone["access_token"], room) for _ in range(5)]
    check(sent == [200] * 4 + [429], f"the fifth message at once is too many ({sent})")
    st, r = hs.req("POST", API + "/refresh", {"refresh_token": phone["refresh_token"]})
    assert st == 200, r
    st = send(r["access_token"], room)
    check(st == 429, f"with a refreshed token too ({st})")
    st = send(login()["access_token"], room)
    check(st == 429, f"and from another device ({st})")
    st = send(b, bobs)
    check(st == 200, f"while Bob sends his ({st})")

    def create(token, *invite):
        return hs.req("POST", API + "/createRoom", {"invite": list(invite)}, token)

    def rooms(token):
        return len(hs.req("GET", API + "/joined_rooms", None, token)[1]["joined_rooms"])

    a = r["access_token"]
    st, r = create(a, *guests[:5])
    invited = query(f"SELECT count(*) FROM room_memberships WHERE room_id = '{r.get('room_id')}' AND membership = 'invite'")
    check(st == 200 and invited == [["5"]], f"Alice makes a room with five people ({st}, {invited})")
    before = rooms(a)
    st, r = create(a, guests[5])
    check(st == 429 and r.get("errcode") == "M_LIMIT_EXCEEDED" and 80_000 < r.get("retry_after_ms", 0) <= 100_000,
          f"another with one more is too many, and she is told how long ({st}, {r})")
    check(rooms(a) == before, "no room is made of it")
    st, _ = hs.req("POST", f"{API}/rooms/{q(room)}/invite", {"user_id": guests[5]}, a)
    check(st == 429, f"nor does she invite anybody to a room she has ({st})")
    st, _ = create(a)
    check(st == 200, f"a room without invitations is made ({st})")

    carol, c, _ = users["carol"]
    before = rooms(c)
    st, r = create(c, *guests)
    check(st == 400 and r.get("errcode") == "M_INVALID_PARAM" and "5 people" in r.get("error", "") and rooms(c) == before,
          f"six people along with a new room are refused, with the number that can be ({st}, {r})")
    st, r = create(c, carol, *guests[:5], guests[0])
    check(st == 200, f"with somebody twice and Carol herself there are five ({st}, {r})")
    st, r = hs.req("POST", f"/_synapse/admin/v1/users/{q(carol)}/override_ratelimit", {"messages_per_second": 0, "burst_count": 0}, admin)
    assert st == 200, r
    st, r = create(c, *guests)
    check(st == 200, f"an account that an administrator freed invites six ({st}, {r})")

    def as_state(user):
        return {"type": "m.room.member", "state_key": user, "content": {"membership": "invite"}}

    _, e, hers = users["erin"]
    before = rooms(e)
    st, r = hs.req("POST", API + "/createRoom", {"invite": guests[:3], "initial_state": [as_state(user) for user in guests[3:]]}, e)
    check(st == 400 and rooms(e) == before, f"six people, of whom three in the state of a new room, are refused as well ({st}, {r})")
    st, r = hs.req("POST", API + "/createRoom", {"invite": guests[:1], "initial_state": [as_state(user) for user in guests[1:3]]}, e)
    invited = query(f"SELECT count(*) FROM room_memberships WHERE room_id = '{r.get('room_id')}' AND membership = 'invite'")
    check(st == 200 and invited == [["3"]], f"three that way are invited ({st}, {invited})")
    got = [hs.req("PUT", f"{API}/rooms/{q(hers)}/state/m.room.member/{q(user)}", {"membership": "invite"}, e)[0] for user in guests[:3]]
    check(got == [200, 200, 429], f"after them two more as state events, and no third ({got})")
    st = send(e, hers)
    check(st == 200, f"her message is sent ({st})")

    _, f, his = users["frank"]
    st, _ = create(f, *guests[:5])
    assert st == 200, st
    delayed = "org.matrix.msc4140"
    got = [hs.req("PUT", f"{API}/rooms/{q(his)}/state/m.room.member/{q(guests[0])}?{delayed}.delay=100", {"membership": "invite"}, f)[0],
           hs.req("PUT", f"/_matrix/client/unstable/{delayed}/rooms/{q(his)}/delayed_event/m.room.member/d1",
                  {"delay_ms": 100, "state_key": guests[0], "content": {"membership": "invite"}}, f)[0]]
    check(got == [429, 429], f"after five invitations there is none with a delay either ({got})")
    st, r = hs.req("PUT", f"/_matrix/client/unstable/{delayed}/rooms/{q(his)}/delayed_event/m.room.topic/d2",
                   {"delay_ms": 100, "state_key": "", "content": {"topic": "later"}}, f)
    check(st == 200, f"another state event is scheduled ({st}, {r})")

    _, g, _ = users["grace"]
    got = [hs.req("POST", f"{API}/knock/{q(room)}", {}, g)[0] for _ in range(3)] + [hs.req("POST", f"{API}/join/{q(room)}", {}, g)[0]]
    check(got == [403, 403, 429, 429], f"Grace knocks twice, and then neither knocks nor joins ({got})")

    _, g, hers = users["grace"]
    presence, profile = f"{API}/presence/{q(users['grace'][0])}/status", f"{API}/profile/{q(users['grace'][0])}"
    got = [hs.req("PUT", presence, {"presence": state}, g)[0] for state in ("online", "unavailable", "online", "unavailable", "online")]
    check(got == [200] * 4 + [429], f"she sets her presence four times, and no fifth ({got})")
    fields = [("PUT", "displayname", {"displayname": "Grace"}), ("PUT", "avatar_url", {"avatar_url": "mxc://a/b"}),
              ("PUT", "m.tz", {"m.tz": "Europe/Amsterdam"}), ("DELETE", "m.tz", None), ("DELETE", "displayname", None), ("PUT", "m.tz", {"m.tz": "UTC"})]
    got = [hs.req(method, f"{profile}/{field}", body, g)[0] for method, field, body in fields]
    check(got == [200] * 4 + [429, 429], f"and four fields of her profile ({got})")
    got = [hs.req("GET", path, None, g)[0] for path in (presence, profile, f"{profile}/displayname")] + [send(g, hers)]
    check(got == [200] * 4, f"she can still look at them, and send a message ({got})")


if __name__ == "__main__":
    run_lab(["mock"], run, federation_extra="disabled = true\n")
