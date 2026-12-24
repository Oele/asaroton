#!/usr/bin/env python3
"""Guests are only in rooms that allow them (`m.room.guest_access`, tracker #476).

A guest may join a room only while its state says `can_join`, and has to leave when that ends.
Only a guest's own server knows that the user is one, so it has to see to this in every room,
its own and others'. On a throwaway server that allows guests, with a mock server that is in
its rooms and has rooms itself:

  * a guest can join a room that says `can_join`, and not one that says `forbidden` or nothing
    (403 M_GUEST_ACCESS_FORBIDDEN), also when invited, and then the invitation stays;
  * other users can join all of these;
  * a guest who registers chooses no more than the name of the device;
  * a guest cannot make a room (403 M_GUEST_ACCESS_FORBIDDEN), whatever its guest access would be;
  * guests leave when a room stops allowing them: by a change here, by the redaction of the
    event that allowed them, and by a change that comes from another server. The other servers
    in the room are told; members who are not guests stay;
  * the same for joining a room on another server. When that server says beforehand that guests
    may not join, it gets no join; when it does not say, the join that it accepted is withdrawn,
    and an invitation with it. Only for a guest is it asked;
  * a guest whose leave the room's policy server refused leaves at a later attempt;
  * a guest that a stopped server had not removed yet leaves when it starts again;
  * a guest who registers with their access token keeps the account as an ordinary user
    (#487): in the same rooms, on the same device, with a password, and no longer put out with
    the guests. Not without the name, for another guest or user, or twice.

Needs what scripts/fedlab.py needs. Runs on every storage (ASAROTON_LAB_BACKEND). Takes about
ten seconds.

Usage: scripts/guestaccesstest.py [--keep]     (--keep leaves the work directory and database)
"""
import re
import threading
import time
import uuid
from urllib.parse import quote, unquote

from fedlab import check, query, run_lab, set_current_state, signed_event, wait_for
from slowjointest import Room, serve_joins

API, FED = "/_matrix/client/v3", "/_matrix/federation"
GUESTS_ALLOWED = "enabled = true\nallow_guests = true"
ACCESS = "m.room.guest_access"
REFUSED = (403, "M_GUEST_ACCESS_FORBIDDEN")
# How long to wait for something that has to happen, and for something that must not.
SOON, QUIET = 10, 1


def q(text):
    return quote(text, safe="")


def scenario(hs, peers):
    remote = peers["remote"]
    alice, a = hs.register("alice")
    bob, b = hs.register("bob")

    def guest():
        st, r = hs.req("POST", f"{API}/register?kind=guest", {})
        assert st == 200, r
        return r["user_id"], r["access_token"]

    # A guest gets a name and a device of the server's choice, whatever the request says.
    st, r = hs.req("POST", f"{API}/register?kind=guest", {
        "username": "chosen", "device_id": "CHOSEN", "inhibit_login": True, "refresh_token": True, "initial_device_display_name": "Kiosk"})
    st2, devices = hs.req("GET", f"{API}/devices", None, r.get("access_token"))
    shown = [(d["device_id"], d.get("display_name")) for d in devices.get("devices", [])]
    check(st == 200 and "chosen" not in r["user_id"] and shown == [(r.get("device_id"), "Kiosk")] and r["device_id"] != "CHOSEN" and "refresh_token" not in r,
          f"a guest chooses no more than the name of the device ({st}, {st2}, {shown}, {sorted(r)})")

    def room(access="can_join", **more):
        """A public room of Alice's; `access` None for an event without a value."""
        content = {"guest_access": access} if access else {}
        st, r = hs.req("POST", f"{API}/createRoom", {"preset": "public_chat", "room_version": "11", **more, "initial_state": [
            {"type": ACCESS, "state_key": "", "content": content}]}, a)
        assert st == 200, r
        return r["room_id"]

    def outcome(answer):
        st, r = answer
        return st if st == 200 else (st, r.get("errcode"))

    def join(room_id, token, via=None):
        return outcome(hs.req("POST", f"{API}/join/{q(room_id)}" + (f"?server_name={q(via)}" if via else ""), {}, token))

    def membership(room_id, user):
        rows = query(f"SELECT membership FROM room_memberships WHERE room_id = '{room_id}' AND user_id = '{user}'")
        return rows[0][0] if rows else None

    def leaves(room_id, user):
        return wait_for(lambda: membership(room_id, user) == "leave", SOON)

    def set_access(room_id, access):
        st, r = hs.req("PUT", f"{API}/rooms/{q(room_id)}/state/{ACCESS}/", {"guest_access": access}, a)
        assert st == 200, r
        return r["event_id"]

    def invitations(token):
        st, r = hs.req("GET", f"{API}/sync", None, token)
        assert st == 200, r
        return set(r["rooms"].get("invite", {}))

    print("-- joining a room here")
    gast, g = guest()
    for access in ("can_join", "forbidden", None):
        room_id = room(access)
        got = join(room_id, g)
        expected = 200 if access == "can_join" else REFUSED
        check(got == expected, f"guest_access {access}: a guest's join is answered with {got}")
        got = join(room_id, b)
        check(got == 200, f"and another user's with {got}")
    shut = room("forbidden", preset="private_chat", invite=[gast])
    got = join(shut, g)
    check(got == REFUSED and shut in invitations(g), f"nor can a guest accept an invitation ({got}), which stays")

    print("-- making a room")
    allowing = [{"type": ACCESS, "state_key": "", "content": {"guest_access": "can_join"}}]
    for body in ({"preset": "public_chat"}, {"preset": "private_chat"}, {"preset": "public_chat", "initial_state": allowing}):
        st, r = hs.req("POST", f"{API}/createRoom", body, g)
        after = ""
        if st == 200:
            time.sleep(QUIET)
            after = f", and then: {membership(r['room_id'], gast)}"
        what = body["preset"] + (" and guests allowed" if "initial_state" in body else "")
        check(outcome((st, r)) == REFUSED, f"a guest cannot make a room, with {what}: {outcome((st, r))}{after}")

    print("-- becoming an ordinary user")
    gast2, g2 = guest()
    home = room()
    assert join(home, g2) == 200
    name = lambda user: user[1:].split(":")[0]

    def upgrade(username, token, **more):
        body = {"password": "a guest no more 1", "guest_access_token": token, **more}
        if username:
            body["username"] = username
        st, r = hs.req("POST", f"{API}/register", body)
        if st == 401 and "session" in r:
            body["auth"] = {"type": "m.login.dummy", "session": r["session"]}
            st, r = hs.req("POST", f"{API}/register", body)
        return st, r, body

    for what, username, token, expected in (
            ("without the name", None, g2, (400, "M_MISSING_PARAM")),
            ("with the token of another guest", name(gast2), g, (403, "M_FORBIDDEN")),
            ("with the token of an ordinary user", name(gast2), a, (403, "M_FORBIDDEN")),
            ("with a token that is not one", name(gast2), "nonsense", (403, "M_FORBIDDEN")),
            ("to the account of an ordinary user", name(alice), g2, (403, "M_FORBIDDEN")),
            ("to Alice's with her own token", name(alice), a, (403, "M_FORBIDDEN")),
            ("to a new name", "newname", g2, (403, "M_FORBIDDEN"))):
        got = outcome(upgrade(username, token)[:2])
        check(got == expected, f"a guest does not become a user {what} ({got})")
    whoami = lambda token: hs.req("GET", f"{API}/account/whoami", None, token)[1]
    check(whoami(g2).get("is_guest") is True, "and is still a guest then")
    st, r, body = upgrade(name(gast2), g2, device_id="LAPTOP")
    check(st == 200 and r.get("user_id") == gast2 and r.get("device_id") == "LAPTOP", f"with the name and token of the guest it is done ({st}, {r.get('user_id')}, {r.get('device_id')}, {r.get('error', '')})")
    again = hs.req("POST", f"{API}/register", body)
    check(again == (st, r), f"the last request again gets the same answer ({again[0]})")
    both = [whoami(token).get("is_guest", False) for token in (g2, r.get("access_token"))]
    check(both == [False, False], f"neither the old device nor the new one is a guest's now ({both})")
    st, r = hs.req("POST", f"{API}/login", {"type": "m.login.password", "identifier": {"type": "m.id.user", "user": gast2}, "password": body["password"]})
    check(st == 200, f"the password works ({st})")
    got = outcome(upgrade(name(gast2), g2)[:2])
    check(got == (403, "M_FORBIDDEN"), f"it cannot be done twice ({got})")
    st, r = hs.req("POST", f"{API}/createRoom", {"preset": "private_chat"}, g2)
    check(st == 200, f"the user can make a room now ({st})")
    gast3, g3 = guest()
    assert join(home, g3) == 200
    set_access(home, "forbidden")
    check(leaves(home, gast3) and membership(home, gast2) == "join", f"and stays in a room that puts out its guests ({membership(home, gast3)}, {membership(home, gast2)})")

    print("-- a room here that stops allowing guests")
    open_room = room()
    st, r = hs.req("GET", f"{API}/rooms/{q(open_room)}/state/m.room.power_levels/", None, a)
    mod = remote.join(hs.fed, open_room, "mod")
    r["users"][mod] = 50
    st, r = hs.req("PUT", f"{API}/rooms/{q(open_room)}/state/m.room.power_levels/", r, a)
    assert st == 200, r
    assert [join(open_room, token) for token in (g, b)] == [200, 200]
    set_access(open_room, "can_join")
    time.sleep(QUIET)
    check(membership(open_room, gast) == "join", "an event that still allows guests removes nobody")
    set_access(open_room, "forbidden")
    check(leaves(open_room, gast), f"the guest leaves when they are forbidden ({membership(open_room, gast)})")
    check(membership(open_room, bob) == "join", "and Bob, who is not a guest, does not")

    def told():
        with remote.lock:
            pdus = [pdu for txn in remote.received for pdu in txn["body"]["pdus"]]
        return [pdu["sender"] for pdu in pdus if pdu["room_id"] == open_room and pdu["type"] == "m.room.member"
                and pdu["state_key"] == gast and pdu["content"]["membership"] == "leave"]
    check(wait_for(told, SOON) and told() == [gast], f"the other server in the room is told of the leave ({told()})")

    allowing = set_access(open_room, "can_join")
    check(join(open_room, g) == 200, "the guest can join again when that is taken back")
    st, r = hs.req("PUT", f"{API}/rooms/{q(open_room)}/redact/{q(allowing)}/{uuid.uuid4().hex}", {}, a)
    assert st == 200, r
    check(leaves(open_room, gast), f"and leaves when the event that allowed it is redacted ({membership(open_room, gast)})")

    set_access(open_room, "can_join")
    assert join(open_room, g) == 200
    st, state = hs.req("GET", f"{API}/rooms/{q(open_room)}/state", None, a)
    assert st == 200, state
    current = {(e["type"], e["state_key"]): e["event_id"] for e in state}
    _, change = signed_event(remote.name, remote.key, "ed25519:k1", {
        "type": ACCESS, "room_id": open_room, "sender": mod, "state_key": "", "content": {"guest_access": "forbidden"},
        "prev_events": [row[0] for row in query(f"SELECT event_id FROM forward_extremities WHERE room_id = '{open_room}'")],
        "auth_events": [current[key] for key in (("m.room.create", ""), ("m.room.power_levels", ""), ("m.room.member", mod))],
        "depth": 100, "origin_server_ts": int(time.time() * 1000)})
    st, r = remote.fed(hs.fed, "PUT", f"{FED}/v1/send/{uuid.uuid4().hex}", {"origin": remote.name, "origin_server_ts": int(time.time() * 1000), "pdus": [change]})
    assert st == 200 and not any("error" in result for result in r["pdus"].values()), (st, r)
    check(leaves(open_room, gast), f"and when another server forbids guests ({membership(open_room, gast)})")
    check(membership(open_room, bob) == "join", "Bob is still there")

    print("-- a policy server that does not let the guest go at once")
    is_leave = lambda event: event["type"] == "m.room.member" and event["content"]["membership"] == "leave"
    refusing, answer = threading.Event(), remote.policy_answer

    def choose(handler, event):
        remote.policy_mode = "refuse" if refusing.is_set() and is_leave(event) else "sign"
        answer(handler, event)
    remote.policy_answer = choose
    watched = room()
    remote.join(hs.fed, watched, "guard")
    st, r = hs.req("PUT", f"{API}/rooms/{q(watched)}/state/m.room.policy/", remote.policy_content(), a)
    assert st == 200, r
    assert join(watched, g) == 200
    set_access(watched, "forbidden")
    check(leaves(watched, gast), f"with a policy server that signs, the guest leaves ({membership(watched, gast)})")
    set_access(watched, "can_join")
    assert join(watched, g) == 200

    def leaves_asked():
        return sum(map(is_leave, remote.policy_asked(seen)))
    seen = len(remote.policy_asked())
    refusing.set()
    set_access(watched, "forbidden")
    wait_for(leaves_asked, SOON)
    time.sleep(QUIET)
    check(leaves_asked() == 1 and membership(watched, gast) == "join", f"a leave that it refuses does not happen ({leaves_asked()} asked, {membership(watched, gast)})")
    refusing.clear()
    gone = wait_for(lambda: membership(watched, gast) == "leave", 5 + SOON)
    check(gone, f"and is tried again without anything happening in the room ({leaves_asked()} asked, {membership(watched, gast)})")

    print("-- a room on another server")
    rooms, asked, left = {}, [], []

    def remote_room(name, access=None, tells=True):
        made = Room(remote, name)
        if access:
            made.add(ACCESS, {"guest_access": access}, [*made.auth, made.member])
        made.tells, made.allows = tells, access == "can_join"
        rooms[made.id] = made
        return made.id

    def hierarchy(handler, match):
        room_id = unquote(match[1])
        asked.append(room_id)
        if not rooms[room_id].tells:
            return handler.answer(404, {"errcode": "M_NOT_FOUND", "error": "no"})
        handler.answer(200, {"room": {"room_id": room_id, "num_joined_members": 1, "guest_can_join": rooms[room_id].allows, "world_readable": False,
                                      "join_rule": "public", "children_state": []}, "children": [], "inaccessible_children": []})

    def make_leave(handler, match):
        room_id, user = unquote(match[1]), unquote(match[2])
        made = rooms[room_id]
        handler.answer(200, {"room_version": "11", "event": {
            "type": "m.room.member", "room_id": room_id, "sender": user, "state_key": user, "content": {"membership": "leave"},
            "auth_events": made.auth, "prev_events": [made.last], "depth": 50, "origin_server_ts": int(time.time() * 1000)}})

    def send_leave(handler, _match, body):
        left.append((body["room_id"], body["sender"]))
        handler.answer(200, {})

    joins, _, _ = serve_joins(remote, rooms)
    remote.routes.append((re.compile(FED + r"/v1/hierarchy/([^/?]+)"), hierarchy))
    remote.routes.append((re.compile(FED + r"/v1/make_leave/([^/]+)/([^/?]+)"), make_leave))
    remote.put_routes.append((re.compile(FED + r"/v2/send_leave/([^/]+)/"), send_leave))

    def invite(room_id):
        made = rooms[room_id]
        event_id, event = signed_event(remote.name, remote.key, "ed25519:k1", {
            "type": "m.room.member", "room_id": room_id, "sender": made.owner, "state_key": gast, "content": {"membership": "invite"},
            "auth_events": [*made.auth, made.member], "prev_events": [made.last], "depth": 40, "origin_server_ts": int(time.time() * 1000)})
        st, r = remote.fed(hs.fed, "PUT", f"{FED}/v2/invite/{q(room_id)}/{q(event_id)}", {
            "room_version": "11", "event": event, "invite_room_state": [made.state[0]]})
        assert st == 200, (st, r)

    for name, access in (("yes", "can_join"), ("no", "forbidden"), ("nothing", None)):
        room_id = remote_room(name, access)
        got, allowed = join(room_id, g, remote.name), access == "can_join"
        check(got == (200 if allowed else REFUSED), f"guest_access {access}: a guest's join is answered with {got}")
        check(joins.count((room_id, gast)) == allowed, f"and that server got {joins.count((room_id, gast))} joins")
        before = asked.count(room_id)
        got = join(room_id, b, remote.name)
        check(got == 200 and asked.count(room_id) == before, f"another user's join is answered with {got}, without asking about guests")
    # Bob brought this server into the room: now the state here counts.
    got = join(room_id, g, remote.name)
    check(got == REFUSED, f"a guest is refused by the state here as well ({got})")

    silent = remote_room("silent", "forbidden", tells=False)
    got = join(silent, g, remote.name)
    check(got == REFUSED, f"a server that does not tell beforehand: the join is answered with {got}")
    check((silent, gast) in left, "and withdrawn over there")
    check(membership(silent, gast) != "join", f"it is not kept here ({membership(silent, gast)})")
    for tells in (True, False):
        room_id = remote_room(f"invited{tells}", "forbidden", tells)
        invite(room_id)
        assert room_id in invitations(g)
        got = join(room_id, g, remote.name)
        stays = room_id in invitations(g)
        check(got == REFUSED and stays == tells, f"with an invitation: {got}, and the invitation {'stays' if stays else 'is gone with the join'}")

    print("-- a server that stopped before it removed a guest")
    late = room("forbidden")
    st, r = hs.req("GET", f"{API}/rooms/{q(late)}/state", None, a)
    forbidding = next(e["event_id"] for e in r if e["type"] == ACCESS)
    set_access(late, "can_join")
    assert [join(late, token) for token in (g, b)] == [200, 200]
    hs.stop()
    set_current_state(late, ACCESS, "", forbidding)
    hs.start(registration=GUESTS_ALLOWED)
    check(leaves(late, gast), f"the guest leaves after the start ({membership(late, gast)})")
    check(membership(late, bob) == "join", "and Bob stays")


if __name__ == "__main__":
    run_lab(["remote"], scenario, registration=GUESTS_ALLOWED)
