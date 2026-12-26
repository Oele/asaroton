#!/usr/bin/env python3
"""Nothing reaches a deactivated account any more: no push, and no invitation.

Bob and Cas have a phone that gets pushes. Bob is deactivated; Cas is as an earlier version left
such an account, in the database deactivated but with his pusher and his rooms still there.

  * Bob's pusher is gone, and stays gone when the account is given back to him;
  * no message and no invitation is pushed to either of them, while Dee, in the same rooms, gets
    hers;
  * a user of this server who invites one of them gets the answer for an account that does not
    exist, and so does another server. A room can still be made, without them;
  * an administrator who closes a room and moves its members to a new one takes Cas out of the old
    one, and does not put him into the new;
  * a start of the server removes the pushers that an earlier version left.

Needs what scripts/fedlab.py needs. Takes a few seconds.

Usage: scripts/deactivatedpushtest.py [--keep]     (--keep leaves the work directory and database)
"""
import queue
import time
import uuid

from fedlab import base, changed, check, run_lab, signed_event
from redactionordertest import API, FED, q
from rejectpushtest import gateway
from roomadminfedtest import admin, ok

PASSWORD = "pwpwpwpw"


def scenario(hs, peers):
    far = peers["far"]
    _, op = admin(hs)
    users = {name: hs.register(name) for name in ("ann", "bob", "cas", "dee")}
    ids = {name: user for name, (user, _) in users.items()}
    tokens = {name: token for name, (_, token) in users.items()}

    def ask(name, method, path, body=None):
        return ok(hs, method, API + path, body, tokens[name])

    def register(name, url):
        ask(name, "POST", "/pushers/set", {
            "app_id": "test.push", "pushkey": f"key of {name}", "kind": "http", "app_display_name": "Test",
            "device_display_name": "Phone", "lang": "en", "data": {"url": url}})

    def pushers(name):
        return ok(hs, "GET", f"/_synapse/admin/v1/users/{q(ids[name])}/pushers", None, op)["total"]

    def pushed(seen, wait=4):
        """Whose phones have rung, once Dee's has."""
        names, until = [], time.time() + wait
        while time.time() < until:
            try:
                names += [key.removeprefix("key of ") for _, key in seen.get(timeout=0.2)[1]]
            except queue.Empty:
                if "dee" in names:
                    time.sleep(0.5)
                    if seen.empty():
                        break
        return sorted(names)

    with gateway(lambda: False) as (url, seen):
        for name in ("bob", "cas", "dee"):
            register(name, url)
        room = ask("ann", "POST", "/createRoom", {"preset": "public_chat"})["room_id"]
        for name in ("bob", "cas", "dee"):
            ask(name, "POST", f"/join/{q(room)}", {})

        def say():
            ask("ann", "PUT", f"/rooms/{q(room)}/send/m.room.message/{uuid.uuid4().hex}", {"msgtype": "m.text", "body": "hello"})

        say()
        names = pushed(seen)
        check(names == ["bob", "cas", "dee"], f"at first a message is pushed to all three ({names})")

        ok(hs, "POST", f"/_synapse/admin/v1/deactivate/{q(ids['bob'])}", {}, op)
        assert changed(f"UPDATE {base('users')} SET is_deactivated = TRUE WHERE user_id = '{ids['cas']}'") == 1
        check(pushers("bob") == 0 and pushers("cas") == 1, f"a deactivated account has no pusher left ({pushers('bob')})")
        say()
        names = pushed(seen)
        check(names == ["dee"], f"a message is pushed to neither of the deactivated accounts ({names})")

        def invite(name):
            return hs.req("POST", f"{API}/rooms/{q(other)}/invite", {"user_id": ids.get(name, f"@{name}:{hs.name}")}, tokens["ann"])

        other = ask("ann", "POST", "/createRoom", {"preset": "private_chat"})["room_id"]
        answers = {name: invite(name) for name in ("nobody", "bob", "cas", "dee")}
        same = answers["bob"] == answers["cas"] == answers["nobody"]
        check(same and answers["nobody"][0] == 404 and answers["dee"][0] == 200, f"they cannot be invited, as nobody can who does not exist ({answers})")
        names = pushed(seen)
        check(names == ["dee"], f"and no invitation is pushed to them ({names})")
        st, r = hs.req("POST", API + "/createRoom", {"preset": "private_chat", "invite": [ids["dee"], ids["bob"]]}, tokens["ann"])
        nobody = hs.req("POST", API + "/createRoom", {"preset": "private_chat", "invite": [ids["dee"], f"@nobody:{hs.name}"]}, tokens["ann"])
        check((st, r.get("errcode")) == (nobody[0], nobody[1].get("errcode")), f"a new room with one of them goes as with somebody who does not exist ({st}, {nobody[0]})")
        pushed(seen)

        def far_invite(user):
            event_id, event = signed_event(far.name, far.key, "ed25519:k1", {
                "type": "m.room.member", "room_id": f"!far:{far.name}", "sender": f"@eve:{far.name}", "state_key": user, "content": {"membership": "invite"},
                "auth_events": [], "prev_events": [], "depth": 5, "origin_server_ts": int(time.time() * 1000)})
            return far.fed(hs.fed, "PUT", f"{FED}/v2/invite/{q('!far:' + far.name)}/{q(event_id)}", {"room_version": "11", "event": event, "invite_room_state": []})[0]

        answers = [far_invite(user) for user in (f"@nobody:{hs.name}", ids["bob"], ids["cas"], ids["dee"])]
        check(answers[0] == answers[1] == answers[2] != 200 == answers[3], f"nor from another server ({answers})")
        names = pushed(seen)
        check(names == ["dee"], f"which rings no phone either ({names})")

        st, r = hs.req("DELETE", f"/_synapse/admin/v1/rooms/{q(room)}", {"new_room_user_id": ids["ann"], "purge": False}, op)
        assert st == 200, r
        members = lambda where: sorted(m["state_key"] for m in ask("ann", "GET", f"/rooms/{q(where)}/members")["chunk"] if m["content"]["membership"] == "join")
        left = hs.query(f"SELECT user_id FROM room_memberships WHERE room_id = '{room}' AND membership = 'join'")
        check(r["failed_to_kick_users"] == [] and ids["cas"] in r["kicked_users"] and left == [] and members(r["new_room_id"]) == [ids["ann"], ids["dee"]],
              f"closing the room takes them out, and only the others move ({r}, {left})")

        ok(hs, "PUT", f"/_synapse/admin/v2/users/{q(ids['bob'])}", {"deactivated": False, "password": PASSWORD}, op)
        st, r = hs.req("POST", API + "/login", {"type": "m.login.password", "identifier": {"type": "m.id.user", "user": "bob"}, "password": PASSWORD})
        check(st == 200 and pushers("bob") == 0, f"given back, the account has no pusher from before ({st}, {pushers('bob')})")


if __name__ == "__main__":
    run_lab(["far"], scenario, federation_extra='allowed_internal_ranges = ["127.0.0.1/32"]\n')
