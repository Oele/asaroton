#!/usr/bin/env python3
"""Limits on what one asks for a call: tokens (MSC4195, over the client and the federation API and
with an OpenID token) and leaves that are handed to the server; and on a delayed event.

A slot ID may have 255 bytes, as MSC4143 has it, and a member ID or device ID 512. A longer one gets
400, also when the token is another server's to give, which is then not asked. A room can have a
hundred slots open besides its call; one more gets 429 with how long to wait, while the call, the
slots that are open and other rooms go on.

With the limits as they are by default a user can get a hundred tokens at once, and so can a server
for its users. With low ones: what a user asks for tokens and for handing over leaves is counted
together, for all their devices, and leaves the next user alone; another server has a limit for
all of its users; so has an address from which OpenID tokens are shown. An account that an
administrator freed is not limited. Another server's 429 reaches the client with its wait.

A delayed event (MSC4140) that is too large to be sent is refused when it is scheduled.

Needs what scripts/fedlab.py needs. Takes about a minute.

Usage: scripts/calllimitstest.py [--keep]     (--keep leaves the work directory and database)
"""
import re
import time
import urllib.error
import urllib.parse
import urllib.request

from fedlab import base, changed, check, run_lab
from roomadminfedtest import admin
from sfulab import CALL_SLOT, HOUR, PREFIX, Call, Sfu, q

GET_TOKEN = re.compile(r"/_matrix/federation/.+/rtc/livekit/get_token$")
LIMITED = (429, "M_LIMIT_EXCEEDED")


def code(answer):
    status, body = answer
    return status, body.get("errcode")


def waits(answer, at_most_ms):
    """Whether it is a 429 that says how long to wait."""
    return code(answer) == LIMITED and 0 < answer[1].get("retry_after_ms", 0) <= at_most_ms


class Asker:
    def __init__(self, hs, call, user, token):
        self.hs, self.call, self.user, self.token = hs, call, user, token

    def ask(self, member="m", slot=CALL_SLOT, endpoint="get_token", **more):
        body = {"url": self.call.url, "room_id": self.call.room, "slot_id": slot, "member_id": member, **more}
        return self.hs.req("POST", f"{PREFIX}/{endpoint}", body, self.token)

    def hand_over(self, member="m", slot=CALL_SLOT):
        return self.ask(member, slot, "delegate_delayed_leave", delay_id="nope")


def of_server(peer, hs, call, user, member="m", slot=CALL_SLOT):
    body = {"url": call.url, "user_id": user, "room_id": call.room, "slot_id": slot, "member_id": member}
    return peer.fed(hs.fed, "POST", "/_matrix/federation/v1/rtc/livekit/get_token", body)


def shows(hs, call, user, openid_token, endpoint="get_token", device="DEV", member="m", slot=CALL_SLOT):
    """A request of an older client, with an OpenID token."""
    if endpoint == "sfu/get":
        return hs.req("POST", f"{PREFIX}/{endpoint}", {"room": call.room, "openid_token": openid_token, "device_id": device})
    who = {"id": member, "claimed_user_id": user, "claimed_device_id": device}
    return hs.req("POST", f"{PREFIX}/{endpoint}", {"room_id": call.room, "slot_id": slot, "openid_token": openid_token, "member": who, "delay_id": "nope"}
                  if endpoint == "delegate_delayed_leave" else {"room_id": call.room, "slot_id": slot, "openid_token": openid_token, "member": who})


def lengths(hs, peer, call, alice, openid_token, carol):
    refused = (400, "M_INVALID_PARAM")
    slot, member = "s" * 255, "é" * 256
    check(code(alice.ask(member, slot)) == (200, None), "a slot ID of 255 bytes and a member ID of 512 are fine")
    check(code(of_server(peer, hs, call, carol, member, slot)) == (200, None), "also from another server")
    check(code(alice.ask(slot=slot + "s")) == refused, "a longer slot ID is refused")
    check(code(alice.ask(member + "m")) == refused, "so is a longer member ID")
    check(code(alice.hand_over(member + "m")) == refused and code(alice.hand_over(slot=slot + "s")) == refused, "also to hand over a leave")
    check(code(of_server(peer, hs, call, carol, member + "m")) == refused, "also from another server")
    check(code(of_server(peer, hs, call, carol, slot=slot + "s")) == refused, "in either ID")
    for endpoint, more in (("sfu/get", {"device": member + "d"}), ("get_token", {"member": member + "m"}), ("get_token", {"device": member + "d"}),
                           ("get_token", {"slot": slot + "s"}), ("delegate_delayed_leave", {"member": member + "m"})):
        answer = shows(hs, call, alice.user, openid_token, endpoint, **more)
        check(code(answer) == refused, f"and with an OpenID token ({endpoint}, {next(iter(more))}: {code(answer)})")
    check(code(shows(hs, call, alice.user, openid_token, "sfu/get", device=member)) == (200, None), "where 512 bytes are fine too")
    asked = []
    peer.put_routes.append((GET_TOKEN, lambda h, m, body: (asked.append(body), h.answer(200, {"jwt": "theirs"}))))
    there = {"server_name": peer.name, "url": "wss://sfu.example"}
    check(code(alice.ask(member + "m", **there)) == refused and code(alice.ask(slot=slot + "s", **there)) == refused and not asked,
          "another server is not asked about an ID that is too long")
    check(alice.ask(member, slot, **there) == (200, {"jwt": "theirs"}) and len(asked) == 1, "but it is about one that is not")


def slots(hs, peer, sfu, call, alice, carol):
    # `lengths` opened the first.
    opened = [code(alice.ask(slot=f"game#{n}")) for n in range(99)]
    check(opened == [(200, None)] * 99, "a room can have a hundred slots open besides its call")
    rooms = len(sfu.rooms)
    one_more = alice.ask(slot="game#99")
    check(waits(one_more, HOUR), f"one more has to wait ({one_more})")
    check(waits(of_server(peer, hs, call, carol, slot="game#100"), HOUR), "also for another server")
    check(len(sfu.rooms) == rooms, "the SFU has no room for it")
    check(code(alice.ask("other", slot="game#5")) == (200, None), "a slot that is open goes on")
    check(code(alice.ask()) == (200, None) and code(alice.ask(slot="m.call#ROOM")) == (200, None), "so does the room's call")
    check(code(of_server(peer, hs, call, carol)) == (200, None), "for another server as well")
    elsewhere = Asker(hs, Call(hs, alice.user, alice.token, sfu), alice.user, alice.token)
    check(code(elsewhere.ask(slot="game#99")) == (200, None), "and another room")
    changed(f"UPDATE {base('rtc_participants')} SET issued_ts = {int(time.time() * 1000) - HOUR - 60_000} WHERE lk_room <> '{call.lk_room}'")
    check(code(alice.ask(slot="game#99")) == (200, None), "when their tokens are no longer valid there is room again")


def delayed(alice, room):
    def schedule(event_type, content, key=None, txn="t"):
        path = f"unstable/org.matrix.msc4140/rooms/{q(room)}/delayed_event/{q(event_type)}/{txn}"
        return alice.hs.req("PUT", "/_matrix/client/" + path, {"delay_ms": HOUR, "content": content, **({} if key is None else {"state_key": key})}, alice.token)
    pending = lambda: len(alice.hs.req("GET", "/_matrix/client/unstable/org.matrix.msc4140/delayed_events", None, alice.token)[1]["delayed_events"])
    too_large = (413, "M_TOO_LARGE")
    check(code(schedule("a.b", {"body": "x" * 60_000})) == too_large, "a delayed event with a content that is too large is refused at once")
    check(code(schedule("a.b", {"body": "x" * 60_000}, "key")) == too_large, "also a state event")
    check(code(schedule("a.b", {}, "k" * 256)) == too_large and code(schedule("t" * 256, {})) == too_large, "also for its state key or type")
    check(pending() == 0, "nothing of it is scheduled")
    check(code(schedule("t" * 255, {"body": "x" * 59_000}, "k" * 255)) == (200, None) and pending() == 1, "one that can be sent is")


def rates(hs, peer, call, users, remote, openid_token, admin_token):
    alice, alices, bob = users
    hs.stop()
    hs.start(rate_limits="enabled = true")
    many = [code(alice.ask(f"at once {n}")) for n in range(100)] + [code(of_server(peer, hs, call, remote[0], f"at once {n}")) for n in range(100)]
    check(many == [(200, None)] * 200, "by default a user and a server can get a hundred tokens at once")

    hs.stop()
    hs.start(rate_limits="enabled = true\n[rate_limiting.calls]\nper_second = 0.02\nburst = 4\n[rate_limiting.calls_per_origin]\nper_second = 0.02\nburst = 6")
    got = [code(alice.ask()), code(alice.ask()), code(alice.hand_over()), code(alice.hand_over())]
    check(got == [(200, None)] * 2 + [(400, "M_INVALID_PARAM")] * 2, f"a user can ask four times ({got})")
    check(waits(alice.ask(), 50_000) and waits(alice.hand_over(), 50_000), "and has to wait then, for either")
    check(waits(alices.ask(), 50_000), "also with another device")
    request = urllib.request.Request(hs.url + PREFIX + "/get_token", data=b"{}", method="POST", headers={"Authorization": "Bearer " + alice.token})
    try:
        urllib.request.urlopen(request, timeout=30)
        header = None
    except urllib.error.HTTPError as e:
        header = e.headers.get("Retry-After")
    check(header is not None and 0 < int(header) <= 50, f"the wait is in the header too ({header})")
    check(code(bob.ask()) == (200, None), "another user need not wait")
    freed = f"/_synapse/admin/v1/users/{q(alice.user)}/override_ratelimit"
    st, r = hs.req("POST", freed, {}, admin_token)
    assert st == 200, r
    check([code(alice.ask()) for _ in range(6)] == [(200, None)] * 6, "nor does an account that an administrator freed")
    st, r = hs.req("DELETE", freed, None, admin_token)
    assert st == 200, r

    carol, dave, erin = remote
    check([code(of_server(peer, hs, call, carol)) for _ in range(4)] == [(200, None)] * 4 and waits(of_server(peer, hs, call, carol), 50_000), "a user of another server can ask four times")
    check([code(of_server(peer, hs, call, dave)) for _ in range(2)] == [(200, None)] * 2, "the next one of that server as well")
    check(waits(of_server(peer, hs, call, erin), 50_000), "until the server has asked six times")
    check(code(bob.ask()) == (200, None), "which this server's users do not notice")

    shown = [code(shows(hs, call, alice.user, {**openid_token, "access_token": f"nobody's {n}"})) for n in range(6)]
    check(shown == [(403, "M_FORBIDDEN")] * 6, f"an address can show six OpenID tokens ({shown})")
    check(all(waits(shows(hs, call, alice.user, openid_token, endpoint), 50_000) for endpoint in ("get_token", "sfu/get", "delegate_delayed_leave")),
          "and has to wait then, for all that takes one")

    peer.put_routes.insert(0, (GET_TOKEN, lambda h, m, body: h.answer(429, {"errcode": "M_LIMIT_EXCEEDED", "error": "x", "retry_after_ms": 1234})))
    answer = bob.ask(server_name=peer.name, url="wss://sfu.example")
    check(code(answer) == LIMITED and answer[1].get("retry_after_ms") == 1234, f"a client hears how long another server lets it wait ({answer})")


def run(hs, peers, sfu):
    peer = peers["peer"]
    admin_token = admin(hs)[1]
    alice_id, token = hs.register("alice")
    call = Call(hs, alice_id, token, sfu)
    st, r = hs.req("POST", "/_matrix/client/v3/login", {"type": "m.login.password", "identifier": {"type": "m.id.user", "user": "alice"}, "password": "pwpwpwpw"})
    assert st == 200, r
    bob_id, bob_token = hs.register("bob")
    st, _ = hs.req("POST", f"/_matrix/client/v3/join/{q(call.room)}", {}, bob_token)
    assert st == 200
    alice, alices, bob = Asker(hs, call, alice_id, token), Asker(hs, call, alice_id, r["access_token"]), Asker(hs, call, bob_id, bob_token)
    remote = [peer.join(hs.fed, call.room, name) for name in ("carol", "dave", "erin")]
    st, openid_token = hs.req("POST", f"/_matrix/client/v3/user/{q(alice_id)}/openid/request_token", {}, token)
    assert st == 200, openid_token

    lengths(hs, peer, call, alice, openid_token, remote[0])
    slots(hs, peer, sfu, call, alice, remote[0])
    delayed(alice, call.room)
    rates(hs, peer, call, (alice, alices, bob), remote, openid_token, admin_token)


if __name__ == "__main__":
    sfu = Sfu()
    run_lab(["peer"], lambda hs, peers: run(hs, peers, sfu), extra_config=sfu.config)
