#!/usr/bin/env python3
"""A device that is signed out is out of its calls, and the user's other devices stay in theirs.

Alice is in a call with a phone and with a laptop, on a throwaway server with the SFU in its process.
The phone goes in each of the ways there are: it signs out, another device deletes it, everything is
signed out, the password changes, an administrator deletes it, the account is deactivated. Each time

  * the SFU ends the phone's connection, and its token gets it back in no more;
  * its delayed leave is sent at once instead of being kept back, so that the room does not show it
    in the call;
  * an OpenID token that it asked for proves nothing any more, over federation or for a call, also
    not with the name of another device;
  * nothing changes for the laptop, unless that is signed out as well.

Of a participant from before devices were stored it is not known which one it is: it goes with the
first device that is signed out, and may join again with a new token.

With an SFU beside the server, that the test plays (scripts/sfulab.py): signing out does not wait for
one that is away, and is made good when it is back.

Needs what scripts/fedlab.py needs. Takes about a minute.

Usage: scripts/calldevicestest.py [--keep]     (--keep leaves the work directory and database)
"""
import copy
import time

import sfulab
from fedlab import base, changed, check, query, run_lab, wait_for
from roomadminfedtest import admin
from sfulab import CALL_SLOT, PREFIX, Call, Sfu, connect, q, validate

PASSWORD = "pwpwpwpw"
SOON = 5


def ok(answer):
    assert answer[0] == 200, answer
    return answer[1]


class Device:
    """A device of a user, in a call that somebody else has."""

    def __init__(self, call, user, name):
        self.hs, self.user, self.name = call.hs, user, name
        login = {"type": "m.login.password", "identifier": {"type": "m.id.user", "user": user}, "password": PASSWORD}
        session = ok(self.hs.req("POST", "/_matrix/client/v3/login", login))
        self.id, self.auth = session["device_id"], session["access_token"]
        self.call = copy.copy(call)
        self.call.user, self.call.token = user, self.auth
        ok(self.hs.req("POST", f"/_matrix/client/v3/join/{q(call.room)}", {}, self.auth))
        # In the room's list of the call, with a leave that the server keeps for it.
        self.member = self.call.member(name)
        self.token = self.member.token()
        self.openid = ok(self.hs.req("POST", f"/_matrix/client/v3/user/{q(user)}/openid/request_token", {}, self.auth))
        self.connection = None

    def connects(self, token=None):
        status, connection = connect(self.hs, token or self.token)
        self.connection = connection or self.connection
        return status

    def legacy(self, device=None):
        """A token the older way, with this device's OpenID token and the name of any device."""
        who = {"id": "old" + self.name, "claimed_user_id": self.user, "claimed_device_id": device or self.id}
        return self.hs.req("POST", f"{PREFIX}/get_token", {"room_id": self.call.room, "slot_id": CALL_SLOT, "openid_token": self.openid, "member": who})

    def proves(self):
        """Whether its OpenID token does, to another server."""
        return self.hs.req("GET", f"/_matrix/federation/v1/openid/userinfo?access_token={q(self.openid['access_token'])}")[0] == 200


def open_call(hs, sfu=None):
    """A room in which everybody may say that they are in the call."""
    call = Call(hs, *hs.register("host"), sfu)
    call.request("PUT", f"v3/rooms/{q(call.room)}/state/m.room.power_levels", {"users": {call.user: 100}, "events": {sfulab.TYPE: 0}})
    return call


def pair(call, user):
    phone, laptop = Device(call, user, "phone"), Device(call, user, "laptop")
    got = [phone.connects(), laptop.connects()]
    assert got == [101, 101] and phone.proves() and laptop.proves(), got
    return phone, laptop


def listed(observer, device):
    """Whether the room shows this device in the call, for somebody who is still in the room."""
    return ok(observer.hs.req("GET", f"/_matrix/client/v3/rooms/{q(observer.room)}/state/{sfulab.TYPE}/{q(device.member.key)}", None, observer.token)) != {}


def is_out(observer, device, how):
    started = time.time()
    left = wait_for(lambda: not device.connection.is_open(), SOON)
    unlisted = wait_for(lambda: not listed(observer, device), SOON)
    check(left and unlisted, f"{how}: the {device.name} is out of the call, and its leave is sent ({left}, {unlisted}, {time.time() - started:.1f} s)")
    got = [device.connects(), validate(device.hs, device.token)]
    check(got == [403, 403], f"{how}: its token gets it back in no more ({got})")
    got = [device.proves(), device.legacy()[0], device.legacy("another device")[0]]
    check(got == [False, 403, 403], f"{how}: its OpenID token proves nothing ({got})")


def stays(observer, device, how):
    time.sleep(1)
    got = [device.connection.is_open(), listed(observer, device), device.connects(), device.proves(), device.legacy()[0]]
    check(got == [True, True, 101, True, 200], f"{how}: nothing changes for the {device.name} ({got})")


def in_process(hs, peers):
    observer = open_call(hs)
    _, operator = admin(hs)

    def auth(user):
        return {"type": "m.login.password", "identifier": {"type": "m.id.user", "user": user}, "password": PASSWORD}

    ways = {
        "signed out": lambda phone, laptop: hs.req("POST", "/_matrix/client/v3/logout", {}, phone.auth),
        "deleted by the other device": lambda phone, laptop: hs.req("DELETE", f"/_matrix/client/v3/devices/{q(phone.id)}", {"auth": auth(phone.user)}, laptop.auth),
        "deleted by an administrator": lambda phone, laptop: hs.req("DELETE", f"/_synapse/admin/v2/users/{q(phone.user)}/devices/{q(phone.id)}", None, operator),
        "a new password": lambda phone, laptop: hs.req("POST", "/_matrix/client/v3/account/password", {"new_password": "a new one", "logout_devices": True, "auth": auth(phone.user)}, laptop.auth),
        "signed out everywhere": lambda phone, laptop: hs.req("POST", "/_matrix/client/v3/logout/all", {}, laptop.auth),
        "deactivated": lambda phone, laptop: hs.req("POST", f"/_synapse/admin/v1/deactivate/{q(phone.user)}", {"erase": False}, operator),
    }
    for number, (how, go) in enumerate(ways.items()):
        user, _ = hs.register(f"alice{number}")
        phone, laptop = pair(observer, user)
        ok(go(phone, laptop))
        is_out(observer, phone, how)
        if how in ("signed out everywhere", "deactivated"):
            is_out(observer, laptop, how)
        else:
            stays(observer, laptop, how)

    # The older way to a token: the device is the one of the OpenID token, whatever it is called.
    user, _ = hs.register("bob")
    phone, laptop = pair(observer, user)
    old = ok(phone.legacy(laptop.id))["jwt"]
    before = phone.connects(old)
    ok(hs.req("POST", "/_matrix/client/v3/logout", {}, phone.auth))
    got = phone.connects(old)
    check([before, got] == [101, 403], f"a token by way of an OpenID token goes with the device that asked for that ({before}, {got})")

    # As if the device was not stored yet.
    user, _ = hs.register("carol")
    phone, laptop = pair(observer, user)
    other, _ = pair(observer, hs.register("dave")[0])
    if query_has_devices():
        changed(f"UPDATE {base('rtc_participants')} SET device_id = NULL")
    got = [phone.connects(), laptop.connects(), other.connects()]
    check(got == [101] * 3, f"participants from before may connect ({got})")
    ok(hs.req("POST", "/_matrix/client/v3/logout", {}, phone.auth))
    out = wait_for(lambda: not phone.connection.is_open() and not laptop.connection.is_open(), SOON)
    got = [laptop.connects(), laptop.connects(laptop.member.token())]
    check(out and got == [403, 101], f"when a device goes, the user's all go, and those that are there may join again ({out}, {got})")
    check(other.connection.is_open() and other.connects() == 101, "and nobody else's")


def query_has_devices():
    try:
        return bool(query("SELECT count(device_id) FROM rtc_participants"))
    except Exception:
        return False


def beside(hs, peers, sfu):
    observer = open_call(hs, sfu)
    user, _ = hs.register("alice")
    phone, laptop = Device(observer, user, "phone"), Device(observer, user, "laptop")
    for device in (phone, laptop):
        device.member.joins()
    sfu.down = True
    started = time.time()
    ok(hs.req("POST", "/_matrix/client/v3/logout", {}, phone.auth))
    took = time.time() - started
    check(took < 8, f"signing out does not wait for an SFU that is away ({took:.1f} s)")
    sfu.down = False
    there = lambda device: device.member.identity in sfu.rooms[observer.lk_room]
    gone = wait_for(lambda: not there(phone) and not listed(observer, phone), 25, 0.25)
    check(gone, f"when it is back, the phone is taken out and its leave sent ({time.time() - started:.1f} s)")
    check(there(laptop) and listed(observer, laptop), "and the laptop stays")

    # A leave that is due before the worker looks at it.
    short = Device(observer, user, "short")
    short.member.joins()
    short.member.delegate(3000)
    short.member.stays("the leave of a device that is there waits, however short its delay", 5)
    sfu.down = True
    ok(hs.req("POST", "/_matrix/client/v3/logout", {}, short.auth))
    out = wait_for(lambda: not listed(observer, short), 8, 0.25)
    check(out, "that of one that is not goes out, whatever the SFU says")
    sfu.down = False


def main():
    sfu = Sfu()
    for scenario, config in ((in_process, sfulab.in_process()), (lambda hs, peers: beside(hs, peers, sfu), sfu.config)):
        try:
            run_lab([], scenario, extra_config=config)
        except SystemExit as end:
            if end.code:
                raise


if __name__ == "__main__":
    main()
