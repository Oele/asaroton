#!/usr/bin/env python3
"""Whoever may not be in a call does not get to the SFU, whatever token they have.

A token for the SFU holds for an hour, and the SFU gives whoever is in a call a new one every few
minutes. So Asaroton looks at who it is each time that a client connects, before the SFU sees it.
With the SFU in the process of one of two servers, for users of both and for all the ways to a
token (MSC4195, its federation API, and the older ones with an OpenID token):

  * they connect with the token they asked for and with the one the SFU gave them since, by the
    header as by the address, also after a restart of the server in the middle of the call;
  * kicked from the room they get 403, on every path that LiveKit's clients use; back in it, they
    may connect; a locked, suspended, shadow-banned or deactivated account gets 403 too;
  * a token that no participant is known for gets 403, one that this server did not sign or that
    ran out 401; whoever is in the SFU without a token of this server is taken out;
  * who connects keeps being known, however long the call is;
  * while the database cannot say who may connect, whoever is in the call may, others get 503 and
    try again.

With an SFU beside the server, that the test plays (scripts/sfulab.py): the same check comes before
the relay; the token goes on in the header alone; whoever is taken out has their tokens revoked,
where the SFU can. No token gets into a log.

Needs what scripts/fedlab.py needs. Takes about a minute.

Usage: scripts/calladmissiontest.py [--keep]     (--keep leaves the work directories and databases)
"""
import time

import sfulab
from fedlab import base, check, failures, run_lab, run_pair, wait_for
from roomadminfedtest import admin
from sfulab import CALL_SLOT, HOUR, LK_KEY, PREFIX, Call, Sfu, claims_of, connect, q, signed, validate, webhook

ADMIN = "/_synapse/admin/v1"
VALIDATE = ("/rtc/validate", "/rtc/v1/validate")
# Every token of this run, for the look at the logs.
tokens = set()


def ok(answer):
    assert answer[0] == 200, answer
    return answer[1]


class Caller:
    """A user of one of the servers in a call on the first, with one way to a token."""

    def __init__(self, name, home, sfu_host, call, way):
        self.name, self.home, self.host, self.call, self.way = name, home, sfu_host, call, way
        self.user, self.auth = home.register(name)
        self.device = ok(home.req("GET", "/_matrix/client/v3/account/whoami", None, self.auth))["device_id"]
        self.join()
        self.first = self.token()
        self.identity = claims_of(self.first)["sub"]
        self.connection = None

    def __str__(self):
        return f"{self.name} ({'this' if self.home is self.host else 'the other'} server, {self.way})"

    def join(self):
        ok(self.home.req("POST", f"/_matrix/client/v3/join/{q(self.call.room)}?server_name={q(self.host.name)}", {}, self.auth))
        assert wait_for(lambda: self.membership(self.host, self.call.token) == "join", 20)

    def membership(self, server, auth):
        return server.req("GET", f"/_matrix/client/v3/rooms/{q(self.call.room)}/state/m.room.member/{q(self.user)}", None, auth)[1].get("membership")

    def token(self):
        if self.way == "MSC4195":
            jwt = ok(self.home.req("POST", f"{PREFIX}/get_token", {"url": self.call.url, "server_name": self.host.name, "room_id": self.call.room,
                                                                  "slot_id": CALL_SLOT, "member_id": self.name}, self.auth))["jwt"]
        else:
            openid = ok(self.home.req("POST", f"/_matrix/client/v3/user/{q(self.user)}/openid/request_token", {}, self.auth))
            if self.way == "/sfu/get":
                body = {"room": self.call.room, "openid_token": openid, "device_id": self.device}
            else:
                body = {"room_id": self.call.room, "slot_id": CALL_SLOT, "openid_token": openid,
                        "member": {"id": self.name, "claimed_user_id": self.user, "claimed_device_id": self.device}}
            jwt = ok(self.host.req("POST", PREFIX + ("/sfu/get" if self.way == "/sfu/get" else "/get_token"), body))["jwt"]
        tokens.add(jwt)
        return jwt

    def connects(self, token, header=False):
        """Opens a connection in place of the last one. Gives the status."""
        status, connection = connect(self.host, token, header=header)
        if connection is not None:
            self.connection, before = connection, self.connection
            if before is not None:
                before.close()
        return status

    def refreshed(self):
        token = self.connection.refreshed()
        tokens.add(token)
        return token

    def answers(self, *more):
        """What each of the tokens gets on each path, by the address and by the header."""
        got = set()
        for token in (self.first, *more):
            for header in (False, True):
                got.add(self.connects(token, header))
                got.update(validate(self.host, token, header=header, path=path) for path in VALIDATE)
        return got


def in_process(hs1, hs2):
    call = Call(hs1, *hs1.register("host"))
    callers = [Caller(name, home, hs1, call, way) for name, home, way in (
        ("ann", hs1, "MSC4195"), ("bob", hs2, "MSC4195"), ("cas", hs1, "OpenID token"), ("dot", hs2, "OpenID token"),
        ("eve", hs1, "/sfu/get"), ("fay", hs2, "/sfu/get"))]
    later = {}
    for caller in callers:
        first = caller.connects(caller.first)
        later[caller] = caller.refreshed()
        check(first == 101 and later[caller] != caller.first, f"{caller} connects, and the SFU gives a new token ({first})")
        again = [caller.connects(later[caller], header) for header in (True, False)] + [validate(hs1, later[caller])]
        check(again == [101, 101, 200], f"and connects again with that one ({again})")
    hs1.stop()
    hs1.start()
    for caller in callers:
        got = [caller.connects(caller.first), caller.connects(later[caller], True), validate(hs1, later[caller])]
        check(got == [101, 101, 200], f"{caller} connects again after a restart of the server ({got})")

    for caller in callers:
        call.request("POST", f"v3/rooms/{q(call.room)}/kick", {"user_id": caller.user})
        got = caller.answers(later[caller])
        check(got == {403}, f"{caller}, kicked, does not get in with any token ({sorted(got)})")
        if caller.home is hs2:
            # Its own server has to know of it before it can join again.
            assert wait_for(lambda c=caller: c.membership(hs2, c.auth) == "leave", 20)
        caller.join()
        got = [caller.connects(caller.token()), caller.connects(later[caller])]
        check(got == [101, 101], f"but does when back in the room ({got})")

    ann, bob, cas, _, eve, fay = callers
    restrictions(hs1, ann, cas, eve)
    unknown_tokens(hs1, call, fay)
    long_calls(hs1, bob)
    without_database(hs1, call, bob, fay)
    no_token_logged(hs1, hs2)


def restrictions(hs, ann, cas, eve):
    _, operator = admin(hs)

    def put(caller, kind, on):
        ok(hs.req("PUT", f"/_matrix/client/v1/admin/{kind}/{q(caller.user)}", {"locked" if kind == "lock" else "suspended": on}, operator))

    def shadow(caller, _, on):
        ok(hs.req("POST" if on else "DELETE", f"{ADMIN}/users/{q(caller.user)}/shadow_ban", None, operator))

    for caller, change, kind, what in ((ann, put, "lock", "locked"), (cas, put, "suspend", "suspended"), (eve, shadow, None, "shadow-banned")):
        change(caller, kind, True)
        got = caller.answers()
        check(got == {403}, f"{caller}, {what}, does not get in ({sorted(got)})")
        change(caller, kind, False)
        got = caller.connects(caller.first)
        check(got == 101, f"but does when that is over ({got})")
    ok(hs.req("POST", f"{ADMIN}/deactivate/{q(eve.user)}", {"erase": False}, operator))
    got = eve.answers()
    check(got == {403}, f"{eve}, deactivated, does not get in ({sorted(got)})")


def unknown_tokens(hs, call, fay):
    now = int(time.time())
    claims = {**claims_of(fay.first), "nbf": now - 10, "exp": now + 600}
    stranger = {**claims, "sub": "stranger"}
    for token, wanted, what in (
        (signed(stranger), 403, "for a participant that it does not know"),
        (signed({**claims, "video": {**claims["video"], "room": "elsewhere"}}), 403, "for a call that it does not know"),
        (signed(claims, "another secret"), 401, "with another key's signature"),
        (signed({**claims, "iss": "another key"}), 401, "of another key"),
        (signed({**claims, "nbf": now - 7200, "exp": now - 3600}), 401, "that ran out"),
        ("not.a.token", 401, "that is none"),
        (None, 401, "that is not there"),
    ):
        got = {connect(hs, token)[0], *(validate(hs, token, path=path) for path in VALIDATE)}
        check(got == {wanted}, f"a token {what} gets {wanted} ({sorted(got)})")
    removed = lambda: [line for line in hs.log_lines("removing SFU participant that connected") if "stranger" in line]
    assert webhook(hs, "participant_joined", call.lk_room, "stranger") == 200
    check(wait_for(removed, 5), "whoever is in the SFU without a token of the server is taken out")
    before = len(hs.log_lines("removing SFU participant that connected"))
    assert webhook(hs, "participant_joined", call.lk_room, fay.identity) == 200
    time.sleep(1)
    check(len(hs.log_lines("removing SFU participant that connected")) == before, "and nobody else")


def issued(hs, caller, change=None):
    where = f"WHERE lk_identity = '{caller.identity}'"
    if change is not None:
        hs.query(f"UPDATE {base('rtc_participants', hs)} SET issued_ts = {change} {where}")
    return int(hs.query(f"SELECT issued_ts FROM rtc_participants {where}")[0][0])


def long_calls(hs, caller):
    now = int(time.time() * 1000)
    young = issued(hs, caller, now - 5 * 24 * HOUR)
    caller.connects(caller.first)
    check(issued(hs, caller) == young, "what is known of a participant for five days stays as it is")
    issued(hs, caller, now - 6 * 24 * HOUR - HOUR)
    got = caller.connects(caller.first)
    check(got == 101 and issued(hs, caller) >= now, f"and is renewed before the week is over for whoever connects ({got})")


def without_database(hs, call, inside, outside):
    """The table that says who may connect is away for a moment."""
    outside.connection.close()
    gone = lambda: [line for line in hs.log_lines("SFU event") if outside.identity in line and "participant_" in line]
    assert wait_for(gone, 90, 0.5)
    here = inside.connects(inside.first)
    table, away = base("rtc_participants", hs), base("rtc_participants_away", hs)
    rename = "RENAME TABLE {} TO {}" if table.startswith("`") else "ALTER TABLE {} RENAME TO {}"
    hs.query(rename.format(table, away))
    try:
        got = {outside.connects(outside.first), *(validate(hs, outside.first, path=path) for path in VALIDATE)}
        check(got == {503}, f"without the database whoever is not in the call is told to try again ({sorted(got)})")
        stays = inside.connection.is_open()
        got = [inside.connects(inside.first), validate(hs, inside.first)]
        check(here == 101 and stays and got == [101, 200], f"whoever is in it stays there, and may connect again ({here} {stays} {got})")
    finally:
        hs.query(rename.format(away, table))
    got = [outside.connects(outside.first), inside.connection.is_open()]
    check(got == [101, True], f"and then everybody may again ({got})")


def no_token_logged(*servers):
    for hs in servers:
        with open(hs.log, errors="replace") as f:
            log = f.read()
        # The signature alone: a part of a token that is in no other.
        found = sum(token.rsplit(".", 1)[1] in log for token in tokens)
        check(found == 0, f"no token is in the log of {hs.name} ({found} of {len(tokens)})")


def beside(hs, peers, sfu):
    call = Call(hs, *hs.register("host"), sfu)
    ann = Caller("ann", hs, hs, call, "MSC4195")
    got = [connect(hs, ann.first, header=header)[0] for header in (False, True)] + [validate(hs, ann.first), validate(hs, ann.first, header=True)]
    check(got == [101, 101, 200, 200], f"the server passes on who may be in the call ({got})")
    assert wait_for(lambda: len(sfu.signalled) == 4, 5)
    # A connection to the SFU is made after the client has its answer, so these can come in any order.
    check(sorted(path for path, _, _ in sfu.signalled) == ["/rtc"] * 2 + ["/rtc/validate"] * 2 and all("sdk=python" in query for _, query, _ in sfu.signalled),
          f"with what the client says of itself ({[(path, query) for path, query, _ in sfu.signalled]})")
    check(all(auth == f"Bearer {ann.first}" and "token" not in query for _, query, auth in sfu.signalled), "and the token in the header alone")

    # An SFU that is away: what goes wrong is logged.
    sfu.down = True
    got = [validate(hs, ann.first), validate(hs, ann.first, header=True)]
    connect(hs, ann.first)
    check(got == [502, 502] and wait_for(lambda: hs.log_lines("SFU validate request failed") and hs.log_lines("could not open the SFU signalling"), 5),
          f"an SFU that does not answer is logged ({got})")
    sfu.down = False

    seen = len(sfu.signalled)
    call.request("POST", f"v3/rooms/{q(call.room)}/kick", {"user_id": ann.user})
    got = ann.answers()
    check(got == {403} and len(sfu.signalled) == seen, f"whoever is kicked does not reach the SFU ({sorted(got)}, {len(sfu.signalled) - seen} requests)")
    check(wait_for(lambda: sfu.removals(call.lk_room, ann.identity), 5), "and is taken out of it")
    revoked = [abs(body.get("revoke_token_ts", 0) - time.time()) < 30 for body in sfu.removals(call.lk_room, ann.identity)]
    check(revoked and all(revoked), f"with the tokens from before ({revoked})")

    # As it goes where clients reach the SFU without the server in between.
    sfu.other_time = True
    before = len(sfu.removals(call.lk_room, ann.identity))
    sfu.put(call.lk_room, ann.identity)
    assert webhook(hs, "participant_joined", call.lk_room, ann.identity) == 200
    check(wait_for(lambda: ann.identity not in sfu.rooms[call.lk_room], 5) and len(sfu.removals(call.lk_room, ann.identity)) == before + 2,
          "an SFU with another time takes a participant out without that")
    sfu.other_time = False
    sfu.put(call.lk_room, "of another service")
    assert webhook(hs, "participant_joined", call.lk_room, "of another service") == 200
    time.sleep(1)
    check(not sfu.removals(call.lk_room, "of another service"), "whom the server does not know may have the token from elsewhere, and stays")
    no_token_logged(hs)


def main():
    sfu = Sfu()
    for run in (lambda: run_pair(in_process, hs1_config=sfulab.in_process()),
                lambda: run_lab([], lambda hs, peers: beside(hs, peers, sfu), extra_config=sfu.behind)):
        try:
            run()
        except SystemExit as end:
            if end.code not in (0, 1):
                raise
    raise SystemExit(1 if failures else 0)


if __name__ == "__main__":
    main()
