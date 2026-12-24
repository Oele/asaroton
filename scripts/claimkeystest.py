#!/usr/bin/env python3
"""Claiming one-time keys from servers of which some are gone (tracker #481).

A client claims a one-time key of every device that it has no session with before it sends an
encrypted message. The other servers were asked one after the other, each until its time limit, so
in a room with a few servers that are gone the first message took minutes, or never went. On a
throwaway server, with three servers that take a connection and say nothing and two that answer:

  * the answer comes when the client's `timeout` is over, with the keys of the users here and on the
    servers that do answer; the others are in `failures`;
  * without a `timeout` that takes ten seconds;
  * when all of them answer, the client does not wait;
  * a server gives keys of its own users only.

Needs what scripts/fedlab.py needs. Takes about twenty seconds.

Usage: scripts/claimkeystest.py
"""
import re
import time

import slowjointest
from fedlab import check, run_lab

API = "/_matrix/client/v3"
KIND = "signed_curve25519"


def key(owner, name):
    return {f"{KIND}:{name}": {"key": name * 43, "signatures": {owner: {"ed25519:DEV": "s" * 86}}}}


def run(hs, peers):
    slowjointest.SILENCE = 60
    dead = [slowjointest.DeadServer() for _ in range(3)]
    good, liar = peers["good"], peers["liar"]
    _, a = hs.register("alice")
    bob, b = hs.register("bob")
    gina, leo = f"@gina:{good.name}", f"@leo:{liar.name}"
    st, r = hs.req("GET", f"{API}/account/whoami", None, b)
    assert st == 200, r
    device = r["device_id"]

    def upload(name):
        st, r = hs.req("POST", f"{API}/keys/upload", {"one_time_keys": key(bob, name)}, b)
        assert st == 200, (st, r)

    def give(keys):
        return lambda handler, _match, _body: handler.answer(200, {"one_time_keys": keys})
    path = re.compile(r"/_matrix/federation/v1/user/keys/claim$")
    good.put_routes.append((path, give({gina: {"DEV": key(gina, "G")}})))
    liar.put_routes.append((path, give({leo: {"DEV": key(leo, "L")}, gina: {"DEV": key(gina, "X")}, bob: {device: key(bob, "X")}})))

    def claim(users, **more):
        started = time.monotonic()
        st, r = hs.req("POST", f"{API}/keys/claim", {"one_time_keys": {user: {device if user == bob else "DEV": KIND} for user in users}, **more}, a)
        assert st == 200, (st, r)
        return r["one_time_keys"], sorted(r.get("failures", {})), time.monotonic() - started
    gone = [f"@dora:{server.name}" for server in dead]
    names = sorted(server.name for server in dead)

    upload("A")
    expected = {bob: {device: key(bob, "A")}, gina: {"DEV": key(gina, "G")}, leo: {"DEV": key(leo, "L")}}
    keys, failures, seconds = claim([bob, *gone, gina, leo], timeout=3000)
    check(seconds < 8, f"with a timeout of 3 s the answer comes after {seconds:.1f} s, with three servers that are gone")
    check(keys.keys() == expected.keys(), f"with the keys of the users here and on the servers that answer ({sorted(keys)})")
    check(keys == expected, f"and nobody's keys come from another server ({keys})")
    check(failures == names, f"the servers that are gone are the failures ({failures})")
    _, failures, seconds = claim(gone)
    check(9 < seconds < 16 and failures == names, f"without a timeout it comes after {seconds:.1f} s ({len(failures)} failures)")
    keys, failures, seconds = claim([gina, leo])
    check(seconds < 5 and sorted(keys) == sorted([gina, leo]) and not failures, f"and after {seconds:.1f} s when all of them answer ({len(keys)} users, {failures})")


if __name__ == "__main__":
    run_lab(["good", "liar"], run, federation_extra='allowed_internal_ranges = ["127.0.0.0/8"]\n')
