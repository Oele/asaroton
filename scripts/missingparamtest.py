#!/usr/bin/env python3
"""A query parameter that is missing and one with a wrong value are two errors (tracker #446).

The specification has M_MISSING_PARAM for the first and M_INVALID_PARAM for the second; both came
back as M_INVALID_PARAM. `GET /_matrix/federation/v1/openid/userinfo` without its token is a 401,
as for every other request without a token.

Needs what scripts/fedlab.py needs. Runs on every storage (ASAROTON_LAB_BACKEND).

Usage: scripts/missingparamtest.py
"""
import json
import urllib.error
import urllib.request
from urllib.parse import quote

from fedlab import check, run_lab

MISSING, INVALID = (400, "M_MISSING_PARAM"), (400, "M_INVALID_PARAM")


def run(hs, _peers):
    alice, token = hs.register("alice")
    status, answer = hs.req("POST", "/_matrix/client/v3/createRoom", {}, token)
    assert status == 200, (status, answer)
    room = f"/_matrix/client/v3/rooms/{quote(answer['room_id'], safe='')}"
    _, sync = hs.req("GET", "/_matrix/client/v3/sync?timeout=0", None, token)
    since = quote(sync["next_batch"], safe="")

    def client(path, expected, what):
        status, answer = hs.req("GET", path, None, token)
        check((status, answer.get("errcode")) == expected, f"{what}: {expected} ({status} {answer})")
    print("-- client API")
    client(f"{room}/messages", (200, None), "/messages without a direction, which this server fills in")
    client(f"{room}/messages?dir=x", INVALID, "/messages in a direction that does not exist")
    client(f"{room}/messages?dir=b", (200, None), "/messages with a good one")
    client(f"/_matrix/client/v3/keys/changes?from={since}", MISSING, "/keys/changes without `to`")
    client(f"/_matrix/client/v3/keys/changes?from={since}&to={since}", (200, None), "/keys/changes with both")
    client("/_matrix/client/v1/mutual_rooms", MISSING, "/mutual_rooms with nobody")
    client("/_matrix/client/v1/mutual_rooms?user_id=nobody", INVALID, "/mutual_rooms with something that is no user ID")

    print("-- openid/userinfo")
    status, openid = hs.req("POST", f"/_matrix/client/v3/user/{quote(alice)}/openid/request_token", {}, token)
    assert status == 200, (status, openid)

    def userinfo(query):
        request = urllib.request.Request(f"{hs.fed}/_matrix/federation/v1/openid/userinfo{query}")
        try:
            with urllib.request.urlopen(request, timeout=10) as r:
                return r.status, json.load(r)
        except urllib.error.HTTPError as e:
            return e.code, json.load(e)["errcode"]
    check(userinfo("") == (401, "M_MISSING_TOKEN"), f"without a token: 401 ({userinfo('')})")
    check(userinfo("?token=a") == (401, "M_MISSING_TOKEN"), "with another parameter only: the same")
    check(userinfo("?access_token=unknown") == (401, "M_UNKNOWN_TOKEN"), "an unknown token: 401 too")
    good = userinfo(f"?access_token={quote(openid['access_token'])}")
    check(good == (200, {"sub": alice}), f"Alice's token is hers ({good})")


if __name__ == "__main__":
    run_lab([], run)
