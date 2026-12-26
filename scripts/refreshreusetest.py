#!/usr/bin/env python3
"""A refresh token that comes back after it was replaced ends its OAuth session: two have it who
should not both have it (RFC 9700, section 4.14). Not so within half a minute, when two parts of
one app may have refreshed at once, and not when the answer to a refresh was lost. On the storage
of ASAROTON_LAB_BACKEND (postgres, sqlite or mysql). Takes about a minute and a half.

Needs what scripts/fedlab.py needs.

Usage: scripts/refreshreusetest.py [--keep]
"""
import time

import fedlab
from fedlab import check, query, run_lab
from oauthconverttest import Scene

GRACE = 30


def run(hs, _peers):
    scene = Scene(hs)

    def devices():
        _, answer = hs.req("GET", "/_matrix/client/v3/devices", None, scene.password_token)
        return {device["device_id"] for device in answer["devices"]}

    def refused(token):
        status, answer = scene.refresh(token)
        return status == 400 and answer.get("error") == "invalid_grant"

    def replaced(device):
        """A session that was refreshed twice: its first refresh token, and its newest pair."""
        _, first = scene.sign_in(device)
        status, second = scene.refresh(first["refresh_token"])
        assert status == 200, second
        status, third = scene.refresh(second["refresh_token"])
        assert status == 200 and scene.device_of(third["access_token"]) == device, third
        return first["refresh_token"], third

    # Nothing is known of what was exchanged just before a start: that has to be past.
    time.sleep(GRACE + 1)
    old, newest = replaced("STOLEN")
    check(refused(old) and scene.device_of(newest["access_token"]) == "STOLEN",
          "a refresh token that was just replaced is refused, and the session goes on")
    _, lost = scene.sign_in("LOST")
    _, answer = scene.refresh(lost["refresh_token"])
    old_before, newest_before = replaced("BEFORE")
    status, classic = hs.req("POST", "/_matrix/client/v3/login", {
        "type": "m.login.password", "identifier": {"type": "m.id.user", "user": scene.user},
        "password": "pwpwpwpw", "device_id": "CLASSIC", "refresh_token": True})
    assert status == 200, classic
    status, renewed = hs.req("POST", "/_matrix/client/v3/refresh", {"refresh_token": classic["refresh_token"]})
    assert status == 200 and scene.device_of(renewed["access_token"]) == "CLASSIC", renewed

    # As an earlier version made them: nothing tells of what session such a token was.
    unknown = "tsr_" + "a" * 40
    _, early = scene.sign_in("EARLY")
    query(f"UPDATE refresh_tokens SET token='{unknown}' WHERE token='{early['refresh_token']}'")
    status, early = scene.refresh(unknown)
    check(status == 200 and scene.device_of(early["access_token"]) == "EARLY",
          f"a refresh token of an earlier version is exchanged ({status})")
    status, later = scene.refresh(early["refresh_token"])
    check(status == 200 and scene.device_of(later["access_token"]) == "EARLY", f"and what it gave as well ({status})")

    time.sleep(GRACE + 1)
    status, again = scene.refresh(lost["refresh_token"])
    check(status == 200 and again["refresh_token"] == answer["refresh_token"]
          and scene.device_of(again["access_token"]) == "LOST",
          f"when its answer was lost, a refresh gives the same tokens later ({status})")
    check(refused(unknown) and scene.device_of(later["access_token"]) == "EARLY",
          "the token of an earlier version is refused, and its session goes on")
    status, _ = hs.req("POST", "/_matrix/client/v3/refresh", {"refresh_token": classic["refresh_token"]})
    check(status == 401 and scene.device_of(renewed["access_token"]) == "CLASSIC",
          f"so it is outside OAuth, for a token that was replaced ({status})")
    check(scene.device_of(newest["access_token"]) == "STOLEN", "the session is there until the old token comes back")
    check(refused(old), "it is refused")
    status = scene.device_of(newest["access_token"])
    check(status == 401 and refused(newest["refresh_token"]), f"and the session has ended, with its newest tokens ({status})")
    left = devices()
    check("STOLEN" not in left and {"LONG", "LOST", "BEFORE", "CLASSIC", "EARLY"} <= left,
          f"its device is gone, the others are there ({sorted(left)})")
    check(refused(early["refresh_token"]) and scene.device_of(later["access_token"]) == 401,
          "so it is for a session that an earlier version began, once it was refreshed")

    hs.stop()
    hs.start()
    check(refused(old_before) and scene.device_of(newest_before["access_token"]) == "BEFORE",
          "just after a start such a token is refused, no more")
    time.sleep(GRACE + 1)
    check(refused(old_before) and scene.device_of(newest_before["access_token"]) == 401, "later it ends the session")


if __name__ == "__main__":
    run_lab([], run, federation_extra="\n[oauth]\nenabled = true\ndevice_authorization = true\n")
