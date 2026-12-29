#!/usr/bin/env python3
"""How long a browser stays signed in on the OAuth pages (`[oauth]`): as long as the apps that it knows
of.

Alice signs in on the page and lets an app in. Another app signs in with her password at the API, and
is signed out: by itself, from another session of hers or by an administrator. The page asks for her
password then, and so it does when the app that it let in signs out. Any app that is still signed in
stays so. An app that came and went while no page was open changes nothing for a browser whose own app
is still signed in.

Her dehydrated device (MSC3814) does not count: a client replaces it by itself. One that somebody has
signed in with counts as any other. For an account with many devices a page reads them all at once.

Needs what scripts/fedlab.py needs. Takes about a minute.

Usage: scripts/oauthbrowsertest.py [--keep]
"""
import os
import urllib.parse

from fedlab import base, check, query, run_lab
from oauthtest import post_form
from oauthversiontest import API, Alice

# The statements are counted in the log.
os.environ["RUST_LOG"] = "info,sqlx::query=debug"
DEHYDRATED = "/_matrix/client/unstable/org.matrix.msc3814.v1/dehydrated_device"
MANY = 30


class Browsing(Alice):
    def request(self, method, path, body, token):
        status, answer = self.hs.req(method, path, body, token)
        if status == 401 and "session" in answer:
            auth = {"type": "m.login.password", "session": answer["session"], "password": self.password,
                    "identifier": {"type": "m.id.user", "user": self.user}}
            status, answer = self.hs.req(method, path, {**(body or {}), "auth": auth}, token)
        assert status == 200, (method, path, status, answer)

    def still(self, browser):
        """Whether the browser lets an app in without a sign-in, and whether it opens the account page. It
        knows her devices after that."""
        return self.signed_in(browser), self.account_page(browser)

    def leave(self, device, token):
        """A client of hers leaves a dehydrated device, in place of the one that is there."""
        self.request("PUT", DEHYDRATED, {
            "device_id": device, "device_data": {"algorithm": "x"},
            "device_keys": {"user_id": self.user, "device_id": device, "algorithms": ["m.olm.v1.curve25519-aes-sha2"],
                            "keys": {f"ed25519:{device}": "e" * 43}, "signatures": {}}}, token)


def another_app(alice, admin):
    user = urllib.parse.quote(alice.user, safe="")
    ways = {
        "POST /logout": lambda device, token: alice.request("POST", API + "/logout", {}, token),
        "DELETE /devices/{id}": lambda device, _: alice.request("DELETE", f"{API}/devices/{device}", {}, alice.password_token),
        "POST /delete_devices": lambda device, _: alice.request("POST", API + "/delete_devices", {"devices": [device]}, alice.password_token),
        "the administration API": lambda device, _: alice.request(
            "DELETE", f"/_synapse/admin/v2/users/{user}/devices/{device}", None, admin),
        "the administration API, for more at once": lambda device, _: alice.request(
            "POST", f"/_synapse/admin/v2/users/{user}/delete_devices", {"devices": [device]}, admin),
    }
    for n, (way, sign_out) in enumerate(ways.items()):
        browser, app = alice.sign_in(f"APP{n}")
        token = alice.login(f"OTHER{n}")
        before = alice.still(browser)
        sign_out(f"OTHER{n}", token)
        after = alice.still(browser)
        check(before == (True, True) and after == (False, False),
              f"an app that signed in with the password is signed out by {way}: the page asks for the password ({before}, {after})")
        check(alice.device_of(token) == 401 and alice.device_of(app["access_token"]) == f"APP{n}",
              "and the app that the page let in is still signed in")

    browser, app = alice.sign_in("BESIDE")
    token = alice.login("UNSEEN")
    alice.request("POST", API + "/logout", {}, token)
    after = alice.still(browser)
    check(after == (True, True) and alice.device_of(app["access_token"]) == "BESIDE",
          f"an app came and went while no page was open: the browser stays signed in with its own app ({after})")


def its_own_app(alice):
    ways = {
        "signs out": lambda token: alice.request("POST", API + "/logout", {}, token),
        "revokes its token": lambda token: post_form(alice.meta["revocation_endpoint"], {"token": token, "client_id": alice.client}),
    }
    for n, (way, sign_out) in enumerate(ways.items()):
        browser, app = alice.sign_in(f"OWN{n}")
        sign_out(app["access_token"])
        after = alice.still(browser)
        check(alice.device_of(app["access_token"]) == 401 and after == (False, False),
              f"the app that the page let in {way}: the page asks for the password ({after})")


def dehydrated(alice):
    browser, app = alice.sign_in("CLIENT")
    alice.leave("WAITS1", app["access_token"])
    before = alice.still(browser)
    alice.leave("WAITS2", app["access_token"])
    check(alice.has_device("WAITS2") and not alice.has_device("WAITS1"), "a client puts a dehydrated device in the place of another")
    after = alice.still(browser)
    check(before == after == (True, True), f"the browser beside it stays signed in ({before}, {after})")

    token = alice.login("WAITS2")
    before = alice.still(browser)
    alice.request("POST", API + "/logout", {}, token)
    after = alice.still(browser)
    check(before == (True, True) and after == (False, False),
          f"somebody signed in with the ID of that device and signs out: the page asks for the password ({before}, {after})")


def many_devices(alice):
    browser, _ = alice.sign_in("COUNTS")

    def statements():
        begin = len(alice.hs.log_lines("rows_returned="))
        assert alice.still(browser) == (True, True)
        return [line for line in alice.hs.log_lines("rows_returned=")[begin:] if "devices" in line]

    few = len(statements())
    for n in range(MANY):
        alice.login(f"MANY{n}")
    # The browser takes note of the new ones first.
    alice.still(browser)
    many = len(statements())
    check(0 < many == few, f"with {MANY} devices more a page takes no more statements on them ({few}, {many})")


def run(hs, peers):
    boss, admin = hs.register("boss")
    query(f"UPDATE {base('users')} SET is_admin = TRUE WHERE user_id = '{boss}'")
    alice = Browsing(hs, admin)
    another_app(alice, admin)
    its_own_app(alice)
    dehydrated(alice)
    many_devices(alice)


if __name__ == "__main__":
    run_lab(["mock"], run, federation_extra="\n[oauth]\nenabled = true\n")
