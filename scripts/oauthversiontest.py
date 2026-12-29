#!/usr/bin/env python3
"""A sign-in on the OAuth pages (`[oauth]`) holds for as long as the account has the credentials it
was made with, on a server without `[email]`.

Alice's browser is signed in and has a consent page open, and it approved an app and a device that
did not come for their tokens yet. Then her password changes (over the API with and without signing
out the other devices, on the account page of another browser, by an administrator) or she signs out
of every device. After each: the browser is back at the login page, what it approved is refused, and
the consent page that was open approves nothing. An app that was signed in stays so when nothing
signed it out, and the browser in which the password was changed stays signed in too.

Then both come at once: a code is exchanged, or the old password is given to the login page, while
the password changes or every device is signed out. Whichever is first, nothing of it is left. And
two browsers change the password at the same moment: only that of the password that holds goes on.

Needs what scripts/fedlab.py needs. Takes about a minute.

Usage: scripts/oauthversiontest.py [--keep]
"""
import time
import urllib.parse
from concurrent.futures import ThreadPoolExecutor

from fedlab import base, check, query, run_lab
from oauthconverttest import Scene
from oauthemailtest import authorization_code_sign_in, submit
from oauthtest import Browser

API = "/_matrix/client/v3"


class Alice(Scene):
    """Her browser and app, as in the lab they are from, with a password that changes."""

    def __init__(self, hs, admin):
        self.password, self.admin, self.passwords = "pwpwpwpw", admin, 0
        super().__init__(hs)

    def sign_in(self, device):
        return authorization_code_sign_in(self.hs, self.meta, self.client, self.user, self.password, device,
                                          login_name=self.user)

    def login(self, device):
        """A session of the API with her password: its access token."""
        status, answer = self.hs.req("POST", API + "/login", {
            "type": "m.login.password", "identifier": {"type": "m.id.user", "user": self.user},
            "password": self.password, "device_id": device})
        assert status == 200, (status, answer)
        return answer["access_token"]

    def has_password(self, password):
        status, answer = self.hs.req("POST", API + "/login", {
            "type": "m.login.password", "identifier": {"type": "m.id.user", "user": self.user},
            "password": password, "device_id": "WHICH"})
        assert status in (200, 403), (status, answer)
        return status == 200

    def next_password(self):
        self.passwords += 1
        return f"password number {self.passwords}"

    def over_the_api(self, token, sign_out):
        """Two requests, as the first only asks for the old password."""
        new = self.next_password()
        body = {"new_password": new, "logout_devices": sign_out}
        status, asked = self.hs.req("POST", API + "/account/password", body, token)
        assert status == 401, (status, asked)
        body["auth"] = {"type": "m.login.password", "session": asked["session"], "password": self.password,
                        "identifier": {"type": "m.id.user", "user": self.user}}
        status, answer = self.hs.req("POST", API + "/account/password", body, token)
        assert status == 200, (status, answer)
        self.password = new

    def password_form(self, browser, new):
        """The filled in form of the account page for a new password."""
        status, url, text = browser.open(self.meta["issuer"] + "account/password")
        action, fields = Browser.form_with(text, url, 'name="new2"')
        return action, {**fields, "current": self.password, "new": new, "new2": new}

    def on_the_page(self, browser):
        new = self.next_password()
        status, _, text = browser.open(*self.password_form(browser, new))
        assert status == 200 and "Your password is changed" in text, (status, text[:400])
        self.password = new

    def by_an_administrator(self):
        new = self.next_password()
        status, answer = self.hs.req("POST", "/_synapse/admin/v1/reset_password/" + urllib.parse.quote(self.user, safe=""),
                                     {"new_password": new, "logout_devices": False}, self.admin)
        assert status == 200, (status, answer)
        self.password = new

    def everywhere(self, token):
        status, answer = self.hs.req("POST", API + "/logout/all", {}, token)
        assert status == 200, (status, answer)

    def signed_in(self, browser):
        """Whether the browser can still approve an app: it gets the consent page for it."""
        self.browser = browser
        page, _, _ = self.consent("ASKED")
        return "ASKED" in page and 'name="password"' not in page

    def account_page(self, browser):
        """Whether the account page opens without a sign-in."""
        status, _, page = browser.open(self.meta["account_management_uri"])
        assert status == 200, (status, page[:300])
        return 'name="username"' not in page

    def has_device(self, device):
        return bool(query(f"SELECT device_id FROM devices WHERE device_id = '{device}'"))


def one_after_the_other(alice):
    for n, (how, signs_out) in enumerate([
        ("a new password over the API, no device signed out", False),
        ("a new password over the API, the other devices signed out", True),
        ("a new password on the account page of another browser", False),
        ("a new password from an administrator", False),
        ("a sign-out of every device", True),
    ]):
        say = lambda ok, what: check(ok, f"after {how}: {what}")
        mine, other = alice.login(f"MINE{n}"), Browser()
        browser, app = alice.sign_in(f"APP{n}")
        submit(other, other.open(alice.meta["issuer"] + "account/password"),
               {"username": alice.user, "password": alice.password})
        alice.browser = browser
        code, grant = alice.code(f"CODE{n}"), alice.device_grant(f"DEVICE{n}")
        assert alice.approve(grant), "the signed-in browser approves a device"
        page, url, _ = alice.consent(f"HELD{n}")
        held, fields = Browser.form(page, url, {"action": "allow"})

        if how.startswith("a sign-out"):
            alice.everywhere(mine)
        elif "administrator" in how:
            alice.by_an_administrator()
        elif "page" in how:
            alice.on_the_page(other)
        else:
            alice.over_the_api(mine, signs_out)

        status, location, text = browser.open(held, fields)
        say("code=" not in location and 'name="password"' in text,
            f"the consent page that was open leads to the login page ({status})")
        say(not alice.signed_in(browser), "the browser that was signed in approves no app")
        status, answer = alice.token(**code)
        say(status == 400 and answer.get("error") == "invalid_grant",
            f"a code from before is refused ({status}, {answer.get('error')})")
        status, answer = alice.device_token(grant)
        say(status == 400 and answer.get("error") == "invalid_grant",
            f"and so is a device that was approved before ({status}, {answer.get('error')})")
        say(not alice.has_device(f"CODE{n}") and not alice.has_device(f"DEVICE{n}"), "neither has made a device")
        say(alice.account_page(other) == ("page" in how), "the browser that changed the password, and no other, is signed in")
        status, fresh = alice.refresh(app["refresh_token"])
        if signs_out:
            say(alice.device_of(app["access_token"]) == 401 and status == 400, "the app is signed out")
        else:
            say(alice.device_of(app["access_token"]) == f"APP{n}" and status == 200
                and alice.device_of(fresh["access_token"]) == f"APP{n}", "the app is still signed in, and goes on")
        say(alice.device_of(mine) == (401 if how.startswith("a sign-out") else f"MINE{n}"),
            "the session of the API has gone with a sign-out of every device only")
        again, tokens = alice.sign_in(f"AGAIN{n}")
        say(alice.device_of(tokens["access_token"]) == f"AGAIN{n}" and alice.signed_in(again),
            "a new sign-in works as before")


def both_at_once(alice):
    left, exchanged = [], 0
    for n in range(8):
        mine = alice.login("MINE")
        alice.browser, _ = alice.sign_in("APP")
        code = alice.code(f"RACE{n}")
        ends = (lambda: alice.everywhere(mine)) if n % 2 else (lambda: alice.over_the_api(mine, True))
        with ThreadPoolExecutor(2) as pool:
            # A new password takes some hundred milliseconds, the exchange a few.
            ending = pool.submit(ends)
            time.sleep(0 if n % 2 else 0.05 * n)
            status, tokens = pool.submit(alice.token, **code).result()
            ending.result()
        exchanged += status == 200
        if status == 200 and alice.device_of(tokens["access_token"]) != 401 or alice.has_device(f"RACE{n}"):
            left.append((n, status))
    check(left == [], f"a code that is exchanged during a sign-out of every device leaves no device ({exchanged} of 8 got tokens, {left})")

    left = []
    for n in range(6):
        mine, browser = alice.login("MINE"), Browser()
        page = browser.open(alice.meta["account_management_uri"])
        old = {"username": alice.user, "password": alice.password}
        with ThreadPoolExecutor(2) as pool:
            ending = pool.submit(alice.over_the_api, mine, False)
            time.sleep(0.06 * n)
            pool.submit(submit, browser, page, old).result()
            ending.result()
        if alice.account_page(browser):
            left.append(n)
    check(left == [], f"a browser that signs in with the old password during the change of it is not signed in after it ({left})")

    wrong, changed = [], 0
    for n in range(16):
        browsers, new = [Browser(), Browser()], [alice.next_password(), alice.next_password()]
        for browser in browsers:
            submit(browser, browser.open(alice.meta["issuer"] + "account/password"),
                   {"username": alice.user, "password": alice.password})
        forms = [alice.password_form(*one) for one in zip(browsers, new)]
        with ThreadPoolExecutor(2) as pool:
            first = pool.submit(browsers[0].open, *forms[0])
            time.sleep(0.001 * n)
            pages = [pool.submit(browsers[1].open, *forms[1]).result(), first.result()]
        changed += sum("Your password is changed" in page for _, _, page in pages)
        holds = [alice.has_password(password) for password in new]
        assert sum(holds) == 1, (holds, pages)
        alice.password = new[holds.index(True)]
        signed_in = [alice.account_page(browser) for browser in browsers]
        if any(there and not mine for there, mine in zip(signed_in, holds)):
            wrong.append((n, holds, signed_in))
    check(wrong == [], f"of two browsers that change the password at once, only the one whose password holds stays signed in ({changed} of 32 changed it, {wrong})")


def run(hs, peers):
    boss, admin = hs.register("boss")
    query(f"UPDATE {base('users')} SET is_admin = TRUE WHERE user_id = '{boss}'")
    alice = Alice(hs, admin)
    check(not query(f"SELECT 1 FROM {base('user_threepids')}"), "no account has an address: there is no mail here")
    one_after_the_other(alice)
    both_at_once(alice)


if __name__ == "__main__":
    run_lab(["mock"], run, federation_extra="\n[oauth]\nenabled = true\n")
