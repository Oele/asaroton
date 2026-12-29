#!/usr/bin/env python3
"""OAuth 2.0 sign-in across `asaroton convert-database`: one homeserver moves from PostgreSQL to
SQLite, to MySQL and back, and what clients and browsers had with Lithostroton goes on.

Left open before every move, and looked for after it:
  * a session: its access token, its refresh token, and a refresh whose answer was lost
  * the client's registration, and a browser that is signed in
  * a device that waits for approval, one that was approved but has not asked yet
  * an authorization code that was not exchanged yet
And what had ended stays that way: a replaced refresh token, a revoked session, a used code.

Needs what scripts/convertdbtest.py needs. Takes about a minute.

Usage: scripts/oauthconverttest.py [--keep] [--lose-store]
--lose-store empties lithostroton_store after the first move: the checks on it have to fail.
"""
import hashlib
import os
import shutil
import sys
import tempfile
import time
import urllib.parse

import fedlab
from convertdbtest import ORDER, Storage, convert, query, use
from fedlab import check
from oauthemailtest import authorization_code_sign_in
from oauthtest import REDIRECT, Browser, b64, post_form

DEVICE_GRANT = "urn:ietf:params:oauth:grant-type:device_code"
LOSE_STORE = "--lose-store" in sys.argv
CODE_LIFE = 120


class Scene:
    def __init__(self, hs):
        self.hs = hs
        self.user, self.password_token = hs.register("alice")
        status, self.meta = hs.req("GET", "/_matrix/client/v1/auth_metadata")
        assert status == 200, status
        status, client = hs.req("POST", urllib.parse.urlsplit(self.meta["registration_endpoint"]).path, {
            "client_name": "convert lab", "client_uri": "https://client.example.org/", "application_type": "native",
            "redirect_uris": [REDIRECT], "token_endpoint_auth_method": "none",
            "grant_types": ["authorization_code", "refresh_token", DEVICE_GRANT], "response_types": ["code"]})
        assert status in (200, 201), (status, client)
        self.client = client["client_id"]
        self.browser, self.long = self.sign_in("LONG")
        self.round = 0

    def sign_in(self, device):
        return authorization_code_sign_in(self.hs, self.meta, self.client, self.user, "pwpwpwpw", device,
                                          login_name=self.user)

    def token(self, **form):
        return post_form(self.meta["token_endpoint"], {"client_id": self.client, **form})

    def refresh(self, token):
        return self.token(grant_type="refresh_token", refresh_token=token)

    def device_of(self, access_token):
        status, who = self.hs.req("GET", "/_matrix/client/v3/account/whoami", None, access_token)
        return who.get("device_id") if status == 200 and who.get("user_id") == self.user else status

    def consent(self, device):
        """The signed-in browser asks for `device`: (the page, its URL, the PKCE verifier)."""
        verifier = b64(os.urandom(32))
        status, url, page = self.browser.open(self.meta["authorization_endpoint"] + "?" + urllib.parse.urlencode({
            "response_type": "code", "client_id": self.client, "redirect_uri": REDIRECT, "state": "s",
            "scope": f"urn:matrix:client:api:* urn:matrix:client:device:{device}",
            "code_challenge": b64(hashlib.sha256(verifier.encode()).digest()), "code_challenge_method": "S256"}))
        return page if status == 200 else "", url, verifier

    def code(self, device):
        page, url, verifier = self.consent(device)
        action, fields = Browser.form(page, url, {"action": "allow"})
        _, location, _ = self.browser.open(action, fields)
        code = urllib.parse.parse_qs(urllib.parse.urlsplit(location).query)["code"][0]
        return {"grant_type": "authorization_code", "code": code, "redirect_uri": REDIRECT, "code_verifier": verifier}

    def device_grant(self, device):
        status, grant = post_form(self.meta["device_authorization_endpoint"], {
            "client_id": self.client, "scope": f"urn:matrix:client:api:* urn:matrix:client:device:{device}"})
        assert status == 200, (status, grant)
        return grant

    def approve(self, grant):
        status, url, page = self.browser.open(grant["verification_uri_complete"])
        try:
            action, fields = Browser.form(page, url, {"action": "allow"})
        except AssertionError:
            return False
        return status == 200 and self.browser.open(action, fields)[0] == 200

    def device_token(self, grant):
        return self.token(grant_type=DEVICE_GRANT, device_code=grant["device_code"])

    def before(self):
        n = self.round = self.round + 1
        # A refresh whose answer gets lost: the client still has the old refresh token.
        _, self.lost = self.sign_in(f"LOST{n}")
        status, self.lost_answer = self.refresh(self.lost["refresh_token"])
        assert status == 200, status
        # A refresh that went well: the first refresh token was replaced and is worth nothing.
        _, first = self.sign_in(f"REPLACED{n}")
        status, second = self.refresh(first["refresh_token"])
        assert status == 200 and self.device_of(second["access_token"]) == f"REPLACED{n}"
        assert self.refresh(second["refresh_token"])[0] == 200
        assert self.refresh(first["refresh_token"])[0] == 400
        self.replaced = first["refresh_token"]
        _, self.revoked = self.sign_in(f"REVOKED{n}")
        assert post_form(self.meta["revocation_endpoint"], {"token": self.revoked["access_token"],
                                                            "client_id": self.client})[0] == 200
        assert self.device_of(self.revoked["access_token"]) == 401
        self.waiting, self.approved = self.device_grant(f"WAITING{n}"), self.device_grant(f"APPROVED{n}")
        assert self.approve(self.approved)
        self.used = self.code(f"USED{n}")
        status, self.used_tokens = self.token(**self.used)
        assert status == 200 and self.device_of(self.used_tokens["access_token"]) == f"USED{n}"
        self.fresh, self.fresh_at = self.code(f"FRESH{n}"), time.monotonic()

    def after(self, kind):
        n = self.round
        say = lambda ok, what: check(ok, f"on {kind}: {what}")

        # First what expires soonest.
        status, tokens = self.token(**self.fresh)
        age = time.monotonic() - self.fresh_at
        if status != 200 and age > CODE_LIFE - 5:
            print(f"skip on {kind}: the move took {age:.0f} s, longer than an authorization code lives")
        else:
            say(status == 200 and self.device_of(tokens["access_token"]) == f"FRESH{n}",
                f"a code from before the move is exchanged ({status}, {age:.0f} s old)")
        page, _, _ = self.consent(f"AGAIN{n}")
        say('name="password"' not in page and f"AGAIN{n}" in page,
            "the client is still registered and the browser still signed in: straight to consent")
        status, answer = self.device_token(self.waiting)
        say(status == 400 and answer.get("error") == "authorization_pending",
            f"a device that was waiting still waits ({answer.get('error')})")
        approved = self.approve(self.waiting)
        status, answer = self.token(**self.used)
        say(status == 400 and answer.get("error") == "invalid_grant", f"a code that was used is refused ({status})")
        if age < CODE_LIFE - 5:
            say(self.device_of(self.used_tokens["access_token"]) == 401, "and using it again ends its session")
            page, _, _ = self.consent(f"AFTER{n}")
            say('name="password"' in page, "and the browser that let it in is signed out")

        say(self.device_of(self.long["access_token"]) == "LONG", "the access token from before the move works")
        status, tokens = self.refresh(self.long["refresh_token"])
        say(status == 200 and tokens["access_token"] != self.long["access_token"]
            and self.device_of(tokens["access_token"]) == "LONG", f"its refresh token works, for the same device ({status})")
        if status == 200:
            self.long = tokens
        status, tokens = self.refresh(self.lost["refresh_token"])
        say(status == 200 and tokens["access_token"] == self.lost_answer["access_token"]
            and tokens["refresh_token"] == self.lost_answer["refresh_token"]
            and self.device_of(tokens["access_token"]) == f"LOST{n}",
            f"a refresh whose answer was lost before the move gives the same tokens ({status})")
        status, answer = self.refresh(self.replaced)
        say(status == 400 and answer.get("error") == "invalid_grant", f"a replaced refresh token stays refused ({status})")
        status, answer = self.refresh(self.revoked["refresh_token"])
        say(self.device_of(self.revoked["access_token"]) == 401 and status == 400, "a revoked session stays ended")

        status, tokens = self.device_token(self.approved)
        say(status == 200 and self.device_of(tokens["access_token"]) == f"APPROVED{n}",
            f"a device that was approved before the move gets its tokens ({status}, {tokens.get('error')})")
        time.sleep(self.waiting.get("interval", 1) + 0.5)
        status, tokens = self.device_token(self.waiting)
        say(approved and status == 200 and self.device_of(tokens["access_token"]) == f"WAITING{n}",
            f"and signs in once the browser approves it ({status}, {tokens.get('error')})")

        status, answer = self.hs.req("GET", "/_matrix/client/v3/devices", None, self.password_token)
        devices = {device["device_id"] for device in answer.get("devices", [])}
        say({"LONG", f"LOST{n}", f"REPLACED{n}"} <= devices and f"REVOKED{n}" not in devices,
            "the device list has the OAuth devices, without the revoked one")
        try:
            self.browser, tokens = self.sign_in(f"NEW{n}")
            say(self.device_of(tokens["access_token"]) == f"NEW{n}", "a new sign-in works with the same client ID")
        except AssertionError as error:
            say(False, f"a new sign-in works with the same client ID ({error})")


def main():
    storages, done = [], False
    work = tempfile.mkdtemp(prefix="fedlab-oauth-")
    hs = fedlab.Homeserver(work, [], federation_extra="disabled = true",
                           extra_config="[oauth]\nenabled = true\ndevice_authorization = true")

    def storage(kind):
        storages.append(Storage(kind, work, f"asaroton_fedlab_oauth_{os.getpid()}_{len(storages)}"))
        return storages[-1]

    try:
        current = storage(ORDER[0])
        use(hs, current)
        hs.start()
        scene = Scene(hs)
        for kind in ORDER[1:]:
            following = storage(kind)  # first: a MySQL server takes a while to start
            scene.before()
            hs.stop()
            started = time.monotonic()
            result = convert(hs, current, following)
            check(result.returncode == 0 and "are the same in both databases" in result.stdout,
                  f"{current.kind} to {kind} in {time.monotonic() - started:.0f} s: {result.stdout.strip().splitlines()[-1]}")
            if result.returncode:
                break
            rows = [query(one, "SELECT COUNT(*) FROM lithostroton_store")[0][0] for one in (current, following)]
            check(rows[0] == rows[1] and int(rows[0]) > 5, f"all of Lithostroton's {rows[0]} entries are there ({rows[1]})")
            if LOSE_STORE:
                query(following, "DELETE FROM lithostroton_store")
            current = following
            use(hs, current)
            hs.start()
            scene.after(kind)
            if LOSE_STORE:
                break
        done = True
    finally:
        hs.stop()
        if not done or fedlab.failures or fedlab.KEEP:
            print("kept:", work, *(one.name for one in storages))
        else:
            for one in storages:
                one.drop()
            shutil.rmtree(work, ignore_errors=True)
    print(f"\n{len(fedlab.failures)} FAILED" if fedlab.failures else "\nall passed")
    sys.exit(1 if fedlab.failures else 0)


if __name__ == "__main__":
    main()
