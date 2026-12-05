#!/usr/bin/env python3
"""Exercise browser and classic registration against the same disposable homeserver.

Run scripts/oauthregistrationtest.py [--keep] with the requirements of scripts/fedlab.py.
The lab restarts its server for each registration policy and keeps the original accounts.
"""
import json
import subprocess
import tempfile
import urllib.parse
from pathlib import Path

from fedlab import BINARY, check, query, run_lab
from oauthtest import Browser

API = "/_matrix/client/v3"
BRIDGE_TOKEN = "lab-as-registration"
PASSWORD = "é日😀𝄞ñ界"  # six Unicode scalars, including two outside the BMP
SHORT = PASSWORD[:-1]


def classic_register(hs, username, password):
    return hs.req("POST", API + "/register", {
        "username": username, "password": password, "auth": {"type": "m.login.dummy"},
    })


def login(hs, username, password):
    return hs.req("POST", API + "/login", {
        "type": "m.login.password", "identifier": {"type": "m.id.user", "user": username},
        "password": password,
    })


def stopped_at_login(issuer, reason):
    status, url, page = Browser().open(issuer + "register")
    check(status == 200 and urllib.parse.urlsplit(url).path == urllib.parse.urlsplit(issuer + "login").path
          and 'name="password"' in page and 'name="password2"' not in page
          and ">Create one</a>" not in page, f"the browser offers sign-in when {reason}")


def browser_register(browser, issuer, username, password, invitation=None):
    status, url, page = browser.open(issuer + "register")
    assert status == 200 and 'name="password2"' in page, "the browser registration form is missing"
    target, fields = Browser.form_with(page, url, 'name="password2"')
    if invitation is not None:
        assert 'name="registration_token"' in page, "the browser registration form is missing its invitation field"
        fields["registration_token"] = invitation
    return browser.open(target, {**fields, "username": username, "password": password, "password2": password})


def issue_invitation(hs):
    result = subprocess.run([BINARY, "-c", Path(hs.work) / "asaroton.toml", "registration-token",
                             "--valid-for-seconds", "3600"], capture_output=True, text=True, timeout=30)
    lines = result.stdout.splitlines()
    assert result.returncode == 0 and len(lines) == 1 and len(lines[0].split()) == 1, "lab invitation issuance failed"
    return lines[0].strip()


def valid(hs, invitation):
    query_string = urllib.parse.urlencode({"token": invitation})
    status, result = hs.req("GET", "/_matrix/client/v1/register/m.login.registration_token/validity?" + query_string)
    assert status == 200 and isinstance(result.get("valid"), bool), "invitation validity check failed"
    return result["valid"]


def use_invitations(hs, issuer):
    web_token, matrix_token = issue_invitation(hs), issue_invitation(hs)
    check(web_token != matrix_token and valid(hs, web_token) and valid(hs, matrix_token),
          "the local operator can issue two distinct, valid invitations")
    status, url, page = browser_register(Browser(), issuer, "webinvite", PASSWORD, web_token)
    check(status == 200 and url.startswith(issuer + "account") and f"@webinvite:{hs.name}" in page,
          "the browser invitation creates the regular account and signs it in")
    check(not valid(hs, web_token) and valid(hs, matrix_token),
          "browser registration consumes only its own invitation")

    body = {"username": "tokenuser", "password": PASSWORD}
    status, challenge = hs.req("POST", API + "/register", body)
    assert status == 401 and challenge.get("session"), "expected a classic registration challenge"
    check(any("m.login.registration_token" in flow["stages"] for flow in challenge.get("flows", [])),
          "classic registration offers the invitation stage")
    body["auth"] = {"type": "m.login.registration_token", "session": challenge["session"], "token": matrix_token}
    status, result = hs.req("POST", API + "/register", body)
    check(status == 200 and result.get("user_id") == f"@tokenuser:{hs.name}" and result.get("access_token"),
          "the separate invitation completes classic registration")
    check(not valid(hs, matrix_token), "classic registration consumes its invitation")


def run(hs, peers):
    status, meta = hs.req("GET", "/_matrix/client/v1/auth_metadata")
    assert status == 200 and meta["issuer"].startswith(hs.url + "/"), "local issuer missing"
    issuer = meta["issuer"]
    stopped_at_login(issuer, "browser registration has its default setting")
    status, result = classic_register(hs, "existing", SHORT)
    assert status == 200 and result.get("user_id"), "default classic registration failed"

    hs.extra_config += "registration = true\n"  # the final table is [oauth]
    hs.stop()
    hs.start(registration="enabled = false")
    stopped_at_login(issuer, "homeserver registration is closed")
    status, result = classic_register(hs, "closed", PASSWORD)
    check(status == 403 and result.get("errcode") == "M_FORBIDDEN", "the classic endpoint reports closed registration")

    hs.stop()
    hs.start(registration="enabled = true\nrequire_token = true")
    use_invitations(hs, issuer)

    hs.stop()
    hs.start(registration="enabled = true\nminimum_password_length = 6")
    status, result = login(hs, "existing", SHORT)
    assert status == 200 and result.get("user_id") == f"@existing:{hs.name}", "existing login after policy change failed"
    existing_token = result["access_token"]

    def change_existing(password):
        body = {"new_password": password, "logout_devices": False}
        status, response = hs.req("POST", API + "/account/password", body, existing_token)
        if status != 401:
            return status, response
        body["auth"] = {"type": "m.login.password", "session": response["session"], "password": SHORT,
                        "identifier": {"type": "m.id.user", "user": "existing"}}
        return hs.req("POST", API + "/account/password", body, existing_token)

    status, result = change_existing("界日")
    check(status == 400 and result.get("errcode") == "M_WEAK_PASSWORD", "a password change enforces the current minimum")
    status, result = login(hs, "existing", SHORT)
    check(status == 200 and result.get("access_token"), "the previous password still signs in after the rejected change")
    status, _ = change_existing(PASSWORD)
    check(status == 200, "the owner can change the password to one meeting the minimum")
    status, result = login(hs, "existing", PASSWORD)
    check(status == 200 and result.get("access_token"), "the changed password signs the account in")

    browser = Browser()
    status, _, page = browser_register(browser, issuer, "webreg", SHORT)
    check(status == 400 and 'name="password2"' in page and "at least 6 characters" in page,
          "the browser asks for six characters when five multibyte scalars are submitted")
    status, _, page = browser_register(browser, issuer, "bridge_member", PASSWORD)
    check(status == 400 and 'name="password2"' in page,
          "the browser asks for another username when the appservice owns the namespace")
    status, result = hs.req("GET", API + "/register/available?username=bridge_member")
    check(status == 400 and result.get("errcode") == "M_EXCLUSIVE",
          "classic availability marks the unassigned bridge member name as reserved")
    status, result = hs.req("POST", API + "/register",
                            {"type": "m.login.application_service", "username": "bridge_member"}, BRIDGE_TOKEN)
    check(status == 200 and result.get("user_id") == f"@bridge_member:{hs.name}",
          "the registered bridge can provision a passwordless member in its namespace")
    status, url, page = browser_register(browser, issuer, "webreg", PASSWORD)
    user = f"@webreg:{hs.name}"
    check(status == 200 and url.startswith(issuer + "account") and user in page,
          "a six-scalar password creates the account and opens its account page")
    status, result = login(hs, user, PASSWORD)
    assert status == 200 and result.get("access_token"), "classic sign-in for the browser-created account failed"
    status, who = hs.req("GET", API + "/account/whoami", None, result["access_token"])
    check(status == 200 and who.get("user_id") == user, "classic sign-in identifies the browser-created user")
    check(query("SELECT NOT is_admin AND NOT is_guest AND appservice_id IS NULL "
                "FROM users WHERE user_id = '@webreg:sender.test'") == [["t"]],
          "browser registration creates a regular account")

    status, result = classic_register(hs, "matrixreg", SHORT)
    check(status == 400 and result.get("errcode") == "M_WEAK_PASSWORD",
          "classic registration reports the same minimum for a five-scalar password")
    status, result = classic_register(hs, "matrixreg", PASSWORD)
    check(status == 200 and result.get("user_id") == f"@matrixreg:{hs.name}",
          "classic registration accepts a six-scalar password")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="asaroton-registration-appservice-") as directory:
        # A local namespace registration, with no network service attached.
        (Path(directory) / "bridge.yaml").write_text(f"""id: registration-bridge
url: null
as_token: {BRIDGE_TOKEN}
hs_token: lab-hs-registration
sender_localpart: bridgebot
namespaces:
  users:
    - exclusive: true
      regex: '^@bridge_.*:sender[.]test$'
  aliases: []
  rooms: []
""")
        config = f"[appservices]\nregistration_dir = {json.dumps(directory)}\n[oauth]\nenabled = true\n"
        run_lab(["mock"], run, extra_config=config)
