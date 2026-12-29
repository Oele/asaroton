#!/usr/bin/env python3
"""Verify an address, sign in with it and recover the account through the OAuth pages.

The homeserver writes mail to a private temporary directory. Uses the local PostgreSQL
lab described in scripts/fedlab.py. Run scripts/oauthemailtest.py [--keep].
"""
import hashlib
import json
import os
import re
import tempfile
import time
import urllib.parse
from concurrent.futures import ThreadPoolExecutor
from email import policy
from email.parser import BytesParser
from pathlib import Path

from fedlab import check, run_lab
from oauthtest import Browser, REDIRECT, b64, post_form

API = "/_matrix/client/v3"
ADDRESS = "Alice.Lab@example.org"
TYPED_ADDRESS = "Alice.Lab@EXAMPLE.ORG"
OTHER_CASE = "alice.LAB@example.org"
INITIAL_PASSWORD = "pwpwpwpw"  # fedlab's synthetic account password
NEW_PASSWORD = "Changed-for-the-mail-lab-37"


def require(ok, message):
    check(ok, message)
    if not ok:
        raise AssertionError(message)


def read_code(maildir, already_sent, form_url, subject):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        for path in set(maildir.glob("*.eml")) - already_sent:
            msg = BytesParser(policy=policy.default).parsebytes(path.read_bytes())
            body = msg.get_body(preferencelist=("plain",))
            if body is None:
                continue
            lines = [line.strip() for line in body.get_content().splitlines()]
            codes = [line for line in lines if re.fullmatch(r"[A-Z]{4}(-[A-Z]{4}){3}", line)]
            links = [line for line in lines if line.startswith(("http://", "https://"))]
            if not codes or not links:
                continue  # the writer may still be finishing the file
            require(len(msg["To"].addresses) == 1 and msg["To"].addresses[0].addr_spec == ADDRESS,
                    "the mail recipient preserves the local part and folds the domain")
            check(msg["Subject"].startswith(subject), f"its subject is in the language of the page ({msg['Subject']})")
            require(len(codes) == 1 and links == [form_url],
                    "the message contains a separate code and the local form's plain URL")
            return codes[0]
        time.sleep(0.05)
    raise AssertionError("timed out waiting for the local verification or recovery mail")


def submit(browser, response, fields, action=None):
    status, url, page = response
    assert status == 200, f"unexpected response to browser form request ({status})"
    try:
        if action is None:
            target, hidden = Browser.form_with(page, url, 'name="username"')
        else:
            target, hidden = Browser.form(page, url, {"action": action})
    except AssertionError:
        raise AssertionError("the expected sign-in or account form was missing") from None
    return browser.open(target, {**hidden, **fields})


def authorization_code_sign_in(hs, meta, client, user, password, device, *, login_name=ADDRESS):
    browser = Browser()
    verifier = b64(os.urandom(32))
    state = b64(os.urandom(16))
    params = {
        "response_type": "code", "client_id": client, "redirect_uri": REDIRECT, "state": state,
        "scope": f"urn:matrix:client:api:* urn:matrix:client:device:{device}",
        "code_challenge": b64(hashlib.sha256(verifier.encode()).digest()),
        "code_challenge_method": "S256",
    }
    login = browser.open(meta["authorization_endpoint"] + "?" + urllib.parse.urlencode(params))
    consent = submit(browser, login, {"username": login_name, "password": password})
    require(consent[0] == 200 and device in consent[2], f"sign-in reaches consent for {device}")
    status, location, _ = submit(browser, consent, {}, "allow")
    callback = urllib.parse.urlsplit(location)
    query = urllib.parse.parse_qs(callback.query)
    require(status in (302, 303) and callback._replace(query="").geturl() == REDIRECT
            and query.get("state") == [state] and query.get("iss") == [meta["issuer"]]
            and len(query.get("code", [])) == 1, "consent returns the code to the local client")
    status, tokens = post_form(meta["token_endpoint"], {
        "grant_type": "authorization_code", "code": query["code"][0], "redirect_uri": REDIRECT,
        "code_verifier": verifier, "client_id": client,
    })
    require(status == 200 and tokens.get("access_token") and tokens.get("refresh_token"),
            f"the authorization-code exchange issues both tokens for {device}")
    status, who = hs.req("GET", API + "/account/whoami", None, tokens["access_token"])
    require(status == 200 and who.get("user_id") == user and who.get("device_id") == device,
            f"the homeserver accepts the issued token for {device}")
    return browser, tokens


def wrong_passwords(hs, meta, client, name):
    """What fifteen wrong passwords for `name` are answered, and how long the answers took: over
    the API, first five and then eight at once, and two on the OAuth page."""
    def over_api(_):
        begin = time.monotonic()
        status, data = hs.req("POST", API + "/login", {
            "type": "m.login.password", "password": "not the password",
            "identifier": {"type": "m.id.thirdparty", "medium": "email", "address": name}})
        return (status, data), time.monotonic() - begin

    def on_page(_):
        browser = Browser()
        page = browser.open(meta["authorization_endpoint"] + "?" + urllib.parse.urlencode({
            "response_type": "code", "client_id": client, "redirect_uri": REDIRECT, "state": "s",
            "scope": "urn:matrix:client:api:* urn:matrix:client:device:TRIES",
            "code_challenge": b64(hashlib.sha256(b"x" * 43).digest()), "code_challenge_method": "S256"}))
        begin = time.monotonic()
        status, _, text = submit(browser, page, {"username": name, "password": "not the password"})
        said = re.sub(r"<[^>]*>|\s+", " ", text.replace(name, "NAME"))
        return (status, " ".join(said.split())), time.monotonic() - begin

    answers = []
    for ask, count in ((over_api, 5), (over_api, 8), (on_page, 2)):
        with ThreadPoolExecutor(count) as pool:
            answers += pool.map(ask, range(count))
    return [answer for answer, _ in answers], [seconds for _, seconds in answers]


def run(hs, maildir):
    user, original_access = hs.register("alice")
    status, meta = hs.req("GET", "/_matrix/client/v1/auth_metadata")
    require(status == 200 and meta["issuer"].startswith(hs.url + "/"), "the lab advertises its local OAuth issuer")
    issuer = meta["issuer"]
    email_page, recovery = issuer + "account/email", issuer + "recover"
    status, client = hs.req("POST", urllib.parse.urlsplit(meta["registration_endpoint"]).path, {
        "client_name": "email lab", "client_uri": "https://client.example.org/",
        "application_type": "native", "redirect_uris": [REDIRECT], "token_endpoint_auth_method": "none",
        "grant_types": ["authorization_code", "refresh_token"], "response_types": ["code"],
    })
    require(status in (200, 201) and client.get("client_id"), "the local OAuth server registers the lab client")
    client_id = client["client_id"]
    manager = Browser()
    signed_in = submit(manager, manager.open(email_page), {"username": user, "password": INITIAL_PASSWORD})
    before = set(maildir.glob("*.eml"))
    fields = {"address": TYPED_ADDRESS, "current": INITIAL_PASSWORD}
    sent = submit(manager, signed_in, fields, "send")
    require(sent[0] == 200, "the account page accepts the verification request")
    code = read_code(maildir, before, email_page, "Verify your email address on ")
    listed = submit(manager, manager.open(email_page), {**fields, "code": code}, "verify")
    require(listed[0] == 200 and f"<option>{ADDRESS}</option>" in listed[2],
            "the account page lists the verified address with its original local-part case")
    status, data = hs.req("GET", API + "/account/3pid", None, original_access)
    require(status == 200 and [(row["medium"], row["address"]) for row in data["threepids"]] == [("email", ADDRESS)],
            "the classic account API lists the same address for the original session")
    listed_address = data["threepids"][0]["address"]
    old_browser, old_tokens = authorization_code_sign_in(hs, meta, client_id, user, INITIAL_PASSWORD, "MAILBEFORE")

    requester = Browser("nl-NL,nl;q=0.9,en;q=0.5")
    before = set(maildir.glob("*.eml"))
    # The mail goes to the address as it is on the account.
    requested = submit(requester, requester.open(recovery), {"address": OTHER_CASE}, "request")
    require(requested[0] == 200, "the public recovery form accepts the request, with the address in another case")
    code = read_code(maildir, before, recovery, "Nieuw wachtwoord voor ")
    rejected = submit(requester, requester.open(recovery), {"code": code, "new": "界日", "new2": "界日"}, "reset")
    require(rejected[0] == 400 and "Kies een wachtwoord van minstens 8 tekens." in rejected[2],
            "recovery explains the password minimum, in Dutch to a browser that asks for it")
    requester.language = None
    result = submit(requester, requester.open(recovery),
                    {"code": code, "new": NEW_PASSWORD, "new2": NEW_PASSWORD}, "reset")
    require(result[0] == 200 and "Your password has changed" in result[2],
            "the same recovery code accepts the corrected password")
    for label, token in (("classic", original_access), ("OAuth", old_tokens["access_token"])):
        status, who = hs.req("GET", API + "/account/whoami", None, token)
        check(status == 401 and who.get("errcode") == "M_UNKNOWN_TOKEN", f"the previous {label} access token is signed out")
    status, data = post_form(meta["token_endpoint"], {
        "grant_type": "refresh_token", "client_id": client_id, "refresh_token": old_tokens["refresh_token"],
    })
    check(status == 400 and data.get("error") == "invalid_grant", "the previous OAuth device's refresh token is retired")
    for label, browser in (("account management", manager), ("OAuth consent", old_browser)):
        status, url, page = browser.open(meta["account_management_uri"])
        check(status == 200 and url.startswith(issuer + "login?") and 'name="password"' in page,
              f"the previous {label} browser is asked to sign in again")

    status, login = hs.req("POST", API + "/login", {
        "type": "m.login.password", "identifier": {"type": "m.id.user", "user": user},
        "password": NEW_PASSWORD, "device_id": "CLASSICAFTER",
    })
    require(status == 200 and login.get("user_id") == user, "classic Matrix-ID sign-in accepts the new password")
    status, devices = hs.req("GET", API + "/devices", None, login["access_token"])
    check(status == 200 and {d["device_id"] for d in devices["devices"]} == {"CLASSICAFTER"},
          "only the newly signed-in device remains")
    email_login = {
        "type": "m.login.password",
        "identifier": {"type": "m.id.thirdparty", "medium": "email", "address": TYPED_ADDRESS},
        "password": NEW_PASSWORD, "device_id": "CLASSICEMAIL", "refresh_token": True,
    }
    status, email_session = hs.req("POST", API + "/login", email_login)
    require(status == 200 and email_session.get("user_id") == user
            and email_session.get("device_id") == "CLASSICEMAIL" and email_session.get("refresh_token"),
            "classic password sign-in accepts the verified mixed-case mailbox and uppercase domain")
    status, refreshed = hs.req("POST", API + "/refresh", {"refresh_token": email_session["refresh_token"]})
    require(status == 200 and refreshed.get("access_token") and refreshed.get("refresh_token"),
            "the classic email session refreshes")
    status, who = hs.req("GET", API + "/account/whoami", None, refreshed["access_token"])
    check(status == 200 and who.get("user_id") == user and who.get("device_id") == "CLASSICEMAIL",
          "the refreshed token identifies the same user and device")
    fresh_browser, _ = authorization_code_sign_in(hs, meta, client_id, user, NEW_PASSWORD, "MAILAFTER")
    authorization_code_sign_in(hs, meta, client_id, user, NEW_PASSWORD, "MAILCASE", login_name=OTHER_CASE)
    # Whether an address is somebody's here is not to be learned by trying passwords.
    known, times = wrong_passwords(hs, meta, client_id, ADDRESS)
    status, data = hs.req("POST", API + "/login", email_login)
    check(status == 403 and data.get("errcode") == "M_FORBIDDEN", "after that many even the right password is refused as wrong")
    by_name = {**email_login, "identifier": {"type": "m.id.user", "user": user}}
    with ThreadPoolExecutor(12) as pool:
        tried = list(pool.map(lambda _: hs.req("POST", API + "/login", {**by_name, "password": "not the password"})[0], range(12)))
    check(sorted(tried) in ([403] * 10 + [429] * 2, [403] * 11 + [429]),
          f"by name there are ten tries of their own, and then it says so ({tried})")
    unknown, other_times = wrong_passwords(hs, meta, client_id, "nobody@example.org")
    check(known == unknown, f"wrong passwords are answered alike for a known and an unknown address ({known[0]}, {known[12]}, {known[-1]}; {unknown[12]}, {unknown[-1]})")
    # The answer waits for the next whole second when the password took longer than one to check.
    check(all(t >= 1 and t % 1 < 0.9 for t in times + other_times),
          f"and after whole seconds ({[round(t, 2) for t in times]}, {[round(t, 2) for t in other_times]})")
    time.sleep(7)
    status, data = hs.req("POST", API + "/login", email_login)
    check(status == 200, "and some seconds later it is accepted")
    status, _ = hs.req("POST", API + "/account/3pid/delete",
                       {"medium": "email", "address": listed_address}, login["access_token"])
    require(status == 200, "the classic account API accepts removal of the exact listed address")
    status, data = hs.req("GET", API + "/account/3pid", None, login["access_token"])
    check(status == 200 and data.get("threepids") == [], "the classic account list is empty after removal")
    status, data = hs.req("POST", API + "/login", email_login)
    check(status == 403 and data.get("errcode") == "M_FORBIDDEN", "the removed address no longer signs in")
    status, _, page = fresh_browser.open(email_page)
    check(status == 200 and "You have no verified email addresses" in page,
          "the signed-in OAuth account page reflects the removal")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="asaroton-oauth-mail-") as directory:
        config = f"""
[oauth]
enabled = true
[email]
enabled = true
from = "Lab homeserver <matrix@sender.test>"
transport = "directory"
directory = {json.dumps(directory)}
"""
        run_lab(["mock"], lambda hs, peers: run(hs, Path(directory)), federation_extra=config,
                registration="enabled = true\nminimum_password_length = 8")
