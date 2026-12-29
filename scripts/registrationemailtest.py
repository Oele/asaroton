#!/usr/bin/env python3
"""Verify browser and classic email registration using fedlab and a private mail directory.

Run scripts/registrationemailtest.py [--keep] with the requirements of scripts/fedlab.py.
"""
import json
import re
import secrets
import tempfile
import urllib.parse
from email import policy
from email.parser import BytesParser
from pathlib import Path

from fedlab import run_lab
from oauthemailtest import ADDRESS, OTHER_CASE, TYPED_ADDRESS, read_code, require
from oauthregistrationtest import API, TERMS_STAGE, TERMS_URL, TERMS_VERSION, TOKEN_STAGE, issue_invitation
from oauthtest import Browser

EMAIL_STAGE = "m.login.email.identity"
PASSWORD = "A disposable registration password"
CLASSIC_ADDRESS = "Classic.Signup@example.org"
REGISTRATION = (
    "enabled = true\nrequire_email = true\nrequire_token = true\n"
    f'terms = {{ version = "{TERMS_VERSION}", url = "{TERMS_URL}" }}'
)


def mail_config(directory):
    return f"""
[email]
enabled = true
from = "Lab homeserver <matrix@sender.test>"
transport = "directory"
directory = {json.dumps(str(directory))}
"""


def registration_form(browser, register_url, needle):
    status, url, page = browser.open(register_url)
    require(status == 200 and url == register_url, "the local browser registration page opens")
    try:
        return Browser.form_with(page, url, needle)
    except AssertionError:
        raise AssertionError("an expected browser registration form was missing") from None


def browser_signup(hs, maildir):
    status, meta = hs.req("GET", "/_matrix/client/v1/auth_metadata")
    require(status == 200 and meta["issuer"].startswith(hs.url + "/"), "the lab advertises its local issuer")
    issuer = meta["issuer"]
    register_url = issuer + "register"
    browser = Browser()
    before = set(maildir.glob("*.eml"))
    target, hidden = registration_form(browser, register_url, "Send registration code")
    require(target == issuer + "register/email", "the browser requests its registration mail locally")
    status, _, _ = browser.open(target, {**hidden, "email": TYPED_ADDRESS})
    require(status == 200, "the browser's registration mail was queued")
    code = read_code(maildir, before, register_url, "Verify your email address on ")
    target, hidden = registration_form(browser, register_url, 'name="password2"')
    require(target == register_url and hidden.get("terms_version") == TERMS_VERSION,
            "the signup form carries the current terms version")
    status, url, page = browser.open(target, {
        **hidden, "username": "browsermail", "password": PASSWORD, "password2": PASSWORD,
        "email": TYPED_ADDRESS, "email_code": code, "registration_token": issue_invitation(hs),
        "accept_terms": "yes",
    })
    require(status == 200 and url.startswith(issuer + "account") and f"@browsermail:{hs.name}" in page,
            "the verified mailbox, invitation and terms create the browser account")


def classic_email_credentials(hs, maildir):
    before = set(maildir.glob("*.eml"))
    secret = secrets.token_urlsafe(24)
    status, response = hs.req("POST", API + "/register/email/requestToken", {
        "email": "Classic.Signup@EXAMPLE.ORG", "client_secret": secret, "send_attempt": 1,
    })
    require(status == 200 and response.get("sid") and response.get("submit_url"),
            "classic email registration returns a verification session and submission URL")
    submit_url = urllib.parse.urlsplit(response["submit_url"])
    origin = urllib.parse.urlsplit(hs.url)
    require((submit_url.scheme, submit_url.netloc) == (origin.scheme, origin.netloc)
            and submit_url.path.startswith("/_matrix/") and not submit_url.query and not submit_url.fragment,
            "the returned URL points to a credential-free endpoint on the disposable homeserver")
    files = set(maildir.glob("*.eml")) - before
    require(len(files) == 1, "the classic request delivers one new message")
    message = BytesParser(policy=policy.default).parsebytes(files.pop().read_bytes())
    require([address.addr_spec for address in message["To"].addresses] == [CLASSIC_ADDRESS],
            "classic verification delivers to the exact mailbox local part and normalized domain")
    body = message.get_body(preferencelist=("plain",)).get_content()
    code = re.search(r"^The code is: ([0-9]{6})\r?$", body, re.MULTILINE)
    require(code is not None, "the local classic registration message contains a confirmation code")
    credentials = {"sid": response["sid"], "client_secret": secret}
    status, result = hs.req("POST", submit_url.path, {**credentials, "token": code[1]})
    require(status == 200 and result.get("success") is True, "the returned URL confirms the delivered code")
    return credentials


def classic_signup(hs, maildir):
    body = {"username": "classicmail", "password": PASSWORD}
    status, challenge = hs.req("POST", API + "/register", body)
    require(status == 401 and challenge.get("session") and any(
        set(flow["stages"]) == {EMAIL_STAGE, TERMS_STAGE, TOKEN_STAGE} for flow in challenge.get("flows", [])
    ), "the classic flow requires all three configured stages")
    session = challenge["session"]
    credentials = classic_email_credentials(hs, maildir)
    invitation = issue_invitation(hs)
    stages = [
        {"type": EMAIL_STAGE, "threepid_creds": credentials},
        {"type": TERMS_STAGE},
        {"type": TOKEN_STAGE, "token": invitation},
    ]
    for index, stage in enumerate(stages):
        status, response = hs.req("POST", API + "/register", {**body, "auth": {**stage, "session": session}})
        encoded = json.dumps(response)
        require(all(value not in encoded for value in (*credentials.values(), invitation)),
                "classic registration keeps verification credentials out of its response")
        if index < len(stages) - 1:
            require(status == 401 and response.get("session") == session
                    and stage["type"] in response.get("completed", []),
                    "the same UIA session records the successful stage")
    require(status == 200 and response.get("user_id") == f"@classicmail:{hs.name}" and response.get("access_token"),
            "classic registration commits the account with the earlier email proof")


def list_by_email_login(hs, localpart, address):
    body = {"type": "m.login.password", "password": PASSWORD,
            "identifier": {"type": "m.id.thirdparty", "medium": "email", "address": address}}
    status, result = hs.req("POST", API + "/login", body)
    require(status == 200 and result.get("user_id") == f"@{localpart}:{hs.name}" and result.get("access_token"),
            "classic email sign-in identifies the registered account with OAuth disabled")
    token = result["access_token"]
    status, result = hs.req("GET", API + "/account/3pid", None, token)
    rows = result.get("threepids", [])
    require(status == 200 and len(rows) == 1 and rows[0]["medium"] == "email"
            and rows[0]["address"] == address and 0 < rows[0]["validated_at"] <= rows[0]["added_at"],
            "the new account lists its exact proven mailbox and verification time")
    return token, rows[0]["address"]


def run(hs, maildir):
    browser_signup(hs, maildir)
    hs.stop()
    hs.extra_config = mail_config(maildir)
    hs.start(registration=REGISTRATION)
    list_by_email_login(hs, "browsermail", ADDRESS)
    before = set(maildir.glob("*.eml"))
    status, response = hs.req("POST", API + "/register/email/requestToken", {
        "email": OTHER_CASE, "client_secret": secrets.token_urlsafe(24), "send_attempt": 1,
    })
    sent = [BytesParser(policy=policy.default).parsebytes(path.read_bytes()) for path in set(maildir.glob("*.eml")) - before]
    require(status == 200 and response.get("sid") and len(sent) == 1 and "already on an account" in sent[0]["Subject"],
            "an address that is on an account in another case gets no code for a second one")
    classic_signup(hs, maildir)
    token, listed = list_by_email_login(hs, "classicmail", CLASSIC_ADDRESS)
    status, _ = hs.req("POST", API + "/account/3pid/delete", {"medium": "email", "address": listed}, token)
    require(status == 200, "the classic-only account removes the listed mixed-case address")
    status, result = hs.req("GET", API + "/account/3pid", None, token)
    require(status == 200 and result.get("threepids") == [], "the removed address is absent from the account")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="asaroton-registration-mail-") as directory:
        config = mail_config(directory) + "\n[oauth]\nenabled = true\nregistration = true\n"
        run_lab(["mock"], lambda hs, peers: run(hs, Path(directory)), extra_config=config, registration=REGISTRATION)
