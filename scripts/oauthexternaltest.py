#!/usr/bin/env python3
"""Sign in through a linked OIDC identity and disconnect it after the provider is removed.

Uses the local PostgreSQL lab and PyNaCl from scripts/fedlab.py. All HTTP traffic stays on
loopback. Run scripts/oauthexternaltest.py [--keep].
"""
import base64
import hashlib
import re
import secrets
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import parse_qsl, urlencode, urljoin, urlsplit

from nacl.signing import SigningKey

from fedlab import canonical, on_lab_port, run_lab
from oauthemailtest import INITIAL_PASSWORD, require, submit
from oauthtest import Browser, REDIRECT, b64, post_form

CLIENT = "homeserver-lab"
SUBJECT = "provider-member-724"
LABEL = "Local identity lab"
DEVICE = "EXTLAB"
OAUTH = "\n[oauth]\nenabled = true\n"


class Provider(HTTPServer):
    """One already signed-in test user and one registered homeserver client."""

    def __init__(self, port):
        super().__init__(("127.0.0.1", port), ProviderRequest)
        self.issuer = f"http://127.0.0.1:{port}"
        self.callback = None  # set to the homeserver's exact local callback before linking
        self.secret = secrets.token_urlsafe(32)
        self.signing_key = SigningKey.generate()
        self.grants = {}


class ProviderRequest(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass  # authorization URLs contain a state and a short-lived code

    def json(self, data):
        body = canonical(data)
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        provider = self.server
        path = urlsplit(self.path)
        if path.path == "/.well-known/openid-configuration":
            self.json({
                "issuer": provider.issuer, "authorization_endpoint": provider.issuer + "/authorize",
                "token_endpoint": provider.issuer + "/token", "jwks_uri": provider.issuer + "/keys",
                "response_types_supported": ["code"], "subject_types_supported": ["public"],
                "id_token_signing_alg_values_supported": ["EdDSA"],
                "token_endpoint_auth_methods_supported": ["client_secret_basic"],
            })
        elif path.path == "/keys":
            self.json({"keys": [{"kty": "OKP", "crv": "Ed25519", "kid": "lab", "use": "sig",
                                 "alg": "EdDSA", "x": b64(bytes(provider.signing_key.verify_key))}]})
        elif path.path == "/authorize":
            grant = dict(parse_qsl(path.query))
            if not (provider.callback and grant.get("redirect_uri") == provider.callback
                    and grant.get("client_id") == CLIENT and grant.get("response_type") == "code"
                    and grant.get("code_challenge_method") == "S256" and grant.get("code_challenge")
                    and "openid" in grant.get("scope", "").split() and grant.get("state") and grant.get("nonce")):
                return self.send_error(400)
            code = secrets.token_urlsafe(32)
            provider.grants[code] = grant
            self.send_response(303)
            self.send_header("Location", provider.callback + "?" + urlencode({"code": code, "state": grant["state"]}))
            self.end_headers()
        else:
            self.send_error(404)

    def do_POST(self):
        provider = self.server
        if self.path != "/token":
            return self.send_error(404)
        basic = base64.b64encode(f"{CLIENT}:{provider.secret}".encode()).decode()
        if self.headers.get("Authorization") != "Basic " + basic:
            return self.send_error(401)
        length = int(self.headers.get("Content-Length", 0))
        if not 0 < length <= 8192:
            return self.send_error(400)
        form = dict(parse_qsl(self.rfile.read(length).decode()))
        grant = provider.grants.pop(form.get("code"), None)
        if not (grant and form.get("grant_type") == "authorization_code"
                and form.get("redirect_uri") == provider.callback
                and b64(hashlib.sha256(form.get("code_verifier", "").encode()).digest()) == grant["code_challenge"]):
            return self.send_error(400)
        now = int(time.time())
        claims = {"iss": provider.issuer, "sub": SUBJECT, "aud": [CLIENT], "nonce": grant["nonce"],
                  "iat": now, "auth_time": now, "exp": now + 60}
        header = b64(canonical({"alg": "EdDSA", "kid": "lab"}))
        payload = header + "." + b64(canonical(claims))
        signature = provider.signing_key.sign(payload.encode()).signature
        self.json({"access_token": secrets.token_urlsafe(32), "token_type": "Bearer",
                   "id_token": payload + "." + b64(signature)})


def open_identity_settings(browser, account, user, *, provider_configured):
    login = browser.open(account)
    require(login[0] == 200 and 'name="password"' in login[2], "the account page offers local password sign-in")
    require(("Sign in with " + LABEL in login[2]) == provider_configured,
            "the login page reflects the configured providers")
    status, url, page = submit(browser, login, {"username": user, "password": INITIAL_PASSWORD})
    require(status == 200 and url == account and user in page, "the password signs in to the account overview")
    nav = re.search(r'<a href="([^"]+)">External sign-in</a>', page)
    require(nav and urljoin(url, nav[1]) == urljoin(account, "identities"),
            "the account overview links to external sign-in settings")
    return browser.open(urljoin(url, nav[1]))


def run(hs, provider):
    user, _ = hs.register("alice")
    status, meta = hs.req("GET", "/_matrix/client/v1/auth_metadata")
    require(status == 200 and meta["issuer"].startswith(hs.url + "/"), "the homeserver advertises the local issuer")
    provider.callback = meta["issuer"] + "oidc/lab/callback"
    account = meta["account_management_uri"]
    identities = urljoin(account, "identities")
    manager = Browser()
    settings = open_identity_settings(manager, account, user, provider_configured=True)
    require(settings[0] == 200 and "Link an account at " + LABEL in settings[2],
            "the existing account can choose its configured provider")
    linked = submit(manager, settings, {"current": INITIAL_PASSWORD}, "link")
    require(linked[0] == 200 and linked[1] == identities and SUBJECT in linked[2],
            "the provider callback lists the linked identity on the account")

    # Start with a new browser and a new Matrix client. Its only sign-in is through the provider.
    status, client = hs.req("POST", urlsplit(meta["registration_endpoint"]).path, {
        "client_name": "External login lab", "client_uri": "http://127.0.0.1/", "application_type": "native",
        "redirect_uris": [REDIRECT], "token_endpoint_auth_method": "none",
        "grant_types": ["authorization_code", "refresh_token"], "response_types": ["code"],
    })
    require(status in (200, 201) and client.get("client_id"), "the local Matrix client registers")
    browser = Browser()
    verifier, state = secrets.token_urlsafe(32), secrets.token_urlsafe(24)
    auth = meta["authorization_endpoint"] + "?" + urlencode({
        "response_type": "code", "client_id": client["client_id"], "redirect_uri": REDIRECT, "state": state,
        "scope": f"urn:matrix:client:api:* urn:matrix:client:device:{DEVICE}",
        "code_challenge": b64(hashlib.sha256(verifier.encode()).digest()), "code_challenge_method": "S256",
    })
    consent = submit(browser, browser.open(auth), {}, "login")
    require(consent[0] == 200 and DEVICE in consent[2], "external sign-in reaches consent for the new device")
    status, location, _ = submit(browser, consent, {}, "allow")
    callback = urlsplit(location)
    result = dict(parse_qsl(callback.query))
    require(status in (302, 303) and callback._replace(query="").geturl() == REDIRECT
            and result.get("state") == state and result.get("iss") == meta["issuer"] and result.get("code"),
            "consent returns the authorization code to the local Matrix client")
    status, tokens = post_form(meta["token_endpoint"], {
        "grant_type": "authorization_code", "code": result["code"], "redirect_uri": REDIRECT,
        "client_id": client["client_id"], "code_verifier": verifier,
    })
    require(status == 200 and tokens.get("access_token"), "the local client obtains its Matrix access token")
    status, who = hs.req("GET", "/_matrix/client/v3/account/whoami", None, tokens["access_token"])
    require(status == 200 and who.get("user_id") == user and who.get("device_id") == DEVICE,
            "the Matrix token belongs to the original account and requested device")

    configured = hs.extra_config
    hs.stop()
    hs.extra_config = OAUTH
    hs.start()
    manager = Browser()
    settings = open_identity_settings(manager, account, user, provider_configured=False)
    require(settings[0] == 200 and f"{provider.issuer} &middot; {SUBJECT}" in settings[2]
            and 'value="link"' not in settings[2],
            "the saved issuer and subject remain listed with no provider to link")
    unlinked = submit(manager, settings, {"current": INITIAL_PASSWORD}, "unlink")
    require(unlinked[0] == 200 and unlinked[1] == identities and "no linked external accounts" in unlinked[2],
            "the account page confirms disconnection while the provider is disabled")

    hs.stop()
    hs.extra_config = configured
    hs.start()
    settings = open_identity_settings(Browser(), account, user, provider_configured=True)
    require(settings[0] == 200 and "no linked external accounts" in settings[2] and SUBJECT not in settings[2],
            "the identity stays disconnected when its provider returns")


if __name__ == "__main__":
    with on_lab_port(Provider) as provider:
        worker = threading.Thread(target=provider.serve_forever, daemon=True)
        worker.start()
        config = OAUTH + f'''\n[[oauth.oidc_providers]]
id = "lab"
label = "{LABEL}"
issuer = "{provider.issuer}"
client_id = "{CLIENT}"
client_secret = "{provider.secret}"
'''
        try:
            run_lab(["mock"], lambda hs, _: run(hs, provider), extra_config=config)
        finally:
            provider.shutdown()
            worker.join()
