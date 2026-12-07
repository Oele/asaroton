#!/usr/bin/env python3
"""Exercise ordinary and explicitly consented administrative OAuth sessions for a local test account.

Uses the disposable local PostgreSQL lab from scripts/fedlab.py. Run scripts/oauthgranttest.py.
"""
import hashlib
import hmac
import json
import secrets
from urllib.parse import parse_qs, urlencode, urlsplit

from fedlab import SHARED_SECRET, run_lab
from oauthemailtest import API, INITIAL_PASSWORD, authorization_code_sign_in, require, submit
from oauthtest import Browser, REDIRECT, b64, post_form

CLASSIC_DEVICE = "GRANTCLASSIC"
OAUTH_DEVICE = "GRANTOAUTH"
ADMIN_SCOPE = "urn:synapse:admin:*"
DEVICE_GRANT = "urn:ietf:params:oauth:grant-type:device_code"


def prepare_sessions(hs):
    """Create the disposable admin and return user, classic token, metadata, client ID, OAuth tokens."""
    name = "grantowner"
    endpoint = "/_synapse/admin/v1/register"
    status, data = hs.req("GET", endpoint)
    require(status == 200 and data.get("nonce"), "the lab issues the operator registration nonce")
    nonce = data["nonce"]
    message = "\0".join([nonce, name, INITIAL_PASSWORD, "admin"]).encode()
    mac = hmac.new(SHARED_SECRET.encode(), message, hashlib.sha1).hexdigest()
    status, account = hs.req("POST", endpoint, {
        "nonce": nonce, "username": name, "password": INITIAL_PASSWORD, "admin": True, "mac": mac,
    })
    require(status == 200 and account.get("user_id"), "the lab provisions its administrative account")
    user = account["user_id"]
    status, classic = hs.req("POST", API + "/login", {
        "type": "m.login.password", "identifier": {"type": "m.id.user", "user": user},
        "password": INITIAL_PASSWORD, "device_id": CLASSIC_DEVICE,
    })
    require(status == 200 and classic.get("access_token"), "classic password sign-in succeeds")

    status, meta = hs.req("GET", "/_matrix/client/v1/auth_metadata")
    require(status == 200 and meta["issuer"].startswith(hs.url + "/"), "the lab advertises its local OAuth issuer")
    status, client = hs.req("POST", urlsplit(meta["registration_endpoint"]).path, {
        "client_name": "Grant lab", "client_uri": "http://127.0.0.1/", "application_type": "native",
        "redirect_uris": [REDIRECT], "token_endpoint_auth_method": "none",
        "grant_types": ["authorization_code", "refresh_token", DEVICE_GRANT], "response_types": ["code"],
    })
    require(status in (200, 201) and client.get("client_id"), "the local OAuth client registers")
    client_id = client["client_id"]
    _, oauth = authorization_code_sign_in(hs, meta, client_id, user, INITIAL_PASSWORD, OAUTH_DEVICE, login_name=user)
    return user, classic["access_token"], meta, client_id, oauth


def session_capabilities(hs, user, device, token, label, *, can_moderate):
    status, identity = hs.req("GET", API + "/account/whoami", None, token)
    require(status == 200 and identity.get("user_id") == user and identity.get("device_id") == device,
            f"{label} identifies the same account on its own device")
    status, result = hs.req("GET", API + "/capabilities", None, token)
    caps = result.get("capabilities")
    require(status == 200 and isinstance(caps, dict), f"{label} can read its capabilities")
    if can_moderate:
        require(caps.get("m.account_moderation") == {"lock": True, "suspend": True},
                f"{label} advertises account moderation")
    else:
        require("m.account_moderation" not in caps, f"{label} omits account moderation")

    # Administrative data follows the consented credential, including after refresh or loss of trust.
    status, directory = hs.req("GET", "/_synapse/admin/v2/users?limit=10", None, token)
    if can_moderate:
        require(status == 200 and any(entry.get("name") == user for entry in directory["users"]),
                f"{label} can read the administrative account list")
        require(all({"password_hash", "access_token", "refresh_token"}.isdisjoint(entry)
                    for entry in directory["users"]), "account list omits private credentials")
    else:
        require(status == 403 and "users" not in directory,
                f"{label} receives no administrative account data")


def check_admin_device_consent(hs, meta, user, client_id):
    device = "ADMINDEVICE"
    scope = f"urn:matrix:client:api:* urn:matrix:client:device:{device} {ADMIN_SCOPE}"
    status, grant = post_form(meta["device_authorization_endpoint"], {"client_id": client_id, "scope": scope})
    verification = grant.get("verification_uri_complete", "")
    require(status == 200 and grant.get("device_code") and grant.get("user_code")
            and urlsplit(verification)[:2] == urlsplit(hs.url)[:2],
            "the trusted client receives a local device verification link and user code")

    browser = Browser()
    consent = submit(browser, browser.open(verification), {"username": user, "password": INITIAL_PASSWORD})
    require(consent[0] == 200 and grant["user_code"] in consent[2] and device in consent[2]
            and "Grant lab" in consent[2] and "Administrator access requested" in consent[2]
            and "Allow administrator access" in consent[2],
            "device consent displays the matching code, device, client and administrative request")
    status, _, page = submit(browser, consent, {}, "allow")
    require(status == 200 and "Your device is being signed in" in page,
            "the administrator explicitly approves this device")

    status, tokens = post_form(meta["token_endpoint"], {
        "grant_type": DEVICE_GRANT, "device_code": grant["device_code"], "client_id": client_id,
    })
    require(status == 200 and tokens.get("access_token") and tokens.get("refresh_token")
            and sorted(tokens.get("scope", "").split()) == sorted(scope.split()),
            "the device receives tokens with the exact approved scopes")
    session_capabilities(hs, user, device, tokens["access_token"], "approved device grant", can_moderate=True)


def check_admin_consent(hs, user, client_id, ordinary_token):
    # The disposable server registers this client before the operator can select its ID.
    hs.stop()
    hs.extra_config = "\n[oauth]\nenabled = true\nadmin_clients = " + json.dumps([client_id]) + "\n"
    hs.start()
    status, meta = hs.req("GET", "/_matrix/client/v1/auth_metadata")
    require(status == 200 and ADMIN_SCOPE in meta["scopes_supported"],
            "the configured homeserver advertises the administrative scope")
    session_capabilities(hs, user, OAUTH_DEVICE, ordinary_token, "existing ordinary grant", can_moderate=False)

    lab_origin = urlsplit(hs.url)
    assert lab_origin.hostname == "127.0.0.1" and lab_origin.port == hs.client_port
    for name in ("authorization_endpoint", "device_authorization_endpoint", "token_endpoint"):
        assert urlsplit(meta[name])[:2] == lab_origin[:2]

    for decision in ("deny", "allow"):
        state = secrets.token_urlsafe(24)
        verifier = secrets.token_urlsafe(32)
        request = {
            "client_id": client_id, "redirect_uri": REDIRECT, "response_type": "code", "state": state,
            "scope": f"urn:matrix:client:api:* urn:matrix:client:device:CONSENTLAB {ADMIN_SCOPE}",
            "code_challenge": b64(hashlib.sha256(verifier.encode()).digest()), "code_challenge_method": "S256",
        }
        browser = Browser()
        login = browser.open(meta["authorization_endpoint"] + "?" + urlencode(request))
        consent = submit(browser, login, {"username": user, "password": INITIAL_PASSWORD})
        require(consent[0] == 200 and "Administrator access requested" in consent[2]
                and "Allow administrator access" in consent[2] and "Grant lab" in consent[2],
                "consent names the local client and explicitly describes administrator access")
        status, location, _ = submit(browser, consent, {}, decision)
        callback = urlsplit(location)
        reply = parse_qs(callback.query)
        require(status in (302, 303) and callback._replace(query="").geturl() == REDIRECT
                and reply.get("state") == [state], "the decision returns to the disposable Matrix client")
        if decision == "deny":
            require(reply.get("error") == ["access_denied"] and "code" not in reply,
                    "declining administrator access returns no authorization code")
            continue
        require(reply.get("iss") == [meta["issuer"]] and len(reply.get("code", [])) == 1,
                "approving the displayed request returns the lab issuer's code")
        status, approved = post_form(meta["token_endpoint"], {
            "grant_type": "authorization_code", "code": reply["code"][0], "redirect_uri": REDIRECT,
            "client_id": client_id, "code_verifier": verifier,
        })
        require(status == 200 and ADMIN_SCOPE in approved.get("scope", "").split()
                and approved.get("access_token") and approved.get("refresh_token"),
                "the granted scope matches the administrator's choice")
        session_capabilities(hs, user, "CONSENTLAB", approved["access_token"],
                             "explicitly approved client", can_moderate=True)
        status, fresh = post_form(meta["token_endpoint"], {
            "grant_type": "refresh_token", "client_id": client_id, "refresh_token": approved["refresh_token"],
        })
        require(status == 200 and fresh.get("access_token") and ADMIN_SCOPE in fresh.get("scope", "").split(),
                "refresh retains the approved scope")
        session_capabilities(hs, user, "CONSENTLAB", fresh["access_token"],
                             "refreshed approved client", can_moderate=True)

    check_admin_device_consent(hs, meta, user, client_id)

    hs.stop()
    hs.extra_config = "\n[oauth]\nenabled = true\n"
    hs.start()
    status, meta = hs.req("GET", "/_matrix/client/v1/auth_metadata")
    require(status == 200 and ADMIN_SCOPE not in meta["scopes_supported"],
            "removing the trusted client withdraws the advertised administrative scope")
    session_capabilities(hs, user, "CONSENTLAB", fresh["access_token"],
                         "client removed from the allowlist", can_moderate=False)


def run(hs, _peers):
    user, classic, meta, client_id, oauth = prepare_sessions(hs)
    require(ADMIN_SCOPE not in meta["scopes_supported"], "administrative OAuth grants are off by default")
    session_capabilities(hs, user, CLASSIC_DEVICE, classic, "classic sign-in", can_moderate=True)
    session_capabilities(hs, user, OAUTH_DEVICE, oauth["access_token"], "OAuth sign-in", can_moderate=False)
    status, fresh = post_form(meta["token_endpoint"], {
        "grant_type": "refresh_token", "client_id": client_id, "refresh_token": oauth["refresh_token"],
    })
    require(status == 200 and fresh.get("refresh_token") and fresh.get("access_token") not in (None, oauth["access_token"]),
            "the OAuth client refreshes its grant")
    session_capabilities(hs, user, OAUTH_DEVICE, fresh["access_token"], "refreshed OAuth session", can_moderate=False)
    session_capabilities(hs, user, CLASSIC_DEVICE, classic, "original classic session", can_moderate=True)
    check_admin_consent(hs, user, client_id, fresh["access_token"])


if __name__ == "__main__":
    run_lab(["mock"], run, extra_config="\n[oauth]\nenabled = true\n")
