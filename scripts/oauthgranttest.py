#!/usr/bin/env python3
"""Compare the moderation capabilities of one admin's classic and ordinary OAuth sessions.

Uses the disposable local PostgreSQL lab from scripts/fedlab.py. Run scripts/oauthgranttest.py.
"""
import hashlib
import hmac
from urllib.parse import urlsplit

from fedlab import SHARED_SECRET, run_lab
from oauthemailtest import API, INITIAL_PASSWORD, authorization_code_sign_in, require
from oauthtest import REDIRECT, post_form

CLASSIC_DEVICE = "GRANTCLASSIC"
OAUTH_DEVICE = "GRANTOAUTH"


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
        "grant_types": ["authorization_code", "refresh_token"], "response_types": ["code"],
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


def run(hs, _peers):
    user, classic, meta, client_id, oauth = prepare_sessions(hs)
    session_capabilities(hs, user, CLASSIC_DEVICE, classic, "classic sign-in", can_moderate=True)
    session_capabilities(hs, user, OAUTH_DEVICE, oauth["access_token"], "OAuth sign-in", can_moderate=False)
    status, fresh = post_form(meta["token_endpoint"], {
        "grant_type": "refresh_token", "client_id": client_id, "refresh_token": oauth["refresh_token"],
    })
    require(status == 200 and fresh.get("refresh_token") and fresh.get("access_token") not in (None, oauth["access_token"]),
            "the OAuth client refreshes its grant")
    session_capabilities(hs, user, OAUTH_DEVICE, fresh["access_token"], "refreshed OAuth session", can_moderate=False)
    session_capabilities(hs, user, CLASSIC_DEVICE, classic, "original classic session", can_moderate=True)


if __name__ == "__main__":
    run_lab(["mock"], run, extra_config="\n[oauth]\nenabled = true\n")
