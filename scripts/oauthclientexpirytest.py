#!/usr/bin/env python3
"""Registrations of OAuth clients that nobody signs in with expire; the others are kept. On the
storage of ASAROTON_LAB_BACKEND (postgres, sqlite or mysql), with the time moved in the database.

Needs what scripts/fedlab.py needs.

Usage: scripts/oauthclientexpirytest.py [--keep]
"""
import urllib.parse

import fedlab
from fedlab import check, query, run_lab
from oauthemailtest import authorization_code_sign_in
from oauthtest import REDIRECT, post_form

PAST = "now() - interval '1 second'" if fedlab.BACKEND == "postgres" else "1"
KEY = "`key`" if fedlab.BACKEND == "mysql" else "key"


def expiries(client):
    """Whether the client and its digest have an expiry, or None for an entry that is not there."""
    row = query(f"SELECT CASE WHEN expires_at IS NULL THEN 'kept' ELSE 'expires' END FROM lithostroton_store "
                f"WHERE kind='client' AND {KEY}='{client}'")
    digests = query("SELECT CASE WHEN expires_at IS NULL THEN 'kept' ELSE 'expires' END FROM lithostroton_store "
                    "WHERE kind='client_digest'")
    return (row[0][0] if row else None), sorted(one[0] for one in digests)


def run(hs, _peers):
    user, _ = hs.register("alice")
    _, meta = hs.req("GET", "/_matrix/client/v1/auth_metadata")

    def register(name):
        status, client = hs.req("POST", urllib.parse.urlsplit(meta["registration_endpoint"]).path, {
            "client_name": name, "client_uri": "https://client.example.org/", "application_type": "native",
            "redirect_uris": [REDIRECT], "token_endpoint_auth_method": "none",
            "grant_types": ["authorization_code", "refresh_token"], "response_types": ["code"]})
        assert status in (200, 201), (status, client)
        return client["client_id"]

    def known(client):
        _, answer = post_form(meta["token_endpoint"], {"grant_type": "authorization_code", "client_id": client, "code": "none"})
        return {"invalid_grant": True, "invalid_client": False}[answer["error"]]

    client = register("one")
    check(expiries(client) == ("expires", ["expires"]), f"a new registration has an expiry ({expiries(client)})")
    check(register("one") == client and known(client), "registering again gives the same client")
    query(f"UPDATE lithostroton_store SET expires_at={PAST} WHERE kind IN ('client','client_digest')")
    check(not known(client), "once it has expired, the server no longer knows it")
    after = register("one")
    check(after != client and known(after), "and registering makes a new client")

    _, tokens = authorization_code_sign_in(hs, meta, after, user, "pwpwpwpw", "DEVICE", login_name=user)
    check(expiries(after) == ("kept", ["kept"]), f"after a sign-in it is kept ({expiries(after)})")
    check(register("one") == after and expiries(after) == ("kept", ["kept"]),
          f"also when the client registers again ({expiries(after)})")
    query(f"UPDATE lithostroton_store SET expires_at={PAST} WHERE expires_at IS NOT NULL")
    status, _ = post_form(meta["token_endpoint"], {"grant_type": "refresh_token", "client_id": after,
                                                   "refresh_token": tokens["refresh_token"]})
    check(status == 200, f"and its session goes on when everything with an expiry is gone ({status})")

    # As an earlier version stored it: without a word on whether it was used, and no expiry.
    old = register("two")
    if fedlab.BACKEND == "postgres":
        query("UPDATE lithostroton_store SET expires_at=NULL, value=convert_to(replace(convert_from(value,'UTF8'),"
              f"',\"used\":false',''),'UTF8') WHERE kind='client' AND key='{old}'")
        left = query(f"SELECT convert_from(value,'UTF8') LIKE '%used%' FROM lithostroton_store WHERE key='{old}'")
    else:
        text = "CAST(value AS TEXT)" if fedlab.BACKEND == "sqlite" else "CONVERT(value USING utf8mb4)"
        blob = "CAST(replace({}, ',\"used\":false', '') AS {})".format(text, "BLOB" if fedlab.BACKEND == "sqlite" else "BINARY")
        query(f"UPDATE lithostroton_store SET expires_at=NULL, value={blob} WHERE kind='client' AND {KEY}='{old}'")
        left = query(f"SELECT {text} LIKE '%used%' FROM lithostroton_store WHERE {KEY}='{old}'")
    assert left == [[fedlab.SQL_FALSE]], left
    check(register("two") == old and expiries(old)[0] == "kept", f"a registration of an earlier version is kept ({expiries(old)})")
    authorization_code_sign_in(hs, meta, old, user, "pwpwpwpw", "DEVICE2", login_name=user)
    check(expiries(old)[0] == "kept", "and works")


if __name__ == "__main__":
    run_lab([], run, federation_extra="\n[oauth]\nenabled = true\n")
