#!/usr/bin/env python3
"""Sign-in through OAuth 2.0 with the authorization server in Asaroton's process (`[oauth]`,
Lithostroton): discovery, client registration, the authorization code flow with PKCE through the
login and consent pages, the tokens working as Asaroton's own, refresh rotation with the retry
window, revocation, the device authorization grant, and password login beside it.
Deactivation through the account page ends other devices' sessions and respects a user's
choice about showing earlier messages to people who join the room later.

The lab: Alice has an account; a client registers itself and signs her in, as a browser would
(the pages' forms are filled in here).

Needs what scripts/fedlab.py needs. Takes about fifteen seconds.

Usage: scripts/oauthtest.py [--keep]
"""
import base64, hashlib, html, http.cookiejar, json, os, re, time, urllib.error, urllib.parse, urllib.request

from fedlab import check, query, run_lab

REDIRECT = "http://127.0.0.1/callback"
DEVICE = "OAUTHDEV1"


class Browser:
    """Keeps cookies, submits a page's form, and stops at a redirect back to the client."""

    class _Stop(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, req, fp, code, msg, headers, newurl):
            if newurl.startswith(REDIRECT):
                raise urllib.error.HTTPError(newurl, code, "back at the client", headers, fp)
            return super().redirect_request(req, fp, code, msg, headers, newurl)

    class _LoopbackIsSecure(http.cookiejar.DefaultCookiePolicy):
        # Browsers treat http://127.0.0.1 as a secure context and send Secure cookies there;
        # Python's cookie jar does not, which would break the pages' CSRF check in the lab.
        def return_ok_secure(self, cookie, request):
            return urllib.parse.urlsplit(request.get_full_url()).hostname == "127.0.0.1" or super().return_ok_secure(cookie, request)

        def set_ok(self, cookie, request):
            return True if urllib.parse.urlsplit(request.get_full_url()).hostname == "127.0.0.1" else super().set_ok(cookie, request)

    def __init__(self, language=None):
        self.language = language  # what it sends as Accept-Language
        self.jar = http.cookiejar.CookieJar(policy=self._LoopbackIsSecure())
        self.opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(self.jar), self._Stop)
        self.referrer_policy = ""

    def open(self, url, data=None):
        """(status, final url, body) or, at the redirect to the client, (code, location, '').

        A form post carries the `Origin` a real browser sends: `null` when the page that held
        the form said `Referrer-Policy: no-referrer`, the form's own origin otherwise."""
        req = urllib.request.Request(url, data=None if data is None else urllib.parse.urlencode(data).encode())
        if self.language:
            req.add_header("Accept-Language", self.language)
        if data is not None:
            parts = urllib.parse.urlsplit(url)
            origin = "null" if self.referrer_policy == "no-referrer" else f"{parts.scheme}://{parts.netloc}"
            req.add_header("Origin", origin)
        try:
            with self.opener.open(req, timeout=30) as r:
                self.referrer_policy = (r.headers.get("Referrer-Policy") or "").strip().lower()
                return r.status, r.geturl(), r.read().decode()
        except urllib.error.HTTPError as e:
            if e.filename.startswith(REDIRECT):
                return e.code, e.filename, ""
            self.referrer_policy = (e.headers.get("Referrer-Policy") or "").strip().lower()
            return e.code, url, e.read().decode(errors="replace")

    @staticmethod
    def form_with(page, base, needle):
        """The first form whose HTML contains `needle`: (action URL, hidden fields)."""
        for m in re.finditer(r'<form[^>]*action="([^"]*)"[^>]*>(.*?)</form>', page, re.S):
            if needle in m.group(2):
                fields = {}
                for inp in re.finditer(r"<input([^>]*)>", m.group(2)):
                    attrs = dict(re.findall(r'([\w-]+)="([^"]*)"', inp.group(1)))
                    if attrs.get("type") == "hidden" and "name" in attrs:
                        fields[attrs["name"]] = html.unescape(attrs.get("value", ""))
                return urllib.parse.urljoin(base, html.unescape(m.group(1))), fields
        raise AssertionError(f"no form with {needle!r}: {page[:300]}")

    @staticmethod
    def form(page, base, want=None):
        """The first form of the page whose hidden fields include `want` (a dict), or the first
        form: (action URL, hidden fields)."""
        for m in re.finditer(r'<form[^>]*action="([^"]*)"[^>]*>(.*?)</form>', page, re.S):
            fields = {}
            for inp in re.finditer(r"<input([^>]*)>", m.group(2)):
                attrs = dict(re.findall(r'([\w-]+)="([^"]*)"', inp.group(1)))
                if attrs.get("type") == "hidden" and "name" in attrs:
                    fields[attrs["name"]] = html.unescape(attrs.get("value", ""))
            if not want or all(fields.get(k) == v for k, v in want.items()):
                return urllib.parse.urljoin(base, html.unescape(m.group(1))), fields
        raise AssertionError(f"no form with {want}: {page[:300]}")


def b64(raw):
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode()


def post_form(url, data):
    req = urllib.request.Request(url, data=urllib.parse.urlencode(data).encode(), method="POST")
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status, json.loads(r.read() or b"{}")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"{}")


def check_deactivation(hs, meta, owner_token):
    action_name = "org.matrix.account_deactivate"
    advertised = action_name in meta.get("account_management_actions_supported", [])
    check(advertised, "the homeserver advertises account deactivation")
    if not advertised:
        return
    account = meta["account_management_uri"]

    def open_as(name, target):
        browser = Browser()
        st, url, page = browser.open(target)
        action, fields = Browser.form_with(page, url, 'name="password"')
        st, url, page = browser.open(action, {**fields, "username": name, "password": "pwpwpwpw"})
        assert st == 200 and url.startswith(account), f"{name} could not open the account page ({st})"
        return browser, url, page

    api = "/_matrix/client/v3"
    st, data = hs.req("POST", api + "/createRoom", {"preset": "public_chat"}, owner_token)
    assert st == 200, (st, data)
    room = urllib.parse.quote(data["room_id"], safe="")
    events = []
    for name, erase in [("keep_history", False), ("erase_history", True)]:
        user, token = hs.register(name)
        st, data = hs.req("POST", f"{api}/join/{room}", {}, token)
        assert st == 200, (st, data)
        content = {"msgtype": "m.text", "body": name}
        st, data = hs.req("PUT", f"{api}/rooms/{room}/send/m.room.message/first", content, token)
        assert st == 200, (st, data)
        events.append((urllib.parse.quote(data["event_id"], safe=""), content, erase))

        st, device = hs.req("POST", api + "/login", {
            "type": "m.login.password", "identifier": {"type": "m.id.user", "user": user},
            "password": "pwpwpwpw", "device_id": "SECOND", "refresh_token": True,
        })
        assert st == 200 and device.get("refresh_token"), f"second device login failed ({st})"
        other_browser, _, _ = open_as(name, account)
        browser, url, page = open_as(name, account + "?action=" + action_name)
        action, fields = Browser.form_with(page, url, 'name="erase"')
        if erase:
            fields["erase"] = "1"
        st, _, _ = browser.open(action, {**fields, "password": "pwpwpwpw"})
        check(st == 200, f"{name} confirms deactivation through the OAuth page ({st})")
        st, url, page = other_browser.open(account)
        check(st == 200 and url.startswith(meta["issuer"] + "login?") and 'name="password"' in page,
              f"{name}'s other signed-in browser is back at the login page")
        for label, access in [("registration device", token), ("second device", device["access_token"])]:
            st, data = hs.req("GET", api + "/account/whoami", None, access)
            check(st == 401 and data.get("errcode") == "M_UNKNOWN_TOKEN",
                  f"{name}'s {label} has lost access ({st})")
        st, data = hs.req("POST", api + "/refresh", {"refresh_token": device["refresh_token"]})
        check(st == 401 and data.get("errcode") == "M_UNKNOWN_TOKEN",
              f"{name}'s second device cannot refresh its session ({st})")

    _, newcomer = hs.register("late_reader")
    st, data = hs.req("POST", f"{api}/join/{room}", {}, newcomer)
    assert st == 200, (st, data)
    for event_id, original, erase in events:
        path = f"{api}/rooms/{room}/event/{event_id}"
        st, event = hs.req("GET", path, None, newcomer)
        check(st == 200 and event.get("content") == ({} if erase else original),
              f"the late reader gets the chosen message visibility for erase={erase} ({st})")
        st, event = hs.req("GET", path, None, owner_token)
        check(st == 200 and event.get("content") == original,
              f"the original room member keeps the message for erase={erase} ({st})")


def sign_in_again(browser, response, after):
    """Alice's browser asked for a page and got the login page: the page that it asked for, after her
    sign-in."""
    st, url, page = response
    check(st == 200 and 'name="password"' in page, f"after {after} the page asks Alice to sign in ({st})")
    action, fields = Browser.form(page, url)
    return browser.open(action, {**fields, "username": "alice", "password": "pwpwpwpw"})


def run(hs, peers):
    alice, a_token = hs.register("alice")

    # Discovery and registration.
    st, meta = hs.req("GET", "/_matrix/client/v1/auth_metadata")
    check(st == 200 and meta.get("issuer", "").endswith("/_lithostroton/"), f"asaroton serves the metadata ({st}, {meta.get('issuer')})")
    reg = {"client_name": "oauthtest", "client_uri": "https://client.example.org/", "application_type": "native",
           "redirect_uris": [REDIRECT], "token_endpoint_auth_method": "none",
           "grant_types": ["authorization_code", "refresh_token", "urn:ietf:params:oauth:grant-type:device_code"],
           "response_types": ["code"]}
    req = urllib.request.Request(meta["registration_endpoint"], data=json.dumps(reg).encode(), method="POST",
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=30) as r:
        client = json.loads(r.read())
    client_id = client["client_id"]
    check(bool(client_id), "a client registers itself")

    # Alice moves an already signed-in device from password login to this OAuth client.
    st, previous = hs.req("POST", "/_matrix/client/v3/login", {
        "type": "m.login.password", "identifier": {"type": "m.id.user", "user": alice},
        "password": "pwpwpwpw", "device_id": DEVICE, "refresh_token": True,
    })
    assert st == 200 and previous.get("refresh_token"), f"initial device login failed ({st})"
    st, who = hs.req("GET", "/_matrix/client/v3/account/whoami", None, previous["access_token"])
    check(st == 200 and who.get("device_id") == DEVICE, "the password session is active before consent")

    # The authorization code flow with PKCE, through the pages.
    browser = Browser()
    verifier = b64(os.urandom(32))
    challenge = b64(hashlib.sha256(verifier.encode()).digest())
    scope = f"urn:matrix:client:api:* urn:matrix:client:device:{DEVICE}"
    authorize = meta["authorization_endpoint"] + "?" + urllib.parse.urlencode({
        "response_type": "code", "client_id": client_id, "redirect_uri": REDIRECT, "scope": scope,
        "state": "s1", "code_challenge": challenge, "code_challenge_method": "S256"})
    st, url, page = browser.open(authorize)
    check(st == 200 and 'name="password"' in page, f"the authorization request shows the login page ({st})")
    check(browser.referrer_policy not in ("", "no-referrer"),
          f"with a referrer policy under which browsers send the form's origin ({browser.referrer_policy!r})")
    action, fields = Browser.form(page, url)
    st, url, page = browser.open(action, {**fields, "username": "alice", "password": "wrong"})
    check('name="password"' in page and "expired" not in page, f"a wrong password shows the login page again ({st})")
    action, fields = Browser.form(page, url)
    st, url, page = browser.open(action, {**fields, "username": "alice", "password": "pwpwpwpw"})
    check(st == 200 and "oauthtest" in page and DEVICE in page,
          f"the right password leads to the consent page, naming the client and the device ({st})"
          + ("" if st == 200 else " " + re.sub(r"<[^>]+>|\s+", " ", page)[:400]))
    action, fields = Browser.form(page, url, {"action": "allow"})
    st, location, _ = browser.open(action, fields)
    params = dict(urllib.parse.parse_qsl(urllib.parse.urlsplit(location).query))
    check(location.startswith(REDIRECT) and params.get("state") == "s1" and "code" in params
          and params.get("iss") == meta["issuer"], f"consent sends the browser back with a code and the issuer ({st})")

    st, tokens = post_form(meta["token_endpoint"], {"grant_type": "authorization_code", "code": params["code"],
                                                   "redirect_uri": REDIRECT, "client_id": client_id, "code_verifier": verifier})
    check(st == 200 and tokens.get("access_token") and tokens.get("refresh_token") and tokens.get("expires_in"),
          f"the code is exchanged for tokens ({st}, {sorted(tokens)})")

    st, who = hs.req("GET", "/_matrix/client/v3/account/whoami", None, tokens["access_token"])
    check(st == 200 and who.get("user_id") == alice and who.get("device_id") == DEVICE,
          f"the access token is asaroton's own: whoami says Alice on {DEVICE} ({st}, {who.get('device_id')})")
    rows = query(f"SELECT oauth_client_id, oauth_scope FROM devices WHERE device_id = '{DEVICE}'")
    check(rows and rows[0][0] == client_id and rows[0][1] == scope, f"the device remembers the client and the scope ({rows})")
    st, who = hs.req("GET", "/_matrix/client/v3/account/whoami", None, previous["access_token"])
    check(st == 401 and who.get("errcode") == "M_UNKNOWN_TOKEN", "the previous device session has ended")

    # Refresh rotation: a lost answer can be asked again; once the new tokens are used the old
    # refresh token is gone.
    st, fresh = post_form(meta["token_endpoint"], {"grant_type": "refresh_token", "refresh_token": tokens["refresh_token"], "client_id": client_id})
    check(st == 200 and fresh.get("access_token") not in (None, tokens["access_token"]), f"a refresh hands out new tokens ({st})")
    st, retry = post_form(meta["token_endpoint"], {"grant_type": "refresh_token", "refresh_token": tokens["refresh_token"], "client_id": client_id})
    check(st == 200 and retry.get("access_token") == fresh.get("access_token"),
          f"asking again with the same refresh token (a lost answer) gets the same tokens ({st})")
    st, who = hs.req("GET", "/_matrix/client/v3/account/whoami", None, fresh["access_token"])
    check(st == 200, f"the new access token works ({st})")
    st, refresh2 = post_form(meta["token_endpoint"], {"grant_type": "refresh_token", "refresh_token": fresh["refresh_token"], "client_id": client_id})
    check(st == 200, f"and so does the new refresh token ({st})")
    st, old = post_form(meta["token_endpoint"], {"grant_type": "refresh_token", "refresh_token": tokens["refresh_token"], "client_id": client_id})
    check(st == 400 and old.get("error") == "invalid_grant", f"the replaced refresh token no longer works ({st}, {old.get('error')})")

    # Revocation ends the session: the device goes, its tokens stop working.
    st, _ = post_form(meta["revocation_endpoint"], {"token": refresh2["access_token"], "client_id": client_id})
    check(st == 200, f"revocation is accepted ({st})")
    st, who = hs.req("GET", "/_matrix/client/v3/account/whoami", None, refresh2["access_token"])
    check(st == 401, f"the revoked access token no longer works ({st})")
    st, devices = hs.req("GET", "/_matrix/client/v3/devices", None, a_token)
    check(st == 200 and DEVICE not in [d["device_id"] for d in devices.get("devices", [])], "and the device is gone")

    # A code that comes back a second time: refused, and what it was exchanged for ends
    # (someone else may hold it).
    verifier3 = b64(os.urandom(32))
    authorize3 = meta["authorization_endpoint"] + "?" + urllib.parse.urlencode({
        "response_type": "code", "client_id": client_id, "redirect_uri": REDIRECT,
        "scope": "urn:matrix:client:api:* urn:matrix:client:device:OAUTHDEV3", "state": "s3",
        "code_challenge": b64(hashlib.sha256(verifier3.encode()).digest()), "code_challenge_method": "S256"})
    st, url, page = sign_in_again(browser, browser.open(authorize3), "the revocation")
    action, fields = Browser.form(page, url, {"action": "allow"})
    st, location, _ = browser.open(action, fields)
    code3 = dict(urllib.parse.parse_qsl(urllib.parse.urlsplit(location).query)).get("code")
    exchange = {"grant_type": "authorization_code", "code": code3, "redirect_uri": REDIRECT, "client_id": client_id, "code_verifier": verifier3}
    st, t3 = post_form(meta["token_endpoint"], exchange)
    check(st == 200, f"consent comes after that, and its code works ({st})")
    st, again = post_form(meta["token_endpoint"], exchange)
    check(st == 400 and again.get("error") == "invalid_grant", f"the same code a second time is refused ({st}, {again.get('error')})")
    st, who = hs.req("GET", "/_matrix/client/v3/account/whoami", None, t3.get("access_token"))
    check(st == 401, f"and the tokens it was exchanged for stop working ({st})")

    # The device authorization grant (what signing in with a QR code builds on).
    st, grant = post_form(meta["device_authorization_endpoint"], {"client_id": client_id, "scope": "urn:matrix:client:api:* urn:matrix:client:device:OAUTHDEV2"})
    check(st == 200 and grant.get("device_code") and grant.get("user_code") and grant.get("verification_uri_complete"),
          f"a device asks to be signed in ({st}, {sorted(grant)})")
    st, pending = post_form(meta["token_endpoint"], {"grant_type": "urn:ietf:params:oauth:grant-type:device_code",
                                                    "device_code": grant["device_code"], "client_id": client_id})
    check(st == 400 and pending.get("error") == "authorization_pending", f"until someone approves, it waits ({pending.get('error')})")
    st, url, page = sign_in_again(browser, browser.open(grant["verification_uri_complete"]), "the code that came twice")
    check(st == 200 and "OAUTHDEV2" in page, f"the signed-in browser opens the device's link and sees what it would allow ({st})")
    action, fields = Browser.form(page, url, {"action": "allow"})
    st, url, page = browser.open(action, fields)
    check(st == 200, f"and allows it ({st})")
    time.sleep(max(1, grant.get("interval", 1)))
    st, dtokens = post_form(meta["token_endpoint"], {"grant_type": "urn:ietf:params:oauth:grant-type:device_code",
                                                    "device_code": grant["device_code"], "client_id": client_id})
    check(st == 200 and dtokens.get("access_token"), f"once approved in the signed-in browser, the device gets its tokens ({st}, {dtokens.get('error')})")
    if st == 200:
        st, who = hs.req("GET", "/_matrix/client/v3/account/whoami", None, dtokens["access_token"])
        check(st == 200 and who.get("device_id") == "OAUTHDEV2", f"as Alice on its own device ({st}, {who.get('device_id')})")

    # A device ID the way matrix-rust-sdk and Element X make it for QR login: the device's key
    # in standard base64, with '+', '/' and '='. Everything that names a device has to cope.
    odd = "l9ib+4uuYRsOD0pQS/q8xMz3uvJJ5ihdxS4NdaLL4h="
    verifier4 = b64(os.urandom(32))
    st, url, page = sign_in_again(browser, browser.open(meta["authorization_endpoint"] + "?" + urllib.parse.urlencode({
        "response_type": "code", "client_id": client_id, "redirect_uri": REDIRECT,
        "scope": f"urn:matrix:client:api:* urn:matrix:client:device:{odd}", "state": "s4",
        "code_challenge": b64(hashlib.sha256(verifier4.encode()).digest()), "code_challenge_method": "S256"})), "a sign-in for that device alone")
    action, fields = Browser.form(page, url, {"action": "allow"})
    st, location, _ = browser.open(action, fields)
    code4 = dict(urllib.parse.parse_qsl(urllib.parse.urlsplit(location).query)).get("code")
    st, t4 = post_form(meta["token_endpoint"], {"grant_type": "authorization_code", "code": code4, "redirect_uri": REDIRECT,
                                               "client_id": client_id, "code_verifier": verifier4})
    check(st == 200, f"a device ID with '+', '/' and '=' signs in ({st}, {t4.get('error')})")
    st, who = hs.req("GET", "/_matrix/client/v3/account/whoami", None, t4.get("access_token"))
    check(st == 200 and who.get("device_id") == odd, f"and its token names that device exactly ({who.get('device_id')})")
    st, dev = hs.req("GET", "/_matrix/client/v3/devices/" + urllib.parse.quote(odd, safe=""), None, a_token)
    check(st == 200 and dev.get("device_id") == odd, f"/devices/{{id}} finds it with %2B and %2F ({st})")
    st, r = hs.req("PUT", "/_matrix/client/v3/devices/" + urllib.parse.quote(odd, safe=""), {"display_name": "QR phone"}, a_token)
    st2, dev = hs.req("GET", "/_matrix/client/v3/devices/" + urllib.parse.quote(odd, safe=""), None, a_token)
    check(st == 200 and dev.get("display_name") == "QR phone", f"and renames it ({st})")
    keys = {"device_keys": {"user_id": alice, "device_id": odd, "algorithms": ["m.olm.v1.curve25519-aes-sha2"],
                            "keys": {f"curve25519:{odd}": "c" * 43, f"ed25519:{odd}": "e" * 43}, "signatures": {}}}
    st, r = hs.req("POST", "/_matrix/client/v3/keys/upload", keys, t4["access_token"])
    st2, q = hs.req("POST", "/_matrix/client/v3/keys/query", {"device_keys": {alice: []}}, a_token)
    check(st == 200 and odd in q.get("device_keys", {}).get(alice, {}), f"its keys upload and come back in a key query ({st}, {st2})")
    st, f4 = post_form(meta["token_endpoint"], {"grant_type": "refresh_token", "refresh_token": t4["refresh_token"], "client_id": client_id})
    st2, who = hs.req("GET", "/_matrix/client/v3/account/whoami", None, f4.get("access_token"))
    check(st == 200 and who.get("device_id") == odd, f"a refresh keeps the device ({st}, {who.get('device_id')})")
    st, _ = post_form(meta["revocation_endpoint"], {"token": f4["access_token"], "client_id": client_id})
    st2, dev = hs.req("GET", "/_matrix/client/v3/devices/" + urllib.parse.quote(odd, safe=""), None, a_token)
    check(st == 200 and st2 == 404, f"and revoking its token removes the device ({st}, then {st2})")

    # The rendezvous of sign-in with a QR code: the 2024 MSC4108 protocol (what released
    # matrix-rust-sdk versions speak), advertised in /versions, with Asaroton's CORS on it and
    # the ETag exposed to browsers; MSC4388 answers its discovery.
    st, versions = hs.req("GET", "/_matrix/client/versions")
    check(versions.get("unstable_features", {}).get("org.matrix.msc4108") is True, "/versions advertises the MSC4108 rendezvous")

    def raw(method, url, body=None, headers=None):
        req = urllib.request.Request(url, data=body, method=method, headers=headers or {})
        try:
            with urllib.request.urlopen(req, timeout=30) as r:
                return r.status, {k.lower(): v for k, v in r.headers.items()}, r.read()
        except urllib.error.HTTPError as e:
            return e.code, {k.lower(): v for k, v in e.headers.items()}, e.read()

    # The issuer's own routes are mounted outside the Matrix API's CORS and rate limits.
    # Static endpoints, dynamic routes and unknown paths are still recorded exactly once.
    marker = "oauth-requestlog-test"
    private = "private-oauth-journal-fixture"
    prefix = urllib.parse.urlsplit(meta["issuer"]).path.rstrip("/")
    cases = [
        ("POST", "oauth2/token", "oauth2/token", f"grant_type=refresh_token&refresh_token={private}".encode()),
        ("GET", f"rendezvous/{private}", "rendezvous/{id}", None),
        ("GET", f"oidc/{private}/callback", "oidc/{provider}/callback", None),
        ("GET", f"unknown/{private}", "{*rest}", None),
    ]
    for method, suffix, template, body in cases:
        status, _, _ = raw(method, meta["issuer"] + suffix + "?code=" + private, body,
                           {"User-Agent": marker, "Content-Type": "application/x-www-form-urlencoded"})
        expected = f"method={method} route={prefix}/{template} status={status} "
        matches = [line for line in hs.log_lines("asaroton::request") if marker in line and expected in line]
        check(len(matches) == 1, f"one OAuth request record for {method} {template} ({status})")
    marked = [line for line in hs.log_lines("asaroton::request") if marker in line]
    check(len(marked) == len(cases) and all(private not in line for line in marked),
          "the OAuth journal omits form secrets, query strings and opaque path components")

    st, h, created = raw("POST", hs.url + "/_matrix/client/unstable/org.matrix.msc4108/rendezvous", b"hello from the new device",
                         {"Content-Type": "text/plain", "Origin": "https://app.example.org"})
    session = json.loads(created or b"{}").get("url")
    check(st == 201 and session and session.startswith(meta["issuer"]) and h.get("etag"),
          f"a new device opens a rendezvous ({st}, {session})")
    check(h.get("access-control-allow-origin") == "*" and "etag" in h.get("access-control-expose-headers", "").lower(),
          f"with CORS and the ETag exposed for web clients ({h.get('access-control-allow-origin')}, {h.get('access-control-expose-headers')})")
    etag = h["etag"]
    st, h2, body = raw("GET", session)
    check(st == 200 and body == b"hello from the new device" and h2.get("etag") == etag, f"the other device reads it ({st})")
    st, h3, _ = raw("PUT", session, b"hello back", {"Content-Type": "text/plain", "If-Match": etag})
    check(st in (200, 202) and h3.get("etag") and h3["etag"] != etag, f"and answers on top of what it read ({st})")
    st, _, _ = raw("PUT", session, b"too late", {"Content-Type": "text/plain", "If-Match": etag})
    check(st == 412, f"an answer on top of an old version is refused ({st})")
    st, _, _ = raw("GET", session, None, {"If-None-Match": h3["etag"]})
    check(st == 304, f"asking for news without any gets 304 ({st})")
    # A proxy that compresses the answer (nginx with gzip) hands the client a weak tag, W/"…",
    # which comes back in If-None-Match and If-Match: the same version, so it works.
    st, _, _ = raw("GET", session, None, {"If-None-Match": "W/" + h3["etag"]})
    check(st == 304, f"a weak tag from a compressing proxy works in If-None-Match ({st})")
    st, h5, _ = raw("PUT", session, b"through a proxy", {"Content-Type": "text/plain", "If-Match": "W/" + h3["etag"]})
    check(st in (200, 202), f"and in If-Match ({st})")
    st, _, _ = raw("PUT", session, b"twice", {"Content-Type": "text/plain", "If-Match": "W/" + h3["etag"]})
    check(st == 412, f"one writer per version still: the same weak tag again is refused ({st})")
    st, _, _ = raw("DELETE", session)
    st2, _, _ = raw("GET", session)
    check(st in (200, 204) and st2 == 404, f"a rendezvous ends on DELETE ({st}, then {st2})")
    st, _, _ = raw("GET", hs.url + "/_matrix/client/v1/rendezvous")
    check(st == 200, f"the MSC4388 rendezvous answers its discovery ({st})")

    # The account pages (MSC4191), and a cross-signing reset approved there (the `m.oauth`
    # stage of /keys/device_signing/upload) for clients that signed in through OAuth.
    account = meta.get("account_management_uri")
    check(bool(account) and account.startswith(meta["issuer"]), f"the metadata names the account page ({account})")
    st, url, page = sign_in_again(browser, browser.open(account + "?action=org.matrix.devices_list"), "the revocation of the last app")
    check(st == 200 and "OAUTHDEV2" in page, f"the signed-in browser lists Alice's sessions on the account page ({st})")

    def master(seed):
        key = b64(hashlib.sha256(seed).digest())
        return {"master_key": {"user_id": alice, "usage": ["master"], "keys": {f"ed25519:{key}": key}}}

    st, r = hs.req("POST", "/_matrix/client/v3/keys/device_signing/upload", master(b"first"), dtokens["access_token"])
    check(st == 200, f"a first cross-signing key needs no approval ({st})")
    st, uia = hs.req("POST", "/_matrix/client/v3/keys/device_signing/upload", master(b"second"), dtokens["access_token"])
    flows = [f["stages"] for f in uia.get("flows", [])]
    reset_url = uia.get("params", {}).get("m.oauth", {}).get("url", "")
    check(st == 401 and ["m.oauth"] in flows and ["m.login.password"] in flows and reset_url.startswith(account),
          f"replacing it asks for approval: password, or m.oauth through the account page ({st}, {flows})")
    st, _ = hs.req("POST", "/_matrix/client/v3/keys/device_signing/upload",
                   {**master(b"second"), "auth": {"type": "m.oauth", "session": uia.get("session")}}, dtokens["access_token"])
    check(st in (401, 403), f"without the approval, m.oauth does not pass ({st})")
    st, url, page = browser.open(reset_url)
    action, fields = Browser.form_with(page, url, 'type="password"')
    st, url, page = browser.open(action, {**fields, "password": "pwpwpwpw"})
    check(st == 200, f"Alice approves the reset with her password on the account page ({st})")
    st, uia2 = hs.req("POST", "/_matrix/client/v3/keys/device_signing/upload", master(b"second"), dtokens["access_token"])
    st, r = hs.req("POST", "/_matrix/client/v3/keys/device_signing/upload",
                   {**master(b"second"), "auth": {"type": "m.oauth", "session": uia2.get("session")}}, dtokens["access_token"])
    check(st == 200, f"and the client's retry with m.oauth replaces the key ({st}, {r.get('errcode')})")
    st, uia3 = hs.req("POST", "/_matrix/client/v3/keys/device_signing/upload", master(b"third"), dtokens["access_token"])
    st, r = hs.req("POST", "/_matrix/client/v3/keys/device_signing/upload",
                   {**master(b"third"), "auth": {"type": "m.oauth", "session": uia3.get("session")}}, dtokens["access_token"])
    check(st in (401, 403), f"an approval is good for one reset ({st})")

    # The lab runs without rate limits; Lithostroton's are off with them, and the log says so.
    check(bool(hs.log_lines("the OAuth 2.0 sign-in has no rate limits")), "without rate limiting, the log warns that sign-in has none either")

    # Password login is still there beside it.
    st, r = hs.req("POST", "/_matrix/client/v3/login", {"type": "m.login.password", "identifier": {"type": "m.id.user", "user": "alice"}, "password": "pwpwpwpw"})
    check(st == 200 and r.get("access_token"), f"password login still works ({st})")
    check_deactivation(hs, meta, a_token)

    # Alice still has the device and refresh token from the OAuth device grant.
    st, url, page = browser.open(account + "?action=org.matrix.account_deactivate")
    action, fields = Browser.form_with(page, url, 'name="erase"')
    st, _, _ = browser.open(action, {**fields, "password": "pwpwpwpw"})
    check(st == 200, f"Alice confirms deactivation ({st})")
    st, who = hs.req("GET", "/_matrix/client/v3/account/whoami", None, dtokens["access_token"])
    check(st == 401 and who.get("errcode") == "M_UNKNOWN_TOKEN", f"Alice's OAuth device is signed out ({st})")
    st, result = post_form(meta["token_endpoint"], {"grant_type": "refresh_token",
                           "refresh_token": dtokens["refresh_token"], "client_id": client_id})
    check(st == 400 and result.get("error") == "invalid_grant", f"Alice's OAuth refresh token is retired ({st})")


if __name__ == "__main__":
    run_lab(["mock"], run, federation_extra="\n[oauth]\nenabled = true\n")
