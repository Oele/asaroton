#!/usr/bin/env python3
"""The request log: one line per request, in the server's own log (tracker #159).

A reverse proxy's access log cannot say who asked or which Matrix error came back, and there
may be no proxy at all. On a throwaway server with a mock server `remote`, each line under
`asaroton::request` must have:

  * for a signed-in client: method, the route with its parameters as names (no room ID), the
    status, the time, the user and device, and the app's user agent;
  * for an error: the Matrix error code (an unknown access token, a room that is not there);
  * for a federation request signed by `remote`: the server;
  * for a path that is no endpoint: the path as asked, shortened, never its query;
  * no access token anywhere, also not one given in the query string;
  * the browser origin for web requests, including preflights, without the referring page;
  * no client address by default; with `logging.request_client_address` on, `client=127.0.0.1`,
    or the one that a trusted proxy gave;
  * the answers themselves unchanged (an error's body still reaches the client whole).

Needs what scripts/fedlab.py needs. Takes a few seconds.

Usage: scripts/requestlogtest.py [--keep]     (--keep leaves the work directory and database)
"""
import http.client, json, re, time, urllib.error, urllib.parse, urllib.request

from fedlab import SERVER_NAME, check, run_lab

AGENT = "requestlogtest/1.0 (Lab)"


def main():
    run_lab(["remote"], run)


def run(hs, peers):
    remote = peers["remote"]
    alice, token = hs.register("alice")
    st, me = hs.req("GET", "/_matrix/client/v3/account/whoami", None, token)
    device = me.get("device_id")
    st, room = hs.req("POST", "/_matrix/client/v3/createRoom", {"name": "log"}, token)
    room_id = room.get("room_id", "")
    check(st == 200 and device and room_id, f"Alice has a device and a room ({device}, {st})")

    def call(path, tok=None, query="", headers=None):
        r = urllib.request.Request(hs.url + path + query, headers=headers or {})
        r.add_header("User-Agent", AGENT)
        if tok:
            r.add_header("Authorization", "Bearer " + tok)
        try:
            with urllib.request.urlopen(r, timeout=30) as resp:
                return resp.status, json.loads(resp.read() or b"{}")
        except urllib.error.HTTPError as e:
            body = e.read()
            try:
                return e.code, json.loads(body or b"{}")
            except ValueError:
                return e.code, {"text": body[:200].decode(errors="replace")}

    q = urllib.parse.quote
    web_origin = "https://chat.example.org"
    referer = "https://other.example.org:8443/private-page?access_token=secret-in-referer"
    st, _ = call(f"/_matrix/client/v3/rooms/{q(room_id)}/messages", token, "?dir=b&limit=5",
                 headers={"Origin": web_origin, "Referer": referer})
    check(st == 200, f"Alice reads her room's messages ({st})")
    st, _ = call("/_matrix/client/v3/account/whoami", token, headers={"Referer": referer})
    check(st == 200, f"Alice loads her account from a referring page ({st})")
    preflight = urllib.request.Request(hs.url + "/_matrix/client/v3/sync", method="OPTIONS",
                                       headers={"Origin": web_origin, "Access-Control-Request-Method": "GET"})
    with urllib.request.urlopen(preflight, timeout=30) as resp:
        check(resp.status == 204 and resp.headers.get("Access-Control-Allow-Origin") in ("*", web_origin),
              "the browser receives its CORS preflight response")
    st, r = call("/_matrix/client/v3/rooms/%21nothere%3Aexample.org/state", token)
    check(st in (403, 404) and r.get("errcode") in ("M_FORBIDDEN", "M_NOT_FOUND"), f"and asks for a room that is not there ({st}, {r})")
    st, r = call("/_matrix/client/v3/account/whoami", None, "?access_token=not_a_known_token")
    check(st == 401 and r.get("errcode") == "M_UNKNOWN_TOKEN" and r.get("error"), f"a token in the query that is not known: the whole error comes back ({st}, {r})")
    st, _ = call("/wp-login.php", None, "?secret=x")
    check(st == 404, f"a path that is no endpoint ({st})")
    st, r = remote.fed(hs.fed, "GET", "/_matrix/federation/v1/version")
    check(st == 200, f"remote asks the server's version, signed ({st})")
    st, r = remote.fed(hs.fed, "GET", f"/_matrix/federation/v1/query/profile?user_id={q(alice)}")
    check(st == 200, f"and Alice's profile ({st})")

    def request_lines():
        return [re.sub(r"\x1b\[[0-9;]*m", "", line).strip() for line in open(hs.log, errors="replace") if "asaroton::request" in line]

    def one(what, *parts, absent=()):
        found = []
        end = time.time() + 5
        while time.time() < end and not found:
            found = [line for line in request_lines() if all(p in line for p in parts) and not any(a in line for a in absent)]
            if not found:
                time.sleep(0.1)
        shown = found[0] if found else f"none of {len(request_lines())} request lines has all of {parts}"
        check(bool(found), f"{what}: {shown[shown.find('request'):][:330]}")

    one("a client's request: route without IDs, status, time, user, device, app",
        "method=GET", "route=/_matrix/client/v3/rooms/{room_id}/messages", "status=200", " ms=",
        f"user={alice}", f"device={device}", AGENT, f'origin="{web_origin}"', absent=(room_id, "dir=b"))
    one("when Origin is absent the log uses only the origin of the referring page",
        "route=/_matrix/client/v3/account/whoami", f"user={alice}", 'origin="https://other.example.org:8443"')
    one("the OPTIONS preflight is visible before a client has authenticated",
        "method=OPTIONS", "route=/_matrix/client/v3/sync", "status=204", f'origin="{web_origin}"',
        absent=("user=", "device="))
    one("an error answer has its error code", "route=/_matrix/client/v3/rooms/{room_id}/state", f"user={alice}",
        "errcode=M_", absent=("nothere",))
    one("an unknown token: 401 with M_UNKNOWN_TOKEN, nobody named", "route=/_matrix/client/v3/account/whoami", "status=401",
        "errcode=M_UNKNOWN_TOKEN", absent=("user=", "origin=", "not_a_known_token"))
    one("a path that is no endpoint: as asked, without its query", "route=/wp-login.php", "status=404", absent=("secret",))
    one("a signed federation request names the server", "route=/_matrix/federation/v1/query/profile", "status=200",
        f"server={remote.name}", absent=("user=",))
    log = open(hs.log, errors="replace").read()
    check("private-page" not in log and "secret-in-referer" not in log,
          "the referring page and its query are absent from the log")
    check(token not in log and "not_a_known_token" not in log, "no access token is in the log, not from the query either")
    check(not any(" client=" in line for line in request_lines()), "no client address by default")

    hs.stop()
    hs.extra_config += "\nrequest_client_address = true\n"
    hs.start()
    st, _ = call("/_matrix/client/v3/account/whoami", token)
    check(st == 200, f"with request_client_address on, Alice asks who she is ({st})")
    one("and the line has her address", "route=/_matrix/client/v3/account/whoami", "status=200", f"user={alice}", "client=127.0.0.1")

    # Behind a proxy the address is the last one of the last X-Forwarded-For, whether the proxy adds
    # to the client's line or writes one of its own, and whatever the client sent.
    hs.stop()
    hs.start(rate_limits="enabled = false\ntrust_x_forwarded_for = true")
    for n, (what, lines) in enumerate([
        ("in one line", [b"198.51.100.1, 203.0.113.1"]),
        ("in a line of the proxy's own", [b"198.51.100.1", b"203.0.113.2"]),
        ("after bytes that are no text", [b"\xff\xfe, 203.0.113.3"]),
    ], 1):
        conn = http.client.HTTPConnection(urllib.parse.urlsplit(hs.url).netloc, timeout=30)
        conn.putrequest("GET", "/_matrix/client/v3/account/whoami")
        conn.putheader("Authorization", f"Bearer {token}")
        for line in lines:
            conn.putheader("X-Forwarded-For", line)
        conn.endheaders()
        st = conn.getresponse().status
        conn.close()
        check(st == 200, f"Alice asks through a proxy, her address {what} ({st})")
        one("and the line has the address that the proxy gave", "route=/_matrix/client/v3/account/whoami", f"client=203.0.113.{n}",
            absent=("198.51.100",))


if __name__ == "__main__":
    main()
