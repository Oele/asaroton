#!/usr/bin/env python3
"""A sync that fails is in the server's log, with who asked and why.

Some app asked for a sliding sync about 180 times a minute for three hours, and the server's
log could not say which device or what went wrong: an answered sync was logged without its
device, and a failed one not at all (tracker #159). On a throwaway server, Alice syncs in each
way, and the log must show:

  * a sliding sync that is answered, with Alice's device;
  * a sliding sync with a position the server does not know: "sliding sync failed" with her
    user, device and `M_UNKNOWN_POS`, and its line in the request log with status 400, the
    error code, her device and the app's name (its user agent);
  * a classic sync that is answered: "sync answered" with her device;
  * a classic sync with an access token that is not known: its line in the request log with
    status 401 and `M_UNKNOWN_TOKEN`;
  * no access token in any of these lines.

Needs what scripts/fedlab.py needs. Takes a few seconds.

Usage: scripts/synclogtest.py [--keep]     (--keep leaves the work directory and database)
"""
import json, re, time, urllib.error, urllib.request

from fedlab import check, run_lab

AGENT = "synclogtest/1.0 (Lab)"
SLIDING = "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync"


def main():
    run_lab(["remote"], run)  # the lab needs one other server; this test does not use it


def run(hs, peers):
    alice, token = hs.register("alice")
    st, me = hs.req("GET", "/_matrix/client/v3/account/whoami", None, token)
    device = me.get("device_id")
    check(st == 200 and device, f"Alice has a device ({st}, {device})")

    def call(method, path, body, tok):
        data = None if body is None else json.dumps(body).encode()
        r = urllib.request.Request(hs.url + path, data=data, method=method)
        r.add_header("User-Agent", AGENT)
        r.add_header("Authorization", "Bearer " + tok)
        if data is not None:
            r.add_header("Content-Type", "application/json")
        try:
            with urllib.request.urlopen(r, timeout=30) as resp:
                return resp.status, json.loads(resp.read())
        except urllib.error.HTTPError as e:
            return e.code, json.loads(e.read() or b"{}")

    body = {"conn_id": "synclog", "lists": {"all": {"ranges": [[0, 10]], "timeline_limit": 1}}}
    st, r = call("POST", SLIDING + "?timeout=0", body, token)
    check(st == 200 and r.get("pos"), f"a first sliding sync is answered ({st})")
    st, r = call("POST", SLIDING + "?timeout=0&pos=s9_9_9_9_unknown", body, token)
    check(st == 400 and r.get("errcode") == "M_UNKNOWN_POS", f"one with a position the server does not know fails ({st}, {r.get('errcode')})")
    st, r = call("GET", "/_matrix/client/v3/sync?timeout=0", None, token)
    check(st == 200, f"a classic sync is answered ({st})")
    st, r = call("GET", "/_matrix/client/v3/sync?timeout=0", None, "not_a_token")
    check(st == 401 and r.get("errcode") == "M_UNKNOWN_TOKEN", f"one with an unknown access token fails ({st}, {r.get('errcode')})")

    def lines(text):
        found = []
        end = time.time() + 5
        while time.time() < end:
            found = [re.sub(r"\x1b\[[0-9;]*m", "", line) for line in open(hs.log, errors="replace") if text in line]
            if found:
                break
            time.sleep(0.1)
        return found

    def one(what, text, *parts):
        """Checks that a line of the log has `text` and all of `parts`."""
        candidates = lines(text)
        found = [line for line in candidates if all(p in line for p in parts)]
        shown = (found or candidates or ["(no such line)"])[0].strip()
        shown = shown[shown.find(text[0:6]) - 120:] if text[0:6] in shown else shown[-300:]
        check(bool(found), f"{what}: {shown[:400]}")

    one("an answered sliding sync names the device", "sliding sync answered", f"user={alice}", f"device={device}", "conn=synclog")
    one("a failed sliding sync names user, device and error", "sliding sync failed", f"user={alice}", f"device={device}", "conn=synclog",
        "errcode=M_UNKNOWN_POS")
    one("and its request names the status, error, device and app", "asaroton::request", "status=400", "errcode=M_UNKNOWN_POS",
        f"device={device}", AGENT)
    one("an answered classic sync names the device", " sync answered", f"user={alice}", f"device={device}", "initial=true")
    one("a classic sync with an unknown token is logged", "asaroton::request", "status=401", "errcode=M_UNKNOWN_TOKEN",
        "route=/_matrix/client/v3/sync")
    log = open(hs.log, errors="replace").read()
    check(token not in log and "not_a_token" not in log, "no access token is in the log")


if __name__ == "__main__":
    main()
