#!/usr/bin/env python3
"""A request body costs the server little before it knows who sent it.

Asaroton read every request body up to 64 MiB and parsed it into a JSON value whatever the
endpoint, before any authentication on endpoints without a token and before the signature
check on the federation API. A JSON value takes many times the size of its text: one
unauthenticated 64 MiB array of zeros sent to /login took 2.4 GB for a few seconds (tracker
#141). On a throwaway server, measuring its peak memory around each request:

  * an unauthenticated body over 1 MiB is refused (413), one just under it costs little;
  * a federation request from a made-up origin is refused (401) before its body is read;
  * a signed federation request of 21 MiB is refused (413), and so is a transaction of 51 MiB; one
    of 45 MiB, as Synapse may send it, still goes through;
  * an endpoint that reads the body as a JSON value (a filter) refuses one over 1 MiB, and an
    authenticated upload of 10 MiB still works;
  * a NUL character in a client's JSON is still refused, also deep in the body.

Needs what scripts/fedlab.py needs. Takes about ten seconds.

Usage: scripts/bodylimittest.py [--keep]     (--keep leaves the work directory and database)
"""
import json, time, urllib.error, urllib.parse, urllib.request

from fedlab import check, run_lab

MIB = 1024 * 1024
q = urllib.parse.quote


def main():
    run_lab(["remote"], run)


def zeros(size):
    """A JSON array of zeros of `size` bytes."""
    n = (size - 1) // 2
    return b"[" + b"0," * (n - 1) + b"0]"


def run(hs, peers):
    remote = peers["remote"]
    pid = hs.proc.pid

    def peak_mb():
        for line in open(f"/proc/{pid}/status"):
            if line.startswith("VmHWM"):
                return int(line.split()[1]) // 1024
        return 0

    def reset_peak():
        with open(f"/proc/{pid}/clear_refs", "w") as f:
            f.write("5")

    def send(url, data, method="POST", headers=None):
        reset_peak()
        before = peak_mb()
        r = urllib.request.Request(url, data=data, method=method, headers={"Content-Type": "application/json", **(headers or {})})
        started = time.time()
        try:
            with urllib.request.urlopen(r, timeout=120) as resp:
                status, body = resp.status, resp.read()
        except urllib.error.HTTPError as e:
            status, body = e.code, e.read()
        except (ConnectionResetError, BrokenPipeError, urllib.error.URLError) as e:
            status, body = f"connection closed ({e.__class__.__name__})", b""
        return status, body, peak_mb() - before, time.time() - started

    fed = f"http://127.0.0.1:{hs.fed_port}"

    # ---- unauthenticated client endpoint
    st, _, grew, took = send(hs.url + "/_matrix/client/v3/login", zeros(64 * MIB - 1))
    # Refused while it is still being sent: the server answers and closes, which the client
    # may see as a closed connection rather than as the status.
    check(st == 413 or str(st).startswith("connection closed"), f"an unauthenticated 64 MiB body is refused ({st}, peak +{grew} MB, {took:.1f} s)")
    check(grew < 200, f"and costs little memory (peak +{grew} MB; 2.4 GB before)")
    st, _, grew, took = send(hs.url + "/_matrix/client/v3/login", zeros(MIB - 1))
    check(st == 400 and grew < 100, f"one just under 1 MiB is answered as a bad login, cheaply ({st}, peak +{grew} MB, {took:.1f} s)")

    # ---- federation from a made-up origin
    made_up = {"Authorization": 'X-Matrix origin="nowhere.invalid",key="ed25519:x",sig="x"'}
    st, _, grew, took = send(fed + "/_matrix/federation/v1/send/t1", zeros(19 * MIB), "PUT", made_up)
    check((st == 401 or str(st).startswith("connection closed")) and grew < 100, f"a federation request from a made-up origin is refused before its body counts ({st}, peak +{grew} MB, {took:.1f} s)")

    # ---- federation from a real origin
    txn = {"origin": remote.name, "origin_server_ts": int(time.time() * 1000), "pdus": [], "edus": []}
    st, r = remote.fed(hs.fed, "PUT", "/_matrix/federation/v1/send/t2", txn)
    check(st == 200, f"a small signed transaction goes through ({st} {r})")
    reset_peak()
    before = peak_mb()
    st, r = remote.fed(hs.fed, "PUT", "/_matrix/federation/v1/send/t3", {**txn, "padding": "x" * (45 * MIB)})
    check(st == 200 and peak_mb() - before < 250, f"and one of 45 MiB ({st}, peak +{peak_mb() - before} MB)")
    for what, method, path, size in (("transaction of 51 MiB", "PUT", "send/t4", 51), ("query of 21 MiB", "POST", "user/keys/query", 21)):
        try:
            st, r = remote.fed(hs.fed, method, f"/_matrix/federation/v1/{path}", {**txn, "device_keys": {}, "padding": "x" * (size * MIB)})
        except (ConnectionResetError, BrokenPipeError, urllib.error.URLError) as e:
            st = f"connection closed ({e.__class__.__name__})"
        check(st == 413 or str(st).startswith("connection closed"), f"a signed {what} is refused ({st})")

    # ---- authenticated endpoints
    alice, a = hs.register("alice")
    auth = {"Authorization": "Bearer " + a}
    filter_body = json.dumps({"room": {"timeline": {"limit": 10}}, "padding": "x" * (2 * MIB)}).encode()
    st, body, grew, took = send(hs.url + f"/_matrix/client/v3/user/{q(alice)}/filter", filter_body, "POST", auth)
    check(st == 413, f"an endpoint that reads the body as a JSON value refuses 2 MiB ({st} {body[:80]})")
    st, r = hs.req("POST", f"/_matrix/client/v3/user/{q(alice)}/filter", {"room": {"timeline": {"limit": 10}}}, a)
    check(st == 200 and "filter_id" in r, f"a normal filter is still taken ({st} {r})")
    upload = b"\x89PNG" + b"\0" * (10 * MIB)
    st, body, grew, took = send(hs.url + "/_matrix/media/v3/upload", upload, "POST", {**auth, "Content-Type": "image/png"})
    check(st == 200 and b"content_uri" in body, f"an authenticated upload of 10 MiB still works ({st}, peak +{grew} MB)")

    # ---- NUL characters
    st, r = hs.req("PUT", f"/_matrix/client/v3/user/{q(alice)}/account_data/x.test", {"deep": [{"a": ["ok", "no\u0000pe"]}]}, a)
    check(st == 400 and r.get("errcode") == "M_BAD_JSON", f"a NUL deep in a client's JSON is refused ({st} {r.get('errcode')})")
    st, r = hs.req("PUT", f"/_matrix/client/v3/user/{q(alice)}/account_data/x.test", {"k\u0000ey": 1}, a)
    check(st == 400 and r.get("errcode") == "M_BAD_JSON", f"and one in an object key ({st} {r.get('errcode')})")
    st, r = hs.req("PUT", f"/_matrix/client/v3/user/{q(alice)}/account_data/x.test", {"text": "a \\u0000 written out is fine"}, a)
    check(st == 200, f"an escaped backslash before u0000 is not a NUL ({st} {r})")
    check(hs.proc.poll() is None, "the server is still running")


if __name__ == "__main__":
    main()
