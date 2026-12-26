#!/usr/bin/env python3
"""An upload is written to disk as it arrives, and is stored byte for byte.

A file was read into memory whole, up to 100 MiB, for as long as its sender took over it: a few
unfinished uploads took gigabytes (tracker #525). It was also looked at as if it were a JSON body:
without a Content-Type, or as text or JSON, a file that is not UTF-8 was refused, and an empty one
was stored as the two bytes "{}". On a throwaway server:

  * these files come back as they were sent: binary without a Content-Type, text that is not UTF-8,
    JSON that names a NUL character, and an empty file, by both ways to upload;
  * while six uploads of 40 MiB are waiting for their last byte, the server has not grown by what
    they hold, and other requests are answered; finished, each is stored whole;
  * an upload that breaks off leaves nothing on the disk, nor does one that is too large, whether it
    says so beforehand or not; the reserved ID of one that broke off can still be used;
  * a user who holds back three large requests of another kind cannot start a fourth, while another
    user can.

Needs what scripts/fedlab.py needs. Takes about ten seconds, and 400 MB of disk for that time.

Usage: scripts/uploadtest.py [--keep]
"""
import hashlib, http.client, json, os, socket, time

from fedlab import check, run_lab

MIB = 1024 * 1024


def answer(sock):
    r = http.client.HTTPResponse(sock)
    r.begin()
    body = r.read()
    return r.status, json.loads(body) if body.startswith(b"{") else body


def open_request(hs, token, method, path, length, headers=(), first=b""):
    """A request of which only `first` is sent yet, `length` being what it says it will be."""
    sock = socket.create_connection(("127.0.0.1", hs.client_port), timeout=60)
    lines = [f"{method} {path} HTTP/1.1", "Host: hs", f"Authorization: Bearer {token}",
             "Transfer-Encoding: chunked" if length is None else f"Content-Length: {length}",
             "Connection: close", *headers]
    sock.sendall(("\r\n".join(lines) + "\r\n\r\n").encode() + first)
    return sock


def upload(hs, token, data, headers=(), path="/_matrix/media/v3/upload", method="POST"):
    with open_request(hs, token, method, path, len(data), headers, data) as sock:
        return answer(sock)


def download(hs, token, mxc, headers=("Content-Type",)):
    c = http.client.HTTPConnection("127.0.0.1", hs.client_port, timeout=60)
    c.request("GET", "/_matrix/client/v1/media/download/" + mxc.removeprefix("mxc://"), headers={"Authorization": f"Bearer {token}"})
    r = c.getresponse()
    return r.status, r.read(), *(r.getheader(h) for h in headers)


def resident(hs):
    """What the server's own memory takes, in MiB, without files that are mapped."""
    with open(f"/proc/{hs.proc.pid}/status") as f:
        return next(int(line.split()[1]) for line in f if line.startswith("RssAnon")) // 1024


def stored(hs):
    """The files of the media store, finished or not."""
    return sorted(os.path.join(d, name) for d, _, names in os.walk(os.path.join(hs.work, "data", "media")) for name in names)


def settles(what, wanted, seconds=10):
    until = time.monotonic() + seconds
    while (seen := what()) != wanted and time.monotonic() < until:
        time.sleep(0.1)
    return seen


def run(hs, peers):
    _, a = hs.register("alice")
    _, b = hs.register("bob")

    def reserve():
        st, r = hs.req("POST", "/_matrix/media/v1/create", None, a)
        assert st == 200, (st, r)
        return r["content_uri"]

    binary = bytes(range(256)) * 40
    for what, data, ctype in [
            ("a binary file without a Content-Type", binary, None),
            ("a text that is not UTF-8", "Café Zoë\r\n".encode("latin-1"), "text/plain"),
            ("a JSON file that is not UTF-8", b'{"name": "Zo\xeb"}', "application/json"),
            ("a JSON file with an escaped NUL", b'{"name": "a\\u0000b"}', "application/json"),
            ("an empty file", b"", "text/plain")]:
        headers = [f"Content-Type: {ctype}"] if ctype else []
        st, r = upload(hs, a, data, headers)
        got = download(hs, a, r["content_uri"]) if st == 200 else None
        check(st == 200 and got[:2] == (200, data) and got[2].startswith(ctype or "application/octet-stream"),
              f"{what} is stored as it is ({st}, {r}, {got and (got[0], len(got[1]), got[2])})")
        mxc = reserve()
        st, r = upload(hs, a, data, headers, "/_matrix/media/v3/upload/" + mxc.removeprefix("mxc://"), "PUT")
        got = download(hs, a, mxc) if st == 200 else None
        check(st == 200 and got[:2] == (200, data), f"... also for an ID that was reserved ({st}, {r})")

    st, r = upload(hs, a, binary, ["Content-Type: image/png"], "/_matrix/media/v3/upload?filename=a%00b.png")
    name = download(hs, a, r["content_uri"], ["Content-Disposition"])[2] if st == 200 else None
    check(st == 200 and "ab.png" in name, f"a NUL character in its name is left out ({st}, {name or r})")

    # Six files of which the last byte is held back.
    files = [os.urandom(MIB) * 40 for _ in range(6)]
    before, grown = resident(hs), 0
    socks = [open_request(hs, a, "POST", "/_matrix/media/v3/upload", len(f), ["Content-Type: video/mp4"], f[:-1]) for f in files]
    for _ in range(20):
        time.sleep(0.1)
        grown = max(grown, resident(hs) - before)
    st, _ = hs.req("GET", "/_matrix/client/v3/account/whoami", None, a)
    check(grown < 60 and st == 200, f"six unfinished uploads of 40 MiB are not held in memory (grew by {grown} MiB; whoami {st})")
    for sock, f in zip(socks, files):
        sock.sendall(f[-1:])
    answers = [answer(s) for s in socks]
    whole = [st == 200 and hashlib.sha256(download(hs, a, r["content_uri"])[1]).digest() == hashlib.sha256(f).digest()
             for (st, r), f in zip(answers, files)]
    check(all(whole), f"finished, each is stored whole ({whole})")

    there = stored(hs)
    mxc = reserve()
    path = "/_matrix/media/v3/upload/" + mxc.removeprefix("mxc://")
    for sock in [open_request(hs, a, "POST", "/_matrix/media/v3/upload", 5 * MIB, first=bytes(3 * MIB)),
                 open_request(hs, a, "PUT", path, 5 * MIB, first=bytes(3 * MIB))]:
        time.sleep(0.5)
        sock.close()
    now = settles(lambda: stored(hs), there)
    check(now == there, f"an upload that breaks off leaves nothing ({[f for f in now if f not in there]})")
    st, r = upload(hs, a, b"second try", ["Content-Type: text/plain"], path, "PUT")
    check(st == 200 and download(hs, a, mxc)[1] == b"second try", f"its reserved ID can be used again ({st}, {r})")
    st, r = upload(hs, a, b"third", ["Content-Type: text/plain"], path, "PUT")
    check(st == 409 and r.get("errcode") == "M_CANNOT_OVERWRITE_MEDIA" and download(hs, a, mxc)[1] == b"second try",
          f"but only once ({st}, {r})")

    there = stored(hs)
    with open_request(hs, a, "POST", "/_matrix/media/v3/upload", 101 * MIB) as sock:
        st, r = answer(sock)
    check(st == 413 and r.get("errcode") == "M_TOO_LARGE", f"a file that says it is too large is refused before it is sent ({st}, {r})")
    st, r = upload(hs, a, bytes(110 * MIB))
    check(st == 413 and r.get("errcode") == "M_TOO_LARGE", f"a client that sends it all the same gets that answer too ({st}, {r})")
    st, r = upload(hs, "no-such-token", bytes(30 * MIB))
    check(st == 401 and r.get("errcode") == "M_UNKNOWN_TOKEN", f"so does one whose token is no longer known ({st}, {r})")
    sock = open_request(hs, a, "POST", "/_matrix/media/v3/upload", None)
    chunk = b"100000\r\n" + bytes(MIB) + b"\r\n"
    for _ in range(105):
        sock.sendall(chunk)
    sock.sendall(b"0\r\n\r\n")
    st, r = answer(sock)
    sock.close()
    now = settles(lambda: stored(hs), there)
    check(st == 413 and now == there, f"so is one that turns out to be, and nothing of it is kept ({st}, {r}, {[f for f in now if f not in there]})")

    # Large requests that are not files.
    question = b'{"device_keys": {}}'

    def large(token):
        return open_request(hs, token, "POST", "/_matrix/client/v3/keys/query", 3 * MIB,
                            ["Content-Type: application/json"], b" " * (2 * MIB))

    held = [large(a) for _ in range(3)]
    time.sleep(0.5)
    with large(a) as sock:
        sock.settimeout(5)
        try:
            st, r = answer(sock)
        except TimeoutError:
            st, r = "taken in", None
    check(st == 429 and r.get("errcode") == "M_LIMIT_EXCEEDED", f"a fourth large request of one user at the same time is refused ({st}, {r})")
    with large(b) as sock:
        sock.sendall(question.rjust(MIB))
        st, r = answer(sock)
    check(st == 200, f"another user's is answered ({st}, {str(r)[:100]})")
    for sock in held:
        sock.close()
    time.sleep(0.5)
    with large(a) as sock:
        sock.sendall(question.rjust(MIB))
        st, r = answer(sock)
    check(st == 200, f"and once the others are gone, so is the first user's ({st}, {str(r)[:100]})")


if __name__ == "__main__":
    run_lab(["mock"], run)
