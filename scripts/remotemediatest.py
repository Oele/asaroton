#!/usr/bin/env python3
"""Remote media and thumbnails stay within bounds, end to end.

Starts a throwaway Asaroton and a mock homeserver that serves media, and checks that

  * ordinary remote media is fetched (over the authenticated endpoint and the legacy one) and
    cached;
  * one whose copy lost its bytes, as after a power failure, is fetched again, for a thumbnail too;
  * a file of up to 4 MiB is asked for once and a larger one a second time, and both come whole:
    over the authenticated endpoint, the legacy one and a redirect to another address, with the
    size announced (then nothing is read of a larger one the first time) and without;
  * a remote file of 100 MiB is fetched, and a larger one is refused with M_TOO_LARGE: at once when
    the size is announced, and after reading little more than that when it is not;
  * an image that declares enormous dimensions is not decoded for a thumbnail, whether it was
    uploaded here or comes from a remote server, while ordinary images are thumbnailed;
  * an upload as large as /media/config allows is taken, a larger one refused.

Needs what scripts/fedlab.py needs. Takes a few seconds.

Usage: scripts/remotemediatest.py [--keep]
"""
import json, os, random, re, struct, threading, time, urllib.error, urllib.parse, urllib.request, zlib
from http.server import BaseHTTPRequestHandler

from fedlab import SERVER_NAME, check, lab_http_server, run_lab

LIMIT = 100 * 1024 * 1024  # media::MAX_REMOTE_BYTES
MIB = 1024 * 1024
ELSEWHERE = "127.0.0.2"


def png(width, height, declared=None):
    """A PNG of width x height pixels; `declared` overrides the size its header claims."""

    def chunk(kind, data):
        return struct.pack(">I", len(data)) + kind + data + struct.pack(">I", zlib.crc32(kind + data))

    rows = b"".join(b"\x00" + b"".join(bytes((x % 256, y % 256, 128)) for x in range(width)) for y in range(height))
    w, h = declared or (width, height)
    return b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", struct.pack(">IIBBBBB", w, h, 8, 2, 0, 0, 0)) + chunk(b"IDAT", zlib.compress(rows)) + chunk(b"IEND", b"")


SMALL = png(64, 48)
BOMB = png(4, 4, declared=(40_000, 40_000))
# As large as a small file may be, and a little larger.
FITS = random.Random(1).randbytes(4 * MIB)
OVER = random.Random(2).randbytes(4 * MIB + 100 * 1024)


def elsewhere(peer):
    """The address to which the mock server redirects for some of its files."""

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *args):
            pass

        def do_GET(self):
            media_id = self.path.rsplit("/", 1)[1]
            peer.hits.append(("elsewhere", media_id))
            peer.send_sized(self, media_id, "application/octet-stream")

    server = lab_http_server(Handler, ELSEWHERE)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return f"http://{ELSEWHERE}:{server.server_address[1]}"


def serve_media(peer):
    """Teach the mock server to serve media, and count what it manages to send."""
    peer.sent = {}
    peer.hits = []
    peer.unread = []
    other = elsewhere(peer)

    def count(media_id, n):
        peer.sent[media_id] = peer.sent.get(media_id, 0) + n

    def endless(handler, media_id, content_type, preamble=b""):
        handler.send_response(200)
        handler.send_header("Content-Type", content_type)
        handler.send_header("Transfer-Encoding", "chunked")
        handler.end_headers()
        block = b"\x00" * MIB
        try:
            if preamble:
                handler.wfile.write(b"%x\r\n%s\r\n" % (len(preamble), preamble))
            while peer.sent.get(media_id, 0) < 4 * LIMIT:
                handler.wfile.write(b"%x\r\n%s\r\n" % (len(block), block))
                count(media_id, len(block))
        except OSError:
            pass
        handler.close_connection = True

    def send_sized(handler, media_id, content_type, before=b"", after=b""):
        """FITS or OVER, as the ID says. When it announces the size of OVER for the first time, it
        waits a while for the other side to hang up, and only then sends the file."""
        body = before + (OVER if "over" in media_id else FITS) + after
        announced = media_id.endswith("announced")
        try:
            handler.send_response(200)
            handler.send_header("Content-Type", content_type)
            handler.send_header("Connection", "close")
            handler.send_header(*(("Content-Length", str(len(body))) if announced else ("Transfer-Encoding", "chunked")))
            handler.end_headers()
            handler.wfile.flush()
            if announced and "over" in media_id and media_id not in peer.unread:
                handler.connection.settimeout(5)
                try:
                    gone = not handler.connection.recv(1)
                except TimeoutError:
                    gone = False
                except OSError:
                    gone = True
                if gone:
                    return peer.unread.append(media_id)
            for at in range(0, len(body), MIB):
                block = body[at:at + MIB]
                handler.wfile.write(block if announced else b"%x\r\n%s\r\n" % (len(block), block))
            if not announced:
                handler.wfile.write(b"0\r\n\r\n")
        except OSError:
            pass

    peer.send_sized = send_sized

    def authenticated(handler, m):
        media_id = m.group(1)
        peer.hits.append(("authenticated", media_id))
        boundary = "mock-boundary"
        head = f"--{boundary}\r\nContent-Type: application/json\r\n\r\n{{}}\r\n--{boundary}\r\n"
        if media_id == "authsmall":
            body = (head + 'Content-Type: image/png\r\nContent-Disposition: attachment; filename="small.png"\r\n\r\n').encode() + SMALL + f"\r\n--{boundary}--\r\n".encode()
            return handler.answer(200, body, None, f"multipart/mixed; boundary={boundary}")
        end = f"\r\n--{boundary}--\r\n".encode()
        if media_id.startswith("redirect"):
            body = f"{head}Location: {other}/{media_id}\r\n\r\n".encode() + end
            return handler.answer(200, body, None, f"multipart/mixed; boundary={boundary}")
        if media_id.startswith("authenticated"):
            return send_sized(handler, media_id, f"multipart/mixed; boundary={boundary}", (head + "Content-Type: application/octet-stream\r\n\r\n").encode(), end)
        if media_id == "largest":
            body = (head + "Content-Type: application/octet-stream\r\n\r\n").encode() + bytes(LIMIT) + end
            return handler.answer(200, body, None, f"multipart/mixed; boundary={boundary}")
        if media_id == "authendless":
            return endless(handler, media_id, f"multipart/mixed; boundary={boundary}", (head + "Content-Type: application/octet-stream\r\n\r\n").encode())
        handler.answer(404, {"errcode": "M_UNRECOGNIZED", "error": "no authenticated media here"})

    def legacy(handler, m):
        media_id = m.group(1)
        peer.hits.append(("legacy", media_id))
        if media_id == "small":
            return handler.answer(200, SMALL, {"Content-Disposition": 'attachment; filename="small.png"'}, "image/png")
        if media_id == "bomb":
            return handler.answer(200, BOMB, None, "image/png")
        if media_id == "announced":
            handler.send_response(200)
            handler.send_header("Content-Type", "application/octet-stream")
            handler.send_header("Content-Length", str(LIMIT + MIB))
            handler.end_headers()
            block = b"\x00" * MIB
            try:
                while peer.sent.get(media_id, 0) < LIMIT + MIB:
                    handler.wfile.write(block)
                    count(media_id, len(block))
            except OSError:
                pass
            handler.close_connection = True
            return None
        if media_id.startswith("legacy"):
            return send_sized(handler, media_id, "application/octet-stream")
        if media_id == "endless":
            return endless(handler, media_id, "application/octet-stream")
        handler.answer(404, {"errcode": "M_NOT_FOUND", "error": "mock"})

    peer.routes.append((re.compile(r"/_matrix/federation/v1/media/download/([^/?]+)"), authenticated))
    peer.routes.append((re.compile(r"/_matrix/media/v3/download/[^/]+/([^/?]+)"), legacy))


def fetch(hs, token, path):
    r = urllib.request.Request(hs.url + path)
    r.add_header("Authorization", "Bearer " + token)
    started = time.time()
    try:
        with urllib.request.urlopen(r, timeout=300) as resp:
            return resp.status, resp.read(), resp.headers.get("Content-Type"), time.time() - started
    except urllib.error.HTTPError as e:
        body = e.read()
        try:
            body = json.loads(body)
        except ValueError:
            pass
        return e.code, body, e.headers.get("Content-Type"), time.time() - started


def too_large(status, body, expected_status):
    return status == expected_status and isinstance(body, dict) and body.get("errcode") == "M_TOO_LARGE"


def run(hs, peers):
    peer = peers["media"]
    serve_media(peer)
    _, token = hs.register("alice")
    download = f"/_matrix/client/v1/media/download/{peer.name}"
    thumbnail = f"/_matrix/client/v1/media/thumbnail/{peer.name}"

    # ---- ordinary media
    st, body, ct, _ = fetch(hs, token, f"{download}/small")
    check(st == 200 and body == SMALL and ct == "image/png", f"a remote file is fetched over the legacy endpoint ({st})")
    st, body, _, _ = fetch(hs, token, f"{download}/small")
    check(st == 200 and body == SMALL and peer.hits.count(("legacy", "small")) == 1, "and served from the cache the second time")
    st, body, ct, _ = fetch(hs, token, f"{download}/authsmall")
    check(st == 200 and body == SMALL and ct == "image/png", f"a remote file is fetched over the authenticated endpoint ({st})")
    st, body, ct, _ = fetch(hs, token, f"{thumbnail}/small?width=32&height=32&method=crop")
    check(st == 200 and ct == "image/png" and body[:4] == b"\x89PNG", f"a remote image is thumbnailed ({st})")

    # ---- a copy that lost its bytes
    copy = next(os.path.join(d, "small") for d, _, names in os.walk(os.path.join(hs.work, "data", "media")) if "small" in names)
    for what, path in [("fetched", f"{download}/small"), ("thumbnailed", f"{thumbnail}/small?width=96&height=96&method=crop")]:
        os.truncate(copy, 10)
        before = peer.hits.count(("legacy", "small"))
        st, body, _, _ = fetch(hs, token, path)
        again = peer.hits.count(("legacy", "small")) - before
        check(st == 200 and (body == SMALL or what == "thumbnailed") and again == 1 and os.path.getsize(copy) == len(SMALL),
              f"a copy that is not whole is fetched again when it is to be {what} ({st}, {len(body)} bytes, {again} times)")
    st, body, _, _ = fetch(hs, token, f"{download}/small")
    check(st == 200 and body == SMALL and peer.hits.count(("legacy", "small")) == 3, "and then served from the cache again")

    # ---- small and large files
    logged = os.path.getsize(hs.log)
    for way, requests in [("authenticated", ["authenticated"]), ("legacy", ["authenticated", "legacy"]), ("redirect", ["authenticated", "elsewhere"])]:
        for size, file, times in [("fits", FITS, 1), ("over", OVER, 2)]:
            for known in ["announced", "chunked"]:
                media_id = f"{way}-{size}-{known}"
                st, body, _, took = fetch(hs, token, f"{download}/{media_id}")
                hits = [how for how, asked in peer.hits if asked == media_id]
                check(st == 200 and body == file and hits == requests * times,
                      f"{way}, {len(file)} bytes, {known}: comes whole, asked for {'once' if times == 1 else 'twice'} ({st}, {len(body)} bytes, {hits}, {took:.1f} s)")
        check(f"{way}-over-announced" in peer.unread, "and nothing was read of the larger one the first time, as its size was announced")
    st, body, _, took = fetch(hs, token, f"{download}/largest")
    check(st == 200 and body == bytes(LIMIT), f"one as large as allowed comes too ({st}, {len(body)} bytes, {took:.1f} s)")
    del body
    with open(hs.log) as log:
        log.seek(logged)
        said = [line for line in log if re.search(r"\b(WARN|ERROR)\b", line) and "media" in line]
    check(not said, f"and the log has no fault for any of them ({said[:3]})")

    # ---- too large
    st, body, _, took = fetch(hs, token, f"{download}/announced")
    sent = peer.sent.get("announced", 0)
    check(too_large(st, body, 502), f"a remote file announced as larger than the limit is refused ({st} {body if isinstance(body, dict) else ''})")
    # The system takes up to 20 MiB from the other server before this one hangs up.
    check(sent <= (4 + 16) * MIB and took < 5, f"without reading it ({sent // MIB} MiB sent, {took:.1f} s)")
    check(peer.hits.count(("legacy", "announced")) == 1, f"or asking for it again ({peer.hits.count(('legacy', 'announced'))} times)")

    for media_id, how in [("endless", "the legacy endpoint"), ("authendless", "the authenticated endpoint")]:
        st, body, _, took = fetch(hs, token, f"{download}/{media_id}")
        sent = peer.sent.get(media_id, 0)
        check(too_large(st, body, 502), f"an endless file over {how} is refused ({st} {body if isinstance(body, dict) else ''})")
        # Twice what is on its way when the server hangs up, and 4 MiB of the first request.
        check(LIMIT <= sent <= LIMIT + (4 + 2 * 16) * MIB, f"after reading little more than the limit ({sent // MIB} MiB sent, {took:.1f} s)")
        st, body, _, _ = fetch(hs, token, f"{download}/{media_id}")
        check(st != 200, "and nothing of it was cached")

    # ---- images that claim to be enormous
    st, body, _, took = fetch(hs, token, f"{thumbnail}/bomb?width=96&height=96&method=crop")
    check(too_large(st, body, 502) and took < 3, f"a remote image declaring 40000x40000 pixels is not thumbnailed ({st}, {took:.2f} s)")

    def upload(data, name):
        r = urllib.request.Request(hs.url + f"/_matrix/media/v3/upload?filename={name}", data=data, method="POST")
        r.add_header("Authorization", "Bearer " + token)
        r.add_header("Content-Type", "image/png")
        with urllib.request.urlopen(r, timeout=30) as resp:
            return json.loads(resp.read())["content_uri"].rsplit("/", 1)[1]

    local = f"/_matrix/client/v1/media/thumbnail/{SERVER_NAME}"
    st, body, _, took = fetch(hs, token, f"{local}/{upload(BOMB, 'bomb.png')}?width=96&height=96&method=crop")
    check(too_large(st, body, 413) and took < 3, f"an uploaded image declaring 40000x40000 pixels is not thumbnailed ({st}, {took:.2f} s)")
    st, body, ct, _ = fetch(hs, token, f"{local}/{upload(png(640, 480), 'ok.png')}?width=320&height=240&method=scale")
    check(st == 200 and ct == "image/png" and body[:4] == b"\x89PNG", f"an ordinary uploaded image is thumbnailed ({st})")

    # ---- uploads up to the limit /media/config gives (tracker #154: above 64 MiB they failed)
    def upload_status(size):
        r = urllib.request.Request(hs.url + "/_matrix/media/v3/upload?filename=big.bin", data=b"\0" * size, method="POST")
        r.add_header("Authorization", "Bearer " + token)
        r.add_header("Content-Type", "application/octet-stream")
        try:
            with urllib.request.urlopen(r, timeout=120) as resp:
                return resp.status
        except urllib.error.HTTPError as e:
            return e.code
        except (urllib.error.URLError, ConnectionError):
            return 0  # the server closed the connection before reading it all

    st, body, _, _ = fetch(hs, token, "/_matrix/client/v1/media/config")
    check(st == 200 and body and json.loads(body).get("m.upload.size") == LIMIT, f"/media/config gives {LIMIT // MIB} MiB")
    got = upload_status(70 * MIB), upload_status(LIMIT + 1)
    check(got == (200, 413), f"an upload of 70 MiB is taken, one over the limit refused ({got})")
    check(hs.proc.poll() is None, "the server is still running")


if __name__ == "__main__":
    run_lab(["media"], run, f'allowed_internal_ranges = ["{ELSEWHERE}"]')
