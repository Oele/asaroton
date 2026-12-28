#!/usr/bin/env python3
"""A server that is slow with its files does not hold up the files of other servers.

Three mock servers have media. "good" gives a file at once, "silent" takes a request and answers
nothing, "drip" sends its file a byte at a time. A user asks for ten files of "silent" and one
of "drip", and then for one of "good".

  * That of "good" is there at once, and "silent" is asked for eight files at the same time.
  * Who brings nothing, or hardly anything, for thirty seconds is given up, and is not asked for the
    same file again at the older endpoint. The other files of that server fail with it, without a
    request.
  * Half a minute later the server is asked again, and works.
  * A server that only has the older endpoint still gives its files, and one that says that it is
    too busy is not asked for the same file twice.
  * Of files over 4 MiB, three come from one server at the same time. Those that wait for that take
    no place from its small files.

Needs what scripts/fedlab.py needs. Takes about seventy seconds.

Usage: scripts/slowmediatest.py [--keep]
"""
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor

from fedlab import check, run_lab, wait_for
from remotemediatest import SMALL, fetch

AUTHENTICATED = re.compile(r"/_matrix/federation/v1/media/download/([^/?]+)")
LEGACY = re.compile(r"/_matrix/media/v3/download/[^/]+/([^/?]+)")
FILES = 10
AT_ONCE = 8
LARGE_AT_ONCE = 3
QUIET = 30


class Media:
    """What a mock server does with requests for its files, and which it got."""

    def __init__(self, peer, serve):
        self.lock = threading.Lock()
        self.asked, self.under_way, self.most = [], 0, 0
        self.serve = serve
        peer.routes.append((AUTHENTICATED, lambda handler, m: self.answer(handler, "authenticated", m.group(1))))
        peer.routes.append((LEGACY, lambda handler, m: self.answer(handler, "legacy", m.group(1))))

    def answer(self, handler, endpoint, media_id):
        with self.lock:
            self.asked.append((endpoint, media_id))
            self.under_way += 1
            self.most = max(self.most, self.under_way)
        try:
            self.serve(handler, endpoint, media_id)
        finally:
            with self.lock:
                self.under_way -= 1


def give(handler, endpoint, media_id):
    if endpoint == "legacy":
        return handler.answer(200, SMALL, None, "image/png")
    head = b"--b\r\nContent-Type: application/json\r\n\r\n{}\r\n--b\r\nContent-Type: image/png\r\n\r\n"
    handler.answer(200, head + SMALL + b"\r\n--b--\r\n", None, "multipart/mixed; boundary=b")


def older(handler, endpoint, media_id):
    if endpoint == "legacy":
        return give(handler, endpoint, media_id)
    handler.answer(404, {"errcode": "M_UNRECOGNIZED", "error": "Unrecognized request"})


def busy(handler, endpoint, media_id):
    handler.answer(503, {"errcode": "M_UNKNOWN", "error": "too busy"})


def run(hs, peers):
    _, token = hs.register("alice")
    over = threading.Event()

    def nothing(handler, endpoint, media_id):
        over.wait(100)
        handler.close_connection = True

    def drip(handler, endpoint, media_id):
        handler.send_response(200)
        handler.send_header("Content-Type", "multipart/mixed; boundary=b")
        handler.send_header("Content-Length", "1000")
        handler.end_headers()
        try:
            for _ in range(200):
                handler.wfile.write(b"-")
                handler.wfile.flush()
                if over.wait(0.5):
                    break
        except OSError:
            pass
        handler.close_connection = True

    good, silent, dripping = Media(peers["good"], give), Media(peers["silent"], nothing), Media(peers["drip"], drip)

    def file(label, media_id):
        return fetch(hs, token, f"/_matrix/client/v1/media/download/{peers[label].name}/{media_id}")

    with ThreadPoolExecutor(FILES + 1) as pool:
        try:
            began = time.time()
            asked = [pool.submit(file, "silent", f"file{n}") for n in range(FILES)]
            dripped = pool.submit(file, "drip", "file")
            wait_for(lambda: silent.under_way >= AT_ONCE and dripping.under_way, 10)
            time.sleep(1)
            st, body, _, took = file("good", "one")
            check(st == 200 and body == SMALL and took < 5, f"the file of another server does not wait for the slow ones ({st}, {took:.1f} s)")
            check(silent.most == AT_ONCE, f"one server is asked for {silent.most} files at once")
            answers = [answer.result() for answer in asked]
            took = time.time() - began
            check({st for st, *_ in answers} == {502}, f"files of which nothing comes are given up ({sorted({st for st, *_ in answers})})")
            check(QUIET - 2 < took < QUIET + 10, f"after {took:.0f} s, all {FILES} of them")
            check(len(silent.asked) == AT_ONCE and {how for how, _ in silent.asked} == {"authenticated"},
                  f"with one request for each of the first {AT_ONCE}, and none for the others ({silent.asked})")
            st, body, _, took = dripped.result()
            check(st == 502 and QUIET - 2 < took < QUIET + 10, f"and so is one that comes a byte at a time ({st}, {took:.0f} s)")
            check(dripping.asked == [("authenticated", "file")], f"which is not asked for in another way ({dripping.asked})")
        finally:
            over.set()

    silent.serve = give
    st, _, _, took = file("silent", "file0")
    check(st == 502 and took < 2 and len(silent.asked) == AT_ONCE, f"right after it the server is not asked ({st}, {took:.1f} s)")
    time.sleep(QUIET)
    st, body, _, took = file("silent", "file0")
    check(st == 200 and body == SMALL, f"and half a minute later it is, and works ({st}, {took:.1f} s)")
    st, body, _, _ = file("silent", "file1")
    check(st == 200 and body == SMALL, f"for the next file at once ({st})")

    good.serve = older
    st, body, _, _ = file("good", "two")
    check(st == 200 and body == SMALL and good.asked[1:] == [("authenticated", "two"), ("legacy", "two")], f"a server with only the older endpoint gives its files ({st}, {good.asked[1:]})")
    good.serve = busy
    st, _, _, _ = file("good", "three")
    check(st == 502 and good.asked[3:] == [("authenticated", "three")], f"one that is too busy is asked once ({st}, {good.asked[3:]})")
    good.serve = give
    st, _, _, _ = file("good", "three")
    check(st == 200, f"and may be asked again right away ({st})")

    hung_up = threading.Event()

    def large(handler, endpoint, media_id):
        """Announces 5 MiB, and sends nothing of it to who asks for it a second time."""
        if not media_id.startswith("large"):
            return give(handler, endpoint, media_id)
        handler.close_connection = True
        again = good.asked.count((endpoint, media_id)) > 1
        handler.send_response(200)
        handler.send_header("Content-Type", "multipart/mixed; boundary=b")
        handler.send_header("Content-Length", str(5 * 1024 * 1024))
        handler.end_headers()
        handler.wfile.flush()
        if again:
            hung_up.wait(100)

    good.serve = large
    with ThreadPoolExecutor(FILES) as pool:
        try:
            asked = [pool.submit(file, "good", f"large{n}") for n in range(FILES)]
            begun = lambda: [media_id for _, media_id in good.asked if media_id.startswith("large")]
            wait_for(lambda: len(begun()) >= FILES + LARGE_AT_ONCE, 10)
            time.sleep(1)
            check(len(set(begun())) == FILES and len(begun()) == FILES + LARGE_AT_ONCE,
                  f"of {len(set(begun()))} large files {len(begun()) - FILES} are asked for again at the same time")
            st, body, _, took = file("good", "four")
            check(st == 200 and body == SMALL and took < 5, f"and a small one of that server does not wait for them ({st}, {took:.1f} s)")
        finally:
            hung_up.set()
        answers = sorted({answer.result()[0] for answer in asked})
        check(answers == [502], f"the large ones fail when it hangs up ({answers})")


if __name__ == "__main__":
    run_lab(["good", "silent", "drip"], run)
