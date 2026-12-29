#!/usr/bin/env python3
"""A question that is lost with a kept connection is asked once more, end to end.

A server may close a connection that it kept without saying so, just when the next request goes out
over it. The mock server "far" does that each time: it answers one request over each connection,
and closes it at the next one, without a word. "never" does so at the first request already.

  * Three files of "far", one after another, are all there. The ones that were lost are asked for
    again at once, with the same signature. So is a profile.
  * What changes something there is not sent again by this: a claim of a key goes out once and
    fails, and a transaction waits for the next try of its queue.
  * "never", where no connection was kept, is asked once.

Needs what scripts/fedlab.py needs. Takes a few seconds.

Usage: scripts/keptconnectiontest.py [--keep]
"""
import re
import time
from urllib.parse import quote

from fedlab import check, run_lab, wait_for
from remotemediatest import SMALL, fetch
from slowmediatest import Media, give

API = "/_matrix/client/v3"
# The pause of the queue before its second try (sender::MIN_RETRY).
PAUSE = 2


def closes_after(peer, answers):
    """The mock server answers so many requests over each connection, and closes it at the next.
    Gives the requests that it got: (method, path, signature, whether it answered, time)."""
    asked = []

    class Handler(peer.httpd.RequestHandlerClass):
        got = 0

        def parse_request(self):
            if not super().parse_request():
                return False
            self.got += 1
            answered = self.got <= answers
            with peer.lock:
                asked.append((self.command, self.path, self.headers.get("Authorization"), answered, time.monotonic()))
            if not answered:
                self.close_connection = True
            return answered

    peer.httpd.RequestHandlerClass = Handler
    return asked


def run(hs, peers):
    far, never = peers["far"], peers["never"]
    asked, refused = closes_after(far, 1), closes_after(never, 0)
    for peer in peers.values():
        Media(peer, give)
    far.routes.append((re.compile(r"/_matrix/federation/v1/query/profile\?"), lambda handler, m: handler.answer(200, {"displayname": "Eve"})))
    _, token = hs.register("alice")

    def of(what):
        """The requests with `what` in their path."""
        with far.lock:
            return [request for request in asked if what in request[1]]

    def file(peer, media_id):
        st, body, _, _ = fetch(hs, token, f"/_matrix/client/v1/media/download/{peer.name}/{media_id}")
        # The connection goes back to those that are kept.
        time.sleep(0.3)
        return st == 200 and body == SMALL or st

    def twice(requests):
        """Whether it was asked for twice, the same both times, and answered the second time."""
        return len(requests) == 2 and requests[0][:3] == requests[1][:3] and [r[3] for r in requests] == [False, True]

    print("-- questions")
    got = [file(far, f"file{n}") for n in range(3)]
    check(got == [True] * 3, f"three files of a server that closes its connections are all there ({got})")
    check(twice(of("file1")) and twice(of("file2")), f"those that were lost were asked for again, the same ({[r[3] for r in of('file1') + of('file2')]})")
    took = of("file1")[-1][4] - of("file1")[0][4]
    check(took < 1, f"at once ({took:.2f} s)")
    eve = f"@eve:{far.name}"
    st, r = hs.req("GET", f"{API}/profile/{quote(eve)}", None, token)
    check(st == 200 and r.get("displayname") == "Eve" and twice(of("query/profile")), f"and so is a profile ({st}, {r}, {[r[3] for r in of('query/profile')]})")

    print("-- what changes something")
    file(far, "file3")
    st, r = hs.req("POST", f"{API}/keys/claim", {"one_time_keys": {eve: {"DEV": "signed_curve25519"}}}, token)
    claims = [r[3] for r in of("user/keys/claim")]
    check(st == 200 and list(r["failures"]) == [far.name] and claims == [False], f"a claim that is lost goes out once ({st}, {r}, {claims})")

    st, r = hs.req("POST", f"{API}/createRoom", {"preset": "public_chat", "room_version": "11"}, token)
    assert st == 200, r
    room = r["room_id"]
    far.join(hs.fed, room, "rob")
    file(far, "file4")
    since = len(of("/send/"))
    st, r = hs.req("PUT", f"{API}/rooms/{quote(room)}/send/m.room.message/one", {"msgtype": "m.text", "body": "hello"}, token)
    assert st == 200, r
    there = lambda: [r for r in far.requests() if "hello" in r["raw"].decode()]
    wait_for(there, 15)
    sent = of("/send/")[since:]
    waited = sent[1][4] - sent[0][4] if len(sent) > 1 else 0
    check([r[3] for r in sent] == [False, True] and sent[0][1] == sent[1][1], f"a transaction that is lost is tried again under its own name ({[r[3] for r in sent]})")
    check(waited > PAUSE * 0.8 and len(there()) == 1, f"by its queue, after a pause ({waited:.1f} s)")

    print("-- a server that never answers")
    got = file(never, "file")
    files = [r for r in refused if "/media/" in r[1]]
    check(got == 502 and len(files) == 1, f"is asked for a file once ({got}, {len(files)})")


if __name__ == "__main__":
    run_lab(["far", "never"], run)
