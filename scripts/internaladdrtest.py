#!/usr/bin/env python3
"""Federation does not go to internal addresses.

Anyone can make a homeserver contact a server name: ask it for the profile of a user there,
invite one, or send it a request that names an unknown origin. Asaroton went wherever the name
led, internal addresses included: a name that is a private address (127.0.0.1:PORT, 10.0.0.5)
or that resolves to one (localhost:PORT), or a .well-known that redirects there, made it connect
to services on its own host or network (tracker #144, after Synapse's GHSA-v936). URL previews
and push gateways were already held to public addresses; federation is now held to the same
rules, with the same exemption (`allowed_internal_ranges`). On a throwaway server, with a "trap"
on a local port that counts the connections made to it:

  * asking for the profile of a user on 127.0.0.1:TRAP makes no connection to the trap;
  * nor for one on localhost:TRAP (a name that resolves to an internal address);
  * nor for one on another spelling of the address (127.1:TRAP, 2130706433:TRAP, a dot at the end);
  * the mock server, at an internal address but listed in `insecure_http_servers`, is still
    reached: its user joins a room and a message reaches it;
  * with 127.0.0.0/8 in `allowed_internal_ranges`, the same profile lookups do reach the trap
    (so the trap would have seen them).

Not covered here: a .well-known that redirects to an internal address, and the limit on the
.well-known answer. Both are fetched from port 443 of a name without a port, which this lab
cannot serve; the redirect rules are the ones URL previews use (previewtest.py).

Needs what scripts/fedlab.py needs. Takes about twenty seconds.

Usage: scripts/internaladdrtest.py [--keep]     (--keep leaves the work directory and database)
"""
import socket, threading, time, urllib.parse

from fedlab import check, on_lab_port, run_lab, wait_for

q = urllib.parse.quote


class Trap:
    """A TCP listener on 127.0.0.1 that counts connections and closes them."""

    def __init__(self):
        def listen(port):
            sock = socket.socket()
            try:
                sock.bind(("127.0.0.1", port))
            except OSError:
                sock.close()
                raise
            return sock

        self.sock = on_lab_port(listen)
        self.sock.listen(16)
        self.port = self.sock.getsockname()[1]
        self.count = 0
        threading.Thread(target=self.serve, daemon=True).start()

    def serve(self):
        while True:
            try:
                conn, _ = self.sock.accept()
            except OSError:
                return
            self.count += 1
            conn.close()


def main():
    run_lab(["remote"], run)


def run(hs, peers):
    remote = peers["remote"]
    trap = Trap()
    alice, a = hs.register("alice")

    def one(server):
        """Ask for the profile of a user on `server`; the connections the trap saw meanwhile.
        A fresh user each time: answers are cached."""
        before = trap.count
        hs.req("GET", f"/_matrix/client/v3/profile/{q(f'@u{time.time_ns()}:{server}')}", None, a)
        time.sleep(1)
        return trap.count - before

    seen = one(f"127.0.0.1:{trap.port}")
    check(seen == 0, f"a profile on 127.0.0.1:TRAP makes no connection to the trap ({seen})")
    seen = one(f"localhost:{trap.port}")
    check(seen == 0, f"nor one on localhost:TRAP, a name that resolves to an internal address ({seen})")

    for form in ("127.1", "2130706433", "0x7f000001", "0177.0.0.1", "127.0.0.1."):
        seen = one(f"{form}:{trap.port}")
        check(seen == 0, f"nor one on {form}:TRAP, the same address in another spelling ({seen})")

    st, r = hs.req("POST", "/_matrix/client/v3/createRoom", {"preset": "public_chat", "room_version": "11"}, a)
    assert st == 200, r
    room = r["room_id"]
    bob = remote.join(hs.fed, room, "bob")
    since = len(remote.requests())
    st, r = hs.req("PUT", f"/_matrix/client/v3/rooms/{q(room)}/send/m.room.message/m1", {"msgtype": "m.text", "body": "to the mock"}, a)
    arrived = st == 200 and wait_for(lambda: any(b"to the mock" in x["raw"] for x in remote.requests(since)), 5, 0.1)
    check(arrived, f"the mock server in insecure_http_servers is still reached ({bob} joined, message {st})")

    hs.stop()
    hs.start(federation_extra='allowed_internal_ranges = ["127.0.0.0/8"]\n')
    alice, a = hs.register("alice2")
    seen = one(f"127.0.0.1:{trap.port}") + one(f"localhost:{trap.port}")
    check(seen >= 2, f"with 127.0.0.0/8 exempted the same lookups reach the trap ({seen} connections)")
    check(hs.proc.poll() is None, "the server is still running")


if __name__ == "__main__":
    main()
