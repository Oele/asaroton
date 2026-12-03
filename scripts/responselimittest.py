#!/usr/bin/env python3
"""An answer from another server is read only up to a limit.

asaroton read the answers to most of its federation requests whole, with no limit, so a server
could stream for as long as the timeout allowed and fill memory (tracker #139). On a throwaway
server, with a mock server answering profile queries (an ordinary request, limited to 64 MiB):

  * an answer that announces 80 MiB is refused without being read;
  * one streamed without a length is cut off after the limit: the mock cannot write all
    100 MiB, and the client gets an error, not an 80-MiB display name;
  * a small answer still comes through, and the server is still running.

Needs what scripts/fedlab.py needs. Takes about ten seconds.

Usage: scripts/responselimittest.py [--keep]     (--keep leaves the work directory and database)
"""
import re, urllib.parse

from fedlab import check, run_lab

MIB = 1024 * 1024
q = urllib.parse.quote


def main():
    run_lab(["big"], run)


def run(hs, peers):
    big = peers["big"]
    written = {"streamed": 0}

    def profile(handler, m):
        user = urllib.parse.parse_qs(urllib.parse.urlparse(handler.path).query).get("user_id", [""])[0]
        if user.startswith("@announced:"):
            return handler.answer(200, b'{"displayname":"' + b"a" * (80 * MIB) + b'"}')
        if user.startswith("@streamed:"):
            handler.close_connection = True
            try:
                handler.send_response(200)
                handler.send_header("Content-Type", "application/json")
                handler.send_header("Connection", "close")
                handler.end_headers()
                handler.wfile.write(b'{"displayname":"')
                chunk = b"a" * MIB
                for _ in range(100):
                    handler.wfile.write(chunk)
                    written["streamed"] += len(chunk)
                handler.wfile.write(b'"}')
                handler.wfile.flush()
            except (BrokenPipeError, ConnectionResetError):
                pass
            return None
        return handler.answer(200, {"displayname": "Small"})

    big.routes.append((re.compile(r"/_matrix/federation/v1/query/profile"), profile))
    alice, a = hs.register("alice")

    def ask(localpart):
        st, r = hs.req("GET", f"/_matrix/client/v3/profile/{q(f'@{localpart}:{big.name}')}/displayname", None, a)
        return st, len(r.get("displayname") or "")

    st, length = ask("announced")
    check(st != 200 and length == 0, f"an answer announcing 80 MiB is refused ({st}, a name of {length} bytes)")
    st, length = ask("streamed")
    check(st != 200 and length == 0, f"one streamed without a length is cut off ({st}, a name of {length} bytes)")
    check(written["streamed"] < 100 * MIB, f"before the mock could write it all ({written['streamed'] // MIB} of 100 MiB)")
    st, r = hs.req("GET", f"/_matrix/client/v3/profile/{q(f'@small:{big.name}')}/displayname", None, a)
    check(st == 200 and r.get("displayname") == "Small", f"a small answer still comes through ({st} {r})")
    check(hs.proc.poll() is None, "the server is still running")


if __name__ == "__main__":
    main()
