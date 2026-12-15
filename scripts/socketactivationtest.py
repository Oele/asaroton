#!/usr/bin/env python3
"""Socket activation: a restart (a deploy) without refused requests.

Without it, nothing listens on the server's port while it restarts: every request in those
seconds is refused, and the proxy in front answers 502. With an `asaroton.socket` unit, systemd
holds the listening socket and hands it to each process of the service, so a request made in
between waits in the queue and the next process answers it. On a throwaway server, with the
client port's socket held by this script as systemd would hold it:

  * without such a socket (as before), a request made during a restart is refused;
  * with one, the server serves on it and says so ("socket from systemd"), while the
    federation listener, which has none, binds its port itself as before;
  * a request made during a restart waits and gets its answer from the next process.

Needs what scripts/fedlab.py needs. Takes about fifteen seconds.

Usage: scripts/socketactivationtest.py [--keep]     (--keep leaves the work directory and database)
"""
import fcntl, socket, threading, time, urllib.request

from fedlab import check, run_lab


def main():
    run_lab(["unused"], run)


def request(url):
    """GET /versions: (status or error, seconds taken)."""
    start = time.time()
    try:
        with urllib.request.urlopen(url + "/_matrix/client/versions", timeout=30) as r:
            return r.status, time.time() - start
    except Exception as e:
        return f"{type(e).__name__}: {e}", time.time() - start


def during_restart(hs, gap):
    """Stops the server, makes a request, and starts the server again `gap` seconds later.
    Returns the request's outcome."""
    hs.stop()
    out = {}
    asking = threading.Thread(target=lambda: out.update(got=request(hs.url)))
    asking.start()
    time.sleep(gap)
    hs.start()
    asking.join(40)
    return out.get("got")


def run(hs, peers):
    got = during_restart(hs, 1.5)
    check(got is not None and "refused" in str(got[0]).lower(), f"without socket activation, a request during a restart is refused ({got})")

    # The client port's socket, held here as systemd holds it for asaroton.socket.
    hs.stop()
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as held:
        held.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        held.bind(("127.0.0.1", hs.client_port))
        held.listen(128)
        hs.client_socket = held
        hs.start()
        lines = hs.log_lines("listening (http)")
        client = [line for line in lines if "name=client" in line]
        federation = [line for line in lines if "name=federation" in line]
        check(bool(client) and "socket from systemd" in client[-1], f"the client listener serves on the socket it was given ({client[-1:]})")
        check(bool(federation) and "bound here" in federation[-1], f"the federation listener, given none, binds its port itself ({federation[-1:]})")

        # A busy lab can hand the same listener to the next process on a two-digit fd.
        fd = fcntl.fcntl(held, fcntl.F_DUPFD_CLOEXEC, 10)
        with socket.socket(fileno=fd) as duplicate:
            hs.client_socket = duplicate
            got = during_restart(hs, 1.5)
        check(got is not None and got[0] == 200 and got[1] >= 1.4, f"with fd {fd}, a request during a restart waits and is answered by the next process ({got})")


if __name__ == "__main__":
    main()
