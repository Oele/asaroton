#!/usr/bin/env python3
"""The server goes on when nobody reads its log.

The log of a server goes to journald, which stops reading it when it has to wait for its own disk.
What is in between holds a few hundred lines, and the server waited with the next one. Here a relay
stands in for journald, and is stopped for a while (tracker #543):

  * a few thousand requests are answered while it is stopped;
  * afterwards the log has a line for each of them, in their order;
  * the server ends when it is told to while the log stands still, and the last lines of a server
    that ends in the ordinary way are in the log.

Needs what scripts/fedlab.py needs. Takes about fifteen seconds.

Usage: scripts/stalledlogtest.py [--keep]     (--keep leaves the work directory and database)
"""
import http.client, os, re, signal, time

import fedlab
from fedlab import check, run_lab, wait_for

REQUESTS = 3000


def scenario(hs, peers):
    pid_file, relayed = os.path.join(hs.work, "relay.pid"), os.path.join(hs.work, "relayed.sh")
    with open(relayed, "w") as f:
        f.write(f'#!/bin/bash\nexec "{fedlab.BINARY}" "$@" > >(echo $BASHPID > "{pid_file}"; exec cat) 2>&1\n')
    os.chmod(relayed, 0o755)
    hs.stop()
    hs.start(binary=relayed)
    relay = int(open(pid_file).read())

    def ask(count, first=0):
        """The time that the slowest of these requests took; None when one is not answered."""
        connection, slowest = http.client.HTTPConnection("127.0.0.1", hs.client_port, timeout=10), 0
        for n in range(first, first + count):
            begin = time.monotonic()
            try:
                connection.request("GET", "/_matrix/client/versions", headers={"User-Agent": f"request-{n}-"})
                connection.getresponse().read()
            except TimeoutError:
                print(f"     request {n} was not answered")
                return None
            slowest = max(slowest, time.monotonic() - begin)
        return slowest

    def logged():
        return [int(n) for line in hs.log_lines("request-") for n in re.findall(r"request-(\d+)-", line)]

    check(ask(10) is not None and wait_for(lambda: logged() == list(range(10)), 5), "ten requests are in the log")
    os.kill(relay, signal.SIGSTOP)
    slowest = ask(REQUESTS, 10)
    check(slowest is not None and slowest < 2, f"{REQUESTS} requests are answered while nobody reads the log (the slowest took {slowest and round(slowest, 3)} s)")
    check(len(logged()) < REQUESTS, f"of which the log has {len(logged())} by then")
    os.kill(relay, signal.SIGCONT)
    check(wait_for(lambda: len(logged()) >= REQUESTS + 10, 10) and logged() == list(range(REQUESTS + 10)), f"and all of them once it is read again ({len(logged())})")

    os.kill(relay, signal.SIGSTOP)
    ask(REQUESTS, REQUESTS + 10)
    begin = time.monotonic()
    hs.proc.terminate()
    hs.proc.wait(20)
    took = time.monotonic() - begin
    os.kill(relay, signal.SIGCONT)
    check(took < 10, f"the server ends while the log stands still ({took:.1f} s)")
    hs.proc = None

    hs.start(binary=relayed)
    ask(5, 1_000_000)
    hs.stop()
    check(wait_for(lambda: logged()[-5:] == list(range(1_000_000, 1_000_005)), 5), "the last lines of a server that ends are in the log")
    hs.start()


if __name__ == "__main__":
    run_lab([], scenario)
