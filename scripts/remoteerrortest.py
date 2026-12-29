#!/usr/bin/env python3
"""An error answer from another server costs little, however large it is.

Asaroton read an error answer to a federation request as far as the endpoint's limit allowed
(64 MiB for a query, 512 MiB for a join), kept all of it in the error (whose text, in any log
line about it, held all of it too), and parsed it as a JSON value to find a Matrix error code:
a 24 MiB answer took 922 MB more memory for a moment (tracker #156). The
lab: a mock server `big` that answers profile queries for `@huge` with a 500 whose body is a
24 MiB JSON array of zeros, and those for `@gone` with an ordinary 404 `M_NOT_FOUND`. A client
on the homeserver asks for both profiles, measuring the server's peak memory around each:

  * the large error costs little memory, and is not read to its end;
  * no line of the server's log is longer than 4 KiB (a guard: this path logged none before
    either; the error's text is shortened, see the unit test in asaroton-federation's error.rs);
  * an ordinary remote error still reaches the client as it was (404 `M_NOT_FOUND`).

Needs what scripts/fedlab.py needs. Takes a few seconds.

Usage: scripts/remoteerrortest.py [--keep]     (--keep leaves the work directory and database)
"""
import re, time, urllib.parse

from fedlab import check, run_lab

MIB = 1024 * 1024
SIZE = 24 * MIB
q = urllib.parse.quote


def main():
    run_lab(["big"], run)


def run(hs, peers):
    big = peers["big"]
    sent = {"bytes": 0}

    def serve_profile(handler, m):
        user = urllib.parse.unquote(m.group(1))
        if user != f"@huge:{big.name}":
            return handler.answer(404, {"errcode": "M_NOT_FOUND", "error": "no such user here"})
        handler.send_response(500)
        handler.send_header("Content-Type", "application/json")
        handler.send_header("Content-Length", str(SIZE))
        handler.end_headers()
        chunk = b"0," * (16 * 1024)
        try:
            # "[0,0,...,0   ]", exactly SIZE bytes: valid JSON, as a JSON value many times that.
            handler.wfile.write(b"[")
            written = 1
            while written + len(chunk) + 2 <= SIZE:
                handler.wfile.write(chunk)
                written += len(chunk)
                sent["bytes"] = written
            handler.wfile.write(b"0" + b" " * (SIZE - written - 2) + b"]")
            sent["bytes"] = SIZE
        except (BrokenPipeError, ConnectionResetError):
            pass  # the server stopped reading

    big.routes.append((re.compile(r"/_matrix/federation/v1/query/profile\?(?:.*&)?user_id=([^&]+)"), serve_profile))

    alice, a = hs.register("alice")
    pid = hs.proc.pid

    def peak_mb():
        for line in open(f"/proc/{pid}/status"):
            if line.startswith("VmHWM"):
                return int(line.split()[1]) // 1024
        return 0

    def profile(user):
        with open(f"/proc/{pid}/clear_refs", "w") as f:
            f.write("5")
        before = peak_mb()
        started = time.time()
        st, r = hs.req("GET", f"/_matrix/client/v3/profile/{q(user)}", None, a)
        return st, r, peak_mb() - before, time.time() - started

    log = open(hs.log, errors="replace")
    log.seek(0, 2)
    st, r, grew, took = profile(f"@huge:{big.name}")
    check(st >= 400, f"a profile whose server answers a 24 MiB error is an error ({st}, {took:.1f} s)")
    check(grew < 64, f"and costs little memory (peak +{grew} MB)")
    time.sleep(0.5)
    check(sent["bytes"] < 16 * MIB, f"the error was not read to its end ({sent['bytes'] // MIB} of {SIZE // MIB} MiB sent)")
    # Not those of the start: a slow disk has whole migrations in the log.
    longest = max((len(line) for line in log), default=0)
    check(longest <= 4096, f"no log line is longer than 4 KiB (longest {longest} bytes)")

    st, r, grew, _ = profile(f"@gone:{big.name}")
    check(st == 404 and r.get("errcode") == "M_NOT_FOUND", f"an ordinary remote error reaches the client as it was ({st}, {r})")


if __name__ == "__main__":
    main()
