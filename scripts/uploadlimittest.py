#!/usr/bin/env python3
"""The operator says how large a file may be, and how much a user may upload in a day.

With `[media] max_upload_mib = 2` and `max_upload_per_day_mib = 5`:

  * clients are told of the 2 MiB, and a larger file is refused with 413, whether it says so
    beforehand or not;
  * a user uploads 5 MiB in a day, together with what is still arriving; what would make it more is
    refused with 403 before it is sent, or as soon as it turns out to be. An upload that breaks off
    or is refused does not count, and another user has 5 MiB of their own;
  * a restart does not give a user more, and a file of the day before does not count;
  * an account that an administrator freed of the rate limits has no limit for a day.

Without the settings it is 100 MiB a file (scripts/remotemediatest.py), and no limit for a day.

Needs what scripts/fedlab.py needs. Takes a few seconds.

Usage: scripts/uploadlimittest.py [--keep]
"""
import time
from urllib.parse import quote

from fedlab import base, changed, check, run_lab, wait_for
from ownsendreadtest import request
from roomadminfedtest import admin
from uploadtest import MIB, answer, open_request, stored, upload

UPLOAD = "/_matrix/media/v3/upload"
DAY = 24 * 60 * 60


def run(hs, peers):
    # A day begins at midnight UTC, and this has to be over within one.
    if (left := DAY - time.time() % DAY) < 60:
        time.sleep(left + 1)
    _, a = hs.register("alice")
    _, b = hs.register("bob")
    _, operator = admin(hs)

    def refused(result, status, errcode):
        return result[0] == status and result[1].get("errcode") == errcode

    def chunked(token, mib):
        """An upload that does not say how large it is."""
        with open_request(hs, token, "POST", UPLOAD, None) as sock:
            for _ in range(mib):
                sock.sendall(b"100000\r\n" + bytes(MIB) + b"\r\n")
            sock.sendall(b"0\r\n\r\n")
            return answer(sock)

    def announced(token, mib):
        """The answer to an upload of which nothing is sent."""
        with open_request(hs, token, "POST", UPLOAD, mib * MIB) as sock:
            return answer(sock)

    print("-- a file")
    for path in ("/_matrix/client/v1/media/config", "/_matrix/media/v3/config"):
        told = request(hs, "GET", path, token=a)
        check(told == {"m.upload.size": 2 * MIB}, f"clients are told how large a file may be ({told})")
    r = announced(a, 3)
    check(refused(r, 413, "M_TOO_LARGE"), f"a larger one is refused before it is sent ({r})")
    r = chunked(a, 3)
    check(refused(r, 413, "M_TOO_LARGE"), f"or when it turns out to be ({r})")
    r = upload(hs, a, bytes(2 * MIB))
    check(r[0] == 200, f"one of that size is taken, and those before did not count ({r})")

    print("-- a day")
    arriving = open_request(hs, a, "POST", UPLOAD, 2 * MIB, first=bytes(MIB))
    check(wait_for(lambda: any("/.arriving/" in f for f in stored(hs)), 10), "a second one is arriving")
    r = announced(a, 2)
    check(refused(r, 403, "M_FORBIDDEN") and "5 MiB a day" in r[1]["error"], f"a third would make it more than 5 MiB ({r})")
    r = chunked(a, 2)
    check(refused(r, 403, "M_FORBIDDEN"), f"also when it does not say how large it is ({r})")
    r = upload(hs, b, bytes(2 * MIB))
    check(r[0] == 200, f"another user has 5 MiB of their own ({r})")
    arriving.close()
    check(wait_for(lambda: upload(hs, a, bytes(2 * MIB))[0] == 200, 10), "the second broke off, so there is room again")
    r = [upload(hs, a, bytes(MIB))[0], announced(a, 1)[0], upload(hs, a, b"small")[0]]
    check(r == [200, 403, 403], f"the 5 MiB are full, and there is no room for a small one either ({r})")

    hs.stop()
    hs.start()
    r = upload(hs, a, b"small")
    check(refused(r, 403, "M_FORBIDDEN"), f"nor after a restart ({r})")
    hs.stop()
    midnight = int(time.time() // DAY * DAY) * 1000
    changed(f"UPDATE {base('media')} SET uploaded_ts = {midnight - 1}")
    hs.start()
    r = upload(hs, a, bytes(2 * MIB))
    check(r[0] == 200, f"what was uploaded yesterday does not count ({r})")

    print("-- an account without rate limits")
    alice = quote(f"@alice:{hs.name}", safe="")
    request(hs, "POST", f"/_synapse/admin/v1/users/{alice}/override_ratelimit", {"messages_per_second": 0, "burst_count": 0}, operator)
    r = [upload(hs, a, bytes(2 * MIB))[0] for _ in range(3)] + [announced(a, 3)[0]]
    check(r == [200] * 3 + [413], f"has no limit for a day, and the same for a file ({r})")


if __name__ == "__main__":
    run_lab([], run, extra_config="[media]\nmax_upload_mib = 2\nmax_upload_per_day_mib = 5\n")
