#!/usr/bin/env python3
"""Other servers' media is fetched once at a time, and its copies here keep to a size.

A copy of another server's media was kept for good, with no limit on how much they took, and
every request for a file not here yet fetched it, as many times at once as it was asked for:
anyone on the server could fill its disk, or its memory, by asking for other servers' large
files (tracker #152). Now one fetch per file runs at a time (the others wait and are answered
from its copy), and when the copies take more than `media.remote_cache_max_mib` those fetched
longest ago are removed, to be fetched again when asked for. On a throwaway server with a limit
of 1 MiB, and a mock server with eight files of 300 KiB:

  * ten requests at once for the first file all get it, and the mock is asked for it once;
  * after alice has fetched all eight (2.4 MiB), the first is fetched from the mock again when
    asked for (it was removed), while the last is still served from the copy;
  * every answer holds the file's own bytes;
  * fifteen users' worth of requests for one file of 60 MiB, whose clients do not read on, do not
    hold it in memory each;
  * a file whose server gives it a type of 300 kB is served, and kept, without that type;
  * a copy that has a record but no file any more is fetched again, for a thumbnail as well.

Needs what scripts/fedlab.py needs. Takes a few seconds.

Usage: scripts/mediacachetest.py [--keep]     (--keep leaves the work directory and database)
"""
import os, pathlib, socket, struct, threading, time, urllib.error, urllib.request, zlib

from fedlab import check, run_lab

KIB = 1024


def png():
    """A picture of 64 by 64."""
    def chunk(kind, data):
        return struct.pack(">I", len(data)) + kind + data + struct.pack(">I", zlib.crc32(kind + data))
    rows = b"".join(b"\0" + bytes([n, 0, 0]) * 64 for n in range(64))
    return b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", struct.pack(">IIBBBBB", 64, 64, 8, 2, 0, 0, 0)) + chunk(b"IDAT", zlib.compress(rows)) + chunk(b"IEND", b"")


def main():
    run_lab(["mock"], run, federation_extra='allowed_internal_ranges = ["127.0.0.0/8"]\n',
            extra_config="[media]\nremote_cache_max_mib = 1\n")


def fetch(hs, token, path, ctype=False):
    r = urllib.request.Request(hs.url + path)
    r.add_header("Authorization", "Bearer " + token)
    try:
        with urllib.request.urlopen(r, timeout=60) as resp:
            return (resp.status, resp.read(), resp.headers["Content-Type"]) if ctype else (resp.status, resp.read())
    except urllib.error.HTTPError as e:
        return (e.code, e.read(), None) if ctype else (e.code, e.read())


def resident(hs):
    """What the server's own memory takes, in MiB, without files that are mapped."""
    with open(f"/proc/{hs.proc.pid}/status") as f:
        return next(int(line.split()[1]) for line in f if line.startswith("RssAnon")) // 1024


def run(hs, peers):
    mock = peers["mock"]
    files = {f"f{n}": ("application/octet-stream", os.urandom(300 * KIB)) for n in range(8)}
    mock.serve_media(files)
    alice, a = hs.register("alice")

    def download(media_id):
        return fetch(hs, a, f"/_matrix/client/v1/media/download/{mock.name}/{media_id}")

    def asked(media_id):
        return sum(1 for p in mock.media_asked() if p.endswith(f"/{media_id}"))

    results = [None] * 10

    def one(i):
        results[i] = download("f0")

    threads = [threading.Thread(target=one, args=(i,)) for i in range(10)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    check(all(r and r[0] == 200 and r[1] == files["f0"][1] for r in results),
          f"ten requests at once for one file all get it ({sorted({r[0] for r in results if r})})")
    check(asked("f0") == 1, f"and the mock is asked for it once ({asked('f0')})")

    for n in range(1, 8):
        st, body = download(f"f{n}")
        assert st == 200 and body == files[f"f{n}"][1], (n, st)
    # The copies are held to their size in the background, just after a fetch.
    until = time.monotonic() + 10
    while not hs.log_lines("the copies of media were over their size") and time.monotonic() < until:
        time.sleep(0.1)
    before = asked("f0"), asked("f7")
    st0, body0 = download("f0")
    st7, body7 = download("f7")
    check(st0 == 200 and body0 == files["f0"][1] and asked("f0") == before[0] + 1,
          f"over the limit, the first file was removed: fetched again ({st0}, asked {asked('f0')} times)")
    files["typed"] = ("image/" + "x" * 300_000, b"tiny")
    for kept in ("fetched", "from its copy"):
        st, body, ctype = fetch(hs, a, f"/_matrix/client/v1/media/download/{mock.name}/typed", ctype=True)
        check((st, body, ctype) == (200, b"tiny", "application/octet-stream") and asked("typed") == 1,
              f"a file with a type of 300 kB loses it, {kept} ({st}, {body}, {str(ctype)[:60]})")
    check(st7 == 200 and body7 == files["f7"][1] and asked("f7") == before[1],
          f"the last is served from its copy ({st7}, asked {asked('f7')} times)")

    files["lost"] = ("image/png", png())
    for path in ("download", "thumbnail"):
        url = f"/_matrix/client/v1/media/{path}/{mock.name}/lost" + ("?width=32&height=32" if path == "thumbnail" else "")
        kept, _ = download("lost")
        copies = [p for p in pathlib.Path(hs.work).rglob("*lost*") if p.is_file()]
        for copy in copies:
            copy.unlink()
        before = asked("lost")
        again = [fetch(hs, a, url)[0] for _ in range(2)]
        check(kept == 200 and copies and again == [200, 200] and asked("lost") == before + 1,
              f"a copy without its file is fetched again for a {path}, once ({again}, asked {asked('lost') - before} times)")

    files["film"] = ("video/mp4", os.urandom(KIB * KIB) * 60)
    before, most, waiting = resident(hs), 0, []
    for _ in range(15):
        sock = socket.create_connection(("127.0.0.1", hs.client_port), timeout=60)
        sock.sendall(f"GET /_matrix/client/v1/media/download/{mock.name}/film HTTP/1.1\r\nHost: hs\r\nAuthorization: Bearer {a}\r\n\r\n".encode())
        waiting.append(sock)
    begun = [sock.recv(12) for sock in waiting]
    for _ in range(20):
        most = max(most, resident(hs) - before)
        time.sleep(0.05)
    for sock in waiting:
        sock.close()
    # The fetch itself holds it, twice for a moment: as it came, and taken out of its envelope.
    # It is larger than all copies together may be, so it goes at once, and whoever asks after that
    # has it fetched again.
    check(begun == [b"HTTP/1.1 200"] * 15 and most < 250,
          f"fifteen who wait for one file of 60 MiB do not hold it each (grew by {most} MiB, asked {asked('film')} times)")


if __name__ == "__main__":
    main()
