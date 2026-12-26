#!/usr/bin/env python3
"""Thumbnails are made two at a time, also when nobody waits for them any more.

A thumbnail takes the memory of the whole decoded picture while it is made. On a throwaway server
with pictures of 31 million pixels in one colour, which are small files:

  * twelve requests of which the client hangs up at once do not add up: the server's memory grows
    by what two take, and other requests are answered meanwhile;
  * the work was not for nothing: those thumbnails are kept, and served at once from then on;
  * ten requests at the same time for one thumbnail all get it, and it is one file;
  * the thumbnail of a photo from a camera that was held upright stands upright, and none is larger
    than its picture;
  * one of which the file was damaged is made again, and so is one that is kept under the name that
    was used until the end of 2026;
  * a file that is no picture has none (400), nor has media that does not exist (404), and neither
    waits for a place.

Needs what scripts/fedlab.py needs. Takes about half a minute.

Usage: scripts/thumbnailtest.py [--keep]
"""
import http.client, os, socket, struct, threading, time, zlib

from concurrent.futures import ThreadPoolExecutor
from fedlab import SERVER_NAME, check, run_lab

PICTURES = 12


def png(side, shade, height=None, orientation=None):
    def chunk(kind, data):
        return struct.pack(">I", len(data)) + kind + data + struct.pack(">I", zlib.crc32(kind + data))
    height = height or side
    rows = (b"\0" + bytes([shade, 80, 160]) * side) * height
    exif = b"" if orientation is None else chunk(b"eXIf", struct.pack("<2sHIHHHIII", b"II", 42, 8, 1, 0x0112, 3, 1, orientation, 0))
    return b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", struct.pack(">IIBBBBB", side, height, 8, 2, 0, 0, 0)) + exif + chunk(b"IDAT", zlib.compress(rows)) + chunk(b"IEND", b"")


def dimensions(body):
    return struct.unpack(">II", body[16:24]) if body[:4] == b"\x89PNG" else body


def resident(hs):
    """What the server's own memory takes, in MiB, without files that are mapped."""
    with open(f"/proc/{hs.proc.pid}/status") as f:
        return next(int(line.split()[1]) for line in f if line.startswith("RssAnon")) // 1024


def run(hs, _):
    _, a = hs.register("alice")

    def upload(data, ctype):
        c = http.client.HTTPConnection("127.0.0.1", hs.client_port, timeout=60)
        c.request("POST", "/_matrix/media/v3/upload", data, {"Authorization": f"Bearer {a}", "Content-Type": ctype})
        r = c.getresponse()
        assert r.status == 200, r.read()
        return r.read().decode().split('"mxc://')[1].split('"')[0]

    def path(mxc, size="width=800&height=600&method=scale"):
        return f"/_matrix/client/v1/media/thumbnail/{mxc}?{size}"

    def thumbnail(mxc, *size):
        c = http.client.HTTPConnection("127.0.0.1", hs.client_port, timeout=120)
        c.request("GET", path(mxc, *size), headers={"Authorization": f"Bearer {a}"})
        r = c.getresponse()
        return r.status, r.read()

    def kept(mxc):
        name = mxc.split("/")[1] + ".thumbnail.800x600.scale"
        return [os.path.join(d, n) for d, _, names in os.walk(os.path.join(hs.work, "data", "media")) for n in names if n == name]

    big = png(5_600, 10)
    pictures = [upload(big, "image/png") for _ in range(PICTURES)]
    small, text = upload(png(300, 90), "image/png"), upload(b"words", "text/plain")

    before, grown, done = resident(hs), [0], threading.Event()

    def watch():
        while not done.wait(0.02):
            grown[0] = max(grown[0], resident(hs) - before)

    watcher = threading.Thread(target=watch)
    watcher.start()
    for mxc in pictures:
        with socket.create_connection(("127.0.0.1", hs.client_port), timeout=60) as sock:
            sock.sendall(f"GET {path(mxc)} HTTP/1.1\r\nHost: hs\r\nAuthorization: Bearer {a}\r\n\r\n".encode())
            time.sleep(0.1)
    asked = time.monotonic()
    st, _ = hs.req("GET", "/_matrix/client/v3/account/whoami", None, a)
    refused = [thumbnail(text)[0], thumbnail(SERVER_NAME + "/nosuchmedia")[0]]
    took = time.monotonic() - asked
    check(st == 200 and refused == [400, 404] and took < 2,
          f"other requests are answered meanwhile, and what has no thumbnail is refused at once ({st}, {refused}, {took:.1f} s)")
    until = time.monotonic() + 60
    while not kept(pictures[0]) and time.monotonic() < until:
        time.sleep(0.2)
    check(len(kept(pictures[0])) == 1, "a thumbnail whose client hung up is kept")
    # The first waits for those that are being made.
    st, _ = thumbnail(pictures[-1])
    done.set()
    watcher.join()
    check(st == 200 and grown[0] < 450, f"those {PICTURES} together took the memory of two at a time (grew by {grown[0]} MiB, {st})")

    asked = time.monotonic()
    st, body = thumbnail(pictures[0])
    check(st == 200 and body[:4] == b"\x89PNG" and time.monotonic() - asked < 0.5, f"and is served at once from then on ({st})")

    with ThreadPoolExecutor(10) as pool:
        answers = list(pool.map(lambda _: thumbnail(small), range(10)))
    check(len({body for _, body in answers}) == 1 and {st for st, _ in answers} == {200} and len(kept(small)) == 1,
          f"ten requests at once for one thumbnail all get it ({sorted({st for st, _ in answers})})")
    for what, orientation, w, h, size, expected in [
            ("a photo", None, 1000, 500, "width=320&height=240&method=scale", (320, 160)),
            ("a photo taken upright", 6, 1000, 500, "width=320&height=240&method=scale", (120, 240)),
            ("a small picture", None, 100, 50, "width=640&height=480&method=scale", (100, 50)),
            ("a small picture that is cropped", None, 60, 200, "width=96&height=96&method=crop", (60, 96)),
            ("a small photo taken upright", 8, 100, 50, "width=640&height=480&method=scale", (50, 100))]:
        st, body = thumbnail(upload(png(w, 40, h, orientation), "image/png"), size)
        check((st, dimensions(body)) == (200, expected), f"{what} of {w}x{h} has a thumbnail of {expected[0]}x{expected[1]} ({st}, {dimensions(body)})")

    good, file = thumbnail(small)[1], kept(small)
    for f in file:
        os.truncate(f, 0)
    check(thumbnail(small)[1] == good and [os.path.getsize(f) for f in file] == [len(good)], "a thumbnail that lost its bytes is made again")
    old = [f.replace(".thumbnail.", ".thumb.") for f in file]
    for f, name in zip(file, old):
        os.rename(f, name)
        with open(name, "wb") as out:
            out.write(b"\x89PNG and on its side")
    check(thumbnail(small)[1] == good and kept(small) == file and not any(map(os.path.exists, old)), f"one that was made before 2027 is made again, and does not stay ({len(file)})")

    arriving = [n for d, _, names in os.walk(os.path.join(hs.work, "data", "media")) if d.endswith(".arriving") for n in names]
    check(not arriving, f"nothing is left half-way ({arriving})")


if __name__ == "__main__":
    run_lab([], run)
