#!/usr/bin/env python3
"""Quarantined media is served nowhere, thumbnails from the cache included (tracker #123).

A local image gets a thumbnail through the authenticated endpoint (so it is cached), then is
quarantined (as import-synapse does for media Synapse had quarantined). Afterwards its download
and its thumbnail, cached or of a new size, answer 404 on the authenticated endpoints; another
image is not affected.

    ASAROTON_BIN=target/debug/asaroton python3 scripts/quarantinetest.py
"""
import json, struct, urllib.error, urllib.request, zlib

from fedlab import SERVER_NAME, check, query, run_lab


def png(width, height, shade):
    def chunk(kind, data):
        return struct.pack(">I", len(data)) + kind + data + struct.pack(">I", zlib.crc32(kind + data) & 0xFFFFFFFF)
    rows = b"".join(b"\x00" + bytes([shade % 256, 80, 160]) * width for _ in range(height))
    return b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0)) + chunk(b"IDAT", zlib.compress(rows)) + chunk(b"IEND", b"")


def run(hs, peers):
    _, token = hs.register("alice")

    def get(path):
        r = urllib.request.Request(hs.url + path)
        r.add_header("Authorization", "Bearer " + token)
        try:
            with urllib.request.urlopen(r, timeout=30) as resp:
                return resp.status, resp.read()
        except urllib.error.HTTPError as e:
            return e.code, e.read()

    def upload(data):
        r = urllib.request.Request(hs.url + "/_matrix/media/v3/upload?filename=pic.png", data=data, method="POST")
        r.add_header("Authorization", "Bearer " + token)
        r.add_header("Content-Type", "image/png")
        with urllib.request.urlopen(r, timeout=30) as resp:
            return json.loads(resp.read())["content_uri"].rsplit("/", 1)[1]

    thumb = lambda mid, size=32: get(f"/_matrix/client/v1/media/thumbnail/{SERVER_NAME}/{mid}?width={size}&height={size}&method=crop")
    download = lambda mid: get(f"/_matrix/client/v1/media/download/{SERVER_NAME}/{mid}")

    bad, good = upload(png(64, 48, 1)), upload(png(64, 48, 2))
    st, body = thumb(bad)
    check(st == 200 and body[:4] == b"\x89PNG", f"a thumbnail is made and cached ({st})")
    cached = query(f"SELECT count(*) FROM media_thumbnails WHERE media_id = '{bad}'")
    check(cached != [["0"]], f"it is in the cache ({cached})")

    query(f"UPDATE media SET quarantined = true WHERE media_id = '{bad}'")
    st, _ = thumb(bad)
    check(st == 404, f"after the quarantine its cached thumbnail is 404 ({st})")
    st, _ = thumb(bad, 96)
    check(st == 404, f"a thumbnail of another size too ({st})")
    st, _ = download(bad)
    check(st == 404, f"and the download ({st})")
    st, body = thumb(good)
    check(st == 200 and body[:4] == b"\x89PNG", f"another image is not affected ({st})")


if __name__ == "__main__":
    run_lab(["mock"], run)
