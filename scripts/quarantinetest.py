#!/usr/bin/env python3
"""Quarantined media is served nowhere, thumbnails from the cache included (tracker #123).

A local image gets a thumbnail through the authenticated endpoint (so it is cached), then is
quarantined (as import-synapse does for media Synapse had quarantined). Afterwards its download
and its thumbnail, cached or of a new size, answer 404 on the authenticated endpoints; another
image is not affected.

An administrator quarantines the media of a room: every file that an event of it names, also only in
an edit or in the text of a formatted message, and also files of another server that nobody here has
asked for yet. Those are not fetched afterwards. Without the quarantine they are, and look as they
should. The profile pictures of the members are left out unless they are asked for, and the
quarantine of a room can be lifted (tracker #753).

    ASAROTON_BIN=target/debug/asaroton python3 scripts/quarantinetest.py
"""
import json, struct, urllib.error, urllib.request, zlib
from urllib.parse import quote

from fedlab import SERVER_NAME, check, query, run_lab
from ownsendreadtest import request
from remotemediatest import SMALL
from roomadminfedtest import admin
from slowmediatest import Media, give


def png(width, height, shade):
    def chunk(kind, data):
        return struct.pack(">I", len(data)) + kind + data + struct.pack(">I", zlib.crc32(kind + data) & 0xFFFFFFFF)
    rows = b"".join(b"\x00" + bytes([shade % 256, 80, 160]) * width for _ in range(height))
    return b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0)) + chunk(b"IDAT", zlib.compress(rows)) + chunk(b"IEND", b"")


def run(hs, peers):
    alice, token = hs.register("alice")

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

    # ---- the media of a room
    _, operator = admin(hs)
    elsewhere = Media(peers["mock"], give)
    far = peers["mock"].name
    api = "/_matrix/client/v3"
    room = request(hs, "POST", api + "/createRoom", {"preset": "private_chat"}, token)["room_id"]

    def send(txn, content):
        request(hs, "PUT", f"{api}/rooms/{quote(room, safe='')}/send/m.room.message/{txn}", {"body": txn, **content}, token)

    here = {name: upload(png(64, 48, shade)) for shade, name in enumerate(("shown", "edited", "inline", "elsewhere"), 3)}
    uri = lambda name: f"mxc://{SERVER_NAME}/{here[name]}"
    send("first", {"msgtype": "m.image", "url": uri("shown"), "info": {"thumbnail_url": f"mxc://{far}/small"}})
    send("edit", {"msgtype": "m.text", "m.new_content": {"msgtype": "m.image", "body": "new", "url": uri("edited")}})
    send("text", {"msgtype": "m.text", "format": "org.matrix.custom.html",
                  "formatted_body": f'<img data-mx-emoticon src="{uri("inline")}"><img src="mxc://{far}/smile">'})
    fetched = lambda mid, kind="download", size="": get(f"/_matrix/client/v1/media/{kind}/{far}/{mid}{size}")
    st, body = fetched("smile")
    check(st == 200 and body == SMALL, f"one file of another server is here ({st})")

    listed = request(hs, "GET", f"/_synapse/admin/v1/room/{quote(room, safe='')}/media", None, operator)
    check(set(listed["local"]) == {uri(name) for name in ("shown", "edited", "inline")}
          and set(listed["remote"]) == {f"mxc://{far}/small", f"mxc://{far}/smile"}, f"all files of the room are listed ({listed})")
    done = request(hs, "POST", f"/_synapse/admin/v1/room/{quote(room, safe='')}/media/quarantine", {}, operator)
    check(done == {"num_quarantined": 5}, f"and quarantined ({done})")
    answers = {name: download(mid)[0] for name, mid in here.items()}
    check(answers == {"shown": 404, "edited": 404, "inline": 404, "elsewhere": 200}, f"none is served any more, and others are ({answers})")
    before = len(elsewhere.asked)
    answers = [fetched(mid)[0] for mid in ("small", "smile")] + [fetched("small", "thumbnail", "?width=32&height=32&method=crop")[0]]
    check(answers == [404] * 3 and len(elsewhere.asked) == before, f"nor those of another server, which is not asked ({answers}, {elsewhere.asked[before:]})")
    done = request(hs, "POST", f"/_synapse/admin/v1/media/quarantine/{far}/unseen", {}, operator)
    st, _ = fetched("unseen")
    check(st == 404 and len(elsewhere.asked) == before, f"nor a single one that nobody asked for before ({st}, {done})")
    st, _ = hs.req("POST", f"/_synapse/admin/v1/media/quarantine/{SERVER_NAME}/unseen", {}, operator)
    check(st == 404, f"a file that would have to be here and is not cannot be quarantined ({st})")

    # ---- the profile pictures of its members, and back
    face = upload(png(64, 48, 9))
    me = quote(alice, safe="")
    request(hs, "PUT", f"{api}/profile/{me}/avatar_url", {"avatar_url": f"mxc://{SERVER_NAME}/{face}"}, token)
    of_room = f"/room/{quote(room, safe='')}/media"
    done = request(hs, "POST", f"/_synapse/admin/v1{of_room}/quarantine", {}, operator), download(face)[0]
    check(done == ({"num_quarantined": 0}, 200), f"the profile picture of a member stays ({done})")
    done = request(hs, "POST", f"/_synapse/admin/v1{of_room}/quarantine?member_avatars=true", {}, operator), download(face)[0]
    check(done == ({"num_quarantined": 1}, 404), f"unless it is asked for ({done})")
    lift = f"/_asaroton/admin/v1{of_room}/unquarantine"
    st, _ = hs.req("POST", lift, {}, token)
    check(st == 403 and download(here["shown"])[0] == 404, f"somebody else cannot lift the quarantine ({st})")
    done = request(hs, "POST", lift, {}, operator)
    answers = [download(here[name])[0] for name in ("shown", "edited", "inline")] + [download(face)[0]]
    check(done == {"num_unquarantined": 5} and answers == [200] * 3 + [404], f"the quarantine of the room is lifted ({done}, {answers})")
    done = request(hs, "POST", lift + "?member_avatars=true", {}, operator), download(face)[0]
    check(done == ({"num_unquarantined": 1}, 200), f"and that of the profile pictures ({done})")
    st, body = fetched("smile")
    check(st == 200 and body == SMALL, f"and a file of another server is there again ({st})")
    request(hs, "POST", f"/_synapse/admin/v1/media/quarantine/{far}/small", {}, operator)

    for mid in ("small", "unseen"):
        request(hs, "POST", f"/_synapse/admin/v1/media/unquarantine/{far}/{mid}", {}, operator)
    st, body = fetched("small", "thumbnail", "?width=32&height=32&method=crop")
    check(st == 200 and body[:4] == b"\x89PNG", f"without the quarantine it can be seen, also small ({st})")
    st, body = fetched("unseen")
    kind = query("SELECT content_type FROM media WHERE media_id = 'unseen'")
    check(st == 200 and body == SMALL and kind == [["image/png"]], f"and has its type ({st}, {kind})")


if __name__ == "__main__":
    run_lab(["mock"], run)
