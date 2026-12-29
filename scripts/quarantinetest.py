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
quarantine of a room can be lifted (tracker #753). That takes out what it put in, with the copies
that came later. What an administrator put there by itself, or for another room as well, stays and
is counted, until `?all=true`.

Files with the same content are in quarantine together, also one that is uploaded or fetched later,
and come out of it together. One that is protected stays as it is (tracker #754).

When one is deleted while it is in quarantine, its file goes and its content stays in quarantine,
whichever way it is deleted. It is in no list of uploads after that, and it can be taken out.

    ASAROTON_BIN=target/debug/asaroton python3 scripts/quarantinetest.py
"""
import json, struct, time, urllib.error, urllib.request, zlib
from pathlib import Path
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
    operator_id, operator = admin(hs)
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
    check(done == {"num_unquarantined": 5, "num_kept": 0} and answers == [200] * 3 + [404], f"the quarantine of the room is lifted ({done}, {answers})")
    done = request(hs, "POST", lift + "?member_avatars=true", {}, operator), download(face)[0]
    check(done == ({"num_unquarantined": 1, "num_kept": 0}, 200), f"and that of the profile pictures ({done})")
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

    # ---- what the quarantine of a room is lifted from
    act = lambda what, mid, server=SERVER_NAME: request(hs, "POST", f"/_synapse/admin/v1/media/{what}/{server}/{mid}", {}, operator)
    states = lambda: [download(here[name])[0] for name in ("shown", "edited", "inline")] + [fetched(mid)[0] for mid in ("small", "smile")]
    other = request(hs, "POST", api + "/createRoom", {"preset": "private_chat"}, token)["room_id"]
    request(hs, "PUT", f"{api}/rooms/{quote(other, safe='')}/send/m.room.message/again", {"msgtype": "m.image", "body": "again", "url": uri("edited")}, token)
    act("quarantine", here["shown"])
    done = [request(hs, "POST", f"/_synapse/admin/v1/room/{quote(which, safe='')}/media/quarantine", {}, operator)["num_quarantined"] for which in (room, other)]
    # "unseen" has the content of the small ones, and goes along.
    more = upload(png(64, 48, 5))
    check(done == [5, 0] and states() == [404] * 5 and download(more)[0] == 404, f"a room is quarantined, of which one file was already and another room shows one too ({done})")
    done = request(hs, "POST", lift, {}, operator), states(), download(more)[0]
    check(done == ({"num_unquarantined": 5, "num_kept": 2}, [404, 404, 200, 200, 200], 200), f"lifting that leaves those two, and takes a later copy out ({done})")
    done = request(hs, "POST", f"/_asaroton/admin/v1/room/{quote(other, safe='')}/media/unquarantine", {}, operator)
    check(done == {"num_unquarantined": 0, "num_kept": 1}, f"as the other room does ({done})")
    done = request(hs, "POST", lift + "?all=true", {}, operator), states()
    check(done == ({"num_unquarantined": 2, "num_kept": 0}, [200] * 5), f"unless all are asked for ({done})")

    # ---- the same content under other names
    picture = png(64, 48, 11)
    first, copy, kept = (upload(picture) for _ in range(3))
    different = upload(png(64, 48, 12))
    request(hs, "POST", f"/_synapse/admin/v1/media/protect/{kept}", {}, operator)
    seen = lambda *mids: [download(mid)[0] for mid in mids]
    changes = lambda after: request(hs, "GET", f"/_synapse/admin/v1/media/quarantine_changes?from={after}", None, operator)
    start = changes(0)["next_batch"]
    act("quarantine", first)
    check(seen(first, copy, kept, different) == [404, 404, 200, 200],
          f"a copy goes along, a protected one and another file do not ({seen(first, copy, kept, different)})")
    late = upload(picture)
    check(seen(late) == [404], f"one that is uploaded later is in quarantine from the start ({seen(late)})")
    st, _ = thumb(late)
    check(st == 404, f"and has no thumbnail ({st})")
    asked = request(hs, "GET", f"/_synapse/admin/v1/media/{SERVER_NAME}/{late}", None, operator)["media_info"]
    check(asked["quarantined_by"] == operator_id, f"it says by whom ({asked['quarantined_by']})")
    listed = [(change["media_id"], change["quarantined"]) for change in changes(start)["changes"]]
    check(listed == [(first, True), (copy, True), (late, True)], f"each has its entry in the list of changes ({listed})")
    check(any(late in line for line in hs.log_lines("a new file is in quarantine")), "and the log says why")
    status, _ = hs.req("POST", f"/_synapse/admin/v1/media/quarantine/{SERVER_NAME}/{kept}", {}, operator)
    check(status == 400 and seen(kept) == [200], f"the protected one is refused ({status})")
    act("unquarantine", copy)
    check(seen(first, copy, kept, late) == [200] * 4, f"they come out of it together ({seen(first, copy, kept, late)})")

    # One of another server with the content of a file here, and the reverse.
    same = upload(SMALL)
    act("quarantine", same)
    answers = [fetched("other")[0], fetched("other")[0], fetched("smile")[0]]
    check(answers == [404] * 3, f"what is fetched with that content is not shown either ({answers})")
    act("unquarantine", "other", far)
    check(seen(same) == [200] and fetched("other")[0] == 200, "until the quarantine is lifted from one of them")

    # ---- deleted while it is in quarantine
    picture = png(64, 48, 13)
    gone, beside = upload(picture), upload(png(64, 48, 14))
    thumb(gone)
    act("quarantine", gone)
    of_file, of_user = f"/_synapse/admin/v1/media/{SERVER_NAME}/{gone}", f"/_synapse/admin/v1/users/{me}/media"
    done = request(hs, "DELETE", of_file, None, operator)
    left = [path.name for path in Path(hs.work).rglob("*") if gone in path.name]
    check(done == {"total": 1, "deleted_media": [gone]} and not left, f"a file in quarantine is deleted ({done}, {left})")
    late = upload(picture)
    check(seen(late, beside, gone) == [404, 200, 404], f"and its content stays in quarantine ({seen(late, beside, gone)})")
    asked = request(hs, "GET", of_file, None, operator)["media_info"]
    got = {key: asked[key] for key in ("quarantined_by", "media_length", "user_id", "upload_name")}
    check(got == {"quarantined_by": operator_id, "media_length": None, "user_id": None, "upload_name": None}, f"which can still be seen ({got})")
    again = hs.req("DELETE", of_file, None, operator)[0], hs.req("DELETE", f"/_matrix/client/unstable/org.matrix.msc2278/media/{SERVER_NAME}/{gone}", None, token)[0]
    check(again == (404, 404), f"it cannot be deleted once more, by nobody ({again})")
    uploads = lambda: [item["media_id"] for item in request(hs, "GET", of_user + "?limit=1000", None, operator)["media"]]
    check(gone not in uploads() and late in uploads(), "it is not among the uploads of the user any more")
    old = f"/_synapse/admin/v1/media/delete?before_ts={int(time.time() * 1000) + 3600_000}&keep_profiles=false"
    everything = set(uploads())
    done = [request(hs, "POST", old, {}, operator)["deleted_media"] for _ in range(2)]
    check(set(done[0]) == everything and not done[1] and late in done[0], f"all that is old is deleted, once ({len(done[0])} of {len(everything)}, {done[1]})")
    last = upload(picture)
    check(seen(last) == [404] and uploads() == [last], f"with that the content is in quarantine still ({seen(last)})")
    done = [request(hs, "DELETE", of_user, None, operator)["total"] for _ in range(2)]
    last = upload(picture)
    check(done == [1, 0] and seen(last) == [404], f"and when all of the user's files are deleted ({done}, {seen(last)})")
    start = changes(0)["next_batch"]
    act("unquarantine", gone)
    freed = {change["media_id"] for change in changes(start)["changes"]}
    st, _ = hs.req("GET", of_file, None, operator)
    check(seen(last) == [200] and st == 404 and {gone, late, last} < freed, f"lifting its quarantine takes the content out, and nothing is left of it ({seen(last)}, {st}, {len(freed)})")


if __name__ == "__main__":
    run_lab(["mock"], run)
