#!/usr/bin/env python3
"""Whoever uploaded a file can have it deleted, unless something still shows it (MSC2278).

On a throwaway server with a mock homeserver:

  * the uploader deletes a file: the download, the thumbnail and the files on disk are gone;
  * somebody else cannot, nor can anybody delete a file of another server or one that an
    administrator keeps; what was never uploaded is not found;
  * a file that is an avatar, or that an event names anywhere in its content, stays (409) until
    the last of those is redacted or purged. The edit of an event that is redacted does not count.
    An event of another server counts the same, and one that was redacted before it came does not.
    Of an encrypted event the server knows nothing;
  * for events from before the upgrade a job finds that out. Until it is done the files of before
    stay, and it goes on where it was after a restart.

Needs what scripts/fedlab.py needs. Takes about ten seconds.

Usage: scripts/mediadeletetest.py [--keep]     (--keep leaves the work directory and database)
"""
import json, os, time, urllib.error, urllib.request, uuid

from fedlab import SERVER_NAME, base, changed, check, query, run_lab, wait_for
from legacymediatest import png
from redactionordertest import API, Room, q
from roomadminfedtest import admin, ok

DELETE = "/_matrix/client/unstable/org.matrix.msc2278/media/"
ADMIN = "/_synapse/admin/v1"
WORKER = ADMIN + "/background_updates/"
DONE, IN_USE = (200, None), (409, "NET.OELE.MEDIA_IN_USE")
FORBIDDEN, NOT_FOUND = (403, "M_FORBIDDEN"), (404, "M_NOT_FOUND")


def scenario(hs, peers):
    far = peers["far"]
    _, operator = admin(hs)
    alice, a = hs.register("alice")
    bob, b = hs.register("bob")
    shades = iter(range(256))

    def upload(token=a):
        """A new picture, as its mxc:// URI."""
        r = urllib.request.Request(hs.url + "/_matrix/media/v3/upload", data=png(128, 96, next(shades)), method="POST")
        r.add_header("Authorization", "Bearer " + token)
        r.add_header("Content-Type", "image/png")
        with urllib.request.urlopen(r, timeout=30) as resp:
            return json.loads(resp.read())["content_uri"]

    def delete(uri, token=a):
        status, r = hs.req("DELETE", DELETE + uri.removeprefix("mxc://"), None, token)
        assert (r == {}) == (status == 200) and (status == 200 or r["error"]), (status, r)
        return status, r.get("errcode")

    def served(uri):
        """The status of the download and of the thumbnail."""
        found = []
        for kind, size in (("download", ""), ("thumbnail", "?width=32&height=32&method=crop")):
            r = urllib.request.Request(f"{hs.url}/_matrix/client/v1/media/{kind}/{uri.removeprefix('mxc://')}{size}")
            r.add_header("Authorization", "Bearer " + a)
            try:
                with urllib.request.urlopen(r, timeout=30) as resp:
                    resp.read()
                    found.append(resp.status)
            except urllib.error.HTTPError as e:
                found.append(e.code)
        return found

    def media_id(uri):
        return uri.rsplit("/", 1)[1]

    def on_disk(uri):
        return [name for _, _, names in os.walk(os.path.join(hs.work, "data")) for name in names if media_id(uri) in name]

    def rows(uri):
        """The events that are on file as naming it."""
        return sorted(e for e, in query(f"SELECT event_id FROM event_media WHERE media_id = '{media_id(uri)}'"))

    def expect(uri, answer, what, token=a):
        got = delete(uri, token)
        kept = answer == DONE or served(uri) == [200, 200]
        check(got == answer and kept, f"{what}: {got[0]} {got[1] or ''}")

    r = ok(hs, "GET", "/_matrix/client/versions")
    check(r["unstable_features"].get("org.matrix.msc2278") is True, "the server says that it can delete media")

    print("-- whose file it is")
    picture = upload()
    check(served(picture) == [200, 200] and len(on_disk(picture)) >= 2, f"a picture and its thumbnail are there: {len(on_disk(picture))} files")
    expect(picture, (401, "M_MISSING_TOKEN"), "nobody", None)
    expect(picture, FORBIDDEN, "somebody else", b)
    expect(picture, DONE, "the uploader")
    left = [query(f"SELECT count(*) FROM {t} WHERE media_id = '{media_id(picture)}'")[0][0] for t in ("media", "media_thumbnails")]
    check(served(picture) == [404, 404] and on_disk(picture) == [] and left == ["0", "0"], f"download, thumbnail, files and record are gone: {served(picture)}")
    check(delete(picture) == NOT_FOUND, "a second time it is not found")
    check(delete(f"mxc://{SERVER_NAME}/never") == NOT_FOUND, "nor is a file that never was")
    st, r = hs.req("POST", "/_matrix/media/v1/create", {}, a)
    check(st == 200 and delete(r["content_uri"]) == NOT_FOUND, "nor one that is still to be uploaded")
    far.serve_media({"theirs": ("image/png", png(128, 96, 255))})
    theirs = f"mxc://{far.name}/theirs"
    assert served(theirs) == [200, 200]
    expect(theirs, FORBIDDEN, "a file of another server that is kept here")
    check(delete(f"mxc://{far.name}/unseen") == FORBIDDEN, "and one that is not")
    check(delete("mxc://not%20a%20name/x") == (400, "M_INVALID_PARAM"), "a server name that is none")

    print("-- what an administrator keeps")
    for what, on, off in (("quarantined", f"quarantine/{SERVER_NAME}", f"unquarantine/{SERVER_NAME}"), ("protected", "protect", "unprotect")):
        kept = upload()
        ok(hs, "POST", f"{ADMIN}/media/{on}/{media_id(kept)}", {}, operator)
        check(delete(kept) == FORBIDDEN and on_disk(kept) != [], f"a file that is {what} stays")
        ok(hs, "POST", f"{ADMIN}/media/{off}/{media_id(kept)}", {}, operator)
        expect(kept, DONE, f"once it is not {what} any more")
    kept = upload()
    for suspended, answer in ((True, DONE), (False, NOT_FOUND)):
        ok(hs, "PUT", f"/_matrix/client/v1/admin/suspend/{q(alice)}", {"suspended": suspended}, operator)
        check(delete(kept) == answer, f"alice deletes a file, suspended or not ({suspended})")

    print("-- what shows it")
    ada, d = hs.register("ada")
    face = upload(d)
    for avatar, answer in ((face, IN_USE), (upload(d), DONE)):
        ok(hs, "PUT", f"{API}/profile/{q(ada)}/avatar_url", {"avatar_url": avatar}, d)
        expect(face, answer, f"a file that {'is' if answer == IN_USE else 'was'} an avatar", d)

    room = Room(hs, "11", a)
    room.ask("POST", f"/join/{q(room.id)}", {}, b)

    def send(content, kind="m.room.message", token=a):
        return room.ask("PUT", f"{room.path}/send/{kind}/{uuid.uuid4().hex}", content, token)["event_id"]

    def redact(event_id):
        return room.ask("PUT", f"{room.path}/redact/{q(event_id)}/{uuid.uuid4().hex}", {})["event_id"]

    def image(uri, **more):
        return {"msgtype": "m.image", "body": "a picture", "url": uri, **more}

    for what, content in (
            ("as the picture of a message", lambda uri: image(uri)),
            ("as the thumbnail of one", lambda uri: image("mxc://elsewhere.test/x", info={"thumbnail_url": uri})),
            ("inside a text", lambda uri: {"msgtype": "m.text", "body": "x", "formatted_body": f'<b>see</b><img src="{uri}" />'})):
        shown = upload()
        event_id = send(content(shown))
        expect(shown, IN_USE, f"a file {what}")
        redact(event_id)
        expect(shown, DONE, "after its redaction")
        check(served(shown) == [404, 404] and on_disk(shown) == [], "and then it is gone")
    twice = upload()
    first, second = send(image(twice)), send(image(twice), token=b)
    check(rows(twice) == sorted([first, second]), "two events are on file for a file that both show")
    redact(first)
    expect(twice, IN_USE, "a file that somebody else sent on")
    redact(second)
    expect(twice, DONE, "after that is redacted too")

    def edit(uri, target, token=a, rel_type="m.replace"):
        """Another caption for the picture `target`: a second event that names the file, twice."""
        return send(image(uri, body="* another caption", **{
            "m.new_content": image(uri, body="another caption"), "m.relates_to": {"rel_type": rel_type, "event_id": target}}), token=token)

    captioned = upload()
    original = send(image(captioned))
    edits = [edit(captioned, original), edit(captioned, original)]
    check(rows(captioned) == sorted([original, *edits]), "a picture and two edits of its caption are on file")
    redact(edits[1])
    expect(captioned, IN_USE, "a picture with an edit, and one that was redacted")
    redact(original)
    check(rows(captioned) == edits[:1], "after the redaction of the picture the edit is still on file")
    expect(captioned, DONE, "but nothing shows the file")
    for what, more in (
            ("in another message too", lambda uri, target: send(image(uri))),
            ("in what somebody else sent as an edit", lambda uri, target: edit(uri, target, b)),
            ("in the thread under it", lambda uri, target: edit(uri, target, rel_type="m.thread")),
            ("in an edit of a picture that is still there", lambda uri, target: edit(uri, send(image("mxc://elsewhere.test/x"))))):
        captioned = upload()
        original = send(image(captioned))
        edit(captioned, original)
        other = more(captioned, original)
        redact(original)
        expect(captioned, IN_USE, f"its picture is redacted, but the file is {what}")
        redact(other)
        expect(captioned, DONE, "after that is redacted too")
    of_room = upload()
    room.ask("PUT", f"{room.path}/state/m.room.avatar/", {"url": of_room})
    expect(of_room, IN_USE, "the picture of a room")
    secret = upload()
    send({"algorithm": "m.megolm.v1.aes-sha2", "ciphertext": "AwgAEnACgAkLmt6qF84IK++J7UDH2Za1", "session_id": "s", "device_id": "D", "sender_key": "k"}, "m.room.encrypted")
    expect(secret, DONE, "a file of which only an encrypted event tells")

    print("-- events of another server")
    cas = room.join(far, "cas")
    known = upload()
    event_id = room.event(far, cas, "m.room.message", image(known))
    assert room.push(far, event_id) == {}
    expect(known, IN_USE, "a file that another server's message shows")
    assert room.push(far, room.redaction(far, cas, event_id)) == {}
    expect(known, DONE, "after its redaction")
    known = upload()
    event_id = room.event(far, cas, "m.room.message", image(known))
    edit_id = room.event(far, cas, "m.room.message", image(known, **{
        "m.new_content": image(known), "m.relates_to": {"rel_type": "m.replace", "event_id": event_id}}))
    assert room.push(far, event_id) == {} and room.push(far, room.redaction(far, cas, event_id)) == {}
    assert room.push(far, edit_id) == {}
    check(rows(known) == [edit_id], "the edit of a message comes after the redaction of that message")
    expect(known, DONE, "the file that both named")
    known = upload()
    before = room.tip()
    event_id = room.event(far, cas, "m.room.message", image(known), [before])
    assert room.push(far, room.redaction(far, cas, event_id, [before])) == {} and room.push(far, event_id) == {}
    check(room.seen(event_id)["content"] == {}, "a message comes after its redaction")
    expect(known, DONE, "the file that it named")

    print("-- history that is purged")
    old = upload()
    send(image(old))
    boundary = send({"msgtype": "m.text", "body": "from here on it stays"})
    expect(old, IN_USE, "a file in a message")
    task = ok(hs, "POST", f"{ADMIN}/purge_history/{q(room.id)}/{q(boundary)}", {"delete_local_events": True}, operator)["purge_id"]
    assert wait_for(lambda: ok(hs, "GET", f"{ADMIN}/purge_history_status/{task}", token=operator)["status"] == "complete", 10)
    check(rows(old) == [], "with the message its row is gone")
    expect(old, DONE, "after the purge")
    whole = Room(hs, "11", a)
    old = upload()
    whole.ask("PUT", f"{whole.path}/send/m.room.message/1", image(old))
    expect(old, IN_USE, "a file in another room")
    ok(hs, "DELETE", f"{ADMIN}/rooms/{q(whole.id)}", {"purge": True}, operator)
    check(rows(old) == [], "with the room its row is gone")
    expect(old, DONE, "after the room was removed")

    print("-- events from before the upgrade")
    early, shown, redacted, unused = (upload() for _ in range(4))
    events = [send(image(early)), send(image(shown)), send(image(redacted))]
    redact(events[2])
    caption = edit(redacted, events[2])
    hs.stop()
    position = int(query(f"SELECT stream_ordering FROM events WHERE event_id = '{events[0]}'")[0][0])
    later = int(query(f"SELECT count(*) FROM events WHERE stream_ordering > {position}")[0][0])
    newest = query("SELECT MAX(created_ts) FROM media")[0][0]

    def as_before(cursor):
        """The database as the migration leaves it, with the job at `cursor` and paused."""
        changed(f"DELETE FROM {base('event_media')}")
        check(changed(f"UPDATE {base('background_jobs')} SET phase = 'queued', cursor_pos = {cursor}, requested_ts = {newest},"
                      " item_count = 0, repaired = 0 WHERE job_name = 'event_media'") == 1, f"the job waits at {cursor}")
        changed(f"UPDATE {base('background_control')} SET enabled = FALSE")

    def job():
        return query("SELECT phase, item_count FROM background_jobs WHERE job_name = 'event_media'")[0]

    def go():
        ok(hs, "POST", WORKER + "enabled", {"enabled": True}, operator)
        check(wait_for(lambda: job()[0] == "complete", 20, 0.1), f"the job is done: {job()}")

    first_event = int(query("SELECT MIN(stream_ordering) FROM events")[0][0])
    as_before(first_event - 1)
    time.sleep(0.01)
    hs.start()
    for uri, what in ((shown, "a file that an event of before shows"), (redacted, "one whose message was redacted"), (unused, "one that nothing shows")):
        expect(uri, IN_USE, f"before the job, {what}")
    new = upload()
    event_id = send(image(new))
    expect(new, IN_USE, "a new file in a message")
    redact(event_id)
    expect(new, DONE, "and that after the redaction")
    go()
    check(rows(shown) == [events[1]] and rows(redacted) == [caption], "the job has put the message on file, and of the redacted one the edit")
    expect(shown, IN_USE, "a file that an event of before shows")
    expect(redacted, DONE, "one whose message was redacted")
    expect(unused, DONE, "one that nothing shows")
    told = hs.log_lines("it is known which events of before name an uploaded file")
    check(len(told) == 1, "the log says it once")
    hs.stop()
    as_before(position)
    hs.start()
    seen = lambda: int(query(f"SELECT count(*) FROM events WHERE stream_ordering > {position}")[0][0])
    expect(shown, IN_USE, "the job is not done yet")
    go()
    check(int(job()[1]) == seen() > later and rows(early) == [] and rows(shown) == [events[1]], f"it went on where it was: {job()[1]} events")
    done = job()
    redact(events[1])
    expect(shown, DONE, "after its redaction, the file of before")
    hs.stop()
    hs.start()
    time.sleep(1)
    check(job() == done, "a restart does not do it again")
    check(hs.proc.poll() is None, "the server is still running")


if __name__ == "__main__":
    run_lab(["far"], scenario)
