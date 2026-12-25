#!/usr/bin/env python3
"""The text of a deleted message is nowhere in the database.

Bo sends a message, an edit of it, a message in a thread, a picture with a caption and a message
with a delay, and deletes them. A dump of the whole database then holds none of the texts, while a message that
was not deleted is in it. After that the rows are put back as an earlier version left them, with
the whole event from before the redaction: the job that the server runs in the background takes
that out as well, once, and what a client reads stays the same.

Usage: scripts/forgetredactedtest.py [--keep]
"""
import json
import sqlite3
import subprocess
import time
import uuid
from contextlib import closing
from urllib.parse import quote

import fedlab
from fedlab import DATABASE, base, changed, check, query, run_lab, wait_for

API = "/_matrix/client/v3"


def dump(hs):
    """The rows of every table of the server's database, as text."""
    if fedlab.BACKEND == "sqlite":
        with closing(sqlite3.connect(hs.sqlite_file, timeout=30)) as db:
            return "\n".join(db.iterdump())
    if fedlab.BACKEND == "mysql":
        command = hs.mysql.command("mysqldump", "--single-transaction", "--set-gtid-purged=OFF",
                                   "--no-create-info", "--skip-triggers", hs.database)
    else:
        command = ["pg_dump", "--data-only", fedlab.database_url(DATABASE)]
    return subprocess.run(command, check=True, capture_output=True, text=True, errors="replace").stdout


def scenario(hs, peers):
    _, bo = hs.register("bo")
    _, ada = hs.register("ada")

    def ask(method, path, body=None, token=bo):
        status, answer = hs.req(method, path, body, token)
        if status != 200:
            raise SystemExit(f"{method} {path}: {status} {answer}")
        return answer

    room = ask("POST", API + "/createRoom", {"preset": "public_chat"})["room_id"]
    path = f"{API}/rooms/{quote(room, safe='')}"
    ask("POST", path + "/join", {}, ada)

    def send(content):
        return ask("PUT", f"{path}/send/m.room.message/{uuid.uuid4().hex}", content)["event_id"]

    def read(event_id):
        event = ask("GET", f"{path}/event/{quote(event_id, safe='')}", token=ada)
        event["unsigned"].pop("age", None)  # it grows while the test runs
        return event

    mark = "zyx" + uuid.uuid4().hex
    stays = send({"msgtype": "m.text", "body": f"stays {mark}0"})
    plain = send({"msgtype": "m.text", "body": f"plain {mark}1"})
    edit = send({"msgtype": "m.text", "body": f"* edited {mark}2",
                 "m.new_content": {"msgtype": "m.text", "body": f"edited {mark}2"},
                 "m.relates_to": {"rel_type": "m.replace", "event_id": plain}})
    thread = send({"msgtype": "m.text", "body": f"thread {mark}3", "m.mentions": {"user_ids": []},
                   "m.relates_to": {"rel_type": "m.thread", "event_id": stays}})
    picture = send({"msgtype": "m.image", "body": f"caption {mark}4", "filename": f"{mark}4.png",
                    "url": "mxc://example.org/none"})
    delay_id = ask("PUT", f"{path}/send/m.room.message/{uuid.uuid4().hex}?org.matrix.msc4140.delay=50",
                   {"msgtype": "m.text", "body": f"later {mark}5"})["delay_id"]
    sent = lambda: query(f"SELECT finalised_event_id FROM delayed_events WHERE delay_id = '{delay_id}'")[0][0]
    check(wait_for(sent, 10, step=0.2), "the delayed message is sent")
    gone = [plain, edit, thread, picture, sent()]
    texts = [mark + str(n) for n in range(len(gone) + 1)]
    ask("GET", API + "/sync?timeout=0", token=ada)
    before = dump(hs)
    check(all(text in before for text in texts), "every text is in the database before the deletion")

    for event_id in gone:
        ask("PUT", f"{path}/redact/{quote(event_id, safe='')}/{uuid.uuid4().hex}", {})
    # What waits for a client or another server may hold an event for a moment.
    left = lambda: [text for text in texts[1:] if text in dump(hs)]
    wait_for(lambda: not left(), 10, step=0.5)
    check(left() == [], f"no deleted text is left in the database: {left()}")
    check(texts[0] in dump(hs), "the message that was not deleted is still there")
    answers = [read(event_id) for event_id in gone]
    check(all(a["content"] == {} and "redacted_because" in a["unsigned"] for a in answers),
          "clients see five deleted messages")

    def originals():
        return [query(f"SELECT original_json FROM events WHERE event_id = '{e}'")[0][0] for e in gone]

    kept = originals()
    check([json.loads(k) for k in kept] == [
        {}, {}, {"content": {"m.relates_to": {"rel_type": "m.thread", "event_id": stays}}}, {}, {}],
        "only the thread of a deleted message is kept")

    # As an earlier version left it.
    hs.stop()
    for number, event_id in enumerate(gone, 1):
        relation = {"m.relates_to": {"rel_type": "m.thread", "event_id": stays}} if event_id == thread else {}
        whole = json.dumps({"content": {"body": texts[number], **relation}, "type": "m.room.message"})
        check(changed(f"UPDATE {base('events')} SET original_json = '{whole}' WHERE event_id = '{event_id}'") == 1,
              f"text {number} is put back")
    end = query("SELECT MAX(stream_ordering) FROM events")[0][0]
    check(changed(f"UPDATE {base('background_jobs')} SET phase = 'queued', cursor_pos = 0, end_pos = {end},"
                  " item_count = 0, repaired = 0 WHERE job_name = 'forget_redacted'") == 1, "the job waits")
    check(sorted(left()) == texts[1:], "the texts are in the database again")
    hs.start()
    job = lambda: query("SELECT phase, repaired FROM background_jobs WHERE job_name = 'forget_redacted'")[0]
    wait_for(lambda: job()[0] == "complete", 20, step=0.2)
    check(job() == ["complete", "5"], f"the job has done five events: {job()}")
    check(left() == [] and originals() == kept, "the texts are gone, and what is kept is the same")
    check([read(event_id) for event_id in gone] == answers, "clients see the same as before")
    told = hs.log_lines("the content of events that were redacted before is no longer stored")
    check(len(told) == 1, "the log says it once")
    check(not any(mark in line for line in open(hs.log, errors="replace")), "no text is in the log")
    hs.stop()
    hs.start()
    time.sleep(1.5)
    check(job() == ["complete", "5"], "a restart does not do it again")


if __name__ == "__main__":
    run_lab([], scenario)
