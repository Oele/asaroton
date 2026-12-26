#!/usr/bin/env python3
"""An event that is stored reaches the other servers, also when the server ends before it has
queued it for them, or cannot write to the queues for a while.

An event is stored and its sender answered; the servers it goes to are looked up and written to
the queues after that. A server that was killed in between never came back to it (tracker #564).

  1. A crash right between the two, made by hand: the server is killed and the events are taken out
     of the queues, with the file that says up to where events are queued as it was before them.
     The next server queues them for the servers that should have them: those in the room, but one
     that the room's server ACL denies gets that ACL only, and a ban goes to the user's server as
     well. The leave of our last user goes out too, and so does an event that clients do not see
     because of what it is. An event that was refused does not.
  2. A server that stops in an orderly way leaves nothing: the next one sends nothing again.
  3. Without the file, as on the first start of a version that has it, nothing old goes out; with
     one that is far behind, the newest thousand events at most.
  4. The database refuses to write to the queues for a while: once it does, the event goes out,
     from the server that runs. (PostgreSQL and MySQL.)
  5. The server is killed again and again while eight clients write: every message that is stored
     reaches the other server.

Needs what scripts/fedlab.py needs. Takes about two minutes.

Usage: scripts/fanoutcrashtest.py [--keep]
"""
import json, os, re, signal, threading, time
from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPException
from urllib.parse import quote

from fedlab import BACKEND, base, changed, check, create_trigger, drop_trigger, query, run_lab, sql_json, wait_for

API = "/_matrix/client/v3"
FILE = "fan-out-progress.json"
KILLS = 8
WRITERS = 8
MOST_LEFT = 1000    # events that a start queues at most
QUEUED = "queued the events that the previous process may not have queued"
TIE = "org.matrix.dummy_event"
TRUE = "TRUE" if BACKEND == "postgres" else "1"


class Inbox:
    """The events that a mock server takes; none while it is `down`. A transaction that comes again
    under its ID, as after a stop that did not wait for the answer, is known, as on any server."""

    def __init__(self, peer):
        self.name, self.down, self.events, self.lock = peer.name, False, [], threading.Lock()
        self.transactions, self.again = set(), 0
        # A server that is killed leaves its requests half done: nothing to report.
        peer.httpd.handle_error = lambda *_: None
        peer.put_routes.append((re.compile(r"/_matrix/federation/v1/send/([^/?]+)"), self.take))

    def take(self, handler, match, body):
        if self.down:
            return handler.answer(503, {"errcode": "M_UNKNOWN", "error": "down"})
        with self.lock:
            if match.group(1) in self.transactions:
                self.again += 1
            else:
                self.transactions.add(match.group(1))
                self.events += body.get("pdus", [])
        handler.answer(200, {"pdus": {}})

    def names(self):
        """What came, each event by what it says."""
        with self.lock:
            return [name(e) for e in self.events]


def name(event):
    kind, content = event["type"], event["content"]
    if kind == "m.room.member":
        return f"{content['membership']} {event['state_key'].split(':')[0]}"
    return kind if kind == TIE else content.get("body") or content.get("topic") or kind


def run(hs, peers):
    # An ACL is about hosts, so this one needs a host of its own.
    peers["denied"].name = f"localhost:{peers['denied'].port}"
    hs.stop()
    hs.start()
    here, denied, other = inboxes = [Inbox(peers[label]) for label in ("here", "denied", "other")]
    saved = os.path.join(hs.work, "data", FILE)
    alice, a = hs.register("alice")
    bob, b = hs.register("bob")
    count = 0

    def ok(method, path, body, token=a):
        st, r = hs.req(method, path, body, token)
        assert st == 200, (method, path, st, r)
        return r

    def create(*members):
        """A room with alice and these users of the other servers."""
        room = ok("POST", API + "/createRoom", {"preset": "public_chat", "room_version": "11"})["room_id"]
        for peer, localpart in members:
            peer.join(hs.fed, room, localpart)
        return room, f"{API}/rooms/{quote(room, safe='')}"

    def say(path, body):
        nonlocal count
        count += 1
        return ok("PUT", f"{path}/send/m.room.message/fan{count}", {"msgtype": "m.text", "body": body})["event_id"]

    def progress():
        """What the file says; None on a version that has none."""
        try:
            with open(saved) as f:
                return f.read()
        except FileNotFoundError:
            return None

    def write(progress):
        if progress is not None:
            with open(saved, "w") as f:
                f.write(progress)

    def crash():
        hs.proc.send_signal(signal.SIGKILL)
        hs.proc.wait()
        hs.proc = None

    def down(yes):
        for inbox in inboxes:
            inbox.down = yes

    def settle(inbox, number, timeout=15):
        """What the server got, once that is so many events, and a moment later."""
        wait_for(lambda: len(inbox.names()) >= number, timeout)
        time.sleep(1)
        return inbox.names()

    print("-- a crash between storing events and queueing them")
    room, path = create((peers["here"], "hugo"), (peers["denied"], "dora"))
    ok("POST", f"{API}/join/{quote(room, safe='')}", {}, b)
    say(path, "before")
    wait_for(lambda: "before" in here.names() and "before" in denied.names(), 10)
    time.sleep(1.5)     # the file is written once a second
    old = progress()
    check(old is not None, f"the server keeps up to where events are queued ({old})")
    had = len(here.names()), len(denied.names())
    down(True)
    say(path, "one")
    ok("PUT", f"{path}/state/m.room.topic/", {"topic": "two"})
    refused, rejected, tie = (say(path, body) for body in ("refused", "rejected", "tie"))
    st, _ = hs.req("PUT", f"{path}/redact/{quote('$of-another-server', safe='')}/r1", {}, a)
    redacts = ["m.room.redaction"] if st == 200 else []
    ok("POST", f"{path}/ban", {"user_id": f"@olga:{other.name}"})
    ok("PUT", f"{path}/state/m.room.server_acl/", {"allow": ["*"], "deny": ["localhost"]})
    ok("POST", f"{path}/leave", {}, b)
    ok("POST", f"{path}/leave", {})
    expected = ["one", "two", TIE, *redacts, "ban @olga", "m.room.server_acl", "leave @bob", "leave @alice"]
    # The two that will have been refused are queued too, as is all of it but the leaves for the
    # denied server.
    rows = lambda: int(query("SELECT count(*) FROM federation_outbox WHERE event_id IS NOT NULL")[0][0])
    wait_for(lambda: rows() >= 2 * len(expected) + 3, 10)
    crash()
    events = base("events")
    changed(f"UPDATE {events} SET soft_failed = {TRUE} WHERE event_id = '{refused}'")
    changed(f"UPDATE {events} SET rejected = {TRUE} WHERE event_id = '{rejected}'")
    changed(f"UPDATE {events} SET soft_failed = {TRUE}, event_type = '{TIE}',"
            f" json = REPLACE(json, 'm.room.message', '{TIE}') WHERE event_id = '{tie}'")
    lost = changed(f"DELETE FROM {base('federation_outbox')} WHERE event_id IS NOT NULL")
    write(old)
    down(False)
    hs.start()
    got = settle(here, had[0] + len(expected))[had[0]:]
    check(got == expected, f"the next server sends what was stored, in order ({lost} rows were gone; it sent {got})")
    got = denied.names()[had[1]:]
    check(got == ["m.room.server_acl"], f"a server that the room denies gets only that ({got})")
    check(other.names() == ["ban @olga"], f"the server of a banned user gets the ban ({other.names()})")
    check(len(hs.log_lines(QUEUED)) == 1, "and the log says so")

    print("-- a stop in an orderly way, and starts without the file or with an old one")
    room, path = create((peers["here"], "hugo"))
    say(path, "stop")
    hs.stop()
    hs.start()
    got = settle(here, here.names().index("stop") + 1 if "stop" in here.names() else 0)
    check(got.count("stop") == 1 and len(hs.log_lines(QUEUED)) == 1, f"nothing goes out twice after a stop ({got.count('stop')} times)")
    had = len(here.names())
    hs.stop()
    if old is not None:
        os.remove(saved)
    hs.start()
    say(path, "after")
    got = settle(here, had + 1)[had:]
    check(got == ["after"], f"without the file only what is new goes out ({len(got)} events)")

    if BACKEND != "sqlite":
        print("-- the database does not write to the queues for a while")
        refuse_queueing(hs)
        had = len(here.names())
        say(path, "waits")
        ok("POST", f"{path}/leave", {})
        tries = lambda: len(hs.log_lines("could not be queued for the other servers"))
        wait_for(lambda: tries() >= 2, 10)
        time.sleep(1)
        check(here.names()[had:] == [], f"nothing goes out then ({tries()} errors in the log)")
        drop_trigger("no_queueing", "federation_outbox")
        got = settle(here, had + 2)[had:]
        check(sorted(got) == ["leave @alice", "waits"], f"and all of it afterwards ({got})")

    print(f"-- {KILLS} times the server is killed while {WRITERS} clients write")
    room, path = create((peers["here"], "hugo"))
    for kill in range(KILLS):
        going = threading.Event()
        going.set()

        def writer(number):
            n = 0
            while going.is_set():
                n += 1
                try:
                    hs.req("PUT", f"{path}/send/m.room.message/kill{kill}-{number}-{n}", {"msgtype": "m.text", "body": f"kill{kill}-{number}-{n}"}, a)
                except (OSError, HTTPException):
                    return  # the server is gone

        with ThreadPoolExecutor(WRITERS) as pool:
            writers = [pool.submit(writer, number) for number in range(WRITERS)]
            time.sleep(1 + kill * 0.13)
            crash()
            going.clear()
            for each in writers:
                each.result()
        hs.start()
    stored = {row[0] for row in query(f"SELECT {sql_json('json', 'content', 'body')} FROM events WHERE event_type = 'm.room.message'") if row[0].startswith("kill")}
    wait_for(lambda: stored <= set(here.names()), 40)
    got = [g for g in here.names() if g.startswith("kill")]
    missing = sorted(stored - set(got))
    check(len(stored) > 10 * KILLS and not missing, f"every message that was stored went out ({len(stored)} stored, {len(missing)} did not: {missing[:5]})")
    print(f"   ({len(got) - len(set(got))} went out twice; {here.again} transactions came again under their ID)")

    if old is not None:
        print("-- a file that is far behind")
        while len(stored) <= MOST_LEFT:
            stored.add(say(path, "more"))
        time.sleep(11)      # the second look of the last start
        hs.stop()
        settle(here, 0)
        had = len(here.names())
        write(json.dumps({"format": 1, "upto": 1}))
        hs.start()
        got = settle(here, had + MOST_LEFT, 60)[had:]
        check(len(got) == MOST_LEFT, f"no more than the newest {MOST_LEFT} go out again ({len(got)})")


def refuse_queueing(hs):
    """Fails every write of an event to the queues with an error that passes."""
    if BACKEND == "mysql":
        create_trigger("no_queueing", "BEFORE INSERT", "federation_outbox", "NEW.event_id IS NOT NULL",
                       "SIGNAL SQLSTATE 'HY000' SET MYSQL_ERRNO = 1205, MESSAGE_TEXT = 'lab: a lock'", hs)
        return
    hs.query("""CREATE FUNCTION no_queueing() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN RAISE EXCEPTION 'lab: a lock' USING ERRCODE = '55P03'; END $$;
             CREATE TRIGGER no_queueing BEFORE INSERT ON federation_outbox FOR EACH ROW
             WHEN (NEW.kind = 'pdu') EXECUTE FUNCTION no_queueing()""")


if __name__ == "__main__":
    run_lab(["here", "denied", "other"], run)
