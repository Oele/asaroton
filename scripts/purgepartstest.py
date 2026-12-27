#!/usr/bin/env python3
"""The history of a large room is purged in parts, and the room goes on in the meantime.

A room has 1300 messages from a mock server. An administrator purges them:

  * the request is answered at once with the ID of the purge, and its status tells how many
    messages are gone while it goes on. Who writes to the room then is answered;
  * the database refuses to delete one message of the third part. The purge ends as failed and says
    how many went before that; the others are still there, and so are the members and the
    newest message. Once the database deletes again, the next purge takes the rest;
  * the database does not take the end of a purge. It is written as soon as the database does;
  * nothing of the deleted messages is left in the tables that go with them.

Needs what scripts/fedlab.py needs.

Usage: scripts/purgepartstest.py [--keep]     (--keep leaves the work directory and database)
"""
import time

from fedlab import BACKEND, check, create_trigger, drop_trigger, failure, query, run_lab, wait_for
from redactionordertest import Room, q
from roomadminfedtest import admin, ok

PURGE = "/_synapse/admin/v1/purge_history"
MESSAGES = 1300
KEPT = 1100     # the database refuses to delete this one


def refuse(event_id):
    if BACKEND != "postgres":
        create_trigger("lab_keep", "BEFORE DELETE", "events", f"OLD.event_id = '{event_id}'", failure("lab keeps this event"))
        return
    query(f"""CREATE FUNCTION lab_keep() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
        IF OLD.event_id = '{event_id}' THEN RAISE EXCEPTION 'lab keeps this event'; END IF; RETURN OLD; END $$;
        CREATE TRIGGER lab_keep BEFORE DELETE ON events FOR EACH ROW EXECUTE FUNCTION lab_keep()""")


def refuse_the_end():
    """The database does not take that a task has ended."""
    if BACKEND != "postgres":
        create_trigger("lab_no_end", "BEFORE UPDATE", "admin_room_tasks", "NEW.status <> 'active'", failure("lab keeps this task"))
        return
    query("""CREATE FUNCTION lab_no_end() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
        IF NEW.status <> 'active' THEN RAISE EXCEPTION 'lab keeps this task'; END IF; RETURN NEW; END $$;
        CREATE TRIGGER lab_no_end BEFORE UPDATE ON admin_room_tasks FOR EACH ROW EXECUTE FUNCTION lab_no_end()""")


def scenario(hs, peers):
    far = peers["far"]
    _, a = admin(hs)

    def fill(room, sender):
        """The messages, in transactions of 50. Returns their IDs, oldest first."""
        state = room.state()
        auth = [state["m.room.create", ""], state["m.room.power_levels", ""], state["m.room.member", sender]]
        ids, prev = [], room.tip()
        for i in range(MESSAGES):
            room.depth += 1
            prev = room.sign(far, {"type": "m.room.message", "room_id": room.id, "sender": sender, "depth": room.depth,
                                   "content": {"msgtype": "m.text", "body": f"wordy {i}"}, "auth_events": auth, "prev_events": [prev]})
            ids.append(prev)
        for i in range(0, MESSAGES, 50):
            assert room.push(far, *ids[i:i + 50]) == {}
        return ids

    def say(room, body):
        return room.ask("PUT", f"{room.path}/send/m.room.message/{time.monotonic_ns()}", {"msgtype": "m.text", "body": body})["event_id"]

    def purge(room):
        """Purges everything before now. The answer, and what the status says until the end."""
        answer = ok(hs, "POST", f"{PURGE}/{q(room.id)}", {"purge_up_to_ts": int(time.time() * 1000)}, a)
        return answer, lambda: ok(hs, "GET", f"{PURGE}_status/{answer['purge_id']}", token=a)

    def end(status):
        assert wait_for(lambda: status()["status"] != "active", 60)
        return status()

    def new_room():
        room = Room(hs, "11", a)
        bob = room.join(far, "bob")
        return room, fill(room, bob)

    print("\n== a purge of a large room goes on after its answer")
    room, ids = new_room()
    say(room, "the newest")
    members = room.state()
    answer, status = purge(room)
    check(list(answer) == ["purge_id"], f"the answer has the ID of the purge ({answer})")
    seen = []

    def on_its_way():
        seen.append(status())
        return seen[-1]["status"] != "active" or seen[-1].get("deleted_events")

    assert wait_for(on_its_way, 60, step=0.002)
    check(seen[-1]["status"] == "active" and 0 < seen[-1]["deleted_events"] < MESSAGES, f"the status tells how far it is ({seen[-1]})")
    written = say(room, "in the meantime")
    r = end(status)
    check(r == {"status": "complete", "deleted_events": MESSAGES}, f"and how many went in the end ({r})")
    history = room.history()
    check(written in history and not set(ids) & set(history), "what was written in the meantime is there, and the old messages are not")
    check(room.state() == members, "the state is as it was")

    print("\n== a purge that ends halfway")
    room, ids = new_room()
    newest = say(room, "the newest")
    members = room.state()
    refuse(ids[KEPT])
    r = end(purge(room)[1])
    check(r["status"] == "failed" and r["deleted_events"] == 1000 and r["error"], f"it has failed, and says how many went before that ({r})")
    history = room.history()
    check([i for i in ids if i in history] == ids[1000:] and newest in history, "the later messages are all there")
    check(room.state() == members and say(room, "and on"), "and the room goes on")
    drop_trigger("lab_keep", "events")
    r = end(purge(room)[1])
    check(r == {"status": "complete", "deleted_events": MESSAGES - 1000}, f"the next purge takes the rest ({r})")
    history = room.history()
    check(not set(ids) & set(history) and room.state() == members, "only the messages went")

    print("\n== the end of a purge that the database does not take at once")
    room, ids = new_room()
    say(room, "the newest")
    refuse_the_end()
    _, status = purge(room)
    assert wait_for(lambda: status().get("deleted_events") == MESSAGES, 60)
    time.sleep(1.5)
    st, again = hs.req("POST", f"{PURGE}/{q(room.id)}", {"purge_up_to_ts": 0}, a)
    check(status()["status"] == "active" and st == 400, f"it counts as active, and there is no second one next to it ({status()}, {st})")
    drop_trigger("lab_no_end", "admin_room_tasks")
    r = end(status)
    check(r == {"status": "complete", "deleted_events": MESSAGES}, f"the end is written once the database takes it ({r})")
    check(end(purge(room)[1])["status"] == "complete", "and the room can be purged again")

    print("\n== the tables that go with events")
    for table in ("event_edges", "event_auth", "event_search"):
        rows = query(f"SELECT count(*) FROM {table} WHERE event_id IN ({', '.join(repr(i) for i in ids)})")
        check(rows == [["0"]], f"{table} has nothing of the deleted messages ({rows[0][0]})")


if __name__ == "__main__":
    run_lab(["far"], scenario)
