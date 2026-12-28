#!/usr/bin/env python3
"""Old transaction IDs and superseded device list changes go, and no client can tell (tracker #669).

Every message of a client leaves two rows with its transaction ID, and every change to somebody's
devices leaves one. Rows of more than thirty days old are removed once a day; of the changes, the
last one of each device stays. Here the rows get their age by hand:

  * all old transaction IDs go. A later message that is sent again gets the same event, and its
    sender sees the transaction ID;
  * a sync from before all changes still names everybody whose devices changed, and so does
    /keys/changes;
  * another server is told of the next change with the number of the one before it;
  * the log says once how many rows went;
  * a purge and the deletion of a room do not mind that one of the two rows of a message is gone;
  * a server that is killed right after the clean-up goes on in the stream where it was.

Needs what scripts/fedlab.py needs, and a debug build, which does the clean-up every second for
this. Takes about half a minute.

Usage: scripts/oldrowstest.py [--keep]
"""
import os, re, time, urllib.parse

from fedlab import BACKEND, base, check, query, run_lab, wait_for
from roomadminfedtest import API, admin, ok, room_path

os.environ["ASAROTON_TEST_SHORT_WAITS"] = "1"
SAID = "removed old transaction IDs"
AGE = 31 * 24 * 60 * 60 * 1000
q = lambda s: urllib.parse.quote(s, safe="")


def number(table, where="1=1"):
    return int(query(f"SELECT count(*) FROM {table} WHERE {where}")[0][0])


def newest():
    return int(query("SELECT max(stream_id) FROM device_list_changes")[0][0])


def make_old():
    """Everything until now was more than thirty days ago. How many rows are to go."""
    changes = query("SELECT user_id, device_id, only_for FROM device_list_changes")
    ids = number("event_txn_ids")
    query(f"UPDATE event_txn_ids SET created_ts = created_ts - {AGE}")
    query(f"UPDATE device_list_changes SET changed_ts = changed_ts - {AGE}")
    return ids, len(changes) - len(set(map(tuple, changes)))


def lose(event, echo):
    """One of the two rows of a message is gone already."""
    where = {"mysql": f"event_id = '{event}' AND is_echo = {int(echo)}"}.get(
        BACKEND, f"txn_id = 'event:{event}'" if echo else f"event_id = '{event}'")
    assert number(base("event_txn_ids"), where) == 1
    query(f"DELETE FROM {base('event_txn_ids')} WHERE {where}")


def run(hs, peers):
    peer = peers["peer"]
    _, operator = admin(hs)
    (alice, a), (bob, b), (carol, c), (_, d) = (hs.register(name) for name in ("alice", "bob", "carol", "dave"))
    device = {user: ok(hs, "GET", f"{API}/account/whoami", token=token)["device_id"] for user, token in ((alice, a), (bob, b), (carol, c))}

    def new_room():
        room = ok(hs, "POST", f"{API}/createRoom", {"preset": "public_chat", "room_version": "11"}, a)["room_id"]
        for token in (b, c, d):
            ok(hs, "POST", f"{room_path(room)}/join", {}, token)
        return room

    def say(room, txn):
        return ok(hs, "PUT", f"{room_path(room)}/send/m.room.message/{txn}", {"msgtype": "m.text", "body": txn}, a)["event_id"]

    def new_keys(user, token, n):
        name, key = device[user], str(n) * 43
        ok(hs, "POST", f"{API}/keys/upload", {"device_keys": {
            "user_id": user, "device_id": name, "algorithms": ["m.olm.v1.curve25519-aes-sha2"],
            "keys": {f"curve25519:{name}": key, f"ed25519:{name}": key}, "signatures": {user: {f"ed25519:{name}": "S" * 86}}}}, token)

    def place():
        return ok(hs, "GET", f"{API}/sync?timeout=0", token=d)["next_batch"]

    def heard(since):
        answer = ok(hs, "GET", f"{API}/sync?timeout=0&since={q(since)}", token=d)
        return sorted(answer.get("device_lists", {}).get("changed", []))

    def removed():
        """What the log says went, in all."""
        lines = [re.search(r"transaction_ids=(\d+) device_list_changes=(\d+)", line) for line in hs.log_lines(SAID)]
        return tuple(sum(int(line[part]) for line in lines) for part in (1, 2))

    def updates():
        return [edu["content"] for request in peer.requests() for edu in request["body"].get("edus", [])
                if edu["edu_type"] == "m.device_list_update" and edu["content"]["user_id"] == alice]

    room = new_room()
    peer.join(hs.fed, room, "x")
    since = place()
    for n in range(1, 4):
        new_keys(alice, a, n)
    for n in range(1, 3):
        new_keys(bob, b, n)
    new_keys(carol, c, 1)
    assert wait_for(lambda: len(updates()) >= 3, 10)
    old = say(room, "old")
    ok(hs, "PUT", f"{API}/sendToDevice/m.test/old", {"messages": {bob: {"*": {}}}}, a)

    print("\n== one of the two rows of a message is gone already")
    for how in ("purge", "deletion"):
        other = new_room()
        messages = [say(other, f"{how}{n}") for n in range(3)]
        say(other, f"{how}-last")
        lose(messages[0], echo=False)
        lose(messages[1], echo=True)
        if how == "purge":
            path = f"/_synapse/admin/v1/purge_history/{q(other)}"
            purge = ok(hs, "POST", path, {"purge_up_to_ts": 1 << 42, "delete_local_events": True}, operator)["purge_id"]
            status = lambda: ok(hs, "GET", f"/_synapse/admin/v1/purge_history_status/{purge}", token=operator)
            assert wait_for(lambda: status()["status"] != "active", 30)
            check(status() == {"status": "complete", "deleted_events": 3}, f"a purge removes the messages ({status()})")
        else:
            ok(hs, "DELETE", f"/_synapse/admin/v1/rooms/{q(other)}", {"purge": True}, operator)
            check(wait_for(lambda: number("events", f"room_id = '{other}'") == 0, 30), "a deletion removes the room")
        rows = number("event_txn_ids", " OR ".join(f"event_id = '{e}' OR txn_id = 'event:{e}'" for e in messages))
        check(rows <= 1, f"{how}: a row that had lost its other half is all that can be left ({rows})")

    print("\n== the clean-up")
    check(not hs.log_lines(SAID), "nothing is old, and the log says nothing")
    named = heard(since)
    check({alice, bob, carol} <= set(named), f"a sync names the three whose devices changed ({named})")
    ids, changes = make_old()
    assert ids and changes >= 3
    done = wait_for(lambda: removed() == (ids, changes), 15)
    check(done, f"the log says how many rows went ({removed()}, to go were {ids, changes})")
    check(number("event_txn_ids") == 0, "all old transaction IDs are gone")
    rows = query("SELECT user_id, device_id, only_for FROM device_list_changes")
    check(len(rows) == len(set(map(tuple, rows))), f"of each device one change is left ({len(rows)} rows)")
    check(heard(since) == named, f"a sync from before all of it still names them ({heard(since)})")
    r = ok(hs, "GET", f"{API}/keys/changes?from={q(since)}&to={q(place())}", token=d)
    check(sorted(r["changed"]) == named, f"and so does /keys/changes ({r['changed']})")
    last = max(update["stream_id"] for update in updates())
    new_keys(alice, a, 4)
    told = wait_for(lambda: updates()[-1]["stream_id"] > last, 10)
    check(told and updates()[-1]["prev_id"] == [last], f"another server hears of the next change, and which came before it ({updates()[-1]['prev_id']}, {last})")

    new = say(room, "new")
    lines = len(hs.log_lines(SAID))
    time.sleep(2.5)
    check(say(room, "new") == new, "a new message that is sent again is the same event")
    txn = lambda event: ok(hs, "GET", f"{room_path(room)}/event/{q(event)}", token=a)["unsigned"].get("transaction_id")
    check((txn(new), txn(old)) == ("new", None), f"its sender sees the transaction ID of that one only ({txn(new)}, {txn(old)})")
    check(len(hs.log_lines(SAID)) == lines, "and the log has no more to say")

    print("\n== a stop right after the clean-up")
    before, highest, had = place(), newest(), removed()
    ids, changes = make_old()
    assert changes == 1 and wait_for(lambda: removed() == (had[0] + ids, had[1] + changes), 15)
    hs.proc.kill()
    hs.proc.wait()
    hs.start()
    check(heard(since) == named and heard(before) == [], "after a restart the same syncs get the same answers")
    after = place()
    new_keys(carol, c, 2)
    check(heard(before) == heard(after) == [carol], "and the next change comes after both")
    check(newest() > highest, f"further on in the stream ({highest}, {newest()})")


if __name__ == "__main__":
    run_lab(["peer"], run)
