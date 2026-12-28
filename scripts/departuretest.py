#!/usr/bin/env python3
"""What a deactivation has to do is done, also when the server is stopped halfway.

Deactivating an account ends its sessions at once. Then it leaves its rooms, and an erasure
deletes its data. Alice has 200 rooms that Ann and Bob are in too:

  * the server is killed while it leaves Bob's rooms. The next start finishes it: every room is
    left, once. He did not ask for an erasure and keeps his data;
  * so it goes with Ann, when the server is told to stop. She asked for an erasure: her account
    data, key backups and cross-signing keys are gone. An administrator asks for Bob's later, and
    that is done as well;
  * a room that cannot be left holds up neither the others nor the erasure. After some tries it is
    left at that, with a line in the log;
  * an account that is given back while its rooms are still being left keeps the rest. Its name is
    erased by then, and those rooms hear of that soon;
  * another server that does not answer keeps nobody waiting for long.

Needs what scripts/fedlab.py needs. Takes about three minutes.

Usage: scripts/departuretest.py [--keep]     (--keep leaves the work directory and database)
"""
import re
import signal
import threading
import time
from concurrent.futures import ThreadPoolExecutor

from fedlab import base, changed, check, run_lab, set_current_state, signed_event, sql_json, wait_for
from redactionordertest import API, FED, q
from roomadminfedtest import admin, ok

ROOMS = 200
PASSWORD = "pwpwpwpw"


def scenario(hs, peers):
    slow = peers["slow"]
    operator, op = admin(hs)
    alice, a = hs.register("alice")
    pool = ThreadPoolExecutor(8)

    def new_rooms(count, *members):
        def make(_):
            room = ok(hs, "POST", API + "/createRoom", {"preset": "public_chat"}, a)["room_id"]
            for token in members:
                ok(hs, "POST", f"{API}/join/{q(room)}", {}, token)
            return room

        return list(pool.map(make, range(count)))

    def fill(user, token):
        """Everything that an erasure deletes."""
        path = f"{API}/user/{q(user)}"
        ok(hs, "PUT", f"{path}/account_data/org.example.private", {"n": 1}, token)
        ok(hs, "PUT", f"{API}/profile/{q(user)}/displayname", {"displayname": "A name"}, token)
        version = ok(hs, "POST", f"{API}/room_keys/version", {"algorithm": "m.megolm_backup.v1.curve25519-aes-sha2", "auth_data": {"public_key": "abc"}}, token)["version"]
        session = {"first_message_index": 0, "forwarded_count": 0, "is_verified": True, "session_data": {"ciphertext": "x"}}
        ok(hs, "PUT", f"{API}/room_keys/keys/{q('!r:' + hs.name)}/session?version={version}", session, token)
        hs.query(f"INSERT INTO {base('cross_signing_keys')} (user_id, key_type, key_json, updated_ts) VALUES ('{user}', 'master', '{{}}', 1)")
        hs.query(f"INSERT INTO {base('key_signatures')} (target_user_id, target_key_id, signing_user_id, signing_key_id, signature) VALUES ('{alice}', 'k', '{user}', 'ed25519:x', 'sig')")

    def data(user):
        count = lambda table, column="user_id": int(hs.query(f"SELECT count(*) FROM {table} WHERE {column} = '{user}'")[0][0])
        found = {table: count(table) for table in ("account_data", "key_backup_versions", "key_backup_keys", "cross_signing_keys", "erased_users")}
        found["key_signatures"] = count("key_signatures", "signing_user_id")
        found["name"] = int(hs.query(f"SELECT count(*) FROM users WHERE user_id = '{user}' AND display_name IS NOT NULL")[0][0])
        return found

    kept = {"account_data": 1, "key_backup_versions": 1, "key_backup_keys": 1, "cross_signing_keys": 1, "erased_users": 0, "key_signatures": 1, "name": 1}
    gone = {**dict.fromkeys(kept, 0), "erased_users": 1}

    def joined(user):
        return int(hs.query(f"SELECT count(*) FROM room_memberships WHERE user_id = '{user}' AND membership = 'join'")[0][0])

    def leaves(user):
        membership = sql_json("json", "content", "membership")
        return int(hs.query(f"SELECT count(*) FROM events WHERE event_type = 'm.room.member' AND state_key = '{user}' AND {membership} = 'leave'")[0][0])

    def deactivate(name, token, erase):
        path = API + "/account/deactivate"
        st, r = hs.req("POST", path, {"erase": erase}, token)
        auth = {"type": "m.login.password", "identifier": {"type": "m.id.user", "user": name}, "password": PASSWORD, "session": r["session"]}
        return hs.req("POST", path, {"erase": erase, "auth": auth}, token)

    def unfinished():
        return [user for user, in hs.query("SELECT user_id FROM unfinished_departures")]

    def broken_off(name, user, token, erase, how):
        """Deactivates, and ends the server when some of the rooms are left. How many were not."""
        answers = []

        def request():
            try:
                answers.append(deactivate(name, token, erase)[0])
            except OSError as error:
                answers.append(type(error).__name__)

        thread = threading.Thread(target=request)
        thread.start()
        assert wait_for(lambda: joined(user) < ROOMS - 5, 30, 0.01)
        hs.proc.send_signal(how)
        started = time.time()
        hs.proc.wait(30)
        took, hs.proc = time.time() - started, None
        thread.join()
        return joined(user), answers, took

    ann, bob = hs.register("ann"), hs.register("bob")
    rooms = new_rooms(ROOMS, ann[1], bob[1])
    for user, token in (ann, bob):
        fill(user, token)
        assert data(user) == kept, data(user)

    for name, (user, token), erase, how in (("bob", bob, False, signal.SIGKILL), ("ann", ann, True, signal.SIGTERM)):
        print(f"\n== {how.name} while {name} is deactivated, erase: {erase}")
        left_over, answers, took = broken_off(name, user, token, erase, how)
        check(0 < left_over < ROOMS and took < 8, f"the server ends in the middle, with {left_over} rooms not left yet ({took:.1f} s, answered {answers})")
        stuck = None
        if name == "ann":
            # One of the rooms that are left over has lost her membership from its state.
            stuck, = hs.query(f"SELECT room_id FROM room_memberships WHERE user_id = '{user}' AND membership = 'join' ORDER BY room_id LIMIT 1")[0]
            set_current_state(stuck, "m.room.member", user, None)
        hs.start()
        want = 1 if stuck else 0
        wait_for(lambda: joined(user) == want, 60, 0.3)
        check(joined(user) == want and leaves(user) == ROOMS - want, f"after the next start the others are left as well, each once ({joined(user)} not, {leaves(user)} leaves)")
        wait_for(lambda: data(user) == (gone if erase else kept), 5)
        found = data(user)
        check(found == (gone if erase else kept), f"the data is {'gone' if erase else 'as it was'} ({found})")
        st, r = hs.req("GET", f"{API}/account/whoami", None, token)
        check(st == 401, f"and nobody can log in ({st})")
        if stuck:
            check(unfinished() == [user], "the room that cannot be left is not forgotten yet")
            changed(f"UPDATE {base('unfinished_departures')} SET since_ts = since_ts - 172800000")
            check(wait_for(lambda: unfinished() == [], 60, 0.5), "after two days and some tries it is")
            lines = [line for line in hs.log_lines("not tried again") if stuck in line]
            check(len(lines) == 1 and " WARN " in lines[0], f"which the log says ({len(lines)})")
        else:
            check(wait_for(lambda: unfinished() == [], 5), "nothing is left to be done")

    print("\n== an erasure that is asked for later")
    ok(hs, "POST", f"/_synapse/admin/v1/deactivate/{q(bob[0])}", {"erase": True}, op)
    check(data(bob[0]) == gone and unfinished() == [], f"is done as well ({data(bob[0])})")

    print("\n== an account is given back while it leaves its rooms")
    cas = hs.register("cas")
    pool_rooms = list(pool.map(lambda room: ok(hs, "POST", f"{API}/join/{q(room)}", {}, cas[1]), rooms))
    assert len(pool_rooms) == joined(cas[0]) == ROOMS
    thread = threading.Thread(target=deactivate, args=("cas", cas[1], True))
    thread.start()
    assert wait_for(lambda: joined(cas[0]) < ROOMS - 5, 30, 0.01)
    ok(hs, "PUT", f"/_synapse/admin/v2/users/{q(cas[0])}", {"deactivated": False}, op)
    thread.join()
    still = joined(cas[0])
    time.sleep(1)
    check(0 < still == joined(cas[0]) and unfinished() == [], f"it stays in the rest ({still})")
    named = lambda: int(hs.query(f"SELECT count(*) FROM room_memberships WHERE user_id = '{cas[0]}' AND membership = 'join' AND display_name IS NOT NULL")[0][0])
    check(wait_for(lambda: named() == 0, 10, 0.2) and joined(cas[0]) == still, f"without the name that was erased ({named()} still have it)")

    print("\n== another server does not answer")
    asked = []

    def hang(handler, m):
        asked.append(time.time())
        time.sleep(40)
        handler.close_connection = True

    slow.routes.append((re.compile(FED + r"/v1/make_leave/"), hang))
    dee = hs.register("dee")
    room = f"!slow:{slow.name}"
    event_id, event = signed_event(slow.name, slow.key, "ed25519:k1", {
        "type": "m.room.member", "room_id": room, "sender": f"@eve:{slow.name}", "state_key": dee[0], "content": {"membership": "invite"},
        "auth_events": [], "prev_events": [], "depth": 5, "origin_server_ts": int(time.time() * 1000)})
    st, r = slow.fed(hs.fed, "PUT", f"{FED}/v2/invite/{q(room)}/{q(event_id)}", {"room_version": "11", "event": event, "invite_room_state": []})
    assert st == 200, r
    ok(hs, "POST", f"{API}/join/{q(rooms[0])}", {}, dee[1])
    started = time.time()
    st, r = deactivate("dee", dee[1], False)
    took = time.time() - started
    check(st == 200 and took < 26 and asked and joined(dee[0]) == 0, f"the request is answered after {took:.0f} s, with the rooms here left ({st}, {joined(dee[0])})")
    check(wait_for(lambda: hs.query(f"SELECT membership FROM room_memberships WHERE user_id = '{dee[0]}' AND room_id = '{room}'") == [["leave"]], 30, 0.5)
          and wait_for(lambda: unfinished() == [], 5), "and the invitation goes when that server has had its time")


if __name__ == "__main__":
    run_lab(["slow"], scenario)
