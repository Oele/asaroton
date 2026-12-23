#!/usr/bin/env python3
"""Concurrent authenticated requests update last-seen once per user and device.

The Rust reservation tests cover the minute boundary. This lab checks what
actually commits to PostgreSQL on first use and immediate reuse of each token.

Usage: scripts/deviceactivitytest.py [--keep] (requires scripts/fedlab.py)
"""
import threading
import time
from concurrent.futures import ThreadPoolExecutor

from fedlab import BACKEND, base, check, create_trigger, lab_table, query, run_lab, wait_for

API = "/_matrix/client/v3"


def burst(hs, sessions):
    requests = list(sessions.items()) * 8
    ready = threading.Barrier(len(requests), timeout=10)

    def whoami(session):
        (user, device), token = session
        ready.wait()
        status, reply = hs.req("GET", API + "/account/whoami", token=token)
        if status != 200 or (reply.get("user_id"), reply.get("device_id")) != (user, device):
            raise AssertionError(f"whoami failed for {user} on {device} (HTTP {status})")

    with ThreadPoolExecutor(max_workers=len(requests)) as pool:
        list(pool.map(whoami, requests))


def activity():
    # Keep every committed update, even two with the same millisecond timestamp.
    return query("""
        SELECT a.user_id, a.device_id, a.seen, d.last_seen_ts
        FROM lab_activity a LEFT JOIN devices d USING (user_id, device_id)
        ORDER BY a.user_id, a.device_id
    """)


def run(hs, peers):
    users = {}
    sessions = {}
    for name in ("alice", "bob"):
        status, reply = hs.req("POST", API + "/register", {
            "username": name, "password": "pwpwpwpw", "auth": {"type": "m.login.dummy"},
            "device_id": "PHONE",
        })
        assert status == 200 and reply["device_id"] == "PHONE"
        users[name] = reply["user_id"]
        sessions[users[name], "PHONE"] = reply["access_token"]
    status, laptop = hs.req("POST", API + "/login", {
        "type": "m.login.password", "identifier": {"type": "m.id.user", "user": "alice"},
        "password": "pwpwpwpw", "device_id": "LAPTOP",
    })
    assert status == 200 and laptop["device_id"] == "LAPTOP"
    assert len(sessions) == 2 and laptop["user_id"] == users["alice"]

    query("CREATE TABLE lab_activity (user_id text, device_id text, seen bigint)")
    if BACKEND != "postgres":
        user = "NEW.user_id" if BACKEND == "sqlite" else f"(SELECT user_id FROM {base('users')} WHERE id = NEW.user_pk)"
        same = "IS" if BACKEND == "sqlite" else "<=>"
        create_trigger("record_activity", "AFTER UPDATE", "devices", f"NOT (NEW.last_seen_ts {same} OLD.last_seen_ts)",
                       f"INSERT INTO {lab_table('lab_activity')} VALUES ({user}, NEW.device_id, NEW.last_seen_ts)")
    else:
        query("""
        CREATE FUNCTION lab_record_activity() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            INSERT INTO lab_activity VALUES (NEW.user_id, NEW.device_id, NEW.last_seen_ts);
            RETURN NEW;
        END;
        $$;
        CREATE TRIGGER record_activity AFTER UPDATE OF last_seen_ts ON devices
            FOR EACH ROW EXECUTE FUNCTION lab_record_activity();
    """)

    started = time.monotonic()
    first = time.time_ns() // 1_000_000
    burst(hs, sessions)
    # The HTTP response need not wait for the background write.
    check(wait_for(lambda: len(activity()) >= 2, 5), "both phone writes committed after first use")
    phones = activity()
    end = time.time_ns() // 1_000_000
    check([(u, d) for u, d, _, _ in phones] == sorted(sessions)
          and all(seen == stored and first <= int(seen) <= end for _, _, seen, stored in phones),
          f"both users' phones recorded one current timestamp each ({phones})")

    # A fresh device proves writes are still happening while both phones are throttled.
    second = time.time_ns() // 1_000_000
    sessions[laptop["user_id"], "LAPTOP"] = laptop["access_token"]
    burst(hs, sessions)
    check(wait_for(lambda: any(d == "LAPTOP" for _, d, _, _ in activity()), 5),
          "the laptop write committed after first use")
    rows = activity()
    end = time.time_ns() // 1_000_000
    check([(u, d) for u, d, _, _ in rows] == sorted(sessions)
          and [row for row in rows if row[1] == "PHONE"] == phones
          and all(seen == stored and second <= int(seen) <= end
                  for _, d, seen, stored in rows if d == "LAPTOP"),
          f"only the new laptop recorded activity on the second burst ({rows})")

    burst(hs, sessions)
    time.sleep(1)  # allow unexpected background writes to commit before the final count
    check(activity() == rows, "an immediate repeat left all three devices unchanged")
    check(time.monotonic() - started < 60, "all requests finished within one minute")


if __name__ == "__main__":
    run_lab([], run)
