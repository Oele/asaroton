#!/usr/bin/env python3
"""Synthetic client swarm: registers users, puts them in shared rooms, then hammers the
server with message sends and incremental syncs from many threads and reports throughput
and latency percentiles for successful requests. Any failed operation makes the run fail.

Usage: scripts/loadtest.py --base http://127.0.0.1:8008 --users 50 --rooms 10 --messages 20
"""
import argparse, http.client, json, random, string, threading, time, urllib.error, urllib.parse, urllib.request
from concurrent.futures import ThreadPoolExecutor


def call(base, method, path, body=None, token=None):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(base + path, data=data, method=method,
                                 headers={"Content-Type": "application/json",
                                          **({"Authorization": "Bearer " + token} if token else {})})
    t0 = time.perf_counter()
    try:
        try:
            response = urllib.request.urlopen(req, timeout=60)
        except urllib.error.HTTPError as error:
            response = error  # The registration challenge returns a session in its 401 body.
        with response:
            status = response.status
            raw = response.read()
    except (OSError, http.client.HTTPException):
        return None, {}, time.perf_counter() - t0
    try:
        out = json.loads(raw)
    except ValueError:
        out = {}
    return status, out if isinstance(out, dict) else {}, time.perf_counter() - t0


def has_field(data, field):
    return isinstance(data.get(field), str) and bool(data[field])


def setup_fields(operation, status, expected_status, data, *fields):
    if status != expected_status:
        detail = "connection failed" if status is None else f"HTTP {status}"
        raise SystemExit(f"{operation} failed: {detail}")
    for field in fields:
        if not has_field(data, field):
            raise SystemExit(f"{operation} failed: missing or invalid {field}")
    return tuple(data[field] for field in fields)


def register(base, name):
    payload = {"username": name, "password": "pw-" + name}
    path = "/_matrix/client/v3/register"
    status, data, _ = call(base, "POST", path, payload)
    if status == 401:
        session, = setup_fields("registration challenge", status, 401, data, "session")
        payload["auth"] = {"type": "m.login.dummy", "session": session}
        status, data, _ = call(base, "POST", path, payload)
    return setup_fields("registration", status, 200, data, "access_token", "user_id")


def percentiles(samples, *levels):
    if not samples:
        return "no successful samples"
    ordered = sorted(samples)
    parts = []
    for level in levels:
        index = min(len(ordered) - 1, len(ordered) * level // 100)
        parts.append(f"p{level} {ordered[index] * 1000:.0f}ms")
    return " ".join(parts)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", default="http://127.0.0.1:8008")
    ap.add_argument("--users", type=int, default=50, help="users to register (at least 1)")
    ap.add_argument("--rooms", type=int, default=10, help="shared rooms (zero requires --messages 0)")
    ap.add_argument("--messages", type=int, default=20, help="messages per user (zero skips sending)")
    ap.add_argument("--threads", type=int, default=32, help="worker threads (at least 1)")
    a = ap.parse_args()
    if a.users < 1:
        ap.error("--users must be at least 1")
    if a.threads < 1:
        ap.error("--threads must be at least 1")
    if a.messages < 0:
        ap.error("--messages must be zero or greater")
    if a.rooms < 0:
        ap.error("--rooms must be zero or greater")
    if a.rooms == 0 and a.messages > 0:
        ap.error("--rooms must be at least 1 when --messages is greater than 0")

    tag = "".join(random.choices(string.ascii_lowercase, k=5))
    lat = {"join": [], "send": [], "sync": [], "sync_incr": []}
    failures = dict.fromkeys(lat, 0)
    lock = threading.Lock()

    def record(kind, success, elapsed):
        with lock:
            if success:
                lat[kind].append(elapsed)
            else:
                failures[kind] += 1

    t_start = time.perf_counter()
    with ThreadPoolExecutor(a.threads) as ex:
        users = list(ex.map(lambda i: register(a.base, f"lt{tag}{i}"), range(a.users)))
    register_time = time.perf_counter() - t_start
    creator_tok = users[0][0]
    rooms = []
    for r in range(a.rooms):
        status, data, _ = call(a.base, "POST", "/_matrix/client/v3/createRoom",
                               {"preset": "public_chat", "name": f"load {tag} {r}"}, creator_tok)
        rid, = setup_fields("room creation", status, 200, data, "room_id")
        rooms.append(rid)

    def join_all(u):
        tok, _ = u
        for rid in rooms:
            status, data, dt = call(a.base, "POST", f"/_matrix/client/v3/join/{urllib.parse.quote(rid, safe='')}", {}, tok)
            record("join", status == 200 and has_field(data, "room_id"), dt)

    t0 = time.perf_counter()
    with ThreadPoolExecutor(a.threads) as ex:
        list(ex.map(join_all, users[1:]))
    join_time = time.perf_counter() - t0

    def chatter(u):
        tok, uid = u
        status, data, dt = call(a.base, "GET", "/_matrix/client/v3/sync?timeout=0", None, tok)
        synced = status == 200 and has_field(data, "next_batch")
        record("sync", synced, dt)
        since = data["next_batch"] if synced else None
        for i in range(a.messages):
            rid = random.choice(rooms)
            status, data, dt = call(a.base, "PUT",
                                    f"/_matrix/client/v3/rooms/{urllib.parse.quote(rid, safe='')}/send/m.room.message/{tag}{i}",
                                    {"msgtype": "m.text", "body": f"hello {i} from {uid}"}, tok)
            record("send", status == 200 and has_field(data, "event_id"), dt)
            if since is not None and i % 5 == 4:
                status, data, dt = call(a.base, "GET", f"/_matrix/client/v3/sync?timeout=0&since={urllib.parse.quote(since, safe='')}", None, tok)
                synced = status == 200 and has_field(data, "next_batch")
                record("sync_incr", synced, dt)
                if synced:
                    since = data["next_batch"]

    t0 = time.perf_counter()
    with ThreadPoolExecutor(a.threads) as ex:
        list(ex.map(chatter, users))
    chat_time = time.perf_counter() - t0
    joins, sends = len(lat["join"]), len(lat["send"])
    print(f"users={a.users} rooms={a.rooms} threads={a.threads}")
    print(f"registration of {a.users} users: {register_time:.1f}s")
    print(f"joins: {joins} in {join_time:.1f}s ({joins/join_time:.0f}/s), errors {failures['join']}, {percentiles(lat['join'], 50, 95)}")
    print(f"sends: {sends} in {chat_time:.1f}s ({sends/chat_time:.0f} msg/s), errors {failures['send']}, {percentiles(lat['send'], 50, 95, 99)}")
    for title, kind in (("initial sync", "sync"), ("incremental sync", "sync_incr")):
        print(f"{title}: {len(lat[kind])}, errors {failures[kind]}, {percentiles(lat[kind], 50, 95)}")
    return int(any(failures.values()))


if __name__ == "__main__":
    raise SystemExit(main())
