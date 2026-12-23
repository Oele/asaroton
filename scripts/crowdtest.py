"""Many clients of one server write at the same moment, and no request may fail.

  python3 scripts/crowdtest.py [ROUNDS]

Meant for MySQL (ASAROTON_LAB_BACKEND=mysql): InnoDB ends one of two transactions that wait for
each other, and the store has to run it again without a client noticing. That happens most on an
empty server, where every new row belongs in the same gap of an index, so each round starts one.
"""
import json
import sys
import threading
import urllib.parse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

import fedlab
from fedlab import check

CROWD = 16
q = lambda text: urllib.parse.quote(text, safe="")


def crowd(hs, work, wrong):
    """Run work(n) for the whole crowd from one starting shot and return the results."""
    gate = threading.Barrier(CROWD)

    def one(n):
        def ask(method, path, body=None, token=None):
            status, answer = hs.req(method, "/_matrix/client/v3" + path, body, token)
            if status != 200:
                wrong.append((method, path.split("?")[0], status, json.dumps(answer)[:120]))
            return answer
        gate.wait()
        return work(n, ask)
    with ThreadPoolExecutor(CROWD) as pool:
        return list(pool.map(one, range(CROWD)))


def scene(hs, wrong):
    def register(n, ask):
        got = ask("POST", "/register", {"username": f"user{n}", "password": "pwpwpwpw", "device_id": f"DEV{n}",
                                        "auth": {"type": "m.login.dummy"}})
        return got.get("access_token"), got.get("user_id")
    people = crowd(hs, register, wrong)
    if wrong:
        return
    token = lambda n: people[n][0]

    def settle(n, ask):
        user = people[n][1]
        for turn in range(3):
            ask("PUT", f"/user/{q(user)}/account_data/org.example.box{turn}", {"n": n}, token(n))
            ask("PUT", f"/profile/{q(user)}/displayname", {"displayname": f"User {n}.{turn}"}, token(n))
            ask("POST", "/keys/upload", {"one_time_keys": {f"curve25519:{turn}{k}": f"key{n}{k}" for k in range(5)}}, token(n))
            ask("POST", f"/user/{q(user)}/filter", {"room": {"timeline": {"limit": turn + 1}}}, token(n))
            ask("POST", "/login", {"type": "m.login.password", "password": "pwpwpwpw", "device_id": f"MORE{turn}",
                                   "identifier": {"type": "m.id.user", "user": f"user{n}"}})
        return ask("POST", "/createRoom", {"preset": "public_chat", "room_alias_name": f"room{n}"}, token(n)).get("room_id")
    rooms = crowd(hs, settle, wrong)
    if None in rooms:
        return
    shared = rooms[0]
    crowd(hs, lambda n, ask: n and ask("POST", f"/join/{q(shared)}", {}, token(n)), wrong)

    def talk(n, ask):
        for turn in range(4):
            sent = ask("PUT", f"/rooms/{q(shared)}/send/m.room.message/t{turn}",
                       {"msgtype": "m.text", "body": f"message {turn} of {n}"}, token(n))
            if "event_id" not in sent:
                continue
            event = q(sent["event_id"])
            ask("POST", f"/rooms/{q(shared)}/receipt/m.read/{event}", {}, token(n))
            ask("PUT", f"/rooms/{q(shared)}/send/m.reaction/r{turn}", {"m.relates_to": {
                "rel_type": "m.annotation", "event_id": sent["event_id"], "key": str(n)}}, token(n))
            to = people[(n + 1 + turn) % CROWD][1]
            ask("PUT", f"/sendToDevice/org.example.box/d{turn}", {"messages": {to: {"*": {"n": n}}}}, token(n))
            ask("PUT", f"/rooms/{q(rooms[n])}/state/m.room.topic", {"topic": f"{turn}"}, token(n))
            ask("GET", "/sync?timeout=0", None, token(n))
            ask("PUT", f"/rooms/{q(shared)}/redact/{event}/x{turn}", {}, token(n))
    crowd(hs, talk, wrong)

    def leave(n, ask):
        ask("POST", f"/rooms/{q(rooms[n])}/leave", {}, token(n))
        ask("POST", "/logout/all", {}, token(n))
    crowd(hs, leave, wrong)


def main():
    rounds = int(sys.argv[1]) if len(sys.argv) > 1 else 2
    for number in range(rounds):
        wrong = []
        with fedlab.single_server([fedlab.Peer("unused")], keep_on_failure=True) as hs:
            hs.start()
            scene(hs, wrong)
            kinds = Counter(f"{method} {path.split('/')[1]} {status} {answer}" for method, path, status, answer in wrong)
            check(not wrong, f"round {number}: every request succeeded {dict(kinds) or ''}")
            with open(hs.log, encoding="utf-8", errors="replace") as log:
                again = sum("write tried again after a deadlock" in line for line in log)
            print(f"note: {again} writes ran again after a deadlock")
    print("\nFAILED" if fedlab.failures else "\nall passed")
    sys.exit(1 if fedlab.failures else 0)


if __name__ == "__main__":
    main()
