#!/usr/bin/env python3
"""What a waiting sync asks the database about whom it hears of.

News of a user's presence or devices concerns who shares a room with them. Ten users of this
server are in a room with sixty members of another one and wait, with classic sync and with
sliding sync; five others wait who are not in it.

  * A wait does not read all members of the room, before it begins or when it is woken.
  * News of a user of the other server who is in no room here wakes nobody, and takes no more than
    a few statements, however many wait.
  * That of a member wakes the ten and not the five.
  * Somebody who came into the room, or left it, during the wait is heard of from then on, or
    no longer.

Needs what scripts/fedlab.py needs. Takes two or three minutes.

Usage: scripts/waitingsynctest.py [--keep]
"""
import json, os, re, time, uuid
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import quote

os.environ["RUST_LOG"] = "info,sqlx::query=debug"

from fedlab import check, run_lab, wait_for

API = "/_matrix/client/v3"
SLIDING = "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync"
CROWD, INSIDE, OUTSIDE = 60, 10, 5
WAIT = 12


def run(hs, peers):
    peer = peers["peer"]

    def ok(token, method, path, body=None):
        st, r = hs.req(method, path, body, token)
        assert st == 200, (path, st, r)
        return r

    inside = {f"in{n}": hs.register(f"in{n}")[1] for n in range(INSIDE)}
    outside = {f"out{n}": hs.register(f"out{n}")[1] for n in range(OUTSIDE)}
    make = lambda token: ok(token, "POST", f"{API}/createRoom", {"preset": "public_chat", "room_version": "11", "name": "Hall"})["room_id"]
    room, other = make(inside["in0"]), make(outside["out0"])
    for name, token in [*inside.items(), *outside.items()]:
        ok(token, "POST", f"{API}/join/{quote(room if name in inside else other)}", {})
    for n in range(CROWD):
        peer.join(hs.fed, room, f"u{n}")
    far = lambda name: f"@{name}:{peer.name}"

    def edus(*edus):
        st, r = peer.fed(hs.fed, "PUT", f"/_matrix/federation/v1/send/{uuid.uuid4().hex}",
                         {"origin": peer.name, "origin_server_ts": 1, "pdus": [], "edus": list(edus)})
        assert st == 200, r

    turn = iter(range(1, 1000))

    def presence(name):
        edus({"edu_type": "m.presence", "content": {"push": [
            {"user_id": far(name), "presence": "online", "status_msg": f"number {next(turn)}", "last_active_ago": 1}]}})

    def devices(name):
        edus({"edu_type": "m.device_list_update", "content": {
            "user_id": far(name), "device_id": "D", "stream_id": next(turn), "prev_id": [], "deleted": True}})

    statements = lambda: hs.log_lines("rows_returned=")

    class Classic:
        what, news = "classic sync", (presence, devices)
        filter = quote(json.dumps({"room": {"timeline": {"limit": 1}, "state": {"lazy_load_members": True}}}))

        def __init__(self, token):
            self.token, self.since = token, None
            self.sync(0)

        def sync(self, wait=WAIT):
            """Who comes with news in the next answer."""
            since = f"&since={self.since}" if self.since else ""
            r = ok(self.token, "GET", f"{API}/sync?set_presence=offline&filter={self.filter}&timeout={wait * 1000}{since}")
            self.since = r["next_batch"]
            return {e["sender"] for e in r.get("presence", {}).get("events", [])} | set(r.get("device_lists", {}).get("changed", []))

    class Sliding:
        what, news = "sliding sync", (devices,)

        def __init__(self, token):
            self.token, self.pos = token, None
            self.sync(0)
            self.sync(0)

        def sync(self, wait=WAIT):
            pos = f"&pos={self.pos}" if self.pos else ""
            r = ok(self.token, "POST", f"{SLIDING}?timeout={wait * 1000}{pos}", {"conn_id": "c", "extensions": {"e2ee": {"enabled": True}}, "lists": {
                "all": {"ranges": [[0, 9]], "timeline_limit": 1, "required_state": []}}})
            self.pos = r["pos"]
            return set(r["extensions"].get("e2ee", {}).get("device_lists", {}).get("changed", []))

    def waiting(clients, during):
        """What `during` returns, and whom each of the clients hears of, after how long."""
        def one(client):
            began = time.monotonic()
            return client.sync(), time.monotonic() - began
        with ThreadPoolExecutor(max_workers=len(clients)) as pool:
            answers = [pool.submit(one, client) for client in clients]
            time.sleep(3)
            result = during()
            return result, [answer.result() for answer in answers]

    for kind in (Classic, Sliding):
        print(f"-- {kind.what}")
        within, without = [kind(t) for t in inside.values()], [kind(t) for t in outside.values()]
        for client in within + without:
            # What came with the rooms is over.
            wait_for(lambda: not client.sync(0), 10)

        def strangers():
            before = len(statements())
            for tell in kind.news:
                tell("stranger")
            time.sleep(2)
            return [line for line in statements()[before:] if "room_memberships" in line]

        begin = len(statements())
        asked, heard = waiting(within + without, strangers)
        check(all(not who and took > WAIT - 1 for who, took in heard), f"nobody hears of a user in no room here, and all wait on ({sorted(round(took, 1) for _, took in heard)})")
        check(len(asked) <= 4 * len(kind.news), f"{len(heard)} waiting syncs ask a few times who shares a room with them, all together ({len(asked)})")
        for tell in kind.news:
            _, heard = waiting(within + without, lambda: tell("u1"))
            ten, five = heard[:INSIDE], heard[INSIDE:]
            check(all(who == {far("u1")} and took < 8 for who, took in ten), f"{tell.__name__} of a member: all in the room hear of it ({sum(far('u1') in who for who, _ in ten)})")
            check(all(not who and took > WAIT - 1 for who, took in five), f"and nobody else ({sum(bool(who) for who, _ in five)})")
        rows = [int(re.search(r"rows_returned=(\d+)", line)[1]) for line in statements()[begin:] if "room_memberships" in line]
        check(max(rows) < CROWD, f"no statement reads all {CROWD} members (most rows: {max(rows)})")

        # The news of `name` comes during the wait, after their join or leave.
        name = f"late{kind.what[0]}"
        for coming in (True, False):
            def moves():
                if coming:
                    peer.join(hs.fed, room, name)
                else:
                    ok(inside["in0"], "POST", f"{API}/rooms/{quote(room)}/kick", {"user_id": far(name)})
                for client in within[1:]:
                    # The join or leave itself is told first, and the clients wait again.
                    wait_for(lambda: not client.sync(0), 10)
            moves()
            _, heard = waiting(within[1:] + without, lambda: [tell(name) for tell in kind.news])
            told = [far(name) in who for who, _ in heard]
            check(told == [coming] * (INSIDE - 1) + [False] * OUTSIDE, f"who {'came into' if coming else 'left'} the room: {sum(told)} hear of them")

        # And in the same wait.
        client = within[1]
        name = f"soon{kind.what[0]}"

        def joins():
            for tell in kind.news:
                tell(name)
            time.sleep(1)
            peer.join(hs.fed, room, name)
        _, [(who, took)] = waiting([client], joins)
        heard = [who]
        wait_for(lambda: far(name) in heard[-1] or heard.append(client.sync(1)), 10)
        check(took < 8 and far(name) in heard[-1], f"who comes into the room after their news: that wakes the sync, which hears of them ({took:.1f} s)")


if __name__ == "__main__":
    run_lab(["peer"], run)
