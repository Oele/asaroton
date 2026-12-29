#!/usr/bin/env python3
"""What a waiting sliding sync wakes for, and what a list costs.

On both sliding sync endpoints:

  1. A connection without lists and room subscriptions (matrix-rust-sdk has one for its encryption)
     is told nothing of what is said in rooms, and messages, typing and receipts do not wake it.
  2. What it is told wakes it at once: a to-device message, another's changed devices, and
     whoever comes into a room of Alice's or goes out of the last one, a member of this server or of
     another; also when this server missed the join, and learns of it with a later message; a room
     that Alice enters or leaves on another device; and, with the profiles extension (which only the
     unstable endpoint has), a changed name and somebody new.
  3. A connection with a list is not woken by a room that Alice left, and is by an invitation back
     into it, and by what is said there once she is in again.
  4. A list without a filter on the encryption or the type of a room asks the database no more for
     fourteen rooms than for two, and one with such a filter a single question more. The filters give
     the right rooms.

Needs what scripts/fedlab.py needs. Takes about two minutes.

Usage: scripts/ssquietwaittest.py [--keep]
"""
import os, time, uuid
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import quote

os.environ["RUST_LOG"] = "info,sqlx::query=debug"

from fedlab import RoomThere, check, run_lab, wait_for

API = "/_matrix/client/v3"
UNSTABLE = "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync"
V4 = "/_matrix/client/v4/sync"
# How long the waits are that nothing may end, and how many messages come meanwhile: more than the
# times that a waiting request looks again before it gives up.
WAIT, MANY = 5, 30
SOON = 2.5
ENCRYPTION = {"to_device": {"enabled": True}, "e2ee": {"enabled": True}}
PROFILES = {"org.matrix.msc4262.profiles": {"enabled": True}}


class Client:
    """One connection of a user's."""

    def __init__(self, hs, token, path, lists=None, extensions=None):
        self.hs, self.token, self.path, self.pos = hs, token, path, None
        self.body = {"conn_id": uuid.uuid4().hex}
        if lists:
            self.body["lists"] = lists
        if extensions:
            self.body["extensions"] = {name: dict(of) for name, of in extensions.items()}

    def sync(self, wait=0):
        body, query, wait = self.body, "", int(wait * 1000)
        if self.path == V4:
            body = {**body, "timeout": wait, **({"pos": self.pos} if self.pos else {})}
        else:
            query = f"?timeout={wait}" + (f"&pos={quote(self.pos)}" if self.pos else "")
        st, r = self.hs.req("POST", self.path + query, body, self.token)
        assert st == 200, (st, r)
        self.pos = r["pos"]
        if "to_device" in r.get("extensions", {}):
            self.body["extensions"]["to_device"]["since"] = r["extensions"]["to_device"]["next_batch"]
        return r

    def settled(self):
        """The connection, with nothing left to tell."""
        self.sync()
        for _ in range(5):
            self.sync(0.3)
        return self


def devices(r):
    """(changed, left) of an answer."""
    lists = r.get("extensions", {}).get("e2ee", {}).get("device_lists", {})
    return set(lists.get("changed", [])), set(lists.get("left", []))


def run(hs, peers):
    peer = peers["peer"]

    def ok(token, method, path, body=None):
        st, r = hs.req(method, f"{API}/{path}", body, token)
        assert st == 200, (path, st, r)
        return r

    make = lambda token, **more: ok(token, "POST", "createRoom", {"preset": "public_chat", "room_version": "11", **more})["room_id"]
    join = lambda token, room: ok(token, "POST", f"join/{quote(room)}", {})
    act = lambda token, room, action, user: ok(token, "POST", f"rooms/{quote(room)}/{action}", {"user_id": user})
    leave = lambda token, room: ok(token, "POST", f"rooms/{quote(room)}/leave", {})

    def during(client, action, wait):
        """The answer to a request that waits, how long after `action` it came, and how long it took."""
        def ask():
            began = time.monotonic()
            r = client.sync(wait)
            return r, began, time.monotonic()
        with ThreadPoolExecutor(1) as pool:
            answer = pool.submit(ask)
            time.sleep(0.7)
            action()
            acted = time.monotonic()
            r, began, ended = answer.result()
        return r, ended - acted, ended - began

    def chatter(b, bob, room):
        def talk():
            for n in range(MANY):
                hs.message(b, room, f"message {n}")
            hs.typing(b, room, bob, True)
            hs.typing(b, room, bob, False)
            last = ok(b, "GET", f"rooms/{quote(room)}/messages?dir=b&limit=1")["chunk"][0]["event_id"]
            ok(b, "POST", f"rooms/{quote(room)}/receipt/m.read/{quote(last)}", {})
        return talk

    for path in (UNSTABLE, V4):
        name = "v4" if path == V4 else "unstable"
        # Nobody shares a room with Alice from the other endpoint's turn.
        (alice, a), (bob, b), (carol, c) = (hs.register(f"{who}-{name}") for who in ("alice", "bob", "carol"))
        alices_device = hs.req("GET", f"{API}/account/whoami", None, a)[1]["device_id"]
        everything = {"all": {"timeline_limit": 1, "required_state": {} if path == V4 else [], **({} if path == V4 else {"ranges": [[0, 99]]})}}
        print(f"-- {name}: a connection without rooms")
        there, u1, u2 = RoomThere.made(peer, hs, a, f"one-{name}", f"two-{name}")
        room = there.room_id
        join(b, room)
        hs.message(a, room, "hello")

        def waits_on(client, what, action):
            r, _, took = during(client, action, WAIT)
            check(took > WAIT - 0.5, f"{what} do not end the wait ({took:.1f} s)")
            check(devices(r) == (set(), set()), "and nothing is told")

        def wakes(what, action, told, extensions=ENCRYPTION):
            client = Client(hs, a, path, extensions=extensions).settled()
            r, after, _ = during(client, action, WAIT * 3)
            check(told(r), f"{what}: it is told ({devices(r)})")
            check(after < SOON, f"at once ({after:.1f} s)")

        changed = lambda user: lambda r: user in devices(r)[0]
        left = lambda user: lambda r: user in devices(r)[1]
        waits_on(Client(hs, a, path, extensions=ENCRYPTION).settled(), f"{MANY} messages, typing and a receipt", chatter(b, bob, room))
        wakes("a to-device message", lambda: ok(b, "PUT", f"sendToDevice/m.test/{uuid.uuid4().hex}", {"messages": {alice: {alices_device: {"n": 1}}}}),
              lambda r: [e["content"] for e in (lambda of: of.get("events") or of.get("messages") or [])(r["extensions"].get("to_device", {}))] == [{"n": 1}])

        def new_devices():
            st, r = peer.fed(hs.fed, "PUT", f"/_matrix/federation/v1/send/{uuid.uuid4().hex}", {"origin": peer.name, "origin_server_ts": 1, "pdus": [], "edus": [
                {"edu_type": "m.device_list_update", "content": {"user_id": u1, "device_id": "D", "stream_id": 5, "prev_id": [], "deleted": True}}]})
            assert st == 200, r
        wakes("another's devices", new_devices, changed(u1))
        wakes("a local user who joins", lambda: join(c, room), changed(carol))
        wakes("and leaves", lambda: leave(c, room), left(carol))
        wakes("a user of another server who joins", lambda: peer.join(hs.fed, room, f"three-{name}"), changed(f"@three-{name}:{peer.name}"))
        wakes("and leaves", lambda: peer.leave(hs.fed, room, f"three-{name}"), left(f"@three-{name}:{peer.name}"))
        there.look()
        missed = f"@missed-{name}:{peer.name}"

        def after_a_gap():
            there.member(missed, "join")
            assert there.after_gap(u1) == {}
        wakes("a join that was missed, with a message", after_a_gap, changed(missed))
        check(missed in there.joined(), "and is in the room")
        theirs = make(b)
        wakes("a room that Alice joins elsewhere", lambda: join(a, theirs), changed(bob))
        leave(b, room)
        wakes("and leaves", lambda: leave(a, theirs), left(bob))
        join(b, room)
        if path == UNSTABLE:
            profiles = lambda r: r["extensions"].get("org.matrix.msc4262.profiles", {})
            wakes("a changed name, with the profiles extension",
                  lambda: ok(b, "PUT", f"profile/{quote(bob)}/displayname", {"displayname": "Robert"}), lambda r: "Robert" in str(profiles(r)), PROFILES)
            wakes("somebody new, with that extension", lambda: join(c, room), lambda r: carol in str(profiles(r)), PROFILES)

        print(f"-- {name}: a room that Alice left")
        gone = make(b, name="Gone")
        join(a, gone)
        leave(a, gone)
        client = Client(hs, a, path, everything, ENCRYPTION).settled()
        waits_on(client, f"{MANY} messages there", chatter(b, bob, gone))
        r, after, _ = during(client, lambda: act(b, gone, "invite", alice), WAIT * 3)
        check(gone in r["rooms"] and after < SOON, f"an invitation back does, at once ({after:.1f} s)")
        client.settled()
        r, after, _ = during(client, lambda: join(a, gone), WAIT * 3)
        check(gone in r["rooms"] and after < SOON, f"and so does her join ({after:.1f} s)")
        client.settled()
        r, after, _ = during(client, lambda: hs.message(b, gone, "welcome back"), WAIT * 3)
        check(gone in r["rooms"] and after < SOON, f"and then a message there ({after:.1f} s)")

    print("-- lists and filters")
    _, d = hs.register("dave")

    def asked(**filters):
        """How many statements a first request takes that shows one room, and how many rooms the list has."""
        client, other = (Client(hs, d, UNSTABLE, {"all": {"timeline_limit": 0, "required_state": [], "ranges": [[0, 0]], **({"filters": filters} if filters else {})}})
                         for _ in range(2))
        # The unread counts of the room that is shown are looked up once, and then kept.
        other.sync()
        time.sleep(0.3)
        # MySQL ends each use of a connection with a ROLLBACK.
        questions = lambda: len([line for line in hs.log_lines("rows_returned=") if "ROLLBACK" not in line])
        before = questions()
        count = client.sync()["lists"]["all"]["count"]
        return questions() - before, count

    encryption = [{"type": "m.room.encryption", "state_key": "", "content": {"algorithm": "m.megolm.v1.aes-sha2"}}]
    make(d, name="Plain")
    make(d, name="Secret", initial_state=encryption)
    (two, count), (two_kinds, _) = asked(), asked(is_encrypted=True)
    check(count == 2, f"a list of two rooms ({count})")
    for n in range(4):
        make(d, name=f"Space {n}", creation_content={"type": "m.space"})
        make(d, name=f"Other {n}", creation_content={"type": "org.x.other"}, initial_state=encryption)
        make(d, name=f"More {n}")
    (many, count), (many_kinds, encrypted) = asked(), asked(is_encrypted=True)
    check(count == 14 and many == two, f"a list of {count} takes no more statements ({two}, then {many})")
    check(many_kinds == two_kinds and many_kinds <= many + 1, f"and one more with a filter on the encryption ({two_kinds}, then {many_kinds})")
    counts = {str(filters): asked(**filters)[1] for filters in (
        {"is_encrypted": False}, {"room_types": ["m.space"]}, {"room_types": [None]}, {"not_room_types": ["m.space"]}, {"not_room_types": ["m.space", None]},
        {"is_encrypted": True, "room_types": [None]})}
    check(encrypted == 5 and list(counts.values()) == [9, 4, 6, 10, 4, 1], f"the filters give the right rooms ({encrypted}, {counts})")


if __name__ == "__main__":
    run_lab(["peer"], run)
