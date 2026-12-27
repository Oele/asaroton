#!/usr/bin/env python3
"""The end of a knock and of an invitation in a room of another server, from both sides.

Of such a room this server has only the knock or the invitation. Two mock servers are in the room:
`there` takes the knocks and sends the invitations, `other` has a moderator too.

  * a user withdraws a knock: `there` takes the leave, with the reason. When it does not (it is
    gone, or left the room) another server that is known to be in the room is told, and when
    nobody takes it, the knock is gone here all the same. For classic and sliding sync, and the
    room can be forgotten. In rooms of version 7, 10, 11 and 12;
  * the reason for declining an invitation goes along too;
  * deactivating an account ends its knocks and invitations on the other servers as well, and so
    does closing a room as an administrator;
  * a moderator on `there` refuses a knock, or bans a user that somebody else invited: the user is
    told at once, when the event names the knock or invitation as it is here now. An invitation
    that a moderator who did not send it takes back stays, and nobody is asked about it;
  * one on `other` does: `there` is asked whether the user is still in, more than once. Only when
    it says no the event counts, and only for the knock that it was about.

Needs what scripts/fedlab.py needs. Takes about half a minute.

Usage: scripts/pendingleavetest.py [--keep]     (--keep leaves the work directory and database)
"""
import collections
import re
import threading
import time
import urllib.parse
import uuid

from fedlab import check, run_lab, signed_event, wait_for
from roomadminfedtest import admin

API, FED = "/_matrix/client/v3", "/_matrix/federation"
SLIDING = "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync"
q = lambda s: urllib.parse.quote(s, safe="")
NO = {"errcode": "M_FORBIDDEN", "error": "no"}


class Resident:
    """What a mock server does with the rooms it is in. `leave[room]` is how it answers
    `make_leave`: a list of statuses, the last of which stays."""

    def __init__(self, hs, peer):
        self.hs, self.peer = hs, peer
        self.leave = collections.defaultdict(lambda: [200])
        self.versions, self.state = {}, {}
        self.knocks, self.leaves, self.asked = {}, [], collections.Counter()
        gets = {"make_knock": self.make_knock, "make_leave": self.make_leave}
        puts = {"send_knock": self.send_knock, "send_leave": self.send_leave}
        for name, serve in gets.items():
            peer.routes.append((re.compile(FED + rf"/v\d/{name}/([^/]+)/([^/?]+)"), serve))
        for name, serve in puts.items():
            peer.put_routes.append((re.compile(FED + rf"/v\d/{name}/([^/]+)/([^/?]+)"), serve))

    def template(self, room, user, membership):
        some = ["$" + "a" * 43]
        return {"room_version": self.versions.get(room, "11"), "event": {
            "type": "m.room.member", "room_id": room, "sender": user, "state_key": user, "content": {"membership": membership},
            "depth": 9, "origin_server_ts": int(time.time() * 1000), "prev_events": some, "auth_events": some}}

    def make_knock(self, handler, m):
        handler.answer(200, self.template(*map(urllib.parse.unquote, m.groups()), "knock"))

    def send_knock(self, handler, m, body):
        room, event_id = map(urllib.parse.unquote, m.groups())
        self.knocks[room] = event_id
        handler.answer(200, {"knock_room_state": self.state.get(room, [
            {"type": "m.room.name", "state_key": "", "sender": f"@mod:{self.peer.name}", "content": {"name": "Theirs"}}])})

    def make_leave(self, handler, m):
        room, user = map(urllib.parse.unquote, m.groups())
        self.asked[room] += 1
        status = self.leave[room].pop(0) if len(self.leave[room]) > 1 else self.leave[room][0]
        if status == "hang up":
            handler.close_connection = True
            return handler.connection.close()
        handler.answer(status, self.template(room, user, "leave") if status == 200 else NO)

    def send_leave(self, handler, m, body):
        self.leaves.append((urllib.parse.unquote(m.group(1)), body["sender"], body["content"]))
        handler.answer(200, {})

    def left(self, room):
        return [(user, content) for where, user, content in self.leaves if where == room]

    def member(self, room, sender, target, membership, auth, depth=20):
        return signed_event(self.peer.name, self.peer.key, "ed25519:k1", {
            "type": "m.room.member", "room_id": room, "sender": f"@{sender}:{self.peer.name}", "state_key": target,
            "content": {"membership": membership}, "auth_events": auth, "prev_events": ["$" + "p" * 43], "depth": depth,
            "origin_server_ts": int(time.time() * 1000)})

    def push(self, room, sender, target, membership, auth, depth=20):
        event_id, event = self.member(room, sender, target, membership, auth, depth)
        st, r = self.peer.fed(self.hs.fed, "PUT", f"{FED}/v1/send/{uuid.uuid4().hex}",
                              {"origin": self.peer.name, "origin_server_ts": int(time.time() * 1000), "pdus": [event]})
        assert st == 200, (st, r)
        return event_id

    def invite(self, room, sender, target):
        event_id, event = self.member(room, sender, target, "invite", [], depth=5)
        st, r = self.peer.fed(self.hs.fed, "PUT", f"{FED}/v2/invite/{q(room)}/{q(event_id)}",
                              {"room_version": "11", "event": event, "invite_room_state": []})
        assert st == 200, (st, r)
        return event_id


class Client:
    def __init__(self, hs, name):
        self.hs = hs
        self.user, self.token = hs.register(name)

    def ask(self, method, path, body=None):
        return self.hs.req(method, path if path.startswith("/_matrix") else API + path, body, self.token)

    def knock(self, room, *via):
        st, r = self.ask("POST", f"/knock/{q(room)}?" + urllib.parse.urlencode([("via", peer.name) for peer in via]), {})
        assert st == 200, (st, r)

    def leave(self, room, reason=None):
        return self.ask("POST", f"/rooms/{q(room)}/leave", {"reason": reason} if reason else {})

    def sync(self, since=None, timeout=0):
        st, r = self.ask("GET", f"/sync?timeout={timeout}" + (f"&since={since}" if since else ""))
        assert st == 200, r
        return r["next_batch"], r["rooms"]

    def pending(self, room):
        """Whether the clients show it as an invitation or a knock: classic and sliding sync."""
        rooms = self.sync()[1]
        st, r = self.ask("POST", SLIDING, {"lists": {"all": {"ranges": [[0, 99]], "timeline_limit": 1, "required_state": []}}})
        assert st == 200, r
        found = r["rooms"].get(room, {})
        return room in {**rooms.get("invite", {}), **rooms.get("knock", {})}, "invite_state" in found or "stripped_state" in found

    def sliding(self):
        """A sliding sync connection that knows how things are: a function for what is new."""
        pos, conn = [None], uuid.uuid4().hex

        def step():
            body = {"conn_id": conn, "lists": {"all": {"ranges": [[0, 99]], "timeline_limit": 1, "required_state": [["m.room.member", "$ME"]]}}}
            st, r = self.ask("POST", SLIDING + (f"?pos={pos[0]}&timeout=0" if pos[0] else ""), body)
            assert st == 200, r
            pos[0] = r["pos"]
            return r["rooms"]

        step()
        return step

    def left_by(self, room, since):
        """The sender and the content of the event with which the room was left, says classic sync."""
        events = self.sync(since)[1].get("leave", {}).get(room, {})
        events = [*events.get("timeline", {}).get("events", []), *events.get("state", {}).get("events", [])]
        found = [(e["sender"], e["content"]["membership"]) for e in events if e["type"] == "m.room.member" and e["state_key"] == self.user]
        return found[-1] if found else None

    def forget(self, room):
        return self.ask("POST", f"/rooms/{q(room)}/forget", {})[0]


def scenario(hs, peers):
    there, other = Resident(hs, peers["there"]), Resident(hs, peers["other"])
    ann = Client(hs, "ann")
    numbers = iter(range(1000))
    new_room = lambda: f"!room{next(numbers)}:{there.peer.name}"

    def withdrawn(room, what, reason=None):
        before, since, sliding = ann.pending(room), ann.sync()[0], ann.sliding()
        waiting = []
        thread = threading.Thread(target=lambda: waiting.extend((ann.sync(since, 20000)[1].get("leave", {}), time.time())))
        thread.start()
        time.sleep(0.3)
        st, r = ann.leave(room, reason)
        done = time.time()
        thread.join()
        after, told = ann.pending(room), room in sliding()
        check(before == (True, True) and st == 200 and after == (False, False), f"{what}: it is gone (pending before {before}, {st} {r.get('error', '')}, after {after})")
        check(room in waiting[0] and waiting[1] - done < 3 and told, f"and a waiting sync and sliding sync hear it ({room in waiting[0]}, {waiting[1] - done:.1f} s, {told})")

    print("\n== a user withdraws a knock")
    for version in ("7", "10", "11", "12"):
        room = "!" + f"v{version}".ljust(43, "x") if version == "12" else new_room()
        there.versions[room] = version
        ann.knock(room, there.peer)
        withdrawn(room, f"version {version}", "no longer needed")
        check(there.left(room) == [(ann.user, {"membership": "leave", "reason": "no longer needed"})], f"the server that took the knock is told, with the reason ({there.left(room)})")
        check(ann.forget(room) == 200, "the room can be forgotten")

    for how in (403, 404, 500, "hang up"):
        room = new_room()
        there.leave[room] = [how]
        ann.knock(room, there.peer)
        withdrawn(room, f"the server that took it answers {how}")
        check(ann.forget(room) == 200 and ann.leave(room)[0] in (200, 403), "the room can be forgotten, and left twice")

    room = new_room()
    there.leave[room] = [404]
    there.state[room] = [{"type": "m.room.name", "state_key": "", "sender": f"@mod:{other.peer.name}", "content": {"name": "Shared"}}]
    ann.knock(room, there.peer)
    withdrawn(room, "the server that took it has left the room")
    check(other.left(room) == [(ann.user, {"membership": "leave"})], f"another one that is in it is told ({other.left(room)})")
    ann.knock(room, there.peer)
    check(ann.pending(room) == (True, True), "and she can knock again")

    print("\n== a user declines an invitation")
    room = new_room()
    there.invite(room, "mod", ann.user)
    withdrawn(room, "with a reason", "too busy")
    check(there.left(room) == [(ann.user, {"membership": "leave", "reason": "too busy"})], f"which the inviting server gets ({there.left(room)})")

    print("\n== an account is deactivated")
    for how, name in (([200], "bob"), ([500], "cas")):
        user = Client(hs, name)
        invited, knocked = new_room(), new_room()
        there.leave[invited] = there.leave[knocked] = how
        there.invite(invited, "mod", user.user)
        user.knock(knocked, there.peer)
        st, r = user.ask("POST", "/account/deactivate", {})
        st, r = user.ask("POST", "/account/deactivate", {"auth": {
            "type": "m.login.password", "identifier": {"type": "m.id.user", "user": user.user}, "password": "pwpwpwpw", "session": r["session"]}})
        assert st == 200, (st, r)
        told = [there.left(room) for room in (invited, knocked)]
        if how == [200]:
            check(told == [[(user.user, {"membership": "leave"})]] * 2, f"the other server hears that the invitation and the knock are gone ({told})")
        rows = hs.query(f"SELECT membership FROM room_memberships WHERE user_id = '{user.user}'")
        check(rows == [["leave"]] * 2, f"and so they are here, with a server that answers {how[0]} ({rows})")

    print("\n== an administrator closes the room here")
    _, a = admin(hs)
    invited, knocked = new_room(), new_room()
    there.invite(invited, "mod", ann.user)
    ann.knock(knocked, there.peer)
    for room in (invited, knocked):
        st, r = hs.req("DELETE", f"/_synapse/admin/v1/rooms/{q(room)}", {"purge": False}, a)
        told = [(user, content["membership"]) for user, content in there.left(room)]
        check(st == 200 and r["failed_to_kick_users"] == [] and told == [(ann.user, "leave")], f"the other server is told ({st}, {r.get('failed_to_kick_users')}, {told})")

    print("\n== a moderator of the room ends it")

    def pend(kind):
        """An invitation or a knock, and the ID of its event."""
        room = new_room()
        if kind == "invite":
            return room, there.invite(room, "mod", ann.user)
        ann.knock(room, there.peer)
        return room, there.knocks[room]

    def ended(room, since, sliding, by, membership):
        left = ann.left_by(room, since)
        return left == (by, membership) and ann.pending(room) == (False, False) and room in sliding(), left

    for kind in ("knock", "invite"):
        for membership in ("leave", "ban"):
            room, about = pend(kind)
            since, sliding = ann.sync()[0], ann.sliding()
            there.push(room, "second", ann.user, membership, [about])
            if (kind, membership) == ("invite", "leave"):
                other.push(room, "mod", ann.user, membership, [about])
                taken_back = room
                check(ann.pending(room) == (True, True), "an invitation stays when somebody else takes it back")
                there.push(room, "mod", ann.user, membership, [about])
                check(ann.pending(room) == (False, False), "and goes when who invited does")
                continue
            done, left = ended(room, since, sliding, f"@second:{there.peer.name}", membership)
            check(done and ann.forget(room) == 200 and not there.asked[room], f"{kind}, on the server that has it: {membership} ({left})")
        room, about = pend(kind)
        there.push(room, "second", ann.user, "ban", ["$" + "o" * 43])
        check(ann.pending(room) == (True, True), f"{kind}: an event that names another one does nothing")

    # What is asked about, all at once: when `there` answers what, and what comes of it.
    started = time.time()
    cases = []
    for kind in ("knock", "invite"):
        for membership, answers, ends in (("leave", [403], 2), ("ban", [404], 2), ("leave", [200, 403], 15), ("leave", [500, 429, 200], None)):
            if (kind, membership) == ("invite", "leave"):
                membership = "ban"
            room, about = pend(kind)
            there.leave[room] = answers
            since, sliding = ann.sync()[0], ann.sliding()
            other.push(room, "mod", ann.user, membership, [about])
            assert ann.pending(room) == (True, True), "taken in without asking"
            cases.append((kind, membership, list(answers), ends, room, since, sliding))
    # Withdrawn meanwhile, and knocked again: the event was about the first.
    again, about = pend("knock")
    there.leave[again] = [200, 403]
    other.push(again, "mod", ann.user, "leave", [about])
    ann.leave(again)
    there.leave[again] = [403]
    ann.knock(again, there.peer)
    # A server that is not in the room, and an event that is not about this knock: nobody is asked.
    unasked, _ = pend("knock")
    other.push(unasked, "mod", ann.user, "leave", ["$" + "o" * 43])

    for kind, membership, answers, ends, room, since, sliding in sorted(cases, key=lambda case: case[3] or 99):
        what = f"{kind}, on another server, {membership}, when the one that has it answers {answers}"
        if ends is None:
            wait_for(lambda: there.asked[room] >= 2, 20)
            check(there.asked[room] == 2 and ann.pending(room) == (True, True), f"{what}: it stays, and is asked about again ({there.asked[room]})")
            continue
        wait_for(lambda: ann.pending(room) == (False, False), 25, 0.3)
        took = time.time() - started
        done, left = ended(room, since, sliding, f"@mod:{other.peer.name}", membership)
        check(done and took > ends - 1 and ann.forget(room) == 200, f"{what}: ended after {took:.0f} s ({left})")
    check(ann.pending(again) == (True, True), "a knock made since stays")
    check(not there.asked[taken_back], f"nobody was asked about the invitation that a moderator took back ({there.asked[taken_back]})")
    check(not there.asked[unasked] and ann.pending(unasked) == (True, True), f"nobody is asked about an event that names another knock ({there.asked[unasked]})")


if __name__ == "__main__":
    run_lab(["there", "other"], scenario)
