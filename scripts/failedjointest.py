#!/usr/bin/env python3
"""A join that another server took and that fails here is taken back there (tracker #695).

Otherwise the others in the room would have a member who is not in it. On a throwaway server with
mock servers:

  * when no server gives an answer that will do, each one that took the join gets a leave, also one
    whose answer to the join never came. The user hears of the error that says most;
  * a server that refused the join is not asked for anything, nor is one that did not answer and
    does not have the user in the room by our join: an invitation from there still holds;
  * nothing is taken back when the join succeeds through another server;
  * an invitation that such a join used up is no longer shown.

Needs what scripts/fedlab.py needs. Runs on every storage (ASAROTON_LAB_BACKEND).

Usage: scripts/failedjointest.py
"""
import re
import socket
import time
import uuid
from urllib.parse import quote, unquote

from fedlab import check, run_lab, signed_event
from slowjointest import Room


class Resident:
    """Answers joins to one room as `takes` says: "yes", "broken" (an answer that will not do),
    "refuses", "silent" (the join counts, but no answer comes) or "lost" (it does not count)."""

    def __init__(self, peer, room, takes):
        self.peer, self.room, self.takes = peer, room, takes
        self.joins, self.templates, self.leaves = {}, [], []
        # The membership of a user before the join, as an invitation.
        self.before = {}
        for method, answer in (("make_join", self.make_join), ("make_leave", self.make_leave)):
            peer.routes.append((self.path("v1", method), answer))
        for method, answer in (("send_join", self.send_join), ("send_leave", self.send_leave)):
            peer.put_routes.append((self.path("v2", method), answer))

    def path(self, version, method):
        room = "(?:" + "|".join(re.escape(quote(self.room.id, safe=safe)) for safe in ("", "!:")) + ")"
        return re.compile(rf"/_matrix/federation/{version}/{method}/{room}/([^/?]+)")

    def template(self, handler, user, membership, auth):
        handler.answer(200, {"room_version": "11", "event": {
            "type": "m.room.member", "room_id": self.room.id, "sender": user, "state_key": user,
            "content": {"membership": membership}, "auth_events": auth, "prev_events": [self.room.last],
            "depth": len(self.room.state) + 1, "origin_server_ts": int(time.time() * 1000)}})

    def make_join(self, handler, match):
        user = unquote(match[1])
        invited = [self.before[user]] if user in self.before else []
        self.template(handler, user, "join", self.room.auth + invited)

    def send_join(self, handler, match, body):
        if self.takes == "refuses":
            return handler.answer(403, {"errcode": "M_FORBIDDEN", "error": "not you"})
        if self.takes != "lost":
            self.joins[body["sender"]] = unquote(match[1])
        if self.takes in ("silent", "lost"):
            handler.close_connection = True
            return handler.connection.shutdown(socket.SHUT_RDWR)
        good = self.takes == "yes"
        # Without the create event it does not pass the check.
        handler.answer(200, {"origin": self.peer.name, "event": body, "members_omitted": False,
                             "state": self.room.current() if good else [], "auth_chain": self.room.state if good else []})

    def make_leave(self, handler, match):
        user = unquote(match[1])
        self.templates.append(user)
        member = self.joins.get(user) or self.before.get(user)
        if not member:
            return handler.answer(403, {"errcode": "M_FORBIDDEN", "error": "not in the room"})
        self.template(handler, user, "leave", [*self.room.auth[:2], member])

    def send_leave(self, handler, _match, body):
        self.leaves.append(body)
        handler.answer(200, {})

    def left(self):
        return [event["sender"] for event in self.leaves]


def run(hs, peers):
    first, second = peers["first"], peers["second"]
    alice, a = hs.register("alice")

    def join(room, *residents):
        servers = "&".join(f"server_name={quote(resident.peer.name)}" for resident in residents)
        return hs.req("POST", f"/_matrix/client/v3/join/{quote(room.id)}?{servers}", {}, a)

    def through(name, *takes):
        room = Room(first, name)
        return room, *(Resident(peer, room, how) for peer, how in zip((first, second), takes))

    def invited(room, resident):
        event_id, event = signed_event(first.name, first.key, "ed25519:k1", {
            "type": "m.room.member", "room_id": room.id, "sender": room.owner, "content": {"membership": "invite"},
            "state_key": alice, "auth_events": [*room.auth, room.member], "prev_events": [room.last], "depth": len(room.state) + 1,
            "origin_server_ts": int(time.time() * 1000)})
        status, answer = first.fed(hs.fed, "PUT", f"/_matrix/federation/v2/invite/{quote(room.id, safe='')}/{quote(event_id, safe='')}",
                                   {"room_version": "11", "event": event, "invite_room_state": []})
        assert status == 200, (status, answer)
        resident.before[alice] = event_id

    def invitations():
        status, answer = hs.req("GET", "/_matrix/client/v3/sync?timeout=0", None, a)
        assert status == 200, (status, answer)
        return set(answer.get("rooms", {}).get("invite", {}))

    print("-- one server, whose answer will not do")
    room, broken = through("broken", "broken")
    status, answer = join(room, broken)
    check(status >= 500 and "m.room.create" in answer.get("error", ""), f"the join fails ({status} {answer})")
    check(broken.left() == [alice], f"and is taken back ({broken.left()})")
    check([event["content"].get("membership") for event in broken.leaves] == ["leave"]
          and broken.joins[alice] in broken.leaves[0]["auth_events"], "with a leave that ends it")

    print("-- a server that refuses")
    room, strict = through("strict", "refuses")
    status, answer = join(room, strict)
    check((status, answer.get("errcode")) == (403, "M_FORBIDDEN"), f"the join is refused ({status} {answer})")
    check(strict.templates == [], "and it is asked for nothing more")

    print("-- a server that takes the join and does not say so")
    room, silent = through("silent", "silent")
    status, answer = join(room, silent)
    check(status >= 500, f"the join fails ({status} {answer})")
    check(silent.left() == [alice], f"and is taken back ({silent.left()})")

    print("-- two servers")
    room, broken, strict = through("both", "broken", "refuses")
    status, answer = join(room, broken, strict)
    check((status, answer.get("errcode")) == (403, "M_FORBIDDEN") or "m.room.create" in answer.get("error", ""), f"no server's answer will do ({status} {answer})")
    check((broken.left(), strict.templates) == ([alice], []), f"the one that took it gets the leave ({broken.left()}, {strict.templates})")
    room, broken, good = through("onward", "broken", "yes")
    status, answer = join(room, broken, good)
    check(status == 200, f"the second one lets her in ({status} {answer})")
    check((broken.templates, good.templates) == ([], []), "and nothing is taken back")
    status, answer = hs.req("PUT", f"/_matrix/client/v3/rooms/{quote(room.id)}/send/m.room.message/{uuid.uuid4().hex}", {"msgtype": "m.text", "body": "hello"}, a)
    check(status == 200, f"she is in the room ({status} {answer})")

    print("-- with an invitation")
    room, lost = through("lost", "lost")
    invited(room, lost)
    status, answer = join(room, lost)
    check(status >= 500 and lost.leaves == [], f"a join that did not arrive leaves the invitation as it is ({status} {answer}, {lost.left()})")
    check(room.id in invitations(), "which she still sees")
    lost.takes = "yes"
    status, answer = join(room, lost)
    check(status == 200, f"and she joins by it later ({status} {answer})")
    room, broken = through("used", "broken")
    invited(room, broken)
    status, answer = join(room, broken)
    check(status >= 500 and broken.left() == [alice], f"one that arrived and failed is taken back ({status} {answer}, {broken.left()})")
    check(room.id not in invitations(), "and the invitation, which it used up, is not shown any more")
    check(hs.proc.poll() is None, "the server is still running")


if __name__ == "__main__":
    run_lab(["first", "second"], run, federation_extra='allowed_internal_ranges = ["127.0.0.0/8"]\n')
