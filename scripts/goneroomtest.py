#!/usr/bin/env python3
"""A room that an administrator deleted goes from its members' devices as well (tracker #581).

Two servers. The members of a room are on the first, which deletes it while one device is away
and another one waits in a long poll. Each is told, once, that the user left: over /sync,
the unstable sliding sync endpoint and /v4/sync. Nothing else of the room is told or can be read.
Also: a first sync, a user who left before, one who was invited only, one who forgets the room, a
deactivated account, and a room of the second server that a user joins or is invited to again.

    ASAROTON_BIN=target/debug/asaroton python3 scripts/goneroomtest.py [--sqlite | --mysql]
"""
import json, subprocess, threading, time, uuid
from urllib.parse import quote

from fedlab import check, run_pair_for_backend, wait_for
from roomadminfedtest import API, admin, ok, room_path

UNSTABLE = "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync"
V4 = "/_matrix/client/v4/sync"
SECRET = "Kept to the members"
ME = {"unstable": [["m.room.member", "$ME"]],
      "v4": {"include": [{"type": "m.room.member", "state_key": "$ME"}]}}
NOTHING = {"unstable": [], "v4": {"include": []}}


class Client:
    """One device with one sync connection. `sync` returns what the answer has on a room:
    `section` (join, invite, leave or None), the membership events of the user, and all of it."""

    def __init__(self, server, user, token, kind, required=None, timeline=10):
        self.server, self.user, self.token, self.kind = server, user, token, kind
        self.required = ME[kind] if required is None and kind in ME else required
        self.timeline, self.pos = timeline, None

    def sync(self, room, timeout=0, extra=None):
        at = self.pos
        if self.kind == "classic":
            path = f"{API}/sync?timeout={timeout}" + (f"&since={quote(at)}" if at else "") + (extra or "")
            r = ok(self.server, "GET", path, token=self.token)
            self.pos = r["next_batch"]
            rooms = r.get("rooms", {})
            section = next((s for s in ("join", "invite", "leave") if room in rooms.get(s, {})), None)
            got = rooms[section][room] if section else {}
            events = (got.get("timeline", {}).get("events", []) + got.get("state", {}).get("events", [])
                      + got.get("invite_state", {}).get("events", []))
        else:
            shape = {"timeline_limit": self.timeline, "required_state": self.required}
            if self.kind == "v4":
                body = {"conn_id": "one", "lists": {"all": {"range": [0, 20], **shape}}, "timeout": timeout}
                r = ok(self.server, "POST", V4, dict(body, **({"pos": at} if at else {})), self.token)
            else:
                body = {"conn_id": "one", "lists": {"all": {"ranges": [[0, 20]], **shape}}}
                path = f"{UNSTABLE}?timeout={timeout}" + (f"&pos={quote(at)}" if at else "")
                r = ok(self.server, "POST", path, body, self.token)
            self.pos = r["pos"]
            got = r.get("rooms", {}).get(room)
            events = [] if got is None else (got.get("timeline", []) + got.get("required_state", [])
                                             + got.get("invite_state", []) + got.get("stripped_state", []))
            section = None if got is None else got.get("membership") or self.membership(events) or "join"
        mine = [e["content"]["membership"] for e in events
                if e["type"] == "m.room.member" and e.get("state_key") == self.user]
        return section, mine, got

    def membership(self, events):
        return next((e["content"]["membership"] for e in events
                     if e["type"] == "m.room.member" and e.get("state_key") == self.user), None)


def device(server, user, name):
    r = ok(server, "POST", API + "/login", {"type": "m.login.password", "password": "pwpwpwpw", "device_id": name,
           "identifier": {"type": "m.id.user", "user": user}})
    return r["access_token"]


def told(client, room, label):
    """The next sync says that the user left, with the event, and the one after it is silent."""
    section, mine, got = client.sync(room)
    check(section == "leave" and mine and set(mine) == {"leave"}, f"{label}: the client is told that the user left "
          f"({section}, {mine})")
    check(SECRET not in json.dumps(got), f"{label}: and nothing else of the room")
    section, _, got = client.sync(room)
    check(section is None, f"{label}: once ({section})")


def run(host, peer):
    operator, root = admin(host)

    def account(name):
        user, token = host.register(f"{name}-{uuid.uuid4().hex[:6]}")
        return user, token

    def create(server, token, **more):
        return ok(server, "POST", API + "/createRoom", {"preset": "public_chat", "name": SECRET, **more}, token)["room_id"]

    def join(server, room, token, via):
        path = f"{API}/join/{quote(room, safe='')}?server_name={quote(via.name, safe='')}"
        ok(server, "POST", path, {}, token)

    def say(server, room, token):
        ok(server, "PUT", f"{room_path(room)}/send/m.room.message/{uuid.uuid4().hex}",
           {"msgtype": "m.text", "body": SECRET}, token)

    def delete(room, **more):
        ok(host, "DELETE", "/_synapse/admin/v1/rooms/" + quote(room, safe=""), {"purge": True, **more}, root)
        found, _ = host.req("GET", "/_synapse/admin/v1/rooms/" + quote(room, safe=""), token=root)
        assert found == 404, found

    def kept(*users):
        try:
            rows = host.query("SELECT user_id FROM gone_rooms WHERE user_id IN ('%s')" % "','".join(users))
        except subprocess.CalledProcessError:
            return "no such table"
        return sorted(user for user, in rows)

    kinds = ("classic", "unstable", "v4")
    for kind in kinds:
        print(f"-- {kind}: away, and waiting")
        user, away_token = account("ann")
        _, owner = account("owner")
        room = create(host, owner)
        join(host, room, away_token, host)
        say(host, room, owner)
        away = Client(host, user, away_token, kind)
        # A client that asks for no state has the event in the timeline.
        bare = Client(host, user, device(host, user, "BARE"), kind, required=NOTHING.get(kind), timeline=1)
        waiting = Client(host, user, device(host, user, "WAITING"), kind)
        for client in (away, bare, waiting):
            section, _, _ = client.sync(room)
            check(section == "join", f"{kind}: a device has the room ({section})")
            client.sync(room)
        heard = []

        def wait():
            end = time.monotonic() + 15
            while "leave" not in heard and time.monotonic() < end:
                section, mine, _ = waiting.sync(room, timeout=3000)
                heard.extend([section] if section != "leave" or "leave" in mine else ["leave, without the event"])

        thread = threading.Thread(target=wait)
        thread.start()
        time.sleep(0.7)
        delete(room)
        thread.join()
        check("leave" in heard, f"{kind}: the device that waits is told ({heard})")
        section, _, _ = waiting.sync(room)
        check(section is None, f"{kind}: and once ({section})")
        told(away, room, f"{kind}, away")
        told(bare, room, f"{kind}, away, asks for no state")

        fresh = Client(host, user, device(host, user, "FRESH"), kind)
        section, _, _ = fresh.sync(room)
        check(section is None, f"{kind}: a first sync does not have the room ({section})")
        if kind == "classic":
            fresh = Client(host, user, device(host, user, "LEAVES"), kind)
            leaves = quote(json.dumps({"room": {"include_leave": True}}))
            section, _, _ = fresh.sync(room, extra=f"&filter={leaves}")
            check(section is None, f"{kind}: also not one that asks for left rooms ({section})")
        for path in ("/messages?dir=b", "/state", "/members", "/joined_members"):
            status, r = host.req("GET", room_path(room) + path, token=away_token)
            check(status in (403, 404), f"{kind}: the room cannot be read ({path.split('?')[0]}: {status})")

        print(f"-- {kind}: left before, forgotten, deactivated")
        user, token = account("ben")
        early, early_token = account("cas")
        gone, gone_token = account("dot")
        asked, asked_token = account("ian")
        room = create(host, owner, invite=[asked])
        for t in (token, early_token, gone_token):
            join(host, room, t, host)
        before = Client(host, early, early_token, kind)
        forgets = Client(host, user, token, kind)
        left = Client(host, gone, gone_token, kind)
        invited = Client(host, asked, asked_token, kind)
        for client in (before, forgets, left):
            client.sync(room)
        section, _, _ = invited.sync(room)
        assert section == "invite", section
        ok(host, "POST", room_path(room) + "/leave", {}, early_token)
        ok(host, "POST", room_path(room) + "/leave", {}, gone_token)
        section, _, _ = left.sync(room)
        assert section == "leave"
        delete(room)
        told(before, room, f"{kind}, left before the room was deleted")
        told(invited, room, f"{kind}, only invited")
        section, _, _ = left.sync(room)
        check(section is None, f"{kind}: a client that knew is not told again ({section})")
        status, r = host.req("POST", room_path(room) + "/forget", {}, token)
        check(status == 200, f"{kind}: the deleted room can be forgotten ({status}, {r})")
        check(kept(user, early, gone) == [early, gone], f"{kind}: and only the others' is kept ({kept(user, early, gone)})")
        status, r = host.req("POST", room_path(room) + "/forget", {}, token)
        check(status == 404, f"{kind}: once ({status})")
        ok(host, "POST", f"/_synapse/admin/v1/deactivate/{quote(early, safe='')}", {"erase": kind == "v4"}, root)
        check(kept(early) == [], f"{kind}: nothing is kept of a deactivated account ({kept(early)})")

        print(f"-- {kind}: the room comes back")
        _, far = peer.register(f"far-{uuid.uuid4().hex[:6]}")
        for how in ("join", "invite"):
            user, token = account("eve")
            stays, stays_token = account("fay")
            room = create(peer, far)
            for t in (token, stays_token):
                join(host, room, t, peer)
            back, other = Client(host, user, token, kind), Client(host, stays, stays_token, kind)
            for client in (back, other):
                section, _, _ = client.sync(room)
                assert section == "join", section
            delete(room)
            # The other server has to know that they left before it can invite or let in again.
            wait_for(lambda: len(ok(peer, "GET", room_path(room) + "/joined_members", token=far)["joined"]) == 1, 20)
            if how == "join":
                join(host, room, token, peer)
            else:
                ok(peer, "POST", room_path(room) + "/invite", {"user_id": user}, far)
            section, mine, _ = back.sync(room)
            check(section == how, f"{kind}: after a new {how} the client has that, not the old leave ({section}, {mine})")
            told(other, room, f"{kind}, somebody else's new {how}")
            section, _, _ = back.sync(room)
            check(section is None, f"{kind}: no old leave comes after a new {how} ({section})")


if __name__ == "__main__":
    run_pair_for_backend(run)
