#!/usr/bin/env python3
"""Lazy loading in `/sync`: nobody in the timeline without a member event, no change in a gap lost.

With `lazy_load_members` the server leaves out the members that a client does not need. It left out
too many: someone who spoke for the first time came without a member event, and when a timeline was
cut short the joins, leaves and new names before it were dropped (tracker #453, found with
Sytest). What is checked, each with the exact members, with Alice syncing:

  * a first sync gives the senders in the timeline and Alice, a later one a sender she was not
    given yet, as they were at the start of the timeline;
  * a member she has is not repeated, unless with `include_redundant_members`; but after a lost
    answer, on another device, from an older token and after a restart they come again;
  * a gap gives who joined, left or changed in it, had or not, also with an empty timeline, with
    `full_state`, for someone who left and came back, and when the change came in on another branch
    of the room than the events after it;
  * a timeline filter that keeps joins and new names out of the timeline does not hide them;
  * the same with `use_state_after`, where the timeline is not a source of state;
  * the people a room without a name is called after come along;
  * a room that Alice left or was put out of stops at that point, and what history visibility or
    the ignore list hides brings no members with it;
  * a state filter without members gets none.

Needs what scripts/fedlab.py needs. Takes about ten seconds.

Usage: scripts/synclazytest.py [--keep]     (--keep leaves the work directory and database)
"""
import json, time, uuid
from urllib.parse import quote

from fedlab import check, run_lab, signed_event

API = "/_matrix/client/v3"


class Client:
    """A sync loop with a lazy filter, and the members its client knows from the answers."""

    def __init__(self, hs, token, limit=10, after=False, include_leave=False, timeline=None, **state):
        self.hs, self.token, self.since, self.after = hs, token, None, after
        self.filter = {"room": {"timeline": {"limit": limit, **(timeline or {})}, "include_leave": include_leave,
                                "state": {"lazy_load_members": True, **state}}}
        self.members, self.unknown = {}, []

    def sync(self, since=None, full_state=False):
        query = f"timeout=0&filter={quote(json.dumps(self.filter))}"
        query += f"&since={since or self.since}" if since or self.since else ""
        query += "&full_state=true" if full_state else ""
        query += "&use_state_after=true" if self.after else ""
        st, r = self.hs.req("GET", f"{API}/sync?{query}", None, self.token)
        assert st == 200, r
        self.since = r["next_batch"]
        for part in ("join", "leave"):
            for room, got in r["rooms"].get(part, {}).items():
                assert ("state_after" in got) == self.after and ("state" in got) != self.after, got.keys()
                line, known = got["timeline"]["events"], self.members.setdefault(room, {})
                self.take(known, (got["state_after"] if self.after else got["state"])["events"])
                if not self.after:
                    self.take(known, line)
                self.unknown += [e["sender"] for e in line if e["sender"] not in known]
        return r

    @staticmethod
    def take(known, events):
        known.update((e["state_key"], e["event_id"]) for e in events if e["type"] == "m.room.member")

    def room(self, room, part="join", **kw):
        """(members in the state, limited) of the room in the next answer."""
        got = self.sync(**kw)["rooms"].get(part, {}).get(room)
        return (None, None) if got is None else (state_members(got), got["timeline"].get("limited"))


def state_members(got):
    """{localpart: name, or the membership of who is not in the room}, of a room's state."""
    out = {}
    for e in (got.get("state") or got["state_after"])["events"]:
        if e["type"] == "m.room.member":
            who = e["state_key"].split(":")[0][1:]
            assert who not in out, f"{who} twice"
            c = e["content"]
            out[who] = c.get("displayname") if c["membership"] == "join" else c["membership"]
    return out


def scenario(hs, peers):
    people = {n: hs.register(n) for n in ("alice", "bob", "carol", "dave", "erin", "frank", "grace", "heidi", "ivan", "judy")}
    ids, tokens = {n: p[0] for n, p in people.items()}, {n: p[1] for n, p in people.items()}
    a = tokens["alice"]

    def req(method, path, body=None, who="bob"):
        st, r = hs.req(method, path, body, tokens[who])
        assert st == 200, (method, path, st, r)
        return r

    def new_room(*members, name="Room", **k):
        room = req("POST", API + "/createRoom", {"preset": "public_chat", **({"name": name} if name else {}), **k})["room_id"]
        for who in members:
            act(room, "join", who)
        return room

    def act(room, what, who, **body):
        req("POST", f"{API}/rooms/{quote(room)}/{what}", body, who)

    def say(room, who, n=1):
        for _ in range(n):
            hs.message(tokens[who], room, "hello")

    def rename(room, who, name):
        req("PUT", f"{API}/rooms/{quote(room)}/state/m.room.member/{quote(ids[who])}", {"membership": "join", "displayname": name}, who)

    clients = []

    def client(*args, **kw):
        clients.append(Client(hs, *args, **kw))
        return clients[-1]

    def expect(got, members, limited, what):
        check(got == (members, limited), f"{what} ({got[0]}, limited: {got[1]})")

    for after in (False, True):
        way = "state_after: " if after else ""
        room = new_room("alice", "carol", "dave", "erin", "frank", "grace")
        say(room, "carol", 10)
        c = client(a, after=after)
        expect(c.room(room), {"alice": "alice", "carol": "carol"}, True, way + "a first sync gives the sender and oneself")
        start = c.since

        # ---- one after the other
        say(room, "dave")
        expect(c.room(room), {"dave": "dave"}, False, way + "a sender not seen before comes with a member event")
        say(room, "dave")
        say(room, "carol")
        expect(c.room(room), {}, False, way + "members the client has are not sent again")
        before = c.since
        say(room, "erin")
        expect(c.room(room), {"erin": "erin"}, False, way + "nor with the next new sender")
        expect(c.room(room, since=before), {"erin": "erin"}, False, way + "who comes again when that answer was lost")
        say(room, "erin")
        expect(c.room(room), {}, False, way + "and not after the client got it")
        expect(c.room(room, since=start), {"carol": "carol", "dave": "dave", "erin": "erin"}, False, way + "from an older token everybody comes again")

        # ---- a new name in the timeline
        say(room, "frank")
        rename(room, "frank", "Frank II")
        say(room, "frank")
        expect(c.room(room), {"frank": "Frank II" if after else "frank"}, False,
               way + ("the state after the timeline has a sender's new name" if after else "a sender who changes name in the timeline comes with the old one"))
        say(room, "frank")
        expect(c.room(room), {}, False, way + "and the client has the new one then")
        act(room, "invite", "bob", user_id=ids["ivan"])
        expect(c.room(room), {"bob": "bob", **({"ivan": "invite"} if after else {})}, False,
               way + ("an invitation comes as state, with its sender" if after else "an invitation comes with its sender"))

        # ---- gaps
        act(room, "join", "heidi")
        act(room, "leave", "dave")
        rename(room, "carol", "Carol II")
        rename(room, "alice", "Alice II")
        say(room, "grace", 5)
        say(room, "erin", 6)
        want = {"heidi": "heidi", "dave": "leave", "carol": "Carol II", "alice": "Alice II", "grace": "grace"}
        expect(c.room(room), want, True, way + "a gap gives who came, left and changed, and the new sender")
        act(room, "leave", "heidi")
        say(room, "erin", 11)
        expect(c.room(room), {"heidi": "leave"}, True, way + "the next gap gives the leave alone")
        say(room, "grace", 11)
        expect(c.room(room), {}, True, way + "a gap without changes gives nobody")
        middle = c.since
        rename(room, "grace", "Grace II")
        act(room, "join", "dave")
        say(room, "erin", 11)
        expect(c.room(room, full_state=True), {"alice": "Alice II", "erin": "erin", "grace": "Grace II", "dave": "dave"}, True,
               way + "with full_state a gap gives the changes, the sender and oneself")
        expect(client(a, limit=0, after=after).room(room, since=middle), {"grace": "Grace II", "dave": "dave"}, True,
               way + "a client without a timeline gets the changes of the window")

        # ---- a filter that hides the change itself
        c = client(a, after=after, timeline={"types": ["m.room.message"]})
        c.sync()
        say(room, "erin")
        act(room, "join", "judy")
        say(room, "judy")
        expect(c.room(room), {"judy": "judy"}, False, way + "someone whose join the filter hides comes with a member event")
        rename(room, "judy", "Judy II")
        expect(c.room(room), {"judy": "Judy II"}, False, way + "a new name that the filter hides comes as state")

        # ---- out of the room
        c = client(a, after=after)
        c.sync()
        act(room, "leave", "judy")
        say(room, "frank", 11)
        rename(room, "frank", "Frank III")
        act(room, "kick", "bob", user_id=ids["alice"])
        rename(room, "frank", "Frank IV")
        act(room, "leave", "grace")
        say(room, "erin")
        want = {"judy": "leave", "frank": "Frank III", "bob": "bob", "alice": "leave"} if after else {"judy": "leave", "frank": "Frank II", "bob": "bob"}
        expect(c.room(room, part="leave"), want, True, way + "a room one is put out of comes with its members up to that point")
        act(room, "join", "erin")
        check(room not in c.sync()["rooms"].get("leave", {}), way + "and nothing after it")
        old = client(a, after=after, include_leave=True)
        got = old.sync()["rooms"]["leave"][room]
        senders = {e["sender"].split(":")[0][1:] for e in got["timeline"]["events"]}
        want = {n: x for n, x in {"frank": "Frank III", "bob": "bob", "alice": "leave"}.items() if after or n == "bob"}
        check(state_members(got) == want and senders == {"frank", "bob"}, f"{way}a first sync with left rooms is lazy in them too ({state_members(got)})")

        # ---- out and back in one window
        act(room, "join", "alice")
        c = client(a, after=after)
        c.sync()
        act(room, "leave", "alice")
        act(room, "leave", "frank")
        act(room, "join", "alice")
        say(room, "erin", 11)
        expect(c.room(room), {"alice": "alice", "erin": "erin", "frank": "leave"}, True, way + "back in one window: also who left meanwhile")

        # ---- a room without a name
        room = new_room("alice", "carol", "dave", name=None)
        say(room, "dave", 11)
        expect(c.room(room), {"alice": "alice", "bob": "bob", "carol": "carol", "dave": "dave"}, True, way + "a room without a name comes with who it is called after")
        say(room, "dave")
        expect(c.room(room), {}, False, way + "once")

    # ---- repeating members on request
    room = new_room("alice", "carol", "dave")
    say(room, "carol", 11)
    c = client(a, include_redundant_members=True)
    expect(c.room(room), {"alice": "alice", "carol": "carol"}, True, "include_redundant_members is still lazy")
    for _ in range(2):
        say(room, "carol")
        expect(c.room(room), {"carol": "carol"}, False, "and repeats a sender the client has")
    c = client(a, not_types=["m.room.member"])
    c.sync()
    say(room, "dave")
    expect(c.room(room), {}, False, "a state filter without members gets none")
    clients.remove(c)

    # ---- another device, a restart
    say(room, "carol", 10)
    c = client(a)
    c.sync()
    say(room, "dave")
    expect(c.room(room), {"dave": "dave"}, False, "one device has a sender")
    st, r = hs.req("POST", API + "/login", {"type": "m.login.password", "identifier": {"type": "m.id.user", "user": "alice"}, "password": "pwpwpwpw"})
    assert st == 200, r
    other = client(r["access_token"], limit=1)
    other.sync()
    say(room, "carol")
    say(room, "dave")
    say(room, "carol")
    other.filter["room"]["timeline"]["limit"] = 10
    expect(other.room(room), {"carol": "carol", "dave": "dave"}, False, "that says nothing about another device")
    expect(c.room(room), {}, False, "nor the other way round")
    hs.stop()
    hs.start()
    say(room, "dave")
    expect(c.room(room), {"dave": "dave"}, False, "after a restart the members come again")

    # ---- what is hidden
    room = new_room("carol", initial_state=[{"type": "m.room.history_visibility", "content": {"history_visibility": "joined"}}])
    say(room, "carol", 3)
    act(room, "join", "dave")
    act(room, "invite", "bob", user_id=ids["alice"])
    c.sync()
    act(room, "join", "alice")
    say(room, "dave")
    r = c.sync()["rooms"]["join"][room]
    check(r["timeline"]["limited"] is True and {e["sender"] for e in r["timeline"]["events"]} <= {ids["alice"], ids["dave"], ids["bob"]} and
          set(state_members(r)) == {e["sender"].split(":")[0][1:] for e in r["timeline"]["events"]} - {"alice"},
          f"an accepted invitation: hidden messages bring no members ({state_members(r)})")
    req("PUT", f"{API}/user/{quote(ids['alice'])}/account_data/m.ignored_user_list", {"ignored_users": {ids["carol"]: {}}}, "alice")
    c.sync()
    say(room, "carol")
    expect(c.room(room), None, None, "a message of an ignored user brings nothing")
    rename(room, "carol", "Carol III")
    say(room, "dave", 11)
    expect(c.room(room), {"carol": "Carol III"}, True, "their new name in a gap does come")

    # ---- two branches: another server's events after a new name it does not know of
    mock = peers["mock"]
    room = new_room("alice", room_version="11")
    far, near = (mock.join(hs.fed, room, who) for who in ("far", "near"))
    c.sync()
    ids_of = {(e["type"], e["state_key"]): e["event_id"] for e in req("GET", f"{API}/rooms/{quote(room)}/state")}
    past = req("PUT", f"{API}/rooms/{quote(room)}/send/m.room.message/{uuid.uuid4().hex}", {"msgtype": "m.text", "body": "both know this"})["event_id"]

    def from_mock(sender, kind, content, prev, **state):
        auth = [ids_of[k] for k in (("m.room.create", ""), ("m.room.power_levels", ""), ("m.room.join_rules", ""), ("m.room.member", sender)) if state or k[0] != "m.room.join_rules"]
        now = int(time.time() * 1000)
        event_id, ev = signed_event(mock.name, mock.key, "ed25519:k1", {
            "type": kind, "room_id": room, "sender": sender, "content": content, **state, "auth_events": auth, "prev_events": [prev], "depth": 50, "origin_server_ts": now})
        st, r = mock.fed(hs.fed, "PUT", f"/_matrix/federation/v1/send/{uuid.uuid4().hex}", {"origin": mock.name, "origin_server_ts": now, "pdus": [ev]})
        assert st == 200 and r["pdus"].get(event_id) == {}, r
        return event_id

    from_mock(far, "m.room.member", {"membership": "join", "displayname": "Far II"}, past, state_key=far)
    last = past
    for _ in range(12):
        last = from_mock(near, "m.room.message", {"msgtype": "m.text", "body": "hello"}, last)
    got = c.sync()["rooms"]["join"][room]
    names = {e["state_key"]: e["content"].get("displayname") for e in got["state"]["events"] if e["type"] == "m.room.member"}
    check(got["timeline"]["limited"] is True and names == {far: "Far II"}, f"a new name on another branch than the events after it comes too ({names})")

    unknown = [w for c in clients for w in c.unknown]
    check(not unknown, f"over all of it no client was left with a sender it has no member event of ({len(unknown)} times, {sorted(set(unknown))})")


if __name__ == "__main__":
    run_lab(["mock"], scenario)
