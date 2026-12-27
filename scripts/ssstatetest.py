#!/usr/bin/env python3
"""What a client that syncs holds of a room's state is the state of the room, whatever other
servers send.

A room with users of a mock server in it, who write topics, names, power levels, profiles, kicks,
bans and joins, chosen at random (the same ones in every run): one after another, side by side on
branches that do not know of each other, over two branches, and after events that the homeserver
was not sent. State resolution then sets state, takes it back to an earlier event, and removes it,
also with an event that is no state or that no timeline shows. After each step Ann's connections on
`/v4/sync` and on the unstable endpoint, and her client on `/v3/sync` with `use_state_after`, are
asked for what is new, and what they were given so far has to be what `/state` says. Once in a while
a connection skips some steps, the homeserver is started again, or Ann writes something.

Needs what scripts/fedlab.py needs. Takes about a minute.

Usage: scripts/ssstatetest.py [--steps N] [--seed N] [--keep]   (--keep leaves the work directory and database)
"""
import random, sys, urllib.parse

from fedlab import RoomThere, check, run_lab

V4, UNSTABLE, CLASSIC = "/_matrix/client/v4/sync", "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync", "/_matrix/client/v3/sync"
number = lambda name, usual: int(sys.argv[sys.argv.index(name) + 1]) if name in sys.argv else usual
USUAL = 200, 5
STEPS, SEED = number("--steps", USUAL[0]), number("--seed", USUAL[1])


class Connection:
    def __init__(self, hs, token, room, path):
        self.hs, self.token, self.room, self.path, self.pos, self.held = hs, token, room, path, None, {}
        everything = {"include": [{}]} if path == V4 else [["*", "*"]]
        self.body = {"conn_id": "state", "room_subscriptions": {room: {"timeline_limit": 3, "required_state": everything}}}

    def ask(self):
        """Asks for what is new, until nothing is; the number of answers with something."""
        for n in range(10):
            pos = {"pos": self.pos} if self.pos else {}
            query = {} if self.path == V4 else pos
            body = self.body | pos if self.path == V4 else self.body
            st, r = self.hs.req("POST", f"{self.path}?{urllib.parse.urlencode({'timeout': 0, **query})}", body, self.token)
            assert st == 200, (st, r)
            self.pos = r["pos"]
            room = r.get("rooms", {}).get(self.room)
            if room is None:
                return n
            if room.get("initial"):
                self.held = {}
            for e in room.get("required_state", []):
                if "content" in e:
                    self.held[e["type"], e["state_key"]] = e["event_id"]
                else:
                    self.held.pop((e["type"], e["state_key"]), None)
        return n + 1


class Classic(Connection):
    def __init__(self, hs, token, room):
        super().__init__(hs, token, room, CLASSIC)

    def ask(self):
        for n in range(10):
            query = {"timeout": 0, "use_state_after": "true"} | ({"since": self.pos} if self.pos else {})
            st, r = self.hs.req("GET", f"{CLASSIC}?{urllib.parse.urlencode(query)}", None, self.token)
            assert st == 200, (st, r)
            self.pos = r["next_batch"]
            room = r.get("rooms", {}).get("join", {}).get(self.room)
            if room is None:
                return n
            self.held |= {(e["type"], e["state_key"]): e["event_id"] for e in room["state_after"]["events"]}
        return n + 1


def run(hs, peers):
    pick = random.Random(SEED)
    far = peers["far"]
    ann, a = hs.register("ann")
    room, admin, *others = RoomThere.made(far, hs, a, "admin", "bo", "cy", "di")
    users = [admin, *others]
    member = lambda user: ("m.room.member", user)
    power = lambda state, user: levels[state["m.room.power_levels", ""]].get(user, 0)
    first = room.here()["m.room.power_levels", ""]
    levels = {first: {ann: 100, admin: 100}}
    was_before = set(room.state.values())
    stands = {room.last: room.state}  # the events that a new one can follow
    joined = lambda state, user: member(user) in state and there.get(state[member(user)], "join") == "join"
    there = {}  # member event -> membership, where it is not the first join
    connections = [Connection(hs, a, room.room_id, path) for path in (V4, UNSTABLE)] + [Classic(hs, a, room.room_id)]
    for connection in connections:
        connection.ask()

    def write(n):
        """An event of somebody who may write it there, as far as the mock server can tell."""
        recent = list(stands)[-6:]
        after = [recent[-1]] if pick.random() < 0.35 else pick.sample(recent, min(len(recent), pick.choice((1, 1, 2))))
        written = {event_id: at for at, event_id in enumerate(room.events)}
        both = sorted((kv for prev in after for kv in room.after[prev].items()), key=lambda kv: written.get(kv[1], -1))
        state = dict(both)
        here = [user for user in users if joined(state, user)]
        may = [user for user in here if power(state, user) >= 50]
        kinds = ["message", "profile", "leave"] + ["topic", "name", *["extra"] * 5, "kick", "ban", *["power"] * 4] * bool(may)
        away = [user for user in users if not joined(state, user) and there.get(state.get(member(user))) == "leave"]
        kind = "join" if away and pick.random() < 0.4 else pick.choice(kinds) if here else None
        if kind == "join":
            user = pick.choice(away)
            event_id = room.member(user, "join", prevs=after)
            there[event_id] = "join"
        elif kind == "message":
            event_id = room.say(pick.choice(here), f"message {n}", after)
        elif kind == "profile":
            user = pick.choice(here)
            event_id = room.write(user, "m.room.member", {"membership": "join", "displayname": f"{user[1:3]} {n}"}, after, state_key=user)
            there[event_id] = "join"
        elif kind == "leave":
            event_id = room.member(pick.choice(here), "leave", prevs=after)
            there[event_id] = "leave"
        elif kind in ("topic", "name"):
            event_id = room.write(pick.choice(may), f"m.room.{kind}", {kind: f"{kind} {n}"}, after, state_key="")
        elif kind == "extra":
            event_id = room.write(pick.choice(may), "org.example.extra", {"n": n}, after, state_key=str(pick.randrange(20)))
        elif kind in ("kick", "ban", "power"):
            by = pick.choice(may)
            below = [user for user in users if power(state, user) < power(state, by) and user != by]
            if not below:
                return None
            target = pick.choice(below)
            if kind == "power":
                new = {**levels[state["m.room.power_levels", ""]], target: pick.choice((0, 50, 50, 60))}
                event_id = room.write(by, "m.room.power_levels", {"users": new}, after, state_key="")
                levels[event_id] = new
            else:
                if kind == "kick" and not joined(state, target):
                    return None
                event_id = room.member(by, "leave" if kind == "kick" else "ban", target, after)
                there[event_id] = "leave" if kind == "kick" else "ban"
        else:
            return None
        return kind, event_id

    wrong, seen, missing, refused, was, resolved, gone = [], {}, [], 0, room.state, 0, 0
    for n in range(STEPS):
        made = write(n)
        if made is None:
            continue
        kind, event_id = made
        if pick.random() < 0.12:
            missing.append(event_id)  # the homeserver finds out by itself, when something follows it
            stands[event_id] = room.after[event_id]
            continue
        if room.push(event_id) != {}:
            refused += 1
            continue
        stands[event_id] = room.after[event_id]
        seen[kind] = seen.get(kind, 0) + 1
        if pick.random() < 0.08:
            hs.message(a, room.room_id, f"Ann {n}")
            room.look()
            stands[room.last] = room.state
        if pick.random() < 0.02:
            hs.stop()
            hs.start()
        state = room.here()
        resolved += any(event != event_id and event in was_before for event in (state[key] for key in state if state[key] != was.get(key)))
        gone += bool(was.keys() - state.keys())
        was_before |= set(state.values())
        was = state
        for connection in connections:
            if pick.random() < 0.15:
                continue
            answers = connection.ask()
            held = dict(connection.held)
            if connection.path != V4:
                # The other two cannot say that state is gone.
                held = {key: event for key, event in held.items() if key in state}
            differs = {key: (held.get(key), state.get(key)) for key in held.keys() | state.keys() if held.get(key) != state.get(key)}
            if differs or answers > 3:
                wrong.append((n, kind, connection.path, answers, differs))
                connection.held = {**state}
    print(f"     {seen}, {len(missing)} not sent, {refused} refused")
    check(not wrong, f"after each step a client holds the state that the room has ({len(wrong)} times not, {wrong[:3]})")
    check(sum(seen.values()) > STEPS / 2 and refused < STEPS / 4, "and most of what was sent was taken")
    turned = f"state went back to an earlier event {resolved} times, and state went away {gone} times"
    if (STEPS, SEED) == USUAL:
        check(resolved >= 5 and gone >= 2, turned)
    else:
        print(f"     {turned}")  # as the seed has it


if __name__ == "__main__":
    run_lab(["far"], run)
