#!/usr/bin/env python3
"""An application service is told of the rooms that its users are in, whatever happened there.

Who a service has in a room is kept in memory and follows the changes of the room's members, so
that a batch of events does not read all of them (tracker #717). Three services, of which two
share some users, follow a few hundred random steps in some rooms: users of theirs come in, are
invited, change their name, leave, are kicked and banned, or a decision of another server puts
them out by state resolution; people say something in between; services do not answer for a
while, and the server starts again.

  * Before each step the lab reads who is in the room. By that it knows for each event which
    services have a user there: each has to get exactly those events, once and in order, and every
    event about a user of its own.
  * So does a service that does not answer while its only user, who was invited, comes in, leaves
    and is invited again.
  * In a room of sixty members a message has none of them read.
  * A service hears that its users are out of a room that an administrator deletes.

Needs what scripts/fedlab.py needs. Takes one or two minutes. The seed of the steps is printed:
SEED=... does them again, STEPS=... does more of them.

Usage: scripts/appserviceroomstest.py [--keep]
"""
import atexit, hashlib, hmac, json, os, random, re, shutil, sys, tempfile, threading, time, uuid
from http.server import BaseHTTPRequestHandler
from urllib.parse import quote

os.environ["RUST_LOG"] = "info,sqlx::query=debug"

from fedlab import SERVER_NAME, SHARED_SECRET, check, lab_http_server, query, run_lab, signed_event, wait_for

API = "/_matrix/client/v3"
SEED = int(os.environ.get("SEED") or random.randrange(10**6))
STEPS = int(os.environ.get("STEPS", "250"))
CROWD = 60

# The expressions do not say of which server the users are, as those of most services.
NAMESPACES = {"one": "@one_.*", "two": "@(two|shared)_.*", "all": "@(one|shared)_.*|@all_.*"}
NAMES = ["one_a", "one_b", "two_a", "shared_a", "shared_b", "all_a"]
BOTS = [f"{service}bot" for service in NAMESPACES]

got = {service: [] for service in NAMESPACES}    # the events of every transaction that a service accepted
seen = set()                                     # (service, transaction ID) of those
silent = set()                                   # services that do not answer now


class Services(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_PUT(self):
        body = json.loads(self.rfile.read(int(self.headers.get("Content-Length") or 0)))
        _, service, path = self.path.split("/", 2)
        txn = path.rpartition("/")[2]
        status = 503 if service in silent else 200
        if status == 200 and (service, txn) not in seen:
            seen.add((service, txn))
            got[service] += body["events"]
        self.answer(status)

    def do_GET(self):
        self.answer(404)

    def answer(self, status):
        self.send_response(status)
        self.send_header("Content-Length", "2")
        try:
            self.end_headers()
            self.wfile.write(b"{}")
        except OSError:
            pass    # the server stopped meanwhile


listener = lab_http_server(Services)
threading.Thread(target=listener.serve_forever, daemon=True).start()
REG_DIR = tempfile.mkdtemp(prefix="fedlab-as-")
if "--keep" not in sys.argv:
    atexit.register(shutil.rmtree, REG_DIR, True)
for name, users in NAMESPACES.items():
    with open(os.path.join(REG_DIR, f"{name}.yaml"), "w") as f:
        json.dump({"id": name, "url": f"http://127.0.0.1:{listener.server_port}/{name}", "as_token": f"as-token-of-{name}",
                   "hs_token": f"hs-token-of-{name}", "sender_localpart": f"{name}bot", "rate_limited": False,
                   "namespaces": {"users": [{"exclusive": False, "regex": users}]}}, f)


def controls(service, user):
    """Whether a user is one of a service's."""
    local, _, server = user[1:].partition(":")
    return server == SERVER_NAME and (local == f"{service}bot" or re.fullmatch(NAMESPACES[service], f"@{local}") is not None)


def of_ours(name):
    return f"@{name}:{SERVER_NAME}"


def token_for(name):
    """The token of a service that has the user."""
    return f"as-token-of-{next(s for s in NAMESPACES if controls(s, of_ours(name)))}"


class Room:
    def __init__(self, lab, number):
        self.lab, self.number = lab, number
        self.names = lab.rnd.sample(NAMES + BOTS, 3)    # few, so that a service often has nobody there
        self.id = lab.ok("POST", f"{API}/createRoom", {"preset": "public_chat", "room_version": "11", "name": f"Room {number}"}, lab.alice)["room_id"]
        self.path = f"{API}/rooms/{quote(self.id)}"
        self.bob = lab.mock.join(lab.hs.fed, self.id, "bob")
        # A name as one of ours, on another server.
        lab.mock.join(lab.hs.fed, self.id, "one_far")
        levels = lab.ok("GET", f"{self.path}/state/m.room.power_levels", None, lab.alice)
        levels["users"][self.bob] = 90
        lab.ok("PUT", f"{self.path}/state/m.room.power_levels", levels, lab.alice)

    def state(self):
        return self.lab.ok("GET", f"{self.path}/state", None, self.lab.alice)

    def members(self):
        return {e["state_key"]: e["content"]["membership"] for e in self.state() if e["type"] == "m.room.member"}

    def by_alice(self, path, name):
        return self.lab.ok("POST", f"{self.path}/{path}", {"user_id": of_ours(name)}, self.lab.alice)

    def by(self, name, path, body=None, method="POST"):
        return self.lab.ok(method, f"{self.path}/{path}?user_id={quote(of_ours(name))}", body or {}, token_for(name))


class Lab:
    def __init__(self, hs, mock):
        self.hs, self.mock = hs, mock
        self.rnd = random.Random(SEED)
        self.alice = hs.register("alice")[1]
        self.expected = {service: [] for service in NAMESPACES}
        self.stream = 0
        self.log = {}      # event ID -> what the step was
        self.count = 0
        self.leaves = set()    # those that a service gets as long as nothing came after them
        for name in NAMES + BOTS:
            st, r = hs.req("POST", f"{API}/register", {"type": "m.login.application_service", "username": name}, token_for(name))
            assert st == 200 or r.get("errcode") == "M_USER_IN_USE", r
        self.rooms = [Room(self, n) for n in range(5)]
        self.quiet = Room(self, 5)
        # What the rooms began with is for nobody.
        self.news()

    def ok(self, method, path, body=None, token=None):
        st, r = self.hs.req(method, path, body, token)
        assert st == 200, (method, path, st, r)
        return r

    def news(self):
        """The events that came since the last look, as the services get them."""
        rows = query("SELECT stream_ordering, event_id, room_id, event_type, state_key, CASE WHEN outlier THEN 1 ELSE 0 END FROM events"
                     f" WHERE stream_ordering > {self.stream} AND NOT rejected AND NOT soft_failed ORDER BY stream_ordering")
        self.stream = max([self.stream] + [int(row[0]) for row in rows])
        # The leave that this server alone has when state resolution put a user out is an outlier.
        self.leaves |= {row[1] for row in rows if int(row[5])}
        return [row[1:5] for row in rows if not int(row[5])]

    def step(self, what, room, act, before=None):
        """Does something in a room, and notes who has to hear of it: whoever has a user there
        before it, and whose user it is about."""
        there = room.members() if before is None else before
        act()
        for event, where, kind, key in self.news():
            assert where == room.id, (what, where)
            self.log[event] = f"{what} in room {room.number}"
            self.count += 1
            for service, wanted in self.expected.items():
                about = kind == "m.room.member" and controls(service, key)
                if about or any(m in ("join", "invite") and controls(service, user) for user, m in there.items()):
                    wanted.append(event)

    def say(self, room, by=None):
        body = {"msgtype": "m.text", "body": uuid.uuid4().hex}
        path = f"{room.path}/send/m.room.message/{body['body']}"
        return self.ok("PUT", path + (f"?user_id={quote(of_ours(by))}" if by else ""), body, token_for(by) if by else self.alice)["event_id"]

    def put_out(self, room, name):
        """The user joins while another server, that has not heard of it, closes the room."""
        apart = room.members()
        last = {}
        self.step("a message", room, lambda: last.update(id=self.say(room)))
        state = {(e["type"], e["state_key"]): e["event_id"] for e in room.state()}
        self.step(f"{name} joins", room, lambda: room.by(name, "join"))
        now = int(time.time() * 1000) + 1000
        event_id, event = signed_event(self.mock.name, self.mock.key, "ed25519:k1", {
            "type": "m.room.join_rules", "state_key": "", "room_id": room.id, "sender": room.bob, "content": {"join_rule": "invite"},
            "auth_events": [state[k] for k in (("m.room.create", ""), ("m.room.power_levels", ""), ("m.room.member", room.bob))],
            "prev_events": [last["id"]], "depth": 10_000, "origin_server_ts": now})

        def send():
            r = self.mock.fed(self.hs.fed, "PUT", f"/_matrix/federation/v1/send/{uuid.uuid4().hex}",
                              {"origin": self.mock.name, "origin_server_ts": now, "pdus": [event], "edus": []})
            assert r[0] == 200 and r[1]["pdus"][event_id] == {}, r
            assert wait_for(lambda: room.members().get(of_ours(name)) != "join", 10), "the user stays in the room"

        self.step(f"{name} is put out", room, send, before=apart)
        self.step("the room opens", room, lambda: self.ok("PUT", f"{room.path}/state/m.room.join_rules", {"join_rule": "public"}, self.alice))

    def random_step(self):
        room = self.rnd.choice(self.rooms)
        name = self.rnd.choice(room.names)
        user = of_ours(name)
        now = room.members().get(user)
        roll = self.rnd.random()
        if roll < .4:
            self.step("a message", room, lambda: self.say(room))
        elif now == "ban":
            self.step(f"{name} is unbanned", room, lambda: room.by_alice("unban", name))
        elif now == "invite":
            path = self.rnd.choice(("join", "leave"))
            self.step(f"{name}: {path} after an invitation", room, lambda: room.by(name, path))
        elif now == "join":
            what = self.rnd.choice(("leave", "leave", "kick", "ban", "rename", "message"))
            profile = {"membership": "join", "displayname": f"Name {self.rnd.random()}"}
            act = {"leave": lambda: room.by(name, "leave"), "kick": lambda: room.by_alice("kick", name), "ban": lambda: room.by_alice("ban", name),
                   "message": lambda: self.say(room, name), "rename": lambda: room.by(name, f"state/m.room.member/{quote(user)}", profile, "PUT")}[what]
            self.step(f"{name}: {what}", room, act)
        elif roll > .93:
            self.put_out(room, name)
        elif roll > .75:
            self.step(f"{name} is invited", room, lambda: room.by_alice("invite", name))
        else:
            self.step(f"{name} joins", room, lambda: room.by(name, "join"))

    def behind(self):
        """All that happens while the services do not answer, to one that has only an invited user."""
        room, talk = self.quiet, lambda: self.step("a message", self.quiet, lambda: self.say(self.quiet))
        talk()
        self.step("one_a is invited", room, lambda: room.by_alice("invite", "one_a"))
        self.compare("before it")
        silent.update(NAMESPACES)
        talk()
        for what, act in (("comes in", lambda: room.by("one_a", "join")), ("leaves", lambda: room.by("one_a", "leave")),
                          ("is invited again", lambda: room.by_alice("invite", "one_a"))):
            self.step(f"one_a {what}", room, act)
            talk()
        silent.clear()
        self.compare("after it")

    def compare(self, when):
        wait_for(lambda: all(len(got[s]) >= len(self.expected[s]) for s in NAMESPACES), 90)
        time.sleep(1)
        for service, wanted in self.expected.items():
            told = [e["event_id"] for e in got[service] if e["event_id"] not in self.leaves]
            self.log |= {e["event_id"]: f"{e['type']} of {e.get('state_key') or e['sender']}" for e in got[service] if e["event_id"] not in self.log}
            wrong = next((n for n, (a, b) in enumerate(zip(told, wanted)) if a != b), min(len(told), len(wanted)))
            name = lambda events: self.log[events[wrong]] if len(events) > wrong else "nothing"
            at = "" if told == wanted else f"; number {wrong}: got {name(told)}, should be {name(wanted)}"
            check(told == wanted, f"{when}: {service} gets the {len(wanted)} events that are for it, of {self.count} ({len(told)}{at})")


def run(hs, peers):
    lab = Lab(hs, peers["mock"])
    print(f"-- {STEPS} random steps (SEED={SEED})")
    awake, starts = {}, 0
    for n in range(STEPS):
        for service in [s for s, at in awake.items() if at <= n]:
            silent.discard(service)
            del awake[service]
        if lab.rnd.random() < .06:
            service = lab.rnd.choice(list(NAMESPACES))
            silent.add(service)
            awake[service] = n + lab.rnd.randrange(5, 25)
        if lab.rnd.random() < .02:
            hs.stop()
            hs.start()
            starts += 1
        lab.random_step()
    silent.clear()
    print(f"     the server started {starts} times in between")
    lab.compare("after them")

    print("-- the only user is invited, and the service falls behind")
    lab.behind()

    print(f"-- a room of {CROWD} members")
    room = lab.rooms[0]
    for n in range(CROWD):
        lab.mock.join(hs.fed, room.id, f"m{n}")
    lab.say(room)
    time.sleep(2)
    # Every statement is in the log, with the number of rows that it gave.
    many = lambda: [line for line in hs.log_lines("rows_returned=") if int(re.search(r"rows_returned=(\d+)", line)[1]) >= CROWD]
    before = len(many())
    for _ in range(10):
        lab.say(room)
        time.sleep(.2)
    time.sleep(1)
    check(len(many()) == before, f"ten messages do not have all of them read ({len(many()) - before} times)")

    print("-- a room that is deleted")
    r = lab.ok("GET", "/_synapse/admin/v1/register")
    mac = hmac.new(SHARED_SECRET.encode(), "\0".join([r["nonce"], "root", "pwpwpwpw", "admin"]).encode(), hashlib.sha1).hexdigest()
    root = lab.ok("POST", "/_synapse/admin/v1/register", {"nonce": r["nonce"], "username": "root", "password": "pwpwpwpw", "admin": True, "mac": mac})["access_token"]
    room = lab.rooms[1]
    for name in NAMES:
        if room.members().get(of_ours(name)) == "ban":
            room.by_alice("unban", name)
        room.by(name, "join")
    last = lab.say(room)
    assert wait_for(lambda: all(last in [e["event_id"] for e in events] for events in got.values()), 20), "a service gets nothing any more"
    before = {service: len(events) for service, events in got.items()}
    lab.ok("DELETE", f"/_synapse/admin/v2/rooms/{quote(room.id)}", {"purge": True}, root)
    left = lambda service: {e["state_key"] for e in got[service][before[service]:] if e["type"] == "m.room.member" and e["content"]["membership"] == "leave"}
    own = {service: {of_ours(name) for name in NAMES if controls(service, of_ours(name))} for service in NAMESPACES}
    check(wait_for(lambda: all(own[s] <= left(s) for s in NAMESPACES), 20), f"each service hears that its users left ({ {s: len(left(s)) for s in NAMESPACES} })")


run_lab(["mock"], run, federation_extra=f'allowed_internal_ranges = ["127.0.0.0/8"]\n[appservices]\nregistration_dir = "{REG_DIR}"\n')
