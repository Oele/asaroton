#!/usr/bin/env python3
"""What a bridge is told, from when on, and how its requests are counted.

A bridge is an application service with many users of its own. Three listen next to the server:
"bridge" and "free", each with users of its own, and "archive", with an interest in every room,
which is only registered later on. Checked:

- A service that is new here hears what happens from then on, not what was there before
  (tracker #595).
- With rate limits, each user of a bridge has an allowance of its own, and what the bridge does as
  itself is not counted. With `rate_limited: false` nothing is, also when the service gives its
  token in the address (tracker #596).
- After an outage in which more receipts came in than go into one transaction, the bridge gets
  every one of them. Of private receipts it gets those of its own users (tracker #596).
- It gets the presence of who is in a room with one of its users, and of nobody else
  (tracker #596).

Needs what scripts/fedlab.py needs. Takes about half a minute.

Usage: scripts/bridgetest.py [--keep]
"""
import atexit, hashlib, hmac, json, os, re, shutil, sys, tempfile, threading, time, uuid
from http.server import BaseHTTPRequestHandler
from urllib.parse import quote, unquote

from fedlab import SERVER_NAME, SHARED_SECRET, check, lab_http_server, run_lab, signed_event, wait_for

API = "/_matrix/client/v3"
MEMBERS = 1100

delivered = []  # (service, transaction) of every one that was accepted
down = set()    # the services that answer every transaction with an error
refused = []    # the services that did so


class Services(BaseHTTPRequestHandler):
    """The application services: the first part of the path says which."""

    def log_message(self, *args):
        pass

    def do_PUT(self):
        body = json.loads(self.rfile.read(int(self.headers.get("Content-Length") or 0)))
        service = self.path.split("/", 2)[1]
        (refused if service in down else delivered).append((service, body))
        self.send_response(503 if service in down else 200)
        self.send_header("Content-Length", "2")
        self.end_headers()
        self.wfile.write(b"{}")


listener = lab_http_server(Services)
threading.Thread(target=listener.serve_forever, daemon=True).start()

REG_DIR = tempfile.mkdtemp(prefix="fedlab-bridge-")
if "--keep" not in sys.argv:
    atexit.register(shutil.rmtree, REG_DIR, True)


def registration(name, **more):
    with open(os.path.join(REG_DIR, f"{name}.yaml"), "w") as f:
        json.dump({"id": name, "url": f"http://127.0.0.1:{listener.server_port}/{name}", "as_token": f"as-token-of-the-{name}",
                   "hs_token": f"hs-token-of-the-{name}", "sender_localpart": f"{name}bot",
                   "namespaces": {"users": [{"exclusive": True, "regex": f"@{name}_.*"}]}, "receive_ephemeral": True, **more}, f)


registration("bridge")
registration("free", rate_limited=False)


def user(name):
    return f"@{name}:{SERVER_NAME}"


def token_of(name):
    return f"as-token-of-the-{name}"


def told(service):
    """The texts that a service was told of, in order."""
    return [e["content"]["body"] for name, txn in list(delivered) if name == service
            for e in txn["events"] if e["type"] == "m.room.message"]


def ephemeral(kind, service="bridge"):
    return [e for name, txn in list(delivered) if name == service for e in txn.get("ephemeral", []) if e["type"] == kind]


def receipts(kind="m.read"):
    """Who the bridge got receipts of: {user: event}."""
    return {who: event_id for e in ephemeral("m.receipt") for event_id, by_kind in e["content"].items() for who in by_kind.get(kind, {})}


def create(hs, token, **more):
    st, r = hs.req("POST", f"{API}/createRoom", {"preset": "public_chat", "room_version": "11", **more}, token)
    assert st == 200, r
    return r["room_id"]


def join(hs, room, token, name=None):
    st, r = hs.req("POST", f"{API}/join/{quote(room)}" + (f"?user_id={quote(user(name))}" if name else ""), {}, token)
    assert st == 200, r


def new_here(hs, token):
    print("-- a service that is new here")
    room = create(hs, token)
    join(hs, room, token_of("bridge"), "bridge_ada")
    for text in ("one", "two"):
        hs.message(token, room, text)
    assert wait_for(lambda: told("bridge") == ["one", "two"], 10), told("bridge")
    hs.stop()
    registration("archive", namespaces={"rooms": [{"exclusive": False, "regex": ".*"}]})
    hs.start()
    # It reads where the streams are when the server starts, which is done long before this.
    time.sleep(1)
    hs.message(token, room, "three")
    wait_for(lambda: "three" in told("archive"), 15)
    check(told("archive") == ["three"], f"hears what is said from then on, and nothing of before ({told('archive')})")
    events = [e["type"] for name, txn in list(delivered) if name == "archive" for e in txn["events"]]
    check(events == ["m.room.message"], f"of no kind ({len(events)} events)")
    check(wait_for(lambda: told("bridge") == ["one", "two", "three"], 10), f"one that was here before goes on where it was ({told('bridge')})")
    down.add("archive")
    hs.message(token, room, "four")
    assert wait_for(lambda: "archive" in [name for name, _ in list(refused)], 10), "nothing goes to the new one"
    hs.stop()
    down.clear()
    hs.start()
    hs.message(token, room, "five")
    wait_for(lambda: "five" in told("archive"), 15)
    check(told("archive") == ["three", "four", "five"], f"and so does the new one from now on, over a restart ({told('archive')})")


def allowances(hs, token):
    print("-- rate limits")
    st, r = hs.req("GET", "/_synapse/admin/v1/register")
    mac = hmac.new(SHARED_SECRET.encode(), "\0".join([r["nonce"], "root", "pwpwpwpw", "admin"]).encode(), hashlib.sha1).hexdigest()
    st, r = hs.req("POST", "/_synapse/admin/v1/register", {"nonce": r["nonce"], "username": "root", "password": "pwpwpwpw", "admin": True, "mac": mac})
    assert st == 200, r
    admin = r["access_token"]
    room = create(hs, token)
    for service, names in (("bridge", ("bridge_ada", "bridge_bob", None)), ("free", ("free_ada",))):
        for name in names:
            join(hs, room, token_of(service), name)
    limits = "\n".join(f"[rate_limiting.{what}]\nper_second = 0.001\nburst = 3" for what in ("messages", "registrations", "logins"))
    hs.stop()
    hs.start(rate_limits=f"enabled = true\n{limits}")

    def says(times, service=None, name=None, in_address=False):
        """The statuses of so many messages in a row."""
        query = [f"user_id={quote(user(name))}"] if name else []
        header = token_of(service) if service else token
        if in_address:
            query, header = [*query, f"access_token={header}"], None
        return [hs.req("PUT", f"{API}/rooms/{quote(room)}/send/m.room.message/{uuid.uuid4().hex}?{'&'.join(query)}",
                       {"msgtype": "m.text", "body": "hello"}, header)[0] for _ in range(times)]

    got = says(4)
    check(got == [200] * 3 + [429], f"a person has an allowance ({got})")
    got = says(4, "bridge", "bridge_ada")
    check(got == [200] * 3 + [429], f"so has a user of a bridge ({got})")
    got = says(4, "bridge", "bridge_bob")
    check(got == [200] * 3 + [429], f"and the next one has its own ({got})")
    got = says(6, "bridge")
    check(got == [200] * 6, f"the bridge as itself is not limited ({got})")
    got = says(6, "bridge", "bridgebot")
    check(got == [200] * 6, f"nor when it names its own user ({got})")
    got = says(2, "bridge", "bridge_ada", in_address=True)
    check(got == [429] * 2, f"a token in the address counts for the same user ({got})")
    got = says(6, "free", "free_ada")
    check(got == [200] * 6, f"a service without limits has none ({got})")
    got = says(6, "free", "free_ada", in_address=True)
    check(got == [200] * 6, f"also when it gives its token in the address ({got})")
    st, r = hs.req("POST", f"/_synapse/admin/v1/users/{quote(user('bridge_bob'))}/override_ratelimit", {"messages_per_second": 0, "burst_count": 0}, admin)
    assert st == 200, r
    got = [says(6, "bridge", name) for name in ("bridge_bob", "bridge_ada")]
    check(got == [[200] * 6, [429] * 6], f"an administrator can take the limit off one user of the bridge ({got})")
    got = [hs.req("POST", f"{API}/register", {"type": "m.login.application_service", "username": f"bridge_new_{n}"}, token_of("bridge"))[0]
           for n in range(6)]
    check(got == [200] * 6, f"the bridge makes as many users as it has to ({got})")
    got = [hs.req("POST", f"{API}/login", {"type": "m.login.password", "identifier": {"type": "m.id.user", "user": "alice"},
                                           "password": "wrong"})[0] for _ in range(4)]
    check(got == [403] * 3 + [429], f"and logging in with a password is limited as ever ({got})")
    hs.stop()
    hs.start()


def crowd(hs, mock, token):
    """A room at the other server with very many members, that Alice and a user of the bridge are in."""
    room, now, state = f"!crowd:{mock.name}", int(time.time() * 1000) - 60_000, []
    owner = f"@owner:{mock.name}"

    def add(kind, key, content, auth, sender=owner):
        event_id, event = signed_event(mock.name, mock.key, "ed25519:k1", {
            "type": kind, "room_id": room, "sender": sender, "content": content, "state_key": key, "auth_events": auth,
            "prev_events": [last] if state else [], "depth": len(state) + 1, "origin_server_ts": now + len(state)})
        state.append(event)
        return event_id
    create_id = last = add("m.room.create", "", {"room_version": "11"}, [])
    joined = last = add("m.room.member", owner, {"membership": "join"}, [create_id])
    levels = last = add("m.room.power_levels", "", {"users": {owner: 100}}, [create_id, joined])
    rule = last = add("m.room.join_rules", "", {"join_rule": "public"}, [create_id, joined, levels])
    auth, members = [create_id, levels, rule], [f"@m{n}:{mock.name}" for n in range(MEMBERS)]
    for member in members:
        last = add("m.room.member", member, {"membership": "join"}, auth, member)

    def make_join(handler, match):
        who = unquote(match[1])
        handler.answer(200, {"room_version": "11", "event": {
            "type": "m.room.member", "room_id": room, "sender": who, "state_key": who, "content": {"membership": "join"},
            "auth_events": auth, "prev_events": [last], "depth": len(state) + 1, "origin_server_ts": int(time.time() * 1000)}})

    def send_join(handler, _match, body):
        handler.answer(200, {"origin": mock.name, "event": body, "members_omitted": False, "state": state, "auth_chain": state})
    mock.routes.append((re.compile(r"/_matrix/federation/v1/make_join/[^/]+/([^/?]+)"), make_join))
    mock.put_routes.append((re.compile(r"/_matrix/federation/v2/send_join/"), send_join))
    st, r = hs.req("POST", f"{API}/join/{quote(room)}?server_name={quote(mock.name)}", {}, token)
    assert st == 200, r
    join(hs, room, token_of("bridge"), "bridge_ada")
    return room, members


def many_receipts(hs, mock, token):
    print("-- receipts after an outage")
    room, members = crowd(hs, mock, token)
    st, sent = hs.req("PUT", f"{API}/rooms/{quote(room)}/send/m.room.message/{uuid.uuid4().hex}", {"msgtype": "m.text", "body": "read this"}, token)
    assert st == 200, sent
    assert wait_for(lambda: "read this" in told("bridge"), 15), told("bridge")
    refused.clear()
    down.add("bridge")
    hs.message(token, room, "this one does not arrive yet")
    assert wait_for(lambda: refused, 10), "the bridge gets nothing"
    for start in range(0, MEMBERS, 100):
        read = {who: {"data": {"ts": int(time.time() * 1000)}, "event_ids": [sent["event_id"]]} for who in members[start:start + 100]}
        st, r = mock.fed(hs.fed, "PUT", f"/_matrix/federation/v1/send/{uuid.uuid4().hex}",
                         {"origin": mock.name, "origin_server_ts": int(time.time() * 1000), "pdus": [],
                          "edus": [{"edu_type": "m.receipt", "content": {room: {"m.read": read}}}]})
        assert st == 200, r
    down.clear()
    got = lambda: len(receipts().keys() & set(members))
    # The next try is at most some tens of seconds away.
    wait_for(lambda: got() == MEMBERS, 60)
    check(got() == MEMBERS, f"the bridge gets all of them ({got()} of {MEMBERS})")


def private_receipts(hs, token):
    print("-- private receipts")
    room = create(hs, token)
    join(hs, room, token_of("bridge"), "bridge_ada")
    hs.message(token, room, "read this in private")
    assert wait_for(lambda: "read this in private" in told("bridge"), 15), told("bridge")
    event_id = [e["event_id"] for _, txn in delivered for e in txn["events"] if e["content"].get("body") == "read this in private"][0]
    reader = f"?user_id={quote(user('bridge_ada'))}"
    for query, who in (("", token), (reader, token_of("bridge"))):
        st, r = hs.req("POST", f"{API}/rooms/{quote(room)}/receipt/m.read.private/{quote(event_id)}{query}", {}, who)
        assert st == 200, r
    st, r = hs.req("POST", f"{API}/rooms/{quote(room)}/receipt/m.read/{quote(event_id)}", {}, token)
    assert st == 200, r
    # Alice's public one is the last: with it, the others have been looked at.
    assert wait_for(lambda: receipts().get(user("alice")) == event_id, 15), "the bridge does not get a public receipt"
    got = receipts("m.read.private")
    check(got == {user("bridge_ada"): event_id}, f"the bridge gets that of its own user, not Alice's ({sorted(got)})")


def presence(hs):
    print("-- presence")
    for name in ("stranger", "carol"):
        _, token = hs.register(name)
        room = create(hs, token)
        if name == "carol":
            join(hs, room, token_of("bridge"), "bridge_ada")
        st, r = hs.req("PUT", f"{API}/presence/{quote(user(name))}/status", {"presence": "online", "status_msg": "here"}, token)
        assert st == 200, r
    seen = lambda: {e["sender"] for e in ephemeral("m.presence")}
    wait_for(lambda: user("carol") in seen(), 10)
    check(user("carol") in seen(), "the bridge hears of Carol, who is in a room with one of its users")
    check(user("stranger") not in seen(), "and not of somebody who is in none")


def run(hs, peers):
    alice, token = hs.register("alice")
    new_here(hs, token)
    allowances(hs, token)
    many_receipts(hs, peers["mock"], token)
    private_receipts(hs, token)
    presence(hs)


if __name__ == "__main__":
    run_lab(["mock"], run, federation_extra=f'allowed_internal_ranges = ["127.0.0.0/8"]\n[appservices]\nregistration_dir = "{REG_DIR}"\n')
