#!/usr/bin/env python3
"""What a bridge is told, from when on, and how its requests are counted.

A bridge is an application service with many users of its own. Five listen next to the server:
"bridge", "free" and "small", each with users of its own, "herald", with an interest in the rooms
that have one of its aliases, and "archive", with an interest in every room, which is only
registered later on. Checked:

- A service that is new here hears what happens from then on, not what was there before
  (tracker #595).
- With rate limits, each user of a bridge has an allowance of its own, and what the bridge does as
  itself is not counted. With `rate_limited: false` nothing is, also when the service gives its
  token in the address (tracker #596).
- After an outage in which more receipts came in than go into one transaction, the bridge gets
  every one of them. Of private receipts it gets those of its own users (tracker #596).
- It gets the presence of who is in a room with one of its users, and of nobody else
  (tracker #596).
- "small" answers 413 to a transaction over a size. It gets that in parts: every event once and in
  order, also when the server restarts between two parts, and then the ephemeral data. An event that
  is too large by itself comes when it takes larger ones, without a restart.
- When an administrator deletes a room, each service that is interested in it hears of every member
  who left, once and in order with what else there is to tell: one that keeps up, one that is slow,
  and one that was down meanwhile, over restarts of the server. The deletion waits for none of
  them, nothing else of the room stays, and what was delivered is not kept (tracker #616).

Needs what scripts/fedlab.py needs. Takes about a minute.

Usage: scripts/bridgetest.py [--keep]
"""
import atexit, hashlib, hmac, json, os, re, shutil, sys, tempfile, threading, time, uuid
from http.server import BaseHTTPRequestHandler
from urllib.parse import quote, unquote

from fedlab import SERVER_NAME, SHARED_SECRET, check, lab_http_server, query, run_lab, signed_event, wait_for

API = "/_matrix/client/v3"
MEMBERS = 1100
BATCH = 100     # events in a transaction, at most

delivered = []  # (service, transaction) of every one that was accepted
down = set()    # the services that answer every transaction with an error
refused = []    # the services that did so
held = {}       # the services that answer only when their event is set
holding = []    # the services that do so
largest = {}    # the most bytes that a service takes: it answers 413 to more
takes = {}      # how many transactions a service still takes before it is down
sizes = {}      # the transactions that a service was offered: (ID, bytes, status)


class Services(BaseHTTPRequestHandler):
    """The application services: the first part of the path says which."""

    def log_message(self, *args):
        pass

    def do_PUT(self):
        sent = self.rfile.read(int(self.headers.get("Content-Length") or 0))
        body = json.loads(sent)
        service = self.path.split("/", 2)[1]
        if takes.get(service) == 0:
            down.add(service)
        status = 413 if len(sent) > largest.get(service, len(sent)) else 503 if service in down else 200
        if status == 200 and service in takes:
            takes[service] -= 1
        sizes.setdefault(service, []).append((self.path.rsplit("/", 1)[1], len(sent), status))
        gate = held.get(service)
        if gate:
            holding.append(service)
            gate.wait(14)  # The server waits for 15 seconds.
        (delivered if status == 200 else refused).append((service, body))
        self.send_response(status)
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
registration("small")
registration("herald", namespaces={"aliases": [{"exclusive": False, "regex": "#herald_.*"}]})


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


def administrator(hs):
    nonce = hs.req("GET", "/_synapse/admin/v1/register")[1]["nonce"]
    mac = hmac.new(SHARED_SECRET.encode(), "\0".join([nonce, "root", "pwpwpwpw", "admin"]).encode(), hashlib.sha1).hexdigest()
    st, r = hs.req("POST", "/_synapse/admin/v1/register", {"nonce": nonce, "username": "root", "password": "pwpwpwpw", "admin": True, "mac": mac})
    assert st == 200, r
    return r["access_token"]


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


def allowances(hs, token, admin):
    print("-- rate limits")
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


def small_transactions(hs, token):
    print("-- a service that takes no large transactions")
    limit, texts = 20_000, [f"{n} " + "x" * 1500 for n in range(30)]
    room = create(hs, token)
    join(hs, room, token_of("small"), "small_ada")
    people = [hs.register(f"person{n}") for n in range(8)]
    for _, access in people:
        join(hs, room, access)
    hs.message(token, room, "before")
    assert wait_for(lambda: "before" in told("small"), 15), told("small")
    down.add("small")
    hs.message(token, room, "this one does not arrive yet")
    assert wait_for(lambda: [name for name, _ in refused if name == "small"], 10), "nothing goes to it"
    for text in texts:
        hs.message(token, room, text)
    for who, access in people:
        st, r = hs.req("PUT", f"{API}/presence/{quote(who)}/status", {"presence": "online", "status_msg": "y" * 3000}, access)
        assert st == 200, r
    since = len(delivered)
    largest["small"], takes["small"] = limit, 3
    down.clear()
    # The third part is the last that it takes: the server restarts between two of them.
    wait_for(lambda: "small" in down, 30)
    before = len(told("small"))
    hs.stop()
    takes.clear()
    down.clear()
    hs.start()
    wanted = ["before", "this one does not arrive yet", *texts]
    wait_for(lambda: told("small")[-1] == wanted[-1], 30)
    got = told("small")
    check(got == wanted and 2 < before < len(wanted), f"gets every event once and in order, over a restart ({len(got)} of {len(wanted)}, {before} before it)")
    for who, access in people:
        st, r = hs.req("PUT", f"{API}/presence/{quote(who)}/status", {"presence": "online", "status_msg": "z" * 3000}, access)
        assert st == 200, r
    seen = lambda: {e["sender"] for name, txn in delivered[since:] if name == "small" for e in txn.get("ephemeral", [])
                    if e["type"] == "m.presence" and e["content"].get("status_msg", "").startswith("z")}
    wait_for(lambda: len(seen()) == len(people), 30)
    check(len(seen()) == len(people), f"and the presence of everybody ({len(seen())} of {len(people)})")
    taken = [(txn, size) for txn, size, status in sizes["small"] if status == 200]
    check(len({txn for txn, _ in taken}) == len(taken) and 413 in [status for _, _, status in sizes["small"]],
          f"each part has an ID of its own ({len(taken)} parts)")

    hs.message(token, room, "large " + "x" * limit)
    hs.message(token, room, "after the large one")
    said = "a single event too large"
    check(wait_for(lambda: hs.log_lines(said), 20), "the log says that one event is too large for it")
    check(told("small") == got, "nothing passes that one")
    largest.clear()
    wait_for(lambda: len(told("small")) == len(got) + 2, 60)
    check([text.split(" x")[0] for text in told("small")[len(got):]] == ["large", "after the large one"],
          "it comes when the service takes it, and then what is behind it")


def deleted_rooms(hs, token, admin):
    print("-- rooms that an administrator deletes")
    everyone = ("bridge", "herald", "archive")
    stays = create(hs, token, room_alias_name="herald_stays")
    join(hs, stays, token_of("bridge"), "bridge_ada")

    def room_of(name, *others):
        """A room of Alice's with these users of the bridge, and who leaves it when it is deleted, in order."""
        room = create(hs, token, room_alias_name=f"herald_{name}")
        for other in others:
            join(hs, room, token_of("bridge"), other)
        return room, [f"leave {user(who)}" for who in ("alice", *others)]

    def in_step():
        """Every service has heard everything so far; returns the number of transactions until then."""
        text = uuid.uuid4().hex
        hs.message(token, stays, text)
        assert wait_for(lambda: all(text in told(service) for service in everyone), 60), "a service does not hear all"
        return len(delivered)

    def delete(room):
        started = time.monotonic()
        st, r = hs.req("DELETE", f"/_synapse/admin/v2/rooms/{quote(room, safe='')}", {"purge": True}, admin)
        assert st == 200, r
        status = lambda: hs.req("GET", f"/_synapse/admin/v2/rooms/delete_status/{r['delete_id']}", None, admin)[1]["status"]
        assert wait_for(lambda: status() in ("complete", "failed"), 120) and status() == "complete", status()
        return time.monotonic() - started

    def heard(service, since):
        """What a service is told of since then, in order: texts, and memberships."""
        return [e["content"].get("body") or f"{e['content']['membership']} {e['state_key']}" for name, txn in delivered[since:]
                if name == service for e in txn["events"] if e["type"] in ("m.room.message", "m.room.member")]

    def answered(since):
        """The services that have taken a transaction since then."""
        return {name for name, _ in delivered[since:]} & {*everyone}

    def all_refused():
        return {name for name, _ in list(refused)} >= {*everyone}

    def hears(since, wanted, how):
        for service in everyone:
            wait_for(lambda: wanted[-1] in heard(service, since), 90)
            got = heard(service, since)
            missing, extra = [e for e in wanted if e not in got], [e for e in got if e not in wanted]
            check(got == wanted, f"{service}, {how}: hears of who left, once and in order "
                  f"({len(got)} events; missing {missing[:3]}, too much {extra[:3]})")

    # Services that keep up: they read the events while the room goes.
    rooms = [room_of(f"quick_{n}", "bridge_ada", "bridge_bob") for n in range(5)]
    since = in_step()
    for room, _ in rooms:
        delete(room)
    hs.message(token, stays, "after the quick ones")
    hears(since, [who for _, left in rooms for who in left] + ["after the quick ones"], "that keeps up")

    # A service that takes its time for one transaction, while the room goes.
    room, left = room_of("slow", "bridge_ada", "bridge_bob")
    since = in_step()
    holding.clear()
    held.update({service: threading.Event() for service in everyone})
    hs.message(token, stays, "this one takes a while")
    assert wait_for(lambda: {*holding} == {*everyone}, 10), holding
    took = delete(room)
    check(not answered(since), f"the deletion does not wait for a slow service ({took:.1f} s)")
    hs.message(token, stays, "after the slow one")
    for gate in held.values():
        gate.set()
    held.clear()
    hears(since, ["this one takes a while", *left, "after the slow one"], "that is slow")

    # Services that are down for longer: more leaves than fit in one transaction, in two rooms.
    small, few = room_of("small", "bridge_ada")
    large, many = room_of("large", *(f"bridge_m{n}" for n in range(BATCH + 20)))
    since = in_step()
    refused.clear()
    down.update(everyone)
    hs.message(token, stays, "on its way when the room goes")
    assert wait_for(all_refused, 15), "nothing goes to one of them"
    hs.message(token, large, "not read by a service yet")
    delete(small)
    delete(large)
    hs.message(token, stays, "after the rooms")
    for _ in range(2):
        refused.clear()
        hs.stop()
        hs.start()
        assert wait_for(all_refused, 30), "nothing goes to one of them after a restart"
    check(not answered(since), "a service that is down has had nothing")
    down.clear()
    hears(since, ["on its way when the room goes", *few, *many, "after the rooms"], "that was down over a restart")
    sizes = [len(txn["events"]) for _, txn in delivered[since:]]
    check(max(sizes) <= BATCH, f"in transactions of the usual size ({sorted(sizes)[-3:]})")
    leaves = [e["event_id"] for _, txn in delivered[since:] for e in txn["events"] if e["room_id"] in (small, large)]
    got = query("SELECT COUNT(*) FROM events WHERE event_id IN ('%s')" % "','".join(leaves))[0][0]
    check(got == "0", f"nothing of the rooms is among the events ({got})")
    in_step()
    hs.stop()
    hs.start()
    kept = lambda: query("SELECT COUNT(*) FROM appservice_leaves")[0][0]
    wait_for(lambda: kept() == "0", 15)
    check(kept() == "0", f"what has been delivered is not kept ({kept()})")


def run(hs, peers):
    alice, token = hs.register("alice")
    admin = administrator(hs)
    new_here(hs, token)
    allowances(hs, token, admin)
    many_receipts(hs, peers["mock"], token)
    private_receipts(hs, token)
    presence(hs)
    small_transactions(hs, token)
    deleted_rooms(hs, token, admin)


if __name__ == "__main__":
    run_lab(["mock"], run, federation_extra=f'allowed_internal_ranges = ["127.0.0.0/8"]\n[appservices]\nregistration_dir = "{REG_DIR}"\n')
