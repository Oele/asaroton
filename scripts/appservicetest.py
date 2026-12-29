#!/usr/bin/env python3
"""What an application service is asked for, and what its namespaces give it.

Four of them listen next to the server. "bridge" has exclusive user and alias namespaces and
ones that it shares; "logger" follows its users and aliases without having any to itself;
"veteran" knows only the paths from before the specification had a version in them; "broken"
answers every question with an error. Checked:

- A third-party lookup passes on the fields of the client's query and nothing that was meant for
  this server: not the access token, nor whom an application service acts as (tracker #474).
- A service that fails does not keep the answers of the others from the client. When nobody else
  knows the protocol, the error is the answer.
- A user in an exclusive namespace is made by the service that has it, and by no other one: 400
  or 403 M_EXCLUSIVE for registering, acting as and logging in as a user that is not there yet.
  Another service that has the user in its namespaces too can act as it once it is there. Only
  who may make a user or an alias is asked for it (tracker #478).
- A service has to name the user that it registers: 400 M_MISSING_PARAM.
- An alias in an exclusive namespace is made and deleted by the service that has it, and by
  nobody else: 400 M_EXCLUSIVE for a user and for another service, with `PUT /directory/room` and
  with `room_alias_name`. The service need not be in the room. It makes no aliases outside its
  namespaces (tracker #475).
- Who joins, knocks on or looks at a room by an alias that is not there yet has the service that
  it belongs to asked for it (tracker #477).
- A user in the namespace can be invited, here and by another server, before it has done anything:
  the service is asked. Its own user is there without a question (tracker #477).
- A service lists rooms in a directory of its own, one for each network. `/publicRooms` shows it
  when it is asked for, to clients and to other servers (tracker #477).
- A service deactivates the users it made without a password; no other users and not its own
  (tracker #477).
- A service that answers the paths of the specification with an error is asked at the older ones:
  for users, aliases and lookups, and for the transactions (tracker #479).
- A service that fails does not keep a user or an alias of another one from being found, and one
  that nobody knows is not found. In a namespace that it has to itself its failure is the answer.
- While a service takes its time to answer for a user, the room goes on.
- A transaction whose answer is lost comes again as it was, with the same ID, also from a server
  that was started again. What happened meanwhile comes in the next one.
- The end of a room for a service is told: what came before the last of its users left, was kicked
  or was banned, that event itself, and nothing after it. So is an invitation from another server,
  and that state resolution put a user out of the room (all tracker #497).

Needs what scripts/fedlab.py needs. Takes about half a minute.

Usage: scripts/appservicetest.py [--keep]
"""
import atexit, hashlib, hmac, json, os, shutil, sys, tempfile, threading, time, uuid
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler
from urllib.parse import parse_qsl, quote, unquote, urlsplit

from fedlab import SERVER_NAME, SHARED_SECRET, check, lab_http_server, run_lab, signed_event, wait_for

API = "/_matrix/client/v3"
BRIDGE, LOGGER, VETERAN = "as-token-of-the-bridge", "as-token-of-the-logger", "as-token-of-the-veteran"

asked = []      # (service, path, query) of every request but the transactions
answers = {}    # what a service does when it is asked for a user or an alias
delivered = []  # (service, path, events) of every transaction that was accepted
losing = set()  # the services that take a transaction and whose answer does not arrive
lost = []       # (service, transaction ID, event IDs) of those


class Services(BaseHTTPRequestHandler):
    """The application services: the first part of the path says which."""

    def log_message(self, *args):
        pass

    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_PUT(self):
        body = json.loads(self.rfile.read(int(self.headers.get("Content-Length") or 0)))
        _, service, path = self.path.split("/", 2)
        if service == "veteran" and path.startswith("_matrix/"):
            return self.reply(500, {})
        if service in losing:
            lost.append((service, path.rpartition("/")[2], [e["event_id"] for e in body["events"]]))
            return self.reply(503, {})
        delivered.append((service, path, body["events"]))
        self.reply(200, {})

    def do_GET(self):
        url = urlsplit(self.path)
        _, service, path = url.path.split("/", 2)
        path = unquote(path)
        if service == "broken":
            return self.reply(500, {})
        if service == "veteran":
            if path.startswith("_matrix/app/v1/"):
                return self.reply(501, {})
            path = path.removeprefix("_matrix/app/unstable/")
        path = path.removeprefix("_matrix/app/v1/")
        if path.startswith("_matrix/app/unstable/") or self.headers.get("Authorization") != f"Bearer hs-token-of-the-{service}":
            return self.reply(404, {})
        asked.append((service, path, parse_qsl(url.query, keep_blank_values=True)))
        kind, _, name = path.partition("/")
        if path.startswith("thirdparty/protocol/"):
            return self.reply(200, {"user_fields": ["nickname"], "location_fields": ["channel"], "icon": "", "field_types": {},
                                    "instances": [{"desc": "A network", "network_id": "a-network", "fields": {}}, {"desc": "Another"}]})
        if kind == "thirdparty":
            return self.reply(200, [])
        make = answers.get(name)
        if make is None:
            return self.reply(404, {"errcode": "M_NOT_FOUND"})
        make()
        self.reply(200, {})


listener = lab_http_server(Services)
threading.Thread(target=listener.serve_forever, daemon=True).start()

REG_DIR = tempfile.mkdtemp(prefix="fedlab-as-")
if "--keep" not in sys.argv:
    atexit.register(shutil.rmtree, REG_DIR, True)
NAMESPACES = {
    "bridge": {"users": [{"exclusive": True, "regex": "@bridged_.*"}, {"exclusive": False, "regex": "@guest_of_.*"}],
               "aliases": [{"exclusive": True, "regex": "#bridged_.*"}, {"exclusive": False, "regex": "#shared_.*"}]},
    "logger": {"users": [{"exclusive": False, "regex": "@(bridge|guest_of_|logged_).*"}],
               "aliases": [{"exclusive": False, "regex": "#(bridged|shared|logged)_.*"}]},
    "veteran": {"users": [{"exclusive": True, "regex": "@veteran_.*"}], "aliases": [{"exclusive": True, "regex": "#veteran_.*"}]},
    "broken": {"users": [{"exclusive": True, "regex": "@broken_.*"}, {"exclusive": False, "regex": "@logged_.*"}],
               "aliases": [{"exclusive": False, "regex": "#logged_.*"}]},
}
PROTOCOLS = {"bridge": ["irc"], "logger": [], "veteran": ["icq"], "broken": ["irc", "broken"]}
for name, namespaces in NAMESPACES.items():
    with open(os.path.join(REG_DIR, f"{name}.yaml"), "w") as f:
        json.dump({"id": name, "url": f"http://127.0.0.1:{listener.server_port}/{name}", "as_token": f"as-token-of-the-{name}",
                   "hs_token": f"hs-token-of-the-{name}", "sender_localpart": f"{name}bot", "namespaces": namespaces,
                   "protocols": PROTOCOLS[name]}, f)


def questions(kind):
    """What the services were asked since the last look: [(service, name or query)]."""
    found = [(service, path.partition("/")[2]) for service, path, _ in asked if path.partition("/")[0] == kind]
    asked.clear()
    return found


def told(service="bridge", room=None):
    """The events that a service got, of one room or of all, in order."""
    return [e for name, _, events in list(delivered) if name == service for e in events if room in (None, e["room_id"])]


def user(name):
    return f"@{name}:{SERVER_NAME}"


def alias(name):
    return f"#{name}:{SERVER_NAME}"


def lookups(hs, token):
    print("-- third-party lookups")
    asker = f"user_id={quote(user('bridged_asker'))}"
    st, r = hs.req("PUT", f"{API}/devices/PHONE?{asker}", {}, BRIDGE)
    assert st == 201, r
    as_bridged = f"{asker}&device_id=PHONE"
    for kind in ("user", "location"):
        for what, query, header, want in [
            ("a token in the address", f"nickname=ada&access_token={token}", None, [("nickname", "ada")]),
            ("a token in both places", f"access_token={token}&nickname=ada", token, [("nickname", "ada")]),
            ("a field that is called user_id", "nickname=ada&user_id=42", token, [("nickname", "ada"), ("user_id", "42")]),
            ("a service that acts as its user", f"{as_bridged}&nickname=ada", BRIDGE, [("nickname", "ada")]),
        ]:
            asked.clear()
            st, r = hs.req("GET", f"{API}/thirdparty/{kind}/irc?{query}", None, header)
            got = [q for _, path, q in asked if path == f"thirdparty/{kind}/irc"]
            names = [[name for name, _ in q] for q in got]
            check(st == 200 and got == [want], f"{kind}, {what}: only the fields go to the service ({st}, {names})")
    for path, want in (("protocols", ["icq", "irc"]), ("protocol/irc", None)):
        st, r = hs.req("GET", f"{API}/thirdparty/{path}", None, token)
        check(st == 200 and (sorted(r) == want if want else "user_fields" in r), f"{path}: the services that work are heard, with a broken one next to them ({st}, {sorted(r)})")
    st, r = hs.req("GET", f"{API}/thirdparty/protocol/broken", None, token)
    check(st == 502, f"a protocol of the broken one only: its failure is the answer ({st}, {r.get('errcode')})")


def user_namespaces(hs, token):
    print("-- user namespaces")
    st, r = hs.req("POST", f"{API}/register", {"type": "m.login.application_service"}, BRIDGE)
    check((st, r.get("errcode")) == (400, "M_MISSING_PARAM"), f"a service has to name the user that it registers ({st}, {r.get('errcode') or r.get('user_id')})")

    def register(name, who):
        st, r = hs.req("POST", f"{API}/register", {"type": "m.login.application_service", "username": name}, who)
        return st, r.get("errcode")

    def act(name, who):
        st, r = hs.req("GET", f"{API}/account/whoami?user_id={quote(user(name))}", None, who)
        return st, r.get("errcode")

    def login(name, who):
        st, r = hs.req("POST", f"{API}/login", {"type": "m.login.application_service", "identifier": {"type": "m.id.user", "user": name}}, who)
        return st, r.get("errcode") or r.get("user_id")

    for do, how, status in [(register, "register", 400), (act, "act as", 403), (login, "log in as", 403)]:
        name = f"bridged_to_{do.__name__}"
        got = do(name, LOGGER)
        check(got == (status, "M_EXCLUSIVE"), f"another service does not {how} a new user in an exclusive namespace {got}")
        got = register(name, BRIDGE)
        check(got == (200, None), f"which is still free for the service that has it {got}")
    got = act("bridgebot", LOGGER)
    check(got == (403, "M_EXCLUSIVE"), f"nor does it make the other's own user {got}")
    got = [act("bridgebot", BRIDGE), act("bridgebot", LOGGER), act("bridged_to_act", LOGGER), login("bridged_to_login", LOGGER)]
    check(got == [(200, None)] * 3 + [(200, user("bridged_to_login"))], f"once they are there it can act as those, being in its namespaces too {got}")
    # A name of a network can have capitals, and there the case may matter.
    assert register("bridged_nick", BRIDGE) == (200, None)
    names = "bridged_Nick", user("bridged_Nick"), "bridged_Nick", "bridged_nick", user("bridged_NICK")
    got = [login(name, BRIDGE) for name in names]
    expected = [(200, user(name)) for name in ("bridged_nick", "bridged_Nick", "bridged_Nick", "bridged_nick", "bridged_NICK")]
    check(got == expected, f"a service logs in as the user whose ID it gives, and not as one in another case {got}")
    got = [register("guest_of_both", LOGGER), register("logged_a", LOGGER), act("guest_of_both", BRIDGE), act("logged_a", BRIDGE)]
    check(got == [(200, None)] * 3 + [(403, "M_EXCLUSIVE")], f"a shared namespace is for both, and nobody's else for its own {got}")

    st, r = hs.req("POST", f"{API}/createRoom", {}, token)
    assert st == 200, r
    asked.clear()
    st, r = hs.req("POST", f"{API}/rooms/{quote(r['room_id'])}/invite", {"user_id": user("bridged_unknown")}, token)
    by = {service for service, _ in questions("users")}
    check(st == 404 and by == {"bridge"}, f"only the service that has a namespace to itself is asked for a user ({st}, {sorted(by)})")
    st, r = hs.req("POST", f"{API}/join/{quote(alias('bridged_unknown'))}", {}, token)
    by = {service for service, _ in questions("rooms")}
    check(st == 404 and by == {"bridge"}, f"and for an alias ({st}, {sorted(by)})")


def alias_namespaces(hs, token):
    print("-- alias namespaces")
    st, r = hs.req("POST", f"{API}/createRoom", {"preset": "public_chat"}, token)
    assert st == 200, r
    room = r["room_id"]

    def put(name, who):
        st, r = hs.req("PUT", f"{API}/directory/room/{quote(alias(name))}", {"room_id": room}, who)
        return st, r.get("errcode")

    def delete(name, who):
        st, r = hs.req("DELETE", f"{API}/directory/room/{quote(alias(name))}", None, who)
        return st, r.get("errcode")

    exclusive = (400, "M_EXCLUSIVE")
    done = (200, None)
    for who, by in [(token, "a member of the room"), (LOGGER, "another service")]:
        got = put("bridged_a", who)
        check(got == exclusive, f"{by} does not make an alias in an exclusive namespace {got}")
        st, r = hs.req("POST", f"{API}/createRoom", {"room_alias_name": "bridged_b"}, who)
        check((st, r.get("errcode")) == exclusive, f"nor a room with one ({st}, {r.get('errcode')})")
        delete("bridged_a", BRIDGE), delete("bridged_b", BRIDGE)
    got = put("bridged_a", BRIDGE)
    check(got == done, f"the service that has it does, and is not in the room {got}")
    st, r = hs.req("GET", f"{API}/directory/room/{quote(alias('bridged_a'))}")
    check(st == 200 and r.get("room_id") == room, f"it leads to the room ({st})")
    for who, by in [(token, "the owner of the room"), (LOGGER, "another service")]:
        got = delete("bridged_a", who)
        check(got == exclusive, f"{by} does not delete it {got}")
        put("bridged_a", BRIDGE)
    got = delete("bridged_a", BRIDGE)
    check(got == done, f"the service does {got}")
    st, r = hs.req("POST", f"{API}/createRoom?user_id={quote(user('bridged_maker'))}", {"room_alias_name": "bridged_c"}, BRIDGE)
    check(st == 200, f"the service makes a room with such an alias, as one of its users ({st}, {r.get('errcode')})")
    got = put("elsewhere", BRIDGE)
    check(got == exclusive, f"it makes none outside its namespaces {got}")
    st, r = hs.req("PUT", f"{API}/directory/room/{quote(alias('bridged_d'))}", {"room_id": f"!nowhere:{SERVER_NAME}"}, BRIDGE)
    check(st == 404, f"nor for a room that is not here ({st}, {r.get('errcode')})")

    got = put("shared_a", token)
    check(got == done, f"in a namespace that is not exclusive a user makes one too {got}")
    got = delete("shared_a", BRIDGE)
    check(got == done, f"and the service can delete it {got}")
    got = [put("ordinary", token), delete("ordinary", token)]
    check(got == [done, done], f"any other alias is as before {got}")


def questions_about_aliases(hs, token):
    print("-- aliases that are not there yet")
    st, r = hs.req("POST", f"{API}/createRoom", {"preset": "public_chat"}, BRIDGE)
    assert st == 200, r
    public = r["room_id"]
    st, r = hs.req("POST", f"{API}/createRoom", {"initial_state": [
        {"type": "m.room.join_rules", "state_key": "", "content": {"join_rule": "knock"}}]}, BRIDGE)
    assert st == 200, r
    closed = r["room_id"]

    def will_make(name, room):
        def make():
            st, r = hs.req("PUT", f"{API}/directory/room/{quote(alias(name))}", {"room_id": room}, BRIDGE)
            assert st == 200, r
        answers[alias(name)] = make
        return quote(alias(name))

    eve, e = hs.register("eve")
    for what, method, path, room in [
        ("join/", "POST", "/_matrix/client/v3/join/", public),
        ("knock/", "POST", "/_matrix/client/v3/knock/", closed),
        ("room_summary/", "GET", "/_matrix/client/v1/room_summary/", public),
        ("directory/room/", "GET", "/_matrix/client/v3/directory/room/", public),
    ]:
        name = f"bridged_for_{what.split('/')[0]}"
        target = will_make(name, room)
        asked.clear()
        st, r = hs.req(method, path + target, {} if method == "POST" else None, e)
        by = questions("rooms")
        check(st == 200 and r.get("room_id") == room and ("bridge", alias(name)) in by,
              f"{what}: the service is asked and makes the alias ({st}, {r.get('errcode')}, asked {[s for s, _ in by]})")
    asked.clear()
    st, r = hs.req("POST", f"{API}/join/{quote(alias('bridged_unknown'))}", {}, e)
    check(st == 404 and questions("rooms") != [], f"an alias that the service does not know is not found ({st})")
    st, r = hs.req("POST", f"{API}/join/{quote(alias('nobodys'))}", {}, e)
    check(st == 404 and questions("rooms") == [], f"nobody is asked for an alias outside every namespace ({st})")


def questions_about_users(hs, mock, token):
    print("-- users that have done nothing yet")
    st, r = hs.req("POST", f"{API}/createRoom", {}, token)
    assert st == 200, r
    room = r["room_id"]

    def will_make(name):
        def make():
            st, r = hs.req("POST", f"{API}/register", {"type": "m.login.application_service", "username": name}, BRIDGE)
            assert st == 200, r
        answers[user(name)] = make

    def invite(who):
        asked.clear()
        st, r = hs.req("POST", f"{API}/rooms/{quote(room)}/invite", {"user_id": who}, token)
        return st, r.get("errcode"), [name for _, name in questions("users")]

    got = invite(user("loggerbot"))
    check(got == (200, None, []), f"the user of a service itself can be invited, without a question {got}")
    st, r = hs.req("POST", f"{API}/join/{quote(room)}", {}, LOGGER)
    check(st == 200, f"and it joins ({st}, {r.get('errcode')})")
    will_make("bridged_ada")
    got = invite(user("bridged_ada"))
    check(got == (200, None, [user("bridged_ada")]), f"for a user in its namespace the service is asked {got}")
    got = invite(user("bridged_nobody"))
    check(got[0] == 404 and got[2] != [], f"one that it does not know is not found {got}")

    host, now = f"@host:{mock.name}", int(time.time() * 1000)

    def invite_from_afar(who):
        room = f"!{uuid.uuid4().hex}:{mock.name}"
        create_id, create = signed_event(mock.name, mock.key, "ed25519:k1", {
            "type": "m.room.create", "state_key": "", "sender": host, "room_id": room, "content": {"room_version": "11"},
            "origin_server_ts": now, "depth": 1, "auth_events": [], "prev_events": []})
        event_id, event = signed_event(mock.name, mock.key, "ed25519:k1", {
            "type": "m.room.member", "state_key": who, "sender": host, "room_id": room, "content": {"membership": "invite"},
            "origin_server_ts": now, "depth": 2, "auth_events": [create_id], "prev_events": [create_id]})
        asked.clear()
        st, r = mock.fed(hs.fed, "PUT", f"/_matrix/federation/v2/invite/{quote(room, safe='')}/{quote(event_id, safe='')}",
                         {"room_version": "11", "event": event, "invite_room_state": [create]})
        return st, r.get("errcode"), [name for _, name in questions("users")]

    will_make("bridged_bob")
    got = invite_from_afar(user("bridged_bob"))
    check(got == (200, None, [user("bridged_bob")]), f"another server's invitation has the service asked too {got}")
    invited = lambda: [e["sender"] for e in told() if e.get("state_key") == user("bridged_bob") and e["content"]["membership"] == "invite"]
    check(wait_for(invited, 10) and invited() == [host], f"which is told of the invitation {invited()}")
    got = invite_from_afar(user("bridgebot"))
    check(got == (200, None, []), f"and reaches its own user {got}")
    got = invite_from_afar(user("bridged_nobody"))
    check(got[0] != 200 and got[2] != [], f"but not a user that the service does not know {got}")
    will_make("bridged_cas")
    st, r = mock.fed(hs.fed, "GET", f"/_matrix/federation/v1/query/profile?user_id={quote(user('bridged_cas'))}")
    check(st == 200, f"another server that looks up a profile finds the user ({st}, {r.get('errcode')})")

    # Sixteen first requests at once: one of them makes the account.
    for n in range(3):
        first = f"{API}/account/whoami?user_id={quote(user(f'bridged_first_{n}'))}"
        with ThreadPoolExecutor(16) as pool:
            got = sorted({st for st, _ in pool.map(lambda _: hs.req("GET", first, None, BRIDGE), range(16))})
        check(got == [200], f"a new user can be acted as by sixteen requests at once {got}")


def directories(hs, mock, token, admin):
    print("-- room directories of a service")
    st, r = hs.req("GET", f"{API}/thirdparty/protocols", None, token)
    instances = r.get("irc", {}).get("instances", [])
    instance = instances[0].get("instance_id") if instances else None
    check(st == 200 and instance and "instance_id" not in instances[1], f"a network has a name on this server ({instance})")
    instance = instance or "bridge|a-network"
    other = instance.replace("a-network", "another")

    def create(name, **more):
        st, r = hs.req("POST", f"{API}/createRoom", {"preset": "public_chat", "name": name, **more}, token)
        assert st == 200, r
        return r["room_id"]

    channel, garden, square = create("Channel"), create("Garden channel"), create("Square", visibility="public")
    ours = {channel, garden, square}

    def listed(ask=hs.req, path=f"{API}/publicRooms", token=(token,), **body):
        st, r = ask("POST", path, {"limit": 500, **body}, *token)
        assert st == 200, r
        rooms = [room["room_id"] for room in r["chunk"] if room["room_id"] in ours]
        assert len(rooms) == len(set(rooms)), rooms
        return set(rooms)

    def list_room(room, visibility="public", who=BRIDGE, network="a-network"):
        st, r = hs.req("PUT", f"{API}/directory/list/appservice/{network}/{quote(room)}", {"visibility": visibility}, who)
        return st, r.get("errcode")

    got = [list_room(channel), list_room(garden), list_room(garden, network="another"), list_room(square)]
    check(got == [(200, None)] * 4, f"a service lists rooms that it is not in {got}")
    got = list_room(channel, who=token)
    check(got == (403, "M_FORBIDDEN"), f"a user does not {got}")
    got = list_room(f"!nowhere:{SERVER_NAME}")
    check(got[0] == 404, f"nor does a service list a room that is not here {got}")

    check(listed() == {square}, "they are not in the server's own directory")
    check(listed(third_party_instance_id=instance) == ours, "they are in that of the network")
    check(listed(third_party_instance_id=other) == {garden}, "which is not that of another network")
    check(listed(third_party_instance_id="no|such") == set(), "a network that does not exist has none")
    check(listed(include_all_networks=True) == ours, "all of them are in all networks together, each once")
    term = {"generic_search_term": "chan"}
    check(listed(third_party_instance_id=instance, filter=term) == {channel, garden}, "a search looks at them")
    check(listed(include_all_networks=True, filter={"generic_search_term": "GARDEN"}) == {garden}, "in all networks too")
    check(listed(filter=term) == set(), "and the server's own directory still has none of them")

    seen, since = [], {}
    for _ in range(9):
        st, r = hs.req("POST", f"{API}/publicRooms", {"limit": 1, "third_party_instance_id": instance, **since}, token)
        assert st == 200, r
        seen += [room["room_id"] for room in r["chunk"]]
        if "next_batch" not in r:
            break
        since = {"since": r["next_batch"]}
    check(sorted(seen) == sorted(ours) and r["total_room_count_estimate"] == 3, f"in pages of one each comes once ({len(seen)})")

    afar = {"ask": lambda method, path, body: mock.fed(hs.fed, method, path, body), "path": "/_matrix/federation/v1/publicRooms", "token": ()}
    check(listed(**afar, third_party_instance_id=instance) == ours, "another server can ask for them")
    check(listed(**afar) == {square}, "and does not get them unasked")

    got = list_room(garden, "private")
    check(got == (200, None) and listed(third_party_instance_id=instance) == {channel, square}, f"a room can be taken out {got}")
    check(listed(third_party_instance_id=other) == {garden}, "and stays in the other directory")
    st, r = hs.req("DELETE", f"{API}/directory/list/appservice/a-network/{quote(square)}", None, BRIDGE)
    check(st == 200 and listed(third_party_instance_id=instance) == {channel}, f"DELETE does the same ({st})")
    check(listed() == {square}, "a room that is in the server's own directory stays there")
    st, r = hs.req("DELETE", f"/_synapse/admin/v1/rooms/{quote(garden)}", {"purge": False}, admin)
    check(st == 200 and listed(include_all_networks=True) == {channel, square}, f"a room that an administrator closed is gone from it ({st})")


def older_paths(hs, token):
    print("-- a service that knows only the older paths")
    st, r = hs.req("POST", f"{API}/createRoom", {"preset": "public_chat"}, token)
    assert st == 200, r
    room = r["room_id"]

    def register():
        st, r = hs.req("POST", f"{API}/register", {"type": "m.login.application_service", "username": "veteran_ada"}, VETERAN)
        assert st == 200, r

    def make_alias():
        st, r = hs.req("PUT", f"{API}/directory/room/{quote(alias('veteran_room'))}", {"room_id": room}, VETERAN)
        assert st == 200, r

    answers[user("veteran_ada")] = register
    answers[alias("veteran_room")] = make_alias
    st, r = hs.req("POST", f"{API}/rooms/{quote(room)}/invite", {"user_id": user("veteran_ada")}, token)
    check(st == 200, f"it is asked for a user ({st}, {r.get('errcode')})")
    st, r = hs.req("GET", f"{API}/directory/room/{quote(alias('veteran_room'))}")
    check(st == 200 and r.get("room_id") == room, f"and for an alias ({st}, {r.get('errcode')})")
    st, r = hs.req("GET", f"{API}/directory/room/{quote(alias('veteran_unknown'))}")
    check(st == 502 and r.get("errcode") == "M_BAD_STATUS", f"an error is not the same as no such alias ({st}, {r.get('errcode')})")
    st, r = hs.req("GET", f"{API}/thirdparty/protocol/icq", None, token)
    check(st == 200 and "user_fields" in r, f"for its protocol ({st}, {r.get('errcode')})")
    st, r = hs.req("GET", f"{API}/thirdparty/user/icq?nickname=ada", None, token)
    last = asked[-1] if asked else None
    check(st == 200 and last == ("veteran", "thirdparty/user/icq", [("nickname", "ada")]), f"and with a lookup ({st}, {last})")
    st, r = hs.req("PUT", f"{API}/rooms/{quote(room)}/send/m.room.message/{uuid.uuid4().hex}", {"msgtype": "m.text", "body": "hello"}, token)
    assert st == 200, r

    def has(event_id):
        return [path for service, path, events in delivered if service == "veteran" and event_id in [e.get("event_id") for e in events]]

    deadline = time.time() + 20
    while time.time() < deadline and not has(r["event_id"]):
        time.sleep(0.1)
    got = has(r["event_id"])
    check(len(got) == 1 and got[0].startswith("transactions/"), f"it gets the events, once ({got})")


def next_to_a_broken_one(hs, token):
    print("-- a service that fails next to one that answers")
    st, r = hs.req("POST", f"{API}/createRoom", {"preset": "public_chat"}, token)
    assert st == 200, r
    room = r["room_id"]

    def register():
        st, r = hs.req("POST", f"{API}/register", {"type": "m.login.application_service", "username": "logged_ada"}, LOGGER)
        assert st == 200, r

    def make_alias():
        st, r = hs.req("PUT", f"{API}/directory/room/{quote(alias('logged_room'))}", {"room_id": room}, LOGGER)
        assert st == 200, r

    answers[user("logged_ada")] = register
    answers[alias("logged_room")] = make_alias
    st, r = hs.req("POST", f"{API}/rooms/{quote(room)}/invite", {"user_id": user("logged_ada")}, token)
    check(st == 200, f"a user of the other one can be invited ({st}, {r.get('errcode')})")
    st, r = hs.req("GET", f"{API}/directory/room/{quote(alias('logged_room'))}")
    check(st == 200 and r.get("room_id") == room, f"and an alias of it leads to the room ({st}, {r.get('errcode')})")
    st, r = hs.req("GET", f"{API}/directory/room/{quote(alias('logged_unknown'))}")
    check(st == 404, f"an alias that the other one does not know is not found ({st}, {r.get('errcode')})")
    st, r = hs.req("POST", f"{API}/rooms/{quote(room)}/invite", {"user_id": user("logged_unknown")}, token)
    check(st == 404, f"nor is such a user ({st}, {r.get('errcode')})")


def a_slow_answer(hs, token, admin):
    print("-- a service that takes its time to answer")
    st, r = hs.req("POST", f"{API}/createRoom", {}, token)
    assert st == 200, r
    room = quote(r["room_id"])
    for n, (what, path, who) in enumerate([("an invitation", f"{API}/rooms/{room}/invite", token),
                                           ("naming a room admin", f"/_synapse/admin/v1/rooms/{room}/make_room_admin", admin)]):
        name, go_on = f"bridged_slow_{n}", threading.Event()

        def make():
            go_on.wait(8)
            st, r = hs.req("POST", f"{API}/register", {"type": "m.login.application_service", "username": name}, BRIDGE)
            assert st == 200, r

        answers[user(name)] = make
        asked.clear()
        with ThreadPoolExecutor(1) as pool:
            waiting = pool.submit(hs.req, "POST", path, {"user_id": user(name)}, who)
            assert wait_for(lambda: asked, 5), "the service is not asked"
            started = time.time()
            hs.message(token, r["room_id"], "meanwhile")
            took = time.time() - started
            go_on.set()
            st, answer = waiting.result()
        check(took < 4, f"{what}: the room does not wait for it ({took:.1f} s)")
        check(st == 200, f"which succeeds when it has answered ({st}, {answer.get('errcode')})")
    rooms = lambda: len(hs.req("GET", f"{API}/joined_rooms", None, token)[1]["joined_rooms"])
    before = rooms()
    st, r = hs.req("POST", f"{API}/createRoom", {"invite": [user("bridged_nobody")]}, token)
    check(st == 404 and rooms() == before, f"no room is made for someone who does not exist ({st}, {rooms() - before} rooms)")


def room_with(hs, token, name, version="11"):
    """A public room with a new user of the bridge in it, once the bridge has heard of that."""
    st, r = hs.req("POST", f"{API}/createRoom", {"preset": "public_chat", "room_version": version}, token)
    assert st == 200, r
    room = r["room_id"]
    st, r = hs.req("POST", f"{API}/join/{quote(room)}?user_id={quote(user(name))}", {}, BRIDGE)
    assert st == 200, r
    assert wait_for(lambda: told(room=room), 10), "the bridge does not hear of its user's join"
    return room


def say(hs, token, room, text):
    st, r = hs.req("PUT", f"{API}/rooms/{quote(room)}/send/m.room.message/{uuid.uuid4().hex}", {"msgtype": "m.text", "body": text}, token)
    assert st == 200, r
    return r["event_id"]


def lost_answers(hs, token):
    print("-- a transaction whose answer is lost")
    room = room_with(hs, token, "bridged_reader")
    lost.clear()
    losing.add("bridge")
    texts = [say(hs, token, room, "first")]
    assert wait_for(lambda: lost, 10), "the bridge gets nothing"
    txn = lost[0][1]
    texts.append(say(hs, token, room, "second"))
    # Each time the service is tried at two paths.
    check(wait_for(lambda: len(lost) >= 6, 20), f"it is tried again ({len(lost)} requests)")
    same = [("bridge", txn, texts[:1])]
    check(all([got] == same for got in lost), f"with the same ID and the same event, not with what was said meanwhile {lost}")
    hs.stop()
    lost.clear()
    hs.start()
    texts.append(say(hs, token, room, "third"))
    check(wait_for(lambda: len(lost) >= 4, 20) and all([got] == same for got in lost), f"also by a server that was started again {lost}")
    before = len(delivered)
    losing.clear()
    check(wait_for(lambda: len(told(room=room)) >= 4, 20), "it arrives in the end")
    got = [(path.rpartition("/")[2], [e["event_id"] for e in events]) for service, path, events in delivered[before:] if service == "bridge"]
    check(got[:1] == [(txn, texts[:1])] and [e for _, events in got for e in events] == texts and len({i for i, _ in got}) == len(got),
          f"and what was said meanwhile after it, once and with IDs of its own {got}")


def last_leaves(hs, mock, token):
    print("-- the end of a room for a service")
    ends = [("left", "leave", BRIDGE), ("was kicked", "kick", token), ("was banned", "ban", token)]
    rooms = [room_with(hs, token, f"bridged_{path}") for _, path, _ in ends]
    other = room_with(hs, token, "bridged_stays")
    lost.clear()
    losing.add("bridge")
    say(hs, token, other, "this one is on its way")
    assert wait_for(lambda: lost, 10), "the bridge gets nothing"
    wanted = []
    for room, (_, path, who) in zip(rooms, ends):
        member = user(f"bridged_{path}")
        texts = [say(hs, token, room, "one"), say(hs, token, room, "two")]
        if path == "leave":
            st, r = hs.req("POST", f"{API}/rooms/{quote(room)}/leave?user_id={quote(member)}", {}, who)
        else:
            st, r = hs.req("POST", f"{API}/rooms/{quote(room)}/{path}", {"user_id": member}, who)
        assert st == 200, r
        say(hs, token, room, "among ourselves")
        wanted.append((texts, member))
    last = say(hs, token, other, "last")
    losing.clear()
    assert wait_for(lambda: last in [e["event_id"] for e in told()], 30), "the bridge gets nothing any more"
    for room, (texts, member), (what, path, _) in zip(rooms, wanted, ends):
        got = [e.get("content", {}).get("body") or e["content"].get("membership") for e in told(room=room)]
        end = "ban" if path == "ban" else "leave"
        check(got == ["join", "one", "two", end], f"its only user {what}: it gets what was said before, that event, and nothing after it {got}")

    # Someone closes the room on another server before this one has the join. State resolution then
    # has it that the user is not in the room, and there is no event of the room that says so.
    st, r = hs.req("POST", f"{API}/createRoom", {"preset": "public_chat", "room_version": "11"}, token)
    assert st == 200, r
    room = r["room_id"]
    here = f"{API}/rooms/{quote(room)}"
    bob = mock.join(hs.fed, room, "bob")
    levels = hs.req("GET", f"{here}/state/m.room.power_levels", None, token)[1]
    levels["users"][bob] = 90
    st, r = hs.req("PUT", f"{here}/state/m.room.power_levels", levels, token)
    assert st == 200, r
    before = say(hs, token, room, "before")
    state = {(e["type"], e["state_key"]): e["event_id"] for e in hs.req("GET", f"{here}/state", None, token)[1]}
    member = user("bridged_put_out")
    st, r = hs.req("POST", f"{API}/join/{quote(room)}?user_id={quote(member)}", {}, BRIDGE)
    assert st == 200, r
    now = int(time.time() * 1000) + 1000
    closed, event = signed_event(mock.name, mock.key, "ed25519:k1", {
        "type": "m.room.join_rules", "state_key": "", "room_id": room, "sender": bob, "content": {"join_rule": "invite"},
        "auth_events": [state[k] for k in (("m.room.create", ""), ("m.room.power_levels", ""), ("m.room.member", bob))],
        "prev_events": [before], "depth": 50, "origin_server_ts": now})
    st, r = mock.fed(hs.fed, "PUT", f"/_matrix/federation/v1/send/{uuid.uuid4().hex}",
                     {"origin": mock.name, "origin_server_ts": now, "pdus": [event], "edus": []})
    assert st == 200 and r["pdus"][closed] == {}, (st, r)
    own = lambda: [e["content"]["membership"] for e in told(room=room) if e.get("state_key") == member]
    wait_for(lambda: own()[-1:] == ["leave"], 10)
    check(own() == ["join", "leave"], f"its user is put out of the room by state resolution: it hears of that too {own()}")


def users_of_other_servers(hs, mock, token):
    print("-- a user of another server with a name in the namespace")
    st, r = hs.req("POST", f"{API}/createRoom", {"preset": "public_chat", "room_version": "11"}, token)
    assert st == 200, r
    room = r["room_id"]
    far = mock.join(hs.fed, room, "bridged_far")
    said = [say(hs, token, room, "nobody of the bridge is here")]
    other = room_with(hs, token, "bridged_near")
    last = say(hs, token, other, "last")
    assert wait_for(lambda: last in [e["event_id"] for e in told()], 10), "the bridge gets nothing"
    check(told(room=room) == [], f"it is not one of the service's, which hears nothing of the room ({len(told(room=room))} events)")
    st, r = hs.req("POST", f"{API}/join/{quote(room)}?user_id={quote(user('bridged_near'))}", {}, BRIDGE)
    assert st == 200, r
    said.append(say(hs, token, room, "now there is"))
    st, r = hs.req("POST", f"{API}/rooms/{quote(room)}/kick", {"user_id": far}, token)
    assert st == 200, r
    kicked = lambda: [e for e in told(room=room) if e.get("state_key") == far]
    check(wait_for(kicked, 10) and [e["event_id"] for e in told(room=room)][1:-1] == said[1:],
          f"until one of its own is there: then all that happens in it ({len(told(room=room))} events)")


def deactivation(hs, token):
    print("-- deactivating users")

    def deactivate(who, as_token=BRIDGE):
        st, r = hs.req("POST", f"{API}/account/deactivate" + (f"?user_id={quote(who)}" if who else ""), {}, as_token)
        return st, "flows" in r

    def acts(who):
        st, r = hs.req("GET", f"{API}/account/whoami?user_id={quote(who)}", None, BRIDGE)
        return r.get("errcode") or st

    made = user("bridged_gone")
    st, r = hs.req("POST", f"{API}/register", {"type": "m.login.application_service", "username": "bridged_gone"}, BRIDGE)
    assert st == 200, r
    own = r["access_token"]
    got = deactivate(None, own)
    check(got == (401, True), f"with its own token the user is asked for a password {got}")
    got = deactivate(made)
    check(got == (200, False) and acts(made) == "M_USER_DEACTIVATED", f"the service deactivates a user that it made {got}")
    st, r = hs.req("GET", f"{API}/account/whoami", None, own)
    check(st == 401, f"which is signed out ({st})")
    human, _ = hs.register("guest_of_bridge")
    got = deactivate(human)
    check(got == (401, True) and acts(human) == 200, f"a person in a namespace that is not exclusive stays {got}")
    got = deactivate(None)
    st, r = hs.req("GET", f"{API}/profile/{quote(user('bridgebot'))}", None, token)
    check(got == (401, True) and st == 200, f"and so does the service's own user {got}")


def run(hs, peers):
    alice, token = hs.register("alice")
    st, r = hs.req("GET", "/_synapse/admin/v1/register")
    mac = hmac.new(SHARED_SECRET.encode(), "\0".join([r["nonce"], "root", "pwpwpwpw", "admin"]).encode(), hashlib.sha1).hexdigest()
    st, r = hs.req("POST", "/_synapse/admin/v1/register", {"nonce": r["nonce"], "username": "root", "password": "pwpwpwpw", "admin": True, "mac": mac})
    assert st == 200, r
    user_namespaces(hs, token)
    lookups(hs, token)
    alias_namespaces(hs, token)
    questions_about_aliases(hs, token)
    questions_about_users(hs, peers["mock"], token)
    directories(hs, peers["mock"], token, r["access_token"])
    older_paths(hs, token)
    next_to_a_broken_one(hs, token)
    a_slow_answer(hs, token, r["access_token"])
    lost_answers(hs, token)
    last_leaves(hs, peers["mock"], token)
    users_of_other_servers(hs, peers["mock"], token)
    deactivation(hs, token)


if __name__ == "__main__":
    run_lab(["mock"], run, federation_extra=f'allowed_internal_ranges = ["127.0.0.0/8"]\n[appservices]\nregistration_dir = "{REG_DIR}"\n')
