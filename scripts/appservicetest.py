#!/usr/bin/env python3
"""What an application service is asked for, and what its namespaces give it.

Two of them listen next to the server. "bridge" has exclusive user and alias namespaces and one
of aliases that it shares; "logger" follows every alias without having any to itself. Checked:

- A third-party lookup passes on the fields of the client's query and nothing that was meant for
  this server: not the access token, nor whom an application service acts as (tracker #474).
- An alias in an exclusive namespace is made and deleted by the service that has it, and by
  nobody else: 400 M_EXCLUSIVE for a user and for another service, with `PUT /directory/room` and
  with `room_alias_name`. The service need not be in the room. It makes no aliases outside its
  namespaces (tracker #475).
- Who joins, knocks on or looks at a room by an alias that is not there yet has the service that
  it belongs to asked for it (tracker #477).

Needs what scripts/fedlab.py needs. Takes a few seconds.

Usage: scripts/appservicetest.py [--keep]
"""
import atexit, json, os, shutil, sys, tempfile, threading
from http.server import BaseHTTPRequestHandler
from urllib.parse import parse_qsl, quote, unquote, urlsplit

from fedlab import SERVER_NAME, check, lab_http_server, run_lab

API = "/_matrix/client/v3"
BRIDGE, LOGGER = "as-token-of-the-bridge", "as-token-of-the-logger"

asked = []      # (service, path, query) of every request but the transactions
answers = {}    # what a service does when it is asked for a user or an alias


class Services(BaseHTTPRequestHandler):
    """Both application services: the first part of the path says which."""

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
        self.rfile.read(int(self.headers.get("Content-Length") or 0))
        self.reply(200, {})

    def do_GET(self):
        url = urlsplit(self.path)
        _, service, path = url.path.split("/", 2)
        path = unquote(path).removeprefix("_matrix/app/v1/")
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
    "logger": {"aliases": [{"exclusive": False, "regex": "#(bridged|shared|logged)_.*"}]},
}
for name, namespaces in NAMESPACES.items():
    with open(os.path.join(REG_DIR, f"{name}.yaml"), "w") as f:
        json.dump({"id": name, "url": f"http://127.0.0.1:{listener.server_port}/{name}", "as_token": f"as-token-of-the-{name}",
                   "hs_token": f"hs-token-of-the-{name}", "sender_localpart": f"{name}bot", "namespaces": namespaces,
                   "protocols": ["irc"] if name == "bridge" else []}, f)


def questions(kind):
    """What the services were asked since the last look: [(service, name or query)]."""
    found = [(service, path.partition("/")[2]) for service, path, _ in asked if path.partition("/")[0] == kind]
    asked.clear()
    return found


def user(name):
    return f"@{name}:{SERVER_NAME}"


def alias(name):
    return f"#{name}:{SERVER_NAME}"


def lookups(hs, token):
    print("-- third-party lookups")
    as_bridged = f"user_id={quote(user('bridged_asker'))}&device_id=PHONE"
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


def run(hs, peers):
    alice, token = hs.register("alice")
    lookups(hs, token)
    alias_namespaces(hs, token)
    questions_about_aliases(hs, token)


if __name__ == "__main__":
    run_lab(["mock"], run, federation_extra=f'allowed_internal_ranges = ["127.0.0.0/8"]\n[appservices]\nregistration_dir = "{REG_DIR}"\n')
