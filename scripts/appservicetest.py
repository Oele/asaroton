#!/usr/bin/env python3
"""What an application service gets of a third-party lookup.

Two of them listen next to the server. "bridge" has exclusive user and alias namespaces and one
of aliases that it shares; "logger" follows every alias without having any to itself. Checked:

- A third-party lookup passes on the fields of the client's query and nothing that was meant for
  this server: not the access token, nor whom an application service acts as (tracker #474).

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


def run(hs, peers):
    alice, token = hs.register("alice")
    lookups(hs, token)


if __name__ == "__main__":
    run_lab(["mock"], run, federation_extra=f'allowed_internal_ranges = ["127.0.0.0/8"]\n[appservices]\nregistration_dir = "{REG_DIR}"\n')
