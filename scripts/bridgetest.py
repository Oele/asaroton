#!/usr/bin/env python3
"""What a bridge is told, and from when on.

A bridge is an application service with many users of its own. Two listen next to the server:
"bridge", with users of its own, and "archive", with an interest in every room, which is only
registered later on. Checked:

- A service that is new here hears what happens from then on, not what was there before
  (tracker #595).

Needs what scripts/fedlab.py needs. Takes about ten seconds.

Usage: scripts/bridgetest.py [--keep]
"""
import atexit, json, os, shutil, sys, tempfile, threading, time
from http.server import BaseHTTPRequestHandler
from urllib.parse import quote

from fedlab import SERVER_NAME, check, lab_http_server, run_lab, wait_for

API = "/_matrix/client/v3"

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


def user(name):
    return f"@{name}:{SERVER_NAME}"


def token_of(name):
    return f"as-token-of-the-{name}"


def told(service):
    """The texts that a service was told of, in order."""
    return [e["content"]["body"] for name, txn in list(delivered) if name == service
            for e in txn["events"] if e["type"] == "m.room.message"]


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


def run(hs, peers):
    alice, token = hs.register("alice")
    new_here(hs, token)


if __name__ == "__main__":
    run_lab(["mock"], run, federation_extra=f'allowed_internal_ranges = ["127.0.0.0/8"]\n[appservices]\nregistration_dir = "{REG_DIR}"\n')
