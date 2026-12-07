#!/usr/bin/env python3
"""Exercise delegated and standalone cross-signing grants with synthetic local accounts."""
import argparse
import json
import secrets
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, quote

from nacl.signing import SigningKey

from devicelisttest import cross_signing_key
from fedlab import Homeserver
from roomadminfedtest import admin, ok
from storage_upgrade_backends import storage_fixture

UPLOAD = "/_matrix/client/v3/keys/device_signing/upload"
LEGACY_GRANT = "/_synapse/mas/allow_cross_signing_reset"


def grant_url(user):
    return f"/_synapse/admin/v1/users/{quote(user, safe='')}/_allow_cross_signing_replacement_without_uia"


def master(user):
    value, _ = cross_signing_key(user, "master", SigningKey.generate())
    return {"master_key": value}


class Introspection(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        if self.path != "/oauth2/introspect" or self.headers.get("Authorization") != "Bearer " + self.server.credential:
            self.send_error(403)
            return
        fields = parse_qs(self.rfile.read(int(self.headers["Content-Length"])).decode())
        username = self.server.tokens.get(fields["token"][0])
        result = {"active": False}
        if username:
            scope = "urn:matrix:client:api:*"
            if username == "operator":
                scope += " urn:synapse:admin:*"
            result = {"active": True, "username": username, "scope": scope, "expires_in": 900}
        data = json.dumps(result).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


def exercise(server, provider, binary):
    server.start(binary=binary)
    alice, first_access = server.register("alice")
    bob, bob_access = server.register("bob")
    newcomer, _ = server.register("newcomer")
    _, operator_access = admin(server)
    initial = master(alice)
    ok(server, "POST", UPLOAD, initial, first_access)
    ok(server, "POST", UPLOAD, master(bob), bob_access)
    for token in (None, first_access, operator_access, provider.credential):
        assert server.req("POST", grant_url(alice), {}, token)[0] == 404
    changed = master(alice)
    status, challenge = server.req("POST", UPLOAD, changed, first_access)
    assert status == 401 and {"stages": ["m.login.password"]} in challenge["flows"]
    credentials = {"type": "m.login.password", "session": challenge["session"],
                   "identifier": {"type": "m.id.user", "user": alice}, "password": "pwpwpwpw"}
    ok(server, "POST", UPLOAD, {**changed, "auth": credentials}, first_access)

    server.stop()
    server.extra_config = (f'[mas]\nenabled = true\nendpoint = "http://127.0.0.1:{provider.server_port}"\n'
                           f'secret = "{provider.credential}"\n')
    server.start(binary=binary)
    tokens = {name: secrets.token_urlsafe() for name in ("alice", "bob", "operator")}
    provider.tokens = {token: name for name, token in tokens.items()}
    for name in tokens:
        assert ok(server, "GET", "/_matrix/client/v3/account/whoami", token=tokens[name])["user_id"] == f"@{name}:{server.name}"
    for token in (None, tokens["alice"], tokens["operator"]):
        assert server.req("POST", grant_url(alice), {}, token)[0] == 403
    for target, code in ((newcomer, 404), (f"@absent:{server.name}", 404), ("@alice:remote.test", 400)):
        assert server.req("POST", grant_url(target), {}, provider.credential)[0] == code
    replacement = master(alice)
    assert server.req("POST", UPLOAD, replacement, tokens["alice"])[0] == 403
    before = time.time_ns() // 1_000_000
    result = ok(server, "POST", grant_url(alice), {}, provider.credential)
    after = time.time_ns() // 1_000_000
    assert before + 600_000 <= result["updatable_without_uia_before_ms"] <= after + 600_000
    assert server.req("POST", UPLOAD, master(bob), tokens["bob"])[0] == 403
    ok(server, "POST", UPLOAD, changed, tokens["alice"])
    # Both requests are valid new keys for Alice. Only the first can consume her grant.
    with ThreadPoolExecutor(max_workers=2) as pool:
        statuses = list(pool.map(lambda key: server.req("POST", UPLOAD, key, tokens["alice"])[0],
                                 [replacement, master(alice)]))
    assert sorted(statuses) == [200, 403], statuses
    assert server.req("POST", UPLOAD, master(alice), tokens["alice"])[0] == 403
    ok(server, "POST", LEGACY_GRANT, {"localpart": "bob"}, provider.credential)
    ok(server, "POST", UPLOAD, master(bob), tokens["bob"])
    assert server.req("POST", UPLOAD, master(bob), tokens["bob"])[0] == 403
    ok(server, "POST", grant_url(alice), {}, provider.credential)
    server.stop()
    server.start(binary=binary)
    assert server.req("POST", UPLOAD, master(alice), tokens["alice"])[0] == 403
    audit = server.log_lines("cross-signing reset approved")
    assert any("ExternalMas" in line and alice in line for line in audit)
    assert all(provider.credential not in line for line in audit)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("backend", choices=["postgres", "sqlite", "mysql"])
    parser.add_argument("binary", type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="asaroton-master-grant-") as directory:
        work = Path(directory)
        with storage_fixture(args.backend, work) as db, ThreadingHTTPServer(("127.0.0.1", 0), Introspection) as provider:
            provider.credential = secrets.token_urlsafe()
            provider.tokens = {}
            thread = threading.Thread(target=provider.serve_forever)
            thread.start()
            server = Homeserver(directory, [], server_name="reset.test", federation_extra="disabled = true")
            server.storage_url = db.source_url
            try:
                exercise(server, provider, args.binary.resolve())
            finally:
                server.stop()
                provider.shutdown()
                thread.join()
    print(f"{args.backend}: classic password UIA, MAS-only approvals, account scope, single use, audit and restart passed")


if __name__ == "__main__":
    main()
