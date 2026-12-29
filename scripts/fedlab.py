#!/usr/bin/env python3
"""A small federation lab for end-to-end tests: a throwaway Asaroton with its own database,
and mock homeservers it federates with over plain HTTP (`run_lab`); or two throwaway asarotons
that federate with each other (`run_pair`); or just a throwaway server for a script written
against a running one (`serve_url`).

Used by scripts/fedsendertest.py and scripts/remotemediatest.py. Needs target/debug/asaroton
(cargo build), the development database role (DATABASE_URL as in scripts/check.sh) and PyNaCl.
"""
import atexit, base64, collections, errno, hashlib, json, os, random, re, shutil, socket, ssl, subprocess, sys, tempfile
import threading, time, urllib.error, urllib.parse, urllib.request, uuid
from contextlib import ExitStack, contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from nacl.signing import SigningKey, VerifyKey

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BINARY = os.environ.get("ASAROTON_BIN") or os.path.join(REPO, "target", "debug", "asaroton")
ADMIN_DB = os.environ.get("DATABASE_URL", "postgres://asaroton:asaroton@localhost/asaroton")
DATABASE = f"asaroton_fedlab_{os.getpid()}"
# A lab database is thrown away, so a commit in it need not wait until the disk has it. On a busy
# disk that took seconds, which failed the scripts that measure how long something takes, and held
# up whatever else uses the same PostgreSQL.
PGOPTIONS = f"{os.environ.get('PGOPTIONS', '')} -c synchronous_commit=off".strip()
SERVER_NAME = "sender.test"
KEEP = "--keep" in sys.argv

# The storage of every lab server a script starts: ASAROTON_LAB_BACKEND=postgres (the default: a
# database per server, made with psql as DATABASE_URL's role), sqlite (a file in the server's
# work directory) or mysql (a database per server in a private MySQL 8.4 container, see
# scripts/mysql_lab.py: the one that ASAROTON_LAB_MYSQL_CONTAINER and ASAROTON_LAB_MYSQL_SOCKET
# name, or else one this process starts). SQLite and MySQL need a binary built with the
# sqlite and mysql features.
BACKENDS = ("postgres", "sqlite", "mysql")
BACKEND = os.environ.get("ASAROTON_LAB_BACKEND") or "postgres"
if BACKEND not in BACKENDS:
    raise SystemExit(f"ASAROTON_LAB_BACKEND={BACKEND!r}: expected one of {', '.join(BACKENDS)}")
# The exit status of a script that cannot run on this backend (automake's "skipped"). Not 0: a
# runner that does not know it counts the script as failed rather than passed.
SKIPPED = 77

# What a server built for tests says when a check of its own does not hold. It goes on all the same,
# so nothing else has to show it.
OWN_CHECK_FAILED = ("what was known of the room's state does not hold",)

failures = []


def check(ok, what):
    print(("ok   " if ok else "FAIL ") + what)
    if not ok:
        failures.append(what)


def postgres_only(reason):
    """For a script that needs PostgreSQL itself (its triggers, locks or catalogs): on another
    backend, say so and exit with SKIPPED before starting anything."""
    if BACKEND != "postgres":
        print(f"SKIP postgres-only on {BACKEND}: {reason}")
        sys.exit(SKIPPED)


def on_postgres(what):
    """Whether a check that needs PostgreSQL itself can run. On another backend the script
    goes on without it, and says which check it left out (a runner can count these lines)."""
    if BACKEND == "postgres":
        return True
    print(f"skip (postgres-only on {BACKEND}): {what}")
    return False


def canonical(obj):
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()


def b64(raw, urlsafe=False):
    enc = base64.urlsafe_b64encode if urlsafe else base64.b64encode
    return enc(raw).decode().rstrip("=")


def unb64(text):
    return base64.b64decode(text + "=" * (-len(text) % 4))


# Lab ports stay out of the range where Docker publishes Complement's containers: the check runs
# and the nightly run the lab and Complement side by side, and a lab server on a port Docker then
# chose made Docker's bind of that port fail, which broke every later test of that Complement
# deployment (2026-12-03/04, "RootlessKit PortManager.AddPort(): listen tcp4 0.0.0.0:34750: bind:
# address already in use"). Docker published from the kernel's ephemeral range (32768 and up)
# until 2026-12-18; since then it publishes from 20000-29999 (the agents' dockerd sets that range
# in its namespace, tracker #333), so the lab takes 10000-19999.
LAB_PORTS = range(10000, 20000)
_assigned_ports = set()


def free_port():
    """Choose a free port once per process, coordinating parallel labs on Linux."""
    for _ in range(500):
        port = random.randrange(LAB_PORTS.start, LAB_PORTS.stop)
        with ExitStack() as reservation:
            if sys.platform == "linux":
                # Claim the number before even probing TCP. Another lab may be starting
                # or restarting its server right now. An abstract Unix socket keeps TCP
                # available to that server and disappears even if the lab is killed.
                claim = reservation.enter_context(socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM))
                try:
                    claim.bind(f"\0asaroton-fedlab-{port}")
                except OSError as exc:
                    if exc.errno == errno.EADDRINUSE:
                        continue
                    raise
            with socket.socket() as s:
                try:
                    s.bind(("127.0.0.1", port))
                except OSError:
                    continue
                # Record the choice while bound for concurrent callers on other platforms.
                if port in _assigned_ports:
                    continue
                _assigned_ports.add(port)
            if sys.platform == "linux":
                atexit.register(reservation.pop_all().close)
            return port
    raise SystemExit(f"no free port in {LAB_PORTS.start}-{LAB_PORTS.stop - 1}")


def on_lab_port(make):
    """`make(port)`, on a port in LAB_PORTS: another one when that one was taken meanwhile."""
    for _ in range(50):
        port = free_port()
        try:
            return make(port)
        except OSError:
            continue
    raise SystemExit("could not listen on a lab port")


def lab_http_server(handler, address="127.0.0.1"):
    """Bind a mock HTTP server on the requested loopback address in the lab port range."""
    return on_lab_port(lambda port: ThreadingHTTPServer((address, port), handler))


# For a lab server whose client listener has TLS: its certificate is the test's own (self-signed,
# or from a test CA), so the lab's own requests do not check it. Tests check it themselves.
UNCHECKED_TLS = ssl.create_default_context()
UNCHECKED_TLS.check_hostname = False
UNCHECKED_TLS.verify_mode = ssl.CERT_NONE


def wait_for(cond, timeout, step=0.05):
    end = time.time() + timeout
    while time.time() < end:
        if cond():
            return True
        time.sleep(step)
    return cond()


# ---------------------------------------------------------------- mock destinations


# The registration shared secret of the lab's homeserver (operator tools sign with it).
SHARED_SECRET = "fedlab-shared-secret"


class Peer:
    """A mock homeserver. Answers /send from a script (then 200) and records what arrived.

    It can also be a room's policy server (Matrix v1.18): `POST /_matrix/policy/v1/sign` is
    recorded in `policy_requests` and answered as `policy_mode` says. None (the default): no
    policy server, 404 M_UNRECOGNIZED like any other unknown endpoint. "sign": signs with
    `policy_key`, a key of its own apart from the server key. "refuse": answers
    `policy_refusal` with `policy_refusal_status` (400). "wrong": a well-formed signature by some other key. "hang": answers
    only after `policy_hang` seconds.

    `make_server(handler)` can select a listener before the serving thread starts."""

    def __init__(self, label, *, make_server=None):
        self.label = label
        self.key = SigningKey.generate()
        # The server its requests are signed for: the lab's homeserver, unless a test with
        # homeservers of other names sets it.
        self.destination = SERVER_NAME
        self.script = collections.deque()
        self.received = []
        self.lock = threading.Lock()
        # What is answered instead of its keys: (status, body).
        self.keys_answer = None
        # Extra GET routes: (compiled regex on the path, function(handler, match)).
        self.routes = []
        # Extra PUT/POST routes: (compiled regex on the path, function(handler, match, body)).
        self.put_routes = []
        self.policy_key = SigningKey.generate()
        self.policy_mode = None
        self.policy_refusal = {"errcode": "M_FORBIDDEN", "error": f"{label} does not like this event"}
        self.policy_refusal_status = 400
        self.policy_hang = 8
        self.policy_requests = []
        peer = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args):
                pass

            def answer(self, status, body, headers=None, content_type="application/json"):
                raw = body if isinstance(body, bytes) else json.dumps(body).encode()
                try:
                    self.send_response(status)
                    self.send_header("Content-Type", content_type)
                    self.send_header("Content-Length", str(len(raw)))
                    for k, v in (headers or {}).items():
                        self.send_header(k, v)
                    self.end_headers()
                    self.wfile.write(raw)
                except (BrokenPipeError, ConnectionResetError):
                    pass  # the other side gave up waiting

            def do_GET(self):
                if self.path.startswith("/_matrix/key/v2/server"):
                    return self.answer(*(peer.keys_answer or (200, peer.server_keys())))
                for pattern, serve in peer.routes:
                    m = pattern.match(self.path)
                    if m:
                        return serve(self, m)
                self.answer(404, {"errcode": "M_UNRECOGNIZED", "error": "mock"})

            def do_PUT(self):
                raw = self.rfile.read(int(self.headers.get("Content-Length") or 0))
                if m := re.match(r"/_matrix/federation/v([12])/invite/([^/?]+)/", self.path):
                    body = json.loads(raw or b"{}")
                    shown = (body if m[1] == "2" else body.get("unsigned", {})).get("invite_room_state", [])
                    look_at_shown(f"the invitation to {peer.label}", urllib.parse.unquote(m[2]), shown)
                for pattern, serve in peer.put_routes:
                    m = pattern.match(self.path)
                    if m:
                        return serve(self, m, json.loads(raw or b"{}"))
                if self.command == "POST" and self.path.split("?")[0] == "/_matrix/policy/v1/sign":
                    return peer.policy_answer(self, json.loads(raw or b"{}"))
                m = re.match(r"/_matrix/federation/v1/send/([^/?]+)", self.path)
                if not m:
                    return self.answer(404, {"errcode": "M_UNRECOGNIZED", "error": "mock"})
                with peer.lock:
                    peer.received.append(
                        {"t": time.time(), "txn": urllib.parse.unquote(m.group(1)), "raw": raw, "body": json.loads(raw)}
                    )
                    action = peer.script.popleft() if peer.script else (200, {"pdus": {}})
                if action == "drop":
                    # Take the request and hang up without a word: the sender cannot know
                    # whether it was processed.
                    self.close_connection = True
                    try:
                        self.connection.shutdown(socket.SHUT_RDWR)
                    except OSError:
                        pass
                    return
                self.answer(*action)

            do_POST = do_PUT

        self.httpd = (make_server or lab_http_server)(Handler)
        self.httpd.daemon_threads = True
        self.port = self.httpd.server_address[1]
        self.name = f"127.0.0.1:{self.port}"
        _homeservers.append(self)
        threading.Thread(target=self.httpd.serve_forever, daemon=True).start()

    def sign(self, obj):
        return b64(self.key.sign(canonical(obj)).signature)

    def server_keys(self):
        obj = {
            "server_name": self.name,
            "valid_until_ts": int(time.time() * 1000) + 86_400_000,
            "verify_keys": {"ed25519:k1": {"key": b64(bytes(self.key.verify_key))}},
            "old_verify_keys": {},
        }
        obj["signatures"] = {self.name: {"ed25519:k1": self.sign(obj)}}
        return obj

    def count(self):
        with self.lock:
            return len(self.received)

    # -- serving media

    def serve_media(self, files):
        """Serve `files` (media ID -> (content type, bytes)) as this server's media over
        federation: `GET /_matrix/federation/v1/media/download/{mediaId}` (Matrix v1.11), the
        file in a multipart body. The dictionary may grow later. Every request for media is
        recorded in `media_requests` as (path, time), also one for an unknown ID (404
        M_NOT_FOUND) and one over the old `/_matrix/media/{r0,v3}/download` or `/thumbnail`
        paths (404 always, as from a server that froze them)."""
        self.media_requests = []
        boundary = "fedlab-media"

        def serve(handler, m):
            with self.lock:
                self.media_requests.append((handler.path, time.time()))
            media_id = urllib.parse.unquote(m.group(2))
            if m.group(1) == "federation/v1/media/download" and media_id in files:
                content_type, data = files[media_id]
                head = f"--{boundary}\r\nContent-Type: application/json\r\n\r\n{{}}\r\n--{boundary}\r\nContent-Type: {content_type}\r\n\r\n"
                body = head.encode() + data + f"\r\n--{boundary}--\r\n".encode()
                return handler.answer(200, body, None, f"multipart/mixed; boundary={boundary}")
            handler.answer(404, {"errcode": "M_NOT_FOUND", "error": "mock: no such media"})

        self.routes.append((re.compile(r"/_matrix/(federation/v1/media/(?:download|thumbnail))/([^/?]+)"), serve))
        self.routes.append((re.compile(r"/_matrix/(media/(?:r0|v3)/(?:download|thumbnail))/[^/]+/([^/?]+)"), serve))

    def media_asked(self, since=0):
        """The paths of the media requests that reached this server."""
        with self.lock:
            return [path for path, _ in self.media_requests[since:]]

    # -- acting as a policy server

    def policy_public_key(self):
        return b64(bytes(self.policy_key.verify_key))

    def policy_content(self):
        """The content of an `m.room.policy` event naming this server."""
        return {"via": self.name, "public_keys": {"ed25519": self.policy_public_key()}}

    def policy_sign(self, event, key=None):
        """This server's policy signature for a room version 11 event."""
        return b64((key or self.policy_key).sign(canonical(redacted_v11(event))).signature)

    def policy_signed(self, event):
        """Whether `event` carries a valid policy signature of this server."""
        sig = event.get("signatures", {}).get(self.name, {}).get("ed25519:policy_server")
        if not sig:
            return False
        try:
            self.policy_key.verify_key.verify(canonical(redacted_v11(event)), unb64(sig))
            return True
        except Exception:
            return False

    def policy_answer(self, handler, pdu):
        with self.lock:
            self.policy_requests.append(
                {"t": time.time(), "auth": handler.headers.get("Authorization", ""), "path": handler.path, "pdu": pdu}
            )
            mode = self.policy_mode
        if mode is None:
            return handler.answer(404, {"errcode": "M_UNRECOGNIZED", "error": "mock"})
        if mode == "refuse":
            return handler.answer(self.policy_refusal_status, self.policy_refusal)
        if mode == "hang":
            time.sleep(self.policy_hang)
        key = SigningKey.generate() if mode == "wrong" else self.policy_key
        handler.answer(200, {self.name: {"ed25519:policy_server": self.policy_sign(pdu, key)}})

    def policy_asked(self, since=0):
        """The PDUs this server was asked to sign."""
        with self.lock:
            return [r["pdu"] for r in self.policy_requests[since:]]

    def requests(self, since=0):
        with self.lock:
            return list(self.received[since:])

    # -- acting as a server towards the homeserver under test

    def fed(self, hs_fed, method, uri, content=None, timeout=30):
        signed = {"method": method, "uri": uri, "origin": self.name, "destination": self.destination}
        if content is not None:
            signed["content"] = content
        auth = f'X-Matrix origin="{self.name}",destination="{self.destination}",key="ed25519:k1",sig="{self.sign(signed)}"'
        data = None if content is None else canonical(content)
        r = urllib.request.Request(hs_fed + uri, data=data, method=method)
        r.add_header("Authorization", auth)
        if data is not None:
            r.add_header("Content-Type", "application/json")
        try:
            with urllib.request.urlopen(r, timeout=timeout) as resp:
                status, answer = resp.status, json.loads(resp.read() or b"{}")
        except urllib.error.HTTPError as e:
            return e.code, json.loads(e.read() or b"{}")
        if m := re.match(r"/_matrix/federation/v1/send_knock/([^/?]+)/", uri):
            look_at_shown(f"the answer to a knock of {self.label}", urllib.parse.unquote(m[1]), answer.get("knock_room_state", []))
        return status, answer

    def make_join_event(self, hs_fed, room_id, localpart, version="11"):
        """Ask the homeserver for a join template (room version 10 to 12) and sign it as a user
        of this mock server. Returns (user_id, event_id, event); nothing is sent yet."""
        return self.make_membership_event(hs_fed, room_id, localpart, "join", version)

    def make_membership_event(self, hs_fed, room_id, localpart, kind, version="11"):
        """`make_join` or `make_leave` (`kind`), signed as a user of this mock server.
        Returns (user_id, event_id, event); nothing is sent yet."""
        user = f"@{localpart}:{self.name}"
        q = urllib.parse.quote
        ver = f"?ver={version}" if kind == "join" else ""
        st, r = self.fed(hs_fed, "GET", f"/_matrix/federation/v1/make_{kind}/{q(room_id, safe='')}/{q(user, safe='')}{ver}")
        assert st == 200, (st, r)
        ev = r["event"]
        ev.pop("origin", None)
        ev["origin_server_ts"] = int(time.time() * 1000)
        bare = {k: v for k, v in ev.items() if k not in ("unsigned", "signatures", "hashes")}
        ev["hashes"] = {"sha256": b64(hashlib.sha256(canonical(bare)).digest())}
        kept = ("type", "room_id", "sender", "state_key", "content", "hashes", "depth", "prev_events", "auth_events", "origin_server_ts")
        redacted = {k: v for k, v in ev.items() if k in kept}
        redacted["content"] = {k: v for k, v in ev["content"].items() if k in ("membership", "join_authorised_via_users_server")}
        ev["signatures"] = {self.name: {"ed25519:k1": self.sign(redacted)}}
        event_id = "$" + b64(hashlib.sha256(canonical(redacted)).digest(), urlsafe=True)
        return user, event_id, ev

    def join(self, hs_fed, room_id, localpart, version="11"):
        """Join a public room as a user of this mock server."""
        user, event_id, ev = self.make_join_event(hs_fed, room_id, localpart, version)
        q = urllib.parse.quote
        st, r = self.fed(hs_fed, "PUT", f"/_matrix/federation/v2/send_join/{q(room_id, safe='')}/{q(event_id, safe='')}", ev)
        assert st == 200, (st, r)
        return user

    def leave(self, hs_fed, room_id, localpart):
        """Leave a room as a user of this mock server. Returns the leave event's ID."""
        _, event_id, ev = self.make_membership_event(hs_fed, room_id, localpart, "leave")
        q = urllib.parse.quote
        st, r = self.fed(hs_fed, "PUT", f"/_matrix/federation/v2/send_leave/{q(room_id, safe='')}/{q(event_id, safe='')}", ev)
        assert st == 200, (st, r)
        return event_id


# ---------------------------------------------------------------- the server under test


class Homeserver:
    """A throwaway Asaroton. `peers` are the servers it may reach over plain HTTP (mock `Peer`s
    or other `Homeserver`s), the first of them its key notary. `server_name` defaults to
    SERVER_NAME; None makes it `127.0.0.1:<federation port>`, a name other servers resolve to
    this server without DNS. `extra_config` is appended to the configuration file (sections
    such as `[rtc.livekit]`). `client_listener` is added to the `[listeners.client]` table:
    with `tls_cert` or `acme` in it, the server is reached over https."""

    def __init__(self, work, peers, federation_extra="", server_name=SERVER_NAME, database=DATABASE,
                 extra_config="", client_listener="", *, tls_context=UNCHECKED_TLS):
        self.work = work
        # Lines for the [federation] section that every start of this lab gets, unless a
        # start names its own.
        self.federation_extra = federation_extra
        self.client_port, self.fed_port = free_port(), free_port()
        # A listening socket for the client port held by the test, handed to each process as
        # systemd's socket activation hands its sockets (fd 3, LISTEN_FDS, LISTEN_PID).
        self.client_socket = None
        self.client_listener = client_listener
        self.tls_context = tls_context
        tls = "tls_cert" in client_listener or "acme" in client_listener
        self.url = f"{'https' if tls else 'http'}://127.0.0.1:{self.client_port}"
        self.fed = f"http://127.0.0.1:{self.fed_port}"
        self.name = server_name or f"127.0.0.1:{self.fed_port}"
        self.database = database
        self._pair_databases = None
        self.sqlite_file = None
        self.storage_url = None
        # The MySQL server of storage_url, when create_storage made it there.
        self.mysql = None
        self.mysql_rows = False
        self.extra_config = extra_config
        self.peers = peers
        self.log = os.path.join(work, "server.log")
        self.proc = None
        _homeservers.append(self)

    def server_keys(self):
        with urllib.request.urlopen(self.fed + "/_matrix/key/v2/server", timeout=10) as answer:
            return json.loads(answer.read())

    def create_restore_database(self):
        """Create a fresh PostgreSQL target owned by the same run_pair as the source."""
        if self._pair_databases is None or self.database not in self._pair_databases:
            raise RuntimeError("restore requires a PostgreSQL database managed by run_pair")
        restored = self.database + "_restored"
        subprocess.run(["createdb", "--maintenance-db", ADMIN_DB, restored], check=True)
        # A failed restore still leaves a database. A failed create gives us no ownership.
        self._pair_databases.append(restored)
        return restored

    def start(self, federation_extra=None, *, registration="enabled = true", binary=None, rate_limits="enabled = false"):
        """Start the disposable server with the given lines in its registration table."""
        if federation_extra is None:
            federation_extra = self.federation_extra
        names = ", ".join(f'"{p.name}"' for p in self.peers)
        url = self.storage_url
        if self.sqlite_file is not None:
            url = f"sqlite://{urllib.parse.quote(str(self.sqlite_file))}?mode=rw"
        if url is None:
            url = database_url(self.database)
        config = os.path.join(self.work, "asaroton.toml")
        with open(config, "w") as f:
            f.write(
                f"""server_name = "{self.name}"
database_url = {json.dumps(url)}
data_dir = "{self.work}/data"
[listeners.client]
bind = "127.0.0.1:{self.client_port}"
{self.client_listener}
[listeners.federation]
bind = "127.0.0.1:{self.fed_port}"
[federation]
insecure_http_servers = [{names}]
trusted_key_servers = {json.dumps([p.name for p in self.peers[:1]])}
{federation_extra}
[registration]
{registration}
shared_secret = "{SHARED_SECRET}"
[rate_limiting]
{rate_limits}
[logging]
filter = "info,asaroton=debug,ruma_state_res=warn"
{self.extra_config}
"""
            )
        # Where this start's lines begin: the log is appended to across restarts.
        offset = os.path.getsize(self.log) if os.path.exists(self.log) else 0
        command = [binary or BINARY, "--config", config]
        if self.client_socket is not None:
            # Some shells only accept single-digit descriptors in redirections. Pass the
            # listener on stdin, move it to fd 3 and exec the server under the shell's PID.
            command = ["sh", "-c", 'exec 3<&0 0</dev/null; LISTEN_FDS=1 LISTEN_PID=$$ exec "$0" "$@"', *command]
        with open(self.log, "ab") as out:
            self.proc = subprocess.Popen(command, stdin=self.client_socket, stdout=out,
                                         stderr=subprocess.STDOUT,
                                         env={**os.environ, "NO_COLOR": "1", "PGOPTIONS": PGOPTIONS})
        started = time.monotonic()

        def ours():
            # A process outside fedlab can still bind the TCP port first. Check this
            # server's own listening message before trusting /versions. On 2026-12-11
            # outboundtest tried to register "alice" on another server and got M_USER_IN_USE.
            try:
                with open(self.log, "rb") as f:
                    f.seek(offset)
                    lines = f.read().decode(errors="replace").splitlines()
            except OSError:
                return False
            port = f"127.0.0.1:{self.client_port}"
            return any("listening" in line and port in line for line in lines) and self.up()

        # Making the tables in a new MySQL database can take most of a minute on a busy machine.
        limit = 90 if self.mysql is not None else 30
        wait_for(lambda: self.proc.poll() is not None or ours(), limit, 0.2)
        if self.proc.poll() is not None or not ours():
            # Counted as a failure, so that run_lab keeps the work directory, and the end of the
            # log printed, so that the reason is in the script's own output too.
            failures.append("server did not start")
            code = self.proc.poll()
            state = "still running" if code is None else f"exited with {code}"
            try:
                with open(self.log, errors="replace") as f:
                    tail = f.read().splitlines()[-40:]
            except OSError:
                tail = []
            print(f"server did not start ({state} after {time.monotonic() - started:.1f} s); the end of {self.log}:")
            for line in tail:
                print("    " + line)
            raise SystemExit(f"server did not start, see {self.log}")
        self.start_seconds = time.monotonic() - started
        if self.start_seconds > 10:
            print(f"note: the server took {self.start_seconds:.1f} s to start")

    def query(self, statement):
        """Rows of `statement` on this server's storage, each a list of column texts: what
        `query` gives for the server of `run_lab`."""
        if self.sqlite_file is not None:
            return _sqlite_query(self.sqlite_file, statement)
        if self.mysql is not None:
            if not self.mysql_rows:
                _mysql_make_rows(self.mysql, self.database)
                self.mysql_rows = True
            return _mysql_query(self.mysql, self.database, statement)
        if self.storage_url is not None:
            raise RuntimeError("query: the caller owns this server's storage")
        out = subprocess.run(["psql", "-q", "-At", "-F", "\t", database_url(self.database), "-c", statement],
                             check=True, capture_output=True, text=True).stdout
        return [line.split("\t") for line in out.splitlines()]

    def up(self):
        try:
            urllib.request.urlopen(self.url + "/_matrix/client/versions", timeout=2, context=self.tls_context).read()
            return True
        except Exception:
            return False

    def stop(self):
        if self.proc:
            self.proc.terminate()
            try:
                self.proc.wait(10)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
            self.proc = None
            self.no_own_check_failed()

    def no_own_check_failed(self):
        """Fails the lab, whatever it looks at itself, when the server found itself wrong."""
        if not os.path.exists(self.log):
            return
        said = [line.strip() for text in OWN_CHECK_FAILED for line in self.log_lines(text)]
        if said:
            failures.append("a check of the server itself failed")
            raise RuntimeError(f"a check of the server itself failed ({len(said)} times), see {self.log}: {said[0]}")

    def log_lines(self, needle):
        """The lines of the server's log that have `needle`. A thread of its own writes the log:
        what belongs to the last answer can come a moment after it."""
        if self.proc:
            time.sleep(0.05)
        ansi = re.compile(r"\x1b\[[0-9;]*m")
        with open(self.log, errors="replace") as f:
            return [line for line in (ansi.sub("", l) for l in f) if needle in line]

    def req(self, method, path, body=None, token=None):
        data = None if body is None else json.dumps(body).encode()
        r = urllib.request.Request(self.url + path, data=data, method=method)
        if body is not None:
            r.add_header("Content-Type", "application/json")
        if token:
            r.add_header("Authorization", "Bearer " + token)
        try:
            with urllib.request.urlopen(r, timeout=30, context=self.tls_context) as resp:
                return resp.status, json.loads(resp.read() or b"{}")
        except urllib.error.HTTPError as e:
            return e.code, json.loads(e.read() or b"{}")

    def register(self, name):
        st, r = self.req("POST", "/_matrix/client/v3/register", {"username": name, "password": "pwpwpwpw", "auth": {"type": "m.login.dummy"}})
        assert st == 200, r
        return r["user_id"], r["access_token"]

    def to_device(self, token, peer, marker):
        st, r = self.req("PUT", f"/_matrix/client/v3/sendToDevice/m.test.marker/{uuid.uuid4().hex}", {"messages": {f"@x:{peer.name}": {"*": {"marker": marker}}}}, token)
        assert st == 200, r
        return time.time()

    def typing(self, token, room_id, user_id, on):
        q = urllib.parse.quote
        st, r = self.req("PUT", f"/_matrix/client/v3/rooms/{q(room_id)}/typing/{q(user_id)}", {"typing": on, "timeout": 30000}, token)
        assert st == 200, r

    def message(self, token, room_id, body):
        st, r = self.req("PUT", f"/_matrix/client/v3/rooms/{urllib.parse.quote(room_id)}/send/m.room.message/{uuid.uuid4().hex}", {"msgtype": "m.text", "body": body}, token)
        assert st == 200, r
        return time.time()


def database_url(name):
    """Keep the test role's connection options and open the disposable database."""
    parsed = urllib.parse.urlsplit(ADMIN_DB)
    options = [opt for opt in parsed.query.split("&")
               if opt and urllib.parse.unquote(opt.partition("=")[0]) != "dbname"]
    url = f"{parsed.scheme}://{parsed.netloc}/{urllib.parse.quote(name, safe='')}"
    return url + "?" + "&".join(options) if options else url


def psql(statement):
    subprocess.run(["psql", "-q", ADMIN_DB, "-c", statement], check=True, stdout=subprocess.DEVNULL)


_mysql = None


def mysql_server():
    """The MySQL server that holds this run's lab databases (ASAROTON_LAB_BACKEND=mysql): the
    shared one named by ASAROTON_LAB_MYSQL_CONTAINER and ASAROTON_LAB_MYSQL_SOCKET (see
    `scripts/mysql_lab.py shared`), or else a private container, started on first use (it
    takes up to a minute) and removed when the script exits."""
    global _mysql
    if _mysql is None:
        import mysql_lab

        _mysql = mysql_lab.shared_mysql()
        if _mysql is None:
            with ExitStack() as stack:
                work = stack.enter_context(tempfile.TemporaryDirectory(prefix="fedlab-mysql-"))
                _mysql = stack.enter_context(mysql_lab.disposable_mysql(Path(work)))
                atexit.register(stack.pop_all().close)
    return _mysql


# The lab servers of this process by database name, for `query`.
_lab_servers = {}


def create_storage(hs, name):
    """Create the empty storage of lab server `hs` on this run's backend, under `name` (its
    `database`). Returns the name for `drop_database`, or None when the storage goes with the
    server's work directory (SQLite)."""
    _lab_servers[name] = hs
    if BACKEND == "sqlite":
        hs.sqlite_file = Path(hs.work) / "homeserver.sqlite"
        hs.sqlite_file.touch(mode=0o600, exist_ok=False)
        return None
    if BACKEND == "mysql":
        db = mysql_server()
        db.sql(f"CREATE DATABASE `{name}`")
        hs.mysql = db
        hs.storage_url = db.url(name)
        return name
    psql(f"CREATE DATABASE {name}")
    return name


def drop_database(name):
    """Drops a lab database. `WITH (FORCE)` ends the lab server's leftover connections but is
    refused ("permission denied to terminate process") when an autovacuum worker happens to be
    in the database, as it runs under no role of ours; a plain DROP makes autovacuum leave and
    waits a few seconds for it. A database that still cannot be dropped only warns: the test's
    verdict stands, and nightly/lab-nightly.sh drops what dead lab runs left behind. Returns
    whether the database was dropped."""
    if BACKEND == "mysql":
        try:
            mysql_server().sql(f"DROP DATABASE IF EXISTS `{name}_rows`; DROP DATABASE IF EXISTS `{name}`")
            return True
        except subprocess.CalledProcessError as error:
            print(f"warning: could not drop MySQL database {name}: {error}", file=sys.stderr)
            return False
    for attempt in range(4):
        force = " WITH (FORCE)" if attempt == 0 else ""
        done = subprocess.run(["psql", "-q", ADMIN_DB, "-c", f"DROP DATABASE IF EXISTS {name}{force}"], stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
        if done.returncode == 0:
            return True
        time.sleep(1)
    print(f"warning: could not drop database {name}: {done.stderr.strip()}", file=sys.stderr)
    return False


def query(statement):
    """Rows of a query on the homeserver's database, each a list of column texts."""
    if BACKEND != "postgres":
        return _lab_servers[DATABASE].query(statement)
    out = subprocess.run(["psql", "-q", "-At", "-F", "\t", database_url(DATABASE), "-c", statement], check=True, capture_output=True, text=True).stdout
    return [line.split("\t") for line in out.splitlines()]


def changed(statement):
    """Runs an INSERT, UPDATE or DELETE on the homeserver's database: how many rows it changed."""
    if BACKEND == "postgres":
        out = subprocess.run(["psql", "-At", database_url(DATABASE), "-c", statement], check=True, capture_output=True, text=True).stdout
        return int(out.split()[-1])
    if BACKEND == "mysql":
        return int(query(statement + "; SELECT ROW_COUNT()")[-1][0])
    import sqlite3

    db = sqlite3.connect(_lab_servers[DATABASE].sqlite_file, timeout=30, isolation_level=None)
    try:
        return db.execute(statement).rowcount
    finally:
        db.close()


def base(table, hs=None):
    """A table's name for a statement on the table itself: MySQL's `query` works on views, whose
    joined rows cannot be inserted or deleted (scripts/mysql_rows.py). `hs` is the server
    whose table is meant, by default that of `query`."""
    return f"`{hs.database if hs else DATABASE}`.`{table}`" if BACKEND == "mysql" else table


def event_key(event_id):
    """SQL for what the tables call this event: its ID, or its number on MySQL."""
    if BACKEND == "mysql":
        return f"(SELECT id FROM {base('events')} WHERE event_id = '{event_id}')"
    return f"'{event_id}'"


def set_current_state(room_id, event_type, state_key, event_id):
    """Points the room's current state at another event by hand, or, with `event_id` None,
    takes the entry away. Asserts that the entry was there."""
    room, event = ("room_pk", "event_pk") if BACKEND == "mysql" else ("room_id", "event_id")
    room_key = f"(SELECT id FROM {base('rooms')} WHERE room_id = '{room_id}')" if BACKEND == "mysql" else f"'{room_id}'"
    what = f"UPDATE {base('current_state_events')} SET {event} = {event_key(event_id)}" if event_id else f"DELETE FROM {base('current_state_events')}"
    count = changed(f"{what} WHERE {room} = {room_key} AND event_type = '{event_type}' AND state_key = '{state_key}'")
    assert count == 1, f"{count} rows for {event_type} {state_key!r} in the current state of {room_id}"


def turn_state_back(hs, *entry):
    """`set_current_state` while the server is stopped. A running one knows in memory which state
    changed lately, and does not look for changes that it did not write itself."""
    hs.stop()
    set_current_state(*entry)
    hs.start()


# The text `query` gives for a boolean: psql writes "t" and "f"; SQLite and MySQL keep booleans
# as the integers 1 and 0. NULL is "" on every backend.
SQL_TRUE, SQL_FALSE = ("t", "f") if BACKEND == "postgres" else ("1", "0")


def sql_json(column, *keys):
    """SQL for the text at `keys` in the JSON held by `column` (jsonb or JSON text), on this
    run's backend: `sql_json("json", "content", "body")` is PostgreSQL's
    `(json::jsonb)#>>'{content,body}'`. Keys are plain names."""
    for key in keys:
        if not re.fullmatch(r"[A-Za-z0-9_]+", key):
            raise ValueError(f"sql_json: unsupported key {key!r}")
    if BACKEND == "sqlite":
        return f"json_extract({column}, '$.{'.'.join(keys)}')"
    if BACKEND == "mysql":
        return f"JSON_UNQUOTE(JSON_EXTRACT({column}, '$.{'.'.join(keys)}'))"
    return f"(({column})::jsonb #>> '{{{','.join(keys)}}}')"


def lab_table(name):
    """A table that the script itself made with `query`, named for the statement in a trigger."""
    return f"`{DATABASE}_rows`.`{name}`" if BACKEND == "mysql" else name


def create_trigger(name, event, table, when, statement, hs=None):
    """On SQLite and MySQL: `statement` runs in the transaction of each write to `table`
    (`event`: "AFTER INSERT") whose row matches the condition `when`. Both see the row as NEW or
    OLD, with the columns of the table itself. (PostgreSQL needs a function; scripts write it.)"""
    run = hs.query if hs else query
    if BACKEND == "sqlite":
        run(f"CREATE TRIGGER {name} {event} ON {table} WHEN {when} BEGIN {statement}; END")
        return
    assert BACKEND == "mysql"
    run(f"""DELIMITER //
        CREATE TRIGGER {base(name, hs)} {event} ON {base(table, hs)} FOR EACH ROW
        BEGIN IF {when} THEN {statement}; END IF; END//""")


def drop_trigger(name, table, hs=None):
    """Removes a trigger that the script made, on any backend."""
    (hs.query if hs else query)(f"DROP TRIGGER {base(name, hs)}" + (f" ON {table}" if BACKEND == "postgres" else ""))


def failure(message):
    """The statement with which a trigger on SQLite or MySQL fails the write, with `message` in
    the server's log."""
    if BACKEND == "mysql":
        return f"SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = '{message}'"
    return f"SELECT RAISE(ABORT, '{message}')"


def reject_insert(name, table, when, nth, message):
    """On SQLite and MySQL: trigger `name` fails the transaction that adds the `nth` row matching
    `when` to `table`, with `message` in the server's log. `when` is SQL with {row} before each
    column. (PostgreSQL scripts write their own trigger, with a sequence to count.)"""
    create_trigger(name, "AFTER INSERT", table,
                   f"{when.format(row='NEW.')} AND (SELECT count(*) FROM {base(table)}"
                   f" WHERE {when.format(row='')}) = {int(nth)}", failure(message))


def _sqlite_text(value):
    if value is None:
        return ""
    if isinstance(value, bytes):
        return "\\x" + value.hex()  # as psql writes a bytea
    return str(value)


def _sqlite_query(path, statement):
    import sqlite3

    # Autocommit, and wait for the server's writes as long as the server itself waits.
    db = sqlite3.connect(path, timeout=30, isolation_level=None)
    try:
        try:
            rows = db.execute(statement).fetchall()
        except sqlite3.ProgrammingError as error:
            if "one statement at a time" not in str(error):
                raise
            db.executescript(statement)
            rows = []
    finally:
        db.close()
    return [[_sqlite_text(value) for value in row] for row in rows]


_MYSQL_ESCAPES = {"0": "\0", "t": "\t", "n": "\n", "\\": "\\"}


def _mysql_make_rows(db, name):
    """The views of scripts/mysql_rows.py for the lab database `name`, whose tables exist."""
    import mysql_rows

    columns = db.sql("SELECT table_name, column_name, generation_expression <> ''"
                     f" FROM information_schema.columns WHERE table_schema = '{name}'"
                     " ORDER BY table_name, ordinal_position")
    if not columns:
        raise RuntimeError("query: this server has not made its tables yet")
    rows = [(table, column, generated == "1")
            for table, column, generated in (line.split("\t") for line in columns.splitlines())]
    subprocess.run(db.command("mysql"), input=mysql_rows.views(name, rows), check=True, text=True)


def _mysql_query(db, name, statement):
    """`statement` on the views of scripts/mysql_rows.py. `||` joins texts there, as it does on
    the other backends."""
    import mysql_rows

    # Batch mode writes NULL as "NULL" and escapes tabs, newlines and backslashes in values.
    done = subprocess.run(
        db.command("mysql", "-N", "-B",
                   "--init-command=SET SESSION sql_mode = CONCAT(@@sql_mode, ',PIPES_AS_CONCAT,NO_BACKSLASH_ESCAPES')",
                   mysql_rows.rows_database(name)),
        input=statement, capture_output=True, text=True, errors="replace")
    if done.returncode:
        raise RuntimeError(f"{done.stderr.strip()} in {statement.strip()[:300]}")
    out = done.stdout
    unescape = lambda field: "" if field == "NULL" else re.sub(
        r"\\(.)", lambda m: _MYSQL_ESCAPES.get(m.group(1), m.group(0)), field)
    return [[unescape(field) for field in line.split("\t")] for line in out.splitlines()]


# What redaction keeps of an event in room version 11: the form that is signed and hashed.
KEPT_CONTENT = {
    "m.room.create": None,  # everything
    "m.room.member": ("membership", "join_authorised_via_users_server"),
    "m.room.join_rules": ("join_rule", "allow"),
    "m.room.power_levels": ("ban", "events", "events_default", "invite", "kick", "redact", "state_default", "users", "users_default"),
}
KEPT_TOP = ("type", "room_id", "sender", "state_key", "content", "hashes", "depth", "prev_events", "auth_events", "origin_server_ts")
# The full room version 11 list (KEPT_CONTENT has what the scripts sign with signed_event).
KEPT_CONTENT_V11 = {**KEPT_CONTENT, "m.room.history_visibility": ("history_visibility",), "m.room.redaction": ("redacts",)}


def redacted_v11(event):
    """What room version 11 keeps of an event when redacting it, without `signatures` and
    `unsigned`: the form that is signed."""
    redacted = {k: v for k, v in event.items() if k in KEPT_TOP}
    keep = KEPT_CONTENT_V11.get(event["type"], ())
    content = event.get("content", {})
    redacted["content"] = content if keep is None else {k: v for k, v in content.items() if k in keep}
    return redacted


def redacted_in(version, event):
    """What this room version keeps of an event when redacting it, without `signatures` and
    `unsigned`: the form that is signed. Right for the state that another server is shown of a room
    before it is in it; for other events the functions above say what they know."""
    if int(version) >= 11:
        return redacted_v11(event)
    kept = redacted_v1(event)
    if int(version) >= 8 and event["type"] == "m.room.join_rules" and "allow" in event["content"]:
        kept["content"]["allow"] = event["content"]["allow"]
    return kept


# The mock and real homeservers of this process, for their keys.
_homeservers = []


def _keys_of(name):
    """The keys of a server of this lab: {key ID: key}."""
    for server in reversed(_homeservers):
        if server.name == name:
            told = server.server_keys()
            return {key_id: unb64(key["key"]) for keys in ("old_verify_keys", "verify_keys") for key_id, key in told.get(keys, {}).items()}
    return {}


def wrong_with_shown(room_id, state):
    """Why a server cannot check the state of a room that it is shown before it is in it
    (`invite_room_state`, `knock_room_state`), or None if it can. Each event has to have the hash of
    what is in it (unless it is redacted) and the signature of its sender's server, and that of the
    creation of a room of version 12 the room's ID."""
    create = next((event for event in state if event["type"] == "m.room.create"), None)
    if create is None:
        return "no m.room.create in it"
    version, keys = create["content"].get("room_version", "1"), {}
    for event in state:
        kind, signed = event["type"], redacted_in(version, event)
        whole = {k: v for k, v in event.items() if k not in ("unsigned", "signatures", "hashes")}
        digest = b64(hashlib.sha256(canonical(whole)).digest())
        if event.get("hashes", {}).get("sha256") != digest and {**whole, "hashes": event.get("hashes")} != signed:
            return f"{kind} does not have its hash"
        if int(version) >= 12 and event is create and "!" + b64(hashlib.sha256(canonical(signed)).digest(), urlsafe=True) != room_id:
            return "m.room.create is not that of the room"
        server = event["sender"].split(":", 1)[1]
        if server not in keys:
            keys[server] = _keys_of(server)
        signatures = event.get("signatures", {}).get(server, {})
        if not any(_is_signature(keys[server].get(key_id), signed, given) for key_id, given in signatures.items()):
            return f"{kind} does not have a signature of {server}"
    return None


def _is_signature(key, signed, signature):
    try:
        VerifyKey(key).verify(canonical(signed), unb64(signature))
        return True
    except Exception:
        return False


def look_at_shown(what, room_id, state):
    """Checks what a mock server was shown of a room, with the thing it came with."""
    try:
        wrong = wrong_with_shown(room_id, state)
    except Exception as e:
        wrong = f"{type(e).__name__}: {e}"
    check(wrong is None, f"{what} shows the room in events that can be checked" + (f" ({wrong})" if wrong else ""))


def signed_event(server, key, key_id, event):
    """Add the content hash and the signature of `server` to a room version 11 event; return
    (event_id, event)."""
    bare = {k: v for k, v in event.items() if k not in ("unsigned", "signatures", "hashes")}
    event["hashes"] = {"sha256": b64(hashlib.sha256(canonical(bare)).digest())}
    redacted = {k: v for k, v in event.items() if k in KEPT_TOP}
    keep = KEPT_CONTENT.get(event["type"], ())
    redacted["content"] = event["content"] if keep is None else {k: v for k, v in event["content"].items() if k in keep}
    event["signatures"] = {server: {key_id: b64(key.sign(canonical(redacted)).signature)}}
    return "$" + b64(hashlib.sha256(canonical(redacted)).digest(), urlsafe=True), event


# What redaction keeps of an event in room versions 1 and 2.
KEPT_TOP_V1 = (*KEPT_TOP, "event_id", "prev_state", "origin", "membership")
KEPT_CONTENT_V1 = {
    "m.room.create": ("creator",),
    "m.room.member": ("membership",),
    "m.room.join_rules": ("join_rule",),
    "m.room.power_levels": ("ban", "events", "events_default", "kick", "redact", "state_default", "users", "users_default"),
    "m.room.aliases": ("aliases",),
    "m.room.history_visibility": ("history_visibility",),
}


def redacted_v1(event):
    """What room versions 1 and 2 keep of an event when redacting it, without `signatures` and
    `unsigned`: the form that is signed."""
    keep = KEPT_CONTENT_V1.get(event["type"], ())
    return {**{k: v for k, v in event.items() if k in KEPT_TOP_V1}, "content": {k: v for k, v in event["content"].items() if k in keep}}


def reference_v1(event):
    """How other events in a room of version 1 or 2 refer to this one: its ID and its hash."""
    return [event["event_id"], {"sha256": b64(hashlib.sha256(canonical(redacted_v1(event))).digest())}]


def signed_event_v1(server, key, key_id, event):
    """`signed_event` for room versions 1 and 2, where the sender chooses the event's ID: one is
    made up here if `event` has none. Returns the event."""
    event.setdefault("event_id", f"${uuid.uuid4().hex}:{server}")
    bare = {k: v for k, v in event.items() if k not in ("unsigned", "signatures", "hashes")}
    event["hashes"] = {"sha256": b64(hashlib.sha256(canonical(bare)).digest())}
    event["signatures"] = {server: {key_id: b64(key.sign(canonical(redacted_v1(event))).signature)}}
    return event


class RoomThere:
    """A room as a mock server has it: the events that its users write there, each with the state
    of the room before and after it, and what it answers when it is asked for them: `/event`,
    `/state_ids`, `/event_auth`, `/backfill` and `/get_missing_events`.

    Nothing is sent by itself: `push` sends events to the server under test. `asked` has what was
    asked for, as (kind, event ID or body, time). `instead[(kind, event ID)]` or `instead[kind]` is
    a function of the handler that answers in its place. `most` is the largest number of events in
    an answer of the last two.

    `RoomThere.made` makes such a room; `here`, `said` and `joined` are what a client sees of it."""

    def __init__(self, peer, hs, token, room_id):
        self.peer, self.hs, self.token, self.room_id = peer, hs, token, room_id
        self.events, self.known, self.before, self.after = {}, {}, {}, {}
        self.asked, self.instead, self.most, self.depth, self.written_at = [], {}, 20, 100, 0
        # A request for an event does not say its room: another one of this server may have it.
        self._older, peer.room_there = getattr(peer, "room_there", None), self
        q = lambda text: urllib.parse.quote(text, safe="")
        self._path = f"/_matrix/client/v3/rooms/{q(room_id)}"
        api, room = "/_matrix/federation/v1", re.escape(q(room_id))
        room = f"(?:{room}|{re.escape(room_id)})"
        for kind, pattern in (("state_ids", rf"{room}\?event_id=([^&]+)"), ("event_auth", rf"{room}/([^/?]+)"),
                              ("backfill", rf"{room}\?(.*)"), ("event", r"([^/?]+)")):
            peer.routes.insert(0, (re.compile(rf"{api}/{kind}/{pattern}"), lambda h, m, kind=kind: self._serve(h, kind, m[1])))
        peer.put_routes.insert(0, (re.compile(rf"{api}/get_missing_events/{room}"), lambda h, _m, body: self._serve(h, "missing", body)))
        self.look()

    @classmethod
    def made(cls, peer, hs, token, *names, **content):
        """A new public room of `token`, with users of the mock server in it: the first, who
        is an admin, and the rest. Returns the room and those users."""
        def ask(method, path, body):
            st, r = hs.req(method, f"/_matrix/client/v3/{path}", body, token)
            assert st == 200, (path, st, r)
            return r
        room = ask("POST", "createRoom", {"preset": "public_chat", "room_version": "11", "topic": "old", **content})["room_id"]
        users = [peer.join(hs.fed, room, name, content.get("room_version", "11")) for name in names]
        owner = hs.req("GET", "/_matrix/client/v3/account/whoami", None, token)[1]["user_id"]
        ask("PUT", f"rooms/{urllib.parse.quote(room, safe='')}/state/m.room.power_levels", {"users": {owner: 100, users[0]: 100}})
        return cls(peer, hs, token, room), *users

    def here(self):
        """The state of the room on the server under test: event IDs."""
        return {(e["type"], e["state_key"]): e["event_id"] for e in self.hs.req("GET", self._path + "/state", None, self.token)[1]}

    def joined(self):
        return set(self.hs.req("GET", self._path + "/joined_members", None, self.token)[1]["joined"])

    def said(self, pages=12):
        """The messages that a client gets by paging back, oldest first."""
        seen, token = [], ""
        for _ in range(pages):
            st, r = self.hs.req("GET", f"{self._path}/messages?dir=b&limit=100{token}", None, self.token)
            assert st == 200, (st, r)
            seen += [e["content"]["body"] for e in r["chunk"] if "body" in e["content"]]
            if "end" not in r:
                break
            token = "&from=" + urllib.parse.quote(r["end"], safe="")
        return seen[::-1]

    def after_gap(self, user, *missing, first=None):
        """Pushes the second of two messages after what is missing; asked what is missing, this
        server hands over the first alone, which is of the user `first` if that is given. What the
        server under test says of it."""
        self.most = 1
        self.say(first or user, "just after the gap", list(missing) or None)
        self.asked.clear()
        self.pushed = self.say(user, "pushed")
        return self.push(self.pushed)

    def look(self):
        """Take over the room as the server under test has it now: its state and its last event."""
        ask = lambda path: self.hs.req("GET", self._path + path, None, self.token)[1]
        self.state = self.here()
        self.last = ask("/messages?dir=b&limit=1")["chunk"][0]["event_id"]
        self.after[self.last] = self.state
        for event_id in {self.last, *self.state.values()} - self.events.keys() - self.known.keys():
            st, r = self.peer.fed(self.hs.fed, "GET", f"/_matrix/federation/v1/event/{urllib.parse.quote(event_id, safe='')}")
            if st == 200:
                self.known[event_id] = r["pdus"][0]

    def write(self, user, kind, content, prevs=None, *, by=None, auth=None, key=None, **more):
        """An event of `user`, after `prevs` (the last one written, if not given). Returns its ID.
        `by` is the mock server of the user, if that is another one; `auth` the state that its
        auth events come from, if that is not the one before it; `key` the ID and the key that it
        is signed with, if that is another one than the server tells of."""
        prevs = [self.last] if prevs is None else prevs
        # Where branches meet, what was written last holds.
        written = {event_id: n for n, event_id in enumerate(self.events)}
        both = [kv for prev in prevs for kv in self.after.get(prev, self.state).items()]
        before = dict(sorted(both, key=lambda kv: written.get(kv[1], -1)))
        auth = before if auth is None else auth
        needed = [("m.room.create", ""), ("m.room.power_levels", ""), ("m.room.member", user)]
        if kind == "m.room.member":
            needed.append((kind, more["state_key"]))
            if content["membership"] in ("join", "invite"):
                needed.append(("m.room.join_rules", ""))
        self.depth += 1
        # No two at the same moment: state resolution goes by it.
        self.written_at = max(self.written_at + 1, int(time.time() * 1000))
        by = by or self.peer
        key_id, key = key or ("ed25519:k1", by.key)
        event_id, event = signed_event(by.name, key, key_id, {
            "type": kind, "room_id": self.room_id, "sender": user, "content": content, "prev_events": prevs,
            "auth_events": [auth[k] for k in dict.fromkeys(needed) if k in auth],
            "depth": self.depth, "origin_server_ts": self.written_at, **more})
        self.events[event_id], self.before[event_id], self.last = event, before, event_id
        self.after[event_id] = {**before, (kind, more["state_key"]): event_id} if "state_key" in more else before
        return event_id

    def say(self, user, body, prevs=None, **more):
        return self.write(user, "m.room.message", {"msgtype": "m.text", "body": body}, prevs, **more)

    def member(self, user, membership, target=None, prevs=None, **more):
        """`user` joins or leaves, or does this to `target`."""
        return self.write(user, "m.room.member", {"membership": membership}, prevs, state_key=target or user, **more)

    def push(self, *event_ids, by=None):
        """Sends events, from the mock server `by` if that is another one; what the server under
        test says of each: {} when it took it."""
        by = by or self.peer
        st, r = by.fed(self.hs.fed, "PUT", f"/_matrix/federation/v1/send/{uuid.uuid4().hex}", {
            "origin": by.name, "origin_server_ts": int(time.time() * 1000), "pdus": [self.events[i] for i in event_ids], "edus": []})
        assert st == 200, (st, r)
        found = [r["pdus"].get(i) for i in event_ids]
        return found[0] if len(found) == 1 else found

    def count(self, kind, event_id=None):
        """How often this was asked for, for this event."""
        return sum(k == kind and event_id in (None, what) for k, what, _ in self.asked)

    def auth_chain(self, event_ids):
        found, look = {}, list(event_ids)
        while look:
            event = self.events.get(look[-1]) or self.known.get(look[-1])
            look.pop()
            for i in event["auth_events"] if event else ():
                if i not in found:
                    found[i] = True
                    look.append(i)
        return list(found)

    def _walk(self, latest, stop, limit):
        found, edge = [], list(latest)
        while edge and len(found) < limit:
            edge = [p for i in edge for p in self.events.get(i, {}).get("prev_events", ()) if p in self.events and p not in stop and p not in found]
            edge = list(dict.fromkeys(edge))
            found += edge
        return found[:limit]

    def _serve(self, handler, kind, what):
        event = lambda i: self.events.get(i) or self.known.get(i)
        if kind != "backfill" and isinstance(what, str):
            what = urllib.parse.unquote(what)
        if kind == "event" and not event(what) and self._older:
            return self._older._serve(handler, kind, what)
        self.asked.append((kind, what, time.time()))
        instead = self.instead.get((kind, what) if isinstance(what, str) else kind) or self.instead.get(kind)
        if instead:
            return instead(handler)
        answer, now = None, int(time.time() * 1000)
        if kind == "event" and event(what):
            answer = {"origin": self.peer.name, "origin_server_ts": now, "pdus": [event(what)]}
        elif kind == "state_ids" and what in self.before:
            ids = list(self.before[what].values())
            answer = {"pdu_ids": ids, "auth_chain_ids": self.auth_chain(ids)}
        elif kind == "event_auth" and event(what):
            answer = {"auth_chain": [event(i) for i in self.auth_chain([what]) if event(i)]}
        elif kind == "backfill":
            asked = urllib.parse.parse_qs(what)
            limit = min(int(asked["limit"][0]), self.most)
            ids = [i for i in asked["v"] if i in self.events]
            ids += self._walk(asked["v"], ids, limit - len(ids))
            answer = {"origin": self.peer.name, "origin_server_ts": now, "pdus": [self.events[i] for i in ids]}
        elif kind == "missing":
            ids = self._walk(what["latest_events"], what["earliest_events"], min(what.get("limit", 10), self.most))
            answer = {"events": [self.events[i] for i in reversed(ids)]}
        handler.answer(200, answer) if answer else handler.answer(404, {"errcode": "M_NOT_FOUND", "error": "mock"})


def _cleanup_lab(servers, works, created_databases, *, keep_on_failure):
    """Try every stop before removing any storage a server might still use."""
    stopped = False
    try:
        # ExitStack runs every callback even if a previous one raises.
        with ExitStack() as stopping:
            for hs in reversed(servers):
                stopping.callback(hs.stop)
        stopped = True
    finally:
        if not stopped or KEEP or (keep_on_failure and failures):
            if works:
                print("kept:", *works)
            if created_databases:
                print("kept databases:", *created_databases)
        else:
            with ExitStack() as cleanup:
                for work in reversed(works):
                    cleanup.callback(shutil.rmtree, work, ignore_errors=True)
                for database in reversed(created_databases):
                    cleanup.callback(drop_database, database)


@contextmanager
def single_server(peers, *, keep_on_failure=False, **config):
    """Own one lab server, its work directory and the database this run creates."""
    work = tempfile.mkdtemp(prefix="fedlab-")
    servers = []
    created_databases = []
    try:
        hs = Homeserver(work, peers, database=DATABASE, **config)
        if create_storage(hs, DATABASE) is not None:
            created_databases.append(DATABASE)
        servers.append(hs)
        yield hs
    finally:
        _cleanup_lab(servers, [work], created_databases, keep_on_failure=keep_on_failure)


def serve_url():
    """The homeserver URL for a script written against a running server (open registration):
    the URL given as its first argument, or else a throwaway server started here and put in
    as that argument, so the script's other arguments keep their places. The throwaway
    server is stopped, and its work directory and database removed, when the script exits;
    `--keep` keeps them."""
    args = [a for a in sys.argv[1:] if a != "--keep"]
    if args and args[0].startswith(("http://", "https://")):
        sys.argv[1:] = args
        return args[0].rstrip("/")
    if not os.path.exists(BINARY):
        raise SystemExit(f"{BINARY} missing: run cargo build first")
    with ExitStack() as stack:
        hs = stack.enter_context(single_server([Peer("unused")]))
        hs.start()
        # The calling script uses the server after this function returns.
        atexit.register(stack.pop_all().close)
    sys.argv[1:] = [hs.url] + args
    return hs.url


def run_pair(scenario, hs1_config="", hs2_config="", *, hs1_peers=(), sqlite_primary=False,
             primary_storage_url=None, configure=None):
    """Start two homeservers that federate with each other over plain HTTP, each with its own
    database, run `scenario(hs1, hs2)`, clean up and exit with the result. Their server names
    are `127.0.0.1:<federation port>`; `hsN_config` is appended to that server's
    configuration. HS1 may also federate with the mock servers in `hs1_peers`.
    `configure(hs1, hs2)` can add peers that depend on the assigned server names
    before either server starts.
    With sqlite_primary, HS1 uses a private SQLite file. With primary_storage_url, the
    caller owns HS1's database and its cleanup. Otherwise, and for HS2 always, the storage
    is that of ASAROTON_LAB_BACKEND (PostgreSQL by default)."""
    if sqlite_primary and primary_storage_url is not None:
        raise ValueError("specify only one primary database")
    if not os.path.exists(BINARY):
        raise SystemExit(f"{BINARY} missing: run cargo build first")
    works = []
    servers = []
    created_databases = []
    try:
        for n, config in enumerate((hs1_config, hs2_config), start=1):
            work = tempfile.mkdtemp(prefix=f"fedlab-hs{n}-")
            works.append(work)
            hs = Homeserver(work, [], server_name=None, database=f"{DATABASE}_hs{n}", extra_config=config)
            servers.append(hs)
            if n == 1 and sqlite_primary:
                hs.sqlite_file = Path(work) / "homeserver.sqlite"
                hs.sqlite_file.touch(mode=0o600, exist_ok=False)
            elif n == 1 and primary_storage_url is not None:
                hs.storage_url = primary_storage_url
            elif create_storage(hs, hs.database) is not None:
                created_databases.append(hs.database)
                if BACKEND == "postgres":
                    hs._pair_databases = created_databases
        hs1, hs2 = servers
        hs1.peers = [hs2, *hs1_peers]
        hs2.peers = [hs1]
        if configure is not None:
            configure(hs1, hs2)
        for hs in servers:
            hs.start()
        scenario(hs1, hs2)
    finally:
        _cleanup_lab(servers, works, created_databases, keep_on_failure=True)
    print("\nFAILED" if failures else "\nall passed")
    sys.exit(1 if failures else 0)


def run_pair_for_backend(scenario):
    """Select the primary's throwaway database with --sqlite or --mysql; the federating peer
    then uses ASAROTON_LAB_BACKEND's storage. Without either, both use that backend."""
    import argparse
    from mysql_lab import disposable_mysql

    parser = argparse.ArgumentParser()
    parser.add_argument('--keep', action='store_true', help='retain the work directories after the run')
    backends = parser.add_mutually_exclusive_group()
    backends.add_argument('--sqlite', action='store_true')
    backends.add_argument('--mysql', action='store_true')
    args = parser.parse_args()
    if args.mysql:
        with tempfile.TemporaryDirectory(prefix='asaroton-federation-mysql-') as directory:
            with disposable_mysql(Path(directory)) as db:
                db.sql('CREATE DATABASE primary_homeserver')
                run_pair(scenario, primary_storage_url=db.url('primary_homeserver'))
    else:
        run_pair(scenario, sqlite_primary=args.sqlite)


def run_lab(labels, scenario, federation_extra="", extra_config="", client_listener="", *, registration="enabled = true", binary=None):
    """Start mock peers named by `labels` and a homeserver, run `scenario(hs, peers)`, clean up
    and exit with the result. `binary`: the build that the homeserver begins with, if that is
    another: an older one does not start on a database that this one has had."""
    if not os.path.exists(BINARY):
        raise SystemExit(f"{BINARY} missing: run cargo build first")
    peers = {label: Peer(label) for label in labels}
    with single_server(list(peers.values()), keep_on_failure=True, federation_extra=federation_extra,
                       extra_config=extra_config, client_listener=client_listener) as hs:
        hs.start(registration=registration, binary=binary)
        scenario(hs, peers)
    print("\nFAILED" if failures else "\nall passed")
    sys.exit(1 if failures else 0)
