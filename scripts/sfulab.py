"""An SFU for the labs that look at what Asaroton does with calls.

`Sfu` answers the few calls of LiveKit's room API that Asaroton makes and sends its webhooks when
the test says so, so that the order of events is the test's to choose. `in_process()` is the
configuration for the SFU in Asaroton's own process instead, and `signal()` connects to that one as
a client that gets no media. `Call` and `Member` are a call in a room and somebody in it.
"""
import base64, hashlib, hmac, json, os, re, socket, threading, time, urllib.error, urllib.parse, urllib.request
from http.server import BaseHTTPRequestHandler

from fedlab import check, free_port, lab_http_server, wait_for

# A throwaway key for the labs' own SFUs, which listen on 127.0.0.1 only: public, for these tests
# only (as in scripts/fedrtctest.py).
LK_KEY, LK_SECRET = "APISXUj3b3J5g32", "MD6h9BYv5sqtN6Ao4JWpTiHXhXMdOO5juiYmfaTqqsI"
PREFIX = "/_matrix/client/unstable/io.element.msc4195/rtc/livekit"
CALL_SLOT = "m.call#room"
TYPE = "org.matrix.msc3401.call.member"
HOUR = 3_600_000
# In which a leave that the SFU's event sends has long gone out.
AT_ONCE = 2


def q(text):
    return urllib.parse.quote(text, safe="")


def in_process():
    """The configuration of the SFU in Asaroton's process."""
    udp = free_port()
    return f"""
[rtc.livekit]
in_process = true
api_key = "{LK_KEY}"
api_secret = "{LK_SECRET}"
[rtc.livekit.sfu]
bind = "127.0.0.1"
port = {free_port()}
tcp_port = {free_port()}
udp_ports = [{udp}, {udp + 9}]
external_ip = false
"""


def b64url(raw):
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode()


def hashed(parts):
    """How MSC4195 makes the name of a LiveKit room or participant."""
    return base64.b64encode(hashlib.sha256(json.dumps(parts, separators=(",", ":")).encode()).digest()).rstrip(b"=").decode()


def lk_room(room_id, slot=CALL_SLOT):
    return hashed([room_id, slot])


def webhook(hs, kind, room, identity=None, *, reason=None, room_end_reason=None):
    """One of LiveKit's webhooks, signed as LiveKit signs it. Gives the status of the answer."""
    event = {"event": kind, "room": {"name": room}, "id": f"EV_{os.urandom(6).hex()}", "createdAt": str(int(time.time()))}
    if identity is not None:
        event["participant"] = {"sid": f"PA_{os.urandom(6).hex()}", "identity": identity, "state": "ACTIVE"}
        if reason is not None:
            event["participant"]["disconnectReason"] = reason
    if room_end_reason is not None:
        event["roomEndReason"] = room_end_reason
    body = json.dumps(event).encode()
    now = int(time.time())
    claims = {"iss": LK_KEY, "nbf": now, "exp": now + 60, "sha256": base64.b64encode(hashlib.sha256(body).digest()).decode()}
    head = b64url(b'{"alg":"HS256","typ":"JWT"}') + "." + b64url(json.dumps(claims).encode())
    jwt = head + "." + b64url(hmac.new(LK_SECRET.encode(), head.encode(), hashlib.sha256).digest())
    r = urllib.request.Request(hs.url + PREFIX + "/sfu_webhook", data=body, method="POST")
    r.add_header("Authorization", "Bearer " + jwt)
    r.add_header("Content-Type", "application/webhook+json")
    try:
        with urllib.request.urlopen(r, timeout=30) as resp:
            return resp.status
    except urllib.error.HTTPError as e:
        return e.code


def signal(hs, token):
    """A client's signalling connection to the SFU in Asaroton's process, made with a token of
    `get_token`. The participant is in the room (joining) for as long as the socket is open."""
    s = socket.create_connection(("127.0.0.1", hs.client_port), timeout=10)
    query = urllib.parse.urlencode({"access_token": token, "auto_subscribe": "1", "sdk": "python", "version": "1.0.0", "protocol": "15"})
    s.sendall((f"GET {PREFIX}/signal/rtc?{query} HTTP/1.1\r\nHost: 127.0.0.1:{hs.client_port}\r\nUpgrade: websocket\r\n"
               f"Connection: Upgrade\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: {base64.b64encode(os.urandom(16)).decode()}\r\n\r\n").encode())
    answer = s.recv(4096)
    if not answer.startswith(b"HTTP/1.1 101"):
        raise RuntimeError(f"signalling refused: {answer[:300]!r}")
    return s


class Sfu:
    """An SFU beside the server, of which the test says who is in it."""

    def __init__(self):
        self.lock = threading.Lock()
        # LiveKit room -> identity -> state, as ListParticipants gives them.
        self.rooms = {}
        # Every call of the room API: (method, body).
        self.calls = []
        self.down = False
        # LiveKit rooms for which it answers with an error.
        self.broken = set()
        # Seconds that an answer to ListParticipants takes.
        self.slow = 0
        sfu = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args):
                pass

            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers.get("Content-Length") or 0)) or b"{}")
                m = re.match(r"/twirp/livekit\.RoomService/(\w+)$", self.path)
                method = m.group(1) if m else ""
                with sfu.lock:
                    sfu.calls.append((method, body))
                    down, slow = sfu.down, sfu.slow
                    if down:
                        status, answer = 503, {"code": "unavailable", "msg": "mock"}
                    else:
                        status, answer = sfu.answer(method, body)
                if slow and method == "ListParticipants":
                    time.sleep(slow)
                raw = json.dumps(answer).encode()
                try:
                    self.send_response(status)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(raw)))
                    self.end_headers()
                    self.wfile.write(raw)
                except (BrokenPipeError, ConnectionResetError):
                    pass  # the server gave up waiting or was stopped

        self.httpd = lab_http_server(Handler)
        self.httpd.daemon_threads = True
        threading.Thread(target=self.httpd.serve_forever, daemon=True).start()
        self.config = f"""
[rtc.livekit]
url = "ws://127.0.0.1:{self.httpd.server_address[1]}"
api_key = "{LK_KEY}"
api_secret = "{LK_SECRET}"
"""

    def answer(self, method, body):
        if method == "CreateRoom":
            self.rooms.setdefault(body["name"], {})
            return 200, {"name": body["name"]}
        if method == "ListParticipants":
            if body["room"] in self.broken:
                return 500, {"code": "internal", "msg": "mock"}
            # LiveKit gives an empty list for a room that it does not know.
            return 200, {"participants": [{"identity": i, "state": s} for i, s in self.rooms.get(body["room"], {}).items()]}
        if method == "RemoveParticipant":
            if self.rooms.get(body["room"], {}).pop(body["identity"], None) is None:
                return 404, {"code": "not_found", "msg": "participant does not exist"}
            return 200, {}
        return 404, {"code": "bad_route", "msg": "mock"}

    def count(self, method):
        with self.lock:
            return sum(1 for m, _ in self.calls if m == method)

    def put(self, room, identity, state="ACTIVE"):
        with self.lock:
            self.rooms.setdefault(room, {})[identity] = state

    def take(self, room, identity):
        with self.lock:
            self.rooms.get(room, {}).pop(identity, None)


class Call:
    """A room, somebody who may send its state events, and an SFU."""

    def __init__(self, hs, user, token, sfu=None):
        self.hs, self.user, self.token, self.sfu = hs, user, token, sfu
        self.room = self.request("POST", "v3/createRoom", {"preset": "public_chat", "room_version": "11"})["room_id"]
        self.lk_room = lk_room(self.room)
        transports = self.request("GET", "v1/rtc/transports")["rtc_transports"]
        self.url = next(t["url"] for t in transports if t["url"].startswith("ws"))
        self.txn = 0

    def request(self, method, path, body=None):
        status, answer = self.hs.req(method, "/_matrix/client/" + path, body, self.token)
        assert status == 200, (method, path, status, answer)
        return answer

    def rtc(self, endpoint, name, **more):
        st, r = self.hs.req("POST", f"{PREFIX}/{endpoint}", {"url": self.url, "room_id": self.room, "slot_id": CALL_SLOT, "member_id": name, **more}, self.token)
        assert st == 200, (endpoint, st, r)
        return r

    def scheduled(self):
        return {e["delay_id"] for e in self.request("GET", "unstable/org.matrix.msc4140/delayed_events")["delayed_events"]}

    def member(self, name, **more):
        return Member(self, name, **more)


class Member:
    """One member of the call: its event in the room, and its sessions in the SFU."""

    def __init__(self, call, name, delay=HOUR):
        self.call, self.name = call, name
        self.key = f"_{call.user}_{name}"
        self.identity = hashed([call.user, name])
        self.leaves = []
        self.token()
        call.request("PUT", f"v3/rooms/{q(call.room)}/state/{TYPE}/{q(self.key)}", {"application": "m.call"})
        self.delegate(delay)

    def token(self):
        return self.call.rtc("get_token", self.name)["jwt"]

    def delegate(self, delay=HOUR, after=0):
        """Schedules a leave and hands it to the server `after` that many seconds."""
        call = self.call
        call.txn += 1
        delay_id = call.request("PUT", f"unstable/org.matrix.msc4140/rooms/{q(call.room)}/delayed_event/{TYPE}/t{call.txn}",
                                {"delay_ms": delay, "state_key": self.key, "content": {}})["delay_id"]
        time.sleep(after)
        call.rtc("delegate_delayed_leave", self.name, delay_id=delay_id)
        self.leaves.append(delay_id)

    def joins(self):
        self.call.sfu.put(self.call.lk_room, self.identity)
        assert webhook(self.call.hs, "participant_joined", self.call.lk_room, self.identity) == 200

    def session_ends(self, reason, kind="participant_left", *, stands=False):
        """A session is over; `stands`: another one of the same participant is in the SFU."""
        if not stands:
            self.call.sfu.take(self.call.lk_room, self.identity)
        assert webhook(self.call.hs, kind, self.call.lk_room, self.identity, reason=reason) == 200

    def listed(self):
        """Whether the call's member list still has it."""
        return self.call.request("GET", f"v3/rooms/{q(self.call.room)}/state/{TYPE}/{q(self.key)}") != {}

    def leaves_within(self, seconds, what):
        started = time.time()
        gone = wait_for(lambda: not self.listed(), seconds)
        check(gone, f"{what} ({time.time() - started:.1f} s)")

    def stays(self, what, seconds=AT_ONCE):
        check(not wait_for(lambda: not self.listed(), seconds, 0.25), what)
