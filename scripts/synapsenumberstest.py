#!/usr/bin/env python3
"""Numbers that canonical JSON does not have, from a real Synapse.

A request between servers is signed over canonical JSON, which has integers up to 2^53 - 1. Synapse
passes on what its users write, also fractions and larger numbers, and signs those as it writes
them. A real Synapse in a container and this server are in rooms of versions 11 and 4 together. A
user there sends a to-device message, or an event into the older room, with such a number, and then
an ordinary message into the newer room:

  * the ordinary message arrives at once, and Synapse has to send nothing twice;
  * the to-device message arrives with the number as it was sent;
  * the event arrives in its redacted form;
  * a to-device message of 3000 levels is left out, and what is sent after it arrives;
  * so does what is sent after the device keys of 9 MB of five devices.

Needs Docker with the image of Synapse and `openssl`, without which it is skipped (exit code 77),
and what scripts/fedlab.py needs. Takes about a minute. SYNAPSE_IMAGE names another Synapse.

Usage: scripts/synapsenumberstest.py [--keep]
"""
import http.client, json, re, socketserver, subprocess, sys, tempfile, threading, time, urllib.error, urllib.parse, urllib.request, uuid
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler
from pathlib import Path

from nacl.exceptions import BadSignatureError
from nacl.signing import SigningKey, VerifyKey

import fedlab
import importsynapsetest as synapse_lab
from fedlab import check, free_port, single_server, unb64, wait_for

API = "/_matrix/client/v3"
q = lambda s: urllib.parse.quote(s, safe="")


class Between:
    """Passes on what Synapse asks this server, and keeps it: `(time, path, authorization, body,
    status, answer)`."""

    def __init__(self, hs):
        self.seen, self.port, self.wait = [], hs.fed_port, 0  # seconds before a transaction goes on
        between = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"
            address_string = lambda self: "synapse"
            log_message = lambda self, *args: None

            def do_GET(self):
                body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
                if "/v1/send/" in self.path:
                    time.sleep(between.wait)
                there = http.client.HTTPConnection("127.0.0.1", between.port, timeout=120)
                there.request(self.command, self.path, body or None, {k: v for k, v in self.headers.items() if k.lower() in ("authorization", "content-type", "host")})
                answer = there.getresponse()
                raw = answer.read()
                between.seen.append((time.time(), self.path, self.headers.get("Authorization"), body, answer.status, raw))
                self.send_response(answer.status)
                self.send_header("Content-Type", answer.headers.get("Content-Type") or "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            do_PUT = do_POST = do_GET

        self.httpd = type("Httpd", (), {"RequestHandlerClass": Handler})

    def sent(self, since=0):
        return [s for s in self.seen[since:] if s[1].startswith("/_matrix/federation/v1/send/")]


@contextmanager
def synapse(data, between):
    """A Synapse whose name is an address that this server reaches, and which reaches this one."""
    port, tag = free_port(), f"asaroton-numbers-{uuid.uuid4().hex[:8]}"
    name = f"127.0.0.1:{port}"
    config = synapse_lab.CONFIG.replace('"import.test"', f'"{name}"')
    config = re.sub(r"(?ms)^database:.*?^media_store_path", "database: {name: sqlite3, args: {database: /tmp/synapse.db}}\nmedia_store_path", config)
    config = re.sub(r"(?m)^app_service_config_files.*\n", "", config)
    (data / "homeserver.yaml").write_text(config)
    (data / "media_store").mkdir()
    subprocess.run(["docker", "run", "--rm", "--mount", f"type=bind,source={data},target=/data", "--entrypoint", "python3", synapse_lab.IMAGE,
                    "-c", "import secrets, base64; open('/data/signing.key', 'w').write('ed25519 a_lab ' + base64.b64encode(secrets.token_bytes(32)).decode().rstrip('=') + '\\n')"], check=True)
    with synapse_lab.within_reach(between, data):
        container = synapse_lab.docker(
            "run", "--detach", "--name", tag, "--publish", f"127.0.0.1:{port}:8008",
            "--mount", f"type=bind,source={data},target=/data", "--env", "UID=0", "--env", "GID=0",
            "--env", "SYNAPSE_CONFIG_PATH=/data/homeserver.yaml", synapse_lab.IMAGE)
        try:
            server = synapse_lab.Synapse(f"http://127.0.0.1:{port}", None, container)
            server.name, server.port = name, port
            if not wait_for(server.up, 90, 0.5):
                print(synapse_lab.docker("logs", "--tail", "40", container))
                raise SystemExit("Synapse did not start")
            synapse_lab.docker("exec", "--detach", container, "python3", "/data/relay.py", str(between.port))
            assert wait_for((data / "relay.ready").exists, 30, 0.1), "the relay to this server did not start"
            yield server
        except BaseException:
            print(subprocess.run(["docker", "logs", "--tail", "15", container], capture_output=True, text=True).stderr)
            raise
        finally:
            subprocess.run(["docker", "rm", "--force", "--volumes", container], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def raw_request(server, method, path, body, token):
    """A request with this very text as its body."""
    request = urllib.request.Request(server.url + path, body.encode(), {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}, method=method)
    try:
        with urllib.request.urlopen(request, timeout=30) as r:
            return r.status, json.loads(r.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"{}")


def signed_text(name, destination, method, path, body):
    """The text that a request is signed over when its body is canonical JSON already."""
    said = lambda text: json.dumps(text, ensure_ascii=False)
    return b'{"content":' + body + f',"destination":{said(destination)},"method":{said(method)},"origin":{said(name)},"uri":{said(path)}}}'.encode()


def run(hs):
    between = Between(hs)
    with tempfile.TemporaryDirectory(prefix="synapsenumbers-") as folder, synapse(Path(folder), between) as there:
        verify = VerifyKey(SigningKey(unb64((Path(folder) / "signing.key").read_text().split()[2])).verify_key.encode())
        # A homeserver takes its peers from its configuration, so it starts again with this one.
        hs.stop()
        hs.peers = [there]
        hs.start()
        alice, a = hs.register("alice")
        sam, s = there.register("sam")
        device = hs.req("GET", f"{API}/account/whoami", None, a)[1]["device_id"]
        rooms = {}
        for version in ("11", "4"):
            st, r = hs.req("POST", f"{API}/createRoom", {"preset": "public_chat", "room_version": version}, a)
            assert st == 200, r
            rooms[version] = r["room_id"]
            st, r = there.req("POST", f"{API}/join/{q(rooms[version])}?server_name={q(hs.name)}&via={q(hs.name)}", {}, s)
            assert st == 200, (version, st, r)
        since, inbox = None, []

        def sync():
            nonlocal since
            st, r = hs.req("GET", f"{API}/sync?timeout=0" + (f"&since={q(since)}" if since else ""), None, a)
            assert st == 200, r
            since = r["next_batch"]
            inbox.extend(r.get("to_device", {}).get("events", []))

        def here(room, event_id):
            st, r = hs.req("GET", f"{API}/rooms/{q(room)}/event/{q(event_id)}", None, a)
            return r["content"] if st == 200 else None

        def send(room, body):
            st, r = there.req("PUT", f"{API}/rooms/{q(rooms[room])}/send/m.room.message/{uuid.uuid4().hex}", {"msgtype": "m.text", "body": body}, s)
            assert st == 200, r
            return r["event_id"]

        def signatures(sent):
            """Whether Synapse signed these transactions over the text that it sent."""
            right = 0
            for _, path, authorization, body, *_ in sent:
                try:
                    verify.verify(signed_text(there.name, hs.name, "PUT", path, body), unb64(re.search(r'sig="([^"]+)"', authorization)[1]))
                    right += 1
                except BadSignatureError:
                    pass
            return right == len(sent) > 0

        # What Synapse takes from its users, and what it writes for it.
        for number, written in (("1", "1"), ("1.5", "1.5"), ("9007199254740992", None), ("9223372036854775809", None), ("1e3", "1000.0"), ("-0.0", None)):
            written = written or number
            for how in ("a to-device message", "an event in a room of version 4"):
                began, mark = len(between.seen), uuid.uuid4().hex
                if how.startswith("an"):
                    st, r = raw_request(there, "PUT", f"{API}/rooms/{q(rooms['4'])}/send/m.room.message/{mark}", f'{{"msgtype":"m.text","body":"{mark}","n":{number}}}', s)
                else:
                    st, r = raw_request(there, "PUT", f"{API}/sendToDevice/org.example.number/{mark}", f'{{"messages":{{"{alice}":{{"{device}":{{"mark":"{mark}","n":{number}}}}}}}}}', s)
                assert st == 200, r
                time.sleep(1)
                start, after = time.time(), send("11", f"after {number}")
                arrived = wait_for(lambda: here(rooms["11"], after), 30, 0.1)
                sent = between.sent(began)
                check(arrived and all(status == 200 for *_, status, _ in sent), f"{how} with {number}: what is sent after it arrives ({time.time() - start:.1f} s, {[x[4] for x in sent]})")
                check(any(f'"n":{written}'.encode() in x[3] for x in sent) and signatures(sent), "Synapse signs the number as it writes it")
                sync()
                if how.startswith("an"):
                    got = here(rooms["4"], r["event_id"])
                    check(got == ({"msgtype": "m.text", "body": mark, "n": 1} if number == "1" else OLD_EVENT), f"the event is here as {got}")
                else:
                    got = [e["content"]["n"] for e in inbox if e["content"].get("mark") == mark]
                    check(got == [json.loads(number)], f"the message arrives with it ({got})")

        began, mark, nested = len(between.seen), uuid.uuid4().hex, "[" * 3000 + "]" * 3000
        st, r = raw_request(there, "PUT", f"{API}/sendToDevice/org.example.deep/{mark}", f'{{"messages":{{"{alice}":{{"{device}":{{"mark":"{mark}","n":{nested}}}}}}}}}', s)
        assert st == 200, r
        time.sleep(1)
        start, after = time.time(), send("11", "after what is nested deep")
        arrived = wait_for(lambda: here(rooms["11"], after), 30, 0.1)
        sent = between.sent(began)
        check(arrived and all(status == 200 for *_, status, _ in sent), f"a to-device message of 3000 levels: what is sent after it arrives ({time.time() - start:.1f} s, {[x[4] for x in sent]})")
        check(any(nested.encode() in x[3] for x in sent) and signatures(sent), "Synapse passed it on as it was")
        sync()
        check(not any(e["content"].get("mark") == mark for e in inbox), "the message is left out")

        # Synapse takes device keys of any size, and sends those of all devices together.
        devices = [(there.req("GET", f"{API}/account/whoami", None, s)[1]["device_id"], s)]
        for _ in range(4):
            st, r = there.req("POST", f"{API}/login", {"type": "m.login.password", "identifier": {"type": "m.id.user", "user": "sam"}, "password": "pwpwpwpw"})
            assert st == 200, r
            devices.append((r["device_id"], r["access_token"]))
        began, between.wait = len(between.seen), 15
        for name, token in devices:
            keys = "".join(f'"{kind}:{name}":"{"A" * 43}",' for kind in ("curve25519", "ed25519"))[:-1]
            st, r = raw_request(there, "POST", f"{API}/keys/upload", f'{{"device_keys":{{"algorithms":[],"device_id":"{name}","keys":{{{keys}}},"n":"{"x" * 9_000_000}","signatures":{{}},"user_id":"{sam}"}}}}', token)
            assert st == 200, r
        after = send("11", "after the device keys")
        arrived = wait_for(lambda: here(rooms["11"], after), 120, 0.5)
        between.wait = 0
        # What was sent is noted when it is answered, which may be after the message is here.
        wait_for(lambda: any(b"after the device keys" in x[3] for x in between.sent(began)), 60)
        sent = between.sent(began)
        largest = max((len(x[3]) for x in sent), default=0)
        check(largest > 30_000_000, f"five devices with keys of 9 MB come in a transaction of {largest / 1e6:.0f} MB")
        check(arrived and all(status == 200 for *_, status, _ in sent), f"what is sent after them arrives ({[(len(x[3]), x[4]) for x in sent]})")


# What is here of an event with such a number.
OLD_EVENT = {}


def missing():
    """What this lab cannot do without and does not find, or None."""
    for what, command in (("Docker", ["docker", "info"]), (f"the image {synapse_lab.IMAGE}", ["docker", "image", "inspect", synapse_lab.IMAGE]), ("openssl", ["openssl", "version"])):
        try:
            if subprocess.run(command, capture_output=True, timeout=30).returncode == 0:
                continue
        except (OSError, subprocess.TimeoutExpired):
            pass
        return what


if __name__ == "__main__":
    if gone := missing():
        print(f"skipped: {gone} is not there")
        sys.exit(fedlab.SKIPPED)
    # Synapse finds this server by its name: its address.
    with single_server([], keep_on_failure=True, server_name=None) as hs:
        hs.start()
        run(hs)
    print("\nFAILED" if fedlab.failures else "\nall passed")
    sys.exit(1 if fedlab.failures else 0)
