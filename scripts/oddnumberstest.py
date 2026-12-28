#!/usr/bin/env python3
"""A number that canonical JSON does not have holds up nothing else of a transaction.

A request between servers is signed over canonical JSON, which has integers up to 2^53 - 1. A
server that passes on what its users write can send fractions and larger numbers too, signed as it
writes them. On a throwaway server with a mock homeserver:

  * a to-device message with such a number arrives with it, and one with a number that cannot be
    stored is left out alone; what else is in the transaction arrives;
  * of the events in a transaction only those with such a number are left out;
  * so are presence, receipts, typing and device lists with one, if they are of no use then;
  * the signature counts as ever: over another number, by another key or for another path it is
    refused (401), and so is a transaction with a key twice in an object (400);
  * a join with such a number is refused, as before (400).

Needs what scripts/fedlab.py needs. Takes about ten seconds. `scripts/synapsenumberstest.py` does
this with a real Synapse.

Usage: scripts/oddnumberstest.py [--keep]
"""
import json, time, urllib.error, urllib.parse, urllib.request, uuid

from nacl.signing import SigningKey

from fedlab import b64, canonical, check, run_lab, signed_event

API, FED = "/_matrix/client/v3", "/_matrix/federation/v1"
q = lambda s: urllib.parse.quote(s, safe="")


class Sender:
    """Another server with a user, mallory, in a room of version 11 of alice's here. It writes its
    transactions as text, so that anything can be in them."""

    def __init__(self, hs, far):
        self.hs, self.far = hs, far
        self.alice, self.token = hs.register("alice")
        self.device = hs.req("GET", f"{API}/account/whoami", None, self.token)[1]["device_id"]
        st, r = hs.req("POST", f"{API}/createRoom", {"preset": "public_chat", "room_version": "11"}, self.token)
        assert st == 200, r
        self.room, self.since = r["room_id"], None
        self.mallory = far.join(hs.fed, self.room, "mallory")
        state = {(e["type"], e["state_key"]): e["event_id"] for e in hs.req("GET", f"{API}/rooms/{q(self.room)}/state", None, self.token)[1]}
        self.auth = [state[k] for k in (("m.room.create", ""), ("m.room.power_levels", ""), ("m.room.member", self.mallory))]
        self.last = hs.req("GET", f"{API}/rooms/{q(self.room)}/messages?dir=b&limit=1", None, self.token)[1]["chunk"][0]["event_id"]
        self.synced()

    def message(self, content, **more):
        """An event of mallory's, which follows on the last one that was taken."""
        return signed_event(self.far.name, self.far.key, "ed25519:k1", {
            "type": "m.room.message", "room_id": self.room, "sender": self.mallory, "content": content, "prev_events": [self.last],
            "auth_events": self.auth, "depth": 50, "origin_server_ts": int(time.time() * 1000), **more})

    def text(self, pdus=(), edus=(), **more):
        """The body of a transaction in canonical JSON; its parts are texts or values."""
        part = lambda p: p if isinstance(p, str) else canonical(p).decode()
        fields = {"origin": self.far.name, "origin_server_ts": int(time.time() * 1000), **more}
        lists = {"edus": f"[{','.join(map(part, edus))}]", "pdus": f"[{','.join(map(part, pdus))}]"}
        return "{" + ",".join(f'"{k}":{v}' for k, v in sorted(({k: json.dumps(v) for k, v in fields.items()} | lists).items())) + "}"

    def put(self, signed, sent=None, key=None, path=None, signed_path=None):
        """Sends a request that is signed over the text `signed`, with `sent` as its body."""
        far, path = self.far, path or f"{FED}/send/{uuid.uuid4().hex}"
        said = f'{{"content":{signed},"destination":"{far.destination}","method":"PUT","origin":"{far.name}","uri":{json.dumps(signed_path or path)}}}'
        request = urllib.request.Request(self.hs.fed + path, (sent or signed).encode(), method="PUT", headers={
            "Content-Type": "application/json",
            "Authorization": f'X-Matrix origin="{far.name}",destination="{far.destination}",key="ed25519:k1",sig="{b64((key or far.key).sign(said.encode()).signature)}"'})
        try:
            with urllib.request.urlopen(request, timeout=120) as r:
                return r.status, json.loads(r.read())
        except urllib.error.HTTPError as e:
            return e.code, json.loads(e.read() or b"{}")

    def direct(self, content, kind="org.example.number"):
        """The text of a to-device message for alice's device, with this text as its content."""
        return f'{{"content":{{"message_id":"{uuid.uuid4().hex}","messages":{{"{self.alice}":{{"{self.device}":{content}}}}},"sender":"{self.mallory}","type":"{kind}"}},"edu_type":"m.direct_to_device"}}'

    def synced(self):
        """The contents of the to-device messages that came since the last look, with their numbers
        as they stand in the answer."""
        contents = []
        while True:
            request = urllib.request.Request(f"{self.hs.url}{API}/sync?timeout=0" + (f"&since={q(self.since)}" if self.since else ""), headers={"Authorization": f"Bearer {self.token}"})
            with urllib.request.urlopen(request, timeout=60) as r:
                got = json.loads(r.read(), parse_float=lambda n: f"float {n}", parse_int=lambda n: f"int {n}")
            self.since = got["next_batch"]
            new = [e["content"] for e in got.get("to_device", {}).get("events", [])]
            if not new:
                return contents
            contents += new

    def here(self, event_id):
        st, r = self.hs.req("GET", f"{API}/rooms/{q(self.room)}/event/{q(event_id)}", None, self.token)
        return r["content"] if st == 200 else None

    def beside(self, what, pdus=(), edus=()):
        """Sends these parts with an event and a to-device message behind them, which are to
        arrive. Returns the contents of the other to-device messages that did."""
        event_id, event = self.message({"msgtype": "m.text", "body": f"beside {what}"})
        st, r = self.put(self.text([*pdus, event], [*edus, self.direct('{"mark":"after"}')]))
        got = self.synced()
        taken = st == 200 and r["pdus"].get(event_id) == {} and self.here(event_id) is not None
        check(taken and {"mark": "after"} in got, f"beside {what}: the next event and message arrive ({st}, {str(r)[:200]})")
        if taken:
            self.last = event_id
        return [c for c in got if c != {"mark": "after"}]


def run(hs, peers):
    far = peers["far"]
    sender = Sender(hs, far)
    text, put, direct, synced, here, message = sender.text, sender.put, sender.direct, sender.synced, sender.here, sender.message
    room, mallory = sender.room, sender.mallory

    print("-- to-device messages")
    for number, arrives in (("1.5", ["float 1.5"]), ("-0.000125", ["float -0.000125"]), ("9007199254740992", ["int 9007199254740992"]),
                            ("-9223372036854775808", ["int -9223372036854775808"]), ("9223372036854775809", ["int 9223372036854775809", "float 9.223372036854776e18", "float 9.223372036854775809e18"]),
                            ("1000.0", ["float 1000.0", "int 1000"]), ("1e3", ["float 1000.0", "int 1000"]), ("1E+3", ["float 1000.0", "int 1000"]), ("-0.0", ["float -0.0", "int 0", "float 0.0", "int -0"]),
                            ("1e300", None), ("1e-300", None), ("1E400", None)):
        got = sender.beside(number, edus=[direct(f'{{"n":[{number}]}}')])
        numbers = [c["n"][0] for c in got]
        check(numbers in [[n] for n in arrives] if arrives else numbers == [], f"the message with {number} {'arrives as ' + str(numbers) if arrives else 'does not'} ({numbers})")

    print("-- keys, texts and spaces")
    odd = '{"\\u0062":1.5,"a":"\\u00e9 \\/ \\t \\u0001 \U0001f600","\U0001f600":2,"\\uffff":3}'
    in_order = '{"a":"\u00e9 / \\t \\u0001 \U0001f600","b":1.5,"\uffff":3,"\U0001f600":2}'
    signed = text([], [direct(in_order)])
    # Spaces only between the parts of it: a name of a server has a colon too.
    sent = signed.replace(in_order, odd).replace('":', '" : ').replace(",\"", " ,\n\t\"")
    st, r = put(signed, sent)
    check(st == 200 and len(synced()) == 1, f"a body in another order, with escapes and spaces, has the signature of its canonical form ({st}, {r})")

    print("-- events")
    odd_id, odd_event = message({"msgtype": "m.text", "body": "odd", "n": 1.5})
    sender.beside("an event with a fraction", [odd_event])
    check(not here(odd_id), "that is left out of a room of version 11")

    print("-- other EDUs")
    now = int(time.time() * 1000)
    others = [
        {"edu_type": "m.presence", "content": {"push": [{"user_id": mallory, "presence": "online", "last_active_ago": 1.5}]}},
        {"edu_type": "m.receipt", "content": {room: {"m.read": {mallory: {"data": {"ts": now + 0.5}, "event_ids": [sender.last]}}}}},
        {"edu_type": "m.typing", "content": {"room_id": room, "user_id": mallory, "typing": True, "n": 1.5}},
        {"edu_type": "m.device_list_update", "content": {"user_id": mallory, "device_id": "D", "stream_id": 1.5, "prev_id": []}},
        {"edu_type": "m.device_list_update", "content": {"user_id": mallory, "device_id": "D", "stream_id": 5, "prev_id": [], "keys": {
            "user_id": mallory, "device_id": "D", "algorithms": [], "keys": {}, "signatures": {}, "n": 1.5}}},
        {"edu_type": "m.signing_key_update", "content": {"user_id": mallory, "master_key": {"user_id": mallory, "usage": ["master"], "keys": {"ed25519:" + "A" * 43: "A" * 43}, "n": 1.5}}},
        {"edu_type": "org.example.unknown", "content": {"n": 1.5}},
    ]
    for edu in others:
        sender.beside(f"{edu['edu_type']} with a fraction", edus=[edu])

    print("-- the signature")
    good = text([], [direct('{"n":1.5}')])
    for what, status, request in (
            ("over another number", 401, dict(signed=good.replace("1.5", "2.5"), sent=good)),
            ("over the same number in other digits", 401, dict(signed=good.replace("1.5", "1.50"), sent=good)),
            ("over the text with its spaces", 401, dict(signed=good.replace("1.5", " 1.5"))),
            ("by another key", 401, dict(signed=good, key=SigningKey.generate())),
            ("for another path", 401, dict(signed=good, signed_path=f"{FED}/send/another")),
            ("over an object with a key twice", 400, dict(signed=good.replace('"n":1.5', '"n":1.5,"n":2.5'))),
            ("over what is no JSON", 400, dict(signed=good + "}")),
            ("over JSON that is nested too deep", 400, dict(signed=good.replace("1.5", "[" * 121 + "1.5" + "]" * 121)))):
        st, r = put(**request)
        check(st == status and synced() == [], f"{what}: refused ({st}, {r.get('errcode')} {r.get('error', '')[:90]})")
    st, r = put(good.replace("1.5", "[" * 120 + "1.5" + "]" * 120))
    check(st == 200 and len(synced()) == 1, f"just within that depth it is not ({st}, {r})")

    print("-- a join")
    user, join_id, join = far.make_join_event(hs.fed, room, "eve")
    for field in ("hashes", "signatures"):
        join.pop(field)
    join["content"]["n"] = 1.5
    join_id, join = signed_event(far.name, far.key, "ed25519:k1", join)
    path = f"/_matrix/federation/v2/send_join/{q(room)}/{q(join_id)}"
    st, r = put(canonical(join).decode(), path=path)
    check(st == 400 and r["errcode"] == "M_BAD_JSON", f"with a fraction is refused ({st}, {r})")

    large = text([], [direct('{"n":1.5}') for _ in range(90)] + [{"edu_type": "org.example.unknown", "content": {"n": "x" * 18_000_000}}])
    start = time.time()
    st, r = put(large)
    took, arrived = time.time() - start, len(synced())
    check(st == 200 and arrived == 90, f"a transaction of {len(large) // 1000} kB with such numbers is taken in {took:.1f} s ({st}, {arrived} messages)")


if __name__ == "__main__":
    run_lab(["far"], run)
