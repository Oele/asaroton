#!/usr/bin/env python3
"""What one other server can make this one hold.

A server decides for itself how large and how many the things are that it sends. On a throwaway
server with two mock homeservers, `member` (with a user in a room here) and `outsider` (without):

  * a key document is stored once for each key in it: one with a few keys is taken, one with a
    thousand is not, and a server that comes with new keys each time is limited as well;
  * a to-device message for all of a user's devices is taken, but not one larger than an event
    may be, or with a very long type;
  * presence of users nobody here shares a room with is taken in up to a number; users in a room
    here are taken in beyond that;
  * a request of a server is limited in size, and in what it takes in memory, before its
    signature is checked, and the request for a call token comes from a known server;
  * large requests that do not end leave no room for more of them, while small ones are answered;
  * an event over 64 KiB is refused and not stored, whatever makes it that large;
  * what another server writes in an event's `unsigned` does not reach clients;
  * answers to `/state_ids` that repeat one ID a million times are not kept;
  * a message with a very long `rel_type` is taken, and so is the message after it.

Needs what scripts/fedlab.py needs. Takes about a minute.

Usage: scripts/serverlimitstest.py
"""
import inspect, json, pathlib, random, re, select, socket, string, time, urllib.error, urllib.parse, urllib.request

import fedlab
from fedlab import b64, check, query, run_lab, signed_event, wait_for
from nacl.signing import SigningKey

MIB = 1024 * 1024
PASSWORD = re.search(r'"password": "([^"]+)"', inspect.getsource(fedlab.Homeserver.register)).group(1)


def q(text):
    return urllib.parse.quote(text, safe="")


def run(hs, peers):
    outsider, member = peers["outsider"], peers["member"]
    alice, a = hs.register("alice")

    def memory(what):
        for line in open(f"/proc/{hs.proc.pid}/status"):
            if line.startswith(what):
                return int(line.split()[1]) / 1024

    def room(preset):
        st, r = hs.req("POST", "/_matrix/client/v3/createRoom", {"preset": preset, "room_version": "11"}, a)
        assert st == 200, (st, r)
        return r["room_id"]

    def event(server, room_id, sender, kind, content, prev, auth, **more):
        return signed_event(server.name, server.key, "ed25519:k1", {
            "type": kind, "room_id": room_id, "sender": sender, "content": content, "prev_events": prev,
            "auth_events": auth, "depth": 100, "origin_server_ts": int(time.time() * 1000), **more})

    def send(server, pdus=(), edus=(), **more):
        return server.fed(hs.fed, "PUT", f"/_matrix/federation/v1/send/{time.time_ns()}",
                          {"origin": server.name, "origin_server_ts": int(time.time() * 1000), "pdus": list(pdus), "edus": list(edus), **more})

    def stored(ids):
        [[rows]] = query("SELECT count(*) FROM events WHERE event_id IN (" + ",".join(f"'{i}'" for i in ids) + ")")
        return int(rows)

    print("\n== key documents")

    def key_rows(count):
        """Has the server look at `member`'s keys anew, with `count` more of them; the rows it then has."""
        plain = type(member).server_keys
        extra = {f"ed25519:x{count}_{i}": {"key": b64(bytes(SigningKey.generate().verify_key))} for i in range(count)}

        def keys():
            doc = plain(member)
            doc.pop("signatures")
            doc["verify_keys"].update(extra)
            doc["signatures"] = {member.name: {"ed25519:k1": member.sign(doc)}}
            return doc

        member.server_keys = keys
        # A request signed with a key that is not known here: a fresh look in any case.
        auth = f'X-Matrix origin="{member.name}",destination="{fedlab.SERVER_NAME}",key="ed25519:x{count}_0",sig="{b64(bytes(64))}"'
        request = urllib.request.Request(f"{hs.fed}/_matrix/federation/v1/query/profile?user_id={q(alice)}", headers={"Authorization": auth})
        try:
            urllib.request.urlopen(request, timeout=60).read()
        except urllib.error.HTTPError as e:
            e.read()
        del member.server_keys
        [[rows]] = query(f"SELECT count(*) FROM remote_server_keys WHERE server_name = '{member.name}'")
        return int(rows)

    member.join(hs.fed, room("public_chat"), "early")
    few, many = key_rows(10), key_rows(1000)
    check(few == 11, f"a document with 11 keys is stored ({few} rows)")
    check(many == few, f"one with 1001 keys is not ({many} rows)")

    for count in range(90, 102):
        key_rows(count)
    [[size]] = query(f"SELECT SUM(LENGTH(key_json)) FROM remote_server_keys WHERE server_name = '{member.name}'")
    check(2 * MIB < int(size) <= 4 * MIB, f"twelve documents with a hundred new keys each are not all kept ({int(size) / MIB:.1f} MB)")

    print("\n== to-device messages")
    victim, _ = hs.register("victim")
    st, r = hs.req("POST", "/_matrix/client/v3/login", {"type": "m.login.password", "identifier": {"type": "m.id.user", "user": victim}, "password": PASSWORD})
    assert st == 200, (st, r)

    def to_device(size, kind="x.test"):
        [[before]] = query("SELECT count(*) FROM to_device_messages")
        content = {"sender": f"@x:{member.name}", "type": kind, "message_id": f"m{time.time_ns()}", "messages": {victim: {"*": {"text": "x" * size}}}}
        st, r = send(member, edus=[{"edu_type": "m.direct_to_device", "content": content}])
        [[after]] = query("SELECT count(*) FROM to_device_messages")
        return st, int(after) - int(before)

    st, rows = to_device(60_000)
    check(st == 200 and rows == 2, f"one of 60 kB arrives at both devices ({st}, {rows} rows)")
    st, rows = to_device(70_000)
    check(st == 200 and rows == 0, f"one of 70 kB does not ({st}, {rows} rows)")
    objects = [{"": 0}] * 7_000
    content = {"sender": f"@x:{member.name}", "type": "x.test", "message_id": "many", "messages": {victim: {f"MADEUP{i:03}": {"n": objects} for i in range(60)}}}
    before = memory("VmRSS")
    st, r = send(member, edus=[{"edu_type": "m.direct_to_device", "content": content}])
    check(st == 200 and memory("VmRSS") - before < 300, f"one to 60 devices that are not there costs little ({st}, {memory('VmRSS') - before:.0f} MB)")
    st, rows = to_device(10, "x" * 300)
    check(st == 200 and rows == 0, f"nor one with a type of 300 characters ({st}, {rows} rows)")

    print("\n== events")
    public = room("public_chat")
    bob = member.join(hs.fed, public, "bob")
    st, state = hs.req("GET", f"/_matrix/client/v3/rooms/{q(public)}/state", None, a)
    ids = {(e["type"], e["state_key"]): e["event_id"] for e in state}
    auth = [ids[("m.room.create", "")], ids[("m.room.power_levels", "")], ids[("m.room.member", bob)]]
    st, r = hs.req("GET", f"/_matrix/client/v3/rooms/{q(public)}/messages?dir=b&limit=1", None, a)
    last = r["chunk"][0]["event_id"]

    def say(body, prev, kind="m.room.message", **more):
        return event(member, public, bob, kind, {"msgtype": "m.text", "body": body, **more}, [prev], auth)

    def seen(event_id):
        return hs.req("GET", f"/_matrix/client/v3/rooms/{q(public)}/event/{q(event_id)}", None, a)

    fits, ev = say("x" * 64_000, last)
    st, r = send(member, [ev])
    check(r["pdus"].get(fits) == {} and stored([fits]) == 1, f"an event of nearly 64 KiB is taken ({str(r)[:160]})")
    huge, ev = say("x" * 600_000, fits)
    st, r = send(member, [ev])
    check(huge not in r["pdus"] and stored([huge]) == 0, f"one of 600 kB is left out ({str(r)[:160]})")
    large = {
        "its content": say("x" * 66_000, fits),
        "a type that is too long as well": say("x" * 66_000, fits, kind="x" * 256),
        "signatures of others": say("signatures", fits),
        "signatures of others, with a type that is too long": say("signatures", fits, kind="x" * 256),
    }
    for what, (event_id, ev) in large.items():
        if "signatures" in what:
            ev["signatures"]["filler.test"] = {"ed25519:x": "A" * 66_000}
        st, r = send(member, [ev])
        check("too large" in str(r["pdus"].get(event_id)) and stored([event_id]) == 0, f"one that is larger through {what} is refused and not stored ({str(r)[:160]})")

    told, ev = say("with a filled unsigned", fits)
    fake = {"type": "m.room.redaction", "sender": bob, "content": {}, "event_id": "$x"}
    ev["unsigned"] = {"filler": [0] * 100_000, "membership": "ban", "m.relations": {"m.replace": {}}, "transaction_id": "t", "redacted_because": fake}
    st, r = send(member, [ev])
    check(r["pdus"].get(told) == {}, f"an event with a large unsigned is taken ({str(r)[:160]})")
    st, r = seen(told)
    unsigned = r.get("unsigned", {})
    check(st == 200 and not {"filler", "m.relations", "transaction_id", "redacted_because"} & set(unsigned) and unsigned.get("membership") != "ban",
          f"and clients see nothing of that unsigned ({st}, {str(unsigned)[:160]})")

    long = "".join(random.choices(string.ascii_letters + string.digits, k=6000))
    odd, ev = say("a message with a long rel_type", told, **{"m.relates_to": {"rel_type": long, "event_id": told}})
    st, r = send(member, [ev])
    check(r["pdus"].get(odd) == {}, f"a message with a rel_type of 6000 characters is taken ({st} {str(r)[:200]})")
    after, ev = say("an ordinary message after it", odd)
    st, r = send(member, [ev])
    check(r["pdus"].get(after) == {} and stored([odd, after]) == 2, f"and so is the message after it ({st} {str(r)[:200]})")

    print("\n== answers to /state_ids")
    asked = []

    def missing(handler, m, body):
        handler.answer(200, {"events": [member.next_missing]})

    def state_ids(handler, m):
        asked.append("state")
        handler.answer(200, {"pdu_ids": [], "auth_chain_ids": ["$a"] * MIB})

    member.put_routes[:] = [(re.compile(r"/_matrix/federation/v1/get_missing_events/"), missing)]
    def one(handler, m):
        handler.answer(200, {"origin": member.name, "origin_server_ts": 1, "pdus": [member.lost]})

    member.routes[:] = [(re.compile(r"/_matrix/federation/v1/state_ids/"), state_ids), (re.compile(r"/_matrix/federation/v1/event/"), one)]
    resident = []
    for n in range(12):
        lost, member.lost = event(member, public, bob, "m.room.message", {"n": n}, [f"${n:043d}"], auth)
        first, member.next_missing = event(member, public, bob, "m.room.message", {"n": n}, [lost], auth)
        _, ev = event(member, public, bob, "m.room.message", {"n": n, "x": 1}, [first], auth)
        send(member, [ev])
        resident.append(round(memory("VmRSS")))
    states = asked.count("state")
    check(states >= 12 and resident[-1] - resident[3] < 150, f"memory does not grow with every answer of 5 MB ({states} answers; resident {resident} MB)")

    print("\n== presence")

    def presence(server, users):
        push = [{"user_id": u, "presence": "online", "last_active_ago": 1, "currently_active": True} for u in users]
        return send(server, edus=[{"edu_type": "m.presence", "content": {"push": push}}])[0]

    st = [presence(outsider, [f"@made-up-{t}-{i}:{outsider.name}" for i in range(15_000)]) for t in range(2)]
    st.append(presence(member, [bob]))
    check(st == [200] * 3, f"30,000 made-up users and one in a room here are answered ({st})")

    def online():
        return hs.req("GET", f"/_matrix/client/v3/presence/{q(bob)}/status", None, a)[1].get("presence") == "online"

    check(wait_for(online, 10, 0.2), "the user in a room here is online")
    hs.stop()
    kept = sum(p.read_text().count("made-up-") for p in pathlib.Path(hs.work).rglob("presence.json"))
    check(0 < kept <= 20_000, f"of the made-up users a limited number is kept ({kept})")
    hs.start()

    print("\n== requests")
    braces = [say(f"{i} " + "{" * 64_000, fits)[1] for i in range(20)]
    st, r = send(member, braces)
    check(st == 200 and len(r["pdus"]) == 20 and not any(r["pdus"].values()), f"twenty messages full of braces are taken ({st} {str(r)[:120]})")
    st, r = send(member, x=[0] * 2_000_000)
    check(st == 200, f"a transaction with 2,000,000 numbers more is taken ({st} {str(r)[:120]})")
    st, r = send(member, x=[{"": 0}] * 900_000)
    check(st == 413, f"one with 900,000 objects is not, though it is under the limit in bytes ({st} {str(r)[:120]})")
    path = "/_matrix/federation/v1/rtc/livekit/get_token"

    def post(size, auth=None):
        body = b"[" + b"0," * (size // 2) + b"0]"
        request = urllib.request.Request(hs.fed + path, data=body, method="POST", headers={"Content-Type": "application/json", **({"Authorization": auth} if auth else {})})
        try:
            with urllib.request.urlopen(request, timeout=120) as answer:
                return answer.status
        except urllib.error.HTTPError as e:
            return e.code
        except (ConnectionError, urllib.error.URLError):
            return "closed"

    with open(f"/proc/{hs.proc.pid}/clear_refs", "w") as f:
        f.write("5")
    before = memory("VmHWM")
    st = post(40 * MIB)
    grown = memory("VmHWM") - before
    check(st in (401, 403, "closed") and grown < 30, f"a request for a call token of 40 MB without a signature is refused unread ({st}, {grown:.0f} MB)")
    wrong = f'X-Matrix origin="{member.name}",destination="{fedlab.SERVER_NAME}",key="ed25519:k1",sig="{b64(bytes(64))}"'
    st = post(MIB, wrong)
    check(st in (413, "closed"), f"one of 1 MB in the name of a known server is too large ({st})")
    st = post(1000, wrong)
    check(st in (401, 403), f"and a small one needs a right signature ({st})")
    st, r = member.fed(hs.fed, "POST", path, {"room_id": public})
    check(st not in (401, 413) and json.dumps(r) != "{}", f"a small one with a right signature is read ({st} {str(r)[:120]})")

    print("\n== large requests that do not end")
    port = urllib.parse.urlsplit(hs.fed).port

    def begin(n, size):
        """Sends `size` bytes of a body of 20 MiB, in the name of `member` but without its signature."""
        s = socket.create_connection(("127.0.0.1", port))
        s.sendall(f"PUT /_matrix/federation/v1/send/held{n} HTTP/1.1\r\nHost: {fedlab.SERVER_NAME}\r\nAuthorization: {wrong}\r\n"
                  f"Content-Type: application/json\r\nContent-Length: {20 * MIB}\r\n\r\n".encode() + b"[" + b"0," * (size // 2 - 1))
        return s

    def large_one(size=19):
        try:
            return send(member, x=["x" * 1000] * (1000 * size))[0]
        except (ConnectionError, urllib.error.URLError):
            return "closed"  # refused before all of it was sent

    held = [begin(n, 15 * MIB + MIB // 2) for n in range(31)]
    time.sleep(1)
    began = time.time()
    small, ev = say("a small one meanwhile", after)
    st, r = send(member, [ev])
    check(st == 200 and r["pdus"].get(small) == {} and time.time() - began < 3, f"a small request is answered meanwhile ({st}, {time.time() - began:.1f} s)")
    # 31 times 16 of the 512 places are taken.
    st = large_one()
    check(st in (429, "closed"), f"one of 19 MB is to come back later ({st})")
    check(not select.select(held, [], [], 0)[0], "none of those that wait has been answered")
    for s in held:
        s.close()
    check(wait_for(lambda: large_one() == 200, 30, 0.5), "it is taken when they are gone")
    said = [begin(n, MIB + MIB // 2) for n in range(40)]
    time.sleep(1)
    st = large_one()
    check(st == 200, f"and next to forty that only say they are large ({st})")
    for s in said:
        s.close()
    check(hs.proc.poll() is None, "the server is still running")


if __name__ == "__main__":
    run_lab(["outsider", "member"], run)
