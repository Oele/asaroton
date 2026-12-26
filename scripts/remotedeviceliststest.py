#!/usr/bin/env python3
"""The device lists of users on other servers are kept here and stay right.

A mock server has a user, bob, in a room with alice of the server under test. It counts who
asks it for his devices (`GET /user/devices`, or `POST /user/keys/query` for many users).

  - alice's first /keys/query gets the list from there, every later one from here. Claiming a
    one-time key always goes to the other server.
  - An `m.device_list_update` whose `prev_id` is held is applied: a new device, a new name, a
    device that is gone. alice's /sync tells, and nobody asks the other server. An update that
    says nothing new wakes nobody.
  - After an update with a gap before it, or one without any keys, the list is fetched again
    at once, before a client asks; also when more updates arrive during that request.
  - New cross-signing keys (`m.signing_key_update`) reach alice.
  - A server speaks for its own users only, and keys that name another user or device than
    the one they are listed under are not taken.
  - alice's own signature on bob's master key comes with it, for her and for nobody else.
  - A list that updates make too large is deleted. alice gets it from bob's server each time, until
    it is small enough again.
  - While the other server is away alice gets what is here, without a `failures` entry, unless
    it is known to be out of date: then there are no keys and there is a `failures` entry.
  - After a restart the list is compared with the other server's once, or used as it is when
    that server is away.
  - Nothing from before a time without a shared room is used after it, whoever of the two left.
  - Many updates in a row do not make as many requests, and neither do many clients at once.

Needs what scripts/fedlab.py needs. Takes about a minute.

Usage: scripts/remotedeviceliststest.py [--keep]
"""
import concurrent.futures, copy, os, re, socket, threading, time, urllib.parse

import fedlab
from fedlab import b64, check, run_lab, wait_for

q = lambda s: urllib.parse.quote(s, safe="")


class DeviceServer:
    """What a mock server knows of its users' devices, and who asked for it."""

    def __init__(self, peer):
        self.peer = peer
        self.users = {}
        self.asked = []
        self.claims = 0
        # None: answer. "down": hang up without an answer. "refuse": 400.
        self.mode = None
        # Requests wait for this before they are answered, with what is true when they came.
        self.gate = threading.Event()
        self.gate.set()
        peer.routes.append((re.compile(r"/_matrix/federation/v1/user/devices/([^/?]+)"), self.devices))
        peer.put_routes.append((re.compile(r"/_matrix/federation/v1/user/keys/query"), self.query))
        peer.put_routes.append((re.compile(r"/_matrix/federation/v1/user/keys/claim"), self.claim))

    def user(self, user):
        return self.users.setdefault(user, {"stream_id": 1, "devices": {}, "cross": {}})

    def keys(self, user, device, **other):
        return {
            "user_id": user, "device_id": device, "algorithms": ["m.olm.v1.curve25519-aes-sha2", "m.megolm.v1.aes-sha2"],
            "keys": {f"ed25519:{device}": b64(os.urandom(32)), f"curve25519:{device}": b64(os.urandom(32))},
            "signatures": {user: {f"ed25519:{device}": b64(os.urandom(64))}}, **other,
        }

    def set(self, user, device, name=None, keys=None):
        """A new or changed device. Returns the EDU's content about it, without `prev_id`."""
        u = self.user(user)
        u["stream_id"] += 1
        u["devices"][device] = {"device_id": device, "keys": keys or self.keys(user, device), "device_display_name": name or device.title()}
        return {"user_id": user, "stream_id": u["stream_id"], **copy.deepcopy(u["devices"][device])}

    def remove(self, user, device):
        u = self.user(user)
        u["stream_id"] += 1
        del u["devices"][device]
        return {"user_id": user, "device_id": device, "stream_id": u["stream_id"], "deleted": True}

    def new_cross_signing(self, user):
        def key(usage):
            public = b64(os.urandom(32))
            return {"user_id": user, "usage": [usage], "keys": {f"ed25519:{public}": public}}

        cross = {"master_key": key("master"), "self_signing_key": key("self_signing")}
        self.user(user)["cross"] = cross
        return {"user_id": user, **cross}

    def count(self):
        return len(self.asked)

    def away(self, handler):
        """Answers for a server that does not; returns whether it did."""
        self.gate.wait(20)
        if self.mode == "refuse":
            handler.answer(400, {"errcode": "M_UNKNOWN", "error": "mock"})
        elif self.mode == "down":
            handler.close_connection = True
            try:
                handler.connection.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        return self.mode is not None

    def devices(self, handler, m):
        user = urllib.parse.unquote(m.group(1))
        self.asked.append(("devices", [user]))
        u = copy.deepcopy(self.user(user))
        if not self.away(handler):
            handler.answer(200, {"user_id": user, "stream_id": u["stream_id"], "devices": list(u["devices"].values()), **u["cross"]})

    def query(self, handler, m, body):
        self.asked.append(("query", sorted(body["device_keys"])))
        users = {user: copy.deepcopy(self.user(user)) for user in body["device_keys"]}
        if self.away(handler):
            return
        out = {"device_keys": {}, "master_keys": {}, "self_signing_keys": {}}
        for user, u in users.items():
            out["device_keys"][user] = {d: {**v["keys"], "unsigned": {"device_display_name": v["device_display_name"]}} for d, v in u["devices"].items()}
            if u["cross"]:
                out["master_keys"][user] = u["cross"]["master_key"]
                out["self_signing_keys"][user] = u["cross"]["self_signing_key"]
        handler.answer(200, out)

    def claim(self, handler, m, body):
        self.claims += 1
        handler.answer(200, {"one_time_keys": {}})


def run(hs, peers):
    mock, other = peers["mock"], peers["other"]
    server = DeviceServer(mock)
    DeviceServer(other)
    txns = iter(range(1, 1000))

    def send(peer, *edus):
        body = {"origin": peer.name, "origin_server_ts": int(time.time() * 1000), "pdus": [], "edus": [{"edu_type": t, "content": c} for t, c in edus]}
        st, r = peer.fed(hs.fed, "PUT", f"/_matrix/federation/v1/send/lists{next(txns)}", body)
        assert st == 200, (st, r)

    def update(content, *prev, peer=mock):
        send(peer, ("m.device_list_update", {**content, "prev_id": list(prev)}))

    def ask(token, *users):
        """/keys/query: the names of the devices by user, the answer, and how long it took."""
        began = time.time()
        st, r = hs.req("POST", "/_matrix/client/v3/keys/query", {"device_keys": {u: [] for u in users}}, token)
        assert st == 200, r
        names = {u: {d: k.get("unsigned", {}).get("device_display_name") for d, k in devices.items()} for u, devices in r.get("device_keys", {}).items()}
        return names, r, time.time() - began

    def sync(token, since=None, timeout=0):
        path = f"/_matrix/client/v3/sync?set_presence=offline&timeout={timeout}" + (f"&since={q(since)}" if since else "")
        st, r = hs.req("GET", path, token=token)
        assert st == 200, r
        return r

    def told(token, since, user, section="changed", wait=8):
        """Syncs until `user` is in `device_lists`. Returns whether they came, and the token."""
        end = time.time() + wait
        while True:
            left = max(0, end - time.time())
            r = sync(token, since, int(left * 1000))
            since = r["next_batch"]
            if user in r.get("device_lists", {}).get(section, []):
                return True, since
            if left == 0:
                return False, since

    def quiet(token, since, user, seconds=2):
        """Whether a sync hears nothing of `user` for this long, and the token."""
        got, since = told(token, since, user, wait=seconds)
        return not got, since

    def held(user):
        return {d: v["device_display_name"] for d, v in server.user(user)["devices"].items()}

    alice, a_token = hs.register("alice")
    st, r = hs.req("POST", "/_matrix/client/v3/createRoom", {"preset": "public_chat", "room_version": "11"}, a_token)
    assert st == 200, r
    room = r["room_id"]
    bob = mock.join(hs.fed, room, "bob")
    server.set(bob, "PHONE")
    server.set(bob, "LAPTOP")
    server.new_cross_signing(bob)
    since = sync(a_token)["next_batch"]

    print("-- the first query, and those after it")
    names, first, _ = ask(a_token, bob)
    check(names.get(bob) == held(bob), f"alice gets bob's devices with their names ({names.get(bob)})")
    check(server.asked == [("devices", [bob])], f"his server was asked for the list, once ({server.asked})")
    names, again, _ = ask(a_token, bob)
    same = all(first.get(k) == again.get(k) for k in ("device_keys", "master_keys", "self_signing_keys"))
    check(same and bob in again["master_keys"] and bob in again["self_signing_keys"], "the second answer is the same, cross-signing keys and all")
    check(server.count() == 1, f"and his server was not asked for it ({server.count()} requests)")
    got, since = told(a_token, since, bob)
    check(got, "alice's sync names bob, whose devices are followed from now on")
    hs.req("POST", "/_matrix/client/v3/keys/claim", {"one_time_keys": {bob: {"PHONE": "signed_curve25519"}}}, a_token)
    check(server.claims == 1, "a one-time key is claimed at his server")

    print("-- updates that follow on what is held")
    mark = server.count()
    before = server.user(bob)["stream_id"]
    content = server.set(bob, "TABLET")
    update(content, before)
    got, since = told(a_token, since, bob)
    names, _, _ = ask(a_token, bob)
    check(got and names.get(bob) == held(bob) and "TABLET" in names[bob], f"a new device: alice is told and gets it ({names.get(bob)})")
    keys = server.user(bob)["devices"]["TABLET"]["keys"]
    before = server.user(bob)["stream_id"]
    renamed = server.set(bob, "TABLET", "Kitchen", keys)
    update(renamed, before)
    got, since = told(a_token, since, bob)
    names, r, _ = ask(a_token, bob)
    check(got and names.get(bob, {}).get("TABLET") == "Kitchen", f"a new name: the same ({names.get(bob)})")
    before = server.user(bob)["stream_id"]
    update(server.remove(bob, "LAPTOP"), before)
    got, since = told(a_token, since, bob)
    names, _, _ = ask(a_token, bob)
    check(got and names.get(bob) == held(bob) and "LAPTOP" not in names[bob], f"a device that is gone: the same ({names.get(bob)})")
    token = since
    update(renamed, renamed["stream_id"] - 1)
    calm, since = quiet(a_token, since, bob)
    check(calm, "an update that alice's server had before wakes nobody")
    check(server.count() == mark, f"bob's server was asked for none of this ({server.count() - mark} requests)")
    st, r = hs.req("GET", f"/_matrix/client/v3/keys/changes?from={q(token)}&to={q(since)}", token=a_token)
    check(st == 200 and bob not in r.get("changed", []), "nor is he in /keys/changes for that time")

    print("-- a gap before an update")
    mark = server.count()
    server.set(bob, "LOST")
    gap = server.set(bob, "WATCH")
    update(gap, gap["stream_id"] - 1)
    check(wait_for(lambda: server.count() > mark, 8), "the list is fetched again before any client asks")
    got, since = told(a_token, since, bob)
    names, _, _ = ask(a_token, bob)
    check(got and names.get(bob) == held(bob) and {"LOST", "WATCH"} <= set(names[bob]), f"alice is told, and gets the device of the lost update too ({names.get(bob)})")
    check(server.count() == mark + 1, f"for one request ({server.count() - mark})")

    print("-- an update that only says that something changed")
    mark = server.count()
    dummy = {"user_id": bob, "device_id": "dummy", "stream_id": 1}
    server.set(bob, "TV")
    send(mock, ("m.device_list_update", dummy))
    got, since = told(a_token, since, bob)
    names, _, _ = ask(a_token, bob)
    check(got and names.get(bob) == held(bob) and server.count() == mark + 1, f"the list is fetched, and alice is told ({names.get(bob)})")
    send(mock, ("m.device_list_update", dummy))
    calm, since = quiet(a_token, since, bob)
    check(calm and server.count() == mark + 2, "it is fetched as well when nothing changed, and then nobody is told")

    print("-- cross-signing keys")
    mark = server.count()
    cross = server.new_cross_signing(bob)
    send(mock, ("m.signing_key_update", cross))
    got, since = told(a_token, since, bob)
    _, r, _ = ask(a_token, bob)
    check(got and r["master_keys"].get(bob) == cross["master_key"] and r["self_signing_keys"].get(bob) == cross["self_signing_key"], "alice is told of new ones and gets them")
    ask(a_token, bob)
    check(server.count() - mark == 1, f"for one request ({server.count() - mark})")
    send(mock, ("m.signing_key_update", cross))
    calm, since = quiet(a_token, since, bob)
    check(calm and server.count() - mark == 1, "sent once more, they change nothing")

    print("-- a server speaks for its own users")
    mark = server.count()
    stream = server.user(bob)["stream_id"]
    forged = {"user_id": bob, "device_id": "FORGED", "stream_id": stream + 1, "keys": server.keys(bob, "FORGED")}
    update(forged, stream, peer=other)
    send(other, ("m.signing_key_update", {"user_id": bob, "master_key": {"user_id": bob, "usage": ["master"], "keys": {"ed25519:X": "X"}}}))
    calm, since = quiet(a_token, since, bob)
    names, r, _ = ask(a_token, bob)
    check(calm and names.get(bob) == held(bob) and r["master_keys"].get(bob) == cross["master_key"], "what another server says of bob changes nothing")
    check(server.count() == mark, "and is no reason to ask his")
    before = server.user(bob)["stream_id"]
    wrong = server.set(bob, "WRONG", keys=server.keys(f"@bob:{other.name}", "WRONG"))
    update(wrong, before)
    before = server.user(bob)["stream_id"]
    update(server.set(bob, "SWAPPED", keys=server.keys(bob, "PHONE")), before)
    time.sleep(1.5)
    names, _, _ = ask(a_token, bob)
    check(bob in names and not {"WRONG", "SWAPPED"} & set(names[bob]) and "PHONE" in names[bob], f"keys that name another user or device are not given out ({names.get(bob)})")
    for device in ("WRONG", "SWAPPED"):
        server.remove(bob, device)
    # By now there were more updates than alice's server looks into by itself in ten minutes.
    # It says that something changed, and waits for her to ask.
    mark = server.count()
    send(mock, ("m.device_list_update", dummy))
    got, since = told(a_token, since, bob)
    check(got and server.count() == mark, f"after many updates that need a request alice is told without one ({server.count() - mark})")
    names, _, _ = ask(a_token, bob)
    check(names.get(bob) == held(bob) and server.count() == mark + 1, f"and it is made when she asks ({server.count() - mark})")

    print("-- alice verifies bob")
    master = server.user(bob)["cross"]["master_key"]
    device = hs.req("GET", "/_matrix/client/v3/account/whoami", None, a_token)[1]["device_id"]
    signed = {alice: {f"ed25519:{device}": b64(os.urandom(64))}}
    st, r = hs.req("POST", "/_matrix/client/v3/keys/signatures/upload", {bob: {next(iter(master["keys"].values())): {**master, "signatures": signed}}}, a_token)
    assert st == 200 and not r.get("failures"), r
    erin, e_token = hs.register("erin")
    seen = [ask(token, bob)[1]["master_keys"][bob] for token in (a_token, e_token)]
    check(seen == [{**master, "signatures": signed}, master], f"her signature on his master key is there for her, and not for erin ({[k.get('signatures') for k in seen]})")

    print("-- updates during a fetch")
    carol = mock.join(hs.fed, room, "carol")
    server.set(carol, "C1")
    since = sync(a_token, since)["next_batch"]
    mark = server.count()
    server.gate.clear()
    with concurrent.futures.ThreadPoolExecutor(10) as pool:
        asking = [pool.submit(ask, a_token, carol) for _ in range(10)]
        wait_for(lambda: server.count() > mark, 5)
        time.sleep(0.5)
        check(server.count() == mark + 1, f"ten clients at once make one request ({server.count() - mark})")
        # The answer is made already. This one follows on it.
        before = server.user(carol)["stream_id"]
        update(server.set(carol, "C2"), before)
        time.sleep(0.5)
        server.gate.set()
        answers = [a.result()[0].get(carol) for a in asking]
    check(all(a == held(carol) for a in answers), f"an update during it is in their answers ({answers[0]})")
    check(ask(a_token, carol)[0].get(carol) == held(carol) and server.count() == mark + 1, f"and in what is kept ({server.count() - mark} requests)")
    mark = server.count()
    server.gate.clear()
    server.set(carol, "C3")
    before = server.user(carol)["stream_id"]
    update(server.set(carol, "C4"), before)
    wait_for(lambda: server.count() > mark, 5)
    server.set(carol, "C5")
    before = server.user(carol)["stream_id"]
    update(server.set(carol, "C6"), before)
    time.sleep(0.5)
    server.gate.set()
    names, _, _ = ask(a_token, carol)
    check(names.get(carol) == held(carol) and server.count() == mark + 2, f"after one with a gap it is fetched once more ({names.get(carol)}, {server.count() - mark} requests)")

    print("-- a list that gets too large to keep")
    gina = mock.join(hs.fed, room, "gina")
    rows = lambda: int(hs.query(f"SELECT COUNT(*) FROM device_keys WHERE user_id = '{gina}'")[0][0])

    def grow(count):
        for _ in range(count):
            device, before = f"G{len(held(gina))}", server.user(gina)["stream_id"]
            update(server.set(gina, device, keys=server.keys(gina, device, padding="x" * 15000)), before)

    server.set(gina, "G0")
    ask(a_token, gina)
    since = sync(a_token, since)["next_batch"]
    mark = server.count()
    grow(60)
    names, _, _ = ask(a_token, gina)
    check(names.get(gina) == held(gina) and rows() == 61 and server.count() == mark, f"sixty large devices come with updates alone ({rows()} kept)")
    since = sync(a_token, since)["next_batch"]
    while rows() and len(held(gina)) < 100:
        grow(1)
    check(rows() == 0, f"with {len(held(gina))} of them none are kept any more ({rows()})")
    got, since = told(a_token, since, gina)
    names = [ask(a_token, gina)[0].get(gina) for _ in range(2)]
    # Too large as well for what is read of the first kind of answer, so there is a second request.
    fetches = [kind for kind, _ in server.asked[mark:]].count("devices")
    check(got and names == [held(gina)] * 2 and fetches == 2, f"alice is told, and gets them all from their server each time ({[len(n or ()) for n in names]}, {fetches} times)")
    check(rows() == 0, "which does not bring them back here")
    for device in list(held(gina))[1:]:
        server.remove(gina, device)
    mark = server.count()
    names = [ask(a_token, gina)[0].get(gina) for _ in range(2)]
    check(names == [held(gina)] * 2 and rows() == 1 and server.count() == mark + 1, f"when there is only one left the list is kept again ({names}, {server.count() - mark} requests)")

    print("-- the other server is away")
    since = sync(a_token, since)["next_batch"]
    mark = server.count()
    for mode in ("refuse", "down"):
        server.mode = mode
        names, r, took = ask(a_token, bob, carol)
        check(names == {bob: held(bob), carol: held(carol)} and not r.get("failures"), f"alice gets the keys that are here ({mode}: {sorted(names)}, failures {r.get('failures')})")
        check(took < 2 and server.count() == mark, f"without waiting for it ({took:.1f} s)")
    before = server.user(carol)["stream_id"]
    server.set(carol, "C7")
    update(server.set(carol, "C8"), before + 1)
    got, since = told(a_token, since, carol)
    names, r, _ = ask(a_token, bob, carol)
    check(got and carol not in names and mock.name in r.get("failures", {}), f"a list known to be out of date is not given out, and failures says so ({sorted(names)}, {r.get('failures')})")
    check(names.get(bob) == held(bob), "the others still are")
    server.mode = None
    names, r, _ = ask(a_token, carol)
    check(names.get(carol) == held(carol) and not r.get("failures"), f"when it is back, so is the list ({names.get(carol)})")

    print("-- a restart")
    server.mode = "down"
    hs.stop()
    hs.start()
    names, r, took = ask(a_token, bob, carol)
    check(names == {bob: held(bob), carol: held(carol)} and not r.get("failures"), f"with the other server away the lists are still here ({took:.1f} s, {sorted(names)}, {r.get('failures')})")
    server.mode = None
    hs.stop()
    server.set(bob, "MISSED")
    hs.start()
    mark = server.count()
    names, _, _ = ask(a_token, bob)
    check(names.get(bob) == held(bob) and "MISSED" in names[bob], f"a device whose update never came is found ({names.get(bob)})")
    ask(a_token, bob)
    check(server.count() == mark + 1, f"the list was compared once ({server.count() - mark})")
    got, since = told(a_token, since, bob)
    check(got, "and alice is told")

    print("-- no shared room for a while")
    mock.leave(hs.fed, room, "bob")
    got, since = told(a_token, since, bob, "left")
    check(got, "bob leaves, and alice is told that nobody follows his devices any more")
    server.set(bob, "WHILE_AWAY")
    mark = server.count()
    names = [ask(a_token, bob)[0].get(bob) for _ in range(2)]
    check(names == [held(bob)] * 2 and server.count() == mark + 2, f"each query goes to his server now ({server.count() - mark})")
    update(server.set(bob, "STRANGER"), 1)
    time.sleep(1)
    check(server.count() == mark + 2, "his updates are no reason to ask")
    mock.join(hs.fed, room, "bob")
    got, since = told(a_token, since, bob)
    mark = server.count()
    names = [ask(a_token, bob)[0].get(bob) for _ in range(2)]
    check(got and names == [held(bob)] * 2 and server.count() == mark + 1, f"he comes back: the list is fetched and kept again ({server.count() - mark})")
    mark = server.count()
    mock.leave(hs.fed, room, "bob")
    mock.join(hs.fed, room, "bob")
    server.set(bob, "MEANWHILE")
    names, _, _ = ask(a_token, bob)
    check(names.get(bob) == held(bob) and server.count() == mark + 1, f"also when nobody asked in between ({names.get(bob)})")
    st, r = hs.req("POST", f"/_matrix/client/v3/rooms/{q(room)}/leave", {}, a_token)
    assert st == 200, r
    server.set(bob, "WITHOUT_ALICE")
    names, _, _ = ask(a_token, bob)
    check(names.get(bob) == held(bob), f"alice leaves: she gets what his server has ({names.get(bob)})")
    st, r = hs.req("POST", "/_matrix/client/v3/createRoom", {"preset": "public_chat", "room_version": "11"}, a_token)
    room = r["room_id"]
    server.set(bob, "BEFORE_THE_NEXT")
    mock.join(hs.fed, room, "bob")
    names, _, _ = ask(a_token, bob)
    check(names.get(bob) == held(bob), f"in the next room as well ({names.get(bob)})")
    st, r = hs.req("PUT", f"/_matrix/client/v3/profile/{q(alice)}/displayname", {"displayname": "Alice A."}, a_token)
    assert st == 200, r
    mark = server.count()
    names, _, _ = ask(a_token, bob)
    check(names.get(bob) == held(bob) and server.count() == mark, "a new name for alice is not a break")
    dave, d_token = hs.register("dave")
    st, r = hs.req("POST", f"/_matrix/client/v3/rooms/{q(room)}/join", {}, d_token)
    assert st == 200, r
    names, _, _ = ask(d_token, bob)
    check(names.get(bob) == held(bob) and server.count() == mark, "someone who joins gets the list that is kept for the others")

    print("-- many users, and many updates")
    crowd = [mock.join(hs.fed, room, f"user{n}") for n in range(8)]
    for user in crowd:
        server.set(user, "ONLY")
    mark = server.count()
    names, _, _ = ask(a_token, *crowd)
    check(names == {u: held(u) for u in crowd} and len(server.asked[mark:]) == 1 and server.asked[mark][0] == "query", f"the users of one server are asked for together ({len(server.asked[mark:])} requests)")
    ask(a_token, *crowd)
    check(server.count() == mark + 1, "and kept")
    before = server.user(crowd[0])["stream_id"]
    since = sync(a_token, None)["next_batch"]
    update(server.set(crowd[0], "SECOND"), before)
    got, since = told(a_token, since, crowd[0])
    names, _, _ = ask(a_token, *crowd)
    check(got and names == {u: held(u) for u in crowd}, "an update to one of them arrives")
    mark = server.count()
    over = threading.Event()

    def woken(since):
        """How many syncs name bob until it is over."""
        times = 0
        while not over.is_set():
            r = sync(a_token, since, 500)
            since = r["next_batch"]
            times += bob in r.get("device_lists", {}).get("changed", [])
        return times

    with concurrent.futures.ThreadPoolExecutor(1) as pool:
        syncing = pool.submit(woken, since)
        for _ in range(30):
            update(server.set(bob, "FLOOD"), 1_000_000)
            time.sleep(0.05)
        time.sleep(1.5)
        over.set()
        times = syncing.result()
    check(1 <= server.count() - mark <= 6, f"thirty updates with a gap make a few requests ({server.count() - mark})")
    check(1 <= times <= 11, f"and wake alice's sync a few times ({times})")
    names, _, _ = ask(a_token, bob)
    keys = ask(a_token, bob)[1]["device_keys"][bob]["FLOOD"]["keys"]
    check(names.get(bob) == held(bob) and keys == server.user(bob)["devices"]["FLOOD"]["keys"]["keys"], "and alice has the last of them")
    check(not hs.log_lines("panicked") and not hs.log_lines("could not look up or keep device lists"), "nothing went wrong in the log")


if __name__ == "__main__":
    run_lab(["mock", "other"], run)
