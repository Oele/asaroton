#!/usr/bin/env python3
"""A room that was made here is joined again after this server got another signing key.

What this server signed before the change comes back from the other servers with the old
signature: the room's create event, the memberships of its own users. With two real servers and a
mock one, for a room of version 4 (any key a server ever had will do) and one of version 11 (the
key must have been valid when the event was made):

  * both users of this server leave, its key changes, and one of them joins again over the other
    server: the join works, the room is whole and nothing of it was left out;
  * messages go on in both directions, with the new key;
  * a message with the old signature is taken in version 11 when it says that it is from before
    the change, and refused when it says that it is from after it;
  * one with a signature of a key that this server never had is refused;
  * a request with this server's name and its old key is refused.

Needs what scripts/fedlab.py needs. Takes about half a minute.

Usage: scripts/ownkeytest.py [--keep]     (--keep leaves the work directories and databases)
"""
import time, urllib.error, urllib.parse, urllib.request, uuid

from nacl.signing import SigningKey

from fedlab import Peer, b64, base, canonical, check, run_pair, signed_event, unb64, wait_for

API, FED = "/_matrix/client/v3", "/_matrix/federation"


def q(text):
    return urllib.parse.quote(text, safe="")


def run(hs1, hs2, mock):
    mock.destination = hs1.name
    alice, a = hs1.register("alice")
    ann, n = hs1.register("ann")
    bob, b = hs2.register("bob")

    def ask(hs, token, method, path, body=None):
        st, r = hs.req(method, API + path, body, token)
        assert st == 200, (path, st, r)
        return r

    def state(room):
        return {(e["type"], e["state_key"]): e for e in ask(hs1, a, "GET", f"/rooms/{q(room)}/state")}

    def bodies(hs, token, room):
        r = ask(hs, token, "GET", f"/rooms/{q(room)}/messages?dir=b&limit=50")
        return [e["content"].get("body") for e in r["chunk"] if e["type"] == "m.room.message"]

    def join(hs, token, room, via):
        return hs.req("POST", f"{API}/join/{q(room)}?via={q(via.name)}&server_name={q(via.name)}", {}, token)

    rooms = {}
    for version in ("4", "11"):
        room = rooms[version] = ask(hs1, a, "POST", "/createRoom", {"preset": "public_chat", "room_version": version, "name": "Ours"})["room_id"]
        assert hs1.req("POST", f"{API}/join/{q(room)}", {}, n)[0] == 200
        st, r = join(hs2, b, room, hs1)
        assert st == 200, r
        ask(hs2, b, "PUT", f"/rooms/{q(room)}/send/m.room.message/{uuid.uuid4().hex}", {"msgtype": "m.text", "body": "here"})
        assert wait_for(lambda: "here" in bodies(hs1, a, room), 10, 0.2)
        ask(hs1, a, "POST", f"/rooms/{q(room)}/leave", {})
        here = lambda: ask(hs2, b, "GET", f"/rooms/{q(room)}/joined_members")["joined"]
        assert wait_for(lambda: alice not in here(), 10, 0.2)
        ask(hs1, n, "POST", f"/rooms/{q(room)}/leave", {})
        assert wait_for(lambda: ann not in here(), 10, 0.2)

    [[old_id, seed]] = hs1.query("SELECT key_id, seed_b64 FROM server_signing_keys WHERE expired_ts IS NULL")
    old_key = SigningKey(unb64(seed))
    before = int(time.time() * 1000)
    hs1.stop()
    changed = before + 1000
    hs1.query(f"UPDATE {base('server_signing_keys', hs1)} SET expired_ts = {changed} WHERE expired_ts IS NULL")
    time.sleep(1.5)
    hs1.start()
    [[new_id]] = hs1.query("SELECT key_id FROM server_signing_keys WHERE expired_ts IS NULL")
    check(new_id != old_id, f"this server has another key ({old_id}, {new_id})")

    for version, room in rooms.items():
        print(f"-- a room of version {version}")
        st, r = join(hs1, a, room, hs2)
        check(st == 200, f"alice joins again over the other server ({st}, {r.get('error', '')})")
        if st != 200:
            return
        now = state(room)
        member = lambda user: now.get(("m.room.member", user), {}).get("content", {}).get("membership")
        check(now.get(("m.room.create", ""), {}).get("sender") == alice and now.get(("m.room.name", ""), {}).get("content") == {"name": "Ours"}, "the room is as she made it")
        check((member(alice), member(bob), member(ann)) == ("join", "join", "leave"), f"with its members, also one of this server ({member(alice)}, {member(bob)}, {member(ann)})")
        left_out = [line for line in hs1.log_lines("leaving out") if room in line]
        check(not left_out, f"nothing was left out ({len(left_out)}: {left_out[:1]})")
        for hs, token, other, its in ((hs1, a, hs2, b), (hs2, b, hs1, a)):
            text = f"again {uuid.uuid4().hex[:6]}"
            hs.message(token, room, text)
            check(wait_for(lambda: text in bodies(other, its, room), 10, 0.2), f"a message from {'here' if hs is hs1 else 'there'} arrives")

    print("-- what the old signature is still good for")
    room = rooms["11"]
    mock.join(hs1.fed, room, "carol")
    now = state(room)
    auth = [now[k]["event_id"] for k in (("m.room.create", ""), ("m.room.power_levels", ""), ("m.room.member", alice))]

    def push(what, key, key_id, at):
        [last] = [e["event_id"] for e in ask(hs1, a, "GET", f"/rooms/{q(room)}/messages?dir=b&limit=1")["chunk"]]
        event_id, event = signed_event(hs1.name, key, key_id, {
            "type": "m.room.message", "room_id": room, "sender": alice, "content": {"msgtype": "m.text", "body": what},
            "prev_events": [last], "auth_events": auth, "depth": 200, "origin_server_ts": at})
        st, r = mock.fed(hs1.fed, "PUT", f"{FED}/v1/send/{uuid.uuid4().hex}", {"origin": mock.name, "origin_server_ts": int(time.time() * 1000), "pdus": [event], "edus": []})
        return r["pdus"].get(event_id), what in bodies(hs1, a, room)

    answer, there = push("from before the change", old_key, old_id, before)
    check(answer == {} and there, f"an event of before the change is taken ({answer})")
    answer, there = push("from after the change", old_key, old_id, changed + 1)
    check("signature" in str(answer) and not there, f"one of after it is refused ({answer})")
    answer, there = push("with a key of nobody", SigningKey.generate(), "ed25519:none", before)
    check("signature" in str(answer) and not there, f"one with a key that this server never had alike ({answer})")

    uri = f"{FED}/v1/event/{q(now[('m.room.create', '')]['event_id'])}"
    signature = b64(old_key.sign(canonical({"method": "GET", "uri": uri, "origin": hs1.name, "destination": hs1.name})).signature)
    request = urllib.request.Request(hs1.fed + uri, headers={
        "Authorization": f'X-Matrix origin="{hs1.name}",destination="{hs1.name}",key="{old_id}",sig="{signature}"'})
    try:
        status = urllib.request.urlopen(request, timeout=30).status
    except urllib.error.HTTPError as e:
        status = e.code
    check(status == 401, f"a request with the old key is refused ({status})")


if __name__ == "__main__":
    mock = Peer("mock")
    run_pair(lambda hs1, hs2: run(hs1, hs2, mock), hs1_peers=[mock])
