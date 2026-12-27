#!/usr/bin/env python3
"""Small client endpoints answer what the specification says.

  - `GET /capabilities` is served under the old `r0` prefix as well as under `v3`.
  - A device ID of more than 255 bytes is refused at `/login` and at `/register`, before there is
    an account.
  - `GET /account/3pid` is an empty list on a server that keeps no e-mail addresses or phone
    numbers, not an unknown endpoint.
  - A room of version 1 is announced in the server's log when it comes to the server, because
    state resolution for that version is approximated; a room of the current version is not.
  - `GET /rooms/{roomId}/messages` leaves `end` out of an empty page with nothing beyond it,
    forwards at the newest event as well as backwards at the first: a client that pages
    until `end` is missing has to come to a stop.
  - `GET /keys/changes` reports, like sync does, whoever came to share a room with the user
    between two tokens (their device list was not followed until then) and whoever stopped
    sharing one.
  - A deletion names the event it deletes where every client looks. Up to room version 10
    that is a top-level `redacts`, from 11 on `content.redacts`; Element reads only the
    first, clients on the Rust SDK the second, so a client is given both whatever the room.
    The recipient also sees the original message replaced by an empty copy that identifies
    the deletion in both sliding sync and history.

Needs what scripts/fedlab.py needs. Takes a few seconds.

Usage: scripts/clientendpointstest.py [--keep]
"""
import urllib.parse, uuid

from fedlab import check, run_lab

ENCRYPTION = {"type": "m.room.encryption", "state_key": "", "content": {"algorithm": "m.megolm.v1.aes-sha2"}}


def check_redactions(hs, version, room_id, alice, a, b):
    """Bob reads Alice's message, then checks the deletion in sync and history."""
    q = urllib.parse.quote
    room = f"/_matrix/client/v3/rooms/{q(room_id)}"
    classic = "/_matrix/client/v3/sync?timeout=0"
    sliding = "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync?timeout=0"
    label = f"room version {version}"

    def request(method, path, body, token):
        status, reply = hs.req(method, path, body, token)
        if status != 200:
            raise AssertionError(f"{label}, {method} {path}: HTTP {status}")
        return reply

    def timeline(reply):
        return reply["rooms"]["join"][room_id]["timeline"]["events"]

    content = {"msgtype": "m.text", "body": "said in haste"}
    target = request("PUT", f"{room}/send/m.room.message/{uuid.uuid4().hex}", content, a)["event_id"]
    before = request("GET", classic, None, b)
    messages = [e for e in timeline(before) if e["type"] == "m.room.message"]
    check(len(messages) == 1 and messages[0]["event_id"] == target
          and messages[0]["sender"] == alice and messages[0]["content"] == content,
          f"{label}, Bob sees Alice's original message before deletion")

    redaction = request("PUT", f"{room}/redact/{q(target)}/{uuid.uuid4().hex}", {"reason": "regret"}, a)["event_id"]
    check(all(isinstance(i, str) and i for i in (target, redaction)) and target != redaction,
          f"{label}, the message and its redaction have distinct IDs")

    def matches(event):
        return (event.get("type") == "m.room.redaction" and event.get("event_id") == redaction
                and event.get("sender") == alice and event.get("redacts") == target
                and event.get("content", {}).get("redacts") == target)

    def verify(source, events, *, history):
        redactions = [e for e in events if e["type"] == "m.room.redaction" or e.get("event_id") == redaction]
        check(len(redactions) == 1 and matches(redactions[0]),
              f"{label}, {source} has Alice's redaction with the target in both fields")
        deleted = [e for e in events if e["type"] == "m.room.message" or e.get("event_id") == target]
        if not history:
            check(not deleted, f"{label}, {source} does not replay the message after the sync token")
            return
        check(len(deleted) == 1 and deleted[0]["type"] == "m.room.message"
              and deleted[0].get("event_id") == target and deleted[0].get("sender") == alice
              and deleted[0].get("content") == {}
              and matches(deleted[0].get("unsigned", {}).get("redacted_because", {})),
              f"{label}, {source} has one empty copy of the message linked to that redaction")

    since = q(before["next_batch"], safe="")
    reply = request("GET", f"{classic}&since={since}", None, b)
    verify("classic sync", timeline(reply), history=False)
    body = {"conn_id": uuid.uuid4().hex[:8], "lists": {"all": {"ranges": [[0, 9]], "timeline_limit": 5, "required_state": []}}}
    reply = request("POST", sliding, body, b)
    verify("sliding sync", reply["rooms"][room_id]["timeline"], history=True)
    reply = request("GET", f"{room}/messages?dir=b&limit=5", None, b)
    verify("/messages", reply["chunk"], history=True)


def run(hs, peers):
    q = urllib.parse.quote
    (alice, a), (bob, b), (carol, c) = (hs.register(n) for n in ("alice", "bob", "carol"))

    print("-- capabilities under r0")
    st, v3 = hs.req("GET", "/_matrix/client/v3/capabilities", None, a)
    st0, r0 = hs.req("GET", "/_matrix/client/r0/capabilities", None, a)
    check(st == 200 and st0 == 200 and r0 == v3 and "m.room_versions" in r0.get("capabilities", {}), f"the r0 path gives the same answer as v3 ({st0})")
    st0, r0 = hs.req("GET", "/_matrix/client/r0/capabilities")
    check(st0 == 401, f"and asks for a token like v3 does ({st0} {r0.get('errcode')})")

    print("-- the length of a device ID")
    long_id = "".join(uuid.uuid4().hex for _ in range(200))
    login = {"type": "m.login.password", "identifier": {"type": "m.id.user", "user": "alice"}, "password": "pwpwpwpw"}
    register = {"username": "dave", "password": "pwpwpwpw", "auth": {"type": "m.login.dummy"}}
    got = [hs.req("POST", f"/_matrix/client/v3/{path}", {**body, "device_id": device})
           for path, body in (("login", login), ("register", register)) for device in (long_id, long_id[:256], long_id[:255])]
    check([(st, r.get("errcode")) for st, r in got] == [(400, "M_INVALID_PARAM"), (400, "M_INVALID_PARAM"), (200, None)] * 2,
          f"at most 255 bytes, also for a new account, whose name stays free ({[(st, r.get('errcode')) for st, r in got]})")

    print("-- third-party identifiers")
    st, r = hs.req("GET", "/_matrix/client/v3/account/3pid", None, a)
    check(st == 200 and r == {"threepids": []}, f"the list is there and empty ({st} {r})")
    st, r = hs.req("GET", "/_matrix/client/v3/account/3pid")
    check(st == 401, f"for whoever has a token ({st} {r.get('errcode')})")

    print("-- /keys/changes and who shares a room")

    def token_of(access_token):
        st, r = hs.req("GET", "/_matrix/client/v3/sync?timeout=0", None, access_token)
        assert st == 200, r
        return r["next_batch"]

    def changes(access_token, since, until):
        st, r = hs.req("GET", f"/_matrix/client/v3/keys/changes?from={q(since)}&to={q(until)}", None, access_token)
        assert st == 200, r
        return sorted(r.get("changed", [])), sorted(r.get("left", []))

    def act(access_token, room_id, action, body=None):
        st, r = hs.req("POST", f"/_matrix/client/v3/rooms/{q(room_id)}/{action}", body or {}, access_token)
        assert st == 200, (action, r)

    st, created = hs.req("POST", "/_matrix/client/v3/createRoom", {"preset": "private_chat", "initial_state": [ENCRYPTION], "invite": [bob]}, a)
    assert st == 200, created
    room_id = created["room_id"]
    invited = token_of(a)
    act(b, room_id, "join")
    joined = token_of(a)
    check(changes(a, invited, joined) == ([bob], []), f"someone who goes from invited to joined is in `changed` ({changes(a, invited, joined)})")
    check(changes(a, joined, token_of(a)) == ([], []), "and not again when nothing happened since")
    act(b, room_id, "leave")
    gone = token_of(a)
    check(changes(a, joined, gone) == ([], [bob]), f"someone who leaves the only shared room is in `left` ({changes(a, joined, gone)})")
    # Alice comes into a room where others already are.
    st, created = hs.req("POST", "/_matrix/client/v3/createRoom", {"preset": "public_chat", "initial_state": [ENCRYPTION]}, c)
    assert st == 200, created
    carols_room = created["room_id"]
    before = token_of(a)
    act(a, carols_room, "join")
    after = token_of(a)
    check(changes(a, before, after)[0] == sorted([alice, carol]), f"the members of a room the user joins are in `changed` ({changes(a, before, after)})")
    act(a, carols_room, "leave")
    check(changes(a, after, token_of(a)) == ([], [carol]), f"and in `left` when the user goes again ({changes(a, after, token_of(a))})")

    print("-- a deletion, as clients are given it")
    for version in ("12", "10"):
        st, created = hs.req("POST", "/_matrix/client/v3/createRoom", {"preset": "private_chat", "room_version": version, "invite": [bob]}, a)
        assert st == 200, created
        room_id = created["room_id"]
        act(b, room_id, "join")
        check_redactions(hs, version, room_id, alice, a, b)

    print("-- a room of version 1 is announced in the log")
    announced = lambda room_id: [l for l in hs.log_lines("a room of version 1 has come to this server") if room_id in l]
    st, r = hs.req("POST", "/_matrix/client/v3/createRoom", {"room_version": "1"}, c)
    check(st == 200, f"a room of version 1 can still be created ({st} {r.get('errcode')})")
    old_room = r.get("room_id", "!none")
    st, r = hs.req("POST", f"/_matrix/client/v3/join/{q(old_room)}", {}, c)
    lines = announced(old_room)
    check(len(lines) == 1 and " WARN " in lines[0], f"and the server warns about it, once ({len(lines)} lines)")
    st, r = hs.req("POST", "/_matrix/client/v3/createRoom", {}, c)
    assert st == 200, r
    check(not announced(r["room_id"]) and len(hs.log_lines("a room of version 1 has come to this server")) == 1, "a room of the current version is not announced")

    print("-- paging through a room comes to an end, both ways")
    st, r = hs.req("POST", "/_matrix/client/v3/createRoom", {}, carol_token := c)
    assert st == 200, r
    pages = f"/_matrix/client/v3/rooms/{q(r['room_id'])}"
    sent = []
    for n in range(5):
        st, r = hs.req("PUT", f"{pages}/send/m.room.message/{uuid.uuid4().hex}", {"msgtype": "m.text", "body": str(n)}, carol_token)
        assert st == 200, r
        sent.append(r["event_id"])
    # Around the second message, with the first before it and the third after it.
    st, around = hs.req("GET", f"{pages}/context/{q(sent[1])}?limit=2", None, carol_token)
    assert st == 200 and [e["event_id"] for e in around["events_after"]] == [sent[2]], around

    def page(direction, token):
        """Follow `end` from `token` until it is missing; the events seen and the answers it
        took, or None when it had not stopped after 30."""
        seen = []
        for answers in range(1, 31):
            st, r = hs.req("GET", f"{pages}/messages?dir={direction}&limit=2&from={q(token)}", None, carol_token)
            assert st == 200, r
            seen += [e["event_id"] for e in r["chunk"]]
            if "end" not in r:
                return seen, answers, r["chunk"]
            token = r["end"]
        return seen, None, None

    seen, answers, last = page("f", around["end"])
    check(answers is not None and last == [], f"forwards from the second message: `end` is left out of the empty page at the newest event ({answers} answers)")
    check(seen == sent[3:], f"after every later message was handed out, once and in order ({len(seen)} events)")
    seen, answers, last = page("b", around["start"])
    check(answers is not None and last == [], f"backwards: `end` is left out of the empty page at the start of the room ({answers} answers)")
    check(seen and len(seen) == len(set(seen)) and not set(seen) & set(sent), f"after what the room began with was handed out, once ({len(seen)} events)")
    st, r = hs.req("GET", f"{pages}/messages?dir=b&limit=3", None, carol_token)
    check(st == 200 and len(r["chunk"]) == 3 and "end" in r, "a page with events on it has its `end`")


if __name__ == "__main__":
    run_lab(["mock"], run)
