#!/usr/bin/env python3
"""Invitations over version 1 of the federation API, for rooms of version 1 and 2.

Before version 2 of `/invite` a server sent the event alone, with the room's state in its
`unsigned`, and got `[200, {"event": …}]` back. The spec keeps that for rooms of version 1 and 2:
a server takes both, and one that gets a 400 or 404 to version 2 tries again with version 1.
This server did neither. On a throwaway server, with mock servers that invite and are invited:

  * an invitation over v1 gives the event back signed by the invitee's server and otherwise as it
    came, and reaches the invitee with the room's name;
  * one is refused as over v2, with the same answer: without a signature, with a wrong one, of
    another server's user, for another server's user, for nobody, for another room, with another
    membership, and by a user who takes no invitations. The refused reach nobody;
  * the request does not say the room's version: a room that this server or the state sent along
    knows as newer is refused with M_INCOMPATIBLE_ROOM_VERSION, and so is an event without an ID;
  * a room taken for version 1 that turns out to be version 2 is one after the join;
  * our invitation goes out over v2, and after a 400 or 404, in a room of version 1 or 2, once
    more over v1. Not after another refusal and not in newer rooms;
  * what comes back over v1 is checked like an answer to v2; a server that has neither, or that
    refuses, is heard: the inviter gets its error, and nobody is invited.

Needs what scripts/fedlab.py needs. Takes about ten seconds.

Usage: scripts/invitev1test.py [--keep]     (--keep leaves the work directory and database)
"""
import copy, re, time, urllib.parse, uuid

from nacl.signing import SigningKey, VerifyKey

from fedlab import SERVER_NAME, canonical, check, query, redacted_v1, reference_v1, run_lab, signed_event_v1, unb64, wait_for

API, FED = "/_matrix/client/v3", "/_matrix/federation"


def q(text):
    return urllib.parse.quote(text, safe="")


def unq(text):
    return urllib.parse.unquote(text)


class OldRoom:
    """A room of version 1 or 2 on a mock server, made by its user `host`."""

    def __init__(self, peer, version, name):
        self.peer, self.version, self.name = peer, version, name
        self.id, self.host = f"!{uuid.uuid4().hex[:12]}:{peer.name}", f"@host:{peer.name}"
        self.events = []
        self.add("m.room.create", "", {"creator": self.host, "room_version": version})
        self.add("m.room.member", self.host, {"membership": "join"})
        self.add("m.room.power_levels", "", {"users": {self.host: 100}})
        self.add("m.room.join_rules", "", {"join_rule": "invite"})
        self.add("m.room.name", "", {"name": name})

    def event(self, kind, state_key, content, sender=None):
        """An event at the end of the room, not added to it."""
        now = {(e["type"], e["state_key"]): e for e in self.events}
        sender = sender or self.host
        needed = [("m.room.create", ""), ("m.room.power_levels", ""), ("m.room.member", sender)]
        if content.get("membership") in ("join", "invite"):
            needed.append(("m.room.join_rules", ""))
        auth = [now[k] for k in needed if k in now]
        return signed_event_v1(self.peer.name, self.peer.key, "ed25519:k1", {
            "type": kind, "room_id": self.id, "sender": sender, "state_key": state_key, "content": content,
            "auth_events": [reference_v1(e) for e in auth], "prev_events": [reference_v1(e) for e in self.events[-1:]],
            "depth": len(self.events) + 1, "origin_server_ts": int(time.time() * 1000)})

    def add(self, *args):
        self.events.append(self.event(*args))
        return self.events[-1]

    def invite(self, user, **content):
        return self.event("m.room.member", user, {"membership": "invite", **content})

    def stripped(self, *kinds):
        """The room's state as an invitation carries it."""
        return [{k: e[k] for k in ("type", "state_key", "sender", "content")} for e in self.events if e["type"] in kinds]

    def serve_members(self, sent):
        """Let its peer answer `make_join`, `make_leave` and what follows on them, for this room
        alone. The events that come are added to `sent`."""
        def make(handler, m):
            kind, user = m.group(1), unq(m.group(3))
            if unq(m.group(2)) != self.id:
                return handler.answer(404, {"errcode": "M_NOT_FOUND", "error": "another room"})
            handler.answer(200, {"room_version": self.version, "event": {
                k: v for k, v in self.event("m.room.member", user, {"membership": kind}, user).items() if k not in ("event_id", "hashes", "signatures")}})

        def send(handler, m, body):
            sent.append(body)
            handler.answer(200, {"state": self.events, "auth_chain": self.events, "event": body, "members_omitted": False} if m.group(1) == "join" else {})

        self.peer.routes.insert(0, (re.compile(rf"{FED}/v1/make_(join|leave)/([^/]+)/([^/?]+)"), make))
        self.peer.put_routes.insert(0, (re.compile(rf"{FED}/v2/send_(join|leave)/"), send))


def scenario(hs, peers):
    remote, stranger = peers["remote"], peers["stranger"]
    alice, a = hs.register("alice")
    grump, g = hs.register("grump")
    st, r = hs.req("PUT", f"{API}/user/{q(grump)}/account_data/m.invite_permission_config", {"default_action": "block"}, g)
    assert st == 200, r
    st, r = remote.fed(hs.fed, "GET", "/_matrix/key/v2/server")
    our_keys = {k: VerifyKey(unb64(v["key"])) for k, v in r["verify_keys"].items()}

    def v1(event, state=None, room=None, event_id=None, peer=remote):
        """The event sent over v1, with `state` in its `unsigned`."""
        body = dict(event)
        if state is not None:
            body["unsigned"] = {"invite_room_state": state, "age": 7}
        return body, peer.fed(hs.fed, "PUT", f"{FED}/v1/invite/{q(room or event['room_id'])}/{q(event_id or event.get('event_id', '$none'))}", body)

    def v2(event, version, state):
        return remote.fed(hs.fed, "PUT", f"{FED}/v2/invite/{q(event['room_id'])}/{q(event['event_id'])}", {"room_version": version, "event": event, "invite_room_state": state})

    def invites(token):
        st, r = hs.req("GET", API + "/sync", None, token)
        assert st == 200, r
        return r.get("rooms", {}).get("invite", {})

    def signed_by_us(event):
        """Whether the event has a valid signature of the homeserver, in the form of versions 1 and 2."""
        for key_id, sig in event.get("signatures", {}).get(SERVER_NAME, {}).items():
            try:
                our_keys[key_id].verify(canonical(redacted_v1(event)), unb64(sig))
                return True
            except Exception:
                pass
        return False

    print("-- invited over v1")
    rooms = {}
    for version in ("1", "2"):
        room = rooms[version] = OldRoom(remote, version, f"The old room {version}")
        sent, (st, r) = v1(room.invite(alice), room.stripped("m.room.create", "m.room.name", "m.room.join_rules"))
        check(st == 200 and isinstance(r, list) and len(r) == 2 and r[0] == 200 and list(r[1]) == ["event"], f'version {version}: the answer is [200, {{"event": …}}] ({st}, {str(r)[:80]})')
        event = r[1]["event"] if isinstance(r, list) else {}
        check(signed_by_us(event), f"the event in it is signed by the invitee's server ({list(event.get('signatures', {}))})")
        bare = copy.deepcopy(event)
        bare.get("signatures", {}).pop(SERVER_NAME, None)
        check(bare == sent, "and is otherwise as it was sent, its unsigned part included")
        state = {e["type"]: e["content"] for e in invites(a).get(room.id, {}).get("invite_state", {}).get("events", [])}
        check(state.get("m.room.name") == {"name": room.name} and state.get("m.room.member", {}).get("membership") == "invite", f"alice is invited and sees the room's name ({state.get('m.room.name')})")
        found = query(f"SELECT room_version FROM rooms WHERE room_id = '{room.id}'")
        check(found == [[version]], f"the room is taken for version {version}, as its create event says ({found})")

    print("-- refused, as over v2")
    room = OldRoom(remote, "1", "Nobody gets here")
    state = room.stripped("m.room.create")
    before = set(invites(a))
    good = room.invite(alice)
    unsigned = {k: v for k, v in good.items() if k != "signatures"}
    forged = signed_event_v1(remote.name, SigningKey.generate(), "ed25519:k1", room.invite(alice))
    renamed = {**good, "event_id": f"$another:{remote.name}"}
    foreign = room.event("m.room.member", alice, {"membership": "invite"}, f"@someone:{stranger.name}")
    for what, event, expected in (
        ("without a signature", unsigned, "M_FORBIDDEN"),
        ("signed with another key", forged, "M_FORBIDDEN"),
        ("whose ID was changed", renamed, "M_FORBIDDEN"),
        ("from a user of another server", foreign, "M_FORBIDDEN"),
        ("for a user of another server", room.invite(f"@bob:{stranger.name}"), "M_FORBIDDEN"),
        ("for nobody", room.invite(f"@nobody:{SERVER_NAME}"), "M_FORBIDDEN"),
        ("that is a leave", room.event("m.room.member", alice, {"membership": "leave"}), "M_FORBIDDEN"),
        ("that is a message", room.event("m.room.message", alice, {"membership": "invite"}), "M_FORBIDDEN"),
        ("for a user who takes no invitations", room.invite(grump), None),
    ):
        _, (st, r) = v1(event, state)
        st2, r2 = v2(event, "1", state)
        check(st == 403 and expected in (r.get("errcode"), None) and (st, r) == (st2, r2), f"an invitation {what} ({st}, {r}{'' if (st, r) == (st2, r2) else f'; v2: {st2}, {r2}'})")
    _, (st, r) = v1(good, state, room=f"!elsewhere:{remote.name}")
    check(st == 403, f"an invitation for another room than the path says ({st}, {r})")
    _, (st, r) = v1(good, state, peer=stranger)
    check(st == 403, f"an invitation that another server passes on ({st}, {r})")
    st, r = remote.fed(hs.fed, "PUT", f"{FED}/v1/invite/{q(room.id)}/{q('$x')}", ["no", "event"])
    check((st, r.get("errcode")) == (400, "M_BAD_JSON"), f"something that is no event ({st}, {r})")
    check(set(invites(a)) == before and invites(g) == {}, f"none of them invites anyone ({set(invites(a)) - before})")

    print("-- newer rooms")
    st, r = hs.req("POST", API + "/createRoom", {"preset": "public_chat", "room_version": "11"}, a)
    assert st == 200, r
    known = OldRoom(remote, "1", "Known here as version 11")
    known.id = r["room_id"]
    _, (st, r) = v1(known.invite(grump), known.stripped("m.room.create"))
    check((st, r.get("errcode"), r.get("room_version")) == (400, "M_INCOMPATIBLE_ROOM_VERSION", "11"), f"a room this server knows as version 11 ({st}, {r})")
    for version in ("3", "11", "12"):
        newer = OldRoom(remote, version, "Newer")
        _, (st, r) = v1(newer.invite(alice), newer.stripped("m.room.create"))
        check((st, r.get("errcode"), r.get("room_version")) == (400, "M_INCOMPATIBLE_ROOM_VERSION", version), f"a room of version {version} by its create event ({st}, {r})")
    newer = OldRoom(remote, "1", "Without an ID")
    event = newer.invite(alice)
    del event["event_id"]
    _, (st, r) = v1(event)
    check(st in (400, 403) and newer.id not in invites(a), f"an event without an ID, as newer rooms have them ({st}, {r})")

    print("-- a room whose version was not told")
    joins = []
    room = OldRoom(remote, "2", "A second version")
    room.serve_members(joins)
    invite = room.add("m.room.member", alice, {"membership": "invite"})
    _, (st, r) = v1(invite, room.stripped("m.room.name"))
    check(st == 200 and room.id in invites(a), f"alice is invited ({st})")
    kept = lambda: query(f"SELECT room_version FROM rooms WHERE room_id = '{room.id}'")
    check(kept() == [["1"]], f"it is taken for version 1 ({kept()})")
    st, r = hs.req("POST", f"{API}/join/{q(room.id)}?via={q(remote.name)}", {}, a)
    check(st == 200 and kept() == [["2"]], f"once she joins it is version 2 ({st}, {r.get('error', '')}, {kept()})")
    named = [ref[0] for ref in joins[0]["prev_events"]] if joins else None
    check(named == [room.events[-1]["event_id"]] and joins[0]["prev_events"] == [reference_v1(room.events[-1])], f"her join names the room's last event by ID and hash ({joins and joins[0]['prev_events']})")
    st, r = hs.req("GET", f"{API}/rooms/{q(room.id)}/state", None, a)
    seen = sorted({e["type"] for e in r}) if st == 200 else r
    check(st == 200 and set(seen) >= {e["type"] for e in room.events}, f"and she sees the room ({st}, {seen})")
    text = "hello, old friends"
    st, r = hs.req("PUT", f"{API}/rooms/{q(room.id)}/send/m.room.message/1", {"msgtype": "m.text", "body": text}, a)
    arrived = lambda: [p for t in remote.requests() for p in t["body"].get("pdus", []) if p["content"].get("body") == text]
    check(st == 200 and wait_for(arrived, 10), f"her message reaches the other server ({st})")
    leaves = []
    declined = rooms["1"]
    declined.serve_members(leaves)
    st, r = hs.req("POST", f"{API}/rooms/{q(declined.id)}/leave", {}, a)
    check(st == 200 and declined.id not in invites(a) and leaves and leaves[0]["prev_events"] == [reference_v1(declined.events[-1])],
          f"an invitation over v1 can be declined ({st}, {[ev['prev_events'] for ev in leaves]})")

    print("-- our invitations")
    asked = []
    v2_answer = [404, {"errcode": "M_UNRECOGNIZED", "error": "Unrecognized request"}]
    v1_mode = ["sign"]

    def countersigned(event):
        event.setdefault("signatures", {})[stranger.name] = {"ed25519:k1": stranger.sign(redacted_v1(event))}
        return event

    def take_v2(handler, m, body):
        asked.append(("v2", unq(m.group(1)), unq(m.group(2)), body))
        if v2_answer[0] == 200:
            return handler.answer(200, {"event": countersigned(body["event"])})
        handler.answer(*v2_answer)

    def take_v1(handler, m, body):
        asked.append(("v1", unq(m.group(1)), unq(m.group(2)), copy.deepcopy(body)))
        mode = v1_mode[0]
        if mode == "refuse":
            return handler.answer(403, {"errcode": "M_FORBIDDEN", "error": "not from you"})
        if mode == "missing":
            return handler.answer(404, {"errcode": "M_UNRECOGNIZED", "error": "neither do we know this one"})
        if mode == "forged":
            body["signatures"] = {}
        if mode == "bare":
            return handler.answer(200, {"event": countersigned(body)})
        if mode == "another":
            body["event_id"] = f"$another:{SERVER_NAME}"
        handler.answer(200, [200, {"event": countersigned(body)}])

    stranger.put_routes += [(re.compile(rf"{FED}/v2/invite/([^/]+)/([^/?]+)"), take_v2), (re.compile(rf"{FED}/v1/invite/([^/]+)/([^/?]+)"), take_v1)]
    count = iter(range(1000))

    def ours(version):
        st, r = hs.req("POST", API + "/createRoom", {"preset": "private_chat", "room_version": version, "name": "Ours"}, a)
        assert st == 200, r
        return r["room_id"]

    def invite(room):
        """Invites a new user of the other server: (status, answer, their membership, what was asked over which API)."""
        user = f"@guest{next(count)}:{stranger.name}"
        asked.clear()
        st, r = hs.req("POST", f"{API}/rooms/{q(room)}/invite", {"user_id": user}, a)
        _, member = hs.req("GET", f"{API}/rooms/{q(room)}/state/m.room.member/{q(user)}", None, a)
        return st, r, member.get("membership"), [api for api, *_ in asked]

    for version in ("1", "2"):
        room = ours(version)
        for status, code in ((404, "M_UNRECOGNIZED"), (400, "M_UNKNOWN")):
            v2_answer[:] = [status, {"errcode": code, "error": "what is this?"}]
            st, r, member, apis = invite(room)
            check((st, member, apis) == (200, "invite", ["v2", "v1"]), f"version {version}: after a {status} the invitation goes out over v1 and is taken ({st}, {member}, {apis}, {r})")
            if len(asked) == 2:
                (_, _, _, newer), (_, in_room, event_id, older) = asked
                extra = older.pop("unsigned", {})
                newer["event"].pop("unsigned", None)
                newer["event"]["signatures"].pop(stranger.name, None)
                check(older == newer["event"] and in_room == room and event_id == older["event_id"], "with the same event as the whole request")
                check(extra.get("invite_room_state") == newer["invite_room_state"] and {e["type"] for e in newer["invite_room_state"]} >= {"m.room.create", "m.room.name"}, f"and the room's state in its unsigned part ({len(extra.get('invite_room_state', []))} events)")
        v2_answer[:] = [403, {"errcode": "M_FORBIDDEN", "error": "the invitee says no"}]
        st, r, member, apis = invite(room)
        check((st, member, apis) == (403, None, ["v2"]) and "the invitee says no" in r.get("error", ""), f"version {version}: not after a 403, which the inviter gets ({st}, {member}, {apis}, {r})")
        v2_answer[:] = [200, None]
        st, r, member, apis = invite(room)
        check((st, member, apis) == (200, "invite", ["v2"]), f"version {version}: v2 alone where the server has it ({st}, {member}, {apis})")

    v2_answer[:] = [404, {"errcode": "M_UNRECOGNIZED", "error": "what is this?"}]
    for mode, what, text in (("refuse", "a refusal over v1", "not from you"), ("missing", "a server with neither", "what is this?"), ("forged", "an event without our signature", ""),
                             ("another", "another event", ""), ("bare", "an answer of another form", "")):
        v1_mode[0] = mode
        st, r, member, apis = invite(room)
        check(st >= 400 and member is None and apis == ["v2", "v1"] and text in r.get("error", ""), f"{what}: nobody is invited, and the inviter hears why ({st}, {member}, {apis}, {r})")
    v1_mode[0] = "sign"
    for version in ("3", "11", "12"):
        st, r, member, apis = invite(ours(version))
        check(st == 404 and member is None and apis == ["v2"], f"version {version}: no v1, whatever the answer ({st}, {member}, {apis})")


if __name__ == "__main__":
    run_lab(["remote", "stranger"], scenario)
