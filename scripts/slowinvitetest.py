#!/usr/bin/env python3
"""A room goes on while the server of an invited user thinks.

An invitation for a user of another server is signed by that server before it counts. The room
is not locked while it does:

  * messages are sent, and others join through this server, before the invitation is answered;
  * the invitation counts afterwards: it is in the room's state with the signatures of both
    servers (and of the room's policy server), the other servers in the room get it, and what
    comes next ties up both branches;
  * not if the inviter was kicked or lost the power to invite in the meantime, or the invited
    user was banned or joined. The inviter hears that, and the room stays as it was;
  * who is in the room sees it once, in either kind of sync;
  * the invited user joins with it, whether the room stood still or went on, also with a join
    that is built on the invitation alone. One that is built on what came beside it is not
    allowed there, as the user was not invited on that branch.

Needs what scripts/fedlab.py needs. Takes about half a minute.

Usage: scripts/slowinvitetest.py [--keep]     (--keep leaves the work directory and database)
"""
import json, re, threading, time, urllib.parse, uuid

from fedlab import KEPT_TOP, SERVER_NAME, check, query, run_lab, signed_event, wait_for

API = "/_matrix/client/v3"


def q(text):
    return urllib.parse.quote(text, safe="")


class Invited:
    """The side of the invited users on a mock server."""

    def __init__(self, peer):
        self.peer = peer
        self.taken = []
        # When each question came in and when it was answered.
        self.times = []
        self.delay = 0
        # What happens in the room while the server thinks.
        self.meanwhile = None
        peer.put_routes.append((re.compile(r"/_matrix/federation/v2/invite/"), self.take))

    def take(self, handler, m, body):
        event = body["event"]
        self.taken.append(event["state_key"])
        started = time.time()
        time.sleep(self.delay)
        self.times.append((started, time.time()))
        if self.meanwhile:
            self.meanwhile()
        redacted = {k: v for k, v in event.items() if k in KEPT_TOP}
        redacted["content"] = {"membership": "invite"}
        event["signatures"][self.peer.name] = {"ed25519:k1": self.peer.sign(redacted)}
        handler.answer(200, {"event": event})


def scenario(hs, peers):
    slow = Invited(peers["slow"])
    resident, policy = peers["resident"], peers["policy"]
    alice, a = hs.register("alice")
    bob, b = hs.register("bob")

    def call(method, path, body, token):
        started = time.time()
        try:
            st, r = hs.req(method, API + path, body, token)
        except OSError as error:
            st, r = 0, {"error": str(error)}
        return st, r, time.time() - started

    def create(token=a, **extra):
        return call("POST", "/createRoom", {"preset": "public_chat", "room_version": "11", **extra}, token)

    def room(**extra):
        st, r, _ = create(**extra)
        assert st == 200, r
        return r["room_id"]

    def say(room_id, token, body="hello"):
        return call("PUT", f"/rooms/{q(room_id)}/send/m.room.message/{uuid.uuid4().hex}", {"msgtype": "m.text", "body": body}, token)

    def do(what, room_id, user, token=a):
        return call("POST", f"/rooms/{q(room_id)}/{what}", {"user_id": user}, token)

    def member(room_id, user):
        """(membership, event ID) of `user` in the room's current state."""
        st, events = hs.req("GET", f"{API}/rooms/{q(room_id)}/state", None, a)
        assert st == 200, events
        found = [e for e in events if e["type"] == "m.room.member" and e["state_key"] == user]
        return (found[0]["content"]["membership"], found[0]["event_id"]) if found else (None, None)

    def stored(event_id):
        rows = query(f"SELECT json FROM events WHERE event_id = '{event_id}'")
        return json.loads(rows[0][0]) if rows else {}

    def sent_to_resident(room_id):
        return [pdu for req in resident.requests() for pdu in req["body"].get("pdus", []) if pdu.get("room_id") == room_id]

    # ------------------------------------------------------------------------------------
    print("-- the room goes on while the other server thinks")
    hall = room()
    resident.join(hs.fed, hall, "carol")
    assert call("POST", f"/join/{q(hall)}", {}, b)[0] == 200
    guest = f"@guest:{slow.peer.name}"
    slow.delay = 6
    result = {}
    thread = threading.Thread(target=lambda: result.update(invited=do("invite", hall, guest)))
    thread.start()
    assert wait_for(lambda: slow.taken, 10)
    st, r, took = say(hall, b, "meanwhile")
    check(st == 200 and not slow.times, f"a message is sent before the answer is there ({st}, {took:.1f} s)")
    started = time.time()
    resident.join(hs.fed, hall, "dave")
    took = time.time() - started
    check(not slow.times, f"and somebody joins through this server ({took:.1f} s)")
    thread.join()
    st, r, took = result["invited"]
    membership, event_id = member(hall, guest)
    check(st == 200 and membership == "invite", f"the invitation counts afterwards ({st}, {r}, {membership})")
    signed = stored(event_id).get("signatures", {}) if event_id else {}
    check(set(signed) == {SERVER_NAME, slow.peer.name}, f"with the signatures of both servers ({sorted(signed)})")
    check(wait_for(lambda: any(pdu.get("state_key") == guest for pdu in sent_to_resident(hall)), 10, 0.2), "another server in the room gets it")
    st, r, _ = say(hall, a, "afterwards")
    sent = stored(r["event_id"])
    ends = [row[0] for row in query(f"SELECT event_id FROM forward_extremities WHERE room_id = '{hall}'")]
    check(ends == [r["event_id"]], f"what comes next ties up both branches ({len(sent.get('prev_events', []))} prev events, {len(ends)} ends)")
    slow.delay = 0

    # ------------------------------------------------------------------------------------
    print("-- who is invited joins, and who is there sees it")
    closed = room(preset="private_chat")
    assert do("invite", closed, bob)[0] == 200 and call("POST", f"/join/{q(closed)}", {}, b)[0] == 200
    seen, stop = {"classic": [], "sliding": []}, threading.Event()

    def classic():
        since = ""
        while not stop.is_set():
            st, r = hs.req("GET", f"{API}/sync?timeout=300{since}", None, b)
            assert st == 200, r
            since = f"&since={q(r['next_batch'])}"
            for part in ("timeline", "state"):
                seen["classic"] += [e["event_id"] for e in r.get("rooms", {}).get("join", {}).get(closed, {}).get(part, {}).get("events", [])]

    def sliding():
        pos, lists = "", {"all": {"ranges": [[0, 20]], "timeline_limit": 5, "required_state": []}}
        while not stop.is_set():
            st, r = hs.req("POST", f"/_matrix/client/unstable/org.matrix.simplified_msc3575/sync?timeout=300{pos}", {"conn_id": "seen", "lists": lists}, b)
            assert st == 200, r
            pos = f"&pos={q(r['pos'])}"
            seen["sliding"] += [e["event_id"] for e in r.get("rooms", {}).get(closed, {}).get("timeline", [])]

    watchers = [threading.Thread(target=watch) for watch in (classic, sliding)]
    for watcher in watchers:
        watcher.start()
    assert wait_for(lambda: seen["classic"] and seen["sliding"], 10)

    def invited(name, goes_on):
        """An invitation for `name`, while bob says something or not: its event ID and that of what he said."""
        said = []
        slow.meanwhile = (lambda: said.append(say(closed, b, f"while {name} is invited")[1]["event_id"])) if goes_on else None
        st, r, _ = do("invite", closed, f"@{name}:{slow.peer.name}")
        slow.meanwhile = None
        assert st == 200, r
        return member(closed, f"@{name}:{slow.peer.name}")[1], *said

    def enters(name, built_on=None):
        """The answer to a join by the template, or built on `built_on` instead, and the event."""
        user, event_id, event = slow.peer.make_join_event(hs.fed, closed, name)
        if built_on:
            event = {k: v for k, v in event.items() if k not in ("hashes", "signatures")} | {"prev_events": built_on}
            event_id, event = signed_event(slow.peer.name, slow.peer.key, "ed25519:k1", event)
        st, r = slow.peer.fed(hs.fed, "PUT", f"/_matrix/federation/v2/send_join/{q(closed)}/{q(event_id)}", event)
        return st, r.get("error", ""), member(closed, user)[0], event

    invitations = []
    for name, goes_on, what in (("still", False, "the room stood still"), ("along", True, "the room went on")):
        invitations.append(invited(name, goes_on)[0])
        st, error, membership, event = enters(name)
        check(st == 200 and membership == "join" and invitations[-1] in event["auth_events"], f"{what}: the invited user joins with the invitation ({st} {error}, {membership}, {len(event['prev_events'])} prev events)")
    invitation, said = invited("branch", True)
    invitations.append(invitation)
    st, error, membership, event = enters("branch", [invitation])
    check(st == 200 and membership == "join", f"also with a join that is built on the invitation alone ({st} {error}, {membership})")
    st, state = hs.req("GET", f"{API}/rooms/{q(closed)}/state", None, a)
    by = [e["event_id"] for e in state if e["type"] in ("m.room.create", "m.room.power_levels") or (e["type"], e["state_key"]) == ("m.room.member", event["sender"])]
    text = {"type": "m.room.message", "room_id": closed, "sender": event["sender"], "content": {"msgtype": "m.text", "body": "here I am"},
            "auth_events": by,
            "prev_events": [member(closed, event["sender"])[1]], "depth": event["depth"] + 1, "origin_server_ts": int(time.time() * 1000)}
    text_id, text = signed_event(slow.peer.name, slow.peer.key, "ed25519:k1", text)
    st, r = slow.peer.fed(hs.fed, "PUT", f"/_matrix/federation/v1/send/{uuid.uuid4().hex}", {"origin": slow.peer.name, "origin_server_ts": text["origin_server_ts"], "pdus": [text], "edus": []})
    check(st == 200 and wait_for(lambda: all(text_id in ids for ids in seen.values()), 10), f"who is heard in the room then ({st}, {r})")
    invitation, said = invited("beside", True)
    invitations.append(invitation)
    st, error, membership, event = enters("beside", [said])
    check(st == 403 and membership == "invite", f"but not on the branch without the invitation ({st} {error}, {membership})")
    st, error, membership, event = enters("beside")
    check(st == 200 and membership == "join", f"where the template does not put it ({st} {error}, {membership})")
    last = say(closed, a, "the end")[1]["event_id"]
    assert wait_for(lambda: all(last in ids for ids in seen.values()), 10)
    stop.set()
    for watcher in watchers:
        watcher.join()
    times = {kind: [ids.count(invitation) for invitation in invitations] for kind, ids in seen.items()}
    check(times == {"classic": [1] * 4, "sliding": [1] * 4}, f"bob, who syncs all the while, sees each invitation once ({times})")

    # ------------------------------------------------------------------------------------
    print("-- what happened in the meantime counts")

    def invite_while(what, happens, inviter=b, promoted=True):
        """The answer to an invitation by bob during which `happens(room, invited user)`, and
        what the invited user is in the room then."""
        room_id = room(power_level_content_override={"users": {alice: 100, bob: 50 if promoted else 0}, "invite": 50})
        assert call("POST", f"/join/{q(room_id)}", {}, b)[0] == 200
        user = f"@{what}:{slow.peer.name}"
        slow.meanwhile = lambda: happens(room_id, user)
        st, r, _ = do("invite", room_id, user, inviter)
        slow.meanwhile = None
        return room_id, st, r.get("errcode"), member(room_id, user)[0]

    room_id, *got = invite_while("kicked", lambda room_id, _: do("kick", room_id, bob))
    check(got == [403, "M_FORBIDDEN", None], f"the inviter was kicked ({got})")
    got = invite_while("demoted", lambda room_id, _: call("PUT", f"/rooms/{q(room_id)}/state/m.room.power_levels/", {"users": {alice: 100}, "invite": 50}, a))[1:]
    check(list(got) == [403, "M_FORBIDDEN", None], f"the inviter may not invite any more ({got})")
    got = invite_while("banned", lambda room_id, user: do("ban", room_id, user))[1:]
    check(list(got) == [403, "M_FORBIDDEN", "ban"], f"the invited user was banned ({got})")
    got = invite_while("joined", lambda room_id, _: slow.peer.join(hs.fed, room_id, "joined"))[1:]
    check(list(got) == [403, "M_FORBIDDEN", "join"], f"the invited user joined ({got})")
    room_id, *got = invite_while("twice", lambda room_id, user: (setattr(slow, "meanwhile", None), do("invite", room_id, user)))
    check(got == [200, None, "invite"], f"somebody else invited the user as well ({got})")
    check(say(room_id, a)[0] == 200, "and the room goes on")

    # ------------------------------------------------------------------------------------
    print("-- a room with a policy server")
    policy.policy_mode = "sign"
    guarded = room()
    policy.join(hs.fed, guarded, "bot")
    st, r, _ = call("PUT", f"/rooms/{q(guarded)}/state/m.room.policy/", policy.policy_content(), a)
    assert st == 200, r
    slow.meanwhile = lambda: say(guarded, a, "meanwhile")
    st, r, _ = do("invite", guarded, guest)
    slow.meanwhile = None
    membership, event_id = member(guarded, guest)
    asked = [pdu for pdu in policy.policy_asked() if pdu.get("state_key") == guest]
    check(st == 200 and membership == "invite" and policy.policy_signed(stored(event_id)) and len(asked) == 1,
          f"it signs the invitation, once ({st}, {membership}, asked {len(asked)} times)")


if __name__ == "__main__":
    run_lab(["slow", "resident", "policy"], scenario)
