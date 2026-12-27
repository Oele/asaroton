#!/usr/bin/env python3
"""A redaction and the event it redacts, whichever comes first (tracker #461).

From room version 3 on every server accepts a redaction and decides itself whether it counts: when
its sender has the power to redact, or is on the same server as the event's sender. Until both are
there, clients are not to get the redaction ("Handling redactions" in the room versions). Asaroton
gave clients every redaction at once, and looked at it once: an event that came after its redaction
stayed readable for good. In rooms of version 1, 10, 11 and 12, with two mock servers:

  * a redaction whose event is not here stays away from classic and sliding sync, `/messages` and
    `/event`. When the event comes, a waiting sync gets it in its redacted form, and then the
    redaction. No client ever gets the text;
  * so it goes when the event is pushed, fetched as a missing event, or read back from history, and
    after a restart in between. A redaction at a gap does not hide the gap from clients;
  * a user of the same server as the event's sender may redact it. One of another server may not,
    unless they have the power; nor may a redaction reach into another room. Those stay hidden;
  * one that names its target where the room version does not look redacts nothing, and clients get
    it, if at all, without a target (tracker #473);
  * a second redaction of an event is shown, and the first stays the reason;
  * in version 1 the auth rules judge a redaction, and clients get it at once: also one that
    redacts itself, and two that redact each other;
  * our own users redact only their own events, or have the power: over `/redact`, over `/send` and
    as a delayed event. Theirs are not redacted by the word of another server either.

Needs what scripts/fedlab.py needs. Takes about half a minute.

Usage: scripts/redactionordertest.py [--keep]     (--keep leaves the work directory and database)
"""
import hashlib, json, re, threading, time, urllib.parse, uuid

from fedlab import b64, canonical, check, redacted_v11, reference_v1, run_lab, signed_event_v1, wait_for

API, FED = "/_matrix/client/v3", "/_matrix/federation"
SLIDING = "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync"
SECRET = "nobody may read this"


def q(text):
    return urllib.parse.quote(text, safe="")


class Room:
    """A room of one version that Alice made, with users of the mock servers in it. What Alice's
    clients are told is kept in `told`."""

    def __init__(self, hs, version, token):
        self.hs, self.version, self.token, self.told = hs, version, token, []
        self.id = self.ask("POST", "/createRoom", {"preset": "public_chat", "room_version": version})["room_id"]
        self.path = f"/rooms/{q(self.id)}"
        self.depth = 100
        self.pdus = {}

    def ask(self, method, path, body=None, token=None, status=200):
        st, r = self.hs.req(method, path if path.startswith("/_matrix") else API + path, body, token or self.token)
        assert st == status, (method, path, st, r)
        if token is None:
            self.told.append(json.dumps(r))
        return r

    def state(self):
        return {(e["type"], e["state_key"]): e["event_id"] for e in self.ask("GET", self.path + "/state")}

    def refs(self, peer, ids):
        """How events of this room refer to these, which the homeserver or this script has."""
        if self.version != "1":
            return ids
        for event_id in ids:
            if event_id not in self.pdus:
                st, r = peer.fed(self.hs.fed, "GET", f"{FED}/v1/event/{q(event_id)}")
                assert st == 200, (event_id, r)
                self.pdus[event_id] = r["pdus"][0]
        return [reference_v1(self.pdus[event_id]) for event_id in ids]

    def sign(self, peer, event):
        event.setdefault("origin_server_ts", int(time.time() * 1000))
        if self.version == "1":
            signed_event_v1(peer.name, peer.key, "ed25519:k1", event)
            event_id = event["event_id"]
        else:
            event["hashes"] = {"sha256": b64(hashlib.sha256(canonical(event)).digest())}
            # The members, messages and redactions made here are redacted alike from version 3 on.
            kept = canonical(redacted_v11(event))
            event["signatures"] = {peer.name: {"ed25519:k1": b64(peer.key.sign(kept).signature)}}
            event_id = "$" + b64(hashlib.sha256(kept).digest(), urlsafe=True)
        self.pdus[event_id] = event
        return event_id

    def join(self, peer, name):
        user = f"@{name}:{peer.name}"
        st, r = peer.fed(self.hs.fed, "GET", f"{FED}/v1/make_join/{q(self.id)}/{q(user)}?ver={self.version}")
        assert st == 200, (st, r)
        event = {k: v for k, v in r["event"].items() if k not in ("origin", "event_id", "hashes", "signatures")}
        event_id = self.sign(peer, event)
        st, r = peer.fed(self.hs.fed, "PUT", f"{FED}/v2/send_join/{q(self.id)}/{q(event_id)}", event)
        assert st == 200, (st, r)
        return user

    def tip(self):
        """The newest event that clients see. What waits unseen is no use here: it comes first."""
        return self.ask("GET", self.path + "/messages?dir=b&limit=1")["chunk"][0]["event_id"]

    def event(self, peer, sender, kind, content, prev=None, **more):
        """An event of a mock server's user, after `prev`. Returns its ID; it is in `pdus`."""
        state = self.state()
        needed = [("m.room.power_levels", ""), ("m.room.member", sender)]
        if self.version != "12":
            needed.append(("m.room.create", ""))
        self.depth += 1
        return self.sign(peer, {
            "type": kind, "room_id": self.id, "sender": sender, "content": content, "depth": self.depth,
            "auth_events": self.refs(peer, [state[k] for k in needed]), "prev_events": self.refs(peer, prev or [self.tip()]), **more})

    def message(self, peer, sender, prev=None, body=SECRET):
        return self.event(peer, sender, "m.room.message", {"msgtype": "m.text", "body": body}, prev)

    def redaction(self, peer, sender, target, prev=None, **more):
        if self.version in ("11", "12"):
            return self.event(peer, sender, "m.room.redaction", {"redacts": target}, prev, **more)
        return self.event(peer, sender, "m.room.redaction", {}, prev, redacts=target, **more)

    def push(self, peer, *ids):
        """Send events to the homeserver. Returns its errors."""
        st, r = peer.fed(self.hs.fed, "PUT", f"{FED}/v1/send/{uuid.uuid4().hex}", {
            "origin": peer.name, "origin_server_ts": int(time.time() * 1000), "pdus": [self.pdus[i] for i in ids], "edus": []})
        assert st == 200, (st, r)
        return {i: e["error"] for i, e in r["pdus"].items() if e}

    def sync(self, since=None, timeout=0):
        """The room's new events in a classic sync, and where to go on."""
        r = self.ask("GET", f"/sync?timeout={timeout}" + (f"&since={since}" if since else ""))
        return r.get("rooms", {}).get("join", {}).get(self.id, {}).get("timeline", {"events": []}), r["next_batch"]

    def sliding(self, pos=None, timeout=0):
        r = self.ask("POST", f"{SLIDING}?timeout={timeout}" + (f"&pos={pos}" if pos else ""),
                     {"conn_id": self.id, "room_subscriptions": {self.id: {"timeline_limit": 20, "required_state": []}}})
        return r["rooms"].get(self.id, {}).get("timeline", []), r["pos"]

    def history(self):
        """Everything `/messages` has, by event ID."""
        found, token = {}, None
        while True:
            r = self.ask("GET", f"{self.path}/messages?dir=b&limit=50" + (f"&from={q(token)}" if token else ""))
            found.update((e["event_id"], e) for e in r["chunk"])
            token = r.get("end")
            if not token:
                return found

    def seen(self, event_id):
        """The event from `/event`, or None."""
        st, r = self.hs.req("GET", f"{API}{self.path}/event/{q(event_id)}", None, self.token)
        self.told.append(json.dumps(r))
        return r if st == 200 else None

    def quiet(self, event_id):
        """Whether clients that read back find no such event."""
        return self.seen(event_id) is None and event_id not in self.history()

    def redacted_by(self, event_id):
        """By which event it was redacted, as `/event` and `/messages` agree."""
        both = [self.seen(event_id), self.history().get(event_id)]
        found = {reason(e) for e in both}
        assert len(found) == 1, both
        return found.pop()

    def whole(self, event_id):
        """Whether the event is there and has its text."""
        return [e and e["content"].get("body") for e in (self.seen(event_id), self.history().get(event_id))] == ["for all"] * 2


def reason(event):
    """What an event, as a client gets it, was redacted by; None if it has its text."""
    if event is None:
        return "not there"
    if event["content"].get("body"):
        return None
    return event.get("unsigned", {}).get("redacted_because", {}).get("event_id", "nothing")


def scenario(hs, peers):
    far, other = peers["far"], peers["other"]
    alice, a = hs.register("alice")
    cas, c = hs.register("cas")
    dee, d = hs.register("dee")

    missing = {}

    def serve_missing(handler, m, body):
        handler.answer(200, {"events": [e for i in body["latest_events"] for e in missing.get(i, [])]})

    far.put_routes.append((re.compile(rf"{FED}/v1/get_missing_events/"), serve_missing))
    states = {}

    def serve_state_ids(handler, m):
        ids = states.get(urllib.parse.unquote(m.group(1)))
        handler.answer(200, {"pdu_ids": ids, "auth_chain_ids": ids}) if ids else handler.answer(404, {"errcode": "M_NOT_FOUND", "error": "mock"})

    far.routes.append((re.compile(rf"{FED}/v1/state_ids/[^?]+\?event_id=(.+)"), serve_state_ids))
    single = {}

    def serve_event(handler, m):
        event = single.get(urllib.parse.unquote(m.group(1)))
        handler.answer(200, {"origin": far.name, "origin_server_ts": 1, "pdus": [event]}) if event else handler.answer(404, {"errcode": "M_NOT_FOUND", "error": "mock"})

    far.routes.append((re.compile(rf"{FED}/v1/event/([^/?]+)"), serve_event))
    older = {}

    def serve_backfill(handler, m):
        events = [e for i in urllib.parse.parse_qs(m.group(1)).get("v", []) for e in older.get(i, [])]
        handler.answer(200, {"origin": far.name, "origin_server_ts": int(time.time() * 1000), "pdus": events})

    far.routes.append((re.compile(rf"{FED}/v1/backfill/[^?]+\?(.+)"), serve_backfill))

    for version in ("1", "10", "11", "12"):
        print(f"\n== room version {version}")
        old = version == "1"
        room = Room(hs, version, a)
        bob, eve = room.join(far, "bob"), room.join(far, "eve")
        mal, mod = room.join(other, "mal"), room.join(other, "mod")
        for token in (c, d):
            room.ask("POST", f"/join/{q(room.id)}", {}, token)
        levels = {"users": {mod: 50, **({} if version == "12" else {alice: 100})}}
        room.ask("PUT", room.path + "/state/m.room.power_levels", levels)

        print("-- the redaction first")
        message = room.message(far, bob)
        redaction = room.redaction(far, bob, message)
        _, since = room.sync()
        _, pos = room.sliding()
        errors = room.push(far, redaction)
        check(errors == {}, f"it is accepted ({errors})")
        after = room.message(far, bob, body="hello")
        room.push(far, after)
        classic, since = room.sync(since)
        sliding, pos = room.sliding(pos)
        expected = [redaction, after] if old else [after]
        for what, events in (("classic", classic["events"]), ("sliding", sliding)):
            got = [e["event_id"] for e in events]
            check(got == expected, f"{what} sync {'has it at once' if old else 'does not have it'} ({len(got)} events)")
        check(room.quiet(redaction) != old, f"/messages and /event {'have it' if old else 'have not'}")
        st, r = other.fed(hs.fed, "GET", f"{FED}/v1/event/{q(redaction)}")
        check(st == 200 and r["pdus"][0]["type"] == "m.room.redaction", f"another server gets it when it asks ({st})")
        if version == "11":
            hs.stop()
            hs.start()

        waits = {}

        def wait(what, ask, at):
            # An answer can be about something else, such as who is online after a restart.
            end = time.time() + 10
            while not waits.get(what) and time.time() < end:
                events, at = ask(at, 10000)
                waits[what] = events["events"] if what == "classic" else events

        threads = [threading.Thread(target=wait, args=args) for args in (("classic", room.sync, since), ("sliding", room.sliding, pos))]
        for t in threads:
            t.start()
        time.sleep(0.5)
        errors = room.push(far, message)
        for t in threads:
            t.join()
        check(errors == {}, f"then the message ({errors})")
        expected = [message] if old else [message, redaction]
        for what in ("classic", "sliding"):
            events = waits.get(what, [])
            got = [e["event_id"] for e in events]
            check(got == expected and reason(events[0]) == redaction, f"a waiting {what} sync gets it redacted{'' if old else ', then the redaction'} ({got}, {[reason(e) for e in events[:1]]})")
        check(room.redacted_by(message) == redaction, "/messages and /event have it redacted")
        check(not room.quiet(redaction), "and have the redaction")

        print("-- who may")
        def both_ways(peer, sender, may, what):
            for early in (False, True):
                target = room.message(far, bob, body=SECRET if may else "for all")
                by = room.redaction(peer, sender, target)
                errors = {}
                for event in ((by, target) if early else (target, by)):
                    errors.update(room.push(far if event == target else peer, event))
                ok = room.redacted_by(target) == by and not room.quiet(by) if may else room.whole(target) and room.quiet(by)
                check(ok and errors == {}, f"{what}, {'before' if early else 'after'} the message ({reason(room.seen(target))}, {errors})")

        both_ways(far, eve, True, "a user of the same server redacts it")
        both_ways(other, mal, False, "one of another server does not")
        both_ways(other, mod, True, "one of another server with the power does")
        # The target where this room version does not look: such a redaction does nothing.
        target = room.message(far, bob, body="for all")
        room.push(far, target)
        if version in ("11", "12"):
            stray = room.event(other, mal, "m.room.redaction", {}, redacts=target)
        else:
            stray = room.event(other, mal, "m.room.redaction", {"redacts": target})
        room.push(other, stray)
        got = [e for e in (room.seen(stray), room.history().get(stray)) if e]
        named = [e.get("redacts") or e["content"].get("redacts") for e in got]
        check(room.whole(target) and not any(named), f"nor does one that names the message in the wrong place, and clients are not told of a target ({named})")

        print("-- more than one")
        message = room.message(far, bob)
        first, second = room.redaction(far, eve, message), room.redaction(far, bob, message)
        room.push(far, first)
        room.push(far, message)
        room.push(far, second)
        check(room.redacted_by(message) == first and not room.quiet(second), "a second redaction is shown, the first stays the reason")
        if old:
            mine = f"$self{uuid.uuid4().hex}:{far.name}"
            room.redaction(far, bob, mine, event_id=mine)
            x, y = (f"${n}{uuid.uuid4().hex}:{far.name}" for n in "xy")
            room.redaction(far, bob, y, event_id=x)
            room.redaction(far, bob, x, event_id=y)
            _, since = room.sync()
            errors = room.push(far, mine, x, y)
            got = [e["event_id"] for e in room.sync(since)[0]["events"]]
            check(errors == {} and got == [mine, x, y], f"one that redacts itself and two that redact each other are shown ({errors}, {len(got)} events)")

        print("-- fetched as a missing event")
        tip = room.tip()
        message = room.message(far, bob, [tip])
        redaction = room.redaction(far, bob, message, [tip])
        reply = room.message(far, bob, [message], "after it")
        missing[reply] = [room.pdus[message]]
        room.push(far, redaction)
        _, since = room.sync()
        errors = room.push(far, reply)
        check(errors == {} and room.redacted_by(message) == redaction, f"redacted ({errors}, {reason(room.seen(message))})")
        got = [e["event_id"] for e in room.sync(since)[0]["events"]]
        check(got == ([message, reply] if old else [message, redaction, reply]), f"a sync gets it, {'' if old else 'its redaction '}and what follows ({len(got)} events)")

        print("-- read back from history")
        tip = room.tip()
        message = room.message(far, bob, [tip])
        redaction = room.redaction(far, bob, message, [message])
        after = room.message(far, bob, [redaction], "newer")
        # The server has to ask for the redaction, and gets it without what came before.
        single[message] = room.pdus[message]
        missing[after], states[message], older[message] = [room.pdus[redaction]], list(room.state().values()), [room.pdus[message]]
        _, since = room.sync()
        errors = room.push(far, after)
        check(errors == {}, f"the redaction, after an event that is not here ({errors})")
        timeline, _ = room.sync(since)
        got = [e["event_id"] for e in timeline["events"]]
        check(got == ([redaction, after] if old else [after]) and timeline.get("limited") is True, f"a sync says that something is missing ({len(got)} events, limited: {timeline.get('limited')})")
        found = {}
        wait_for(lambda: found.update(room.history()) or message in found, 10, 0.3)
        check(reason(found.get(message)) == redaction, f"/messages fetches the event, redacted ({reason(found.get(message))})")
        check(redaction in room.history() and room.seen(redaction) is not None, "and has the redaction")

        told = [t for t in room.told if SECRET in t]
        check(not told, f"no client was given the text of what was redacted ({len(told)} answers)")

        print("-- across rooms, and our own users")
        elsewhere = Room(hs, version, a)
        elsewhere.join(far, "bob")
        target = elsewhere.message(far, bob, body="for all")
        # From version 1 on a name in another room is refused or changes nothing.
        for early in (True, False):
            by = room.redaction(far, bob, target)
            room.push(far, by)
            if early:
                elsewhere.push(far, target)
            check(elsewhere.whole(target) and (old or room.quiet(by)), f"a redaction {'before' if early else 'after'} an event of another room changes nothing{'' if old else ' and is not shown'}")

        say = lambda token: room.ask("PUT", f"{room.path}/send/m.room.message/{uuid.uuid4().hex}", {"msgtype": "m.text", "body": "for all"}, token)["event_id"]
        ours, theirs = say(c), room.message(far, bob, body="for all")
        room.push(far, theirs)
        delay = "org.matrix.msc4140.delay=100"
        redacts = lambda target: {"redacts": target}
        for what, target in (("another user of this server", ours), ("a user of another server", theirs)):
            ways = {"/redact": hs.req("PUT", f"{API}{room.path}/redact/{q(target)}/{uuid.uuid4().hex}", {}, d),
                    "/send": hs.req("PUT", f"{API}{room.path}/send/m.room.redaction/{uuid.uuid4().hex}", redacts(target), d),
                    "a delayed event": hs.req("PUT", f"{API}{room.path}/send/m.room.redaction/{uuid.uuid4().hex}?{delay}", redacts(target), d)}
            time.sleep(0.6)
            got = {way: st for way, (st, _) in ways.items()}
            check(got["/redact"] == got["/send"] == 403 and room.whole(target), f"Dee cannot redact the message of {what} ({got})")
        by = room.redaction(far, eve, ours)
        room.push(far, by)
        check(room.whole(ours) and (old or room.quiet(by)), "nor can a user of another server redact Cas's")
        by = room.ask("PUT", f"{room.path}/redact/{q(ours)}/{uuid.uuid4().hex}", {}, c)["event_id"]
        check(room.redacted_by(ours) == by, "Cas can")
        by = room.ask("PUT", f"{room.path}/send/m.room.redaction/{uuid.uuid4().hex}", redacts(theirs))["event_id"]
        check(room.redacted_by(theirs) == by, "Alice, who has the power, redacts that of the other server")
        coming = room.message(far, bob)
        by = room.ask("PUT", f"{room.path}/redact/{q(coming)}/{uuid.uuid4().hex}", {})["event_id"]
        check(room.quiet(by) != old, f"her redaction of an event that is not here is {'shown' if old else 'not shown yet'}")
        room.push(far, coming)
        check(room.redacted_by(coming) == by and not room.quiet(by), "and counts when it comes")


if __name__ == "__main__":
    run_lab(["far", "other"], scenario)
