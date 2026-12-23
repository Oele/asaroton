#!/usr/bin/env python3
"""An invite that only looks like a third-party invite cannot be forged in an admin's name.

The sender's server need not sign an invite that comes from a third-party invite: the
identity server's signature in `content.third_party_invite.signed` vouches for it instead,
and the auth rules check that against the room's `m.room.third_party_invite`. An event whose
content hash does not match is used in its redacted form, and in room versions 1-10 that
form has no `third_party_invite`: what remains is an ordinary invite, which the sender's
server has to have signed. Tracker #438 (the same kind of hole as Synapse's
GHSA-85qm-j8xp-c5c8): the signatures were only checked for the event as received, so a
server with a member in the room could break the hash and invite anyone in the name of the
room's creator, past the invite power level.

The lab: Alice's public room of version 10 on the homeserver, in which inviting takes power
level 50; Bob on a mock server, with power level 0.

  F  An unsigned invite of Mallory in Alice's name, posing as a third-party invite, with a
     broken content hash.                                      -> refused, no invite
  H  The same with a correct hash: a third-party invite without the room's token.
                                                               -> rejected by the auth rules
  M  A message of Bob with a broken content hash, signed by his server.
                                                               -> accepted, redacted

Needs what scripts/fedlab.py needs. Takes about ten seconds.

Usage: scripts/fedthirdpartyinvitetest.py [--keep]
"""
import hashlib, time, urllib.parse, uuid

from fedlab import SQL_TRUE, b64, canonical, check, query, run_lab

ROOM_VERSION = "10"
# What room version 10 keeps of an event when redacting it (`signatures` and `unsigned` left
# out: the form that is signed and whose hash is the event ID).
KEPT_TOP = ("type", "room_id", "sender", "state_key", "content", "hashes", "depth", "prev_events", "auth_events",
            "origin_server_ts", "origin", "membership", "prev_state")
KEPT_CONTENT = {"m.room.member": ("membership", "join_authorised_via_users_server")}


def redacted_v10(event):
    redacted = {k: v for k, v in event.items() if k in KEPT_TOP}
    keep = KEPT_CONTENT.get(event["type"], ())
    redacted["content"] = {k: v for k, v in event.get("content", {}).items() if k in keep}
    return redacted


def content_hash(event):
    bare = {k: v for k, v in event.items() if k not in ("unsigned", "signatures", "hashes")}
    return b64(hashlib.sha256(canonical(bare)).digest())


def event_id(event):
    return "$" + b64(hashlib.sha256(canonical(redacted_v10(event))).digest(), urlsafe=True)


def run(hs, peers):
    mock = peers["mock"]
    q = urllib.parse.quote
    alice, token = hs.register("alice")
    st, created = hs.req("POST", "/_matrix/client/v3/createRoom", {"preset": "public_chat", "room_version": ROOM_VERSION}, token)
    assert st == 200, created
    room_id = created["room_id"]
    st, power = hs.req("GET", f"/_matrix/client/v3/rooms/{q(room_id)}/state/m.room.power_levels/", None, token)
    assert st == 200, power
    power["invite"] = 50
    st, r = hs.req("PUT", f"/_matrix/client/v3/rooms/{q(room_id)}/state/m.room.power_levels/", power, token)
    assert st == 200, r

    # Bob joins over make_join/send_join, as a server of room version 10 would.
    bob = f"@bob:{mock.name}"
    st, r = mock.fed(hs.fed, "GET", f"/_matrix/federation/v1/make_join/{q(room_id, safe='')}/{q(bob, safe='')}?ver={ROOM_VERSION}")
    assert st == 200, (st, r)
    join = r["event"]
    join.pop("origin", None)
    join["origin_server_ts"] = int(time.time() * 1000)
    join["hashes"] = {"sha256": content_hash(join)}
    join["signatures"] = {mock.name: {"ed25519:k1": mock.sign(redacted_v10(join))}}
    join_id = event_id(join)
    st, r = mock.fed(hs.fed, "PUT", f"/_matrix/federation/v2/send_join/{q(room_id, safe='')}/{q(join_id, safe='')}", join)
    assert st == 200, (st, r)

    st, state = hs.req("GET", f"/_matrix/client/v3/rooms/{q(room_id)}/state", None, token)
    assert st == 200, state
    by_type = {(e["type"], e["state_key"]): e for e in state}
    check((("m.room.member", bob)) in by_type, "Bob is in the room")
    create, power_id = by_type[("m.room.create", "")]["event_id"], by_type[("m.room.power_levels", "")]["event_id"]
    rules, alice_join = by_type[("m.room.join_rules", "")]["event_id"], by_type[("m.room.member", alice)]["event_id"]
    depth = max(e.get("depth", 0) for e in [join]) + 10

    def deliver(ev):
        txn = {"origin": mock.name, "origin_server_ts": int(time.time() * 1000), "pdus": [ev], "edus": []}
        st, r = mock.fed(hs.fed, "PUT", f"/_matrix/federation/v1/send/{uuid.uuid4().hex}", txn)
        return st, r.get("pdus", {})

    def stored(eid):
        rows = query(f"SELECT rejected FROM events WHERE event_id = '{eid}'")
        return rows[0][0] == SQL_TRUE if rows else None

    def mallorys_membership(mallory):
        st, r = hs.req("GET", f"/_matrix/client/v3/rooms/{q(room_id)}/state/m.room.member/{q(mallory)}", None, token)
        return r.get("membership") if st == 200 else None

    def forged_invite(mallory, *, good_hash):
        ev = {
            "type": "m.room.member", "room_id": room_id, "sender": alice, "state_key": mallory,
            "content": {"membership": "invite", "third_party_invite": {
                "display_name": "Mallory", "signed": {"mxid": mallory, "token": "t", "signatures": {}}}},
            "auth_events": [create, power_id, alice_join, rules], "prev_events": [join_id], "depth": depth,
            "origin_server_ts": int(time.time() * 1000),
        }
        ev["hashes"] = {"sha256": content_hash(ev) if good_hash else b64(b"\0" * 32)}
        ev["signatures"] = {}
        return event_id(ev), ev

    print("-- F: an unsigned invite in Alice's name with a broken content hash")
    mallory = f"@mallory:{mock.name}"
    f_id, f = forged_invite(mallory, good_hash=False)
    st, verdicts = deliver(f)
    check(st == 200, f"the transaction is taken ({st} {verdicts})")
    check(mallorys_membership(mallory) is None, f"Mallory is not invited ({mallorys_membership(mallory)})")
    check(stored(f_id) in (None, True), f"the event is not stored as an accepted event ({stored(f_id)})")
    check(len(hs.log_lines("signature verification failed")) == 1,
          "the log says why: the redacted form lacks the signature of Alice's server")

    print("-- H: the same invite with a correct hash")
    mallory2 = f"@mallory2:{mock.name}"
    h_id, h = forged_invite(mallory2, good_hash=True)
    st, verdicts = deliver(h)
    check(st == 200 and stored(h_id) is True,
          f"the auth rules reject it: the room has no third-party invite for its token ({st} {stored(h_id)})")
    check(len(hs.log_lines("no `m.room.third_party_invite` in room state matches the token")) == 1, "the log says so")
    check(mallorys_membership(mallory2) is None, f"Mallory 2 is not invited ({mallorys_membership(mallory2)})")

    print("-- M: a message of Bob with a broken content hash, signed by his server")
    m = {"type": "m.room.message", "room_id": room_id, "sender": bob, "content": {"msgtype": "m.text", "body": "secret"},
         "auth_events": [create, power_id, by_type[("m.room.member", bob)]["event_id"]], "prev_events": [join_id],
         "depth": depth, "origin_server_ts": int(time.time() * 1000)}
    m["hashes"] = {"sha256": b64(b"\1" * 32)}
    m["signatures"] = {mock.name: {"ed25519:k1": mock.sign(redacted_v10(m))}}
    m_id = event_id(m)
    st, verdicts = deliver(m)
    check(st == 200 and verdicts.get(m_id) == {}, f"it is accepted ({st} {verdicts})")
    check(stored(m_id) is False, f"and stored as accepted ({stored(m_id)})")
    st, got = hs.req("GET", f"/_matrix/client/v3/rooms/{q(room_id)}/event/{q(m_id)}", None, token)
    check(st == 200 and got.get("content") == {}, f"in its redacted form ({st} {got.get('content')})")
    check(len(hs.log_lines("content hash mismatch; redacting")) == 2, "the log notes both mismatches")


if __name__ == "__main__":
    run_lab(["mock"], run)
