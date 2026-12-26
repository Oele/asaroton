#!/usr/bin/env python3
"""A restricted room lets in only who qualifies, also when a server skips `make_join`.

In a room with join rule `restricted`, a server whose user is not in the room asks a resident
server for a join: `make_join` answers a template naming a local user who vouches for it
(`join_authorised_via_users_server`), and `send_join` adds the resident server's signature,
which the auth rules require. The auth rules check that user's power, not whether the joiner
is in one of the rooms the join rule allows: the resident server has to check that before it
signs. On a throwaway server, with a mock server whose users join its rooms:

  * frank, in the allowed room, joins with the template `make_join` gave him;
  * eve, not in it, is refused by `make_join`;
  * and also when her server skips it: a join of hers that names the same local user, built
    from frank's template, is refused by `send_join` and does not make her a member;
  * `send_leave` takes only a leave of the sender's own user in that room: a join sent there
    is refused;
  * what this server cannot decide is told apart from a refusal, so that the joining server goes
    on to the next one: M_NOT_FOUND for a room that nobody here is in, whatever the version of
    the room, M_UNABLE_TO_AUTHORISE_JOIN when the join rule names a room that this server is not
    in, and M_UNABLE_TO_GRANT_JOIN when nobody here may invite (any more).

Needs what scripts/fedlab.py needs. Takes about fifteen seconds.

Usage: scripts/restrictedjointest.py [--keep]     (--keep leaves the work directory and database)
"""
import copy, time, urllib.parse

from fedlab import check, run_lab, signed_event

q = urllib.parse.quote


def main():
    run_lab(["joiner"], run)


def run(hs, peers):
    joiner = peers["joiner"]
    alice, a = hs.register("alice")

    st, r = hs.req("POST", "/_matrix/client/v3/createRoom", {"preset": "public_chat", "room_version": "11", "name": "Allowed"}, a)
    assert st == 200, r
    allowed = r["room_id"]
    restricted_rule = {"join_rule": "restricted", "allow": [{"type": "m.room_membership", "room_id": allowed}]}
    st, r = hs.req("POST", "/_matrix/client/v3/createRoom", {
        "preset": "private_chat", "room_version": "11", "name": "Members of Allowed only",
        "initial_state": [{"type": "m.room.join_rules", "state_key": "", "content": restricted_rule}],
    }, a)
    assert st == 200, r
    room = r["room_id"]
    frank = joiner.join(hs.fed, allowed, "frank")
    eve = f"@eve:{joiner.name}"

    def template(user):
        return joiner.fed(hs.fed, "GET", f"/_matrix/federation/v1/make_join/{q(room, safe='')}/{q(user, safe='')}?ver=11")

    def signed(event, user, membership=None):
        ev = copy.deepcopy(event)
        ev.pop("origin", None)
        ev["sender"] = ev["state_key"] = user
        if membership:
            ev["content"]["membership"] = membership
        ev["origin_server_ts"] = int(time.time() * 1000)
        return signed_event(joiner.name, joiner.key, "ed25519:k1", ev)

    def members():
        st, r = hs.req("GET", f"/_matrix/client/v3/rooms/{q(room)}/joined_members", None, a)
        assert st == 200, r
        return set(r["joined"])

    st, frank_template = template(frank)
    vouched = frank_template.get("event", {}).get("content", {}).get("join_authorised_via_users_server")
    check(st == 200 and vouched == alice, f"make_join gives frank, in the allowed room, a template that alice vouches for ({st}, {vouched})")
    st, r = template(eve)
    check(st == 403, f"make_join refuses eve, who is not in the allowed room ({st} {r.get('errcode')})")

    # Eve's server skips make_join: frank's template, with eve as sender.
    event_id, ev = signed(frank_template["event"], eve)
    st, r = joiner.fed(hs.fed, "PUT", f"/_matrix/federation/v2/send_join/{q(room, safe='')}/{q(event_id, safe='')}", ev)
    check(st == 403, f"send_join refuses eve's join that names alice without make_join ({st} {r.get('errcode')} {r.get('error', '')[:80]})")
    check(eve not in members(), "and eve is not a member")

    event_id, ev = signed(frank_template["event"], frank)
    st, r = joiner.fed(hs.fed, "PUT", f"/_matrix/federation/v2/send_join/{q(room, safe='')}/{q(event_id, safe='')}", ev)
    check(st == 200 and frank in members(), f"frank joins with his template ({st} {r.get('errcode', '')})")

    # send_leave with a join in it.
    st, leave_template = joiner.fed(hs.fed, "GET", f"/_matrix/federation/v1/make_leave/{q(room, safe='')}/{q(frank, safe='')}")
    assert st == 200, (st, leave_template)
    event_id, ev = signed(leave_template["event"], frank, membership="join")
    st, r = joiner.fed(hs.fed, "PUT", f"/_matrix/federation/v2/send_leave/{q(room, safe='')}/{q(event_id, safe='')}", ev)
    check(st in (400, 403), f"send_leave refuses an event that is not a leave ({st} {r.get('errcode')})")

    print("-- what another server has to decide")
    V1, V2 = "/_matrix/federation/v1", "/_matrix/federation/v2"

    def create(**extra):
        st, r = hs.req("POST", "/_matrix/client/v3/createRoom", {"preset": "private_chat", "room_version": "11", **extra}, a)
        assert st == 200, r
        return r["room_id"]

    def only_for(*rooms, **extra):
        rule = {"join_rule": "restricted", "allow": [{"type": "m.room_membership", "room_id": room} for room in rooms]}
        return create(initial_state=[{"type": "m.room.join_rules", "state_key": "", "content": rule}], **extra)

    def set_levels(room, levels):
        st, r = hs.req("PUT", f"/_matrix/client/v3/rooms/{q(room)}/state/m.room.power_levels/", levels, a)
        assert st == 200, r

    def make(what, room, user, versions=("11",)):
        query = "&".join(f"ver={v}" for v in versions)
        return joiner.fed(hs.fed, "GET", f"{V1}/make_{what}/{q(room, safe='')}/{q(user, safe='')}?{query}")

    def send(what, room, event, user, membership=None):
        event_id, ev = signed({**event, "room_id": room}, user, membership)
        return joiner.fed(hs.fed, "PUT", f"{V2 if what == 'join' else V1}/send_{what}/{q(room, safe='')}/{q(event_id, safe='')}", ev)

    def said(answer):
        return answer[0], answer[1].get("errcode")

    left = create(preset="public_chat")
    st, r = hs.req("POST", f"/_matrix/client/v3/rooms/{q(left)}/leave", {}, a)
    assert st == 200, r
    for what, away in (("never heard of", f"!nowhere:{hs.name}"), ("nobody here is in", left)):
        got = {"make_join": make("join", away, eve), "make_join for another version": make("join", away, eve, ("1",)), "make_knock": make("knock", away, eve),
               "send_join": send("join", away, frank_template["event"], eve), "send_knock": send("knock", away, frank_template["event"], eve, "knock")}
        got = {request: said(answer) for request, answer in got.items()}
        check(set(got.values()) == {(404, "M_NOT_FOUND")}, f"a room {what} is not found ({got})")

    elsewhere = f"!elsewhere:{joiner.name}"
    room = only_for(elsewhere)
    got = said(make("join", room, eve))
    check(got == (400, "M_UNABLE_TO_AUTHORISE_JOIN"), f"this server is not in the room that the join rule names ({got})")
    got = said(send("join", room, make("join", allowed, eve)[1]["event"] | {"content": {"membership": "join", "join_authorised_via_users_server": alice}}, eve))
    check(got == (400, "M_UNABLE_TO_AUTHORISE_JOIN"), f"and says so of a join that it is to vouch for ({got})")
    room = only_for(elsewhere, allowed)
    got = [said(make("join", room, user)) for user in (eve, frank)]
    check(got == [(400, "M_UNABLE_TO_AUTHORISE_JOIN"), (200, None)], f"a user in another room of the rule may come in, of the others it cannot tell ({got})")
    got = said(make("join", only_for(left), frank))
    check(got == (400, "M_UNABLE_TO_AUTHORISE_JOIN"), f"it cannot tell for a room that everybody here has left ({got})")

    room = only_for(allowed)
    st, before = make("join", room, frank)
    assert st == 200, before
    set_levels(room, {"users": {alice: 50}, "invite": 60})
    got = [said(make("join", room, user)) for user in (frank, eve)]
    check(got == [(400, "M_UNABLE_TO_GRANT_JOIN"), (403, "M_FORBIDDEN")], f"nobody here may invite: another server may help who qualifies ({got})")
    got = said(send("join", room, before["event"], frank))
    check(got == (400, "M_UNABLE_TO_GRANT_JOIN"), f"and the same for a template from before that ({got})")


if __name__ == "__main__":
    main()
