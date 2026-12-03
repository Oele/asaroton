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
    is refused.

Needs what scripts/fedlab.py needs. Takes about ten seconds.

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


if __name__ == "__main__":
    main()
