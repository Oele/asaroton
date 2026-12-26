#!/usr/bin/env python3
"""Small points of the specification around invitations, templates and upgrades.

  * a user who refuses invitations: the inviter's server hears M_INVITE_BLOCKED, and not
    M_UNKNOWN with its own name in the text;
  * a body with something that is no event, for an invitation, a join, a leave and a knock:
    400 M_BAD_JSON, where it was 500;
  * an invitation that was changed after it was signed is shown without what was changed;
  * a template for another server's join names at most twenty events, however many loose ends the
    room has;
  * `additional_creators` for an upgrade to a version without them is ignored.

Needs what scripts/fedlab.py needs. Takes about ten seconds.

Usage: scripts/invitedetailstest.py [--keep]     (--keep leaves the work directory and database)
"""
import time
import urllib.parse

from fedlab import SERVER_NAME, check, run_lab, signed_event, wait_for

API, FED = "/_matrix/client/v3", "/_matrix/federation"
q = lambda s: urllib.parse.quote(s, safe="")


def scenario(hs, peers):
    remote = peers["remote"]
    ann, a = hs.register("ann")
    ben, b = hs.register("ben")

    def ok(method, path, body, token):
        st, r = hs.req(method, API + path, body, token)
        assert st == 200, (method, path, st, r)
        return r

    fed = lambda path, body: remote.fed(hs.fed, "PUT", f"{FED}/{path}", body)

    def invite(user, change=None):
        room = f"!room{time.time_ns()}:{remote.name}"
        event_id, event = signed_event(remote.name, remote.key, "ed25519:k1", {
            "type": "m.room.member", "room_id": room, "sender": f"@rob:{remote.name}", "state_key": user, "content": {"membership": "invite", "reason": "as it was signed"},
            "auth_events": [], "prev_events": [], "depth": 5, "origin_server_ts": int(time.time() * 1000)})
        if change:
            event["content"].update(change)
        st, r = fed(f"v2/invite/{q(room)}/{q(event_id)}", {"room_version": "11", "event": event, "invite_room_state": []})
        return room, st, r

    print("-- a user who refuses invitations")
    for kind, content, code in (
        ("m.invite_permission_config", {"default_action": "block"}, "M_INVITE_BLOCKED"),
        ("org.matrix.msc4155.invite_permission_config", {"blocked_servers": [remote.name]}, "ORG.MATRIX.MSC4155.M_INVITE_BLOCKED"),
    ):
        ok("PUT", f"/user/{q(ben)}/account_data/{kind}", content, b)
        _, st, r = invite(ben)
        check((st, r.get("errcode")) == (403, code) and remote.name not in r["error"], f"{kind}: ({st}, {r})")
        ok("PUT", f"/user/{q(ben)}/account_data/{kind}", {"default_action": "allow"} if kind.startswith("m.") else {}, b)

    print("-- something that is no event")
    room = ok("POST", "/createRoom", {"preset": "public_chat", "room_version": "11"}, a)["room_id"]
    for what in (["no", "event"], "text", 7):
        found = {kind: fed(f"{kind}/{q(room)}/{q('$x')}", what) for kind in ("v2/send_join", "v1/send_join", "v2/send_leave", "v1/send_leave", "v1/send_knock")}
        found["v2/invite"] = fed(f"v2/invite/{q(room)}/{q('$x')}", {"room_version": "11", "event": what, "invite_room_state": []})
        wrong = {kind: (st, r) for kind, (st, r) in found.items() if (st, r.get("errcode")) != (400, "M_BAD_JSON")}
        check(not wrong, f"{what!r} ({wrong})")

    print("-- an invitation that was changed on the way")
    def shown(room):
        events = ok("GET", "/sync?timeout=0", None, a)["rooms"].get("invite", {}).get(room, {}).get("invite_state", {}).get("events", [])
        return [e["content"] for e in events if e["type"] == "m.room.member" and e["state_key"] == ann]
    whole, st, r = invite(ann)
    check(st == 200 and shown(whole) == [{"membership": "invite", "reason": "as it was signed"}], f"unchanged: as it was sent ({st}, {shown(whole)})")
    changed, st, r = invite(ann, {"reason": "something else"})
    check(st == 200 and shown(changed) == [{"membership": "invite"}], f"changed: without the reason ({st}, {shown(changed)})")
    check({remote.name, SERVER_NAME} <= set(r["event"]["signatures"]), "and the answer is signed by both servers")

    print("-- a template for a room with many loose ends")
    # Nobody here may send what ties them up (#558), so they stay.
    ok("PUT", f"/rooms/{q(room)}/state/m.room.power_levels", {"users": {ann: 99}, "events": {"org.matrix.dummy_event": 100}}, a)
    rob = remote.join(hs.fed, room, "rob")
    template = remote.make_membership_event(hs.fed, room, "rob", "leave")
    base = template.get("event", template) if isinstance(template, dict) else template[-1]
    pdus = []
    for n in range(30):
        _, event = signed_event(remote.name, remote.key, "ed25519:k1", {
            "type": "m.room.message", "room_id": room, "sender": rob, "content": {"msgtype": "m.text", "body": f"loose end {n}"},
            "auth_events": base["auth_events"], "prev_events": base["prev_events"], "depth": base["depth"] + n % 3, "origin_server_ts": int(time.time() * 1000)})
        pdus.append(event)
    st, r = fed(f"v1/send/{time.time_ns()}", {"origin": remote.name, "origin_server_ts": int(time.time() * 1000), "pdus": pdus})
    check(st == 200 and all(answer == {} for answer in r["pdus"].values()), f"30 messages after the same event ({st}, {[x for x in r['pdus'].values() if x][:2]})")
    ends = lambda: hs.query(f"SELECT COUNT(*) FROM forward_extremities WHERE room_id = '{room}'")
    wait_for(lambda: int(ends()[0][0]) >= 30, 10)
    for kind in ("join", "leave"):
        user = f"@{'zed' if kind == 'join' else 'rob'}:{remote.name}"
        st, r = remote.fed(hs.fed, "GET", f"{FED}/v1/make_{kind}/{q(room)}/{q(user)}?ver=11")
        event = r.get("event", {})
        check(st == 200 and len(event.get("prev_events", [])) == 20 and event["depth"] == base["depth"] + 3, f"make_{kind} names twenty of {ends()[0][0]} ({st}, {len(event.get('prev_events', []))}, depth {event.get('depth')} after {base['depth'] + 2})")
    remote.join(hs.fed, room, "zed")
    check(int(ends()[0][0]) < 20, f"and a join by it ties up those twenty ({ends()[0][0]} left)")

    print("-- an upgrade with additional creators")
    for version, there in (("11", False), ("12", True)):
        old = ok("POST", "/createRoom", {"preset": "private_chat", "room_version": "10"}, a)["room_id"]
        st, r = hs.req("POST", f"{API}/rooms/{q(old)}/upgrade", {"new_version": version, "additional_creators": [ben]}, a)
        create = ok("GET", f"/rooms/{q(r['replacement_room'])}/state/m.room.create/", None, a) if st == 200 else {}
        check(st == 200 and ("additional_creators" in create) == there, f"to version {version}: {'used' if there else 'ignored'} ({st}, {r.get('error', '')}, {create.get('additional_creators')})")


if __name__ == "__main__":
    run_lab(["remote"], scenario)
