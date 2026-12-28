#!/usr/bin/env python3
"""A deleted room is gone at once, and what was stored of it goes after that in parts (tracker #649).

The lab: a room that everybody can read, of Ann, Fay and Leo on the homeserver, a user of a mock
server and Zoe on a second Asaroton. The database refuses to delete from the room's current state, so
that the deletion stops after its first step, with all events still there.

  1. The room is as one that never was: for those who were in it, whether they forgot it or not, for
     somebody else, for the administrator, for a server that was in it, and with events that come in.
  2. The ID cannot be used: joining the room through the second server and an invitation from the
     mock server are refused with "try later". Also after a restart.
  3. Once the database takes it again, the clean-up removes the rest. The invitation is taken, and
     Ann joins the room again.
  4. The server is killed while it removes a room that has known many states. The next start says that
     the deletion is done, and the clean-up goes on with it.

Needs what scripts/fedlab.py needs, and a debug build, which does the hourly clean-up every second
for this. Takes about a minute.

Usage: scripts/leavingroomtest.py [--keep]
"""
import json, os, signal, time, uuid
from urllib.parse import quote

from fedlab import BACKEND, Peer, base, check, create_trigger, drop_trigger, failure, run_pair, signed_event, wait_for
from roomadminfedtest import API, admin, ok
from roomdeletetest import GROUPS, many_state_groups

os.environ["ASAROTON_TEST_SHORT_WAITS"] = "1"
FED = "/_matrix/federation"
SECRET = "Kept to the members"
SLIDING = "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync"
mock = Peer("mock")
q = lambda text: quote(text, safe="")


def hold(hs, room):
    """The database refuses to delete the current state of the room, until `release`."""
    if BACKEND == "postgres":
        hs.query(f"""CREATE FUNCTION hold_state() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN IF OLD.room_id = '{room}' THEN RAISE EXCEPTION 'lab: not now'; END IF; RETURN OLD; END $$;
            CREATE TRIGGER hold_state BEFORE DELETE ON current_state_events FOR EACH ROW EXECUTE FUNCTION hold_state()""")
    else:
        pk = BACKEND == "mysql" and hs.query(f"SELECT id FROM {base('rooms', hs)} WHERE room_id = '{room}'")[0][0]
        # A change of the state deletes a row too on MySQL.
        create_trigger("hold_state", "BEFORE DELETE", "current_state_events",
                       f"OLD.room_pk = {pk} AND NOT EXISTS (SELECT 1 FROM rooms WHERE id = {pk})" if pk else f"OLD.room_id = '{room}'", failure("lab: not now"), hs)


def release(hs):
    drop_trigger("hold_state", "current_state_events", hs)


def run(hs, second):
    mock.destination = hs.name
    _, root = admin(hs)
    ann, a = hs.register("ann")
    fay, f = hs.register("fay")
    leo, l = hs.register("leo")
    _, s = hs.register("sue")
    zoe, z = second.register("zoe")

    def create(name):
        room = ok(hs, "POST", API + "/createRoom", {"preset": "public_chat", "room_version": "11", "name": name, "topic": SECRET,
                  "visibility": "public", "initial_state": [{"type": "m.room.history_visibility", "content": {"history_visibility": "world_readable"}}]},
                  a)["room_id"]
        for token in (f, l):
            ok(hs, "POST", f"{API}/join/{q(room)}", {}, token)
        return room

    def say(room, body, **more):
        return ok(hs, "PUT", f"{API}/rooms/{q(room)}/send/m.room.message/{uuid.uuid4().hex}", {"msgtype": "m.text", "body": body, **more}, a)["event_id"]

    def message(room, previous, body):
        return signed_event(mock.name, mock.key, "ed25519:k1", {
            "type": "m.room.message", "sender": f"@max:{mock.name}", "room_id": room, "content": {"msgtype": "m.text", "body": body},
            "origin_server_ts": int(time.time() * 1000), "depth": 99, "auth_events": [previous], "prev_events": [previous]})

    def invite(room, previous):
        event_id, event = signed_event(mock.name, mock.key, "ed25519:k1", {
            "type": "m.room.member", "state_key": leo, "sender": f"@max:{mock.name}", "room_id": room, "content": {"membership": "invite"},
            "origin_server_ts": int(time.time() * 1000), "depth": 99, "auth_events": [previous], "prev_events": [previous]})
        return mock.fed(hs.fed, "PUT", f"{FED}/v2/invite/{q(room)}/{q(event_id)}", {"room_version": "11", "event": event, "invite_room_state": []})

    def whole_room():
        """A room with a thread and members on three servers, that Fay left and forgot, and its event."""
        room = create(SECRET)
        mock.join(hs.fed, room, "max")
        ok(second, "POST", f"{API}/join/{q(room)}?server_name={q(hs.name)}", {}, z)
        event = say(room, "cassowary")
        say(room, "cassowary too", **{"m.relates_to": {"rel_type": "m.thread", "event_id": event}})
        ok(hs, "PUT", f"{API}/user/{q(leo)}/rooms/{q(room)}/tags/u.mine", {}, l)
        for what in ("leave", "forget"):
            ok(hs, "POST", f"{API}/rooms/{q(room)}/{what}", {}, f)
        return room, event

    def join_again(room):
        return hs.req("POST", f"{API}/join/{q(room)}?server_name={q(second.name)}", {}, a)

    def answers(room, event):
        """What everybody gets who asks for the room or the event, by the question."""
        got, r, e = {}, q(room), q(event)

        def note(who, method, path, reply):
            status, body = reply
            text = json.dumps(body, sort_keys=True).replace(room, "ROOM").replace(event, "EVENT")
            got[f"{who}: {method} {path.replace(r, 'ROOM').replace(e, 'EVENT').split('/_')[-1]}"] = f"{status} {text}"

        rooms = f"{API}/rooms/{r}"
        v1 = f"/_matrix/client/v1/rooms/{r}"
        read = [f"{rooms}/event/{e}", f"{rooms}/context/{e}", f"{rooms}/messages?dir=b", f"{rooms}/messages?dir=f", f"{rooms}/state",
                f"{rooms}/state/m.room.name", f"{rooms}/members", f"{rooms}/joined_members", f"{rooms}/aliases",
                f"{v1}/relations/{e}", f"{v1}/relations/{e}/m.thread", f"{v1}/threads", f"{v1}/timestamp_to_event?ts=1&dir=f", f"{v1}/hierarchy",
                f"/_matrix/client/v1/room_summary/{r}", "/_matrix/client/v1/mutual_rooms?user_id=" + q(zoe),
                f"{API}/joined_rooms"]
        for who, token in (("Leo", l), ("Fay", f), ("Sue", s)):
            for path in read:
                note(who, "GET", path, hs.req("GET", path, token=token))
            note(who, "PUT", f"{rooms}/send", hs.req("PUT", f"{rooms}/send/m.room.message/x", {"body": "x"}, token))
            note(who, "PUT", f"{rooms}/redact", hs.req("PUT", f"{rooms}/redact/{e}/x", {}, token))
            note(who, "POST", f"{rooms}/receipt", hs.req("POST", f"{rooms}/receipt/m.read/{e}", {}, token))
            note(who, "POST", f"{rooms}/invite", hs.req("POST", f"{rooms}/invite", {"user_id": ann}, token))
            for name, filter in (("all rooms", {}), ("this room", {"rooms": [room]})):
                body = {"search_categories": {"room_events": {"search_term": "cassowary", "filter": filter}}}
                note(who, "POST", f"search in {name}", hs.req("POST", f"{API}/search", body, token))
            status, first = hs.req("GET", f"{API}/sync", token=token)
            shape = {"timeline_limit": 9, "required_state": [["*", "*"]]}
            body = {"lists": {"all": {"ranges": [[0, 20]], **shape}}, "room_subscriptions": {room: shape}}
            _, sliding = hs.req("POST", SLIDING, body, token)
            # The one who did not forget it is told that he left (scripts/goneroomtest.py).
            seen = [kind for kind in ("join", "invite", "knock") if room in first["rooms"].get(kind, {})]
            seen += [word for word in ("cassowary", SECRET) if word in json.dumps([first, sliding])]
            note(who, "GET", f"{API}/sync", (status, seen))
        for path in (f"rooms/{r}", f"rooms/{r}/members", f"rooms/{r}/state", f"rooms/{r}/messages?dir=b", f"rooms/{r}/context/{e}",
                     f"rooms/{r}/timestamp_to_event?ts=1&dir=f", f"rooms/{r}/hierarchy", f"rooms/{r}/forward_extremities", f"room/{r}/media",
                     f"rooms/{r}/block", f"rooms?search_term={r}", f"fetch_event/{e}", f"users/{q(zoe)}/joined_rooms", "statistics/database/rooms"):
            reply = hs.req("GET", "/_synapse/admin/v1/" + path, token=root)
            if path.startswith("statistics"):
                reply = reply[0], room in json.dumps(reply[1])
            note("operator", "GET", path, reply)
        note("operator", "DELETE", f"rooms/{r}", hs.req("DELETE", f"/_synapse/admin/v1/rooms/{r}", {}, root))
        note("anybody", "GET", "publicRooms", (200, [x for x in ok(hs, "GET", f"{API}/publicRooms")["chunk"] if x["room_id"] == room]))
        for path in (f"event/{e}", f"state/{r}?event_id={e}", f"state_ids/{r}?event_id={e}", f"event_auth/{r}/{e}", f"backfill/{r}?limit=9&v={e}",
                     f"timestamp_to_event/{r}?ts=1&dir=f", f"hierarchy/{r}", f"make_join/{r}/{q('@max:' + mock.name)}?ver=11",
                     f"make_leave/{r}/{q('@max:' + mock.name)}"):
            note("server", "GET", path, mock.fed(hs.fed, "GET", f"{FED}/v1/{path}"))
        body = {"earliest_events": [], "latest_events": [event], "limit": 9, "min_depth": 0}
        note("server", "POST", "get_missing_events", mock.fed(hs.fed, "POST", f"{FED}/v1/get_missing_events/{r}", body))
        # What comes in, once for each time that is asked.
        late, pdu = message(room, event, "late")
        status, reply = mock.fed(hs.fed, "PUT", f"{FED}/v1/send/{uuid.uuid4().hex}", {"origin": mock.name, "origin_server_ts": 1, "pdus": [pdu], "edus": [
            {"edu_type": "m.typing", "content": {"room_id": room, "user_id": f"@max:{mock.name}", "typing": True}},
            {"edu_type": "m.receipt", "content": {room: {"m.read": {f"@max:{mock.name}": {"event_ids": [event], "data": {"ts": 1}}}}}}]})
        note("server", "PUT", "send", (status, json.loads(json.dumps(reply).replace(late, "LATE"))))
        return got

    def differ(label, got, wanted):
        differences = [f"{what}\n      {got[what][:300]}\n      and not {wanted[what][:300]}" for what in wanted if got[what] != wanted[what]]
        check(not differences, f"{label}: {len(wanted)} answers are those for a room that never was" + "".join("\n    " + d for d in differences))

    tables = ("rooms", "events", "room_memberships", "current_state_events", "state_groups")
    totals = lambda: {t: int(hs.query(f"SELECT count(*) FROM {base(t, hs)}")[0][0]) for t in tables}
    marks = lambda: int(hs.query(f"SELECT count(*) FROM {base('deleted_rooms', hs)}")[0][0])
    kept = lambda: [t for t in ("events_awaiting_auth", "receipts", "missing_events", "forward_extremities", "sticky_events", "account_data")
                    if room in json.dumps(hs.query(f"SELECT room_id FROM {t}"))]

    print("-- a room is deleted, and the database keeps the rest of it")
    never, no_event = "!never" + uuid.uuid4().hex[:12] + ":" + hs.name, "$" + uuid.uuid4().hex + "A" * 11
    unknown = answers(never, no_event)
    without = totals()
    room, event = whole_room()
    here = answers(room, event)     # its last question deletes the room
    same = [what for what in unknown if here[what] == unknown[what]]
    # Fay forgot the room, and Sue was never in it: most of their answers are the same.
    check(len(same) < len(unknown) / 2, f"most of these {len(unknown)} questions have another answer while a room is here ({len(same)} have not)")
    room, event = whole_room()
    hold(hs, room)
    before = totals()
    job = ok(hs, "DELETE", f"/_synapse/admin/v2/rooms/{q(room)}", {"purge": True}, root)["delete_id"]
    status = lambda: ok(hs, "GET", f"/_synapse/admin/v2/rooms/delete_status/{job}", token=root)
    check(wait_for(lambda: status()["status"] == "complete", 15), f"the deletion is done for who asked for it ({status()})")
    left = totals()
    check(left["events"] >= before["events"] and left["state_groups"] >= before["state_groups"] and marks() == 1, f"and the events are still there ({left})")
    differ("before the rest goes", answers(room, event), unknown)
    check(kept() == [], f"nothing is stored of what came in ({kept()})")
    check(totals()["events"] == left["events"], "nor an event")

    print("-- the room cannot come back yet")
    later = lambda reply: reply[0] == 429 and reply[1]["errcode"] == "M_LIMIT_EXCEEDED" and reply[1].get("retry_after_ms", 0) > 0
    reply = join_again(room)
    check(later(reply), f"who joins it is told to try later ({reply})")
    reply = invite(room, event)
    check(later(reply), f"so is a server that invites ({reply})")
    hs.stop()
    hs.start()
    replies = join_again(room), invite(room, event)
    check(all(map(later, replies)), f"also after a restart ({replies})")
    differ("after a restart", answers(room, event), unknown)
    check(marks() == 1 and totals()["events"] == left["events"], f"with all of it still there ({totals()})")

    print("-- the rest goes")
    release(hs)
    check(wait_for(lambda: marks() == 0, 20), "the clean-up removes it")
    now = totals()
    check(now == without, f"and no more than that ({now}, and {without} before)")
    differ("when all is gone", answers(room, event), unknown)
    reply = invite(room, event)
    check(reply[0] == 200, f"now an invitation is taken ({reply})")
    reply = join_again(room)
    check(reply[0] == 200, f"and Ann is in the room again ({reply})")
    seen = lambda: [e["content"].get("body") for e in hs.req("GET", f"{API}/rooms/{q(room)}/messages?dir=b", token=a)[1].get("chunk", [])]
    ok(second, "PUT", f"{API}/rooms/{q(room)}/send/m.room.message/x", {"msgtype": "m.text", "body": "welcome back"}, z)
    check(wait_for(lambda: "welcome back" in seen(), 15), f"with what is said there ({seen()})")

    print("-- the server is killed while it removes a room")
    other = create("Many states")
    many_state_groups(hs, other)
    groups = lambda: totals()["state_groups"]
    had = groups()
    job = ok(hs, "DELETE", f"/_synapse/admin/v2/rooms/{q(other)}", {"purge": True}, root)["delete_id"]
    wait_for(lambda: marks() == 1, 15, step=0.005)
    hs.proc.send_signal(signal.SIGKILL)
    hs.proc.wait()
    hs.proc = None
    check(marks() == 1 and groups() > had - GROUPS, f"it was not done ({groups()} state groups, of {had})")
    hs.start()
    check(status()["status"] == "complete", f"the next start says that the deletion is done ({status()})")
    check(wait_for(lambda: marks() == 0, 60) and groups() < had - GROUPS, f"and the clean-up does the rest ({groups()} state groups are left)")


if __name__ == "__main__":
    run_pair(run, hs1_peers=(mock,))
