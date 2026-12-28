#!/usr/bin/env python3
"""Who left a room reads on what they could read while they were in it, and nothing of later.

A room with `shared` history shows its members what was said before they came. On a throwaway server
with a mock server in one of the rooms:

  * while Ben is in the room, after he left and after he was banned, he gets the same of what was
    said until then from `/messages` (both ways), `/context`, `/event`, `/relations`, `/threads`,
    `/search`, `/members?at=` and a sync with the rooms that he left: also from before he came;
  * what was said before the history was shared stays hidden, and so does all that came after he
    left, with the replies and edits of it;
  * when he comes back and leaves again, what was said in between is his to read as well;
  * who only declined an invitation reads nothing;
  * what this server missed, and gets later from another one, stays hidden from a user who was
    removed before it was said.

Needs what scripts/fedlab.py needs. Takes about ten seconds.

Usage: scripts/leftreadtest.py [--keep]     (--keep leaves the work directory and database)
"""
import json
import uuid
from urllib.parse import quote

from fedlab import RoomThere, check, run_lab

API = "/_matrix/client/v3"


def run(hs, peers):
    far = peers["far"]
    alice, a = hs.register("alice")
    ben, b = hs.register("ben")
    cat, c = hs.register("cat")

    def call(method, path, body=None, token=a):
        st, r = hs.req(method, path, body, token)
        assert st == 200, (method, path, st, r)
        return r

    def bodies(events):
        return [e["content"]["body"] for e in events if "body" in e.get("content", {})]

    def said(here, token, direction="b", limit=3):
        """What the user gets of a room page by page, oldest first."""
        seen, at = [], ""
        while at is not None:
            r = call("GET", f"{here}/messages?dir={direction}&limit={limit}" + (f"&from={quote(at)}" if at else ""), None, token)
            seen += bodies(r["chunk"])
            at = r.get("end")
        return seen if direction == "f" else seen[::-1]

    room = call("POST", f"{API}/createRoom", {"preset": "public_chat", "room_version": "11", "initial_state": [
        {"type": "m.room.history_visibility", "state_key": "", "content": {"history_visibility": "joined"}}]})["room_id"]
    here = f"{API}/rooms/{quote(room)}"
    events = {}

    def say(body, relation=None, **more):
        content = {"msgtype": "m.text", "body": body, **({"m.relates_to": relation} if relation else {}), **more}
        events[body] = call("PUT", f"{here}/send/m.room.message/{uuid.uuid4().hex}", content)["event_id"]
        return events[body]

    def round_of(when):
        """A message with a thread, a reference and an edit."""
        root = say(f"{when} pear")
        say(f"{when} pear reply", {"rel_type": "m.thread", "event_id": root})
        more(root, when)
        return root

    def more(root, when):
        say(f"{when} pear reference", {"rel_type": "m.reference", "event_id": root})
        say(f"{when} pear edit", {"rel_type": "m.replace", "event_id": root}, **{"m.new_content": {"msgtype": "m.text", "body": f"{when} edited"}})

    def view():
        """What Ben gets from every way to read the room."""
        v1 = here.replace("/v3/", "/v1/")
        name = {event: body for body, event in events.items()}
        related = lambda e: {kind: sorted(name[x["event_id"]] for x in ([found["latest_event"]] if kind == "m.thread" else [found] if kind == "m.replace" else found["chunk"]))
                             for kind, found in e.get("unsigned", {}).get("m.relations", {}).items()}
        found = {"back": said(here, b), "back at once": said(here, b, limit=100), "on": said(here, b, "f")}
        found["events"], found["related"] = [], {}
        for body, event in events.items():
            st, r = hs.req("GET", f"{here}/event/{quote(event)}", None, b)
            if st == 200:
                found["events"].append(body)
                found["related"][body] = related(r)
        st, r = hs.req("GET", f"{here}/context/{quote(events['old pear'])}?limit=50", None, b)
        found["context"] = bodies(r["events_before"][::-1] + [r["event"]] + r["events_after"]) if st == 200 else st
        for root in ("old pear", "hidden pear"):
            st, r = hs.req("GET", f"{v1}/relations/{quote(events[root])}?limit=50", None, b)
            found[f"relations of {root}"] = sorted(bodies(r["chunk"])) if st == 200 else st
        r = call("GET", f"{v1}/threads?limit=50", None, b)
        found["threads"] = [(name[e["event_id"]], e["unsigned"]["m.relations"]["m.thread"]["count"]) for e in r["chunk"]]
        r = call("POST", f"{API}/search", {"search_categories": {"room_events": {"search_term": "pear", "order_by": "recent", "filter": {"limit": 50}, "event_context": {}}}}, b)
        r = r["search_categories"]["room_events"]
        found["search"] = (sorted(bodies(x["result"] for x in r["results"])), r["count"])
        found["around a result"] = sorted({body for x in r["results"] for body in bodies(x["context"]["events_before"] + x["context"]["events_after"])})
        sync_filter = quote(json.dumps({"room": {"include_leave": True, "timeline": {"limit": 100}}}))
        rooms = call("GET", f"{API}/sync?timeout=0&filter={sync_filter}", None, b)["rooms"]
        found["sync"] = bodies((rooms.get("join", {}).get(room) or rooms["leave"][room])["timeline"]["events"])
        found["members of then"] = {e["state_key"]: e["content"]["membership"] for e in call("GET", f"{here}/members?at={quote(shared_at)}", None, b)["chunk"]}
        return found

    def same(got, expected, what):
        others = {key: (got[key], expected[key]) for key in expected if got[key] != expected[key]}
        check(not others, f"{what} ({', '.join(others) or 'everything alike'})")
        for key, (is_, was) in others.items():
            print(f"       {key}: {is_}\n         and not {was}")

    print("-- in the room, and out of it")
    round_of("hidden")
    call("PUT", f"{here}/state/m.room.history_visibility/", {"history_visibility": "shared"})
    call("PUT", f"{here}/state/m.room.name/", {"name": "Orchard"})
    root = round_of("old")
    shared_at = call("GET", f"{API}/sync?timeout=0")["next_batch"]
    call("POST", f"{here}/invite", {"user_id": cat})
    call("POST", f"{here}/join", {}, b)
    say("pear while Ben is here")
    inside = view()
    allowed = [body for body in events if "hidden" not in body]
    check(inside["back"] == inside["on"] == inside["events"] == inside["sync"] == allowed and inside["search"] == (sorted(allowed), len(allowed)),
          f"in the room he reads all that was said since its history is shared ({len(inside['back'])} of {len(events)})")
    check(inside["threads"] == [("old pear", 1)] and inside["members of then"] == {alice: "join"}, f"with its threads and who was there ({inside['threads']}, {inside['members of then']})")
    call("POST", f"{here}/leave", {}, b)
    same(view(), inside, "after he left it is the same")
    say("late pear reply", {"rel_type": "m.thread", "event_id": root})
    more(root, "late")
    late = say("late pear")
    say("late pear reply to it", {"rel_type": "m.thread", "event_id": late})
    same(view(), inside, "also when more was said")
    call("POST", f"{here}/ban", {"user_id": ben})
    say("pear after the ban")
    same(view(), inside, "and when he was banned after that")

    print("-- back, and gone again")
    call("POST", f"{here}/unban", {"user_id": ben})
    call("POST", f"{here}/join", {}, b)
    say("pear for the second time")
    inside = view()
    allowed = [body for body in events if "hidden" not in body]
    check(inside["back"] == allowed, f"he reads what was said when he was gone ({len(inside['back'])} of {len(events)})")
    call("POST", f"{here}/leave", {}, b)
    say("pear after the second time")
    same(view(), inside, "and after he left again")

    print("-- invited, and no more than that")
    call("POST", f"{here}/leave", {}, c)
    st = [hs.req("GET", f"{here}/event/{quote(event)}", None, c)[0] for event in events.values()]
    check(said(here, c) == [] and set(st) == {404}, f"who declined an invitation reads nothing ({said(here, c)}, {set(st)})")
    r = call("POST", f"{API}/search", {"search_categories": {"room_events": {"search_term": "pear"}}}, c)["search_categories"]["room_events"]
    check((r["results"], r["count"]) == ([], 0), f"and finds nothing ({r['count']})")

    print("-- what this server missed")
    there, bob = RoomThere.made(far, hs, a, "bob")
    here = f"{API}/rooms/{quote(there.room_id)}"
    say("before")
    call("POST", f"{here}/join", {}, b)
    say("during")
    there.look()
    there.member(bob, "leave", ben)
    for n in range(3):
        there.say(bob, f"after {n}")
    took = there.after_gap(bob)
    there.most = 20
    for name, token, expected in (("Ben", b, ["before", "during"]), ("Alice", a, ["before", "during", *(f"after {n}" for n in range(3)), "just after the gap", "pushed"]), ("Ben", b, ["before", "during"])):
        # What fills the gap comes before the rest of the room.
        got = sorted(said(here, token, limit=100), key=lambda body: (body not in expected, expected.index(body) if body in expected else 0))
        check(took == {} and got == expected, f"{name} reads {'all of it' if token == a else 'what was said until he was removed'} ({got})")


if __name__ == "__main__":
    run_lab(["far"], run)
