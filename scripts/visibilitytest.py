#!/usr/bin/env python3
"""What the history visibility of a room hides is hidden in every way to read the room.

On a throwaway server, with a room whose history is `shared`, one that was `joined` until later, and
one that shows its members who is invited:

  * who left a room, and was banned from it after that, gets its state as it was when they left:
    `/state`, `/members`, the state of `/context` and the members of `/messages`;
  * their view of what was said before they left does not tell what came after: no later reply or
    edit in `unsigned`, `/relations` and `/threads`, no thread that began later;
  * in a room that shows its members what was said since they joined, `/members?at=` a moment before
    that tells who was there when they joined, not who came and went earlier;
  * a thread's count and the references that come with a message leave out what was said while a
    member was gone;
  * who is only invited gets none of the relations and threads either;
  * who declined an invitation reads no state, unless the room shows it to the invited;
  * paging back past the moment that a room's history was opened stops there, also when the filter
    of the client leaves out the event that says so; so do `/context` and `/sync`;
  * `/search` finds nothing in what is hidden, and neither its count nor its pages say that there
    was something; the events around a result are those that the searcher may see;
  * a member sees all of this, as before;
  * who knocks on a room that anybody may read, reads on;
  * `/timestamp_to_event` names the nearest event that the user may see, and not by a user that
    they ignore;
  * a message counts as a reply, an edit or a reference only in the room of what it answers, and
    a deletion works only there.

Needs what scripts/fedlab.py needs. Takes about twenty seconds.

Usage: scripts/visibilitytest.py [--keep]     (--keep leaves the work directory and database)
"""
import json
import uuid
from urllib.parse import quote

from fedlab import check, run_lab

API = "/_matrix/client/v3"


def run(hs, peers):
    def call(method, path, body=None, token=None, version="v3"):
        st, r = hs.req(method, path, body, token)
        assert st == 200, (method, path, st, r)
        return r

    users = {name: hs.register(name) for name in ("alice", "bob", "carol", "dave", "frank")}
    alice, a = users["alice"]
    bob, b = users["bob"]
    carol, c = users["carol"]
    dave, d = users["dave"]
    frank, f = users["frank"]

    def create(**options):
        room = call("POST", f"{API}/createRoom", {"preset": "private_chat", "room_version": "11", **options}, a)["room_id"]
        return room, f"{API}/rooms/{quote(room)}"

    def say(here, body, token=a, **more):
        return call("PUT", f"{here}/send/m.room.message/{uuid.uuid4().hex}", {"msgtype": "m.text", "body": body, **more}, token)["event_id"]

    def reply(here, root, body, token=a):
        return say(here, body, token, **{"m.relates_to": {"rel_type": "m.thread", "event_id": root}})

    def edit(here, target, body, token=a):
        return say(here, f"* {body}", token, **{"m.new_content": {"msgtype": "m.text", "body": body},
                                               "m.relates_to": {"rel_type": "m.replace", "event_id": target}})

    def member(here, action, user, token=a):
        call("POST", f"{here}/{action}", {"user_id": user}, token)

    def related(here, event, token):
        st, r = hs.req("GET", f"{here.replace('/v3/', '/v1/')}/relations/{quote(event)}?limit=50", None, token)
        return st, [e["event_id"] for e in r.get("chunk", [])]

    def threads(here, token):
        st, r = hs.req("GET", f"{here.replace('/v3/', '/v1/')}/threads?limit=50", None, token)
        return st, {e["event_id"]: e["unsigned"].get("m.relations", {}).get("m.thread", {}) for e in r.get("chunk", [])}

    def pages(here, token, room_filter=None, limit=100):
        """Everything back to the start of the room, in pages of `limit` events."""
        seen, members, at = [], [], ""
        while at is not None:
            more = (f"&from={at}" if at else "") + (f"&filter={quote(json.dumps(room_filter))}" if room_filter else "")
            r = call("GET", f"{here}/messages?dir=b&limit={limit}{more}", None, token)
            seen += r["chunk"]
            members += r.get("state", [])
            at = r.get("end")
        return seen, members

    def bodies(events):
        return [e["content"]["body"] for e in events if e["type"] == "m.room.message" and "body" in e["content"]]

    # ---------------------------------------------------------------- who came and went before
    _, here = create(preset="public_chat", initial_state=[
        {"type": "m.room.history_visibility", "state_key": "", "content": {"history_visibility": "joined"}}])

    def members_at(token, at):
        chunk = call("GET", f"{here}/members?at={quote(at)}", None, token)["chunk"]
        return {e["state_key"]: e["content"]["membership"] for e in chunk}

    def sync_now(token):
        return call("GET", f"{API}/sync?timeout=0", None, token)

    call("POST", f"{here}/join", {}, c)
    with_carol = sync_now(a)["next_batch"]
    member(here, "invite", bob)
    invited = sync_now(b)["next_batch"]
    call("POST", f"{here}/leave", {}, c)
    call("POST", f"{here}/join", {}, b)
    view = sync_now(b)["rooms"]["join"]
    own_batch = next(r["timeline"]["prev_batch"] for r in view.values())
    call("POST", f"{here}/join", {}, d)
    for name, at in (("when Carol was there", with_carol), ("when he was invited", invited), ("the start of his first sync", own_batch),
                     ("before all that is here", "s-1000000")):
        seen = members_at(b, at)
        check(seen.get(carol) != "join" and seen.get(bob) == "join" and dave not in seen,
              f"the members at {name} are for Bob those of when he joined ({seen})")
    seen = members_at(a, with_carol)
    check(seen == {alice: "join", carol: "join"}, f"Alice, who was there, gets them as they were ({seen})")
    seen = members_at(b, sync_now(b)["next_batch"])
    check(seen.get(dave) == "join", f"and Bob those of now ({seen})")
    call("POST", f"{here}/leave", {}, b)
    call("POST", f"{here}/leave", {}, d)
    seen = members_at(b, with_carol)
    check(seen.get(carol) != "join" and seen.get(dave) == "join", f"after he left those of when he did ({seen})")

    # ---------------------------------------------------------------- what was said in between
    _, here = create(preset="public_chat", initial_state=[
        {"type": "m.room.history_visibility", "state_key": "", "content": {"history_visibility": "joined"}}])

    def refer(event, body):
        return say(here, body, **{"m.relates_to": {"rel_type": "m.reference", "event_id": event}})

    def bundle(token):
        found = call("GET", f"{here}/event/{quote(root)}", None, token)["unsigned"]["m.relations"]
        return found["m.thread"]["count"], found["m.thread"]["latest_event"]["event_id"], [r["event_id"] for r in found["m.reference"]["chunk"]]

    call("POST", f"{here}/join", {}, b)
    root = say(here, "root")
    replies, references = [], []
    for n in range(3):
        if n == 1:
            call("POST", f"{here}/leave", {}, b)
        if n == 2:
            call("POST", f"{here}/join", {}, b)
        replies.append(reply(here, root, f"reply {n}"))
        references.append(refer(root, f"reference {n}"))
    count, latest, refs = bundle(b)
    check((count, latest) == (2, replies[2]), f"a thread's count leaves out what was said while Bob was gone ({count})")
    check(refs == [references[0], references[2]], f"and so do the references to a message ({[references.index(e) for e in refs]})")
    call("PUT", f"{API}/profile/{quote(bob)}/displayname", {"displayname": "Bobby"}, b)
    count, latest, refs = bundle(b)
    check((count, len(refs)) == (2, 2), f"also after a change of his name ({count}, {len(refs)})")
    count, latest, refs = bundle(a)
    check((count, latest, refs) == (3, replies[2], references), f"Alice, who was there, gets all of them ({count}, {len(refs)})")
    paged = [e for e in pages(here, b)[0] if e["event_id"] == root][0]["unsigned"]["m.relations"]
    check(paged["m.thread"]["count"] == 2 and len(paged["m.reference"]["chunk"]) == 2, "paging back tells the same")

    # ---------------------------------------------------------------- a room that was left
    room, here = create(name="then", invite=[bob, carol])
    call("POST", f"{here}/join", {}, b)
    root = say(here, "root")
    early = reply(here, root, "early reply")
    edited = say(here, "typo")
    first_edit = edit(here, edited, "typing error")
    call("POST", f"{here}/leave", {}, b)
    late = reply(here, root, "late reply")
    edit(here, edited, "later wording")
    newer = say(here, "newer root")
    reply(here, newer, "reply to it")
    call("PUT", f"{here}/state/m.room.name/", {"name": "now"}, a)
    member(here, "invite", dave)
    call("POST", f"{here}/join", {}, d)
    say(here, "from dave", d)

    def of_the_past(when):
        st, state = hs.req("GET", f"{here}/state", None, b)
        names = [e["content"]["name"] for e in state if e["type"] == "m.room.name"] if st == 200 else st
        check(names == ["then"], f"{when}: Bob gets the room's name of when he left ({names})")
        st, r = hs.req("GET", f"{here}/members", None, b)
        check(st == 200 and dave not in {e["state_key"] for e in r["chunk"]}, f"{when}: and its members of then ({st})")
        now = call("GET", f"{API}/sync?timeout=0", None, a)["next_batch"]
        st, r = hs.req("GET", f"{here}/members?at={quote(now)}", None, b)
        check(st == 200 and dave not in {e["state_key"] for e in r["chunk"]}, f"{when}: also at the time of now ({st})")

    of_the_past("after leaving")
    member(here, "ban", bob)
    of_the_past("after a ban that came later")
    st, r = hs.req("GET", f"{here}/context/{quote(root)}?limit=50", None, b)
    around = bodies(r["events_before"] + r["events_after"])
    names = [e["content"]["name"] for e in r["state"] if e["type"] == "m.room.name"]
    check(st == 200 and "early reply" in around and "late reply" not in around, f"the events around one stop at his leave ({around})")
    check(names == ["then"], f"with the state of then ({names})")
    seen, members = pages(here, b, {"lazy_load_members": True})
    check("early reply" in bodies(seen) and "late reply" not in bodies(seen), f"so does paging back ({bodies(seen)})")
    states = {e["state_key"]: e["content"]["membership"] for e in members}
    check(states.get(alice) == "join" and dave not in states, f"with the members who spoke then ({states})")

    st, found = threads(here, b)
    check(st == 200 and list(found) == [root], f"Bob's threads are those of then ({st}, {len(found)})")
    summary = found.get(root, {})
    check(summary.get("latest_event", {}).get("event_id") == early and summary.get("count") == 1,
          f"with the newest reply of then ({summary.get('latest_event', {}).get('content', {}).get('body')}, {summary.get('count')})")
    st, found = related(here, root, b)
    check(st == 200 and found == [early], f"the replies to a message are those of then ({st}, {len(found)})")
    st, found = related(here, newer, b)
    check(st == 404 and not found, f"a message of later has none for him ({st})")
    st, r = hs.req("GET", f"{here}/event/{quote(edited)}", None, b)
    shown = r.get("unsigned", {}).get("m.relations", {}).get("m.replace", {})
    check(shown.get("event_id") == first_edit, f"an edited message comes with the edit of then ({shown.get('content', {}).get('body')})")

    st, found = threads(here, c)
    check(st == 200 and not found, f"Carol, who is only invited, gets no threads ({st}, {len(found)})")
    st, found = related(here, root, c)
    check(st == 404 and not found, f"and no replies ({st}, {len(found)})")
    call("POST", f"{here}/leave", {}, c)
    for path in ("state", "members", "state/m.room.name"):
        st, _ = hs.req("GET", f"{here}/{path}", None, c)
        check(st == 403, f"having declined, she reads no /{path} ({st})")

    st, found = threads(here, a)
    summary = found.get(root, {})
    check(set(found) == {root, newer} and summary["latest_event"]["event_id"] == late and summary["count"] == 2,
          f"Alice gets all threads, with the newest reply ({len(found)}, {summary.get('count')})")
    st, found = related(here, root, a)
    check(found == [late, early], f"and all replies ({len(found)})")

    # ---------------------------------------------------------------- shown to the invited
    room, here = create(name="open to the invited", invite=[carol], initial_state=[
        {"type": "m.room.history_visibility", "state_key": "", "content": {"history_visibility": "invited"}}])
    st, before = hs.req("GET", f"{here}/state", None, c)
    call("POST", f"{here}/leave", {}, c)
    st2, after = hs.req("GET", f"{here}/state", None, c)
    check(st == st2 == 200 and len(after) == len(before), f"a room that shows its state to the invited still does after a no ({st}, {st2})")

    # ---------------------------------------------------------------- a history opened later
    room, here = create(name="opened", initial_state=[
        {"type": "m.room.history_visibility", "state_key": "", "content": {"history_visibility": "joined"}}])
    for n in range(5):
        say(here, f"hidden pearwood {n}")
    call("PUT", f"{here}/state/m.room.history_visibility/", {"history_visibility": "shared"}, a)
    middle = say(here, "open applewood")
    member(here, "invite", frank)
    call("POST", f"{here}/join", {}, f)
    last = say(here, "open pearwood", f)
    for what, room_filter in (("paging back", None), ("with a filter for messages alone", {"types": ["m.room.message"]})):
        for limit in (4, 7, 100):
            seen, _ = pages(here, f, room_filter, limit)
            check(bodies(seen) == ["open pearwood", "open applewood"],
                  f"{what}, {limit} at a time: Frank sees what was said since the history is open ({bodies(seen)})")
    for event, limit, expected in ((middle, 50, []), (last, 14, ["open applewood"])):
        st, r = hs.req("GET", f"{here}/context/{quote(event)}?limit={limit}", None, f)
        check(st == 200 and bodies(r["events_before"]) == expected, f"the events before one as well ({st}, {bodies(r['events_before'])})")
    sync_filter = json.dumps({"room": {"timeline": {"limit": 50, "types": ["m.room.message"]}}})
    timeline = call("GET", f"{API}/sync?timeout=0&filter={quote(sync_filter)}", None, f)["rooms"]["join"][room]["timeline"]["events"]
    check(bodies(timeline) == ["open applewood", "open pearwood"], f"and his sync ({bodies(timeline)})")

    def search(term, token, limit=10, order="rank", batch=None, context=10):
        path = f"{API}/search" + (f"?next_batch={quote(batch)}" if batch else "")
        r = call("POST", path, {"search_categories": {"room_events": {
            "search_term": term, "order_by": order, "filter": {"limit": limit},
            "event_context": {"before_limit": context, "after_limit": context}}}}, token)["search_categories"]["room_events"]
        around = [e for found in r["results"] for e in found["context"]["events_before"] + found["context"]["events_after"]]
        return [found["result"]["content"]["body"] for found in r["results"]], r["count"], r.get("next_batch"), bodies(around)

    found, count, more, _ = search("hidden", f)
    check((found, count, more) == ([], 0, None), f"a search does not tell that there was something ({found}, {count}, {more})")
    for order in ("rank", "recent"):
        found, count, more, around = search("pearwood", f, 1, order)
        check(found == ["open pearwood"] and count == 1, f"by {order}, it finds what he may see ({found}, {count})")
        check(not any("hidden" in body for body in around), f"with nothing else around it ({around})")
        if more:
            found, count, further, _ = search("pearwood", f, 1, order, more)
            check(not found and not further, f"and then nothing more ({found}, {further})")
    found, count, more, _ = search("pearwood", a, 4)
    check(len(found) == 4 and count == 6 and more, f"Alice finds all of it ({len(found)}, {count})")
    found, count, more, _ = search("pearwood", a, 4, batch=more)
    check(len(found) == 2 and count == 6 and not more, f"over two pages ({len(found)}, {count})")

    # Of "teak" 100 more are hidden, the newest, than of "ebony".
    for n in range(250):
        say(here, "teak and ebony")
    call("PUT", f"{here}/state/m.room.history_visibility/", {"history_visibility": "joined"}, a)
    call("POST", f"{here}/leave", {}, f)
    for n in range(100):
        say(here, "teak")
    member(here, "invite", frank)
    call("POST", f"{here}/join", {}, f)
    for order in ("rank", "recent"):
        told = {}
        for term in ("teak", "ebony"):
            more, told[term] = None, []
            while more or not told[term]:
                found, count, more, _ = search(term, f, 100, order, more, context=0)
                told[term].append((len(found), count))
        check(told["teak"] == told["ebony"] and sum(n for n, _ in told["teak"]) == 250,
              f"by {order}, no page tells how much is hidden before what he may see ({told})")


    # ---------------------------------------------------------------- relations to another room
    room, here = create(name="here")
    root = say(here, "root")
    early = reply(here, root, "early reply")
    for visibility in ("joined", "world_readable"):
        # Carol is not in the room, and makes one of her own.
        other = call("POST", f"{API}/createRoom", {"preset": "public_chat", "room_version": "11", "initial_state": [
            {"type": "m.room.history_visibility", "state_key": "", "content": {"history_visibility": visibility}}]}, c)["room_id"]
        elsewhere = f"{API}/rooms/{quote(other)}"
        call("POST", f"{elsewhere}/join", {}, a)
        reply(elsewhere, root, "from elsewhere", c)
        say(elsewhere, "from elsewhere", c, **{"m.relates_to": {"rel_type": "m.reference", "event_id": root}})
        # An edit counts only when it is by the same sender.
        edit(elsewhere, root, "from elsewhere", a)
        hs.req("PUT", f"{elsewhere}/redact/{quote(early)}/{uuid.uuid4().hex}", {}, c)
        for name, shown in (("the message", call("GET", f"{here}/event/{quote(root)}", None, a)),
                            ("paging back", next(e for e in pages(here, a)[0] if e["event_id"] == root)),
                            ("the threads", call("GET", f"{here.replace('/v3/', '/v1/')}/threads", None, a)["chunk"][0])):
            found = shown.get("unsigned", {}).get("m.relations", {})
            thread = found.get("m.thread", {})
            check(list(found) == ["m.thread"] and thread["latest_event"]["event_id"] == early and thread["count"] == 1
                  and thread["latest_event"]["content"].get("body") == "early reply",
                  f"{name} has nothing of a room that is {visibility} ({ {k: v.get('count', '') for k, v in found.items()} })")
        st, found = threads(elsewhere, a)
        check(st == 200 and not found, f"and that room has no thread of this one ({st}, {len(found)})")

    print("-- knocking on a room")
    for visibility, readable in (("world_readable", True), ("shared", False)):
        there, path = create(initial_state=[
            {"type": "m.room.join_rules", "state_key": "", "content": {"join_rule": "knock"}},
            {"type": "m.room.history_visibility", "state_key": "", "content": {"history_visibility": visibility}}])
        said = say(path, "hello outside")
        reads = {what: f"{path}/{what}" for what in ("messages?dir=b", "state", "members", f"event/{quote(said)}", f"context/{quote(said)}")}
        look = lambda: {what.split("/")[0].split("?")[0]: hs.req("GET", read, None, f)[0] for what, read in reads.items()}
        before = look()
        call("POST", f"{API}/knock/{quote(there)}", {}, f)
        during = look()
        call("POST", f"{path}/leave", {}, f)
        withdrawn = look()
        call("POST", f"{path}/forget", {}, f)
        forgotten = look()
        check({status == 200 for status in before.values()} == {readable} and during == before, f"{visibility}: a knock changes nothing about what Frank may read ({before}, then {during})")
        if readable:
            check(withdrawn == before and 200 not in forgotten.values(), f"nor does taking it back, until he forgets the room ({withdrawn}, {forgotten})")

    print("-- the event of a moment")
    room, here = create(preset="public_chat", initial_state=[
        {"type": "m.room.history_visibility", "state_key": "", "content": {"history_visibility": "joined"}}])
    when = lambda event: call("GET", f"{here}/event/{quote(event)}", None, a)["origin_server_ts"]

    def near(ts, direction, token):
        st, r = hs.req("GET", f"{here.replace('/v3/', '/v1/')}/timestamp_to_event?ts={ts}&dir={direction}", None, token)
        if st == 200:
            check(r["origin_server_ts"] == when(r["event_id"]), "the time is that of the event")
        return r.get("event_id", st)

    def membership(what, token):
        call("POST", f"{here}/{what}", {}, token)
        return call("GET", f"{here}/state/m.room.member/{quote(bob)}?format=event", None, a)["event_id"]

    early = [say(here, str(n)) for n in range(30)]
    closed = call("GET", f"{here}/state/m.room.history_visibility/?format=event", None, a)["event_id"]
    came = membership("join", b)
    heard = say(here, "Bob is here")
    left = membership("leave", b)
    missed = [say(here, str(n)) for n in range(3)]
    again = membership("join", b)
    late = say(here, "Bob is back")
    for what, ts, direction, for_alice, for_bob in (
            ("before he came, on", when(early[0]), "f", early[0], came), ("before he came, back", when(early[-1]), "b", early[-1], closed),
            ("when he was there", when(heard), "f", heard, heard), ("when he was gone, on", when(missed[1]), "f", missed[1], again),
            ("when he was gone, back", when(missed[1]), "b", missed[1], left), ("later", when(late) + 5000, "b", late, late), ("later, on", when(late) + 5000, "f", 404, 404)):
        got = near(ts, direction, a), near(ts, direction, b)
        check(got == (for_alice, for_bob), f"{what}: the nearest event for each of them ({got[0] == for_alice}, {got[1] == for_bob})")
    call("POST", f"{here}/join", {}, d)
    noise = say(here, "noise", d)
    after = say(here, "after the noise")
    call("PUT", f"{API}/user/{quote(bob)}/account_data/m.ignored_user_list", {"ignored_users": {dave: {}}}, b)
    check(near(when(noise), "f", b) == after and near(when(noise), "f", a) == noise, "a message by an ignored user is passed over")


if __name__ == "__main__":
    run_lab([], run)
