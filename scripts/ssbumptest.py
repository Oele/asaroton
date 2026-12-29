#!/usr/bin/env python3
"""What moves a room up in a client's list of rooms, and what does not.

Sliding sync gives each room a `bump_stamp`: greater means that something was said in it more
recently. In a room that was joined through another server, the messages from before the join are
fetched when somebody pages back. They are no activity.

Two Asaroton servers: Alice writes in a public room on hs2, Bob on hs1 joins it. On both sliding
sync endpoints:

  1. the room has a `bump_stamp` when Bob has joined;
  2. he pages back to its first message, and somebody else joins: the stamp has not gone down, in
     the next answer nor on a new connection;
  3. a new message raises it.

In a room in which nothing was said, such as a space, the stamp stays that of its beginning while
people come and go, until somebody says something. And a room that was deleted here and is joined
again has the stamp of a room that was just joined.

Needs what scripts/fedlab.py needs. Takes about twenty seconds.

Usage: scripts/ssbumptest.py [--keep]     (--keep leaves the work directories and databases)
"""
import urllib.parse, uuid

import fedlab
from fedlab import check, wait_for
from roomadminfedtest import admin

q = urllib.parse.quote
UNSTABLE = "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync"
V4 = "/_matrix/client/v4/sync"


def run(hs1, hs2):
    (_, a), (_, c), (_, b) = hs2.register("alice"), hs2.register("carol"), hs1.register("bob")

    def ok(hs, method, path, body, token):
        st, r = hs.req(method, f"/_matrix/client/v3/{path}", body, token)
        assert st == 200, (path, st, r)
        return r

    def say(text):
        ok(hs2, "PUT", f"rooms/{q(room)}/send/m.room.message/{uuid.uuid4().hex}", {"msgtype": "m.text", "body": text}, a)

    def page():
        """The messages Bob gets by paging back from the end."""
        seen, token = [], ""
        for _ in range(6):
            r = ok(hs1, "GET", f"rooms/{q(room)}/messages?dir=b&limit=50{token}", None, b)
            seen += [e["content"]["body"] for e in r["chunk"] if e["type"] == "m.room.message"]
            if "end" not in r:
                break
            token = "&from=" + q(r["end"])
        return seen

    class Client:
        def __init__(self, path):
            self.path, self.conn_id, self.pos = path, uuid.uuid4().hex, None

        def stamp(self, of=None):
            """The room's `bump_stamp` in the next answer, None when the room is not in it."""
            of_list = {"timeline_limit": 1, "required_state": {} if self.path == V4 else []}
            body, query = {"conn_id": self.conn_id, "lists": {"all": of_list}}, "?timeout=0"
            if self.path == V4:
                body.update({"pos": self.pos} if self.pos else {})
            else:
                of_list["ranges"] = [[0, 9]]
                query += f"&pos={q(self.pos)}" if self.pos else ""
            st, r = hs1.req("POST", self.path + query, body, b)
            assert st == 200, (st, r)
            self.pos = r["pos"]
            return r["rooms"].get(of or room, {}).get("bump_stamp")

    room = ok(hs2, "POST", "createRoom", {"preset": "public_chat", "name": "Quiet"}, a)["room_id"]
    for n in range(5):
        say(f"message {n}")
    # The newest event of before the join is a message: a state event there would come with the state.
    ok(hs1, "POST", f"join/{q(room)}?server_name={q(hs2.name)}", {}, b)

    clients = {path: Client(path) for path in (UNSTABLE, V4)}
    joined = {path: client.stamp() for path, client in clients.items()}
    check(all(at and at > 0 for at in joined.values()), f"the room has a stamp after the join ({list(joined.values())})")
    check(wait_for(lambda: len(set(page())) == 5, 20, 0.5), "Bob pages back to the first message")
    ok(hs2, "POST", f"join/{q(room)}", {}, c)
    members = lambda: len(ok(hs1, "GET", f"rooms/{q(room)}/joined_members", None, b)["joined"])
    check(wait_for(lambda: members() == 3, 20, 0.2), "Carol joins")
    now = {path: client.stamp() for path, client in clients.items()}
    check(all(now[path] is not None and now[path] >= joined[path] for path in clients), f"the stamp has not gone down ({list(now.values())})")
    anew = [Client(path).stamp() for path in clients]
    check(all(at is not None and at >= joined[UNSTABLE] for at in anew), f"nor on a new connection ({anew})")
    say("something new")
    check(wait_for(lambda: "something new" in page(), 20, 0.2), "a new message arrives")
    later = {path: client.stamp() for path, client in clients.items()}
    check(all(later[path] and later[path] > now[path] for path in clients), f"and raises it ({list(later.values())})")

    space = ok(hs1, "POST", "createRoom", {"preset": "public_chat", "creation_content": {"type": "m.space"}}, b)["room_id"]
    clients = {path: Client(path) for path in (UNSTABLE, V4)}
    began = {path: client.stamp(space) for path, client in clients.items()}
    _, d = hs1.register("dave")
    for kind, body in (("join", {}), ("leave", {})) * 3:
        ok(hs1, "POST", f"rooms/{q(space)}/{kind}", body, d)
        came = {path: client.stamp(space) for path, client in clients.items()}
        check(all(began.values()) and came == began, f"somebody's {kind} does not move a space up ({list(came.values())}, {list(began.values())})")
    check(all(Client(path).stamp(space) == began[path] for path in clients), "nor on a new connection")
    ok(hs1, "PUT", f"rooms/{q(space)}/send/m.room.message/1", {"msgtype": "m.text", "body": "said"}, b)
    ok(hs1, "POST", f"rooms/{q(space)}/join", {}, d)
    said = {path: client.stamp(space) for path, client in clients.items()}
    check(all(said[path] > began[path] for path in clients), f"what is said there does, also with a join after it ({list(said.values())})")
    ok(hs1, "POST", f"rooms/{q(space)}/leave", {}, d)
    check({path: client.stamp(space) for path, client in clients.items()} == said, "and then it stays there")

    _, root = admin(hs1)
    st, r = hs1.req("DELETE", f"/_synapse/admin/v2/rooms/{q(room)}", {"purge": True}, root)
    assert st == 200, r
    done = lambda: hs1.req("GET", f"/_synapse/admin/v2/rooms/delete_status/{r['delete_id']}", None, root)[1].get("status") == "complete"
    check(wait_for(done, 20, 0.2), "the room is deleted here")
    again = lambda: hs1.req("POST", f"/_matrix/client/v3/join/{q(room)}?server_name={q(hs2.name)}", {}, b)[0] == 200
    check(wait_for(again, 20, 0.5), "and joined again")
    anew = [Client(path).stamp() for path in clients]
    check(all(at and at > max(later.values()) for at in anew), f"its stamp is that of a room just joined ({anew}, before {list(later.values())})")


if __name__ == "__main__":
    fedlab.run_pair(run)
