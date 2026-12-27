#!/usr/bin/env python3
"""What was read stays read: a receipt only goes forward.

Every receipt took the place of the one before it, whichever event it was for. A phone that had
been offline sends its receipts of then when it is back, and what was read on the desktop since
became unread again on every device (#584). Alice has two devices, in a room with Carol and with
Bob of a mock server. Carol writes ten messages. Alice's desktop reads them all; then her phone
sends its receipt for the fourth:

  * nothing is unread, her receipt stays at the tenth for everybody, and nobody is told anything,
    Bob's server included;
  * the same for `read_markers`, and for the tenth again;
  * a private receipt and one in a thread are on their own; `m.fully_read` goes back when a client
    says so;
  * Bob's receipts, from the other server, go forward only as well; one for an event that is not
    here yet is taken;
  * of many receipts at once from both devices, the one for the last event stays.

Needs what scripts/fedlab.py needs. Takes about fifteen seconds.

Usage: scripts/receiptforwardtest.py [--keep]     (--keep leaves the work directory and database)
"""
import random, threading, time, urllib.parse, uuid

from fedlab import check, run_lab, wait_for

q = urllib.parse.quote
SLIDING = "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync"


def run(hs, peers):
    remote = peers["remote"]
    alice, desktop = hs.register("alice")
    st, r = hs.req("POST", "/_matrix/client/v3/login", {"type": "m.login.password", "identifier": {"type": "m.id.user", "user": "alice"}, "password": "pwpwpwpw"})
    assert st == 200, r
    phone = r["access_token"]
    carol, c = hs.register("carol")
    st, r = hs.req("POST", "/_matrix/client/v3/createRoom", {"preset": "public_chat", "room_version": "11"}, c)
    assert st == 200, r
    room = r["room_id"]
    path = f"/_matrix/client/v3/rooms/{q(room)}"
    st, r = hs.req("POST", f"{path}/join", {}, desktop)
    assert st == 200, r
    bob = remote.join(hs.fed, room, "bob")

    def say(body, **more):
        st, r = hs.req("PUT", f"{path}/send/m.room.message/{uuid.uuid4().hex}", {"msgtype": "m.text", "body": body, **more}, c)
        assert st == 200, r
        return r["event_id"]

    said = [say(f"message {n}") for n in range(1, 11)]
    fourth, eighth, tenth = said[3], said[7], said[9]

    def read(token, event_id, kind="m.read", **body):
        st, r = hs.req("POST", f"{path}/receipt/{kind}/{q(event_id)}", body, token)
        assert st == 200, (st, r)

    def sync(token, since=None):
        st, r = hs.req("GET", "/_matrix/client/v3/sync?timeout=0" + (f"&since={since}" if since else ""), None, token)
        assert st == 200, r
        return r["next_batch"], r.get("rooms", {}).get("join", {}).get(room, {})

    def receipts(joined, user, kind="m.read", thread=None):
        """The events that `user` has a receipt for in this answer to a sync."""
        return [event_id for ev in joined.get("ephemeral", {}).get("events", []) if ev["type"] == "m.receipt"
                for event_id, kinds in ev["content"].items() if kinds.get(kind, {}).get(user, {"thread_id": 0}).get("thread_id") == thread]

    def unread(token):
        return sync(token)[1].get("unread_notifications", {}).get("notification_count")

    def marker(token):
        return next((e["content"]["event_id"] for e in sync(token)[1].get("account_data", {}).get("events", []) if e["type"] == "m.fully_read"), None)

    def sent(event_id):
        """How often Bob's server was sent Alice's receipt for this event, not that of a thread."""
        return sum(event_id in who["event_ids"] and "thread_id" not in who["data"] for request in remote.requests() for edu in request["body"].get("edus", []) if edu.get("edu_type") == "m.receipt"
                   for kinds in edu["content"].values() for user, who in kinds.get("m.read", {}).items() if user == alice)

    print("-- read further on another device")
    check(unread(phone) == 10, f"ten messages are unread ({unread(phone)})")
    read(desktop, tenth)
    check(unread(phone) == 0, f"read on the desktop, none are ({unread(phone)})")
    check(wait_for(lambda: sent(tenth), 10, 0.1), "Bob's server is sent her receipt")
    since, _ = sync(c)
    read(phone, fourth)
    check(unread(phone) == unread(desktop) == 0, f"the phone's receipt from before makes nothing unread ({unread(phone)}, {unread(desktop)})")
    st, r = hs.req("POST", f"{path}/read_markers", {"m.read": fourth, "m.read.private": fourth, "m.fully_read": fourth}, phone)
    check(st == 200 and unread(phone) == 0, f"nor does one of read_markers ({st}, {unread(phone)})")
    read(phone, tenth)
    now, news = sync(c, since)
    check(not news.get("ephemeral", {}).get("events"), f"Carol is told nothing of it ({news.get('ephemeral')})")
    _, all_of_it = sync(c)
    check(receipts(all_of_it, alice) == [tenth], "for her Alice is still at the tenth message")
    st, r = hs.req("POST", f"{SLIDING}?timeout=0", {"lists": {"all": {"ranges": [[0, 9]], "timeline_limit": 1, "required_state": []}}, "extensions": {"receipts": {"enabled": True}}}, phone)
    slid = r["extensions"]["receipts"]["rooms"].get(room, {}).get("content", {})
    check([e for e, kinds in slid.items() if alice in kinds.get("m.read", {})] == [tenth] and r["rooms"][room].get("notification_count") == 0, "sliding sync says the same")

    print("-- each on its own")
    check(receipts(sync(phone)[1], alice, "m.read.private") == [fourth], "her private receipt is at the fourth, where none was before")
    read(phone, eighth, "m.read.private")
    read(phone, fourth, "m.read.private")
    check(receipts(sync(phone)[1], alice, "m.read.private") == [eighth], "and it goes forward only")
    read(phone, fourth, thread_id="main")
    check(receipts(sync(phone)[1], alice, thread="main") == [fourth] and receipts(sync(phone)[1], alice) == [tenth], "so is the one for the main timeline")
    for event_id in (tenth, fourth):
        read(phone, event_id, "m.fully_read")
        check(marker(desktop) == event_id, "m.fully_read is where a client puts it, also further back")

    print("-- another server")

    def remote_receipt(event_id):
        edu = {"edu_type": "m.receipt", "content": {room: {"m.read": {bob: {"event_ids": [event_id], "data": {"ts": int(time.time() * 1000)}}}}}}
        st, r = remote.fed(hs.fed, "PUT", f"/_matrix/federation/v1/send/{uuid.uuid4().hex}", {"origin": remote.name, "origin_server_ts": int(time.time() * 1000), "pdus": [], "edus": [edu]})
        assert st == 200, (st, r)

    remote_receipt(eighth)
    check(wait_for(lambda: receipts(sync(c)[1], bob) == [eighth], 5, 0.1), "Bob's receipt is taken")
    remote_receipt(fourth)
    check(receipts(sync(c)[1], bob) == [eighth], "one for an older message is not")
    later = "$" + "A" * 43
    remote_receipt(later)
    check(wait_for(lambda: receipts(sync(c)[1], bob) == [later], 5, 0.1), "one for a message that is not here yet is")
    check(sent(tenth) == 1 and sent(fourth) == 0, f"Bob's server got Alice's receipt for the tenth once, and none for the fourth ({sent(tenth)}, {sent(fourth)})")

    print("-- at once")
    more = [say(f"more {n}") for n in range(20)]
    order = more * 2
    random.shuffle(order)
    tasks = [threading.Thread(target=read, args=(random.choice((desktop, phone)), event_id)) for event_id in order]
    for task in tasks:
        task.start()
    for task in tasks:
        task.join()
    check(receipts(sync(c)[1], alice) == [more[-1]] and unread(phone) == 0, f"of forty receipts at once the last message's stays ({unread(phone)} unread)")


if __name__ == "__main__":
    run_lab(["remote"], run)
