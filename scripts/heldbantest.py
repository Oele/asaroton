#!/usr/bin/env python3
"""A ban or a kick counts for what its user says before it is in the state of the room.

A ban names the member event that its user had by then. When the signature of that one cannot be
checked, the ban cannot come into the state of the room. Its own signature is good all the same,
and its sender has the power for it. On a throwaway server with mock servers:

  * what that user says from then on is not shown, whether the ban is pushed or found in the state
    after a gap, and whether the user's server does not answer or does not know the key. What others
    of that server say is shown, and the state stays as it is;
  * so it is after a restart, and who was banned does not come in through this server;
  * a ban that a client brought by reading back, and that is not held, is held from the next gap on;
    one that was pushed from the next time on that the server looks at it by itself;
  * an invitation by somebody who does not know of the ban does not end this;
  * after a kick or an unban they are shown again once they come back, also through this server;
  * a ban by somebody without the power for it does not count;
  * once the member event can be checked, the ban is in the state;
  * for a user of this server its own state decides.

Needs what scripts/fedlab.py needs. Takes about three minutes, for the pauses. Runs on every storage
(ASAROTON_LAB_BACKEND).

Usage: scripts/heldbantest.py [--keep]
"""
import re
import time

from nacl.signing import SigningKey

from fedlab import RoomThere, b64, changed, check, run_lab, wait_for
from partialstatetest import HAS_NONE, KEY_PAUSE, NO_KEYS, PATIENCE, RETRY_SECS

MEMBER = "m.room.member"
NEW_KEY = "ed25519:k2", SigningKey.generate()


class Case:
    """A room with a user of `server` who changed their name, signed with a key that `server` does
    not tell of. If it is `silent` it does not answer for its keys at all."""

    def __init__(self, hs, far, server, token, silent=False, **content):
        server.keys_answer = None
        self.hs, self.server = hs, server
        self.there, self.bob, self.carl = RoomThere.made(far, hs, token, "bob", "carl", **content)
        self.mal, self.pal = (server.join(hs.fed, self.there.room_id, name) for name in ("mal", "pal"))
        self.there.look()
        self.old, self.state = self.there.last, self.there.state
        if silent:
            server.keys_answer = NO_KEYS
        content = {"membership": "join", "displayname": "another name"}
        self.renamed = self.there.write(self.mal, MEMBER, content, state_key=self.mal, by=server, key=NEW_KEY)

    def hears(self, user, body):
        """Whether what this user says is shown: written as if nothing was known on their server of
        what came after the change of the name."""
        there = self.there
        last = there.last
        said = there.say(user, body, [self.old], auth=self.state, by=self.server)
        there.push(said, by=self.server)
        there.last = last
        return body in there.said()

    def does(self, user, membership, target=None, **more):
        """Somebody changes a membership; it is pushed with what comes after it. Returns the event."""
        event = self.there.member(user, membership, target, **more)
        self.there.push(event)
        self.there.push(self.there.say(self.bob, "next"))
        return event

    def in_state(self):
        return self.there.here().get((MEMBER, self.mal))


def run(hs, peers):
    far = peers["far"]
    far.routes.append((re.compile(r"/_matrix/key/v2/query/"), lambda handler, _match: handler.answer(*HAS_NONE)))
    _, a = hs.register("alice")
    carol, c = hs.register("carol")
    servers = iter(peers[label] for label in NAMES)

    def case(*args, **content):
        return Case(hs, far, next(servers), a, *args, **content)

    for silent, how in ((False, "the server does not know the key"), (True, "the server does not answer")):
        print(f"-- a ban that is pushed, {how}")
        it = case(silent)
        check(it.hears(it.mal, "before"), "who is in the room is heard")
        ban = it.there.member(it.bob, "ban", it.mal)
        it.there.push(it.renamed), it.there.push(ban)
        check(not it.hears(it.mal, "at once"), "who was banned is not heard any more")
        check(it.hears(it.pal, "somebody else"), "others of that server are")
        it.there.push(it.there.say(it.bob, "after the ban"))
        check(wait_for(lambda: "after the ban" in it.there.said(), 4 * PATIENCE), "the room goes on")
        check(not it.hears(it.mal, "later") and it.hears(it.pal, "somebody else, later"), "so it is later")
        check(it.in_state() == it.state[MEMBER, it.mal], "the state is what it was")

        print(f"-- a ban in a gap, {how}")
        gap = case(silent)
        found = gap.there.member(gap.bob, "ban", gap.mal)
        gap.there.say(gap.bob, "in the gap")
        gap.there.after_gap(gap.bob)
        check(wait_for(lambda: "pushed" in gap.there.said(), 4 * PATIENCE), "the room goes on")
        check(not gap.hears(gap.mal, "after the gap"), "who was banned is not heard any more")
        check(gap.hears(gap.pal, "somebody else"), "others of that server are")

    print("-- after a restart")
    hs.stop()
    hs.start()
    for this, where in ((it, "pushed"), (gap, "in the gap")):
        check(not this.hears(this.mal, "restarted") and this.hears(this.pal, "hello"), f"so it is after a restart ({where})")
    try:
        it.server.join(hs.fed, it.there.room_id, "mal")
        came_in = True
    except AssertionError:
        came_in = False
    check(not came_in and not it.hears(it.mal, "through this server"), "who was banned does not come in through this server")

    print("-- a ban that was stored before it was held")
    # As a client brings it that reads back.
    gap.there.most = 20
    stored = lambda: hs.query(f"SELECT rejected FROM events WHERE event_id = '{found}'")
    check(wait_for(lambda: gap.there.said() and stored(), 15), "a client that reads back brings the ban")
    hs.stop()
    changed("DELETE FROM held_bans")
    due = changed(f"UPDATE events_awaiting_auth SET next_try_ts = 0 WHERE event_id = '{ban}'")
    hs.start()
    check(due == 1 and gap.hears(gap.mal, "not held"), "who was banned is heard while nothing is held")
    held = lambda: hs.query(f"SELECT event_id FROM held_bans WHERE event_id = '{ban}'")
    check(wait_for(held, 25 * RETRY_SECS), "a ban that was pushed is held once it is looked at again")
    check(not it.hears(it.mal, "looked at again") and it.hears(it.pal, "hello again"), "and who was banned is not heard any more")
    gap.there.say(gap.bob, "in the next gap")
    gap.there.after_gap(gap.bob)
    check(wait_for(lambda: "pushed" in gap.there.said()[-1:], 4 * PATIENCE), "the room goes on after another gap")
    check(not gap.hears(gap.mal, "after the next gap") and gap.hears(gap.pal, "somebody else, later"), "and who was banned is not heard any more")

    print("-- the key can be had after all")
    for this in (it, gap):
        this.server.server_keys = with_new_key(this.server)
        this.server.keys_answer = None
    time.sleep(KEY_PAUSE)
    it.there.push(it.renamed)
    gap.hears(gap.pal, "once more")
    check(wait_for(lambda: it.in_state() == ban, 25 * RETRY_SECS), "the ban that was pushed is in the state")
    check(wait_for(lambda: gap.in_state() == found, 25 * RETRY_SECS), "and so is the one from the gap")
    check(not it.hears(it.mal, "in the end") and not gap.hears(gap.mal, "in the end"), "nobody who was banned is heard")

    print("-- who comes back")
    it = case()
    it.does(it.bob, "ban", it.mal)
    check(not it.hears(it.mal, "banned"), "who was banned is not heard any more")
    it.does(it.bob, "leave", it.mal)
    check(not it.hears(it.mal, "unbanned"), "nor between an unban and the join after it")
    it.does(it.mal, "join", by=it.server)
    check(it.hears(it.mal, "back again"), "but is once they came back")
    it = case()
    it.does(it.bob, "leave", it.mal)
    check(not it.hears(it.mal, "kicked"), "who was kicked is not heard any more")
    it.server.join(hs.fed, it.there.room_id, "mal")
    check(it.hears(it.mal, "back again"), "but is after a join through this server")

    print("-- an invitation after a ban")
    it = case()
    # Here they left, on another server they changed their name and were banned.
    left = it.there.member(it.mal, "leave", prevs=[it.old], by=it.server)
    it.there.push(left)
    there = {**it.state, (MEMBER, it.mal): it.renamed}
    it.there.push(it.there.member(it.bob, "ban", it.mal, auth=there))
    invited = it.does(it.carl, "invite", it.mal, prevs=[left])
    check(it.in_state() == invited, "somebody who does not know of the ban invites them")
    # With nothing after it: what others write on top of it would bring it into the state.
    it.there.push(it.there.member(it.mal, "join", by=it.server))
    check(it.in_state() == invited, "who was banned does not come in by that")
    check(not it.hears(it.mal, "invited") and it.hears(it.pal, "somebody else"), "nor are they heard")

    print("-- what does not count")
    it = case()
    it.does(it.carl, "ban", it.mal)
    check(it.hears(it.mal, "still here"), "a ban by somebody without the power for it")
    st, r = hs.req("POST", f"{it.there._path}/join", {}, c)
    assert st == 200, (st, r)
    it.there.look()
    it.there.write(it.mal, "m.room.message", {"body": "not to be checked"}, by=it.server, key=NEW_KEY)
    it.there.push(it.there.member(it.bob, "ban", carol))
    said = lambda: hs.req("PUT", f"{it.there._path}/send/m.room.message/{time.time_ns()}", {"msgtype": "m.text", "body": "from here"}, c)[0]
    check(said() == 200, "a ban of a user of this server, before it is in the state")
    it.there.push(it.there.say(it.bob, "next"))
    check(carol not in it.there.joined() and said() == 403, "which it is with what comes next")
    check(hs.proc.poll() is None, "the server is still running")


def with_new_key(server):
    """What `server` answers for its keys once it tells of the new one too."""
    def keys():
        key_id, key = NEW_KEY
        verify = {"ed25519:k1": {"key": b64(bytes(server.key.verify_key))}, key_id: {"key": b64(bytes(key.verify_key))}}
        answer = {"server_name": server.name, "valid_until_ts": int(time.time() * 1000) + 86_400_000,
                  "verify_keys": verify, "old_verify_keys": {}}
        return {**answer, "signatures": {server.name: {"ed25519:k1": server.sign(answer)}}}
    return keys


NAMES = [f"s{n}" for n in range(8)]

if __name__ == "__main__":
    run_lab(["far", *NAMES], run, f"unchecked_event_retry_secs = {RETRY_SECS}")
