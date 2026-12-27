#!/usr/bin/env python3
"""The server sends the delayed events (MSC4140) of several rooms at the same time.

Six rooms have a policy server that takes three seconds to sign an event, and in each of them four
events of alice come due. Bob's events in ordinary rooms go out at once all the same, also his one
in a room of hers that has nothing of her that is due. In each room the events come in the order in
which they were due. A server that is told to stop meanwhile finishes the event that each room is
at, and the next one sends the rest, each event once.

Then the same with the events of the SFU in the server's process: several sessions of a call end in
a room whose policy server is slow, and one of another call. That one's member leaves its room
without waiting for them.

Needs what scripts/fedlab.py needs. Takes about two and a half minutes.

Usage: scripts/delayedroomstest.py [--keep]     (--keep leaves the work directory and database)
"""
import signal as signals
import time

import sfulab
from fedlab import check, query, run_lab, wait_for
from sfulab import Call, q, signal, webhook

TYPE = "com.example.delayed"
ROOMS, EVENTS = 6, 4


class User:
    def __init__(self, hs, name):
        self.hs = hs
        self.id, self.token = hs.register(name)
        self.txn = 0

    def request(self, method, path, body=None):
        status, answer = self.hs.req(method, "/_matrix/client/" + path, body, self.token)
        assert status == 200, (method, path, status, answer)
        return answer

    def room(self, policy=None):
        room = self.request("POST", "v3/createRoom", {"preset": "public_chat", "room_version": "11"})["room_id"]
        if policy:
            policy.join(self.hs.fed, room, "carol")
            self.request("PUT", f"v3/rooms/{q(room)}/state/m.room.policy", policy.policy_content())
        return room

    def schedule(self, room, text, delay):
        self.txn += 1
        return self.request("PUT", f"unstable/org.matrix.msc4140/rooms/{q(room)}/delayed_event/{TYPE}/t{self.txn}",
                            {"delay_ms": delay, "content": {"text": text}})["delay_id"]

    def pending(self):
        return len(self.request("GET", "unstable/org.matrix.msc4140/delayed_events")["delayed_events"])

    def sent(self, room):
        """What came of the delayed events in this room, in order."""
        events = self.request("GET", f"v3/rooms/{q(room)}/messages?dir=b&limit=100")["chunk"]
        return [e["content"]["text"] for e in reversed(events) if e["type"] == TYPE]


def rooms(hs, peers):
    policy = peers["policy"]
    alice, bob = User(hs, "alice"), User(hs, "bob")
    policy.policy_mode = "sign"
    slow = [alice.room(policy) for _ in range(ROOMS)]
    plain, shared = bob.room(), alice.room()
    bob.request("POST", f"v3/join/{q(shared)}", {})
    texts = [str(n) for n in range(EVENTS)]

    def schedule(delay):
        for n in range(EVENTS):
            for room in slow:
                alice.schedule(room, texts[n], delay + n * 10)

    policy.policy_mode, policy.policy_hang = "hang", 3
    asked = len(policy.policy_requests)
    schedule(3000)
    started = time.time()
    bob.schedule(plain, "a", 5000)
    bob.schedule(shared, "b", 5000)
    check(wait_for(lambda: bob.sent(plain) == ["a"], 7), f"an event waits for no other room ({time.time() - started:.1f} s)")
    check(wait_for(lambda: bob.sent(shared) == ["b"], 1), "nor for the events of somebody else in the same room elsewhere")
    done = sum(len(alice.sent(room)) for room in slow)
    asked = len(policy.policy_requests) - asked
    check(asked > 1 and done < ROOMS * EVENTS, f"while the rooms with a slow policy server are at their first events ({asked} asked, {done} sent)")
    check(wait_for(lambda: alice.pending() == 0, 45, 0.5), f"which go on in several rooms at once ({time.time() - started:.0f} s)")
    check(all(alice.sent(room) == texts for room in slow), "in order in each room")

    asked = len(policy.policy_requests)
    schedule(1500)
    check(wait_for(lambda: len(policy.policy_requests) >= asked + 2, 10), "the server is sending to several rooms")
    hs.proc.send_signal(signals.SIGTERM)
    status = hs.proc.wait(20)
    check(status == 0 and len(hs.log_lines("stopped: every request was finished")) == 1, f"a stop finishes what it is at ({status})")
    hs.proc = None
    policy.policy_mode = "sign"
    hs.start()
    check(wait_for(lambda: alice.pending() == 0, 25), "the next server sends the rest")
    check(all(alice.sent(room) == texts + texts for room in slow), "in order, and each event once")
    stored = int(query(f"SELECT count(*) FROM events WHERE event_type = '{TYPE}'")[0][0])
    check(stored == 2 * ROOMS * EVENTS + 2, f"nothing is stored twice ({stored})")


def calls(hs, peers):
    policy = peers["policy"]
    policy.policy_mode = "sign"
    alice, token = hs.register("alice")
    slow, plain = Call(hs, alice, token), Call(hs, alice, token)
    policy.join(hs.fed, slow.room, "carol")
    slow.request("PUT", f"v3/rooms/{q(slow.room)}/state/m.room.policy", policy.policy_content())
    many = [slow.member(f"m{n}") for n in range(5)]
    one = plain.member("one")
    sockets = [signal(hs, member.token()) for member in [*many, one]]
    for member in [*many, one]:
        # They get no media here, so that the test has to say that they are connected.
        assert webhook(hs, "participant_joined", member.call.lk_room, member.identity) == 200
    policy.policy_mode, policy.policy_hang = "hang", 4
    for socket in sockets[:-1]:
        socket.close()
    time.sleep(1)
    sockets[-1].close()
    ended = lambda member: [line for line in hs.log_lines("SFU event") if member.identity in line and "participant_" in line]
    assert wait_for(lambda: any(ended(member) for member in many), 60), "no session ends"
    one.leaves_within(4, "a member leaves when its session ends, whatever the SFU tells of another call")
    left = sum(member.listed() for member in many)
    check(left >= 3, f"while those of the other call are waiting for their policy server ({left})")
    check(wait_for(lambda: not any(member.listed() for member in many), 40, 0.5), "they leave as well")


def main():
    for scenario, config in ((rooms, ""), (calls, sfulab.in_process())):
        try:
            run_lab(["policy"], scenario, extra_config=config)
        except SystemExit as end:
            if end.code:
                raise


if __name__ == "__main__":
    main()
