#!/usr/bin/env python3
"""A server that is told to stop loses no delayed event (MSC4140) that comes due meanwhile.

The server used to take a due event off the list and then make it an event in the room. It ended
without looking whether it was between the two, and then the event was neither on the list nor in
the room. Calls use these events for the leave of someone who dropped out.

The room of the test has a policy server, which has to sign each event before it is stored. It takes
its time, so that the server is certain to be at the event when it is told to stop. A second event
comes due during the stop, and the next server has to send it.

Then a server is killed while it sends one, which leaves it no time for anything. The next server
has to send that one too, once (tracker #471).

Last, the policy server does not answer for a while. An event that comes due then is still sent when
it answers again within half a minute, which is how late the specification lets one be. After that it
is given up, with the error (tracker #492).

Needs what scripts/fedlab.py needs. Takes about a minute and a half.

Usage: scripts/stopdelayedtest.py
"""
import signal
import time
import urllib.parse

from fedlab import check, query, run_lab, wait_for

TYPE = "com.example.delayed"


def run(hs, peers):
    q = lambda text: urllib.parse.quote(text, safe="")
    peer = peers["peer"]
    _, token = hs.register("alice")

    def request(method, path, body=None):
        status, answer = hs.req(method, "/_matrix/client/" + path, body, token)
        assert status == 200, (method, path, status, answer)
        return answer
    room = request("POST", "v3/createRoom", {"preset": "public_chat", "room_version": "11"})["room_id"]
    peer.join(hs.fed, room, "carol")

    def schedule(key, delay):
        return request("PUT", f"unstable/org.matrix.msc4140/rooms/{q(room)}/delayed_event/{TYPE}/{key}",
                       {"delay_ms": delay, "state_key": key, "content": {"sent": key}})["delay_id"]
    pending = lambda: len(request("GET", "unstable/org.matrix.msc4140/delayed_events")["delayed_events"])

    def in_room(key):
        status, answer = hs.req("GET", f"/_matrix/client/v3/rooms/{q(room)}/state/{TYPE}/{key}", None, token)
        return status == 200 and answer == {"sent": key}
    at_peer = lambda key: any(pdu["type"] == TYPE and pdu.get("state_key") == key
                              for sent in peer.requests() for pdu in sent["body"]["pdus"])

    request("PUT", f"v3/rooms/{q(room)}/state/m.room.policy", peer.policy_content())
    peer.policy_mode, peer.policy_hang = "hang", 2.5
    asked = len(peer.policy_requests)
    schedule("first", 300)
    schedule("second", 1500)
    check(wait_for(lambda: len(peer.policy_requests) > asked, 5), "the server is sending the first event")
    check(pending() == 2 and not in_room("first"), "which is on the list until it is in the room")
    proc = hs.proc
    proc.send_signal(signal.SIGTERM)
    time.sleep(1.7)
    check(proc.poll() is None, "a stop waits for it")
    peer.policy_mode = "sign"
    status = proc.wait(20)
    check(status == 0, f"and then ends by itself ({status})")
    check(len(hs.log_lines("stopped: every request was finished")) == 1, "with nothing unfinished")
    hs.proc = None
    hs.start()
    check(wait_for(lambda: pending() == 0, 20), "no delayed event is left on the list")
    for key in ("first", "second"):
        check(wait_for(lambda: in_room(key), 5), f"the {key} is in the room")
        check(wait_for(lambda: at_peer(key), 20), f"and has reached the other server in it")

    peer.policy_mode, peer.policy_hang = "hang", 2.5
    asked = len(peer.policy_requests)
    schedule("third", 300)
    assert wait_for(lambda: len(peer.policy_requests) > asked, 5), "the server does not send the third event"
    hs.proc.kill()
    hs.proc.wait()
    hs.proc = None
    peer.policy_mode = "sign"
    hs.start()
    check(wait_for(lambda: in_room("third"), 20), "an event that a killed server was sending is in the room")
    check(wait_for(lambda: at_peer("third"), 20), "and has reached the other server in it")
    time.sleep(1)
    stored = query(f"SELECT count(*) FROM events WHERE event_type = '{TYPE}' AND state_key = 'third'")[0][0]
    check(int(stored) == 1 and pending() == 0, f"once ({stored} times, {pending()} on the list)")

    # A policy server that did not answer is not asked again for half a minute.
    peer.policy_mode, peer.policy_hang = "hang", 7
    started = time.time()
    fourth = schedule("fourth", 300)
    ended = lambda delay_id: request("GET", f"v1/delayed_events/{delay_id}").get("finalised")
    check(not wait_for(lambda: ended(fourth), 20, 0.5), "an event is not given up at once when the policy server does not answer")
    check(wait_for(lambda: ended(fourth), 20, 0.5) and "policy server" in ended(fourth).get("error", {}).get("error", ""),
          f"but it is after half a minute, with the error ({time.time() - started:.0f} s, {ended(fourth)})")
    peer.policy_mode = "sign"
    asked = len(peer.policy_requests)
    fifth = schedule("fifth", 300)
    check(wait_for(lambda: ended(fifth), 35, 0.5) and in_room("fifth"),
          f"one that comes due while it is taken to be away is sent when it is asked again ({len(peer.policy_requests) - asked} requests, {ended(fifth)})")


if __name__ == "__main__":
    run_lab(["peer"], run)
