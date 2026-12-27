#!/usr/bin/env python3
"""Who comes back to a call stays in its member list, and who is gone leaves it, also when the
leave could not be sent at once.

A client hands its delayed leave to the server (MSC4195, `delegate_delayed_leave`), which sends it
when the SFU says that the participant is gone. An app that was restarted, or that changed networks,
comes back under the same identity while its old session still stands: the SFU then ends the old one
and says so. With an SFU beside the server that the test plays (scripts/sfulab.py), it chooses the
order of the events:

  * the session is over: the leave is sent at once;
  * another session takes its place, with or without a new leave handed over before or after that:
    the member stays, the older leave is never sent, and the end of the new session sends the leave;
  * the old session ends between the new one's token and its connection, or the SFU sends the client
    to join again: the member stays, and when nobody comes the leave goes out within a minute;
  * a client that never got in keeps its leave, also when the room of the SFU closes;
  * the room's policy server or the SFU is away when a session ends: the leave is sent when it is
    back, without the client, also by the next server;
  * a leave with a short delay waits for as long as its participant is in the call;
  * who is in a call for more than a week is still taken out of it when kicked from the room;
    calls of which the SFU cannot say who is in them hold up nothing of that.

Then the same with the SFU in the server's process and two real signalling connections.

Needs what scripts/fedlab.py needs. Takes about four minutes.

Usage: scripts/callreconnecttest.py [--keep]     (--keep leaves the work directory and database)
"""
import time, urllib.parse

import sfulab
from fedlab import base, changed, check, query, run_lab, wait_for
from sfulab import CALL_SLOT, PREFIX, Sfu, hashed, lk_room, signal, webhook

TYPE = "org.matrix.msc3401.call.member"
HOUR = 3_600_000
# In which a leave that the SFU's event sends has long gone out.
AT_ONCE = 2


def q(text):
    return urllib.parse.quote(text, safe="")


class Call:
    """A room, somebody who may send its state events, and an SFU."""

    def __init__(self, hs, user, token, sfu=None):
        self.hs, self.user, self.token, self.sfu = hs, user, token, sfu
        self.room = self.request("POST", "v3/createRoom", {"preset": "public_chat", "room_version": "11"})["room_id"]
        self.lk_room = lk_room(self.room)
        transports = self.request("GET", "v1/rtc/transports")["rtc_transports"]
        self.url = next(t["url"] for t in transports if t["url"].startswith("ws"))
        self.txn = 0

    def request(self, method, path, body=None):
        status, answer = self.hs.req(method, "/_matrix/client/" + path, body, self.token)
        assert status == 200, (method, path, status, answer)
        return answer

    def rtc(self, endpoint, name, **more):
        st, r = self.hs.req("POST", f"{PREFIX}/{endpoint}", {"url": self.url, "room_id": self.room, "slot_id": CALL_SLOT, "member_id": name, **more}, self.token)
        assert st == 200, (endpoint, st, r)
        return r

    def scheduled(self):
        return {e["delay_id"] for e in self.request("GET", "unstable/org.matrix.msc4140/delayed_events")["delayed_events"]}

    def member(self, name, **more):
        return Member(self, name, **more)


class Member:
    """One member of the call: its event in the room, and its sessions in the SFU."""

    def __init__(self, call, name, delay=HOUR):
        self.call, self.name = call, name
        self.key = f"_{call.user}_{name}"
        self.identity = hashed([call.user, name])
        self.leaves = []
        self.token()
        call.request("PUT", f"v3/rooms/{q(call.room)}/state/{TYPE}/{q(self.key)}", {"application": "m.call"})
        self.delegate(delay)

    def token(self):
        return self.call.rtc("get_token", self.name)["jwt"]

    def delegate(self, delay=HOUR):
        """Schedules a leave and hands it to the server."""
        call = self.call
        call.txn += 1
        delay_id = call.request("PUT", f"unstable/org.matrix.msc4140/rooms/{q(call.room)}/delayed_event/{TYPE}/t{call.txn}",
                                {"delay_ms": delay, "state_key": self.key, "content": {}})["delay_id"]
        call.rtc("delegate_delayed_leave", self.name, delay_id=delay_id)
        self.leaves.append(delay_id)

    def joins(self):
        self.call.sfu.put(self.call.lk_room, self.identity)
        assert webhook(self.call.hs, "participant_joined", self.call.lk_room, self.identity) == 200

    def session_ends(self, reason, kind="participant_left", *, stands=False):
        """A session is over; `stands`: another one of the same participant is in the SFU."""
        if not stands:
            self.call.sfu.take(self.call.lk_room, self.identity)
        assert webhook(self.call.hs, kind, self.call.lk_room, self.identity, reason=reason) == 200

    def listed(self):
        """Whether the call's member list still has it."""
        return self.call.request("GET", f"v3/rooms/{q(self.call.room)}/state/{TYPE}/{q(self.key)}") != {}

    def leaves_within(self, seconds, what):
        started = time.time()
        gone = wait_for(lambda: not self.listed(), seconds)
        check(gone, f"{what} ({time.time() - started:.1f} s)")

    def stays(self, what, seconds=AT_ONCE):
        check(not wait_for(lambda: not self.listed(), seconds, 0.25), what)


def replaced(call):
    alone = call.member("alone")
    alone.joins()
    alone.session_ends("CLIENT_INITIATED")
    alone.leaves_within(AT_ONCE, "whose session is over leaves the call at once")

    # The client connects again and hands nothing over: a full reconnect of LiveKit's own.
    again = call.member("again")
    again.joins()
    again.session_ends("DUPLICATE_IDENTITY", stands=True)
    again.stays("who connects again while the old session stands stays in the call")
    again.joins()
    again.session_ends("CONNECTION_TIMEOUT")
    again.leaves_within(AT_ONCE, "and leaves it when the new session is over")

    # Before the SFU has the new session, so that nothing but the reason tells.
    early = call.member("early")
    early.joins()
    early.session_ends("DUPLICATE_IDENTITY")
    early.stays("so does who is not there yet when the event of the old session is handled")
    early.joins()

    before = call.member("before")
    before.joins()
    before.delegate()
    before.session_ends("DUPLICATE_IDENTITY", stands=True)
    before.stays("who handed over a new leave before the old session ended stays")
    before.joins()
    check(before.leaves[0] not in call.scheduled(), "the leave of the old session is not scheduled any more")
    check(before.leaves[1] in call.scheduled(), "that of the new one is")

    after = call.member("after")
    after.joins()
    after.session_ends("DUPLICATE_IDENTITY", stands=True)
    after.joins()
    after.delegate()
    after.stays("who hands over a new leave after that stays")
    check(not {after.leaves[0]} & call.scheduled(), "without the leave of the old session")

    # An SFU that does not say why.
    silent = call.member("silent")
    silent.joins()
    silent.session_ends(None, stands=True)
    silent.stays("who is in the call when the end of a session is told without a reason stays")

    failed = call.member("failed")
    failed.joins()
    failed.session_ends("DUPLICATE_IDENTITY", stands=True)
    failed.session_ends("JOIN_FAILURE", kind="participant_connection_aborted")
    failed.leaves_within(AT_ONCE, "whose new session does not come about leaves the call")
    return [early, before, after, silent]


def on_the_way(call):
    """The old session is over before the new one is there."""
    late = call.member("late")
    late.joins()
    late.token()
    late.delegate()
    late.session_ends("CONNECTION_TIMEOUT")
    late.stays("whose old session ends just before the new one connects stays")
    late.joins()

    sent_back = call.member("sentback")
    sent_back.joins()
    sent_back.session_ends("STATE_MISMATCH")
    sent_back.stays("who is sent to join again by the SFU stays")
    sent_back.joins()

    lost = []
    for name, reason in (("lostlate", "CONNECTION_TIMEOUT"), ("lostback", "STATE_MISMATCH")):
        member = call.member(name)
        member.joins()
        member.token()
        member.session_ends(reason)
        lost.append((member, time.time()))
    return [late, sent_back], lost


def never_connected(call):
    trying = call.member("trying")
    trying.session_ends("JOIN_FAILURE", kind="participant_connection_aborted")
    trying.stays("who could not connect yet keeps the leave")
    trying.joins()

    # A call of its own, whose room closes in the SFU.
    other = Call(call.hs, call.user, call.token, call.sfu)
    waiting, gone = other.member("waiting"), other.member("gone")
    gone.joins()
    call.sfu.take(other.lk_room, gone.identity)
    assert webhook(call.hs, "room_finished", other.lk_room, room_end_reason="ROOM_END_IDLE_TIMEOUT") == 200
    gone.leaves_within(AT_ONCE, "the end of the SFU's room sends the leave of who was in it")
    waiting.stays("but not of who never was")
    waiting.joins()
    assert webhook(call.hs, "room_finished", other.lk_room, room_end_reason="ROOM_END_IDLE_TIMEOUT") == 200
    waiting.stays("nor of who is in the next one by then")
    waiting.session_ends("CLIENT_INITIATED")
    waiting.leaves_within(AT_ONCE, "that one leaves when the session is over")
    return [trying]


def short_delay(call):
    """A leave whose delay is shorter than the time between two looks at the SFU."""
    short = call.member("short", delay=4000)
    short.joins()
    unseen = call.member("unseen", delay=4000)
    unseen.joins()
    nobody = call.member("nobody", delay=4000)
    call.sfu.take(call.lk_room, unseen.identity)
    unseen.leaves_within(12, "a leave of 4 s whose participant is gone goes out, also when the SFU did not say so")
    short.stays("one whose participant is in the call waits", 12)
    short.session_ends("CLIENT_INITIATED")
    short.leaves_within(AT_ONCE, "and goes out when that is over")
    nobody.leaves_within(45, "and that of who never came after its delay")


def away(call, policy):
    """What a leave needs is away when the session ends."""
    policy.join(call.hs.fed, call.room, "carol")
    call.request("PUT", f"v3/rooms/{q(call.room)}/state/m.room.policy", policy.policy_content())
    policy.policy_mode = "sign"
    signed, restarted, unasked = (call.member(name) for name in ("signed", "restarted", "unasked"))
    for member in (signed, restarted, unasked):
        member.joins()
    policy.policy_mode, policy.policy_refusal_status = "refuse", 502
    signed.session_ends("CLIENT_INITIATED")
    signed.stays("a leave that the policy server cannot sign now is not sent")
    check(signed.leaves[0] in call.scheduled(), "but stays scheduled")
    policy.policy_mode = "sign"
    signed.leaves_within(50, "it goes out when the policy server is back, without the client")

    call.sfu.down = True
    unasked.session_ends("CLIENT_INITIATED")
    unasked.stays("a leave waits while the SFU cannot be asked who is there")
    call.sfu.down = False
    unasked.leaves_within(20, "it goes out when the SFU answers again")

    policy.policy_mode = "refuse"
    restarted.session_ends("CLIENT_INITIATED")
    restarted.stays("another one that could not be sent")
    call.hs.proc.kill()
    call.hs.proc.wait()
    call.hs.proc = None
    policy.policy_mode = "sign"
    call.hs.start()
    restarted.leaves_within(20, "is sent by the next server")


def issued(call, days=None):
    """When the tokens for this call were issued, one per participant; `days`: as if so long ago."""
    where = f"WHERE lk_room = '{call.lk_room}'"
    if days:
        changed(f"UPDATE {base('rtc_participants')} SET issued_ts = {int(time.time() * 1000) - days * 24 * HOUR} {where}")
    return [int(row[0]) for row in query(f"SELECT issued_ts FROM rtc_participants {where}")]


def old_calls(call):
    """Calls of a week ago and more, for the server's first look at them after its start."""
    calls = {}
    for name, days, broken in (("still there", 8, False), ("unknown", 8, True), ("long unknown", 15, True)):
        old = Call(call.hs, call.user, call.token, call.sfu)
        calls[name] = member = old.member("old")
        member.joins()
        issued(old, days)
        if broken:
            call.sfu.broken.add(old.lk_room)
    return calls


def old_calls_seen(calls):
    long_ago = int(time.time() * 1000) - HOUR
    check(wait_for(lambda: not issued(calls["long unknown"].call), 100, 1), "a record of two weeks is dropped, also when the SFU cannot say who is in the call")
    check(issued(calls["unknown"].call) != [], "one of a week is kept then")
    check([ts > long_ago for ts in issued(calls["still there"].call)] == [True], "and that of who is still there is renewed")
    for member in calls.values():
        member.call.sfu.broken.clear()
        member.session_ends("CLIENT_INITIATED")


def long_call(call):
    """The server forgets after a week whom it gave a token, unless they are still in the call."""
    hs, sfu = call.hs, call.sfu
    bob, token = hs.register("bob")
    st, r = hs.req("POST", f"/_matrix/client/v3/join/{q(call.room)}", {}, token)
    assert st == 200, r
    st, r = hs.req("POST", PREFIX + "/get_token", {"url": call.url, "room_id": call.room, "slot_id": CALL_SLOT, "member_id": "bob"}, token)
    assert st == 200, r
    identity = hashed([bob, "bob"])
    sfu.put(call.lk_room, identity)
    there = len(sfu.rooms[call.lk_room])
    known = len(issued(call, days=8))
    check(known > there and wait_for(lambda: len(issued(call)) == there, 100, 1), f"after a week the records of who left are cleaned up ({known} records, {there} in the call, {len(issued(call))} left)")
    call.request("POST", f"v3/rooms/{q(call.room)}/kick", {"user_id": bob})
    removed = ("RemoveParticipant", {"room": call.lk_room, "identity": identity})
    check(wait_for(lambda: removed in sfu.calls, 5), "but who is still in the call is taken out of it when kicked")


def beside(hs, peers, sfu):
    alice, token = hs.register("alice")
    call = Call(hs, alice, token, sfu)
    calls = old_calls(call)
    stay = replaced(call)
    more, lost = on_the_way(call)
    stay += more
    stay += never_connected(call)
    short_delay(call)
    for member, since in lost:
        member.leaves_within(max(0, since + 60 - time.time()), f"{member.name}: whom nobody sees again leaves within a minute")
    old_calls_seen(calls)
    away(Call(hs, alice, token, sfu), peers["policy"])
    long_call(call)
    # By now the server looked at the SFU by itself several times, and was restarted.
    for member in stay:
        check(member.listed(), f"{member.name} is still in the call")
        member.session_ends("CLIENT_INITIATED")
        member.leaves_within(AT_ONCE, f"{member.name} leaves it in the end")
    check(not call.scheduled(), f"and no leave is left over ({len(call.scheduled())})")


def in_process(hs, peers):
    alice, token = hs.register("alice")
    call = Call(hs, alice, token)
    member = call.member("app")
    old = signal(hs, member.token())
    check(wait_for(lambda: hs.log_lines("starting RTC session"), 10), "an app is in the SFU in the process")
    # It gets no media here, so that the test has to say that it is connected.
    assert webhook(hs, "participant_joined", call.lk_room, member.identity) == 200
    ended = lambda: len([line for line in hs.log_lines("SFU event") if member.identity in line and "participant_" in line])
    new = signal(hs, member.token())
    check(wait_for(lambda: ended() == 1, 10), "the SFU in the process ends the old session when the app comes back")
    member.stays("and its member stays in the call")
    old.close()
    new.close()
    check(wait_for(lambda: ended() == 2, 60), "the new session ends")
    member.leaves_within(60, "and then the member leaves")


def main():
    sfu = Sfu()
    for scenario, config in ((lambda hs, peers: beside(hs, peers, sfu), sfu.config), (in_process, sfulab.in_process())):
        try:
            run_lab(["policy"], scenario, extra_config=config)
        except SystemExit as end:
            if end.code:
                raise


if __name__ == "__main__":
    main()
