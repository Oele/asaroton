#!/usr/bin/env python3
"""Who joined during a gap that stays is heard after it.

The room's own state here is that of before the gap: the people who joined in it are not in there.
What the other server tells of the state after the gap is. On a throwaway server with a mock
server:

  * after a gap in which someone joined and only that person speaks, the messages are read, and the
    person is in the room;
  * who was banned or removed here meanwhile, which the other server has not heard of, is not
    heard, and does not come back;
  * somebody who joined in the gap after the room was closed here is not let in by it;
  * a message that is refused for that does not stop who comes after it, also after a restart.

Needs what scripts/fedlab.py needs. Takes about ten seconds.

Usage: scripts/newcomerstest.py
"""
import urllib.parse

from fedlab import RoomThere, check, run_lab

API = "/_matrix/client/v3"
q = lambda text: urllib.parse.quote(text, safe="")


def run(hs, peers):
    far = peers["far"]
    alice, a = hs.register("alice")
    new, other = f"@new:{far.name}", f"@other:{far.name}"

    def here(there, method, path, body):
        """Alice does something that the other server does not hear of in time."""
        st, r = hs.req(method, f"{API}/rooms/{q(there.room_id)}/{path}", body, a)
        assert st == 200, (path, st, r)

    def heard(there):
        """What is read here. Paging back brings what was said in the gap as well, as history."""
        return [text for text in there.said() if text != "in the gap"]

    print("-- only a newcomer speaks after the gap")
    there, bob = RoomThere.made(far, hs, a, "bob")
    there.member(new, "join")
    there.say(bob, "in the gap")
    took = there.after_gap(new)
    check(took == {} and heard(there) == ["just after the gap", "pushed"], f"the messages are read ({took}, {heard(there)})")
    check(new in there.joined() and there.here() == there.after[there.last], "and the newcomer is in the room")
    took = there.push(there.say(new, "next"))
    check(took == {} and heard(there)[-1:] == ["next"], f"so is what comes next ({took})")

    for how in ("ban", "kick"):
        print(f"-- a {how} that the other server has not heard of")
        there, bob, mal = RoomThere.made(far, hs, a, "bob", "mal")
        here(there, "POST", how, {"user_id": mal})
        held = there.here()
        there.member(new, "join")
        there.say(bob, "in the gap")
        there.after_gap(mal)
        check(heard(there) == [] and there.here() == held, f"{how}: what mal says is not heard, and changes nothing ({heard(there)})")
        there.push(there.say(mal, "again"))
        check(heard(there) == [] and mal not in there.joined(), f"{how}: nor the next time")
        if how == "ban":
            hs.stop()
            hs.start()
        took = there.push(there.say(new, "hello"))
        check(took == {} and heard(there) == ["hello"], f"{how}: the newcomer is heard after that ({took}, {heard(there)})")
        now = there.here()
        check(new in there.joined() and mal not in there.joined() and now[("m.room.member", mal)] == held[("m.room.member", mal)], f"{how}: and is in the room, and mal is not")
        there.push(there.say(mal, "once more"))
        check(heard(there) == ["hello"], f"{how}: mal is still not heard")

    print("-- the room was closed here meanwhile")
    there, bob = RoomThere.made(far, hs, a, "bob")
    here(there, "PUT", "state/m.room.join_rules", {"join_rule": "invite"})
    there.member(new, "join")
    there.say(bob, "in the gap")
    there.after_gap(new)
    check(heard(there) == [] and new not in there.joined(), f"who joined after that is not let in ({heard(there)})")
    there.member(other, "join")
    there.push(there.last)
    check(other not in there.joined() and new not in there.joined(), "nor who joins next")
    check(hs.proc.poll() is None, "the server is still running")


if __name__ == "__main__":
    run_lab(["far"], run)
