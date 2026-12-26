#!/usr/bin/env python3
"""Two servers in one room invite each other's users at the same moment.

Each signs the other's invitation while its own is under way: neither waits for the other, and
all who were invited are invited on both servers.

Needs what scripts/fedlab.py needs. Takes about ten seconds.

Usage: scripts/crossinvitetest.py [--keep]     (--keep leaves the work directories and databases)
"""
import threading, time, urllib.parse

from fedlab import check, run_pair, wait_for

API = "/_matrix/client/v3"
ROUNDS = 5


def q(text):
    return urllib.parse.quote(text, safe="")


def run(hs1, hs2):
    alice, a = hs1.register("alice")
    bob, b = hs2.register("bob")
    st, r = hs1.req("POST", API + "/createRoom", {"preset": "public_chat", "room_version": "11", "power_level_content_override": {"users": {alice: 100, bob: 100}}}, a)
    assert st == 200, r
    room = r["room_id"]
    st, r = hs2.req("POST", f"{API}/join/{q(room)}?via={q(hs1.name)}&server_name={q(hs1.name)}", {}, b)
    assert st == 200, r
    # Who is invited, by the server that they are on.
    guests = {hs1: [hs1.register(f"one{n}")[0] for n in range(ROUNDS)], hs2: [hs2.register(f"two{n}")[0] for n in range(ROUNDS)]}
    answers = []

    def invite(hs, token, user, together):
        together.wait()
        started = time.time()
        try:
            st, r = hs.req("POST", f"{API}/rooms/{q(room)}/invite", {"user_id": user}, token)
        except OSError as error:
            st, r = 0, {"error": str(error)}
        answers.append((st, r.get("error", ""), time.time() - started))

    for n in range(ROUNDS):
        together = threading.Barrier(2)
        both = [threading.Thread(target=invite, args=(*who, together)) for who in ((hs1, a, guests[hs2][n]), (hs2, b, guests[hs1][n]))]
        for thread in both:
            thread.start()
        for thread in both:
            thread.join()
    longest = max(took for _, _, took in answers)
    check([st for st, _, _ in answers] == [200] * 2 * ROUNDS and longest < 5, f"{ROUNDS} times both at once: nobody waits for the other (the longest took {longest:.1f} s, {[(st, error) for st, error, _ in answers if st != 200]})")

    def invited(hs, token):
        st, r = hs.req("GET", f"{API}/rooms/{q(room)}/members?membership=invite", None, token)
        assert st == 200, r
        return {e["state_key"] for e in r["chunk"]}

    everybody = {*guests[hs1], *guests[hs2]}
    check(wait_for(lambda: invited(hs1, a) == invited(hs2, b) == everybody, 15, 0.3), f"and both servers have all {len(everybody)} as invited ({len(invited(hs1, a))}, {len(invited(hs2, b))})")


if __name__ == "__main__":
    run_pair(run)
