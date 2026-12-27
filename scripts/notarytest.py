#!/usr/bin/env python3
"""This server as a notary: other servers ask it for the keys of a list of servers.

The lab has a server whose key is stored here (`member`, with a user in a room), one that this
server knows nothing of (`stranger`), one that takes requests and never answers (`silent`), and
a notary that this server itself uses.

  * a list of 1500 servers is answered within ten seconds, with the keys that can be had and our
    signature under them;
  * when it is asked again, the answer is there at once: the silent server is not waited for;
  * a server is asked once, however often and for whatever key others ask;
  * the silent server is not asked for at our own notary;
  * the keys of the stranger do not go into the database, and those of the member stay there;
  * after a thousand servers that nobody here knows, the member is still answered for.

Needs what scripts/fedlab.py needs. Takes about half a minute.

Usage: scripts/notarytest.py
"""
import json, re, time, urllib.parse, urllib.request

from nacl.signing import VerifyKey

from fedlab import SERVER_NAME, canonical, check, query, run_lab, unb64


def run(hs, peers):
    member, stranger, silent, later = (peers[p] for p in ("member", "stranger", "silent", "later"))
    asked = {}

    def count(peer, hang=0):
        """Counts who asks this server for its keys, which it answers after `hang` seconds."""
        plain = peer.server_keys

        def keys():
            asked[peer.label] = asked.get(peer.label, 0) + 1
            time.sleep(hang)
            return plain()

        peer.server_keys = keys

    for peer in (member, stranger, later):
        count(peer)
    count(silent, 60)
    notary_asked = []
    peers["notary"].routes.append((re.compile(r"/_matrix/key/v2/query/([^/?]+)"), lambda handler, m: (
        notary_asked.append(urllib.parse.unquote(m.group(1))), handler.answer(200, {"server_keys": []}))))

    alice, a = hs.register("alice")
    st, r = hs.req("POST", "/_matrix/client/v3/createRoom", {"preset": "public_chat", "room_version": "11"}, a)
    assert st == 200, (st, r)
    member.join(hs.fed, r["room_id"], "bob")

    st, ours = stranger.fed(hs.fed, "GET", "/_matrix/key/v2/server")
    our_id, our_key = next(iter(ours["verify_keys"].items()))

    def signed_by_us(document):
        bare = {k: v for k, v in document.items() if k not in ("signatures", "unsigned")}
        VerifyKey(unb64(our_key["key"])).verify(canonical(bare), unb64(document["signatures"][SERVER_NAME][our_id]))
        return True

    def ask(servers, key_ids=()):
        """The answer to one request: the servers in it, and how long it took."""
        began = time.monotonic()
        body = {"server_keys": {name: {k: {} for k in key_ids} for name in servers}}
        request = urllib.request.Request(hs.fed + "/_matrix/key/v2/query", data=json.dumps(body).encode(), headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(request, timeout=300) as answer:
            documents = json.load(answer)["server_keys"]
        took = time.monotonic() - began
        assert all(signed_by_us(d) for d in documents)
        return sorted(d["server_name"] for d in documents), took

    def stored(peer):
        return int(query(f"SELECT count(*) FROM remote_server_keys WHERE server_name = '{peer.name}'")[0][0])

    # Nobody listens there, and this server is told so at once.
    nobody = lambda first, n: [f"127.0.0.2:{port}" for port in range(first, first + n)]

    print("-- a long list")
    all_three = [member.name, stranger.name, silent.name]
    got, took = ask([*all_three, *nobody(20000, 1500)])
    check(member.name in got, f"the server whose keys are stored is in the answer ({got})")
    check(took < 10, f"the answer is there within ten seconds ({took:.1f} s)")

    print("-- a server that does not answer")
    before = dict(asked)
    got, took = ask(all_three)
    check(got == sorted([member.name, stranger.name]) and took < 10, f"the others are answered for ({got}, {took:.1f} s)")
    got, took = ask(all_three)
    check(got == sorted([member.name, stranger.name]) and took < 1, f"and at once when it is asked again ({got}, {took:.1f} s)")
    for key_id in ("ed25519:a", "ed25519:b", "ed25519:c"):
        got, took = ask(all_three, [key_id])
        check(got == sorted([member.name, stranger.name]) and took < 3, f"also for a key that they do not have ({got}, {took:.1f} s)")
    check(asked.get("silent") == 1 and asked.get("stranger") == 1, f"both were asked once ({asked})")
    check(asked["member"] <= before["member"] + 1, f"and so was the one whose keys are stored ({asked})")
    check(silent.name not in notary_asked, f"our own notary was not asked about it ({notary_asked})")
    check(stored(stranger) == 0 and stored(member) == 1, f"only the keys of the server with a user here are stored ({stored(stranger)}, {stored(member)})")
    st, r = stranger.fed(hs.fed, "GET", f"/_matrix/key/v2/query/{urllib.parse.quote(stranger.name)}")
    check([d["server_name"] for d in r["server_keys"]] == [stranger.name], f"the question for one server has the same answer ({st})")

    print("-- a thousand unknown servers")
    slowest = max(ask(nobody(30000 + 100 * n, 100))[1] for n in range(11))
    check(slowest < 10, f"each hundred is answered within ten seconds ({slowest:.1f} s)")
    got, took = ask([later.name, *all_three])
    check(got == sorted([member.name, stranger.name]) and "later" not in asked, f"no further one is asked, and the others are answered for ({got}, {took:.1f} s)")
    check(hs.proc.poll() is None, "the server is still running")


if __name__ == "__main__":
    run_lab(["notary", "member", "stranger", "silent", "later"], run)
