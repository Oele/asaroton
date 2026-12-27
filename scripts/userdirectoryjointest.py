#!/usr/bin/env python3
"""The user directory after a room was left and joined again over federation (tracker #580).

An open room of the second server. Ann, of the first, is the only one of hers in it. She leaves,
and what happens in the room after that the first server is not told: one member leaves, and two
come. She joins again, which brings the room's state with it. Zoe, who shares no room with
anybody, then finds who is in the room now and nobody else, also under a name that a member took
meanwhile. The first time nobody searches in between, the second time somebody does.

    ASAROTON_BIN=target/debug/asaroton python3 scripts/userdirectoryjointest.py [--sqlite | --mysql]
"""
from urllib.parse import quote

from fedlab import check, run_pair_for_backend, wait_for
from roomadminfedtest import API, join, ok, room_path


def run(host, peer):
    ann, a = host.register("ann")
    _, z = host.register("zoe")
    far, f = peer.register("far")
    room = ok(peer, "POST", API + "/createRoom", {"preset": "public_chat"}, f)["room_id"]
    members = {far}

    def search(term=""):
        r = ok(host, "POST", API + "/user_directory/search", {"search_term": term, "limit": 50}, z)
        return {user["user_id"] for user in r["results"]}

    def there():
        return set(ok(peer, "GET", room_path(room) + "/joined_members", token=f)["joined"])

    def come(name):
        user, token = peer.register(name)
        join(peer, room, peer, token)
        members.add(user)
        return user, token

    old, old_token = come("old")
    join(host, room, peer, a)
    check(search() == members | {ann}, f"Ann is in the room: Zoe finds its members ({search()})")
    for turn, between in (("one", False), ("two", True)):
        ok(host, "POST", room_path(room) + "/leave", {}, a)
        wait_for(lambda: ann not in there(), 20)
        assert ann not in there()
        if between:
            check(search() == set(), f"{turn}: she left, and the room is not known here any more ({search()})")
        ok(peer, "POST", room_path(room) + "/leave", {}, old_token)
        members.remove(old)
        old, old_token = come("next" + turn)
        come("extra" + turn)
        ok(peer, "PUT", f"{API}/profile/{quote(far)}/displayname", {"displayname": "Farther " + turn}, f)
        join(host, room, peer, a)
        found = search()
        check(found == members | {ann}, f"{turn}: she is back, and Zoe finds who is there now"
              f" (not found {sorted(members - found)}, too many {sorted(found - members - {ann})})")
        check(search("farther " + turn) == {far}, f"{turn}: also by the name of now ({search('farther ' + turn)})")


if __name__ == "__main__":
    run_pair_for_backend(run)
