#!/usr/bin/env python3
"""Private federation across two disposable Asarotons and two signed mock peers.

All four use the same loopback IP with distinct ports. Every destination is reachable over
the lab's plain HTTP, so a failed connection cannot stand in for a policy rejection.

Run python3 scripts/privatefederationtest.py [--keep] with the prerequisites of fedlab.py.
"""
import json
import re
import socket
import subprocess
import time
from urllib.parse import quote

from fedlab import Peer, check, database_url, run_pair, wait_for

API = "/_matrix/client/v3"
PROFILE = "/_matrix/federation/v1/query/profile"
LIST = "/_synapse/client/v1/config/federation_whitelist"


class Probe(Peer):
    def __init__(self, label):
        super().__init__(label)
        self.key_queries = 0
        self.profile_queries = 0
        self.routes.append((re.compile(PROFILE), self.profile))

    def server_keys(self):
        self.key_queries += 1
        return super().server_keys()

    def profile(self, handler, match):
        self.profile_queries += 1
        handler.answer(200, {"displayname": self.label})


def forbidden(response, what):
    status, body = response
    check(status == 403 and body.get("errcode") == "M_FORBIDDEN", f"{what} ({status} {body})")


def stored(server, sql):
    return subprocess.check_output(
        ["psql", "-XqAt", database_url(server.database), "-c", sql], text=True,
    ).splitlines()


def run(resident, private):
    outsider = resident.peers[-1]
    partner = Probe("partner")
    _, alice = resident.register("alice")
    bob_id, bob = private.register("bob")
    query = f"{PROFILE}?user_id={quote(bob_id)}"
    status, _ = private.req("GET", LIST, token=bob)
    check(status == 404, "the partner list is private by default")
    resident.stop()
    resident.start("whitelist_endpoint_enabled = true")
    status, _ = resident.req("GET", LIST)
    check(status == 401, "the opt-in partner list requires authentication")
    status, body = resident.req("GET", LIST, token=alice)
    check(status == 200 and body == {"whitelist_enabled": False, "whitelist": []},
          "the open server reports unrestricted federation")

    def profile(peer):
        return private.req("GET", f"{API}/profile/{quote('@user:' + peer.name)}", token=bob)

    private.stop()
    private.peers = [resident, partner, outsider]
    permitted = [resident.name, partner.name]
    private.start("whitelist_endpoint_enabled = true\nallowed_servers = " + json.dumps(permitted))
    partner.destination = outsider.destination = private.name
    status, body = private.req("GET", LIST, token=bob)
    check(status == 200 and body == {"whitelist_enabled": True, "whitelist": sorted(permitted)},
          "the private server reports only the listed partners")

    for listener in (private.fed, private.url):
        status, body = partner.fed(listener, "GET", query)
        check(status == 200, f"listed origin on {listener} ({status} {body})")
        forbidden(outsider.fed(listener, "GET", query), f"unlisted origin on {listener}")
    check(partner.key_queries > 0 and outsider.key_queries == 0,
          "the origin is checked before any request for its keys")

    status, body = profile(partner)
    check(status == 200 and body.get("displayname") == partner.label and partner.profile_queries == 1,
          f"listed destination answers a profile request ({status} {body})")
    forbidden(profile(outsider), "unlisted destination refused")
    check(outsider.profile_queries == 0, "no profile request reached the unlisted destination")
    forbidden(private.req("GET", "/_matrix/key/v2/query/" + quote(outsider.name)),
              "a notary query cannot fetch an unlisted server's keys")
    check(outsider.key_queries == 0, "key queries did not reach the unlisted server")
    private.to_device(bob, outsider, "blocked")
    private.to_device(bob, partner, "permitted")
    check(wait_for(lambda: any(b"permitted" in r["raw"] for r in partner.requests()), 10),
          "the to-device message reached the listed destination")
    check(not outsider.count() and outsider.name not in stored(private, "SELECT destination FROM federation_outbox"),
          "no transaction sent or left queued for the unlisted destination")

    def room(server=resident, token=alice):
        status, body = server.req("POST", API + "/createRoom", {
            "preset": "public_chat", "room_version": "11",
        }, token)
        assert status == 200, body
        return body["room_id"]

    def join(room_id):
        path = f"{API}/join/{quote(room_id)}?server_name={quote(resident.name)}"
        return private.req("POST", path, {}, bob)

    clean = room()
    status, body = join(clean)
    check(status == 200 and body.get("room_id") == clean, f"joined through a listed resident ({status} {body})")
    # The resident has no restrictions. Its other room already has a third server in it.
    mixed = room()
    outsider.destination = resident.name
    outsider.join(resident.fed, mixed, "eve")
    forbidden(join(mixed), "a listed resident cannot bring us into a room with an unlisted server")
    status, body = private.req("GET", API + "/joined_rooms", token=bob)
    check(status == 200 and body.get("joined_rooms") == [clean], "only the permitted join is visible")
    imported = stored(private, "SELECT room_id FROM rooms UNION SELECT room_id FROM events")
    check(clean in imported and mixed not in imported, "no room or events imported from the mixed room")
    member = f"{API}/rooms/{quote(mixed)}/state/m.room.member/{quote(bob_id)}"
    status, body = resident.req("GET", member, token=alice)
    check(status == 200 and body.get("membership") == "leave",
          f"the resident saw our compensating leave ({status} {body})")
    outsider.leave(resident.fed, mixed, "eve")
    status, body = join(mixed)
    check(status == 200 and body.get("room_id") == mixed,
          f"an outsider who has since left does not prevent joining ({status} {body})")

    # Keep one local room with a formerly allowed member across the restart.
    old = room(private, bob)
    partner.join(private.fed, old, "charlie")
    private.message(bob, old, "before-removal")
    check(wait_for(lambda: any(b"before-removal" in r["raw"] for r in partner.requests()), 10),
          "the partner received the original room message")
    # A legitimate signed join, prepared before the list changes and delivered afterwards.
    relay_room = room(private, bob)
    delayed_user, event_id, delayed = partner.make_join_event(private.fed, relay_room, "delayed")
    _, carol = private.register("carol")
    private.stop()
    private.start("allowed_servers = " + json.dumps([resident.name, outsider.name]))
    forbidden(partner.fed(private.fed, "GET", query), "removing a partner blocks even a known signing key")
    forbidden(profile(partner), "cached discovery does not grant access after removal")
    forbidden(private.req("POST", f"{API}/join/{quote(old)}", {}, carol),
              "a second local account cannot join the formerly shared room")
    forbidden(resident.req("POST", f"{API}/join/{quote(old)}?server_name={quote(private.name)}", {}, alice),
              "a listed server cannot join the formerly shared room either")
    private.message(bob, old, "after-removal")
    check(partner.name not in stored(private, "SELECT destination FROM federation_outbox")
          and all(b"after-removal" not in r["raw"] for r in partner.requests()),
          "new messages are neither queued for nor sent to the former partner")

    # The former outsider is now listed, but cannot relay a join by the removed server.
    outsider.destination = private.name
    relay_user = outsider.join(private.fed, relay_room, "relay")
    status, body = outsider.fed(private.fed, "PUT", "/_matrix/federation/v1/send/latejoin", {
        "origin": outsider.name, "origin_server_ts": int(time.time() * 1000),
        "pdus": [delayed], "edus": [],
    })
    verdict = body.get("pdus", {}).get(event_id, {})
    check(status == 200 and partner.name in verdict.get("error", ""),
          f"the relay is accepted but the former partner's event is refused ({status} {verdict})")
    status, body = private.req("GET", f"{API}/rooms/{quote(relay_room)}/joined_members", token=bob)
    check(status == 200 and relay_user in body["joined"] and delayed_user not in body["joined"],
          "only the newly listed partner joined the room")

    # The ordinary deployment, with both real servers enforcing the same boundaries.
    shared = "allowed_servers = " + json.dumps([private.name, resident.name])
    for server in (resident, private):
        server.stop()
        server.start(shared)
    status, body = resident.req("POST", API + "/createRoom", {"preset": "public_chat"}, alice)
    assert status == 200, body
    mutual = body["room_id"]
    status, body = join(mutual)
    check(status == 200 and body.get("room_id") == mutual,
          f"matching lists allow a join in the default room version ({status} {body})")

    def received(server, token, marker):
        path = f"{API}/rooms/{quote(mutual)}/messages?dir=b&limit=10"
        status, body = server.req("GET", path, token=token)
        return status == 200 and any(event["content"].get("body") == marker for event in body["chunk"])

    for sender, token, receiver, other, marker in [
        (resident, alice, private, bob, "from alice"),
        (private, bob, resident, alice, "from bob"),
    ]:
        sender.message(token, mutual, marker)
        check(wait_for(lambda: received(receiver, other, marker), 10),
              f"the remote timeline shows the message {marker}")

    private.stop()
    private.start("whitelist_endpoint_enabled = true\nallowed_servers = []")
    status, body = private.req("GET", LIST, token=bob)
    check(status == 200 and body == {"whitelist_enabled": True, "whitelist": []},
          "the standalone server reports an active, empty list")
    status, body = private.req("GET", API + "/account/whoami", token=bob)
    check(status == 200 and body.get("user_id") == bob_id, "empty list keeps local accounts working")
    forbidden(profile(partner), "empty list blocks even the previously listed server")
    check(partner.profile_queries == 1, "no profile request went out with an empty list")
    forbidden(partner.fed(private.url, "GET", query), "empty list blocks federation on the client listener")
    with socket.socket() as sock:
        check(sock.connect_ex(("127.0.0.1", private.fed_port)) != 0, "no separate federation listener")


if __name__ == "__main__":
    run_pair(run, hs1_peers=[Probe("outsider")])
