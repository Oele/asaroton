#!/usr/bin/env python3
"""MSC4195 over federation: a user on hs2 joins a call hosted on hs1's SFU.

hs1 runs the SFU in its own process (Musivum, `in_process`), hs2 has none. Check the
publishing policy for local and remote members through federation and both OpenID flows.
Also check the errors for a wrong URL, a missing SFU and an unsigned federation request.

An OpenID token can say which token service it is for (`net.oele.openid_audience`, tracker #501).
`openid/userinfo` gives that back, and hs1's legacy endpoints take a token of either server, or of
a third that is a mock, only if it is for hs1's own address or says nothing.

Runs on two throwaway servers (scripts/fedlab.py's run_pair). Needs what scripts/fedlab.py
needs. Takes a few seconds.

Usage: scripts/fedrtctest.py [--keep]     (--keep leaves the work directories and databases)
"""
import base64, hashlib, hmac, json, re, time, urllib.error, urllib.parse, urllib.request

from fedlab import Peer, check, free_port, run_pair

# A throwaway key for the lab's own SFU, which listens on 127.0.0.1 only: public, for this
# test only.
LK_KEY, LK_SECRET = "APISXUj3b3J5g32", "MD6h9BYv5sqtN6Ao4JWpTiHXhXMdOO5juiYmfaTqqsI"
PREFIX = "/_matrix/client/unstable/io.element.msc4195/rtc/livekit"


def sfu_config(publishers=None):
    setting = "" if publishers is None else f"remote_can_publish = {json.dumps(publishers)}"
    udp = free_port()
    return f"""[rtc.livekit]
in_process = true
api_key = "{LK_KEY}"
api_secret = "{LK_SECRET}"
{setting}
[rtc.livekit.sfu]
bind = "127.0.0.1"
port = {free_port()}
tcp_port = {free_port()}
udp_ports = [{udp}, {udp + 9}]
external_ip = false
"""


def b64url(raw):
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode()


def payload(token):
    """The claims of a LiveKit token, after checking its signature."""
    head, body, sig = token.split(".")
    assert b64url(hmac.new(LK_SECRET.encode(), f"{head}.{body}".encode(), hashlib.sha256).digest()) == sig
    return json.loads(base64.urlsafe_b64decode(body + "=" * (-len(body) % 4)))


def hashed(parts):
    return base64.b64encode(hashlib.sha256(json.dumps(parts, separators=(",", ":")).encode()).digest()).rstrip(b"=").decode()


def check_token(response, label, identity, lk_room, publish):
    st, data = response
    if st != 200 or not data.get("jwt"):
        check(False, f"{label} missing token (HTTP {st}, {data.get('errcode')})")
        return
    claims = payload(data["jwt"])
    video = claims["video"]
    check(
        claims["sub"] == identity and video["room"] == lk_room
        and video["roomJoin"] is True and video["canSubscribe"] is True
        and video["canUpdateOwnMetadata"] is False
        and video["canPublish"] is publish and video["canPublishData"] is publish,
        f"{label} expects publish={publish} and subscribe=True",
    )


def unsigned_federation(hs, path, body):
    """A federation request without an X-Matrix signature."""
    r = urllib.request.Request(hs.fed + path, data=json.dumps(body).encode(), method="POST")
    r.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(r, timeout=30) as resp:
            return resp.status
    except urllib.error.HTTPError as e:
        return e.code


def userinfo(hs, token):
    """Who `hs` says over federation that an OpenID token belongs to."""
    with urllib.request.urlopen(f"{hs.fed}/_matrix/federation/v1/openid/userinfo?access_token={urllib.parse.quote(token)}", timeout=30) as resp:
        return json.loads(resp.read())


def audiences(hs1, hs2, peer, room, slot, participants):
    """Which token service an OpenID token is for."""
    st, r = hs1.req("GET", "/.well-known/matrix/client")
    service = r["org.matrix.msc4143.rtc_foci"][0]["livekit_service_url"]
    scheme, rest = service.split("://")
    check(service == hs1.url + PREFIX, f"hs1's token service is {service}")
    ours = (service, service + "/", f"{scheme.upper()}://{rest}")
    others = ("https://elsewhere.example/livekit/jwt", hs2.url + PREFIX, service + "/sfu", "elsewhere")

    def shown(openid_token, user, device, mid):
        """The answers of hs1's legacy endpoints to an OpenID token."""
        member = {"id": mid, "claimed_user_id": user, "claimed_device_id": device}
        slotted = {"room_id": room, "slot_id": slot, "openid_token": openid_token, "member": member}
        for path, body in (
            ("/sfu/get", {"room": room, "openid_token": openid_token, "device_id": device}),
            ("/get_token", slotted),
            ("/delegate_delayed_leave", {**slotted, "delay_id": "nope"}),
        ):
            st, r = hs1.req("POST", PREFIX + path, body)
            yield path, st, r.get("errcode")

    def expect(openid_token, user, device, mid, accepted, what):
        # Past the token, a delegation fails on its delay_id, or for a user of another server.
        past = (400, "M_INVALID_PARAM") if user.endswith(f":{hs1.name}") else (403, "M_FORBIDDEN")
        for path, st, code in shown(openid_token, user, device, mid):
            wanted = (403, "M_FORBIDDEN") if not accepted else past if path == "/delegate_delayed_leave" else (200, None)
            check((st, code) == wanted, f"{path} {'takes' if accepted else 'refuses'} {what} ({st} {code})")

    for home, user, auth, mid, device, _ in participants:
        def ask(body):
            return home.req("POST", f"/_matrix/client/v3/user/{urllib.parse.quote(user)}/openid/request_token", body, auth)

        for body in ({}, {"net.oele.openid_audience": None}):
            st, oid = ask(body)
            assert st == 200, (st, oid)
            told = userinfo(home, oid["access_token"])
            check(told == {"sub": user}, f"userinfo says only whose a token is that names no service ({told})")
            expect(oid, user, device, mid, True, f"{user}'s token that names no service")
        for audience in ours + others:
            st, oid = ask({"net.oele.openid_audience": audience})
            assert st == 200, (st, oid)
            told = userinfo(home, oid["access_token"])
            check(told == {"sub": user, "net.oele.openid_audience": audience}, f"userinfo says what the token is for ({told})")
            expect(oid, user, device, mid, audience in ours, f"{user}'s token for {audience}")
        for bad, code in ((1, "M_BAD_JSON"), ([service], "M_BAD_JSON"), ("", "M_INVALID_PARAM"), ("x" * 2049, "M_INVALID_PARAM")):
            st, r = ask({"net.oele.openid_audience": bad})
            check((st, r.get("errcode")) == (400, code), f"no token for {str(bad)[:20]!r} ({st} {r.get('errcode')})")
    refusals = hs1.log_lines("OpenID token is for another service")
    check(len(refusals) == 2 * 3 * len(others) and service in refusals[0] and others[0] in refusals[0], f"hs1 logs why it refused them ({len(refusals)} lines)")

    # Whatever another server may answer.
    answer = {}
    peer.destination = hs1.name
    peer.routes.append((re.compile(r"/_matrix/federation/v1/openid/userinfo\?access_token=t%2B1$"), lambda h, _: h.answer(200, answer)))
    carol = peer.join(hs1.fed, room, "carol", version="12")
    oid = {"access_token": "t+1", "matrix_server_name": peer.name}
    for audience, accepted in ((service, True), (None, True), (others[0], False), (1, False), ("x" * 5000, False)):
        answer.update({"sub": carol, "net.oele.openid_audience": audience})
        expect(oid, carol, "DEV", "carolmember", accepted, f"a third server's token for {str(audience)[:60]}")
    check(all(len(line) < 1000 for line in hs1.log_lines("OpenID token is for another service")), "a long answer does not fill the log")


def main():
    peer = Peer("third")
    run_pair(lambda hs1, hs2: run(hs1, hs2, peer), hs1_config=sfu_config(), hs1_peers=[peer])


def run(hs1, hs2, peer):
    q = urllib.parse.quote
    alice, atok = hs1.register("alice")
    bob, btok = hs2.register("bob")
    st, r = hs1.req("POST", "/_matrix/client/v3/createRoom", {"preset": "public_chat"}, atok)
    assert st == 200, r
    room = r["room_id"]
    st, r = hs2.req("POST", f"/_matrix/client/v3/join/{q(room)}?server_name={q(hs1.name)}", {}, btok)
    check(st == 200, f"bob (hs2) joined hs1's room ({st} {r if st != 200 else ''})")
    joined = [line for line in hs2.log_lines("joined a room on another server") if room in line]
    check(len(joined) == 1 and f"via={hs1.name}" in joined[0] and all(f"{k}=" in joined[0] for k in ("state", "send_join_ms", "check_ms", "store_ms", "total_ms")), f"hs2 logs the join with its timings ({joined})")
    time.sleep(1)
    # The SFU's address as hs1 tells its clients: signalling under hs1's own address.
    st, r = hs1.req("GET", "/_matrix/client/v1/rtc/transports", None, atok)
    urls = [t.get("livekit_url") or t.get("url") for t in r.get("rtc_transports", [])] if st == 200 else []
    LK_URL = next((u for u in urls if u and u.startswith("ws")), None)
    check(LK_URL is not None, f"hs1 advertises its SFU ({LK_URL or (st, r)})")

    # The old spelling of the call slot: it counts as the stable m.call#room (tracker #91), so
    # the LiveKit room name hashes that one.
    slot, member = "m.call#ROOM", "bobmember"
    lk_room = hashed([room, "m.call#room"])
    participants = []
    for home, user, auth, mid in ((hs1, alice, atok, "alicemember"), (hs2, bob, btok, member)):
        st, info = home.req("GET", "/_matrix/client/v3/account/whoami", None, auth)
        assert st == 200
        device = info["device_id"]
        st, oid = home.req("POST", f"/_matrix/client/v3/user/{q(user)}/openid/request_token", {}, auth)
        check(st == 200 and oid.get("matrix_server_name") == home.name, f"OpenID from {home.name} ({st})")
        participants.append((home, user, auth, mid, device, oid))
    audiences(hs1, hs2, peer, room, slot, participants)

    # Both servers have the same host and different ports. Only hs2.name should match Bob.
    # Restart only the SFU host, keeping the joined accounts and the room.
    for policy, publishers, remote in (
        ("default", None, True),
        ("listed", [hs2.name], True),
        ("different port", [hs1.name], False),
        ("empty list", [], False),
        ("disabled", False, False),
    ):
        if publishers is not None:
            hs1.stop()
            hs1.extra_config = sfu_config(publishers)
            hs1.start()
        for home, user, auth, mid, device, oid in participants:
            publish = home is hs1 or remote
            label = f"{policy}, {user}"
            request = {"url": LK_URL, "server_name": hs1.name, "room_id": room, "slot_id": slot, "member_id": mid}
            check_token(home.req("POST", PREFIX + "/get_token", request, auth),
                        f"{label} get_token", hashed([user, mid]), lk_room, publish)
            legacy = {"room_id": room, "slot_id": slot, "openid_token": oid,
                      "member": {"id": mid, "claimed_user_id": user, "claimed_device_id": device}}
            check_token(hs1.req("POST", PREFIX + "/get_token", legacy),
                        f"{label} OpenID get_token", hashed([user, device, mid]), lk_room, publish)
            oldest = {"room": room, "openid_token": oid, "device_id": device}
            check_token(hs1.req("POST", PREFIX + "/sfu/get", oldest),
                        f"{label} OpenID sfu/get", f"{user}:{device}", lk_room, publish)
            if home is hs2 and publishers is None:
                st, _ = hs1.req("POST", PREFIX + "/sfu/get", {**oldest, "delay_id": "x"})
                check(st == 400, f"legacy delegation refused for a remote user ({st})")

    st, r = hs2.req("POST", PREFIX + "/get_token", {"url": "ws://wrong:1", "server_name": hs1.name, "room_id": room, "slot_id": slot, "member_id": member}, btok)
    check(st == 400 and r.get("errcode") == "M_INVALID_PARAM", f"wrong remote url relayed as 400 ({st} {r.get('errcode')})")
    st, r = hs1.req("POST", PREFIX + "/get_token", {"url": LK_URL, "server_name": hs2.name, "room_id": room, "slot_id": slot, "member_id": "x"}, atok)
    check(st == 502, f"SFU-less remote server -> 502 ({st} {r.get('errcode')})")
    st, r = hs2.req("POST", PREFIX + "/get_token", {"url": LK_URL, "room_id": room, "slot_id": slot, "member_id": member}, btok)
    check(st == 404, f"hs2 has no SFU of its own -> 404 ({st})")

    st = unsigned_federation(hs1, "/_matrix/federation/v1/rtc/livekit/get_token", {"url": LK_URL, "user_id": bob, "room_id": room, "slot_id": slot, "member_id": member})
    check(st == 401, f"unsigned federation get_token -> 401 ({st})")


if __name__ == "__main__":
    main()
