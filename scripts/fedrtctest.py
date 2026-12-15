#!/usr/bin/env python3
"""MSC4195 over federation: a user on hs2 joins a call hosted on hs1's SFU.

hs1 runs the SFU in its own process (Musivum, `in_process`), hs2 has none. Check the
publishing policy for local and remote members through federation and both OpenID flows.
Also check the errors for a wrong URL, a missing SFU and an unsigned federation request.

Runs on two throwaway servers (scripts/fedlab.py's run_pair). Needs what scripts/fedlab.py
needs. Takes a few seconds.

Usage: scripts/fedrtctest.py [--keep]     (--keep leaves the work directories and databases)
"""
import base64, hashlib, hmac, json, time, urllib.error, urllib.parse, urllib.request

from fedlab import check, free_port, run_pair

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


def main():
    run_pair(run, hs1_config=sfu_config())


def run(hs1, hs2):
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
