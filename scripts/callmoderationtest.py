#!/usr/bin/env python3
"""Who may no longer be in a call is taken out of it, also with a token from before.

A LiveKit token is valid for an hour and cannot be revoked. asaroton removes a participant
from its SFU when the user leaves the room, and again when it connects after that. Before,
the record of the token was deleted at the first removal, so whoever was kicked could connect
again with the token they had, for the rest of the hour. And an account an admin locked or
suspended kept its calls until its token ran out. On a throwaway server with the SFU in the
process, with LiveKit's webhook (signed with the lab key) standing in for a client connecting:

  * Carol, kicked, is removed from the SFU, and when her old token connects she is removed again;
  * Alice, locked, is removed from the call at once, and again when she connects with her token;
    unlocked, she may connect;
  * suspended, the same.

Needs what scripts/fedlab.py needs. Takes about ten seconds.

Usage: scripts/callmoderationtest.py [--keep]     (--keep leaves the work directory and database)
"""
import base64, hashlib, hmac, json, time, urllib.error, urllib.parse, urllib.request

from fedlab import SHARED_SECRET, check, free_port, run_lab, wait_for

q = urllib.parse.quote
# A throwaway key for the lab's own SFU, which listens on 127.0.0.1 only: public, for this
# test only (as in scripts/fedrtctest.py).
LK_KEY, LK_SECRET = "APISXUj3b3J5g32", "MD6h9BYv5sqtN6Ao4JWpTiHXhXMdOO5juiYmfaTqqsI"
PREFIX = "/_matrix/client/unstable/io.element.msc4195/rtc/livekit"
UDP = free_port()
RTC = f"""
[rtc.livekit]
in_process = true
api_key = "{LK_KEY}"
api_secret = "{LK_SECRET}"
[rtc.livekit.sfu]
bind = "127.0.0.1"
port = {free_port()}
tcp_port = {free_port()}
udp_ports = [{UDP}, {UDP + 9}]
external_ip = false
"""
LOCK, SUSPEND = "/_matrix/client/v1/admin/lock/", "/_matrix/client/v1/admin/suspend/"


def b64url(raw):
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode()


def hashed(parts):
    return base64.b64encode(hashlib.sha256(json.dumps(parts, separators=(",", ":")).encode()).digest()).rstrip(b"=").decode()


def main():
    run_lab(["unused"], run, federation_extra=RTC)


def run(hs, peers):
    def admin_register(name):
        st, r = hs.req("GET", "/_synapse/admin/v1/register")
        nonce = r["nonce"]
        mac = hmac.new(SHARED_SECRET.encode(), b"\0".join([nonce.encode(), name.encode(), b"pwpwpwpw", b"admin"]), hashlib.sha1).hexdigest()
        st, r = hs.req("POST", "/_synapse/admin/v1/register", {"nonce": nonce, "username": name, "password": "pwpwpwpw", "admin": True, "mac": mac})
        assert st == 200, r
        return r["access_token"]

    adm = admin_register("admin")
    alice, a = hs.register("alice")
    bob, b = hs.register("bob")
    carol, c = hs.register("carol")
    st, r = hs.req("POST", "/_matrix/client/v3/createRoom", {"preset": "public_chat"}, b)
    assert st == 200, r
    room = r["room_id"]
    for token in (a, c):
        st, r = hs.req("POST", f"/_matrix/client/v3/join/{q(room)}", {}, token)
        assert st == 200, r
    st, r = hs.req("GET", "/_matrix/client/v1/rtc/transports", None, a)
    lk_url = next(t.get("livekit_url") or t.get("url") for t in r["rtc_transports"] if (t.get("livekit_url") or t.get("url", "")).startswith("ws"))
    slot = "m.call#room"
    lk_room = hashed([room, slot])

    def token(tok, user, member):
        st, r = hs.req("POST", PREFIX + "/get_token", {"url": lk_url, "room_id": room, "slot_id": slot, "member_id": member}, tok)
        assert st == 200, (st, r)
        return hashed([user, member])

    def connects(identity):
        """LiveKit's webhook for a participant that connected, signed as LiveKit signs it."""
        body = json.dumps({"event": "participant_joined", "room": {"name": lk_room}, "participant": {"identity": identity}}).encode()
        now = int(time.time())
        claims = {"iss": LK_KEY, "nbf": now, "exp": now + 60, "sha256": base64.b64encode(hashlib.sha256(body).digest()).decode()}
        head = b64url(b'{"alg":"HS256","typ":"JWT"}') + "." + b64url(json.dumps(claims).encode())
        jwt = head + "." + b64url(hmac.new(LK_SECRET.encode(), head.encode(), hashlib.sha256).digest())
        r = urllib.request.Request(hs.url + PREFIX + "/sfu_webhook", data=body, method="POST")
        r.add_header("Authorization", "Bearer " + jwt)
        r.add_header("Content-Type", "application/webhook+json")
        try:
            with urllib.request.urlopen(r, timeout=10) as resp:
                return resp.status
        except urllib.error.HTTPError as e:
            return e.code

    def removed(user, why, needle="removing SFU participant"):
        return [line for line in hs.log_lines(needle) if f"user_id={user}" in line and why in line]

    # ---- kicked: removed, and removed again when the old token connects
    carol_id = token(c, carol, "carolmember")
    st, r = hs.req("POST", f"/_matrix/client/v3/rooms/{q(room)}/kick", {"user_id": carol}, b)
    assert st == 200, r
    check(wait_for(lambda: removed(carol, "no longer in the room"), 5, 0.1), "Carol, kicked, is removed from the SFU")
    check(connects(carol_id) == 200, "LiveKit's webhook is taken")
    check(wait_for(lambda: removed(carol, "no longer in the room", "removing SFU participant that connected"), 5, 0.1), "when her old token connects, she is removed again")

    # ---- locked
    alice_id = token(a, alice, "alicemember")
    st, r = hs.req("PUT", LOCK + q(alice), {"locked": True}, adm)
    assert st == 200, r
    check(wait_for(lambda: removed(alice, "account locked"), 5, 0.1), "Alice, locked, is removed from the call at once")
    connects(alice_id)
    check(wait_for(lambda: removed(alice, "account locked", "removing SFU participant that connected"), 5, 0.1), "and again when her token connects")
    st, r = hs.req("PUT", LOCK + q(alice), {"locked": False}, adm)
    assert st == 200, r
    before = len(hs.log_lines("removing SFU participant that connected"))
    connects(alice_id)
    time.sleep(1)
    check(len(hs.log_lines("removing SFU participant that connected")) == before, "unlocked, she may connect")

    # ---- suspended
    st, r = hs.req("PUT", SUSPEND + q(alice), {"suspended": True}, adm)
    assert st == 200, r
    check(wait_for(lambda: removed(alice, "account suspended"), 5, 0.1), "suspended, she is removed from the call at once")
    connects(alice_id)
    check(wait_for(lambda: removed(alice, "account suspended", "removing SFU participant that connected"), 5, 0.1), "and again when her token connects")


if __name__ == "__main__":
    main()
