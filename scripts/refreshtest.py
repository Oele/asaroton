#!/usr/bin/env python3
"""A refresh whose answer is lost does not end the session.

A refresh issues replacement credentials. A client that loses the response can retry
with its original refresh token and recover the same pair. Using either replacement
credential confirms delivery and retires the previous pair.

The server used to revoke the old refresh token and the old access token at once: the second
attempt was answered M_UNKNOWN_TOKEN, which tells a client that its session is over.

A session that was refreshed is still the same device: who changes the password from it keeps
its pusher.

Who signs in again under the same device ID ends the earlier tokens of that device, as the
specification says; its keys and those of other devices stay.

Needs what scripts/fedlab.py needs. Takes a few seconds.

Usage: scripts/refreshtest.py [--keep]
"""
import json, random, socket, time

from fedlab import check, query, run_lab

AGAIN = 40  # refreshes that are cut off and tried again


def run(hs, peers):
    user, _ = hs.register("rita")
    st, r = hs.req("POST", "/_matrix/client/v3/login", {"type": "m.login.password", "identifier": {"type": "m.id.user", "user": user}, "password": "pwpwpwpw", "refresh_token": True})
    assert st == 200 and r.get("refresh_token"), r
    a0, r0 = r["access_token"], r["refresh_token"]

    def refresh(token):
        st, r = hs.req("POST", "/_matrix/client/v3/refresh", {"refresh_token": token})
        return st, r.get("access_token"), r.get("refresh_token"), r

    def works(access_token):
        st, r = hs.req("GET", "/_matrix/client/v3/account/whoami", None, access_token)
        return st == 200 and r.get("user_id") == user

    def revoked(token):
        st, _, _, r = refresh(token)
        return st == 401 and r.get("errcode") == "M_UNKNOWN_TOKEN"

    print("-- the answer to a refresh is lost, and the client asks again")
    st, a1, r1, body = refresh(r0)
    check(st == 200 and a1 and r1 and a1 != a0 and r1 != r0 and body.get("expires_in_ms", 0) > 0, f"a refresh hands out a new access token and a new refresh token ({st})")
    st, again_a, again_r, body = refresh(r0)
    check(st == 200, f"the second request with the same refresh token is answered ({st} {body.get('errcode')})")
    check((again_a, again_r) == (a1, r1), "with the same pair, so that a first answer that did arrive stays good")
    check(works(a0), "the access token from before the refresh still works, as long as the new one was not used")

    print("-- the client uses what it got")
    check(works(a1), "the new access token works")
    check(revoked(r0), "and from then on the old refresh token is revoked")
    check(not works(a0), "and the old access token with it")

    print("-- a client that goes on with the new refresh token without ever using the access token")
    st, a2, r2, _ = refresh(r1)
    st, a3, r3, _ = refresh(r2)
    check(st == 200 and len({a1, a2, a3}) == 3 and len({r1, r2, r3}) == 3, f"each refresh token gives the next pair ({st})")
    check(revoked(r1), "using a refresh token revokes the one it replaced")
    check(works(a3) and revoked(r2) and not works(a2), "and so on down the line")

    print(f"-- {AGAIN} refreshes that are cut off halfway and tried again at once")
    rnd, current, lost = random.Random(1), r3, 0
    for _ in range(AGAIN):
        data = json.dumps({"refresh_token": current}).encode()
        s = socket.create_connection(("127.0.0.1", hs.client_port))
        s.sendall(f"POST /_matrix/client/v3/refresh HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: {len(data)}\r\n\r\n".encode() + data)
        time.sleep(rnd.uniform(0, 0.004))
        s.close()
        st, access, following, _ = refresh(current)
        if st != 200 or not works(access):
            lost += 1
            break
        current = following
    check(lost == 0, "the session lives through all of them")
    devices = query("SELECT count(*) FROM devices")[0][0]
    tokens = query("SELECT (SELECT count(*) FROM refresh_tokens), (SELECT count(*) FROM access_tokens WHERE refresh_token IS NOT NULL)")[0]
    check(devices == "2" and int(tokens[0]) <= 2 and int(tokens[1]) <= 2, f"and no tokens pile up: the device has at most the pair in use and the one before it ({tokens[0]} refresh tokens, {tokens[1]} access tokens)")

    print("-- a password change from a session that was refreshed")
    api = "/_matrix/client/v3"

    def login(password="pwpwpwpw"):
        st, r = hs.req("POST", api + "/login", {"type": "m.login.password", "identifier": {"type": "m.id.user", "user": user}, "password": password, "refresh_token": True})
        assert st == 200, r
        return r["access_token"], r["refresh_token"]

    def pushers(access):
        return sorted(p["pushkey"] for p in hs.req("GET", api + "/pushers", None, access)[1]["pushers"])

    here, there = login(), login()
    for (access, _), key in ((here, "this phone"), (there, "another phone")):
        st, r = hs.req("POST", api + "/pushers/set", {"app_id": "test.push", "pushkey": key, "kind": "http", "app_display_name": "Test", "device_display_name": "Phone",
                                                      "lang": "en", "data": {"url": "http://127.0.0.1:9/_matrix/push/v1/notify"}}, access)
        assert st == 200, r
    _, access, _, _ = refresh(here[1])
    assert pushers(access) == ["another phone", "this phone"] and not works(here[0])
    path, body = api + "/account/password", {"new_password": "a new password", "logout_devices": True}
    st, r = hs.req("POST", path, body, access)
    body["auth"] = {"type": "m.login.password", "identifier": {"type": "m.id.user", "user": user}, "password": "pwpwpwpw", "session": r["session"]}
    st, r = hs.req("POST", path, body, access)
    check(st == 200 and pushers(access) == ["this phone"] and not works(there[0]), f"it keeps its own pusher, and those of the other devices go ({st}, {pushers(access)})")

    print("-- a second sign-in under the same device ID")
    whoami = lambda access: hs.req("GET", api + "/account/whoami", None, access)
    device = whoami(access)[1]["device_id"]
    keys = {"user_id": user, "device_id": device, "algorithms": ["m.olm.v1.curve25519-aes-sha2"],
            "keys": {f"curve25519:{device}": "A" * 43, f"ed25519:{device}": "B" * 43}, "signatures": {user: {f"ed25519:{device}": "C" * 86}}}
    st, r = hs.req("POST", api + "/keys/upload", {"device_keys": keys}, access)
    assert st == 200, r
    other, _ = login("a new password")
    for kind, more in (("one that is refreshed", {"refresh_token": True}), ("one that is not", {}), ("and again", {})):
        before, refresher = access, r["refresh_token"] if "refresh_token" in r else None
        whoami(before)  # so that the server has the token at hand
        st, r = hs.req("POST", api + "/login", {"type": "m.login.password", "identifier": {"type": "m.id.user", "user": user},
                                                "password": "a new password", "device_id": device, **more})
        assert st == 200 and r["device_id"] == device, r
        access = r["access_token"]
        st, old = whoami(before)
        check(st == 401 and old.get("errcode") == "M_UNKNOWN_TOKEN" and works(access),
              f"the token that the device had is over at once, the new one works: {kind} ({st})")
        check(refresher is None or revoked(refresher), "and so is its refresh token")
    left = query(f"SELECT (SELECT count(*) FROM access_tokens WHERE device_id = '{device}'), (SELECT count(*) FROM refresh_tokens WHERE device_id = '{device}')")[0]
    check(left == ["1", "0"], f"only the last token of the device is kept ({left})")
    st, r = hs.req("POST", api + "/keys/query", {"device_keys": {user: []}}, access)
    check(r["device_keys"][user].get(device, {}).get("keys") == keys["keys"] and pushers(access) == ["this phone"], "the device keeps its keys and its pusher")
    check(works(other), "and another device its session")


if __name__ == "__main__":
    run_lab(["mock"], run, federation_extra='allowed_internal_ranges = ["127.0.0.1/32"]\n')
