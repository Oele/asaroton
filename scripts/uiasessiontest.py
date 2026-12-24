#!/usr/bin/env python3
"""An interactive authentication session is for one call, and that call can be repeated.

A client that does not get the answer to the last stage sends it again. The server had forgotten
the session by then: a registration was told that its name was taken, or made a second account
when it asked for no name, and a password change was told that the password was wrong. A session
that was started for one call was also good for any other of the same user (found with Sytest).

  * a registration sent again in its session gets the same account, token and device, with and
    without a user name, also when the two arrive at the same time;
  * another password or name in that session does not get at the account, and a session that
    the server did not give out is not remembered;
  * a session started to delete one device does not delete another, nor change the password or
    deactivate the account: 403, nothing happens, and it still works for its own call;
  * a password change sent again in its session is answered 200, and changes nothing more;
  * authentication without a session, and with one the server does not know, works as before.

Needs what scripts/fedlab.py needs. Takes about ten seconds.

Usage: scripts/uiasessiontest.py [--keep]     (--keep leaves the work directory and database)
"""
from concurrent.futures import ThreadPoolExecutor

from fedlab import check, run_lab

API = "/_matrix/client/v3"
PASSWORD = "pwpwpwpw"


def scenario(hs, peers):
    def begin(method, path, body, token=None):
        st, r = hs.req(method, API + path, body, token)
        assert st == 401 and r.get("session"), (st, r)
        return r["session"]

    def register(body, session):
        return hs.req("POST", API + "/register", {**body, "auth": {"type": "m.login.dummy", "session": session}})

    def login(name, password, device=None):
        body = {"type": "m.login.password", "identifier": {"type": "m.id.user", "user": name}, "password": password}
        return hs.req("POST", API + "/login", {**body, **({"device_id": device} if device else {})})

    def devices(token):
        st, r = hs.req("GET", API + "/devices", None, token)
        return sorted(d["device_id"] for d in r["devices"]) if st == 200 else st

    def same(one, two):
        return one[0] == two[0] == 200 and all(one[1].get(k) == two[1].get(k) for k in ("user_id", "access_token", "device_id"))

    print("-- a registration that is sent again")
    for what, body in (("with a name", {"username": "ann", "password": PASSWORD}), ("without a name", {"password": PASSWORD})):
        session = begin("POST", "/register", body)
        first = register(body, session)
        again = register(body, session)
        check(same(first, again), f"{what}: the same account, token and device ({first[0]}, {again[0]} {again[1].get('errcode', '')})")
        check(devices(first[1]["access_token"]) == [first[1]["device_id"]], f"{what}: one device")
    session = begin("POST", "/register", {"password": PASSWORD})
    with ThreadPoolExecutor(4) as pool:
        four = list(pool.map(lambda _: register({"password": PASSWORD}, session), range(4)))
    check(all(same(four[0], other) for other in four), f"four at the same time: one account ({len({r.get('user_id') for _, r in four})})")

    one, two = (register({"password": PASSWORD}, "made-up") for _ in range(2))
    check(one[0] == two[0] == 200 and one[1]["user_id"] != two[1]["user_id"], "in a session that a client made up: two accounts")

    print("-- another request in the session of a registration")
    body = {"username": "ben", "password": PASSWORD}
    session = begin("POST", "/register", body)
    st, ben = register(body, session)
    assert st == 200, ben
    st, r = register({**body, "password": "something else"}, session)
    check(st == 400 and r.get("errcode") == "M_USER_IN_USE", f"another password: the name is taken ({st} {r.get('errcode')})")
    st, r = register({"password": "something else"}, session)
    check(r.get("user_id") != ben["user_id"] and r.get("access_token") != ben["access_token"], f"no name: not this account ({st})")
    st, r = register({**body, "device_id": "OTHER"}, session)
    check(st == 400, f"another device: no token for it ({st})")

    print("-- a session is for the call it was started for")
    _, cat = hs.register("cat")
    for device in ("ONE", "TWO", "THREE"):
        assert login("cat", PASSWORD, device)[0] == 200
    own = [d for d in devices(cat) if d not in ("ONE", "TWO", "THREE")]
    password = {"type": "m.login.password", "identifier": {"type": "m.id.user", "user": "cat"}, "password": PASSWORD}
    session = begin("DELETE", "/devices/ONE", {}, cat)
    auth = {"auth": {**password, "session": session}}
    for what, method, path, extra in (
            ("another device", "DELETE", "/devices/TWO", {}),
            ("a list of devices", "POST", "/delete_devices", {"devices": ["TWO"]}),
            ("the password", "POST", "/account/password", {"new_password": "newnewnew"}),
            ("the account", "POST", "/account/deactivate", {})):
        st, r = hs.req(method, API + path, {**extra, **auth}, cat)
        check(st == 403 and r.get("errcode") == "M_FORBIDDEN", f"started for one device, used on {what}: refused ({st} {r.get('errcode')})")
    check(devices(cat) == sorted(["ONE", "TWO", "THREE", *own]), "and every device is still there")
    check(login("cat", PASSWORD, "THREE")[0] == 200, "with the same password")
    st, r = hs.req("DELETE", API + "/devices/ONE", auth, cat)
    check(st == 200 and "ONE" not in devices(cat), f"the call it was started for still completes ({st})")
    check(hs.req("DELETE", API + "/devices/ONE", auth, cat)[0] == 200, "and can be repeated")
    st, _ = hs.req("DELETE", API + "/devices/TWO", {"auth": password}, cat)
    check(st == 200 and "TWO" not in devices(cat), f"a password without a session works ({st})")
    st, _ = hs.req("DELETE", API + "/devices/THREE", {"auth": {**password, "session": "unknown"}}, cat)
    check(st == 200 and devices(cat) == own, f"and so does one in a session that is no longer known ({st})")

    print("-- a password change that is sent again")
    change = {"new_password": "newnewnew", "logout_devices": False}
    session = begin("POST", "/account/password", change, cat)
    auth = {"auth": {**password, "session": session}}
    st, _ = hs.req("POST", API + "/account/password", {**change, **auth}, cat)
    assert st == 200
    st, r = hs.req("POST", API + "/account/password", {**change, **auth}, cat)
    check(st == 200, f"it was done, and that is the answer ({st} {r.get('errcode', '')})")
    st, r = hs.req("POST", API + "/account/password", {**change, "new_password": "thirdthird", **auth}, cat)
    check(st == 401, f"another new password in that session needs the current one ({st})")
    _, dan = hs.register("dan")
    st, r = hs.req("POST", API + "/account/password", {**change, **auth}, dan)
    check(st in (401, 403), f"and it says nothing to someone else ({st})")
    check(login("cat", "newnewnew")[0] == 200 and login("cat", PASSWORD)[0] == 403 and login("cat", "thirdthird")[0] == 403,
          "the new password is the one that was asked for")


if __name__ == "__main__":
    run_lab([], scenario)
