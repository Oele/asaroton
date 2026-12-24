#!/usr/bin/env python3
"""Cross-signing keys are taken only with the master key's signature.

The self-signing and the user-signing key must be signed by the master key: the one in the same
request, or else the stored one. The server took them without a master key and with any signature
or none (found with Sytest), and other clients then showed the account as broken.

  * without a master key anywhere: 400 M_MISSING_PARAM;
  * without its signature, with one by another key, over other contents or under another name:
    400 M_INVALID_SIGNATURE, and nothing of the request is stored, not even a good master key;
  * a signature by a device next to the master key's does no harm;
  * a key that is not named after itself, or is not for that use: 400;
  * a key with the name of one of the user's devices: 403;
  * the usual uploads work: all three at once, the same again without a password, one of them
    later under the stored master key, and a whole new set with the password.

Needs what scripts/fedlab.py needs. Takes about ten seconds.

Usage: scripts/crosssigninguploadtest.py [--keep]     (--keep leaves the work directory and database)
"""
from nacl.signing import SigningKey

from devicelisttest import cross_signing_key, signed
from fedlab import check, run_lab

API = "/_matrix/client/v3"
MASTER, SELF, USER = "master_key", "self_signing_key", "user_signing_key"


def scenario(hs, peers):
    def upload(token, body):
        st, r = hs.req("POST", API + "/keys/device_signing/upload", body, token)
        return st, r.get("errcode")

    def stored(user, token):
        st, r = hs.req("POST", API + "/keys/query", {"device_keys": {user: []}}, token)
        assert st == 200, r
        return {name: next(iter(r[name + "s"][user]["keys"].values())) for name in (MASTER, SELF, USER) if user in r.get(name + "s", {})}

    def public(key):
        return next(iter(key["keys"].values()))

    def key_set(user):
        secret = SigningKey.generate()
        master, master_id = cross_signing_key(user, "master", secret)
        make = lambda usage: signed(cross_signing_key(user, usage, SigningKey.generate())[0], user, master_id, secret)
        return secret, master_id, {MASTER: master, SELF: make("self_signing"), USER: make("user_signing")}

    print("-- no master key")
    ann, a = hs.register("ann")
    secret, master_id, keys = key_set(ann)
    for name in (SELF, USER):
        check(upload(a, {name: keys[name]}) == (400, "M_MISSING_PARAM"), f"a {name} without a master key is refused")

    print("-- signatures that are not right")
    other = SigningKey.generate()
    bare = {k: v for k, v in keys[SELF].items() if k != "signatures"}
    changed = {**keys[SELF], "extra": 1}
    wrong = {
        "none": bare,
        "an empty set": {**bare, "signatures": {}},
        "one by another key under the master key's name": signed(bare, ann, master_id, other),
        "one by another key under its own name": signed(bare, ann, cross_signing_key(ann, "master", other)[1], other),
        "one over other contents": changed,
        "one under another user": signed(bare, f"@bob:{hs.name}", master_id, secret),
        "one that is no signature": {**bare, "signatures": {ann: {master_id: "?"}}},
    }
    for what, key in wrong.items():
        got = upload(a, {MASTER: keys[MASTER], SELF: key, USER: keys[USER]})
        check(got == (400, "M_INVALID_SIGNATURE"), f"{what}: refused {got}")
    check(stored(ann, a) == {}, "and nothing of those requests was stored")

    print("-- keys of the wrong form")
    pub = public(keys[MASTER])
    for what, key in (
            ("named after another key", {**keys[MASTER], "keys": {"ed25519:" + public(keys[SELF]): pub}}),
            ("two keys", {**keys[MASTER], "keys": {**keys[MASTER]["keys"], **keys[SELF]["keys"]}}),
            ("no key", {**keys[MASTER], "keys": {}}),
            ("meant for something else", {**keys[MASTER], "usage": ["self_signing"]}),
            ("of another user", {**keys[MASTER], "user_id": f"@bob:{hs.name}"})):
        got = upload(a, {MASTER: key})
        check(got[0] == 400, f"{what}: refused {got}")
    st, r = hs.req("POST", API + "/login", {"type": "m.login.password", "identifier": {"type": "m.id.user", "user": "ann"},
                                            "password": "pwpwpwpw", "device_id": pub})
    assert st == 200, r
    check(upload(a, keys) == (403, "M_FORBIDDEN"), "a key with the name of one of the user's devices: refused")
    st, _ = hs.req("POST", API + "/logout", {}, r["access_token"])
    assert st == 200

    print("-- what clients do")
    device = SigningKey.generate()
    keys[SELF] = signed(keys[SELF], ann, "ed25519:DEVICE", device)
    all_three = {name: public(key) for name, key in keys.items()}
    check(upload(a, keys) == (200, None) and stored(ann, a) == all_three, "all three at once, with a device's signature on one")
    check(upload(a, keys) == (200, None), "the same again needs no password")
    ben, b = hs.register("ben")
    _, _, keys_b = key_set(ben)
    check(upload(b, {MASTER: keys_b[MASTER]}) == (200, None), "the master key first")
    st, r = hs.req("POST", API + "/keys/device_signing/upload", {SELF: keys_b[SELF]}, b)
    assert st == 401, r
    auth = {"type": "m.login.password", "identifier": {"type": "m.id.user", "user": "ben"}, "password": "pwpwpwpw"}
    check(upload(b, {SELF: keys[SELF] | {"user_id": ben}, "auth": auth}) == (400, "M_INVALID_SIGNATURE"), "then a key that it did not sign: refused")
    check(upload(b, {SELF: keys_b[SELF], USER: keys_b[USER], "auth": auth}) == (200, None), "then the keys that it signed")
    _, _, new = key_set(ben)
    check(upload(b, {**new, "auth": auth}) == (200, None) and stored(ben, b) == {n: public(k) for n, k in new.items()}, "and a new set in its place")


if __name__ == "__main__":
    run_lab([], scenario)
