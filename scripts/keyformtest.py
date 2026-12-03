#!/usr/bin/env python3
"""Uploaded keys have the form the spec gives them, and a sensible size.

Device keys go out to every server that shares a room with their user, in device-list updates
and answers to key queries. /keys/upload took any JSON for them as long as `algorithms` was a
list and `keys` a map, of any size: other servers could fail on the transactions that carried
them, which were then tried again for days (tracker #149, after Synapse's GHSA-fh66). One-time
keys were not limited either. On a throwaway server, alice uploads:

  * device keys whose `keys` map to an object, not a string: refused;
  * `algorithms` with a number in it: refused;
  * `signatures` with a number for a signature: refused;
  * device keys of 20 KiB: refused;
  * 201 one-time keys in one upload, or one of 5 KiB: refused;
  * a real-looking set (two keys, two algorithms, a signature, 50 one-time keys): taken, and
    a mock server that asks for alice's devices gets exactly those keys.

Needs what scripts/fedlab.py needs. Takes a few seconds.

Usage: scripts/keyformtest.py [--keep]     (--keep leaves the work directory and database)
"""
import copy, urllib.parse

from fedlab import check, run_lab

q = urllib.parse.quote
B64 = "A" * 43  # the length of a curve25519 or ed25519 key in unpadded base64


def main():
    run_lab(["remote"], run)


def run(hs, peers):
    remote = peers["remote"]
    alice, a = hs.register("alice")
    st, who = hs.req("GET", "/_matrix/client/v3/account/whoami", None, a)
    assert st == 200, who
    device = who["device_id"]
    good = {
        "user_id": alice, "device_id": device,
        "algorithms": ["m.olm.v1.curve25519-aes-sha2", "m.megolm.v1.aes-sha2"],
        "keys": {f"curve25519:{device}": B64, f"ed25519:{device}": B64},
        "signatures": {alice: {f"ed25519:{device}": "S" * 86}},
    }

    def upload(device_keys=None, one_time_keys=None):
        body = {}
        if device_keys is not None:
            body["device_keys"] = device_keys
        if one_time_keys is not None:
            body["one_time_keys"] = one_time_keys
        return hs.req("POST", "/_matrix/client/v3/keys/upload", body, a)

    def variant(change):
        dk = copy.deepcopy(good)
        change(dk)
        return dk

    def otk(i, size=0):
        return {"key": B64, "signatures": {alice: {f"ed25519:{device}": "S" * 86}}, **({"pad": "x" * size} if size else {})}

    cases = [
        ("device keys whose keys map to an object", variant(lambda d: d["keys"].__setitem__(f"curve25519:{device}", {"k": B64})), None),
        ("algorithms with a number in it", variant(lambda d: d["algorithms"].append(7)), None),
        ("signatures with a number for a signature", variant(lambda d: d["signatures"][alice].__setitem__(f"ed25519:{device}", 1)), None),
        ("device keys of 20 KiB", variant(lambda d: d.__setitem__("unsigned", {"pad": "x" * 20480})), None),
        ("201 one-time keys in one upload", None, {f"signed_curve25519:K{i}": otk(i) for i in range(201)}),
        ("a one-time key of 5 KiB", None, {"signed_curve25519:big": otk(0, 5120)}),
    ]
    for label, dk, otks in cases:
        st, r = upload(dk, otks)
        check(st == 400, f"{label}: refused ({st} {r.get('errcode')} {r.get('error', '')[:70]})")

    st, r = upload(good, {f"signed_curve25519:K{i}": otk(i) for i in range(50)})
    check(st == 200 and r.get("one_time_key_counts", {}).get("signed_curve25519") == 50,
          f"a real-looking set with 50 one-time keys is taken ({st} {r.get('one_time_key_counts')})")
    st, r = remote.fed(hs.fed, "GET", f"/_matrix/federation/v1/user/devices/{q(alice, safe='')}")
    keys = {d.get("device_id"): d.get("keys", {}) for d in r.get("devices", [])}
    check(st == 200 and keys.get(device, {}).get("keys") == good["keys"], f"and another server gets those keys ({st})")


if __name__ == "__main__":
    main()
