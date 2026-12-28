#!/usr/bin/env python3
"""What a user may register as pushers has bounds, and so has what they take at delivery.

  * A pusher whose URL is not that of a push gateway, or with an app ID, a pushkey or data that is
    too long, is refused with 400. One at the limits is taken, and so is a UnifiedPush gateway.
  * A user can have fifty pushers; for one more, another has to be removed first. Setting one of
    the fifty again is no new one.
  * A pusher that was stored before there were bounds goes on working, and can be set again as it
    is, which apps do at every start.
  * Of the requests to one user's gateways four are under way at once: ten slow gateways of Bob
    get theirs in turn, and Carol's notification does not wait for them.

Needs what scripts/fedlab.py needs. Takes about ten seconds.

Usage: scripts/pusherlimittest.py [--keep]
"""
import json
import threading
from urllib.parse import quote

from fedlab import base, changed, check, run_lab
from ownsendreadtest import request
from pushlagtest import gateway

API = "/_matrix/client/v3"
PATH = "/_matrix/push/v1/notify"
MOST = 50
AT_ONCE = 4


def run(hs, peers):
    _, a = hs.register("alice")
    bob, b = hs.register("bob")
    carol, c = hs.register("carol")
    room = request(hs, "POST", API + "/createRoom", {"preset": "private_chat", "invite": [bob, carol]}, a)["room_id"]
    for token in (b, c):
        request(hs, "POST", f"{API}/join/{quote(room, safe='')}", {}, token)

    def pusher(token, key, url, app="test.limits", **data):
        return hs.req("POST", API + "/pushers/set", {
            "app_id": app, "pushkey": key, "kind": "http", "app_display_name": "Test",
            "device_display_name": "Phone", "lang": "en", "data": {"url": url, **data},
        }, token)

    def remove(token, key):
        request(hs, "POST", API + "/pushers/set", {"app_id": "test.limits", "pushkey": key, "kind": None}, token)

    def pushers(token):
        return {p["pushkey"]: p for p in request(hs, "GET", API + "/pushers", token=token)["pushers"]}

    def send(txn):
        path = f"{API}/rooms/{quote(room, safe='')}/send/m.room.message/{txn}"
        return request(hs, "PUT", path, {"msgtype": "m.text", "body": txn}, a)["event_id"]

    print("-- what is no pusher")
    far = "https://push.invalid" + PATH
    for what, arguments in {
        "without a URL": ("key", None),
        "with another path": ("key", "https://push.invalid/hook"),
        "with the path in the query only": ("key", "https://push.invalid/hook?" + PATH),
        "that is not for HTTP": ("key", "ftp://push.invalid" + PATH),
        "with a pushkey of 513 bytes": ("k" * 513, far),
        "with an app ID of 65 characters": ("key", far, "a" * 65),
    }.items():
        st, r = pusher(b, *arguments)
        check(st == 400, f"a pusher {what} is refused ({st} {r})")
    st, r = pusher(b, "key", far, more="x" * 9000)
    check(st == 400, f"one with 9,000 bytes of data is refused ({st} {r})")
    check(pushers(b) == {}, "none of them was stored")
    st, r = pusher(b, "k" * 512, far, "a" * 64, format="event_id_only")
    check(st == 200, f"one at the limits is taken ({st} {r})")
    st, r = pusher(b, "https://up.invalid/a-token", "https://up.invalid:8443" + PATH)
    check(st == 200, f"and so is that of a UnifiedPush gateway ({st} {r})")

    print("-- how many")
    answers = [pusher(b, f"key{n}", far)[0] for n in range(MOST - 2)]
    check(set(answers) == {200}, f"there is room for {MOST} pushers")
    st, r = pusher(b, "one more", far)
    check(st == 400 and "50" in r.get("error", ""), f"one more is refused ({st} {r})")
    st, r = pusher(b, "key3", far, format="event_id_only")
    check(st == 200 and pushers(b)["key3"]["data"].get("format") == "event_id_only", f"one of them can be changed ({st} {r})")
    remove(b, "key4")
    st, r = pusher(b, "one more", far)
    check(st == 200 and len(pushers(b)) == MOST, f"after one was removed there is room again ({st} {r})")
    for key in pushers(b):
        if key != "k" * 512:
            remove(b, key)
    request(hs, "POST", API + "/pushers/set", {"app_id": "a" * 64, "pushkey": "k" * 512, "kind": None}, b)
    check(pushers(b) == {}, "and all can be removed")

    print("-- a pusher of another kind from before")
    assert pusher(b, "mail", far)[0] == 200
    assert changed(f"UPDATE {base('pushers')} SET kind = 'email', data = '{{}}' WHERE pushkey = 'mail'") == 1
    st, r = pusher(b, "other", far)
    check(st == 200 and set(pushers(b)) == {"mail", "other"}, f"stays, and does not hinder another ({st} {r})")
    remove(b, "mail")
    remove(b, "other")
    check(pushers(b) == {}, "and can be removed")

    lock = threading.Condition()
    carols, bobs, most = [], [], 0
    under_way = 0
    let_go = threading.Event()

    def at_carol(notice):
        with lock:
            carols.append(notice.get("event_id"))
            lock.notify_all()
        return 200

    def at_bob(notice):
        nonlocal under_way, most
        with lock:
            under_way += 1
            most = max(most, under_way)
            lock.notify_all()
        let_go.wait(10)
        with lock:
            under_way -= 1
            bobs.append(notice["devices"][0]["pushkey"])
            lock.notify_all()
        return 200

    with gateway(at_carol) as fast, gateway(at_bob) as slow:
        print("-- a pusher from before")
        st, r = pusher(c, "old", f"http://127.0.0.1:{fast}{PATH}")
        assert st == 200, r
        old = f"http://127.0.0.1:{fast}/hook"
        data = json.dumps({"url": old, "more": "x" * 9000})
        assert changed(f"UPDATE {base('pushers')} SET data = '{data}' WHERE pushkey = 'old'") == 1
        first = send("first")
        with lock:
            lock.wait_for(lambda: carols, 10)
        check(carols == [first], f"gets its notifications ({carols})")
        st, r = pusher(c, "old", old, more="x" * 9000)
        check(st == 200, f"and can be set again as it is ({st} {r})")
        st, r = pusher(c, "old", old, more="x" * 9001)
        check(st == 400, f"but not made larger ({st} {r})")

        print("-- slow gateways")
        keys = [f"slow{n}" for n in range(10)]
        for key in keys:
            st, r = pusher(b, key, f"http://127.0.0.1:{slow}{PATH}")
            assert st == 200, r
        second = send("second")
        with lock:
            lock.wait_for(lambda: len(carols) == 2 and under_way >= AT_ONCE, 10)
            lock.wait_for(lambda: under_way > AT_ONCE, 1)
            check(carols == [first, second], "Carol's notification does not wait for Bob's gateways")
            check(most == AT_ONCE, f"of which {most} are asked at once")
        let_go.set()
        with lock:
            lock.wait_for(lambda: len(bobs) == len(keys), 10)
            check(sorted(bobs) == keys and most == AT_ONCE, f"and each gets its notification ({len(bobs)}, at most {most} at once)")


if __name__ == "__main__":
    run_lab([], run, federation_extra='disabled = true\nallowed_internal_ranges = ["127.0.0.0/8"]\n')
