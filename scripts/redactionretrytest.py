#!/usr/bin/env python3
"""A redaction retry belongs to the original request path across restarts.

The target is in the body for /send/m.room.redaction and in the path for
/redact. Alice uses the same transaction ID on all three redaction paths.

Usage: scripts/redactionretrytest.py [--keep] (requires scripts/fedlab.py)
"""
from urllib.parse import quote

from fedlab import check, run_lab

API = "/_matrix/client/v3"


def run(hs, peers):
    _, token = hs.register("alice")

    def request(method, path, body=None):
        status, response = hs.req(method, API + path, body, token)
        if status != 200:
            raise AssertionError(f"{method} {path} returned {status} ({response.get('errcode')})")
        return response

    room_id = request("POST", "/createRoom", {})["room_id"]
    room = "/rooms/" + quote(room_id, safe="")

    def put(path, content):
        return request("PUT", room + path, content)["event_id"]

    def event(event_id):
        return request("GET", room + "/event/" + quote(event_id, safe=""))

    first, second = [put("/send/m.room.message/" + name, {"msgtype": "m.text", "body": name})
                     for name in ("first", "second")]
    send = "/send/m.room.redaction/shared"
    original = put(send, {"redacts": first})
    hs.stop()
    hs.start()

    check(put(send, {"redacts": second}) == original, "a changed body returns the original redaction ID")
    check(event(first)["content"] == {}, "the first message was redacted")
    check(event(second)["content"].get("body") == "second", "the retry left the second message intact")

    def direct(target):
        return put("/redact/" + quote(target, safe="") + "/shared", {"reason": "direct"})

    one, two = direct(first), direct(second)
    check(one != original, "/redact and /send are independent for the same target")
    check(two not in (original, one), "a different /redact target has its own transaction")
    check((direct(first), direct(second)) == (one, two), "each /redact retry returns its original ID")
    check(event(second)["content"] == {}, "the direct redaction removed the second message")

    page = request("GET", room + "/messages?dir=b&limit=20")
    redactions = [e for e in page["chunk"] if e["type"] == "m.room.redaction"]
    check(sorted(e["event_id"] for e in redactions) == sorted([original, one, two]),
          "the timeline has exactly the three redactions")
    check(all(e.get("unsigned", {}).get("transaction_id") == "shared" for e in redactions),
          "each redaction echoes the sending device's transaction ID")

    request("POST", room + "/leave", {})
    status, reply = hs.req("PUT", API + room + send, {"redacts": first}, token)
    check(status == 200 and reply.get("event_id") == original,
          f"the completed /send still returns its ID after leaving the room (HTTP {status})")

    # What else the app says with it stays in the redaction, as in any event: in a version that has
    # the target in the content, and in one that has it beside that. A client sees it in both.
    for version in ("10", "11"):
        room = "/rooms/" + quote(request("POST", "/createRoom", {"room_version": version})["room_id"], safe="")
        keep = put("/send/m.room.message/keep", {"msgtype": "m.text", "body": "keep"})
        extra = {"org.example.about": {"event": keep, "list": [1, "two"]}}
        for path in ("/redact/{}/more", "/send/m.room.redaction/more"):
            target = put("/send/m.room.message/" + path[1:5], {"msgtype": "m.text", "body": "gone"})
            other = keep if "{}" in path else target
            by = put(path.format(quote(target, safe="")), {"reason": "why", "redacts": other, **extra})
            told = event(target)["unsigned"]["redacted_because"]
            check(told["event_id"] == by and told["redacts"] == target and told["content"] == event(by)["content"]
                  == {"reason": "why", "redacts": target, **extra}, f"version {version}, {path[1:5]}: {told['content']}")
        check(event(keep)["content"].get("body") == "keep", "the target is that of the path, whatever the body says")
        for n, body in enumerate((None, {}, {"reason": None})):
            target = put(f"/send/m.room.message/bare{n}", {"msgtype": "m.text", "body": "gone"})
            by = put(f"/redact/{quote(target, safe='')}/none", body)
            check(event(by)["content"] == {"redacts": target}, f"a body of {body} adds nothing")
        status, reply = hs.req("PUT", f"{API}{room}/redact/{quote(keep, safe='')}/float", {"org.example.x": 1.5}, token)
        check((status, reply.get("errcode")) == (400, "M_BAD_JSON") and event(keep)["content"], f"what no event can hold is refused: {status} {reply}")


if __name__ == "__main__":
    run_lab([], run)
