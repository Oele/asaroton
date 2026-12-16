#!/usr/bin/env python3
"""To-device messages all arrive, however many are waiting.

A device that was away comes back to a pile of to-device messages: room keys, key requests,
verification steps. An answer carries a page of them, and the position the client gets back
must not run ahead of what it was sent, because the next sync deletes everything before its
position.

Alice sends Bob's two devices 250 messages each while they are away. One device then reads
them over classic sync, the other over sliding sync with a smaller page size. Each retries
the first page before acknowledging it, then advances through the queue in order. Even the
original position must return nothing after the last page is acknowledged.

Needs what scripts/fedlab.py needs. Takes a few seconds.

Usage: scripts/todevicetest.py [--keep]
"""
import urllib.parse, uuid

from fedlab import check, run_lab

WAITING = 250
CLASSIC_LIMIT = 100
SLIDING_LIMIT = 64
SLIDING = "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync"


def run(hs, peers):
    def request(method, path, body, token=None):
        status, reply = hs.req(method, path, body, token)
        if status != 200:
            raise AssertionError(f"{method} {path}: HTTP {status}")
        return reply

    alice, a = hs.register("alice")
    bob, classic_device = hs.register("bob")
    login = {"type": "m.login.password", "identifier": {"type": "m.id.user", "user": bob}, "password": "pwpwpwpw"}
    sliding_device = request("POST", "/_matrix/client/v3/login", login)["access_token"]

    def classic(since):
        query = {"timeout": 0}
        if since is not None:
            query["since"] = since
        reply = request("GET", "/_matrix/client/v3/sync?" + urllib.parse.urlencode(query), None, classic_device)
        return reply.get("next_batch"), reply.get("to_device", {}).get("events")

    pos = None

    def sliding(since):
        nonlocal pos
        query = {"timeout": 0}
        extension = {"enabled": True, "limit": SLIDING_LIMIT}
        if since is not None:
            query["pos"] = pos
            extension["since"] = since
        body = {"conn_id": "td", "lists": {}, "extensions": {"to_device": extension}}
        reply = request("POST", SLIDING + "?" + urllib.parse.urlencode(query), body, sliding_device)
        pos = reply.get("pos")
        if not isinstance(pos, str) or not pos:
            raise AssertionError("sliding sync returned no connection position")
        page = reply.get("extensions", {}).get("to_device", {})
        return page.get("next_batch"), page.get("events")

    def read(sync, since, expected, description):
        token, events = sync(since)
        if not isinstance(token, str) or not token:
            raise AssertionError(f"{sync.__name__} sync returned no next_batch for {description}")
        label = f"{sync.__name__} sync {description}"
        if not isinstance(events, list):
            raise AssertionError(f"{label}: missing events list")
        for event, n in zip(events, expected):
            if (event.get("type") != "m.test.marker" or event.get("sender") != alice
                    or event.get("content") != {"n": n} or type(event["content"]["n"]) is not int):
                raise AssertionError(f"{label}: expected marker {n} from Alice")
        check(len(events) == len(expected), f"{label} ({len(events)} of {len(expected)} messages)")
        return token

    classic_start = read(classic, None, [], "starts empty")
    sliding_start = read(sliding, None, [], "starts empty")
    for n in range(WAITING):
        request("PUT", f"/_matrix/client/v3/sendToDevice/m.test.marker/{uuid.uuid4().hex}",
                {"messages": {bob: {"*": {"n": n}}}}, a)

    def drain(sync, start, limit):
        since = start
        seen = {start}
        for offset in range(0, WAITING, limit):
            expected = range(offset, min(offset + limit, WAITING))
            token = read(sync, since, expected, f"delivers markers {expected.start} to {expected.stop - 1}")
            if token in seen:
                raise AssertionError(f"{sync.__name__} sync repeated a next_batch at marker {offset}")
            if offset == 0:
                # A client that lost the answer still has the old device position.
                retry = read(sync, start, expected, "repeats the unacknowledged first page")
                if retry == start:
                    raise AssertionError(f"{sync.__name__} sync did not advance on retry")
                seen.add(token)
                token = retry
            seen.add(token)
            since = token
        read(sync, since, [], "acknowledges the last page and drains the queue")
        read(sync, start, [], "does not replay acknowledged messages from the original position")

    drain(classic, classic_start, CLASSIC_LIMIT)
    drain(sliding, sliding_start, SLIDING_LIMIT)


if __name__ == "__main__":
    run_lab(["mock"], run)
