#!/usr/bin/env python3
"""The federation sender, end to end, against mock destination servers.

Starts a throwaway Asaroton with its own database and plain-HTTP federation to a set of mock
servers, and checks what those servers receive:

  * a retry carries the same transaction ID and the same contents, also when more was queued
    in the meantime and also across a restart;
  * rate limits, lost answers, 401, 404 and 5xx keep the batch, and so do a 400 and a 403 that
    are no Matrix errors, as of a proxy in front of the server; a 403 of the server discards it;
  * a batch that the server refuses with a 400 is split until the item at fault is alone, and only
    that one is discarded. A server that refuses everything gets a few requests more, once;
  * a destination's Retry-After is honoured, repeated failures double the delay across a
    restart, and acceptance (including `{}`) clears the queue and the saved failure;
  * a batch the destination calls too large is split. If one item is still too large,
    only that item is discarded and the next one is delivered after the requested delay;
  * transactions with only EDUs are coalesced, spaced and held under the ceiling, while
    events and to-device messages go out at once;
  * passing the ceiling is logged as an error;
  * only news about a failing destination is a warning (the first failure, the backoff reaching
    its maximum, another error, a batch at fault); repeats, including the same refusal to
    federate (403) again, are debug, answering again is info, and a restart does not make the
    same failure news again.

Needs what scripts/fedlab.py needs. Takes about a minute.

Usage: scripts/fedsendertest.py [--keep]     (--keep leaves the work directory and database)
"""
import json, re, time, urllib.parse, uuid
from concurrent.futures import ThreadPoolExecutor

from fedlab import check, query, run_lab, wait_for


def markers(req):
    """The test markers in a received transaction's to-device EDUs."""
    out = []
    for edu in req["body"].get("edus", []):
        if edu.get("edu_type") == "m.direct_to_device":
            for devices in edu["content"]["messages"].values():
                out += [c.get("marker") for c in devices.values()]
    return out


def event_arrivals(reqs):
    return [(pdu.get("content", {}).get("body"), req["t"])
            for req in reqs for pdu in req["body"].get("pdus", [])]


def device_arrivals(reqs):
    return [(marker, req["t"]) for req in reqs for marker in markers(req)]


def delivered_on_time(sent, arrivals, limit):
    """Each distinct test message must arrive once, within its own time limit."""
    return (len(arrivals) == len(sent) and {marker for marker, _ in arrivals} == sent.keys()
            and all(0 <= arrived - sent[marker] < limit for marker, arrived in arrivals))


def check_delivery(sent, arrivals, limit, what):
    timings = [f"{marker} {arrived - sent[marker]:.3f} s" if marker in sent else f"unexpected {marker!r}"
               for marker, arrived in arrivals]
    check(delivered_on_time(sent, arrivals, limit), f"{what} ({', '.join(timings) or 'nothing arrived'})")


def edu_only(req):
    return not req["body"].get("pdus") and bool(req["body"].get("edus"))


def typing_states(reqs):
    return [e["content"]["typing"] for r in reqs for e in r["body"].get("edus", []) if e.get("edu_type") == "m.typing"]


def typing_by_user(reqs):
    """The last typing state the destination heard per user."""
    last = {}
    for r in reqs:
        for e in r["body"].get("edus", []):
            if e.get("edu_type") == "m.typing":
                last[e["content"]["user_id"]] = e["content"]["typing"]
    return last


def typing_storm(hs, token, room_id, user_id, seconds, every):
    """Record when each typing change succeeds, ending on 'not typing'."""
    changes = []
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        hs.typing(token, room_id, user_id, len(changes) % 2 == 0)
        changes.append(time.monotonic())
        time.sleep(every)
    if len(changes) % 2:
        hs.typing(token, room_id, user_id, False)
        changes.append(time.monotonic())
    return changes


def send_during_typing(hs, token, room_id, alice, remote_user):
    """Time both sends and verify the typing client kept making progress."""
    with ThreadPoolExecutor(1) as pool:
        storm = pool.submit(typing_storm, hs, token, room_id, alice, 3.0, 0.1)
        time.sleep(1.45)
        before_event = time.monotonic()
        # Use the mock's wall clock for both sends. Delivery can precede the client response.
        sent_event = time.time()
        hs.message(token, room_id, "prompt")
        after_event = time.monotonic()
        time.sleep(0.6)
        before_device = time.monotonic()
        sent_device = time.time()
        st, reply = hs.req("PUT", f"/_matrix/client/v3/sendToDevice/m.test.marker/{uuid.uuid4().hex}",
                           {"messages": {remote_user: {"*": {"marker": "prompt"}}}}, token)
        after_device = time.monotonic()
        assert st == 200, (st, reply)
        changes = storm.result()
    assert changes and changes[0] < before_event, "no typing change before the event"
    assert any(after_event < t < before_device for t in changes), "no typing change between sends"
    assert changes[-1] > after_device, "no typing change after the to-device message"
    return sent_event, sent_device


def same_transaction(reqs, what):
    check(len({r["txn"] for r in reqs}) == 1, f"{what}: every attempt carries the same transaction ID")
    check(len({r["raw"] for r in reqs}) == 1, f"{what}: every attempt carries the same body")


def pending_rows(peer, seconds=5):
    rows = query(f"""SELECT o.id, o.edu_json, d.retry_last_ts + d.retry_interval_ms
                     FROM federation_outbox o JOIN federation_destinations d USING (destination)
                     WHERE o.destination = '{peer.name}' AND d.retry_interval_ms = {seconds * 1000}
                     ORDER BY o.id""")
    return [(row_id, json.loads(edu), int(deadline) / 1000) for row_id, edu, deadline in rows]


def first_failure(hs, peer):
    # The mock records the request before replying. The warning follows the saved failure.
    warning = f"transaction failed destination={peer.name}"
    assert wait_for(lambda: hs.log_lines(warning), 8), warning
    rows = pending_rows(peer)
    assert len(rows) == 1 and peer.count() == 1, (peer.label, rows, peer.count())
    return rows[0]


def wait_for_delivery(peer, attempts, timeout=25):
    def delivered():
        if peer.count() < attempts:
            return False
        received_ms = int(peer.requests()[attempts - 1]["t"] * 1000)
        return query(f"""
            SELECT last_successful_ts FROM federation_destinations
            WHERE destination = '{peer.name}' AND last_successful_ts >= {received_ms}
            AND failure_ts IS NULL AND retry_last_ts IS NULL AND retry_interval_ms = 0 AND last_failure IS NULL
            AND NOT EXISTS (SELECT 1 FROM federation_outbox WHERE destination = '{peer.name}')""")

    check(bool(wait_for(delivered, timeout, 0.2)), f"{peer.label}: the receipt clears the backoff and the queue")
    return peer.requests()


def check_restart_retries(peer, first):
    # The mock sees the second request before the sender saves its failure.
    # Capture the doubled interval before the next receipt clears it.
    rows = []

    def saved():
        nonlocal rows
        if peer.count() < 2:
            return False
        rows = pending_rows(peer, 10)
        return bool(rows) or peer.count() > 2

    assert wait_for(saved, 15, 0.1) and len(rows) == 1, ("missing 10 s backoff", peer.count(), rows)
    check(rows[0][:2] == first[:2], "restart: the second failure keeps the original row and message")
    _, original, retry_at = first
    second_at = rows[0][2]
    r = wait_for_delivery(peer, 3)
    check(len(r) == 3 and len({x["txn"] for x in r}) == 1,
          f"restart: both retries keep the transaction ID ({len(r)} requests)")
    # The database stores milliseconds. A stale start time could shorten either interval.
    if len(r) == 3:
        for i, seconds, deadline in ((0, 5, retry_at), (1, 10, second_at)):
            received, retried = r[i]["t"], r[i + 1]["t"]
            check(round(deadline * 1000) >= int(received * 1000) + seconds * 1000 and retried >= deadline,
                  f"restart: retry {i + 1} respects the saved {seconds} s delay "
                  f"(due after {deadline - received:.3f} s, received after {retried - received:.3f} s)")
    # A rebuilt transaction can have a new origin_server_ts. Its EDUs must be unchanged.
    check(len(r) == 3 and markers(r[0]) == ["restart-1"]
          and all(req["body"]["edus"] == [original] for req in r),
          "restart: each attempt carries the complete original to-device message")
    same_transaction(r[1:], "restart: attempts after startup")


def queue_pair(hs, token, peer, *, reject_first):
    # A refused warm-up leaves an empty queue with enough backoff to enqueue a pair.
    peer.script += [(403, {"errcode": "M_FORBIDDEN"}, {"Retry-After": "3"}),
                    (413, b"too large", None, "text/plain")]
    if reject_first:
        peer.script.append((413, b"still too large", {"Retry-After": "7"}, "text/plain"))
    hs.to_device(token, peer, f"{peer.label}-1")

    def discarded():
        return peer.count() == 1 and query(f"""
            SELECT retry_last_ts FROM federation_destinations
            WHERE destination = '{peer.name}' AND retry_interval_ms = 3000
            AND NOT EXISTS (SELECT 1 FROM federation_outbox WHERE destination = '{peer.name}')""")

    assert wait_for(discarded, 5, 0.1), peer.label
    for i in (2, 3):
        hs.to_device(token, peer, f"{peer.label}-{i}")
    pair = pending_rows(peer, 3)
    assert len(pair) == 2 and time.time() < pair[0][2] and peer.count() == 1, (peer.label, pair)
    return pair


def check_split(hs, peer, pair, *, reject_first):
    if reject_first:
        # A saved failure alone can precede deletion. Wait for the surviving row.
        remaining = None

        def discarded():
            nonlocal remaining
            if peer.count() != 3:
                return False
            rows = pending_rows(peer, 7)
            if len(rows) != 1:
                return False
            [remaining] = rows
            return True

        assert wait_for(discarded, 8, 0.1), "413: expected one row during the saved 7 s backoff"
        check(remaining[:2] == pair[1][:2], "413: only the second row survives the single-item refusal")

    r = wait_for_delivery(peer, 4)
    if len(r) != 4:
        check(False, f"{peer.label}: expected four requests, got {len(r)}")
        return
    first, second = [row[1] for row in pair]
    check(markers(r[0]) == [f"{peer.label}-1"] and markers(r[1]) == [f"{peer.label}-2", f"{peer.label}-3"]
          and [req["body"]["edus"] for req in r[1:]] == [[first, second], [first], [second]],
          f"{peer.label}: the pair and both parts carry their exact queued messages")
    check(len({req["txn"] for req in r}) == 4, f"{peer.label}: each batch has its own transaction ID")
    check(r[1]["t"] >= pair[0][2], f"{peer.label}: the pair respects the initial retry deadline")
    failures = hs.log_lines(f"transaction failed destination={peer.name}")
    if reject_first:
        check(len(failures) == 2 and "answered 413 " in failures[1] and 'action="discard"' in failures[1]
              and f"txn_id={r[2]['txn']}" in failures[1], "413: the sender discards the oversized item")
        check(r[3]["t"] >= remaining[2], "413: the second item respects the single-item retry deadline")
    else:
        check(len(failures) == 1, "413: both parts succeed after the split")


def refuse(peer, refused):
    """The peer answers 400 to each transaction with one of these markers. Its first answer takes a
    while, in which more is queued for it."""
    def serve(handler, match, body):
        with peer.lock:
            req = {"t": time.time(), "txn": match.group(1), "body": body}
            peer.received.append(req)
            first = len(peer.received) == 1
        if first:
            time.sleep(1.5)
        bad = refused & set(markers(req))
        handler.answer(*((400, {"errcode": "M_BAD_JSON", "error": "mock"}) if bad else (200, {"pdus": {}})))

    peer.put_routes.append((re.compile(r"/_matrix/federation/v1/send/([^/?]+)"), serve))


def check_refusals(hs, token, peers):
    blocked, picky, strict = (peers[label] for label in ("blocked", "picky", "strict"))
    blocked.script += [(403, b"<html><body>Forbidden</body></html>", None, "text/html"),
                       (400, b"Bad Request", None, "text/plain")]
    refuse(picky, {"picky-5"})
    refuse(strict, {f"strict-{i}" for i in range(2, 10)})
    hs.to_device(token, blocked, "blocked-1")
    for peer, count in ((picky, 8), (strict, 9)):
        hs.to_device(token, peer, f"{peer.label}-1")
        assert wait_for(lambda: peer.count() == 1, 5, 0.05), peer.label
        for i in range(2, count + 1):
            hs.to_device(token, peer, f"{peer.label}-{i}")
        assert peer.count() == 1, peer.label

    def expect(peer, batches, what):
        wait_for(lambda: peer.count() >= len(batches), 15, 0.1)
        got = [[int(marker.split("-")[1]) for marker in markers(req)] for req in peer.requests()]
        check(got[:len(batches)] == batches, f"{what} ({got})")

    expect(picky, [[1], [2, 3, 4, 5, 6, 7, 8], [2, 3, 4], [5, 6, 7, 8], [5, 6], [5], [6], [7, 8]],
           "400: only the item at fault is lost, and the others arrive once")
    wait_for_delivery(picky, 8)
    expect(strict, [[1], [2, 3, 4, 5, 6, 7, 8, 9], [2, 3, 4, 5], [2, 3], [2], [3], [4]],
           "400 to everything: after the first refusals, one request at a time")
    times = [req["t"] for req in strict.requests()]
    check(len(times) >= 7 and times[5] - times[4] >= 1.9 and times[6] - times[5] >= 3.9,
          "400 to everything: each request after the first refusals waits longer")

    r = wait_for_delivery(blocked, 3)
    check(len(r) == 3 and markers(r[-1]) == ["blocked-1"], f"403 and 400 of a proxy: kept and delivered ({len(r)} requests)")
    same_transaction(r, "403 and 400 of a proxy")


def main():
    labels = ["limited", "busy", "silent", "nokey", "notfound", "down", "denied", "malformed",
              "small", "oversized", "queued", "restart", "room", "blocked", "picky", "strict"]
    run_lab(labels, run)


def run(hs, peers):
    alice, token = hs.register("alice")
    p = peers
    limit = {"errcode": "M_LIMIT_EXCEEDED", "error": "Too Many Requests"}

    # ---- answers that pass keep the batch; answers that cannot change discard it
    p["limited"].script += [(429, limit, {"Retry-After": "3"})]
    p["busy"].script += [(503, b"<html>\n<body>\n  busy\n</body>\n</html>", None, "text/html"), (200, {})]
    p["silent"].script += ["drop"]
    p["nokey"].script += [(401, {"errcode": "M_UNAUTHORIZED", "error": "Unable to acquire your signing key"})]
    p["notfound"].script += [(404, b"<html>\n  <body>Not Found</body>\n</html>\n", None, "text/html")]
    p["denied"].script += [(403, {"errcode": "M_FORBIDDEN", "error": "Federation denied with sender.test"})]
    p["malformed"].script += [(400, {"errcode": "M_BAD_JSON", "error": "mock"})]
    # Leave enough time to observe the pending rows before the first retry.
    unavailable = (503, {"errcode": "M_UNKNOWN", "error": "mock"}, {"Retry-After": "5"})
    p["queued"].script += [unavailable]
    p["down"].script += [(503, {"errcode": "M_UNKNOWN", "error": "down"})] * 2
    for label in ["limited", "busy", "silent", "nokey", "notfound", "down", "denied", "malformed", "queued"]:
        hs.to_device(token, p[label], f"{label}-1")

    # While "queued" backs off, more arrives for it: the retry must not change.
    peer = p["queued"]
    first = first_failure(hs, peer)
    _, _, queued_until = first
    hs.to_device(token, peer, "queued-2")
    pending = pending_rows(peer)
    check(len(pending) == 2 and pending[0] == first and peer.count() == 1
          and time.time() < queued_until,
          "queued: both rows coexist during the first backoff")

    # Both splits run alongside the other destinations' retries.
    small = queue_pair(hs, token, p["small"], reject_first=False)
    oversized = queue_pair(hs, token, p["oversized"], reject_first=True)
    check_split(hs, p["oversized"], oversized, reject_first=True)
    check_split(hs, p["small"], small, reject_first=False)

    r = wait_for_delivery(p["limited"], 2)
    check(len(r) == 2, f"429: retried once and then delivered ({len(r)} requests)")
    same_transaction(r, "429")
    if len(r) >= 2:
        gap = r[1]["t"] - r[0]["t"]
        check(2.9 <= gap < 4.5, f"429: Retry-After of 3 s honoured over the 2 s default ({gap:.1f} s)")
    hs.to_device(token, p["limited"], "limited-2")
    r = wait_for_delivery(p["limited"], 3, timeout=5)
    check(len(r) == 3 and markers(r[2]) == ["limited-2"] and r[2]["txn"] != r[0]["txn"], "429: the next message is a new transaction with only that message")

    r = wait_for_delivery(p["busy"], 2)
    check(len(r) == 2, f"503 then 200 with an empty object: accepted, not sent a third time ({len(r)} requests)")
    same_transaction(r, "503")

    r = wait_for_delivery(p["silent"], 2)
    check(len(r) == 2, f"no answer: retried once and then delivered ({len(r)} requests)")
    same_transaction(r, "no answer")

    r = wait_for_delivery(p["nokey"], 2)
    check(len(r) == 2 and markers(r[-1]) == ["nokey-1"], f"401: kept and delivered on retry ({len(r)} requests)")
    same_transaction(r, "401")

    r = wait_for_delivery(p["notfound"], 2)
    check(len(r) == 2 and markers(r[-1]) == ["notfound-1"], f"404: kept and delivered on retry ({len(r)} requests)")
    same_transaction(r, "404")
    lines = hs.log_lines(f"transaction failed destination={p['notfound'].name}")
    check(len(lines) == 1 and "answered 404 Not Found: <html> <body>Not Found</body> </html>" in lines[0] and 'action="retry"' in lines[0], "404: the answer is logged on one line, as a retry")

    # Only news about a failing destination is a warning: the second failure with the same
    # error is logged at debug level, and the destination answering again at info.
    r = wait_for_delivery(p["down"], 3)
    check(len(r) == 3 and markers(r[-1]) == ["down-1"], "503 twice: the third attempt delivers the message")
    same_transaction(r, "503 twice")
    lines = hs.log_lines(f"transaction failed destination={p['down'].name}")
    levels = [next((lv for lv in ("WARN", "DEBUG") if f" {lv} " in line), "?") for line in lines]
    check(levels == ["WARN", "DEBUG"], f"the same failure again is not a second warning ({levels})")
    for label in ("down", "notfound"):
        back = hs.log_lines(f"the destination answers again destination={p[label].name}")
        check(len(back) == 1 and " INFO " in back[0] and "down_for=" in back[0], f"{label}: answering again is logged once, at info ({len(back)})")

    # Both discard every time. A batch at fault (400) is a warning every time; the same refusal
    # to federate (403) again is a repeat, at debug.
    for label, status, again in [("denied", 403, (403, {"errcode": "M_FORBIDDEN", "error": "Federation denied with sender.test"})),
                                 ("malformed", 400, (400, {"errcode": "M_BAD_JSON", "error": "mock"}))]:
        r = p[label].requests()
        check(len(r) == 1, f"{status}: not retried ({len(r)} requests)")
        p[label].script += [again]
        hs.to_device(token, p[label], f"{label}-2")
        wait_for(lambda: p[label].count() >= 2, 5)
        r = p[label].requests()
        check(len(r) == 2 and markers(r[1]) == [f"{label}-2"] and r[1]["txn"] != r[0]["txn"], f"{status}: the batch was discarded; the next message arrives alone")
        hs.to_device(token, p[label], f"{label}-3")
        r = wait_for_delivery(p[label], 3, timeout=10)
        check(len(r) == 3 and markers(r[2]) == [f"{label}-3"], f"{status}: discarded again; the third message arrives alone")
        lines = hs.log_lines(f"transaction failed destination={p[label].name}")
        levels = [next((lv for lv in ("WARN", "DEBUG") if f" {lv} " in line), "?") for line in lines]
        check(len(lines) == 2 and all('action="discard"' in line for line in lines), f"{status}: logged as discards ({len(lines)})")
        want = ["WARN", "DEBUG"] if status == 403 else ["WARN", "WARN"]
        check(levels == want, f"{status}: levels {levels}, want {want}")

    r = wait_for_delivery(p["queued"], 3)
    got = [markers(x) for x in r]
    check(got == [["queued-1"], ["queued-1"], ["queued-2"]], f"a retry is not changed by what was queued meanwhile ({got})")
    same_transaction(r[:2], "queued meanwhile")
    check(len(r) == 3 and r[1]["t"] >= queued_until and r[2]["txn"] != r[0]["txn"]
          and [req["body"]["edus"] for req in r[1:]] == [[edu] for _, edu, _ in pending],
          "queued: the retry and the next transaction each carry their own queued message")

    check_refusals(hs, token, p)

    # ---- a restart between attempts keeps the transaction ID, and does not make the same
    # failure news again
    peer = p["restart"]
    peer.script += [unavailable] * 2
    hs.to_device(token, peer, "restart-1")
    first = first_failure(hs, peer)
    hs.stop()
    check(peer.count() == 1 and pending_rows(peer) == [first],
          "restart: the first failure and its pending row survive shutdown before either retry")
    hs.start()

    check_restart_retries(peer, first)
    lines = hs.log_lines(f"transaction failed destination={peer.name}")
    levels = [next((lv for lv in ("WARN", "DEBUG") if f" {lv} " in line), "?") for line in lines]
    check(levels == ["WARN", "DEBUG"], f"restart: the same failure after a restart is not a second warning ({levels})")

    # ---- pacing, with a mock server that is a member of a room
    room = p["room"]
    st, created = hs.req("POST", "/_matrix/client/v3/createRoom", {"preset": "public_chat", "room_version": "11"}, token)
    assert st == 200, created
    room_id = created["room_id"]
    remote_user = room.join(hs.fed, room_id, "bob")
    time.sleep(2.5)  # let the traffic of the join itself pass

    start = room.count()
    flips = len(typing_storm(hs, token, room_id, alice, 2.0, 0.1))
    time.sleep(3)
    r = room.requests(start)
    only = [x for x in r if edu_only(x)]
    check(1 <= len(only) <= 4, f"{flips} typing changes in 2 s reach the destination in {len(only)} transactions")
    states = typing_states(r)
    check(bool(states) and states[-1] is False, "the last typing state the destination hears is the final one")

    # A client that never says it stopped (the app went away): when its notice runs out, the
    # destination has to be told, as a typing notice carries no timeout over federation.
    start = room.count()
    st, r = hs.req("PUT", f"/_matrix/client/v3/rooms/{urllib.parse.quote(room_id)}/typing/{urllib.parse.quote(alice)}", {"typing": True, "timeout": 2000}, token)
    assert st == 200, r
    wait_for(lambda: typing_by_user(room.requests(start)).get(alice) is False, 8)
    states = typing_states(room.requests(start))
    check(states == [True, False], f"a typing notice that runs out is ended for the destination too ({states})")

    # One user stops and another starts in the same instant: the destination hears both.
    carol, carol_token = hs.register("carol")
    st, r = hs.req("POST", f"/_matrix/client/v3/rooms/{urllib.parse.quote(room_id)}/join", {}, carol_token)
    assert st == 200, r
    time.sleep(1.5)
    for round_ in range(3):
        start = room.count()
        hs.typing(token, room_id, alice, True)
        time.sleep(1.4)
        hs.typing(token, room_id, alice, False)
        hs.typing(carol_token, room_id, carol, True)
        time.sleep(2.6)
        heard = typing_by_user(room.requests(start))
        check(heard.get(alice) is False and heard.get(carol) is True, f"round {round_ + 1}: one user stopping while another starts reaches the destination as both ({heard})")
        hs.typing(carol_token, room_id, carol, False)
        time.sleep(1.3)

    # Events and to-device messages are not held back, even in the middle of a burst.
    start = room.count()
    sent_event, sent_device = send_during_typing(hs, token, room_id, alice, remote_user)
    time.sleep(2.5)
    r = room.requests(start)
    check_delivery({"prompt": sent_event}, event_arrivals(r), 0.5, "an event goes out at once during a typing burst")
    check_delivery({"prompt": sent_device}, device_arrivals(r), 0.5, "a to-device message goes out at once during a typing burst")
    check(not hs.log_lines("outbound federation is unusually busy"), "no alarm under the default ceiling")

    # ---- the ceiling over all destinations: 6 a minute means 3 at once, then one per 10 s
    hs.stop()
    hs.start("max_edu_transactions_per_minute = 6")
    time.sleep(1)
    start = room.count()
    flips = len(typing_storm(hs, token, room_id, alice, 12.0, 0.2))
    time.sleep(1.5)
    only = [x for x in room.requests(start) if edu_only(x)]
    check(3 <= len(only) <= 5, f"under a ceiling of 6 a minute, {flips} typing changes in 12 s make {len(only)} transactions")
    start = room.count()
    # Spaced out, so that each message is a transaction of its own and the minute's total
    # passes the ceiling whatever the batching.
    sent = {}
    for i in range(5):
        marker = f"ceiling {i}"
        sent[marker] = time.time()
        hs.message(token, room_id, marker)
        time.sleep(0.3)
    wait_for(lambda: len(event_arrivals(room.requests(start))) >= len(sent), 5)
    check_delivery(sent, event_arrivals(room.requests(start)), 1, "events are not subject to the ceiling")
    alarms = hs.log_lines("outbound federation is unusually busy")
    check(len(alarms) == 1 and " ERROR " in alarms[0], f"passing the ceiling is logged as an error, once ({len(alarms)} lines)")


if __name__ == "__main__":
    main()
