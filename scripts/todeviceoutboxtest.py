#!/usr/bin/env python3
"""A sendToDevice transaction commits its local inboxes and federation outbox together.

Fail the second remote enqueue, then repeat the same request twice. Check
both committed writes and the exact messages received by each mock server.

Usage: scripts/todeviceoutboxtest.py [--keep] (requires scripts/fedlab.py)
"""
import json

from fedlab import BACKEND, base, check, create_trigger, drop_trigger, lab_table, query, reject_insert, run_lab, sql_json, wait_for

API = "/_matrix/client/v3"


def run(hs, peers):
    allowed = [peers["east"], peers["west"]]
    hs.stop()
    hs.start("allowed_servers = " + json.dumps([peer.name for peer in allowed]))
    alice, token = hs.register("alice")
    bob, recipient = hs.register("bob")

    # The sequence survives rollback. The audit rows survive a fast sender's ACK,
    # but roll back with the outbox insert, even if the request has already returned.
    if BACKEND != "postgres":
        query("CREATE TABLE lab_queued (destination text, edu text)")
        destination = "NEW.destination" if BACKEND == "sqlite" else \
            f"(SELECT destination FROM {base('federation_destinations')} WHERE id = NEW.destination_pk)"
        create_trigger("lab_enqueue", "AFTER INSERT", "federation_outbox",
                       "json_extract(NEW.edu_json, '$.edu_type') = 'm.direct_to_device'",
                       f"INSERT INTO {lab_table('lab_queued')} VALUES ({destination}, NEW.edu_json)")
    else:
        query("""
        CREATE SEQUENCE lab_attempt;
        CREATE TABLE lab_queued (destination text, edu jsonb);
        CREATE FUNCTION lab_fail_second() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            INSERT INTO lab_queued VALUES (NEW.destination, NEW.edu_json);
            IF nextval('lab_attempt') = 2 THEN
                RAISE EXCEPTION 'lab second enqueue failure';
            END IF;
            RETURN NEW;
        END;
        $$;
        CREATE TRIGGER lab_enqueue AFTER INSERT ON federation_outbox
            FOR EACH ROW WHEN (NEW.edu_json->>'edu_type' = 'm.direct_to_device')
            EXECUTE FUNCTION lab_fail_second();
    """)

    def exercise(case, local):
        kind = f"m.test.outbox.{case}"
        txn = f"lab-{case}"
        path = f"{API}/sendToDevice/{kind}/{txn}"
        groups = {
            peer.name: {f"@{label}:{peer.name}": {"*": {"marker": f"{case}-{label}"}}}
            for label, peer in peers.items()
        }
        groups[allowed[0].name][f"@other:{allowed[0].name}"] = {"PHONE": {"marker": case}}
        messages = {user: data for group in groups.values() for user, data in group.items()}
        if local:
            messages[bob] = {"*": {"marker": case}}

        def send():
            return hs.req("PUT", path, {"messages": messages}, token)[0]

        def inbox():
            return query(f"""SELECT user_id, sender, {sql_json('content', 'marker')}, stream_id
                            FROM to_device_messages WHERE event_type = '{kind}'""")

        def marker():
            return query(f"""SELECT user_id, event_id FROM event_txn_ids
                            WHERE txn_id = 'to_device:{txn}'""")

        def queued():
            return query(f"""SELECT destination, edu FROM lab_queued
                            WHERE {sql_json('edu', 'content', 'type')} = '{kind}' ORDER BY destination""")

        def received(peer):
            return [edu for request in peer.requests() for edu in request["body"].get("edus", [])
                    if edu.get("edu_type") == "m.direct_to_device" and edu["content"]["type"] == kind]

        message = f"lab second enqueue failure ({case})"
        if BACKEND == "postgres":
            query("ALTER SEQUENCE lab_attempt RESTART WITH 1")
        else:
            reject_insert("lab_fail_second", "federation_outbox",
                          f"json_extract({{row}}edu_json, '$.content.type') = '{kind}'", 2, message)

        def reached():
            if BACKEND == "postgres":
                return query("SELECT last_value FROM lab_attempt") == [["2"]]
            return bool(hs.log_lines(message))

        status = send()
        check(status == 500, f"{case} enqueue failure returns HTTP 500 (got {status})")
        check(wait_for(reached, 5), f"{case} reached the second remote insert")
        if BACKEND != "postgres":
            drop_trigger("lab_fail_second", "federation_outbox")
        check(not inbox(), f"{case} failure leaves the local inbox empty")
        check(not marker(), f"{case} failure leaves the transaction ID free")
        check(not queued() and not any(received(peer) for peer in peers.values()),
              f"{case} failure commits no remote messages")

        check(send() == 200, f"{case} retry succeeds")
        rows, outbox = inbox(), queued()
        check([row[:3] for row in rows] == ([[bob, alice, case]] if local else []),
              f"{case} retry has the expected local deliveries")
        check(marker() == [[alice, "$to_device"]], f"{case} retry records Alice's transaction")
        check([row[0] for row in outbox] == sorted(peer.name for peer in allowed),
              f"{case} queues one EDU for each allowed destination")
        check(send() == 200 and inbox() == rows and queued() == outbox,
              f"{case} successful retry can be repeated without new deliveries")
        for peer in allowed:
            if any(destination == peer.name for destination, _ in outbox):
                wait_for(lambda: received(peer), 8)
            edus = received(peer)
            content = edus[0]["content"] if edus else {}
            check(len(edus) == 1 and content.get("sender") == alice and content.get("message_id")
                  and content.get("messages") == groups[peer.name]
                  and edus == [json.loads(data) for dest, data in outbox if dest == peer.name],
                  f"{case} delivers only {peer.label}'s recipients in one committed EDU")
        check(not received(peers["blocked"]), f"{case} respects the federation allowlist")

    exercise("mixed", True)
    exercise("remote", False)
    status, reply = hs.req("GET", API + "/sync?timeout=0", token=recipient)
    events = reply.get("to_device", {}).get("events", [])
    got = [(e["sender"], e["type"], e["content"]["marker"]) for e in events
           if e["type"].startswith("m.test.outbox.")]
    check(status == 200 and got == [(alice, "m.test.outbox.mixed", "mixed")],
          f"Bob receives the mixed message exactly once ({got})")


if __name__ == "__main__":
    run_lab(["east", "west", "blocked"], run)
