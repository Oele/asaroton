#!/usr/bin/env python3
"""A local sendToDevice request saves all inbox rows and its transaction ID together.

Fail the second inbox insert, then fail the transaction marker on a separate
request. After each failure Alice retries the same send twice. Bob and Carol
must each receive exactly one copy of each message.

Usage: scripts/todeviceatomictest.py [--keep] (requires scripts/fedlab.py)
"""
from fedlab import BACKEND, check, query, reject_insert, run_lab, sql_json

API = "/_matrix/client/v3"


def run(hs, peers):
    def register(name):
        user, token = hs.register(name)
        status, reply = hs.req("GET", API + "/account/whoami", token=token)
        assert status == 200 and reply["user_id"] == user
        return user, token, reply["device_id"]

    alice, token, device = register("alice")
    recipients = [register("bob"), register("carol")]

    # The sequence survives rollback, so a 500 alone cannot satisfy the test.
    if BACKEND == "postgres":
        query("""
        CREATE SEQUENCE lab_write_attempt;
        CREATE FUNCTION lab_fail_write() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            IF nextval('lab_write_attempt') = TG_ARGV[0]::int THEN
                RAISE EXCEPTION 'lab write failure on %', TG_TABLE_NAME;
            END IF;
            RETURN NEW;
        END;
        $$;
    """)

    def exercise(case, table, condition, fail_on):
        kind = f"m.test.atomic.{case}"
        txn = f"lab-{case}"
        path = f"{API}/sendToDevice/{kind}/{txn}"
        body = {"messages": {user: {"*": {"marker": case}} for user, _, _ in recipients}}

        def inbox():
            return query(f"""
                SELECT user_id, device_id, sender, {sql_json('content', 'marker')}, stream_id
                FROM to_device_messages WHERE event_type = '{kind}' ORDER BY user_id, stream_id
            """)

        def marker():
            return query(f"""
                SELECT user_id, device_id, event_id FROM event_txn_ids
                WHERE txn_id = 'to_device:{txn}'
            """)

        message = f"lab write failure on {table}"
        if BACKEND == "postgres":
            query(f"""
                ALTER SEQUENCE lab_write_attempt RESTART WITH 1;
                CREATE TRIGGER lab_reject AFTER INSERT ON {table}
                    FOR EACH ROW WHEN ({condition.format(row="NEW.")}) EXECUTE FUNCTION lab_fail_write('{fail_on}');
            """)
        else:
            reject_insert("lab_reject", table, condition, fail_on, message)
        try:
            status, _ = hs.req("PUT", path, body, token)
            check(status == 500, f"{case} failure returns HTTP 500 (got {status})")
            if BACKEND == "postgres":
                reached = query("SELECT last_value, is_called FROM lab_write_attempt") == [[str(fail_on), "t"]]
            else:
                reached = len(hs.log_lines(message)) > 0
            check(reached, f"the request reached insert {fail_on} on {table}")
        finally:
            query("DROP TRIGGER lab_reject" + (f" ON {table}" if BACKEND == "postgres" else ""))

        check(inbox() == [], f"the {case} failure leaves both inboxes empty for this send")
        check(marker() == [], f"the {case} failure leaves the transaction ID available")
        status, _ = hs.req("PUT", path, body, token)
        rows = inbox()
        expected = [[user, target, alice, case] for user, _, target in recipients]
        check(status == 200 and [row[:-1] for row in rows] == expected,
              f"retry after the {case} failure delivers one copy per device ({rows})")
        check(marker() == [[alice, device, "$to_device"]], f"the {case} retry records Alice's transaction")
        status, _ = hs.req("PUT", path, body, token)
        check(status == 200 and inbox() == rows and marker() == [[alice, device, "$to_device"]],
              f"repeating the successful {case} retry preserves the original rows")

    exercise("inbox", "to_device_messages", "{row}event_type = 'm.test.atomic.inbox'", 2)
    exercise("marker", "event_txn_ids", "{row}txn_id = 'to_device:lab-marker'", 1)

    for user, recipient, _ in recipients:
        status, reply = hs.req("GET", API + "/sync?timeout=0", token=recipient)
        events = reply.get("to_device", {}).get("events", [])
        got = [(e["sender"], e["type"], e["content"]["marker"]) for e in events
               if e["type"].startswith("m.test.atomic.")]
        expected = [(alice, f"m.test.atomic.{case}", case) for case in ("inbox", "marker")]
        check(status == 200 and got == expected, f"{user} receives both messages once in order ({got})")


if __name__ == "__main__":
    run_lab([], run)
