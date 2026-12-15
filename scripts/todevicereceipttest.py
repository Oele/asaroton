#!/usr/bin/env python3
"""Rebuild a pending device transaction after the sender failed to save a receipt.

Two disposable Asaroton servers accept a mixed send. A second send joins the
queue before restart. The receiver must recognise the first message even
though its federation transaction ID changes.

Usage: scripts/todevicereceipttest.py [--keep] (requires scripts/fedlab.py)
"""
import subprocess
from urllib.parse import quote

from fedlab import check, database_url, run_pair, wait_for

API = "/_matrix/client/v3"
KIND = "m.test.receipt"


def sql(hs, statement):
    return subprocess.check_output(
        ["psql", "-XqAt", "-v", "ON_ERROR_STOP=1", database_url(hs.database), "-c", statement],
        text=True,
    ).splitlines()


def run(sender, receiver):
    alice, token = sender.register("alice")
    bob, local = sender.register("bob")
    carol, remote = receiver.register("carol")

    def send(marker):
        body = {"messages": {user: {"*": {"marker": marker}} for user in (bob, carol)}}
        status, _ = sender.req("PUT", f"{API}/sendToDevice/{KIND}/{marker}", body, token)
        check(status == 200, f"client send {marker} returned {status}")

    def sync(hs, device, expected, since=None):
        path = API + "/sync?timeout=0" + ("&since=" + quote(since, safe="") if since else "")
        status, reply = hs.req("GET", path, token=device)
        events = reply.get("to_device", {}).get("events", [])
        got = [(e["sender"], e["content"]["marker"]) for e in events if e["type"] == KIND]
        check(status == 200 and got == [(alice, m) for m in expected],
              f"{hs.name} expected {expected}, received {got}")
        return reply["next_batch"]

    def queued():
        return sql(sender, f"""SELECT edu_json->'content'->>'message_id' FROM federation_outbox
                               WHERE edu_json->'content'->>'type' = '{KIND}' ORDER BY id""")

    def received():
        return sorted(sql(receiver, "SELECT message_id FROM federation_received_to_device"))

    def transactions():
        return set(sql(receiver, "SELECT transaction_id FROM federation_received_transactions"))

    # Fail every attempt until shutdown. The worker keeps resending the first
    # batch, so a slow machine cannot accidentally acknowledge it before restart.
    sql(sender, f"""
        CREATE SEQUENCE lab_receipt;
        CREATE FUNCTION lab_fail_receipt() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            PERFORM nextval('lab_receipt');
            RAISE EXCEPTION 'lab receipt write failed';
        END;
        $$;
        CREATE TRIGGER lab_receipt BEFORE DELETE ON federation_outbox
            FOR EACH ROW WHEN (OLD.edu_json->'content'->>'type' = '{KIND}')
            EXECUTE FUNCTION lab_fail_receipt();
    """)
    send("first")
    check(wait_for(lambda: sql(sender, "SELECT is_called FROM lab_receipt") == ["t"], 10),
          "the sender tried to record the first receipt")
    first = queued()
    original = transactions()
    check(len(first) == 1 and first[0] and first == received() and len(original) == 1,
          "the first remote message was accepted and remains queued")
    here = sync(sender, local, ["first"])
    there = sync(receiver, remote, ["first"])
    here = sync(sender, local, [], here)
    there = sync(receiver, remote, [], there)

    send("second")
    sender.stop()
    receiver.stop()
    batch = queued()
    check(len(set(batch)) == len(batch) == 2 and all(batch) and batch[:1] == first and received() == first,
          "only the first of two pending message IDs has reached the receiver")
    sql(sender, "DROP TRIGGER lab_receipt ON federation_outbox")

    # Watch the first ID specifically. A repeat of the second message must
    # not count. The sequence survives the rollback of a duplicate claim.
    sql(receiver, """
        CREATE TABLE lab_original AS SELECT origin, message_id FROM federation_received_to_device;
        CREATE SEQUENCE lab_duplicate;
        CREATE FUNCTION lab_track_repeat() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            IF EXISTS (SELECT FROM lab_original
                       WHERE origin = NEW.origin AND message_id = NEW.message_id) THEN
                PERFORM nextval('lab_duplicate');
            END IF;
            RETURN NEW;
        END;
        $$;
        CREATE TRIGGER lab_duplicate BEFORE INSERT ON federation_received_to_device
            FOR EACH ROW EXECUTE FUNCTION lab_track_repeat();
    """)
    receiver.start()
    sender.start()
    check(wait_for(lambda: not queued(), 15), "startup drains the queue without a client retry")
    after = transactions()
    check(original < after and len(after) == 2, "one new federation transaction was accepted")
    check(sql(receiver, "SELECT is_called FROM lab_duplicate") == ["t"]
          and received() == sorted(batch), "the receiver recognised the replay and kept both IDs")
    here = sync(sender, local, ["second"], here)
    there = sync(receiver, remote, ["second"], there)

    send("first")
    send("second")
    sync(sender, local, [], here)
    sync(receiver, remote, [], there)
    check(not queued() and transactions() == after and received() == sorted(batch),
          "replaying both client requests creates no new delivery")


if __name__ == "__main__":
    run_pair(run)
