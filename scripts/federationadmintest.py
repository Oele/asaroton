#!/usr/bin/env python3
"""Exercise remote-destination admin operations while a disposable peer delays delivery."""
from urllib.parse import quote

from fedlab import query, run_lab, wait_for
from roomadminfedtest import API, admin, ok


BASE = "/_synapse/admin/v1/federation/destinations"


def run(server, peers):
    remote = peers["destination"]
    _, operator = admin(server)
    _, ordinary = server.register("alice")
    target = BASE + "/" + quote(remote.name, safe="")
    reset = target + "/reset_connection"
    for method, path in [("GET", BASE), ("GET", target), ("GET", target + "/rooms"), ("POST", reset),
                         ("GET", "/_synapse/admin/v1/statistics/database/rooms")]:
        assert server.req(method, path, token=ordinary)[0] == 403
        assert server.req(method, path)[0] == 401
    assert server.req("POST", BASE + "/unknown.test/reset_connection", token=operator)[0] == 404

    room = ok(server, "POST", API + "/createRoom", {"preset":"public_chat", "room_version":"11"}, ordinary)["room_id"]
    remote.join(server.fed, room, "friend")

    def send(txn, body):
        path = API + "/rooms/" + quote(room, safe="") + "/send/m.room.message/" + txn
        event_id = ok(server, "PUT", path, {"msgtype":"m.text", "body":body}, ordinary)["event_id"]
        [[position]] = query(f"SELECT stream_ordering FROM events WHERE event_id = '{event_id}'")
        return event_id, int(position)

    def status():
        return ok(server, "GET", target, token=operator)

    def room_entries():
        status, response = server.req("GET", target + "/rooms", token=operator)
        return response.get("rooms", []) if status == 200 else []

    def at_checkpoint(position):
        return (room_entries() == [{"room_id":room, "stream_ordering":position}]
                and status()["last_successful_stream_ordering"] == position)

    _, first = send("test-first", "First delivery")
    assert wait_for(lambda: at_checkpoint(first), 8)
    assert any(event.get("content", {}).get("body") == "First delivery"
               for request in remote.requests() for event in request["body"].get("pdus", []))
    retry_after = (429, {"errcode":"M_LIMIT_EXCEEDED", "error":"Test cooldown"}, {"Retry-After":"120"})
    remote.script.append(retry_after)
    _, accepted = send("test-retry", "Accepted after an operator advances the retry")
    assert wait_for(lambda: status()["retry_interval"] >= 120_000, 6)
    previous = status()
    assert first < accepted and at_checkpoint(first)
    attempt = remote.requests()[-1]
    result = ok(server, "GET", BASE + "?destination=" + quote(remote.name, safe="") +
                "&order_by=retry_interval&dir=b&limit=1", token=operator)
    assert result["total"] == 1 and result["destinations"][0] == previous
    assert ok(server, "POST", reset, {}, operator) == {}
    assert wait_for(lambda: at_checkpoint(accepted), 8)
    sent = remote.requests()
    assert sum(entry["txn"] == attempt["txn"] and entry["raw"] == attempt["raw"] for entry in sent) == 2
    new_status = status()
    assert new_status["retry_interval"] == new_status["retry_last_ts"] == 0
    assert new_status["failure_ts"] is None
    assert server.req("POST", reset, {}, operator)[0] == 400
    assert server.req("GET", BASE + "?from=-1", token=operator)[0] == 400
    # Reject only the PDU, while acknowledging the containing transaction at the transport layer.
    remote.script.append(retry_after)
    rejected, position = send("test-rejection", "Peer declines this event")
    assert position > accepted
    assert wait_for(lambda: status()["retry_interval"] >= 120_000, 6)

    def rejection_pending():
        return query(f"""SELECT id FROM federation_outbox WHERE destination = '{remote.name}'
                         AND kind = 'pdu' AND event_id = '{rejected}'""")

    assert rejection_pending()
    remote.script.append((200, {"pdus":{rejected:{"error":"local fixture policy"}}}))
    ok(server, "POST", reset, {}, operator)
    # The warning precedes commit. The receipt removes this PDU and updates checkpoints atomically.
    assert wait_for(lambda: not rejection_pending(), 6)
    assert any(f"destination={remote.name}" in line and f"event_id={rejected}" in line
               for line in server.log_lines("remote rejected PDU"))
    assert at_checkpoint(accepted)

    tasks = "/_synapse/admin/v1/scheduled_tasks"
    assert server.req("GET", tasks, token=ordinary)[0] == 403
    local = ok(server, "POST", API + "/createRoom", {}, ordinary)["room_id"]
    shutdown = "/_synapse/admin/v2/rooms/" + quote(local,safe="")
    job = ok(server, "DELETE", shutdown, {"purge": False}, operator)["delete_id"]
    def completed():
        entries = ok(server, "GET", tasks + "?resource_id=" + quote(local,safe="") +
                     "&action_name=purge_history&action_name=shutdown_room&status=active&status=complete", token=operator)["scheduled_tasks"]
        return next((entry for entry in entries if entry["id"] == job and entry["status"] == "complete"), None)
    assert wait_for(completed, 8)
    work = completed()
    assert work["action"] == "shutdown_room" and work["result"] is not None and work["error"] is None
    assert ok(server, "GET", tasks + "?max_timestamp=0", token=operator)["scheduled_tasks"] == []
    assert server.req("GET", tasks + "?status=bogus",token=operator)[0] == 400
    worker = "/_synapse/admin/v1/background_updates/"
    for method, name, body in [("GET","status",None), ("GET","enabled",None),
                               ("POST","enabled",{"enabled":True}), ("POST","start_job",{"job_name":"regenerate_directory"})]:
        assert server.req(method, worker+name,body,ordinary)[0] == 403
        status_code, result = server.req(method, worker+name,body,operator)
        assert status_code == 200 and isinstance(result,dict)
    print("ok   durable shutdown task, cumulative action/status filters, authenticated background controls")
    print("ok   destination filters, room progress, active timer reset, identical redelivery, per-event refusal and admin-only access")


if __name__ == "__main__":
    run_lab(["destination"], run)
