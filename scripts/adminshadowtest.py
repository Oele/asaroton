#!/usr/bin/env python3
"""Exercise restricted local delivery with a real peer and independent recipient sessions."""
from urllib.parse import quote

from fedlab import run_pair_for_backend, wait_for
from roomadminfedtest import API, admin, join, ok, room_path


def run(host, peer):
    operator, operator_token = admin(host)
    author, sender = host.register("boxelder")
    reader, local = host.register("rosewood")
    guest, remote = peer.register("juniper")
    invited, visitor = peer.register("larch")
    room = ok(host, "POST", API + "/createRoom", {"preset": "public_chat"}, sender)["room_id"]
    join(peer, room, host, remote)
    join(host, room, host, local)
    base = room_path(room)

    def send(login, txn):
        return ok(host, "PUT", f"{base}/send/m.room.message/{txn}",
                  {"msgtype": "m.text", "body": txn}, login)["event_id"]

    def timeline(server, login):
        response = ok(server, "GET", base + "/messages?dir=b&limit=100", token=login)
        return response["chunk"]

    def schedule(txn):
        endpoint = base + "/delayed_event/m.room.message/" + txn
        return ok(host, "PUT", endpoint, {"delay_ms": 60000,
                  "content": {"msgtype": "m.text", "body": txn}}, sender)["delay_id"]

    waiting = schedule("scheduled-earlier")
    url = "/_synapse/admin/v1/users/" + quote(author, safe="") + "/shadow_ban"
    details = "/_synapse/admin/v2/users/" + quote(author, safe="")
    assert host.req("POST", url, {}, local)[0] == 403
    assert host.req("POST", url, {})[0] == 401
    assert host.req("POST", url.replace(quote(author, safe=""), quote(operator, safe="")), {}, operator_token)[0] == 403
    for _ in range(2):
        ok(host, "POST", url, {}, operator_token)
    assert ok(host, "GET", details, token=operator_token)["shadow_banned"]
    ordered = ok(host, "GET", "/_synapse/admin/v3/users?order_by=shadow_banned&dir=b", token=operator_token)
    assert ordered["users"][0]["name"] == author

    host.stop()
    host.start()
    assert ok(host, "GET", details, token=operator_token)["shadow_banned"]
    hidden_id = send(sender, "restricted-room-event")
    assert send(sender, "restricted-room-event") == hidden_id
    draft = schedule("scheduled-while-restricted")
    stable_delay = "/_matrix/client/v1/delayed_events/"
    ok(host, "POST", stable_delay + waiting + "/send", {}, sender)
    assert ok(host, "GET", stable_delay + draft, token=sender)["finalised"]["event_id"]
    def send_device(target):
        ok(host, "PUT", API + "/sendToDevice/m.fixture/deny-" + target[1:4],
           {"messages": {target: {"*": {"text": "restricted-device-event"}}}}, sender)
    for target in [reader, guest]:
        send_device(target)
    ok(host, "POST", base + "/invite", {"user_id": invited}, sender)
    ok(host, "PUT", base + "/state/m.room.topic/", {"topic": "restricted-topic"}, sender)
    ok(host, "PUT", f"{API}/profile/{quote(author,safe='')}/displayname", {"displayname": "restricted-name"}, sender)
    assert ok(host, "GET", f"{API}/profile/{quote(author,safe='')}", token=local).get("displayname") != "restricted-name"

    ok(host, "POST", base + "/leave", {"reason": "restricted-leave-text"}, sender)
    ok(host, "POST", base + "/invite", {"user_id": invited}, sender)
    assert wait_for(lambda: any(e["type"]=="m.room.member" and e.get("state_key")==author
                  and e["content"].get("membership")=="leave" for e in timeline(peer,remote)), 12)
    for server,login in [(host,local),(peer,remote)]:
        events = timeline(server,login)
        assert not any(e["event_id"]==hidden_id or "restricted-" in str(e["content"]) or
                       "scheduled-earlier" in str(e["content"]) for e in events)
        inbox = ok(server,"GET",API+"/sync",token=login).get("to_device",{}).get("events",[])
        assert all(e.get("type")!="m.fixture" for e in inbox)
    assert room not in ok(peer,"GET",API+"/sync",token=visitor).get("rooms",{}).get("invite",{})
    for _ in range(2):
        ok(host,"DELETE",url,token=operator_token)
    assert not ok(host,"GET",details,token=operator_token)["shadow_banned"]
    join(host,room,host,sender)
    assert send(sender,"restricted-room-event")==hidden_id
    assert schedule("scheduled-while-restricted")==draft
    send_device(reader)
    send_device(guest)
    published = send(sender,"ordinary-after-release")
    assert wait_for(lambda: any(e["event_id"]==published for e in timeline(peer,remote)),12)
    for server,login in [(host,local),(peer,remote)]:
        inbox = ok(server,"GET",API+"/sync",token=login).get("to_device",{}).get("events",[])
        assert all(e.get("type")!="m.fixture" for e in inbox)
    print("ok  restricted room, device, invite and scheduled delivery on both homeservers; "
          "clean leave, persistent status, retries and restored normal delivery")


if __name__ == "__main__":
    run_pair_for_backend(run)
