#!/usr/bin/env python3
"""Exercise administrative room admission, pagination and maintenance on disposable homeservers."""
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import quote

from fedlab import run_pair_for_backend, wait_for
from roomadminfedtest import API, admin, ok


def check_room_list(server, token):
    def create(name, visibility, **optional):
        return ok(server, "POST", API + "/createRoom",
                  {"name": name, "visibility": visibility, **optional}, token)["room_id"]

    first = create("Directory-probe A", "public", room_alias_name="separate-lookup")
    second = create("Directory-probe B", "private")
    base = "/_synapse/admin/v1/rooms?"
    def listing(query):
        return ok(server, "GET", base + query, token=token)

    query = "search_term=Directory-probe&order_by=name&limit=1"
    one = listing(query)
    assert one["total_rooms"] == 2 and [r["room_id"] for r in one["rooms"]] == [first]
    two = listing(query + "&from=" + str(one["next_batch"]))
    assert [r["room_id"] for r in two["rooms"]] == [second]
    visible = listing("search_term=Directory-probe&public_rooms=true")
    assert [r["room_id"] for r in visible["rooms"]] == [first]
    alias = listing("search_term=separate-lookup&order_by=canonical_alias")
    assert [r["room_id"] for r in alias["rooms"]] == [first]
    print("ok  Room names paginate, visibility narrows the result and an alias can differ from the room name.")


def run(host, peer):
    operator, token = admin(host)
    check_room_list(host, token)
    user, regular = host.register("reader")
    _, other = peer.register("remote")
    enc = lambda s: quote(s, safe="")
    def api(room):
        return "/_synapse/admin/v1/rooms/" + enc(room)
    def client(room):
        return API + "/rooms/" + enc(room)
    def say(server, room, login, name):
        return ok(server, "PUT", client(room) + "/send/m.room.message/" + name,
                  {"msgtype":"m.text","body":name}, login)["event_id"]
    def create(server, login, **extra):
        return ok(server,"POST",API+"/createRoom",{"room_version":"11","preset":"public_chat",**extra},login)["room_id"]
    def block(room, yes):
        return ok(host,"PUT",api(room)+"/block",{"block":yes},token)
    def join(server, room, home, login):
        return server.req("POST", API+"/join/"+enc(room)+"?server_name="+enc(home.name), {}, login)
    room = create(host,token,room_alias_name="maintenance")
    read = lambda suffix: ok(host,"GET",api(room)+suffix,token=token)
    route = api(room)+"/block"
    assert read("/block")=={"block":False}
    assert host.req("GET",route,None,regular)[0]==403
    assert host.req("PUT",route,{"block":True},regular)[0]==403
    assert host.req("PUT",route,{"block":"false"},token)[0]==400
    invalid_owner={"new_room_user_id":"@unused:"+host.name, "block":True, "purge":True}
    assert host.req("DELETE",api(room),invalid_owner,token)[0]==400
    assert read("/block")=={"block":False}
    assert block(room,True)=={"block":True}
    assert read("/block")=={"block":True,"user_id":operator}
    assert join(host,room,host,regular)[0]==403
    assert block(room,False)=={"block":False}
    assert join(host,room,host,regular)[0]==200
    remote = create(peer,other)
    block(remote, True)
    assert join(host,remote,peer,regular)[0]==403
    block(remote, False)
    assert join(host,remote,peer,regular)[0]==200
    print("ok  Local and outbound joins respect the block, including before first contact.")
    assert join(peer,room,host,other)[0]==200
    detail=read("")
    assert detail["joined_members"]==3 and detail["joined_local_members"]==2
    assert detail["joined_local_devices"]==2 and detail["state_events"]>=3, detail
    assert detail["forgotten"] is False and detail["replacement_room"] is None
    archived=create(host,regular)
    assert ok(host,"POST",client(archived)+"/leave",{},regular)=={}
    assert ok(host,"GET",api(archived),token=token)["forgotten"] is False
    ok(host,"POST",client(archived)+"/forget",{},regular)
    assert ok(host,"GET",api(archived),token=token)["forgotten"] is True
    local_event=say(host,room,regular,"kept")
    remote_event=say(peer,room,other,"remove")
    def fetch_event(e):
        return host.req("GET",client(room)+"/event/"+enc(e),None,regular)[0]
    assert wait_for(lambda:fetch_event(remote_event)==200,15)
    boundary=say(host,room,token,"cutoff")
    assert all(ev["type"]=="m.room.create" for ev in read("/state?type=m.room.create")["state"])
    only=enc('{"types":["m.room.message"]}')
    msg=read("/messages?dir=b&limit=2&filter="+only)
    assert [ev["event_id"] for ev in msg["chunk"]]==[boundary,remote_event]
    msg2=read("/messages?dir=b&limit=2&filter="+only+"&from="+enc(msg["end"]))
    assert msg2["chunk"][0]["event_id"]==local_event
    assert read("/context/"+enc(remote_event)+"?limit=2")["event"]["event_id"]==remote_event
    assert read("/hierarchy?max_depth=0")["rooms"][0]["room_id"]==room
    assert read("/forward_extremities")["count"]>=1
    assert read("/timestamp_to_event?ts=0&dir=f")["event_id"]
    purge="/_synapse/admin/v1/purge_history/"+enc(room)+"/"+enc(boundary)
    task=ok(host,"POST",purge,{},token)["purge_id"]
    status="/_synapse/admin/v1/purge_history_status/"
    done=lambda task:wait_for(lambda:ok(host,"GET",status+task,token=token)["status"]=="complete",15)
    assert done(task)
    assert host.req("GET",status+"invented",None,token)[0]==404
    assert fetch_event(remote_event)==404 and fetch_event(local_event)==200
    task2=ok(host,"POST",purge,{"delete_local_events":True},token)["purge_id"]
    assert task2!=task and done(task2) and fetch_event(local_event)==404 and fetch_event(boundary)==200
    host.stop()
    host.start()
    assert ok(host,"GET",status+task,token=token)["status"]=="complete"
    print("ok  History pages, time, tree and context; purge protects local messages by default and status survives a restart.")
    base="/_synapse/admin/v2/rooms/"
    task3=ok(host,"DELETE",base+enc(room),{"block":True,"new_room_user_id":operator,"room_name":"Successor","message":"Room moved"},token)["delete_id"]
    task_status=base+"delete_status/"+task3
    assert wait_for(lambda:ok(host,"GET",task_status,token=token)["status"]!="active",15)
    result=ok(host,"GET",task_status,token=token)
    assert result["status"]=="complete", result
    successor=result["shutdown_room"]["new_room_id"]
    assert user in result["shutdown_room"]["kicked_users"]
    assert ok(host,"GET",API+"/directory/room/"+enc("#maintenance:"+host.name),token=regular)["room_id"]==successor
    assert successor in ok(host,"GET",API+"/joined_rooms",token=regular)["joined_rooms"]
    assert read("/block")["block"]
    assert ok(host,"GET",base+enc(room)+"/delete_status",token=token)["results"][0]["delete_id"]==task3
    assert host.req("GET",base+"delete_status/"+task,None,token)[0]==404
    assert host.req("GET",task_status,None,regular)[0]==403
    print("ok  Background shutdown moves local members and aliases, leaves a queryable result and keeps the old room blocked.")

    host.stop()
    host.start(rate_limits="enabled = true")
    rates="/_synapse/admin/v1/users/"+enc(user)+"/override_ratelimit"
    assert host.req("GET",rates,None,regular)[0]==403
    assert ok(host,"GET",rates,token=token)=={}
    limit={"messages_per_second":1,"burst_count":1}
    assert ok(host,"POST",rates,limit,token)==limit
    # At once, so that one is refused also where a message takes longer than a second.
    def send(i):
        return host.req("PUT",client(successor)+f"/send/m.room.message/at-once{i}",{"msgtype":"m.text","body":"at once"},regular)[0]
    with ThreadPoolExecutor(6) as pool:
        got=sorted(pool.map(send,range(6)))
    assert got[0]==200 and got[-1]==429, got
    host.stop()
    host.start(rate_limits="enabled = true")
    assert ok(host,"GET",rates,token=token)==limit
    assert ok(host,"POST",rates,{},token)=={"messages_per_second":0,"burst_count":0}
    for i in range(3):
        say(host,successor,regular,f"unrestricted{i}")
    assert ok(host,"DELETE",rates,{},token)=={}
    assert ok(host,"GET",rates,token=token)=={}
    print("ok  The per-account rate is enforced on delivery, kept across restart and removable.")


if __name__ == "__main__":
    run_pair_for_backend(run)
