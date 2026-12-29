#!/usr/bin/env python3
"""Exercise bulk moderation as an authenticated room member on two disposable homeservers."""
import time
from urllib.parse import quote

from fedlab import run_pair_for_backend, wait_for
from roomadminfedtest import API, admin, ok


def run(host, peer):
    operator, token = admin(host)
    local, local_token = host.register("sender")
    remote, remote_token = peer.register("visitor")
    encode = lambda s: quote(s, safe="")
    def event_path(room, event):
        return f"{API}/rooms/{encode(room)}/event/{encode(event)}"
    def room(owner):
        return ok(host,"POST",API+"/createRoom",{"room_version":"11","preset":"public_chat"},owner)["room_id"]
    def join(server, room_id, login):
        return ok(server,"POST",API+"/join/"+encode(room_id)+"?server_name="+encode(host.name),{},login)
    def send(server, room_id, login, name):
        return ok(server,"PUT",f"{API}/rooms/{encode(room_id)}/send/m.room.message/{name}",
                  {"msgtype":"m.text","body":name},login)["event_id"]
    def submit(author, payload, login=token):
        return host.req("POST",f"/_synapse/admin/v1/user/{encode(author)}/redact",payload,login)
    def result(job):
        return ok(host,"GET",f"/_synapse/admin/v1/user/redact_status/{job}",token=token)
    def finished(author,payload):
        status, response=submit(author,payload)
        assert status==200,response
        job=response["redact_id"]
        assert wait_for(lambda: result(job)["status"] in ("failed","complete"),10)
        state=result(job)
        assert state["status"]=="complete",state
        return job,state["failed_redactions"]
    moderated=room(token)
    join(host,moderated,local_token)
    join(peer,moderated,remote_token)
    denied=room(local_token)
    join(host,denied,token)
    join(peer,denied,remote_token)
    denied_event=send(peer,denied,remote_token,"ordinary-room-member")
    older=send(peer,moderated,remote_token,"older")
    assert wait_for(lambda:host.req("GET",event_path(moderated,older),token=token)[0]==200,10)
    time.sleep(.025)
    newer=send(peer,moderated,remote_token,"newer")
    assert wait_for(lambda:host.req("GET",event_path(moderated,newer),token=token)[0]==200,10)
    assert wait_for(lambda:host.req("GET",event_path(denied,denied_event),token=token)[0]==200,10)
    since=ok(host,"GET",event_path(moderated,older),token=token)["origin_server_ts"]
    until=ok(host,"GET",event_path(moderated,newer),token=token)["origin_server_ts"]
    assert submit(local,{"rooms":[moderated]},local_token)[0]==403
    assert submit(local,{"rooms":[moderated]})[0]==403
    for invalid in [{"limit":-1},{"after_ts":until+1,"before_ts":until}]:
        assert submit(remote,dict(invalid,rooms=[moderated]))[0]==400
    job,failures=finished(remote,{"rooms":[moderated],"limit":1,"after_ts":since,
                                  "before_ts":until,"reason":"fixture moderation"})
    assert not failures
    get_peer=lambda:ok(peer,"GET",event_path(moderated,newer),token=remote_token)
    assert wait_for(lambda:"body" not in get_peer()["content"],10)
    assert ok(peer,"GET",event_path(moderated,older),token=remote_token)["content"]["body"]=="older"
    # The remote sees the redaction PDU on the timeline with the real local operator as sender.
    def peer_redactions():
        data=ok(peer,"GET",f"{API}/rooms/{encode(moderated)}/messages?dir=b&limit=20",token=remote_token)
        return [e for e in data["chunk"] if e["type"]=="m.room.redaction"]
    assert wait_for(lambda:any(e["sender"]==operator and
                               e["content"].get("reason")=="fixture moderation" for e in peer_redactions()),10)
    bad_job,bad=finished(remote,{"rooms":[denied],"limit":1,"use_admin":True})
    assert denied_event in bad and isinstance(bad[denied_event],str),bad
    assert ok(host,"GET",event_path(denied,denied_event),token=token)["content"]["body"]=="ordinary-room-member"
    own=send(host,denied,token,"own-message")
    timestamp=ok(host,"GET",event_path(denied,own),token=token)["origin_server_ts"]
    self_job,own_fail=finished(operator,{"rooms":[denied],"after_ts":timestamp,"before_ts":timestamp,"limit":1})
    assert not own_fail
    assert "body" not in ok(host,"GET",event_path(denied,own),token=token)["content"]
    local_event=send(host,moderated,local_token,"local-account")
    _,local_fail=finished(local,{"rooms":[moderated],"use_admin":True,"limit":1})
    assert not local_fail and "body" not in ok(host,"GET",event_path(moderated,local_event),token=token)["content"]
    # Without rooms it is all of them, also those that the user is out of by now.
    spammer,spam_token=host.register("spammer")
    left_room=room(token)
    spam=[]
    for place in (moderated,left_room):
        join(host,place,spam_token)
        spam.append((place,send(host,place,spam_token,"spam")))
    ok(host,"POST",f"{API}/rooms/{encode(left_room)}/leave",{},spam_token)
    ok(host,"POST",f"{API}/rooms/{encode(left_room)}/forget",{},spam_token)
    # A room that is known here from an invitation alone has nothing of theirs, and is no failure.
    away=ok(peer,"POST",API+"/createRoom",{"room_version":"11","invite":[spammer]},remote_token)["room_id"]
    assert wait_for(lambda:away in ok(host,"GET",API+"/sync?timeout=0",token=spam_token).get("rooms",{}).get("invite",{}),10)
    ok(host,"POST",f"{API}/rooms/{encode(moderated)}/ban",{"user_id":spammer},token)
    _,spam_fail=finished(spammer,{"rooms":[],"use_admin":True})
    remains=[e for place,e in spam if "body" in ok(host,"GET",event_path(place,e),token=token)["content"]]
    assert not spam_fail and not remains,(spam_fail,remains)
    # A job goes by the operator's account: it outlives the session that started it, and it stops
    # when the account may no longer moderate.
    deputy=f"@deputy:{host.name}"
    account="/_synapse/admin/v2/users/"+encode(deputy)
    def long_job():
        events=[send(peer,moderated,remote_token,f"many-{time.time_ns()}") for _ in range(120)]
        assert wait_for(lambda:host.req("GET",event_path(moderated,events[-1]),token=token)[0]==200,20)
        session=ok(host,"POST",API+"/login",{"type":"m.login.password","identifier":{"type":"m.id.user","user":"deputy"},
                                             "password":"pwpwpwpw","refresh_token":True})
        status,response=submit(remote,{"rooms":[moderated],"use_admin":True},session["access_token"])
        assert status==200,response
        return events,session,response["redact_id"]
    def outcome(job):
        assert wait_for(lambda:result(job)["status"] in ("failed","complete"),60)
        return result(job)["status"]
    def left(events):
        return sum("body" in ok(host,"GET",event_path(moderated,e),token=token)["content"] for e in events)
    host.req("PUT",account,{"password":"pwpwpwpw","admin":True},token)
    levels=ok(host,"GET",f"{API}/rooms/{encode(moderated)}/state/m.room.power_levels/",token=token)
    levels["users"][deputy]=50
    joining=ok(host,"POST",API+"/login",{"type":"m.login.password","identifier":{"type":"m.id.user","user":"deputy"},"password":"pwpwpwpw"})
    join(host,moderated,joining["access_token"])
    ok(host,"PUT",f"{API}/rooms/{encode(moderated)}/state/m.room.power_levels/",levels,token)
    events,session,long=long_job()
    fresh=ok(host,"POST",API+"/refresh",{"refresh_token":session["refresh_token"]})["access_token"]
    ok(host,"GET",API+"/account/whoami",token=fresh)
    assert left(events),"the job was over before the token changed"
    ok(host,"POST",API+"/logout",{},fresh)
    ended=outcome(long)
    assert ended=="complete" and not left(events),(ended,left(events))
    events,_,long=long_job()
    ok(host,"PUT",account,{"admin":False},token)
    ended=outcome(long)
    assert ended=="failed" and left(events),(ended,left(events))
    host.stop()
    host.start()
    assert result(job)["failed_redactions"]=={} and denied_event in result(bad_job)["failed_redactions"]
    tasks=ok(host,"GET","/_synapse/admin/v1/scheduled_tasks?action_name=redact_user&resource_id="+encode(operator),token=token)
    assert [t["id"] for t in tasks["scheduled_tasks"]]==[self_job]
    print("ok  Bulk redaction honors room power, operator identity, time and count filters, and finds the rooms of who was banned, left or forgot them. "
          "The job outlives its session but not the operator's rights. The remote observes the redaction, and recorded success and per-event errors survive a restart.")


if __name__ == "__main__":
    run_pair_for_backend(run)
