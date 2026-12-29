#!/usr/bin/env python3
"""Exercise event re-signing with two local homeservers and a real signing-key rotation."""
import argparse
from contextlib import ExitStack
from pathlib import Path
import json
import tempfile
import time
from urllib.parse import quote
from urllib.request import urlopen

from nacl.signing import VerifyKey

from adminbackgroundtest import BASE, job, run_sql, status, wait_for
from fedlab import Homeserver, canonical, unb64
from roomadminfedtest import API, admin, join, ok
from storage_upgrade_backends import storage_fixture


NAME = 'event_resign'


def keys(server):
    with urlopen(server.fed + '/_matrix/key/v2/server', timeout=5) as response:
        return json.load(response)


def fetch(server, operator, event_id):
    return ok(server, 'GET', '/_synapse/admin/v1/fetch_event/' + quote(event_id, safe=''),
              token=operator)['event']


def verify_message(event, server, key_id, public_key):
    # This fixture sends m.room.message in room version 11. The admin view includes an
    # event_id that is derived from the PDU and is absent on that version's federation wire.
    fields = ('type', 'room_id', 'sender', 'hashes', 'depth', 'prev_events', 'auth_events',
              'origin_server_ts')
    signed = {k: event[k] for k in fields}
    signed['content'] = {}
    VerifyKey(unb64(public_key)).verify(canonical(signed), unb64(event['signatures'][server][key_id]))


def scenario(backend, binary, work):
    with ExitStack() as stack:
        fixture = stack.enter_context(storage_fixture(backend, work))
        peer_work = work / 'peer'
        peer_work.mkdir()
        peer_fixture = stack.enter_context(storage_fixture('sqlite', peer_work))
        local = Homeserver(str(work), [], server_name=None)
        remote = Homeserver(str(peer_work), [local], server_name=None)
        local.peers = [remote]
        local.storage_url = fixture.source_url
        remote.storage_url = peer_fixture.source_url
        for server in (local, remote):
            stack.callback(server.stop)
            server.start(binary=binary)
        _, operator = admin(local)
        _, other = remote.register('receiver')
        _, member = local.register('writer')
        room = ok(local, 'POST', API + '/createRoom',
                  {'room_version': '11', 'preset': 'public_chat'}, member)['room_id']
        join(remote, room, local, other)

        def say(server, token, message):
            event = ok(server, 'PUT', API + '/rooms/' + quote(room, safe='') +
                       '/send/m.room.message/' + message, {'msgtype': 'm.text', 'body': message}, token)
            return event['event_id']

        def start(**options):
            return local.req('POST', BASE+'start_job', {'job_name': NAME, **options}, operator)

        def finish():
            result = wait_for(lambda: job(local, operator, NAME),
                              lambda v: v['phase'] in ('complete', 'failed'))
            assert result['phase']=='complete' and result['elapsed_ms'] > 0, result
            return result

        old = keys(local)
        (old_id, old_public), = old['verify_keys'].items()
        assert start()[0] == 400  # Initial key has never been rotated.
        original = say(local, member, 'original')
        peer_event = say(remote, other, 'remote')
        path = API+'/rooms/'+quote(room, safe='')+'/event/'+quote(peer_event, safe='')
        wait_for(lambda: local.req('GET', path, token=member), lambda result: result[0]==200)
        before = fetch(local, operator, original)
        verify_message(before, local.name, old_id, old_public['key'])
        peer_before = fetch(local, operator, peer_event)
        earlier = [say(local, member, f'earlier-{n}') for n in range(90)]
        boundary = say(local, member, 'boundary')
        boundary_before = fetch(local, operator, boundary)
        cutoff = int(run_sql(backend, fixture, 'source',
                             "SELECT received_ts FROM events WHERE event_id='" + boundary + "'"))
        ok(local, 'POST', BASE+'enabled', {'enabled':False}, operator)

        # Only the disposable fixture is stopped and rotated. Starting without an
        # active key exercises the normal homeserver key-generation and publication path.
        # The row of the old key is younger than what it signed, as after a move from Synapse.
        local.stop()
        now = str(int(time.time()*1000))
        run_sql(backend, fixture, 'source', 'UPDATE server_signing_keys SET created_ts='+now+
                ', expired_ts='+now+' WHERE expired_ts IS NULL')
        local.start(binary=binary)
        rotated = keys(local)
        (current, current_public), = rotated['verify_keys'].items()
        assert current != old_id and rotated['old_verify_keys'][old_id]['key'] == old_public['key']
        assert start(old_key=old_id+' '+current_public['key'])[0]==400
        assert start(old_key=current+' '+current_public['key'])[0]==400
        assert start(before_ts=True)[0]==400 and start(other_option=[])[0]==400
        assert local.req('POST',BASE+'start_job',{'job_name':NAME},member)[0]==403
        later = say(local, member, 'afterrotation')
        current_before = fetch(local, operator, later)
        verify_message(current_before, local.name, current, current_public['key'])
        assert start(before_ts=cutoff, old_key=old_id+' '+old_public['key'])[0]==200
        assert start()[0]==400
        assert status(local,operator)['event_resign_selection']=={
            'old_key_ids':[old_id], 'new_key_id':current,'before_ts':cutoff}
        ok(local, 'POST', BASE+'enabled', {'enabled':True}, operator)
        wait_for(lambda:job(local,operator,NAME),lambda v: v['item_count']>=32)
        ok(local, 'POST', BASE+'enabled', {'enabled':False}, operator)
        saved = job(local, operator, NAME)
        assert saved['phase']=='active' and 0 < saved['cursor_pos'] < saved['end_pos'], saved
        local.stop()
        local.start(binary=binary)
        assert job(local, operator, NAME) == saved
        ok(local, 'POST', BASE+'enabled', {'enabled':True}, operator)
        complete=finish()
        assert complete['repaired'] >= 90 and complete['mismatches']==0, complete
        after=fetch(local, operator, original)
        verify_message(after,local.name,current,current_public['key'])
        for event_id in earlier:
            event = fetch(local, operator, event_id)
            verify_message(event, local.name, old_id, old_public['key'])
            verify_message(event, local.name, current, current_public['key'])
        del after['signatures'][local.name][current]
        assert after == before
        assert fetch(local,operator,boundary)==boundary_before
        assert fetch(local,operator,peer_event)==peer_before and fetch(local,operator,later)==current_before
        assert start()[0]==200
        assert finish()['repaired'] >= 1
        verify_message(fetch(local,operator,boundary), local.name, current, current_public['key'])
        assert start()[0]==200 and finish()['repaired']==0
        assert fetch(local,operator,peer_event)==peer_before
        print(f"{backend}: added {complete['repaired']} signatures; 91 messages verified with {current}, "
              f"historical {old_id} preserved; strict cutoff, remote event, persisted cursor "
              f"{saved['cursor_pos']} and replay passed ({complete['elapsed_ms']} ms of work)")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('backend',choices=['postgres','sqlite','mysql'])
    parser.add_argument('binary',type=Path)
    args=parser.parse_args()
    with tempfile.TemporaryDirectory(prefix='asaroton-resign-test-') as name:
        scenario(args.backend, args.binary.resolve(), Path(name))


if __name__ == '__main__':
    main()
