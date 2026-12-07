#!/usr/bin/env python3
"""Exercise personal notices and configured announcement rooms using a disposable SQLite server."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path
import tempfile
from threading import Barrier
from urllib.parse import quote

from fedlab import Homeserver
from roomadminfedtest import admin, ok
from storage_upgrade_backends import storage_fixture

API = '/_matrix/client/v3'
ADMIN = '/_synapse/admin/v1'
CHANNELS = ADMIN + '/server_announcements'
NOTICES = ADMIN + '/send_server_notice'
NAME = 'notice.test'
CONFIG = '''
[server_notices]
enabled = true
[server_announcements]
room_management_localpart = "_announcements"
[[server_announcements.rooms]]
id = "news"
room_name = "Lab news"
room_topic = "Updates"
allowed_user_ids = ["@speaker:notice.test"]
excluded_user_ids = ["@excluded:notice.test"]
'''


@contextmanager
def serve(directory, url, binary, config):
    directory.mkdir(exist_ok=True)
    server = Homeserver(str(directory), [], server_name=NAME, extra_config=config)
    server.storage_url = url
    try:
        server.start(binary=binary)
        yield server
    finally:
        server.stop()


def expect(server, method, path, status, token=None, body=None):
    got, value = server.req(method, path, body, token)
    assert got == status, (method, path, got, value.get('error'))
    return value


def concurrent(server, method, path, body, access):
    barrier = Barrier(4)
    def send(_):
        barrier.wait(timeout=10)
        return ok(server, method, path, body, access)['event_id']
    with ThreadPoolExecutor(max_workers=4) as workers:
        return list(workers.map(send, range(4)))


def scenario(binary, directory, url):
    with serve(directory, url, binary, '') as server:
        operator, access = admin(server)
        reader, token = server.register('reader')
        _, speaker = server.register('speaker')
        _, other = server.register('excluded')
        assert ok(server, 'GET', CHANNELS, token=access)['rooms'] == []
        expect(server, 'POST', CHANNELS+'/news/send', 400, access, {'content': {}})

    message = {'content': {'msgtype': 'm.text', 'body': 'scheduled update'}}
    notice = dict(message, user_id=reader)
    with serve(directory, url, binary, CONFIG) as server:
        channel = ok(server, 'GET', CHANNELS+'/news', token=access)
        room = channel['room_id']
        assert channel['room_name'] == 'Lab news' and room
        assert ok(server, 'GET', CHANNELS, token=access)['management_user_id'] == '@_announcements:notice.test'
        root = API+'/rooms/'+quote(room, safe='')
        expect(server, 'POST', CHANNELS+'/news/send', 403, token, message)
        expect(server, 'POST', CHANNELS+'/absent/send', 404, access, message)
        expect(server, 'POST', CHANNELS+'/news/send', 400, access, dict(message, state_key=''))
        ids = concurrent(server, 'PUT', CHANNELS+'/news/send/bulletin', message, access)
        assert len(set(ids)) == 1
        posted = ids[0]
        join = ok(server, 'GET', API+'/sync?timeout=0', token=token)['rooms']['join']
        assert room in join and any(e['event_id'] == posted for e in join[room]['timeline']['events'])
        assert room not in ok(server, 'GET', API+'/sync?timeout=0', token=other).get('rooms', {}).get('join', {})
        for endpoint, definition in [
                ('/_matrix/client/v4/sync',
                 {'range':[0,9],'timeline_limit':5,'required_state':{'include':[{'type':'m.room.name','state_key':''}]}}),
                ('/_matrix/client/unstable/org.matrix.simplified_msc3575/sync',
                 {'ranges':[[0,9]],'timeline_limit':5,'required_state':[['m.room.name','']]})]:
            body = {'conn_id':'announcement','lists':{'all':definition}}
            current = ok(server,'POST',endpoint,body,token)
            assert room in current.get('rooms',{}), endpoint
            assert room not in ok(server,'POST',endpoint,body,other).get('rooms',{}), endpoint
        members = ok(server, 'GET', root+'/joined_members', token=speaker)['joined']
        assert reader not in members and '@speaker:notice.test' in members
        expect(server, 'PUT', root+'/send/m.room.message/reader', 403, token, message['content'])
        ok(server, 'PUT', root+'/send/m.room.message/speaker', message['content'], speaker)

        expect(server, 'PUT', NOTICES+'/ticket', 403, token, notice)
        ids = concurrent(server, 'PUT', NOTICES+'/ticket', notice, access)
        assert len(set(ids)) == 1
        personal = ids[0]
        sync = ok(server, 'GET', API+'/sync?timeout=0', token=token)
        invites = list(sync['rooms'].get('invite', {}))
        assert len(invites) == 1
        nr = API+'/rooms/'+quote(invites[0], safe='')
        ok(server, 'POST', nr+'/join', {}, token)
        events = ok(server, 'GET', nr+'/messages?dir=b&limit=100', token=token)['chunk']
        assert [e['event_id'] for e in events if e['type']=='m.room.message'] == [personal]
        assert len(set(concurrent(server, 'POST', NOTICES, notice, access))) == 4
        state = dict(user_id=reader, type='m.room.topic', state_key='', content={'topic':'Personal notices'})
        ok(server, 'PUT', NOTICES+'/state', state, access)
        assert ok(server, 'GET', nr+'/state/m.room.topic/', token=token)['topic'] == 'Personal notices'

    with serve(directory, url, binary, CONFIG) as server:
        assert ok(server, 'GET', CHANNELS+'/news', token=access)['room_id'] == room
        assert ok(server, 'PUT', CHANNELS+'/news/send/bulletin', message, access)['event_id'] == posted
        assert ok(server, 'PUT', NOTICES+'/ticket', notice, access)['event_id'] == personal
        response = ok(server, 'POST', CHANNELS+'/news/send', {'type':'m.room.redaction', 'content': {'redacts': posted}}, access)
        assert response['room_id'] == room
        assert 'body' not in ok(server, 'GET', root+'/event/'+quote(posted, safe=''), token=token)['content']


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('binary', type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix='asaroton-notices-') as name:
        work = Path(name)
        with storage_fixture('sqlite', work) as db:
            scenario(args.binary.resolve(), work/'hs', db.source_url)
    print('Personal notices and server announcements passed, including visibility, repeated PUTs, separate POSTs and restart.')


if __name__ == '__main__':
    main()
