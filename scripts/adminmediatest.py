#!/usr/bin/env python3
"""Exercise administrative media and report lifecycle via HTTP on a disposable database."""
import argparse
import tempfile
import time
from pathlib import Path
from urllib.parse import quote

from roomadminfedtest import admin, ok
from storage_upgrade_backends import storage_fixture
from storageupgradetest import download, running, send_file

API = '/_matrix/client/v3'
ADMIN = '/_synapse/admin/v1'


def reports_root(kind):
    return ('/_asaroton/admin/v1' if kind == 'room' else ADMIN) + '/' + kind + '_reports'


def component(value):
    return quote(value, safe='')


def expect_status(server, method, path, status, token=None, body=None):
    got, result = server.req(method, path, body, token)
    assert got == status, (method, path, got, result.get('error'))
    return result


def setup(server):
    operator, admin_token = admin(server)
    uid, token = server.register('uploader')
    room = ok(server, 'POST', API + '/createRoom', {'preset': 'private_chat'}, token)['room_id']
    kept = send_file(server, token, room, 'sample.dat', b'original sample')
    other = send_file(server, token, room, 'second.dat', b'second')
    return operator, admin_token, uid, token, room, kept, other


def run_cases(server, fixture):
    operator, at, uid, token, room, kept, other = fixture
    def adm(method, path):
        return ok(server, method, ADMIN + path, token=at)
    uri = kept.content['url']
    origin, media_id = uri[6:].split('/')
    other_id = other.content['url'].rsplit('/', 1)[1]
    item = f'/media/{origin}/{media_id}'
    room_files = '/room/' + component(room) + '/media'
    user_files = '/users/' + component(uid) + '/media'

    for method, path in [('GET', item), ('POST', '/media/quarantine/' + origin + '/' + media_id),
                         ('DELETE', user_files), ('GET', '/event_reports'), ('GET', '/user_reports'),
                         ('POST', '/media/delete?before_ts=1')]:
        expect_status(server, method, ADMIN + path, 401)
        expect_status(server, method, ADMIN + path, 403, token)

    info = adm('GET', item)['media_info']
    assert info['user_id'] == uid and info['media_length'] == len(kept.payload)
    assert set(adm('GET', room_files)['local']) == {uri, other.content['url']}
    page = adm('GET', user_files + '?limit=1&order_by=upload_name')
    assert page['total'] == 2 and page['next_token'] == 1
    assert page['media'][0]['upload_name'] == 'sample.dat'
    ketesa = adm('GET', '/statistics/users/media?from=0&limit=50&order_by=media_length&dir=b')
    assert ketesa['total'] == 1 and ketesa['users'][0]['user_id'] == uid
    usage = adm('GET', '/statistics/users/media?search_term=upload&order_by=media_length')
    assert usage['total'] == 1 and usage['users'][0]['media_count'] == 2
    assert usage['users'][0]['media_length'] == len(kept.payload) + len(other.payload)

    adm('POST', '/media/protect/' + media_id)
    assert adm('POST', room_files + '/quarantine')['num_quarantined'] == 1
    assert download(server, token, other)[0] == 404 and download(server, token, kept)[0] == 200
    assert adm('POST', '/quarantine_media/' + component(room))['num_quarantined'] == 0
    assert adm('GET', f'/media/{origin}/{other_id}')['media_info']['quarantined_by'] == operator
    change = adm('GET', '/media/quarantine_changes')
    assert change['changes'] == [{'origin': origin, 'media_id': other_id, 'quarantined': True}]
    adm('POST', '/media/unquarantine/' + origin + '/' + other_id)
    second = adm('GET', '/media/quarantine_changes?from=' + str(change['next_batch']))
    assert second['changes'][0]['quarantined'] is False
    assert download(server, token, other) == (200, other.payload)
    assert adm('GET', item)['media_info']['last_access_ts'] is not None
    expect_status(server, 'GET', ADMIN + '/media/quarantine_changes?from=999999', 400, at)
    adm('POST', '/media/unprotect/' + media_id)
    assert adm('POST', '/user/' + component(uid) + '/media/quarantine')['num_quarantined'] == 2
    for attachment in [media_id, other_id]:
        adm('POST', '/media/unquarantine/' + origin + '/' + attachment)

    room_base = API + '/rooms/' + component(room)
    ok(server, 'POST', room_base + '/report/' + component(kept.event_id),
       {'reason': 'event reason', 'score': -90}, token)
    ok(server, 'POST', room_base + '/report', {'reason': 'room reason'}, token)
    ok(server, 'POST', API + '/users/' + component(operator) + '/report', {'reason': 'user reason'}, token)
    ids = {}
    for kind in ['event', 'room', 'user']:
        key = kind + '_reports'
        report_root = reports_root(kind)
        rows = ok(server, 'GET', report_root + '?user_id=upload', token=at)
        assert rows['total'] == 1 and rows[key][0]['reason'] == kind + ' reason'
        assert ok(server, 'GET', report_root + '?user_id=missing', token=at)['total'] == 0
        ids[kind] = rows[key][0]['id']
    details = adm('GET', '/event_reports/' + str(ids['event']))
    assert details['event_json']['event_id'] == kept.event_id and details['score'] == -90

    ok(server, 'PUT', API + '/profile/' + component(uid) + '/avatar_url', {'avatar_url': uri}, token)
    threshold = int(time.time()*1000) + 60000
    removed = adm('POST', '/media/delete?before_ts=' + str(threshold))
    assert removed == {'deleted_media': [other_id], 'total': 1}
    assert download(server, token, kept) == (200, kept.payload)
    assert download(server, token, other)[0] == 404
    return ids


def verify(server, fixture, ids):
    _, at, uid, token, _, kept, _ = fixture
    for kind, report_id in ids.items():
        path = f'{reports_root(kind)}/{report_id}'
        result = ok(server, 'GET', path, token=at)
        assert result['user_id'] == uid and result['reason'] == kind + ' reason'
        ok(server, 'DELETE', path, token=at)
        expect_status(server, 'GET', path, 404, at)
    expect_status(server, 'POST', ADMIN + '/purge_media_cache', 400, at)
    ok(server, 'DELETE', ADMIN + '/users/' + component(uid) + '/media?limit=1', token=at)
    assert download(server, token, kept)[0] == 404
    assert ok(server, 'GET', ADMIN + '/users/' + component(uid) + '/media', token=at)['total'] == 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('backend', choices=['postgres', 'sqlite', 'mysql'])
    parser.add_argument('binary', type=Path)
    parser.add_argument('--base-binary', type=Path, help='Create the two uploads on the previous schema before upgrading')
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix='asaroton-moderation-') as name:
        work = Path(name)
        with storage_fixture(args.backend, work) as db:
            with running(work/'hs', (args.base_binary or args.binary).resolve(), db.source_url) as server:
                fixture = setup(server)
            with running(work/'hs', args.binary.resolve(), db.source_url) as server:
                ids = run_cases(server, fixture)
            db.snapshot()
            with running(work/'hs', args.binary.resolve(), db.restore('new')) as server:
                verify(server, fixture, ids)
    print(f'{args.backend}: media actions, quarantine stream, administrator permissions, all three report kinds and database restore passed')


if __name__ == '__main__':
    main()
