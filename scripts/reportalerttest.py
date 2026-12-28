#!/usr/bin/env python3
"""Reports of an event, a room and a user reach the server's administrators as server notices.

A reporter gets five alerts an hour; later reports are stored without one. A server without
server notices stores reports and tells nobody, without failing the request.
"""
import argparse
from contextlib import contextmanager
from pathlib import Path
import time
from urllib.parse import quote

from fedlab import BINARY, Peer, single_server
from roomadminfedtest import admin, ok

API = '/_matrix/client/v3'
NAME = 'reports.test'
NOTICES = '''
[server_notices]
enabled = true
'''


@contextmanager
def serve(server, binary, config):
    server.extra_config = config
    try:
        server.start(binary=binary)
        yield server
    finally:
        server.stop()


def room_api(room):
    return API + '/rooms/' + quote(room, safe='')


def notices(server, token, want, room=None, deadline=20):
    """The notices room and the bodies of the notices in it, once there are `want` of them;
    the room is joined from its invitation the first time."""
    end = time.monotonic() + deadline
    bodies = []
    while time.monotonic() < end:
        sync = ok(server, 'GET', API + '/sync?timeout=0', token=token)
        if room is None:
            invites = list(sync.get('rooms', {}).get('invite', {}))
            if invites:
                room = invites[0]
                ok(server, 'POST', room_api(room) + '/join', {}, token)
        if room is not None:
            chunk = ok(server, 'GET', room_api(room) + '/messages?dir=f&limit=100', token=token)['chunk']
            bodies = [e['content']['body'] for e in chunk if e['type'] == 'm.room.message']
            if len(bodies) >= want:
                return room, bodies
        time.sleep(0.25)
    return room, bodies


def report_everything(server, alice, mallory):
    room = ok(server, 'POST', API + '/createRoom', {'preset': 'public_chat'}, alice)['room_id']
    ok(server, 'POST', room_api(room) + '/join', {}, mallory)
    event = ok(server, 'PUT', room_api(room) + '/send/m.room.message/spam',
               {'msgtype': 'm.text', 'body': 'buy now'}, mallory)['event_id']
    ok(server, 'POST', room_api(room) + '/report/' + quote(event, safe=''),
       {'reason': 'Spam in the lobby'}, alice)
    ok(server, 'POST', room_api(room) + '/report', {'reason': 'This room is a spam hub'}, alice)
    ok(server, 'POST', API + '/users/' + quote('@mallory:' + NAME, safe='') + '/report',
       {'reason': 'Sends spam everywhere'}, alice)
    return room, event


def scenario(binary, lab):
    with serve(lab, binary, NOTICES) as server:
        operator, access = admin(server)
        _, alice = server.register('alice')
        _, mallory = server.register('mallory')
        room, event = report_everything(server, alice, mallory)
        notice_room, got = notices(server, access, 3)
        assert len(got) == 3, got
        got.sort()  # Each report is told by itself, so they come in any order: event, room, user.
        assert got[0].startswith(f'New report from @alice:{NAME}: a message from @mallory:{NAME} in room {room}'), got[0]
        assert f'https://matrix.to/#/{room}/{event}' in got[0] and 'Reason: Spam in the lobby' in got[0], got[0]
        assert f'room {room}' in got[1] and 'Reason: This room is a spam hub' in got[1], got[1]
        assert f'user @mallory:{NAME}' in got[2] and 'Reason: Sends spam everywhere' in got[2], got[2]

        # Two more alerts this hour, then the reports are stored without one.
        for n in range(5):
            ok(server, 'POST', room_api(room) + '/report', {'reason': f'again {n}'}, alice)
        _, got = notices(server, access, 5, notice_room)
        time.sleep(2)
        _, got = notices(server, access, 5, notice_room)
        assert len(got) == 5, got
        assert all(body.endswith('(event_reports, room_reports, user_reports).') for body in got), got
        stored = ok(server, 'GET', '/_asaroton/admin/v1/room_reports', token=access)
        assert stored['total'] == 6, stored
        # Nobody but administrators is told.
        sync = ok(server, 'GET', API + '/sync?timeout=0', token=mallory)
        assert not sync.get('rooms', {}).get('invite'), sync.get('rooms', {}).get('invite')

    # Without server notices a report is stored and the request succeeds.
    with serve(lab, binary, '') as server:
        _, carol = server.register('carol')
        ok(server, 'POST', API + '/users/' + quote('@mallory:' + NAME, safe='') + '/report',
           {'reason': 'still at it'}, carol)
        assert server.req('GET', API + '/sync?timeout=0', None, access)[0] == 200


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('binary', type=Path, nargs='?', default=Path(BINARY))
    args = parser.parse_args()
    with single_server([Peer('unused')], server_name=NAME) as lab:
        scenario(str(args.binary.resolve()), lab)
    print('Reports of an event, a room and a user reached the administrator as notices; a reporter gets five alerts an hour; no notices, no failure.')


if __name__ == '__main__':
    main()
