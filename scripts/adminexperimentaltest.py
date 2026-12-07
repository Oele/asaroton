#!/usr/bin/env python3
"""Check MSC3881 negotiation, device attribution and real push delivery across a database upgrade and restore."""
import argparse
import json
import tempfile
import threading
import time
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import quote

from fedlab import Homeserver
from roomadminfedtest import admin, ok
from storage_upgrade_backends import storage_fixture

API = '/_matrix/client/v3'
ENABLED = 'org.matrix.msc3881.enabled'
DEVICE = 'org.matrix.msc3881.device_id'


@contextmanager
def serve(work, url, binary):
    work.mkdir(exist_ok=True)
    server = Homeserver(str(work), [], server_name='feature.test',
                        federation_extra='disabled = true\nallowed_internal_ranges = ["127.0.0.1/32"]')
    server.storage_url = url
    try:
        server.start(binary=binary)
        yield server
    finally:
        server.stop()


class Gateway(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        packet = json.loads(self.rfile.read(int(self.headers['Content-Length'])))['notification']
        with self.server.arrived:
            self.server.receipts.setdefault(packet.get('event_id'), []).extend(d['pushkey'] for d in packet['devices'])
            self.server.arrived.notify_all()
        result = b'{"rejected":[]}'
        self.send_response(200)
        self.send_header('Content-type', 'application/json')
        self.send_header('Content-length', str(len(result)))
        self.end_headers()
        self.wfile.write(result)


def register(server, token, gateway, key, enabled=None):
    value = {'kind':'http', 'app_id':'org.test', 'app_display_name':'Test app',
             'device_display_name':'Lab device','pushkey':key,'lang':'en',
             'data':{'url':gateway},'append':True}
    if enabled is not None:
        value[ENABLED] = enabled
    # The server must determine device ownership from the authenticated session.
    value[DEVICE] = 'not-a-real-device'
    ok(server, 'POST', API+'/pushers/set', value, token)


def event(server, room, token, marker):
    return ok(server, 'PUT', API+'/rooms/'+quote(room, safe='')+'/send/m.room.message/'+marker,
              {'msgtype':'m.text','body':marker}, token)['event_id']


def wait_push(gateway, event_id, keys):
    with gateway.arrived:
        received = lambda: set(gateway.receipts.get(event_id, []))
        assert gateway.arrived.wait_for(lambda: set(keys) <= received(), timeout=12), (event_id, received(), keys)
        assert sorted(gateway.receipts[event_id]) == sorted(keys)


def exercise(backend, old, new, gateway, directory):
    addr = 'http://127.0.0.1:'+str(gateway.server_port)+'/_matrix/push/v1/notify'
    with storage_fixture(backend, directory) as db:
        with serve(directory/'hs', db.source_url, old or new) as server:
            _, access = admin(server)
            bob, b = server.register('bobby')
            _, a = server.register('alice')
            room = ok(server, 'POST', API+'/createRoom', {'invite':[bob]}, a)['room_id']
            ok(server, 'POST', API+'/join/'+quote(room, safe=''), {}, b)
            register(server,b,addr,'legacy')
        url = '/_synapse/admin/v1/experimental_features/'+quote(bob, safe='')
        with serve(directory/'hs', db.source_url, new) as server:
            assert not ok(server,'GET',url,token=access)['features']['msc3881']
            assert server.req('PUT',url,{'features':{'msc3881':True}},b)[0] == 403
            assert server.req('PUT',url,{'features':{'msc3881':True,'msc3575':True}},access)[0] == 400
            assert not ok(server,'GET',url,token=access)['features']['msc3881']
            assert ENABLED not in ok(server,'GET',API+'/pushers',token=b)['pushers'][0]
            ok(server,'PUT',url,{'features':{'msc3881':True}},access)
            flags = ok(server,'GET','/_matrix/client/versions',token=b)['unstable_features']
            assert flags['org.matrix.msc3881'] and flags['org.matrix.simplified_msc3575']
            legacy = ok(server,'GET',API+'/pushers',token=b)['pushers'][0]
            assert legacy[ENABLED] and (old is None or legacy[DEVICE] is None)
            who = ok(server,'GET',API+'/account/whoami',token=b)
            register(server,b,addr,'disabled', False)
            rows = {r['pushkey']:r for r in ok(server,'GET',API+'/pushers',token=b)['pushers']}
            assert rows['disabled'][DEVICE] == who['device_id'] and not rows['disabled'][ENABLED]
            first=event(server,room,a,'one'); wait_push(gateway,first,['legacy'])
        db.snapshot()
        with serve(directory/'hs',db.restore('new'),new) as server:
            assert ok(server,'GET',url,token=access)['features']['msc3881']
            second=event(server,room,a,'two');wait_push(gateway,second,['legacy'])
            register(server,b,addr,'disabled',True)
            third=event(server,room,a,'three');wait_push(gateway,third,['legacy','disabled'])
            ok(server,'PUT',url,{'features':{'msc3881':False,'msc3575':False}},access)
            assert all(ENABLED not in r and DEVICE not in r for r in ok(server,'GET',API+'/pushers',token=b)['pushers'])
            flags = ok(server,'GET','/_matrix/client/versions',token=b)['unstable_features']
            assert not flags['org.matrix.msc3881'] and flags['org.matrix.simplified_msc3575']
        with gateway.arrived:
            assert gateway.receipts[first]==['legacy'] and gateway.receipts[second]==['legacy']


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('backend',choices=['postgres','sqlite','mysql'])
    parser.add_argument('binary',type=Path)
    parser.add_argument('--base-binary',type=Path)
    args=parser.parse_args()
    with tempfile.TemporaryDirectory(prefix='asaroton-feature-') as name, ThreadingHTTPServer(('127.0.0.1',0), Gateway) as gateway:
        gateway.arrived=threading.Condition()
        gateway.receipts={}
        worker=threading.Thread(target=gateway.serve_forever)
        worker.start()
        try:
            exercise(args.backend,args.base_binary and args.base_binary.resolve(),args.binary.resolve(),gateway,Path(name))
        finally:
            gateway.shutdown();worker.join()
    print(args.backend+': admin authorization, feature negotiation, legacy upgrade, gateway delivery and restored opt-out passed')


if __name__=='__main__':
    main()
