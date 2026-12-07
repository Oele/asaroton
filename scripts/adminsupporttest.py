#!/usr/bin/env python3
"""Exercise consent-bound diagnostics and the audit trail on a disposable two-account homeserver."""
import argparse
import json
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import quote
from urllib.request import Request, urlopen

from adminexperimentaltest import serve
from roomadminfedtest import API, admin
from storage_upgrade_backends import storage_fixture


OP = '/_asaroton/admin/v1/support/requests'
USER = '/_asaroton/client/v1/support/requests'


def request(s, method, path, token=None, body=None, ticket=None, status=200):
    headers = {'Content-Type': 'application/json'}
    if token:
        headers['Authorization'] = 'Bearer ' + token
    if ticket:
        headers['X-Asaroton-Support-Ticket'] = ticket
    payload = json.dumps(body).encode() if body is not None else None
    req = Request(s.url + path, data=payload, headers=headers, method=method)
    try:
        response = urlopen(req, timeout=15, context=s.tls_context)
    except HTTPError as e:
        response = e
    with response:
        result = json.load(response)
        if status is None:
            return response.status, result
        assert response.status == status, (method, path, status, response.status, result.get('error'))
    return result


def exercise(backend, binary, base, work):
    with storage_fixture(backend, work) as db:
        with serve(work / 'hs', db.source_url, base or binary) as s:
            operator, admin_token = admin(s)
            target, account_token = s.register('reader')
            elsewhere, other_token = s.register('elsewhere')
            room = request(s, 'POST', API+'/createRoom', account_token,
                           {'name':'Joining diagnostics'})['room_id']
            outside = request(s, 'POST', API+'/createRoom', other_token, {})['room_id']
            devices = request(s,'GET',API+'/devices',account_token)['devices']
        login = '/_synapse/admin/v1/users/' + quote(target, safe='') + '/login'
        with serve(work / 'hs', db.source_url, binary) as s:
            request(s, 'POST', login, status=401)
            request(s, 'POST', login, other_token, {}, status=403)
            req = request(s, 'POST', login, admin_token, {'reason':'Check room membership'},status=202)
            rid = '/'+req['request_id']
            ru = USER + rid
            ro = OP + rid
            assert req['status']=='pending' and req['operator']==operator and 'access_token' not in req
            assert req["review_url"] == s.url + "/_asaroton/client/v1/support/review" + rid
            for lang, title in (("en", "Matrix account support request"), ("nl", "Hulpverzoek voor je Matrix-account")):
                review = Request(req["review_url"], headers={"Accept-Language": lang})
                with urlopen(review, timeout=5) as response:
                    page = response.read().decode()
                    assert title in page and response.headers["Cache-Control"] == "no-store"
                    assert response.headers["Referrer-Policy"] == "no-referrer"
                    assert all(value not in page for value in (operator, target, req["reason"], rid))
                    assert "<script" not in page and "<form" not in page and not response.headers.get("Set-Cookie")
            assert req['scope']==['account_id_and_display_name','joined_room_ids','joined_room_summary']
            assert request(s, 'GET', USER, account_token)['requests'][0] == req
            assert not request(s, 'GET', USER, other_token)['requests']
            request(s,'GET',ru,other_token,status=404)
            request(s,'POST',ru+'/decision',other_token,{'approve':True},status=404)
            request(s,'POST',ro+'/ticket',admin_token,{},status=409)
            request(s,'POST',ru+'/decision',account_token,{},status=400)
            late = request(s,'POST',API+'/login',body={'type':'m.login.password',
                           'identifier':{'type':'m.id.user','user':target},'password':'pwpwpwpw','device_id':'LATE'})
            request(s,'POST',ru+'/decision',late['access_token'],{'approve':True},status=403)
            request(s,'POST',ru+'/decision',account_token,{'approve':True})
            with ThreadPoolExecutor(max_workers=4) as thread:
                attempts=list(thread.map(lambda _:request(s,'POST',ro+'/ticket',admin_token,{},status=None),range(4)))
            assert sorted(status for status,_ in attempts)==[200,409,409,409]
            ticket=next(result['support_ticket'] for status,result in attempts if status==200)
            wrong_admin_session=request(s,'POST',API+'/login',body={'type':'m.login.password',
                           'identifier':{'type':'m.id.user','user':operator},'password':'pwpwpwpw','device_id':'OTHER'})
            request(s,'GET',ro+'/account',wrong_admin_session['access_token'],ticket=ticket,status=404)
            request(s,'GET',ro+'/account',admin_token,status=403)
            request(s,'GET',ro+'/account',admin_token,ticket='asd_'+'a'*40,status=403)
            request(s,'GET',API+'/account/whoami',ticket,status=401)
            request(s,'GET',API+'/devices',ticket,status=401)
            assert request(s,'GET',ro+'/account',admin_token,ticket=ticket)['user_id']==target
            assert request(s,'GET',ro+'/rooms',admin_token,ticket=ticket)['joined_rooms']==[room]
            summary=request(s,'GET',ro+'/rooms/'+quote(room,safe=''),admin_token,ticket=ticket)
            assert summary['name']=='Joining diagnostics' and summary['num_joined_members']==1
            assert set(summary)=={'room_id','room_version','name','num_joined_members'}
            request(s,'GET',ro+'/rooms/'+quote(outside,safe=''),admin_token,ticket=ticket,status=404)
            history=request(s,'GET',ru, account_token)
            assert [r['operation'] for r in history['reads']]==['room_summary','room_summary','rooms','account']
            assert history['reads'][0]['room_id']==outside and ticket not in json.dumps(history)
            current_devices=request(s,'GET',API+'/devices',account_token)['devices']
            assert {d['device_id'] for d in current_devices}=={'LATE',*[d['device_id'] for d in devices]}
        db.snapshot()
        with serve(work/'hs',db.restore('new'),binary) as s:
            restored = request(s, 'GET', ru, account_token)
            assert restored.pop('review_url') == s.url + '/_asaroton/client/v1/support/review' + rid
            assert restored == {key: value for key, value in history.items() if key != 'review_url'}
            assert request(s,'GET',ro+'/rooms',admin_token,ticket=ticket)['joined_rooms']==[room]
            request(s,'DELETE',ru,account_token)
            request(s,'GET',ro+'/account',admin_token,ticket=ticket,status=403)
            closed=request(s,'GET',ro,admin_token)
            assert closed['status']=='revoked' and closed['closed_by']==target
            req=request(s,'POST',login,admin_token,{},status=202)
            refuse=USER+'/'+req['request_id']
            request(s,'POST',refuse+'/decision',account_token,{'approve':False})
            assert request(s,'GET',refuse,account_token)['status']=='declined'
            request(s,'POST',OP+'/'+req['request_id']+'/ticket',admin_token,{},status=409)
            req=request(s,'POST',login,admin_token,{'valid_until_ms':int(time.time()*1000)+400},status=202)
            ticket_path=OP+'/'+req['request_id']
            request(s,'POST',USER+'/'+req['request_id']+'/decision',account_token,{'approve':True})
            short=request(s,'POST',ticket_path+'/ticket',admin_token,{})['support_ticket']
            time.sleep(max(0,(req['expires_ts']-time.time()*1000)/1000)+0.02)
            request(s,'GET',ticket_path+'/account',admin_token,ticket=short,status=403)
            assert request(s,'GET',ticket_path,admin_token)['status']=='expired'
            # A second operator can request access, but losing the real admin role immediately
            # prevents use of the already approved ticket.
            role='/_synapse/admin/v1/users/'+quote(elsewhere,safe='')+'/admin'
            request(s,'PUT',role,admin_token,{'admin':True})
            req=request(s,'POST','/_asaroton/admin/v1/users/'+quote(target,safe='')+'/support',
                        other_token,{},status=202)
            path=OP+'/'+req['request_id']
            request(s,'POST',USER+'/'+req['request_id']+'/decision',account_token,{'approve':True})
            secondary=request(s,'POST',path+'/ticket',other_token,{})['support_ticket']
            assert request(s,'GET',path+'/account',other_token,ticket=secondary)['user_id']==target
            request(s,'PUT',role,admin_token,{'admin':False})
            request(s,'GET',path+'/account',other_token,ticket=secondary,status=403)
            req=Request(s.url+path+'/rooms',method='OPTIONS',headers={
                'Origin':'https://console.invalid','Access-Control-Request-Method':'GET',
                'Access-Control-Request-Headers':'authorization,x-asaroton-support-ticket'})
            with urlopen(req, timeout=15, context=s.tls_context) as response:
                assert response.status==204 and 'x-asaroton-support-ticket' in response.headers['Access-Control-Allow-Headers'].lower()



def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('backend',choices=['postgres','sqlite','mysql'])
    parser.add_argument('binary',type=Path)
    parser.add_argument('--base-binary',type=Path)
    args=parser.parse_args()
    with tempfile.TemporaryDirectory(prefix='asaroton-support-') as name:
        exercise(args.backend,args.binary.resolve(),args.base_binary and args.base_binary.resolve(),Path(name))
    print(args.backend+': support consent, concurrent redemption, scope, revocation, expiry and restored audit passed')


if __name__=='__main__':
    main()
