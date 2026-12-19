#!/usr/bin/env python3
"""Check durable administrator maintenance and actual directory/planner work on one database engine."""
import argparse
import sqlite3
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import quote

from adminexperimentaltest import serve
from fedlab import database_url
from roomadminfedtest import API, admin, ok
from storage_upgrade_backends import postgres_command, storage_fixture


BASE = '/_synapse/admin/v1/background_updates/'
DIRECTORY = 'regenerate_directory'
STATS = 'populate_stats_process_rooms'


def wait_for(read, predicate):
    until = time.monotonic() + 60
    while time.monotonic() < until:
        result = read()
        if predicate(result):
            return result
        time.sleep(0.005)
    raise AssertionError(f'background worker timed out: {result}')


def run_sql(backend, fixture, label, query):
    """Use only the database allocated by storage_fixture for this test."""
    b = fixture.backend
    if backend == 'sqlite':
        with sqlite3.connect(b.path(label)) as con:
            row = con.execute(query).fetchone()
            return str(row[0]) if row else ''
    if backend == 'mysql':
        return b.db.sql(f'USE upgrade_{label}; '+query).strip()
    url = database_url(b.prefix+'_'+label)
    return postgres_command('read test maintenance statistics','psql','-XAt',url,'-c',query).decode().strip()


def status(server, admin_token):
    return ok(server,'GET',BASE+'status',token=admin_token)


def job(server, admin_token, name):
    return next(j for j in status(server,admin_token)['jobs'] if j['job_name']==name)


def scenario(backend, old_binary, candidate, directory):
    with storage_fixture(backend,directory) as fixture:
        def update_profile(value):
            # Synthetic data only. Change the searchable projection independently of the signed
            # member event to prove that verification actually compares the live directory.
            run_sql(backend,fixture,'new',"UPDATE room_memberships SET display_name='"+value+
                    "' WHERE user_id='@reader:feature.test' AND membership='join'")

        with serve(directory/'hs',fixture.source_url,old_binary or candidate) as s:
            _, operator = admin(s)
            reader, token = s.register('reader')
            _, observer = s.register('observer')
            ok(s,'PUT',API+'/profile/'+quote(reader,safe='')+'/displayname',{'displayname':'Visible Reader'},token)
            room = ok(s,'POST',API+'/createRoom',{'invite':[reader]},observer)['room_id']
            ok(s,'POST',API+'/join/'+quote(room,safe=''),{},token)
            for i in range(320):
                s.message(observer,room,'position '+str(i))
        with serve(directory/'hs',fixture.source_url,candidate) as s:
            assert ok(s,'GET',BASE+'enabled',token=operator)=={'enabled':True}
            for method, path, body in [('GET','status',None),('GET','enabled',None),
                                       ('POST','enabled',{'enabled':False}),('POST','start_job',{'job_name':DIRECTORY})]:
                assert s.req(method,BASE+path,body,token)[0]==403
                assert s.req(method,BASE+path,body)[0]==401
            assert s.req('POST',BASE+'enabled',{'enabled':1},operator)[0]==400
            assert s.req('POST',BASE+'start_job',{'job_name':'unknown'},operator)[0]==400
            assert ok(s,'POST',BASE+'enabled',{'enabled':False},operator)=={'enabled':False}
            request = lambda _:s.req('POST',BASE+'start_job',{'job_name':STATS},operator)[0]
            with ThreadPoolExecutor(max_workers=4) as pool:
                assert sorted(pool.map(request,range(4)))==[200,400,400,400]
            ok(s,'POST',BASE+'start_job',{'job_name':DIRECTORY},operator)
            assert job(s,operator,DIRECTORY)['phase']=='queued'
        fixture.snapshot()
        restored=fixture.restore('new')
        with serve(directory/'hs',restored,candidate) as s:
            before=status(s,operator)
            assert not before['enabled'] and before['current_updates']=={}
            assert all(j['phase']=='queued' and j['item_count']==0 for j in before['jobs'] if j['job_name'] in [DIRECTORY,STATS])
            ok(s,'POST',BASE+'enabled',{},operator)
            progress=wait_for(lambda:status(s,operator),lambda v:any(u['name']==DIRECTORY for u in v['current_updates'].values()))
            assert next(iter(progress['current_updates'].values()))['total_duration_ms']>=1
            ok(s,'POST',BASE+'enabled',{'enabled':False},operator)
            stopped=job(s,operator,DIRECTORY)
            assert 0<stopped['cursor_pos']<stopped['end_pos']
            time.sleep(.12)
            assert stopped==job(s,operator,DIRECTORY)
        joined_entries=int(run_sql(backend,fixture,'new',"SELECT COUNT(*) FROM room_memberships WHERE membership='join'"))
        with serve(directory/'hs',restored,candidate) as s, serve(directory/'second',restored,candidate) as second:
            assert stopped==job(s,operator,DIRECTORY)
            with ThreadPoolExecutor(max_workers=2) as pool:
                list(pool.map(lambda server:ok(server,'POST',BASE+'enabled',{'enabled':True},operator), [s,second]))
            done=wait_for(lambda:job(s,operator,DIRECTORY),lambda j:j['phase']=='complete')
            assert done['item_count']==joined_entries and done['mismatches']==0
            stats=job(s,operator,STATS)
            assert stats['phase']=='complete' and stats['item_count']==stats['end_pos']==(8 if backend=='postgres' else 4)
            assert status(s,operator)['current_updates']=={}
            search=ok(s,'POST',API+'/user_directory/search',{'search_term':'Visible Reader'},observer)
            assert [r['user_id'] for r in search['results']]==[reader]
            if backend=='sqlite':
                proof="SELECT COUNT(*) FROM sqlite_stat1 WHERE tbl='room_memberships'"
            elif backend=='postgres':
                proof="SELECT COUNT(*) FROM pg_stats WHERE schemaname=current_schema() AND tablename='room_memberships'"
            else:
                proof="SELECT COUNT(*) FROM mysql.innodb_table_stats WHERE database_name=DATABASE() AND table_name='room_memberships'"
            assert int(run_sql(backend,fixture,'new',proof))>0
        member_columns=['event_pk','room_pk'] if backend=='mysql' else ['event_id','room_id']
        stable_columns=member_columns+['stream_ordering','forgotten','sender','membership','user_id']
        member_query=" FROM room_memberships WHERE user_id='@reader:feature.test'"
        def fingerprint():
            return [run_sql(backend,fixture,'new','SELECT '+c+member_query) for c in stable_columns]
        # The repaired projection is read from the database: the directory lists a local user
        # under the profile's name and picture, not the member event's (#435).
        def projection(column):
            return run_sql(backend,fixture,'new','SELECT '+column+member_query+" AND membership='join'")
        # Exercise retention of a nondefault flag on this synthetic row. Search visibility
        # in this test comes from the observer's own joined-room list.
        run_sql(backend,fixture,'new',"UPDATE room_memberships SET forgotten=TRUE WHERE user_id='@reader:feature.test'")
        signed_identity=fingerprint()
        update_profile('Stale projection')
        run_sql(backend,fixture,'new',"UPDATE room_memberships SET avatar_url='mxc://feature.test/stale' WHERE user_id='@reader:feature.test'")
        assert projection('display_name')=='Stale projection'
        with serve(directory/'hs',restored,candidate) as s:
            search=lambda term:ok(s,'POST',API+'/user_directory/search',{'search_term':term},observer)['results']
            assert not search('Stale projection')
            ok(s,'POST',BASE+'start_job',{'job_name':DIRECTORY},operator)
            fixed=wait_for(lambda:job(s,operator,DIRECTORY),lambda v:v['phase'] in ['complete','failed'])
            assert fixed['phase']=='complete' and fixed['repaired']==1 and fixed['mismatches']==0, fixed
            assert not search('Stale projection')
            visible=search('Visible Reader')
            assert len(visible)==1 and visible[0]['user_id']==reader and not visible[0].get('avatar_url')
            assert signed_identity==fingerprint()
        assert projection('display_name')=='Visible Reader', projection('display_name')
        assert projection('avatar_url') in ('', 'None', 'NULL'), projection('avatar_url')
        run_sql(backend,fixture,'new',"UPDATE room_memberships SET forgotten=FALSE WHERE user_id='@reader:feature.test'")
        update_profile('Stale once more')
        with serve(directory/'hs',restored,candidate) as s:
            # Race an ordinary user profile change (and the resulting membership event) against
            # maintenance. A checkpoint may repair the older version only while it is current.
            request_job=lambda:ok(s,'POST',BASE+'start_job',{'job_name':DIRECTORY},operator)
            update=lambda:ok(s,'PUT',API+'/profile/'+quote(reader,safe='')+'/displayname',
                             {'displayname':'New current identity'},token)
            with ThreadPoolExecutor(max_workers=2) as pool:
                changes=[pool.submit(request_job),pool.submit(update)]
                for change in changes:
                    change.result()
            settled=wait_for(lambda:job(s,operator,DIRECTORY),lambda v:v['phase'] in ['complete','failed'])
            assert settled['phase']=='complete' and settled['mismatches']==0
            found=ok(s,'POST',API+'/user_directory/search',{'search_term':'New current identity'},observer)['results']
            assert len(found)==1 and found[0]['user_id']==reader
        # The repair never put the older name back over the newer one.
        assert projection('display_name')=='New current identity', projection('display_name')
        # A conflicting membership status requires more than a profile repair.
        run_sql(backend,fixture,'new',"UPDATE room_memberships SET membership='leave' WHERE user_id='@reader:feature.test'")
        with serve(directory/'hs',restored,candidate) as s:
            ok(s,'POST',BASE+'start_job',{'job_name':DIRECTORY},operator)
            failed=wait_for(lambda:job(s,operator,DIRECTORY),lambda v:v['phase'] in ['complete','failed'])
            assert failed['phase']=='failed' and failed['repaired']==0 and failed['mismatches']==1
            assert run_sql(backend,fixture,'new','SELECT membership'+member_query)=='leave'



def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('backend',choices=['postgres','sqlite','mysql'])
    parser.add_argument('binary',type=Path)
    parser.add_argument('--base-binary',type=Path)
    args=parser.parse_args()
    with tempfile.TemporaryDirectory(prefix='asaroton-background-') as name:
        scenario(args.backend,args.base_binary and args.base_binary.resolve(),args.binary.resolve(),Path(name))
    print(args.backend+': durable queue, concurrent workers, planner statistics, directory repair and membership guards passed')


if __name__=='__main__':
    main()
