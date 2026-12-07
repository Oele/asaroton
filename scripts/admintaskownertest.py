#!/usr/bin/env python3
"""Exercise live and interrupted operator jobs with two processes sharing an isolated database."""
import argparse
import os
import shutil
import signal
import sqlite3
import tempfile
import time
from pathlib import Path
from urllib.parse import quote

from adminbackgroundtest import run_sql
from adminexperimentaltest import serve
from fedlab import wait_for
from roomadminfedtest import API, admin, ok
from storage_upgrade_backends import storage_fixture


def exercise(work, binary, backend, db):
    url = db.source_url

    def sql(statement):
        return run_sql(backend, db, 'source', statement)

    home = work / 'first'
    sibling = work / 'shared'
    clone = work / 'copy'
    sibling.mkdir()
    clone.mkdir()
    (sibling / 'data').symlink_to(home / 'data', target_is_directory=True)
    with serve(home, url, binary) as first:
        operator, token = admin(first)
        legacy_id = 'e' * 32
        sql("INSERT INTO admin_room_tasks(task_id, room_id, active_room, action, status, updated_ms) "
            f"VALUES('{legacy_id}', '!legacy:feature.test', '!legacy:feature.test', 'shutdown', 'active', 0)")
        room = ok(first, 'POST', API + '/createRoom', {'preset': 'public_chat'}, token)['room_id']
        roomurl = '/rooms/' + quote(room, safe='')
        for i in range(24):
            _, login = first.register(f'member{i}')
            ok(first, 'POST', API + roomurl + '/join', {}, login)
        shutdown = '/_synapse/admin/v2' + roomurl
        opts = {'purge': False, 'block': False, 'new_room_user_id': operator}
        job = ok(first, 'DELETE', shutdown, opts, token)['delete_id']
        status_url = '/_synapse/admin/v2/rooms/delete_status/' + job
        # Freeze the worker only after committing its claim and outside any SQLite write.
        # This leaves the journal, database and second process fully operational.
        def freeze():
            first.proc.send_signal(signal.SIGSTOP)
            paused_pid, _ = os.waitpid(first.proc.pid, os.WUNTRACED)
            assert paused_pid == first.proc.pid
        if backend == 'sqlite':
            with sqlite3.connect(db.backend.path('source')) as raw:
                raw.execute('BEGIN IMMEDIATE')
                freeze()
        else:
            freeze()
        try:
            assert sql(f"SELECT status FROM admin_room_tasks WHERE task_id='{job}'") == 'active'
            shutil.copytree(home / 'data', clone / 'data')
            with serve(sibling, url, binary) as shared, serve(clone, url, binary) as copied:
                def status(server):
                    return ok(server, 'GET', status_url, token=token)['status']
                for peer in (shared, copied):
                    assert status(peer) == 'active'
                    assert peer.req('DELETE', shutdown, opts, token)[0] == 400
                    assert peer.req('POST', '/_synapse/admin/v1/purge_history/' + quote(room, safe=''),
                                    {'purge_up_to_ts': int(time.time() * 1000)}, token)[0] == 400
                # A crash releases only the original file's lock. A copied data directory
                # cannot recover this job, even when both services use the very same database.
                first.proc.kill()
                first.proc.wait()
                with serve(clone, url, binary) as restarted_copy:
                    assert status(restarted_copy) == 'active'
                with serve(home, url, binary) as restarted:
                    result = ok(restarted, 'GET', status_url, token=token)
                    assert result['status'] == 'failed' and 'earlier' in result['error'].lower(), result
                    prior_count = sql('SELECT COUNT(*) FROM rooms')
                    retry = ok(restarted, 'DELETE', shutdown, {'block': False, 'purge': False}, token)['delete_id']
                    retry_status = '/_synapse/admin/v2/rooms/delete_status/' + retry
                    assert wait_for(lambda: ok(restarted, 'GET', retry_status, token=token)['status'] == 'complete', 15)
                    assert status(shared) == 'failed'
                    assert sql('SELECT COUNT(*) FROM rooms') == prior_count
                    before = ok(restarted, 'GET', retry_status, token=token)
                with serve(home, url, binary) as again:
                    assert ok(again, 'GET', retry_status, token=token) == before
                    assert status(again) == 'failed'
                    assert ok(again, 'GET', '/_synapse/admin/v2/rooms/delete_status/' + legacy_id, token=token)['status'] == 'active'
        finally:
            if first.proc.poll() is None:
                first.proc.kill()
                first.proc.wait()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('backend', choices=['postgres', 'sqlite', 'mysql'])
    parser.add_argument('binary', type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix='asaroton-task-claim-') as name:
        work = Path(name)
        with storage_fixture(args.backend, work) as db:
            exercise(work, args.binary.resolve(), args.backend, db)
    print(args.backend + ': Live shutdown retains its claim across shared and copied data directories; a real worker crash is recovered once, without replay or alteration of terminal results.')
