"""Disposable, socket-only Oracle MySQL lab shared by the storage and Matrix tests.

`scripts/mysql_lab.py shared` starts one such server for a batch of lab scripts run with
ASAROTON_LAB_BACKEND=mysql (scripts/fedlab.py): it prints the environment that points the
scripts at it, then keeps the server until it gets SIGTERM, SIGINT or SIGHUP.
"""
import contextlib
import hashlib
import os
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from urllib.parse import quote

# Where the server's socket is inside the container.
CONTAINER_SOCKET = '/run/asaroton-ci/mysql.sock'


class Mysql:
    def __init__(self, client_prefix, client_socket, host_socket):
        self.prefix = client_prefix
        self.options = ['--no-defaults', '--protocol=SOCKET', '--user=root', f'--socket={client_socket}']
        self.socket = quote(str(host_socket), safe='')

    def url(self, db):
        return f'mysql://root@localhost/{db}?socket={self.socket}&ssl-mode=DISABLED'

    def command(self, program, *args):
        return [*self.prefix, program, *self.options, *args]

    def sql(self, sql):
        return subprocess.check_output(self.command('mysql', '-N', '-B', '-e', sql), text=True).strip()

    def rows(self, db):
        data = subprocess.check_output(self.command(
            'mysqldump', '--single-transaction', '--hex-blob', '--compact', '--skip-dump-date',
            '--set-gtid-purged=OFF', '--no-create-info', '--skip-triggers', '--skip-extended-insert', db,
        ))
        rows = sorted(row for row in data.splitlines() if row.startswith(b'INSERT INTO '))
        return len(rows), hashlib.sha256(b'\n'.join(rows)).digest()

    def restore(self, source, target, *, archive=None):
        self.sql(f'CREATE DATABASE `{target}`')
        with (tempfile.TemporaryFile() if archive is None else archive.open('x+b')) as dump:
            subprocess.run(self.command('mysqldump', '--single-transaction', '--quick', '--hex-blob',
                                        '--set-gtid-purged=OFF', source), stdout=dump, check=True)
            dump.seek(0)
            # mysql can echo an entire failing INSERT, including private fixture keys.
            result = subprocess.run(self.command('mysql', target), stdin=dump, stderr=subprocess.PIPE)
            if result.returncode:
                raise RuntimeError(f'mysql failed restoring {target}, exit {result.returncode}')
        original = self.rows(source)
        if original != self.rows(target) or original[0] == 0:
            raise RuntimeError(f'restored rows differ or fixture is empty: {source}')
        return original


def _wait_for_mysql(db):
    """Share one deadline across the entrypoint check, SQL probe and retry delays."""
    deadline = time.monotonic() + 120
    message = 'private MySQL service did not become ready in 120 seconds'

    def remaining():
        seconds = deadline - time.monotonic()
        if seconds <= 0:
            raise RuntimeError(message)
        return seconds

    try:
        while True:
            # The entrypoint runs a temporary server to initialize the data. Wait
            # for the final mysqld to replace PID 1 before contacting its socket.
            pid1 = subprocess.check_output([*db.prefix, 'cat', '/proc/1/comm'],
                                           text=True, timeout=remaining()).strip()
            if pid1 == 'mysqld':
                ready = subprocess.run(db.command('mysql', '-e', 'SELECT 1'),
                                       capture_output=True, timeout=remaining())
                if ready.returncode == 0:
                    remaining()  # Process startup can take us past the deadline.
                    return
            time.sleep(min(0.5, remaining()))
    except subprocess.TimeoutExpired as error:
        raise RuntimeError(message) from error


@contextlib.contextmanager
def disposable_mysql(work, *server_options):
    """A fresh MySQL 8.4 server in a container, its socket under `work`; `server_options`
    are added to mysqld's command line."""
    socket_dir = work / 'socket'
    socket_dir.mkdir()
    # The container's mysql UID needs to create its socket; the enclosing
    # TemporaryDirectory is private to the invoking user.
    socket_dir.chmod(0o777)
    container = subprocess.check_output([
        'docker', 'run', '--detach', '--rm', '--network=none',
        '--mount', f'type=bind,source={socket_dir},target=/run/asaroton-ci',
        '--env', 'MYSQL_ALLOW_EMPTY_PASSWORD=yes', 'mysql:8.4',
        '--skip-networking', '--mysqlx=OFF', f'--socket={CONTAINER_SOCKET}', *server_options,
    ], text=True).strip()
    try:
        db = Mysql(_exec_prefix(container), CONTAINER_SOCKET, socket_dir / 'mysql.sock')
        db.container = container
        _wait_for_mysql(db)
        yield db
    finally:
        subprocess.run(['docker', 'rm', '--force', '--volumes', container], check=True,
                       stdout=subprocess.DEVNULL)


def _exec_prefix(container):
    return ['docker', 'exec', '-i', container]


def shared_mysql():
    """The server that `mysql_lab.py shared` named in the environment, or None."""
    container = os.environ.get('ASAROTON_LAB_MYSQL_CONTAINER')
    socket = os.environ.get('ASAROTON_LAB_MYSQL_SOCKET')
    if not container and not socket:
        return None
    if not container or not socket:
        raise SystemExit('set both ASAROTON_LAB_MYSQL_CONTAINER and ASAROTON_LAB_MYSQL_SOCKET, or neither')
    return Mysql(_exec_prefix(container), CONTAINER_SOCKET, socket)


def serve_shared():
    """Start a server for a batch of lab scripts, print its environment, keep it until a
    signal. Each lab server keeps up to 32 connections, so allow many. Nothing here has to
    outlive a crash of the machine, and every lab server first makes some 90 tables: without
    waiting for the disk that takes seconds instead of most of a minute."""
    stop = []
    for signum in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
        signal.signal(signum, lambda *_: stop.append(True))
    with tempfile.TemporaryDirectory(prefix='asaroton-lab-mysql-') as work, \
            disposable_mysql(Path(work), '--max-connections=2000', '--innodb-flush-method=nosync',
                             '--innodb-doublewrite=OFF', '--innodb-flush-log-at-trx-commit=2',
                             '--skip-log-bin') as db:
        print(f'ASAROTON_LAB_MYSQL_CONTAINER={db.container}')
        print(f'ASAROTON_LAB_MYSQL_SOCKET={Path(work) / "socket" / "mysql.sock"}', flush=True)
        while not stop:
            signal.pause()


if __name__ == '__main__':
    if sys.argv[1:] != ['shared']:
        sys.exit('usage: scripts/mysql_lab.py shared')
    serve_shared()
