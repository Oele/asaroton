#!/usr/bin/env python3
"""Convert a filled database from PostgreSQL to SQLite, to MySQL and back.

Starts a private MySQL 8.4 container and makes two databases on the PostgreSQL server of
DATABASE_URL (default: postgres://asaroton:asaroton@localhost/asaroton), which it removes again.
"""

import argparse
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import urllib.parse

# CI invokes this script using Python isolated mode.
sys.path.insert(0, str(Path(__file__).resolve().parent))
from mysql_lab import disposable_mysql

ROOT = Path(__file__).resolve().parents[1]
TEST = 'convert::tests::a_round_trip_through_all_databases'


def main():
    # So that a run that is stopped still removes its databases and container.
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(1))
    server = os.environ.get('DATABASE_URL', 'postgres://asaroton:asaroton@localhost/asaroton')
    names = [f'asaroton_convert_{os.getpid()}_{n}' for n in ('from', 'back')]

    def psql(sql):
        subprocess.run(['psql', '-qX', '-v', 'ON_ERROR_STOP=1', server, '-c', sql], check=True)

    subprocess.run(['cargo', 'test', '--locked', '--no-run', '-p', 'asaroton-store', '--lib',
                    '--features', 'sqlite,mysql'], cwd=ROOT, check=True)
    with tempfile.TemporaryDirectory(prefix='asaroton-mysql-') as work:
        with disposable_mysql(Path(work)) as db:
            db.sql('CREATE DATABASE asaroton_convert_test')
            try:
                for name in names:
                    psql(f'CREATE DATABASE {name}')
                parsed = urllib.parse.urlsplit(server)
                urls = [parsed._replace(path=f'/{name}').geturl() for name in names]
                env = dict(os.environ, ASAROTON_CONVERT_TEST_MYSQL=db.url('asaroton_convert_test'),
                           ASAROTON_CONVERT_TEST_POSTGRES=urls[0],
                           ASAROTON_CONVERT_TEST_POSTGRES_BACK=urls[1])
                result = subprocess.run(
                    ['cargo', 'test', '--locked', '-p', 'asaroton-store', '--lib', '--features',
                     'sqlite,mysql', '--', '--ignored', '--exact', TEST],
                    cwd=ROOT, env=env, stdout=subprocess.PIPE, text=True, timeout=300)
                print(result.stdout, end='')
                if result.returncode or f'test {TEST} ... ok' not in result.stdout:
                    return 1
            finally:
                for name in names:
                    psql(f'DROP DATABASE IF EXISTS {name} WITH (FORCE)')
    return 0


if __name__ == '__main__':
    # Takes no options, but --help must not start it.
    argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter).parse_args()
    sys.exit(main())
