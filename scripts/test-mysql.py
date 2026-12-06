#!/usr/bin/env python3
"""Run the MySQL fixtures against a fresh, socket-only Oracle MySQL 8.4 container."""

import contextlib
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import time
from urllib.parse import quote

ROOT = Path(__file__).resolve().parents[1]
# Each fixture guards its exact database name. The flag marks fixtures that can
# verify their own persisted state a second time after a native dump and restore.
STORE_TESTS = {
    "mysql::account_data::tests::account_data_and_stream_publication": ("account_data", False),
    "mysql::account_email::tests::account_email_survives_reopen": ("account_email", True),
    "mysql::accounts::tests::account_creation_and_password_credentials": ("accounts", False),
    "mysql::auth_rechecks::tests::pending_events_and_consumers_survive_reopen": ("pending", True),
    "mysql::delayed_events::tests::delayed_events_survive_reopen": ("delayed_events", True),
    "mysql::device_keys::tests::device_keys_survive_reopen": ("device_keys", True),
    "mysql::device_lists::tests::device_lists_survive_reopen": ("device_lists", True),
    "mysql::device_settings::tests::sync_inbox_and_device_settings_survive_reopen": ("device_settings", True),
    "mysql::event_graph::tests::federation_graph_survives_reopen": ("event_graph", True),
    "mysql::event_reads::tests::event_pages_and_lookups_survive_reopen": ("event_reads", True),
    "mysql::events::history_tests::outliers_promotions_and_reserved_backfill_survive_reopen": ("history", True),
    "mysql::events::tests::graph_room_identity_and_missing_predecessors": ("graph", False),
    "mysql::external_identities::tests::external_identities_survive_reopen": ("external_identities", True),
    "mysql::federation::tests::queues_and_federation_state_survive_reopen": ("federation", True),
    "mysql::key_backup::tests::key_backup_survives_reopen": ("key_backup", True),
    "mysql::media::tests::media_metadata_survives_reopen": ("media", True),
    "mysql::memberships::tests::memberships_and_changes_survive_reopen": ("memberships", True),
    "mysql::oauth::tests::oauth_entries_survive_reopen": ("oauth_kv", True),
    "mysql::one_time_keys::tests::claims_and_fallback_survive_reopen": ("", False),
    "mysql::receipts::tests::receipt_publication_and_reads_survive_reopen": ("receipts", True),
    "mysql::registration::tests::registration_evidence_survives_reopen": ("registration", True),
    "mysql::relations::tests::relations_and_threads_survive_reopen": ("relations", True),
    "mysql::room_directory::tests::directory_and_purge_survive_reopen": ("directory", True),
    "mysql::rooms::tests::room_metadata_and_aliases_survive_reopen": ("rooms", False),
    "mysql::rtc::tests::rtc_state_survives_reopen": ("rtc", True),
    "mysql::search::tests::event_search_survives_upgrade_and_restore": ("search", True),
    "mysql::search_index::tests::legacy_search_documents_and_backfill_survive_reopen": ("search_index", True),
    "mysql::session_refresh::tests::rotation_retries_and_acknowledgement_are_atomic": ("refresh", False),
    "mysql::sessions::tests::classic_sessions_are_atomic_and_survive_reopen": ("sessions", False),
    "mysql::sessions::tests::oauth_sessions_survive_reopen": ("oauth_sessions", True),
    "mysql::state::tests::deep_branches_and_exact_state_keys": ("state", False),
    "mysql::sticky::tests::sticky_and_event_updates_survive_reopen": ("sticky", True),
    "mysql::tests::signing_key_store_and_migration_recovery": ("", False),
    "mysql::thread_subscriptions::tests::thread_subscriptions_survive_reopen": ("thread_subscriptions", True),
    "mysql::threepids::tests::threepid_sessions_survive_reopen": ("threepids", True),
    "mysql::timeline_tests::signed_timeline_is_atomic_and_survives_reopen": ("timeline", True),
    "mysql::to_device::tests::to_device_delivery_survives_reopen": ("to_device", True),
    "mysql::transactions::tests::transaction_mappings_survive_reopen": ("txns", True),
    "mysql::user_lifecycle::tests::account_lifecycle_survives_reopen": ("user_lifecycle", True),
}
REGISTRATION_CLI = 'invitation_cli_and_password_session_survive_reopen'


def build_binaries():
    messages = subprocess.check_output([
        'cargo', 'test', '--locked', '--no-run', '--message-format=json-render-diagnostics',
        '-p', 'asaroton-store', '-p', 'asaroton', '--features', 'asaroton/mysql-pilot',
        '--lib', '--test', 'mysql_registration_cli',
    ], cwd=ROOT, text=True)
    binaries = {}
    for line in messages.splitlines():
        item = json.loads(line)
        if item['reason'] == 'compiler-artifact' and item.get('executable'):
            binaries[item['target']['name']] = item['executable']
    return binaries['asaroton'], binaries['asaroton_store'], binaries['mysql_registration_cli']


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

    def restore(self, source, target):
        self.sql(f'CREATE DATABASE `{target}`')
        with tempfile.TemporaryFile() as dump:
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


@contextlib.contextmanager
def disposable_mysql(work):
    socket_dir = work / 'socket'
    socket_dir.mkdir()
    # The container's mysql UID needs to create its socket; the enclosing
    # TemporaryDirectory is private to the invoking user.
    socket_dir.chmod(0o777)
    socket = '/run/asaroton-ci/mysql.sock'
    container = subprocess.check_output([
        'docker', 'run', '--detach', '--rm', '--network=none',
        '--mount', f'type=bind,source={socket_dir},target=/run/asaroton-ci',
        '--env', 'MYSQL_ALLOW_EMPTY_PASSWORD=yes', 'mysql:8.4',
        '--skip-networking', '--mysqlx=OFF', f'--socket={socket}',
    ], text=True).strip()
    try:
        prefix = ['docker', 'exec', '-i', container]
        db = Mysql(prefix, socket, socket_dir / 'mysql.sock')
        # The entrypoint runs a temporary server to initialize the data. Wait
        # for the final mysqld to replace PID 1 before contacting its socket.
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            pid1 = subprocess.check_output([*prefix, 'cat', '/proc/1/comm'], text=True).strip()
            if pid1 == 'mysqld':
                ready = subprocess.run(db.command('mysql', '-e', 'SELECT 1'), capture_output=True)
                if ready.returncode == 0:
                    break
            time.sleep(0.5)
        else:
            raise RuntimeError('private MySQL service did not become ready in 120 seconds')
        yield db
    finally:
        subprocess.run(['docker', 'rm', '--force', '--volumes', container], check=True,
                       stdout=subprocess.DEVNULL)


def exact_test(binary, name, env):
    print(f'  {name}', flush=True)
    command = [binary, '--ignored', '--exact', name, '--format', 'pretty', '--color', 'never']
    result = subprocess.run(command, env=env, stdout=subprocess.PIPE, text=True, timeout=180)
    if result.returncode or f'test {name} ... ok' not in result.stdout.splitlines():
        print(result.stdout, flush=True)
        raise RuntimeError(f'{name} did not run and pass')


def exercise(db, work, binary, store_tests, registration):
    version, engine = db.sql('SELECT VERSION(), @@default_storage_engine').split('\t')
    if not version.startswith('8.4.') or engine != 'InnoDB':
        raise RuntimeError(f'expected MySQL 8.4 and InnoDB, found {version} and {engine}')
    print(f'Oracle MySQL {version}, {engine}', flush=True)
    env = {k: v for k, v in os.environ.items() if not k.startswith('ASAROTON_MYSQL_')}
    env.update(RUST_LOG='off', ASAROTON_MYSQL_TEST_CLI=str(binary))
    files = sorted((ROOT / 'crates/asaroton-store/migrations-mysql').glob('*.sql'))
    expected = ','.join(str(int(file.name.split('_', 1)[0])) for file in files)
    manifest = subprocess.check_output([binary, 'migration-versions', '--database', 'mysql'], env=env, text=True)
    if not expected or manifest.strip() != expected:
        raise RuntimeError('CLI manifest differs from the checked-in MySQL migrations')

    def cli(database, action):
        config = work / 'asaroton.toml'
        config.write_text(f'server_name = "ci.example.test"\ndatabase_url = "{db.url(database)}"\n')
        return subprocess.check_output([binary, '--config', config, action], env=env)

    source = 'asaroton_cli_identity_test'
    target = 'asaroton_cli_identity_restored_test'
    db.sql(f'CREATE DATABASE {source}')
    cli(source, 'migrate')
    identity = cli(source, 'show-key')
    if not re.fullmatch(rb'ed25519:[A-Za-z0-9_=-]+ [A-Za-z0-9+/]{43}\n', identity):
        raise RuntimeError('show-key did not return one public Ed25519 identity')
    db.restore(source, target)
    if cli(target, 'show-key') != identity:
        raise RuntimeError('public identity changed after restore')

    listing = subprocess.check_output([store_tests, 'mysql::', '--ignored', '--list'], text=True)
    discovered = {line.removesuffix(': test') for line in listing.splitlines() if line.endswith(': test')}
    if discovered != STORE_TESTS.keys():
        raise RuntimeError(f'update the MySQL fixture inventory: {sorted(discovered ^ STORE_TESTS.keys())}')

    tests = [(store_tests, name, tag, tag.upper() if has_reader else None)
             for name, (tag, has_reader) in STORE_TESTS.items()]
    tests.append((registration, REGISTRATION_CLI, 'cli_registration', 'CLI'))
    for executable, name, tag, restore_flag in tests:
        base = f'asaroton_{tag}' if tag else 'asaroton'
        original, restored = f'{base}_test', f'{base}_restored_test'
        # Some fixtures require the same exact schema name. CREATE must succeed
        # on its own and the pair is removed only after checking its restore.
        db.sql(f'CREATE DATABASE `{original}`')
        exact_test(executable, name, dict(env, ASAROTON_MYSQL_TEST_URL=db.url(original)))
        snapshot = db.restore(original, restored)
        if restore_flag:
            flags = dict(env, ASAROTON_MYSQL_TEST_URL=db.url(restored))
            flags['ASAROTON_MYSQL_VERIFY_RESTORED_' + restore_flag] = '1'
            exact_test(executable, name, flags)
            if db.rows(restored) != snapshot:
                raise RuntimeError(f'{name} changed restored rows')
        db.sql(f'DROP DATABASE `{restored}`; DROP DATABASE `{original}`')
    print(f'Passed {len(STORE_TESTS)} store fixtures and the registration CLI fixture with native restores.')


def main():
    binaries = build_binaries()
    with tempfile.TemporaryDirectory(prefix='asaroton-mysql-') as name:
        work = Path(name)
        with disposable_mysql(work) as db:
            exercise(db, work, *binaries)


if __name__ == '__main__':
    main()
