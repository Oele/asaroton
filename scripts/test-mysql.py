#!/usr/bin/env python3
"""Run the MySQL fixtures against a fresh, socket-only Oracle MySQL 8.4 container."""

import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

# CI invokes this script using Python isolated mode.
sys.path.insert(0, str(Path(__file__).resolve().parent))
from mysql_lab import disposable_mysql

ROOT = Path(__file__).resolve().parents[1]
# Each fixture guards its exact database name. The flag marks fixtures that can
# verify their own persisted state a second time after a native dump and restore.
STORE_TESTS = {
    "mysql::account_data::tests::account_data_and_stream_publication": ("account_data", False),
    "mysql::account_email::tests::account_email_survives_reopen": ("account_email", True),
    "mysql::account_email::tests::an_address_is_the_same_in_whatever_case": ("email_in_any_case", False),
    "mysql::accounts::tests::account_creation_and_password_credentials": ("accounts", False),
    "mysql::auth_rechecks::tests::no_room_or_server_takes_the_whole_list": ("awaiting", False),
    "mysql::auth_rechecks::tests::pending_events_and_consumers_survive_reopen": ("pending", True),
    "mysql::delayed_events::tests::delayed_events_survive_reopen": ("delayed_events", True),
    "mysql::device_keys::tests::device_keys_survive_reopen": ("device_keys", True),
    "mysql::device_keys::tests::the_keys_of_users_are_read_and_changed_together": ("user_keys", False),
    "mysql::device_lists::tests::device_lists_survive_reopen": ("device_lists", True),
    "mysql::device_lists::tests::of_old_device_list_changes_the_last_ones_stay": ("old_changes", False),
    "mysql::device_settings::tests::sync_inbox_and_device_settings_survive_reopen": ("device_settings", True),
    "mysql::event_graph::tests::federation_graph_survives_reopen": ("event_graph", True),
    "mysql::event_reads::tests::a_deleted_room_is_gone_before_its_events_are": ("leaving_room", False),
    "mysql::event_reads::tests::a_deleted_room_leaves_its_users_the_event_they_left_with": ("gone_rooms", False),
    "mysql::event_reads::tests::an_event_is_stored_the_same_in_both_forms": ("event_forms", False),
    "mysql::event_reads::tests::event_pages_and_lookups_survive_reopen": ("event_reads", True),
    "mysql::event_reads::tests::what_this_server_owes_the_others": ("own_events", False),
    "mysql::events::history_tests::outliers_promotions_and_reserved_backfill_survive_reopen": ("history", True),
    "mysql::events::tests::graph_room_identity_and_missing_predecessors": ("graph", False),
    "mysql::external_identities::tests::external_identities_survive_reopen": ("external_identities", True),
    "mysql::federation::tests::old_results_of_discovery_are_forgotten": ("discovery", False),
    "mysql::federation::tests::queues_and_federation_state_survive_reopen": ("federation", True),
    "mysql::key_backup::tests::key_backup_survives_reopen": ("key_backup", True),
    "mysql::media::tests::a_file_deleted_in_quarantine_leaves_its_content_there": ("media_deleted", False),
    "mysql::media::tests::an_upload_is_never_among_the_copies_to_remove": ("media_copies", False),
    "mysql::media::tests::media_metadata_survives_reopen": ("media", True),
    "mysql::media::tests::the_quarantine_of_a_room_is_lifted_from_what_it_put_there": ("media_room", False),
    "mysql::memberships::tests::memberships_and_changes_survive_reopen": ("memberships", True),
    "mysql::memberships::tests::who_is_put_out_of_a_room_has_left_it": ("departures", False),
    "mysql::oauth::tests::oauth_entries_survive_reopen": ("oauth_kv", True),
    "mysql::oauth::tests::the_devices_of_an_account_come_with_their_apps": ("oauth_devices", False),
    "mysql::one_time_keys::tests::claims_and_fallback_survive_reopen": ("", False),
    "mysql::receipts::tests::a_receipt_only_goes_forward": ("receipts_forward", False),
    "mysql::receipts::tests::receipt_publication_and_reads_survive_reopen": ("receipts", True),
    "mysql::redactions::tests::an_event_and_its_redaction_meet_in_any_order": ("redactions", False),
    "mysql::registration::tests::a_database_is_for_one_server": ("whose_database", False),
    "mysql::registration::tests::a_guest_becomes_an_ordinary_user": ("guest_upgrade", False),
    "mysql::registration::tests::an_account_becomes_the_servers_own_while_nobody_has_it": ("servers_own", False),
    "mysql::registration::tests::registration_evidence_survives_reopen": ("registration", True),
    "mysql::relations::tests::a_page_has_what_lies_between_its_ends": ("pages", False),
    "mysql::relations::tests::an_event_that_gets_its_place_later_is_found_there": ("placed", False),
    "mysql::relations::tests::relations_and_threads_survive_reopen": ("relations", True),
    "mysql::room_directory::tests::directory_and_purge_survive_reopen": ("directory", True),
    "mysql::room_directory::tests::the_user_directory_has_the_members_of_open_rooms": ("user_directory", False),
    "mysql::rooms::tests::room_metadata_and_aliases_survive_reopen": ("rooms", False),
    "mysql::rtc::tests::rtc_state_survives_reopen": ("rtc", True),
    "mysql::rtc::tests::who_may_be_in_a_call": ("call_standings", False),
    "mysql::search::tests::event_search_survives_upgrade_and_restore": ("search", True),
    "mysql::search_index::tests::legacy_search_documents_and_backfill_survive_reopen": ("search_index", True),
    "mysql::session_refresh::tests::rotation_retries_and_acknowledgement_are_atomic": ("refresh", False),
    "mysql::sessions::tests::an_approval_holds_for_the_credentials_it_was_given_with": ("credential_version", False),
    "mysql::sessions::tests::classic_sessions_are_atomic_and_survive_reopen": ("sessions", False),
    "mysql::sessions::tests::oauth_sessions_survive_reopen": ("oauth_sessions", True),
    "mysql::state::tests::a_whole_state_is_stored_as_it_was_row_by_row": ("whole_state", False),
    "mysql::state::tests::how_branches_differ_is_what_their_whole_states_have": ("branches", False),
    "mysql::state::tests::deep_branches_and_exact_state_keys": ("state", False),
    "mysql::sticky::tests::a_room_holds_back_so_many_events": ("held_back", False),
    "mysql::sticky::tests::sticky_and_event_updates_survive_reopen": ("sticky", True),
    "mysql::tests::a_call_dropped_while_its_transaction_begins_leaves_the_connection_clean": ("begin", False),
    "mysql::tests::a_dropped_query_does_not_keep_its_connection": ("dropped", False),
    "mysql::tests::a_lock_timeout_and_a_full_table_are_passing_failures": ("passing", False),
    "mysql::tests::a_write_that_lost_a_deadlock_runs_again": ("deadlock", False),
    "mysql::tests::a_write_waits_for_its_own_row_only": ("own_row", False),
    "mysql::tests::signing_key_store_and_migration_recovery": ("", False),
    "mysql::thread_subscriptions::tests::thread_subscriptions_survive_reopen": ("thread_subscriptions", True),
    "mysql::threepids::tests::threepid_sessions_survive_reopen": ("threepids", True),
    "mysql::timeline_tests::signed_timeline_is_atomic_and_survives_reopen": ("timeline", True),
    "mysql::to_device::tests::messages_to_devices_are_numbered_from_where_the_server_says": ("to_device_numbers", False),
    "mysql::to_device::tests::to_device_delivery_survives_reopen": ("to_device", True),
    "mysql::transactions::tests::old_transaction_ids_are_forgotten": ("old_txns", False),
    "mysql::transactions::tests::transaction_mappings_survive_reopen": ("txns", True),
    "mysql::user_lifecycle::tests::a_deactivation_notes_what_is_left_to_do": ("deactivated", False),
    "mysql::user_lifecycle::tests::account_lifecycle_survives_reopen": ("user_lifecycle", True),
}
REGISTRATION_CLI = 'invitation_cli_and_password_session_survive_reopen'


def build_binaries():
    messages = subprocess.check_output([
        'cargo', 'test', '--locked', '--no-run', '--message-format=json-render-diagnostics',
        '-p', 'asaroton-store', '-p', 'asaroton',
        '--lib', '--test', 'mysql_registration_cli',
    ], cwd=ROOT, text=True)
    binaries = {}
    for line in messages.splitlines():
        item = json.loads(line)
        if item['reason'] == 'compiler-artifact' and item.get('executable'):
            binaries[item['target']['name']] = item['executable']
    return binaries['asaroton'], binaries['asaroton_store'], binaries['mysql_registration_cli']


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
    db.sql(f"INSERT INTO {source}.server_signing_keys (key_id, seed_b64, created_ts) VALUES ('ed25519:ci', '{'A' * 43}', 1)")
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
    # Takes no options, but --help must not start it.
    argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter).parse_args()
    main()
