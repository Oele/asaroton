#!/usr/bin/env bash
# Pre-commit / CI check: format, lint, test.
set -euo pipefail
cd "$(dirname "$0")/.."
# One run at a time on this machine: sqlx names its test databases after the tests, so two
# runs at once (from two worktrees, or deploy.sh beside a branch's check) collide on them
# ("database ... is being accessed by other users") and fail for nothing.
exec 9>"${XDG_RUNTIME_DIR:-/tmp}/asaroton-check.lock"
if ! flock -n 9; then
    echo "check.sh: another check.sh runs; waiting for it" >&2
    flock 9
fi
# Store tests need a database; #[sqlx::test] creates throwaway databases from this URL.
export DATABASE_URL="${DATABASE_URL:-postgres://asaroton:asaroton@localhost/asaroton}"
# Patched crates must stay patched: a `cargo update` can silently drop a [patch] entry.
python3 -I scripts/check-patches.py
python3 -I tests/ci/test_storage_lints.py
python3 -I tests/complement/test_retry_package.py
python3 -I tests/complement/test_image_cleanup.py
python3 -I tests/complement/test_test_exec.py
python3 -I tests/packaging/test_notices.py
python3 -I tests/deploy/test_check_logs.py
python3 -I tests/deploy/test_release_isolation.py
python3 -I tests/deploy/test_schema_rollback.py
python3 -I tests/deploy/test_sqlite_backup.py
python3 -I tests/deploy/test_deploy_retries.py
python3 -I tests/deploy/test_watchdog.py
python3 -I tests/deploy/test_deploy_soak.py
python3 -I tests/deploy/test_deploy_status.py
python3 -I tests/deploy/test_dump_retention.py
python3 -I tests/fedlab/test_acme_setup.py
python3 -I tests/fedlab/test_client_redactions.py
python3 -I tests/fedlab/test_dropped_requests.py
python3 -I tests/fedlab/test_fdstore_restart.py
python3 -I tests/fedlab/test_idle_wake.py
python3 -I tests/fedlab/test_key_upload.py
python3 -I tests/fedlab/test_lab_backend.py
python3 -I tests/fedlab/test_mysql_readiness.py
python3 -I tests/fedlab/test_oauth_sdk_setup.py
python3 -I tests/fedlab/test_own_send_read.py
python3 -I tests/fedlab/test_pair_setup.py
python3 -I tests/fedlab/test_ports.py
python3 -I tests/fedlab/test_presence_fanout.py
python3 -I tests/fedlab/test_push_catchup.py
python3 -I tests/fedlab/test_push_lag.py
python3 -I tests/fedlab/test_remote_leave_interrupt.py
python3 -I tests/fedlab/test_room_observer.py
python3 -I tests/fedlab/test_room_writers.py
python3 -I tests/fedlab/test_sender_restart.py
python3 -I tests/fedlab/test_single_setup.py
python3 -I tests/fedlab/test_ss_account_data.py
python3 -I tests/fedlab/test_ss_invite.py
python3 -I tests/fedlab/test_ss_prev_batch.py
python3 -I tests/fedlab/test_ss_receipts.py
python3 -I tests/fedlab/test_ss_restart.py
python3 -I tests/fedlab/test_ss_resubscribe.py
python3 -I tests/fedlab/test_stop_workers.py
python3 -I tests/fedlab/test_to_device_pages.py
python3 -I tests/fedlab/test_txn_echo.py
python3 -I tests/fedlab/test_typing_burst.py
python3 -I tests/loadtest/test_arguments.py
python3 -I tests/migration/test_compare_synapse.py
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
# The test databases are thrown away: no commit in them has to wait for the disk. sqlx reads
# this like libpq does.
PGOPTIONS="${PGOPTIONS:-} -c synchronous_commit=off" cargo nextest run --locked --workspace
