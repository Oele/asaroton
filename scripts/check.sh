#!/usr/bin/env bash
# Pre-commit / CI check: format, lint, test.
set -euo pipefail
cd "$(dirname "$0")/.."
# Store tests need a database; #[sqlx::test] creates throwaway databases from this URL.
export DATABASE_URL="${DATABASE_URL:-postgres://asaroton:asaroton@localhost/asaroton}"
# Patched crates must stay patched: a `cargo update` can silently drop a [patch] entry.
python3 -I scripts/check-patches.py
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo nextest run --workspace
