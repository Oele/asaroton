#!/usr/bin/env bash
# Keep the feature sets separate. The two CI jobs compile different test targets.
set -euo pipefail
cd "$(dirname "$0")/.."

if (( $# == 0 )); then
    set -- sqlite mysql
elif (( $# != 1 )) || [[ $1 != sqlite && $1 != mysql ]]; then
    echo "Usage: scripts/check-storage-lints.sh [sqlite|mysql]" >&2
    exit 2
fi

for backend in "$@"; do
    echo "Checking $backend storage with Clippy"
    cargo clippy --locked -p asaroton-store -p asaroton \
        --features "asaroton/$backend-pilot" --all-targets -- -D warnings
done
