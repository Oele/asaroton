#!/usr/bin/env bash
# Clippy on builds with fewer databases than the default one, which check.sh covers.
set -euo pipefail
cd "$(dirname "$0")/.."

if (( $# == 0 )); then
    set -- postgres sqlite mysql
elif (( $# != 1 )) || [[ $1 != postgres && $1 != sqlite && $1 != mysql ]]; then
    echo "Usage: scripts/check-storage-lints.sh [postgres|sqlite|mysql]" >&2
    exit 2
fi

for backend in "$@"; do
    echo "Checking a build for $backend with Clippy"
    features=()
    if [[ $backend != postgres ]]; then features=(--features "asaroton/$backend"); fi
    cargo clippy --locked -p asaroton-store -p asaroton --no-default-features "${features[@]}" \
        --all-targets -- -D warnings
done
