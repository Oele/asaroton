#!/usr/bin/env bash
# Builds the release and deploys it: this machine first, then the remote host.
#
#   scripts/deploy.sh             check, build, deploy here, wait, deploy to the remote host
#   scripts/deploy.sh local       only this machine
#   scripts/deploy.sh remote      only the remote host
#   scripts/deploy.sh status      what runs where
#   scripts/deploy.sh rollback-local | rollback-remote
#
# It deploys only what is on origin/main: the tree must be clean, HEAD must be pushed and
# scripts/check.sh must pass. The work on each host is done by /usr/local/sbin/asaroton-deploy
# (deploy/systemd/), which verifies the checksum, checks health and rolls back.
#
# The remote host is named in ASAROTON_DEPLOY_REMOTE or, on one line, in
# ~/.config/asaroton-deploy/remote (`root@matrix.example.org`). It is reached with the key in
# ~/.config/asaroton-deploy/ when there is one (a key that can run nothing but
# asaroton-deploy), otherwise with whatever ssh access the caller has.
set -euo pipefail
cd "$(dirname "$0")/.."
MODE=${1:-all}
REMOTE=${ASAROTON_DEPLOY_REMOTE:-$(cat "$HOME/.config/asaroton-deploy/remote" 2>/dev/null || true)}
KEY=${ASAROTON_DEPLOY_KEY:-$HOME/.config/asaroton-deploy/id_ed25519}
TOOL=/usr/local/sbin/asaroton-deploy
SOAK=${ASAROTON_DEPLOY_SOAK:-30}

die() { echo "deploy: $*" >&2; exit 1; }
here() { sudo -n "$TOOL" "$@"; }
there() {   # there REQUEST: the binary, if any, is passed on standard input
  [ -n "$REMOTE" ] || die "no remote host: name it in ASAROTON_DEPLOY_REMOTE or ~/.config/asaroton-deploy/remote, or deploy with 'local'"
  if [ -f "$KEY" ]; then
    ssh -i "$KEY" -o IdentitiesOnly=yes -o IdentityAgent=none -o BatchMode=yes -o ConnectTimeout=20 "$REMOTE" "$1"
  else
    ssh -o BatchMode=yes -o ConnectTimeout=20 "$REMOTE" "$TOOL $1"
  fi
}
require_backup_receiver() {
  local host=$1 receiver=$2 protocol
  if ! protocol=$("$receiver" backup-protocol) || [ "$protocol" != 1 ]; then
    die "$host: pre-upgrade database dumps unavailable; check the connection and the installed asaroton-deploy helper"
  fi
}
announce() {   # best effort: an executable ~/.config/asaroton-deploy/announce is told what was deployed
  local hook="$HOME/.config/asaroton-deploy/announce"
  if [ -x "$hook" ]; then "$hook" "$1" >/dev/null 2>&1 || true; fi
}

check_after_soak() {
  local report host running previous active health schema extensions field image=''
  local -a fields
  report=$(here status) || die "could not read local status after ${SOAK}s"
  [[ $report != *$'\n'* ]] || die "unexpected multiline status after ${SOAK}s"
  read -r host running previous active health schema extensions <<< "$report"
  [[ $host == host=?* && $running == "running=${SHA:0:12}" && $previous == previous=?* &&
     $active == active=yes && $health == health=200 && $schema == schema=* ]] ||
    die "this machine is not running the expected healthy release after ${SOAK}s"
  if [ -z "$extensions" ]; then
    echo "deploy: legacy local helper reports the installed checksum and HTTP health only; running image unverified" >&2
    return
  fi
  read -ra fields <<< "$extensions"
  for field in "${fields[@]}"; do
    if [[ $field == image=* ]]; then
      [ -z "$image" ] || die "local helper returned conflicting image fields"
      image=$field
    fi
  done
  [ "$image" = image=match ] || die "local helper could not confirm the running image after ${SOAK}s (${image:-missing image field})"
}

case "$MODE" in
  status)
    local_result=0
    remote_result=0
    here status || local_result=$?
    if [ -n "$REMOTE" ]; then there status || remote_result=$?; fi
    if (( local_result != 0 )); then exit "$local_result"; fi
    exit "$remote_result"
    ;;
  rollback-local) require_backup_receiver "local host" here; here rollback backup-v1; exit ;;
  rollback-remote) require_backup_receiver "${REMOTE:-remote host}" there; there "rollback backup-v1"; exit ;;
  all | local | remote) ;;
  *) die "unknown mode '$MODE' (all, local, remote, status, rollback-local, rollback-remote)" ;;
esac

# Check every selected host before modifying the first one. The upload also names
# the protocol so a receiver replaced after this check cannot silently skip a dump.
if [ "$MODE" != remote ]; then require_backup_receiver "local host" here; fi
if [ "$MODE" != local ]; then require_backup_receiver "${REMOTE:-remote host}" there; fi

git fetch -q origin
REVISION=$(git rev-parse HEAD)
check_revision() {
  [ -z "$(git status --porcelain --untracked-files=no)" ] || die "there are uncommitted changes; commit and push first"
  [ "$(git rev-parse HEAD)" = "$REVISION" ] || die "the checkout changed during the deployment"
  [ "$REVISION" = "$(git rev-parse origin/main)" ] || die "HEAD is not origin/main; push first"
}
check_revision
DESCRIPTION=$(git log -1 --format='%h %s' "$REVISION")
# Keep the check and release on the configured build volume. Each gets its own
# artifacts and Cargo fingerprints, including when a shared build directory is configured.
TARGET_DIR=$(cargo metadata --locked --no-deps --format-version 1 |
  python3 -c 'import json, sys; print(json.load(sys.stdin)["target_directory"])')
mkdir -p -- "$TARGET_DIR"
RELEASE_DIR=$(mktemp -d -- "$TARGET_DIR/asaroton-release-XXXXXXXX")
trap 'rm -rf -- "$RELEASE_DIR"' EXIT

echo "checking $DESCRIPTION"
# Keep ten completed check logs. An overlapping check keeps its log locked while it writes.
CHECK_LOGS="${XDG_CACHE_HOME:-$HOME/.cache}/asaroton-deploy"
mkdir -p "$CHECK_LOGS"
(
  # Serialize creating and pruning logs. Release the directory lock during the check.
  flock 8
  CHECK_LOG=$(mktemp "$CHECK_LOGS/check-$(date +%Y%m%d-%H%M%S)-XXXXXXXX.log")
  exec 9>>"$CHECK_LOG"
  flock 9
  flock -u 8

  status=0
  CARGO_TARGET_DIR="$RELEASE_DIR/check" CARGO_BUILD_BUILD_DIR="$RELEASE_DIR/check" \
    scripts/check.sh >&9 2>&1 8<&- || status=$?

  flock 8
  touch -- "$CHECK_LOG"
  kept=1  # This check's locked log already occupies one slot.
  find "$CHECK_LOGS" -maxdepth 1 -type f -name 'check-*.log' -printf '%T@ %p\0' |
    sort -zrn |
    while IFS= read -r -d '' entry; do
      path=${entry#* }
      if flock -n "$path" true; then
        kept=$((kept + 1))
        if (( kept > 10 )); then rm -f -- "$path"; fi
      fi
    done
  if (( status != 0 )); then
    # A formatting or compiler failure may have none of these markers. Always show the tail and path.
    grep -m 40 -E "FAIL \[|panicked|assertion|Error" "$CHECK_LOG" || true
    tail -n 20 "$CHECK_LOG"
    die "scripts/check.sh fails; not deploying (full log: $CHECK_LOG)"
  fi
) 8<"$CHECK_LOGS"
# Cargo reports the executable under the selected target triple when one is configured.
BINARY=$(CARGO_BUILD_BUILD_DIR="$RELEASE_DIR" cargo build --target-dir "$RELEASE_DIR" \
  --locked --release -p asaroton --bin asaroton --message-format=json-render-diagnostics |
  python3 -c '
import json, sys
for artifact in map(json.loads, sys.stdin):
    if artifact.get("executable") and artifact["target"]["name"] == "asaroton":
        print(artifact["executable"])
')
[ -f "$BINARY" ] && [ -x "$BINARY" ] || die "Cargo did not report a usable asaroton executable"
check_revision
SHA=$(sha256sum < "$BINARY" | cut -d' ' -f1)
echo "binary ${SHA:0:12}"
DONE=""

if [ "$MODE" != remote ]; then
  here deploy "$SHA" backup-v1 < "$BINARY"
  DONE="$(hostname)"
fi
if [ "$MODE" = all ]; then
  echo "waiting ${SOAK}s before the remote host"
  sleep "$SOAK"
  check_after_soak
fi
if [ "$MODE" != local ]; then
  there "deploy $SHA backup-v1" < "$BINARY"
  DONE="${DONE:+$DONE and }${REMOTE#*@}"
fi
announce "Deployed \`$DESCRIPTION\` to $DONE (binary ${SHA:0:12})."
echo "deployed to $DONE"
