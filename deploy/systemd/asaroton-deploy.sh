#!/bin/bash
# Installs a new asaroton binary on this host, restarts the service, checks that it is healthy
# and puts the previous binary back if it is not.
#
#   asaroton-deploy status
#   asaroton-deploy deploy SHA256 < binary      the binary arrives on standard input
#   asaroton-deploy rollback
#
# Runs as root: directly (sudo) on the machine that builds, or as the forced command of an ssh
# key on a remote host. In the second case the key can do nothing but the three commands above:
#   restrict,command="/usr/local/sbin/asaroton-deploy" ssh-ed25519 AAAA… asaroton-deploy
#
# What a deploy does, in order: receive the binary and compare its checksum with the one the
# caller announced; run `--version` on it as the service user; keep the running binary as
# `.previous`; install; restart; wait for the unit to be active and the client API to answer.
# If that fails it restores the previous binary only when all of the candidate's migrations
# were already applied before the restart and the recorded history stayed the same.
#
# Settings: /etc/default/asaroton-deploy (see install-deploy.sh).
set -u
CONF=${ASAROTON_DEPLOY_CONF:-/etc/default/asaroton-deploy}
BIN=/usr/local/bin/asaroton
UNIT=asaroton
SERVICE_USER=asaroton
DB=asaroton
HEALTH_URL=http://127.0.0.1:8018/_matrix/client/versions
HEALTH_TIMEOUT=60
INCOMING=/var/lib/asaroton-deploy
LOG=/var/log/asaroton-deploy.log
MAX_BYTES=1073741824
RESTART_CMD='systemctl restart "$UNIT"'
RESET_CMD='systemctl reset-failed "$UNIT"'
ACTIVE_CMD='systemctl is-active --quiet "$UNIT"'
SCHEMA_CMD=applied_migrations
# shellcheck disable=SC1090
[ -r "$CONF" ] && . "$CONF"

say() { echo "$*"; echo "$(date '+%F %T') $*" >> "$LOG" 2>/dev/null; }
die() { say "FAILED: $*"; exit 1; }
sha_of() { sha256sum "$1" 2>/dev/null | cut -d' ' -f1; }
short() { printf '%.12s' "${1:-none}"; }
applied_migrations() {
  runuser -u postgres -- psql -AtX "$DB" -c \
    "SELECT 'applied=' || coalesce(string_agg(version::text, ',' ORDER BY version), '')
       FROM _sqlx_migrations HAVING bool_and(success) IS NOT FALSE"
}

read_line() {
  local line
  # Keep the record terminator through command substitution so extra empty rows are rejected.
  line=$(set -o pipefail; "$@" && printf '.') || return 1
  line=${line%.}
  [[ -n $line ]] || return 1
  line=${line%$'\n'}
  [[ $line != *$'\n'* ]] || return 1
  printf '%s' "$line"
}

read_schema() {
  local record
  schema_version=unknown
  schema_migrations=unknown
  record=$(read_line eval "$SCHEMA_CMD" 2>/dev/null) || return 0
  if [[ $record =~ ^applied=([0-9]+(,[0-9]+)*)?$ ]]; then
    schema_migrations=${record#applied=}
    record=${schema_migrations##*,}
    record=${record:-0}
  fi
  # Older SCHEMA_CMD overrides report only the highest version. Keep it available for status.
  if [[ $record =~ ^0*([0-9]+)$ ]]; then
    schema_version=${BASH_REMATCH[1]}
  fi
}

healthy() {
  # Active and answering, twice in a row, so a process that starts and dies does not pass.
  local deadline=$(( $(date +%s) + HEALTH_TIMEOUT )) streak=0
  while [ "$(date +%s)" -lt "$deadline" ]; do
    if eval "$ACTIVE_CMD" && curl -fsS -m 5 -o /dev/null "$HEALTH_URL" 2>/dev/null; then
      streak=$((streak + 1))
      [ "$streak" -ge 2 ] && return 0
    else
      streak=0
    fi
    sleep 2
  done
  return 1
}

status() {
  local code schema_version schema_migrations
  code=$(curl -s -m 5 -o /dev/null -w '%{http_code}' "$HEALTH_URL" 2>/dev/null)
  read_schema
  echo "host=$(hostname) running=$(short "$(sha_of "$BIN")") previous=$(short "$(sha_of "$BIN.previous")")" \
       "active=$(eval "$ACTIVE_CMD" && echo yes || echo no) health=${code:-000} schema=$schema_version"
}

swap_in() {   # swap_in FILE: install FILE as the binary and restart
  install -m 0755 "$1" "$BIN.new" && mv -f "$BIN.new" "$BIN" || return 1
  [ "$(id -u)" = 0 ] && chown root:root "$BIN"
  # A unit that ran into its start limit refuses every start until that is cleared, and a
  # binary that fails at once gets there within the time this script waits for it to become
  # healthy. Without this the restart that puts the working binary back would be refused.
  eval "$RESET_CMD" >/dev/null 2>&1
  # The lock stays with this script: a service started here must not inherit it and block
  # every later deploy for as long as it runs.
  eval "$RESTART_CMD" 8>&-
}

run_candidate() {
  if [ "$(id -u)" = 0 ]; then
    timeout 20 runuser -u "$SERVICE_USER" -- "$@" 8>&-
  else
    timeout 20 "$@" 8>&-
  fi
}

deploy() {
  local want=$1 got old schema_before schema_version schema_migrations migrations_before embedded started
  [[ "$want" =~ ^[0-9a-f]{64}$ ]] || die "the checksum must be 64 hex characters"
  mkdir -p "$INCOMING" && chmod 755 "$INCOMING" || die "cannot use $INCOMING"
  rm -f "$INCOMING"/asaroton.??????
  tmp=$(mktemp "$INCOMING/asaroton.XXXXXX") || die "cannot create a file in $INCOMING"
  trap 'rm -f "$tmp"' EXIT    # `tmp` is global on purpose: the trap runs after this function
  head -c "$MAX_BYTES" > "$tmp" || die "could not read the binary"
  got=$(sha_of "$tmp")
  [ "$got" = "$want" ] || die "checksum mismatch: announced $(short "$want"), received $(short "$got") ($(stat -c %s "$tmp") bytes)"
  old=$(sha_of "$BIN")
  if [ "$got" = "$old" ]; then
    say "$(short "$got") is already installed on $(hostname); nothing to do"; status; return 0
  fi
  chmod 755 "$tmp"
  # Never run an uploaded binary as root, not even for --version.
  run_candidate "$tmp" --version 2>/dev/null | grep -q '^asaroton ' || die "the upload does not run as an asaroton binary"
  read_schema
  schema_before=$schema_version
  migrations_before=$schema_migrations
  # The running binary is kept aside as `.replaced` and only becomes `.previous` once the new
  # one is healthy, so a failed deploy does not cost the older rollback target.
  [ -f "$BIN" ] && cp -pf "$BIN" "$BIN.replaced"
  started=$(date +%s)
  swap_in "$tmp" || die "could not install or restart; $BIN.replaced holds the old binary"
  if healthy; then
    [ -f "$BIN.replaced" ] && mv -f "$BIN.replaced" "$BIN.previous"
    read_schema
    say "deployed $(short "$got") on $(hostname): healthy after $(( $(date +%s) - started ))s (previous $(short "$old"), schema $schema_version)"
    return 0
  fi
  read_schema
  if [ "$schema_before" = unknown ] || [ "$schema_version" = unknown ]; then
    say "FAILED: $(short "$got") is not healthy on $(hostname). Could not verify the database schema (before=$schema_before, after=$schema_version)." \
        "Automatic rollback skipped. Check $BIN.replaced for the prior binary. Needs a person."
    exit 2
  fi
  if [ "$schema_version" != "$schema_before" ]; then
    say "FAILED: $(short "$got") is not healthy on $(hostname), and it changed the database schema from $schema_before to $schema_version." \
        "Automatic rollback skipped. Check $BIN.replaced for the prior binary. Needs a person."
    exit 2
  fi
  if [ ! -f "$BIN.replaced" ]; then
    say "FAILED: $(short "$got") is not healthy on $(hostname) and there is no prior binary for automatic rollback. Needs a person."
    exit 2
  fi
  # A still-running migration may commit after the second reading. Only restore the old
  # binary when the candidate already had nothing to apply at startup.
  if [ "$migrations_before" = unknown ] || [ "$migrations_before" != "$schema_migrations" ] ||
     ! embedded=$(read_line run_candidate "$tmp" migration-versions 2>/dev/null) || [ "$embedded" != "$migrations_before" ]; then
    say "FAILED: $(short "$got") is not healthy on $(hostname). Cannot confirm that the candidate's migration history was fully applied before startup." \
        "Automatic rollback skipped. The candidate stays installed and the prior binary is at $BIN.replaced. Needs a person."
    exit 2
  fi
  if swap_in "$BIN.replaced" && healthy; then
    rm -f "$BIN.replaced"
    say "FAILED: $(short "$got") did not become healthy on $(hostname) within ${HEALTH_TIMEOUT}s; rolled back to $(short "$old"), which is healthy"
    exit 1
  fi
  say "FAILED: $(short "$got") is not healthy on $(hostname) and the rollback to $(short "$old") is not healthy either. Needs a person."
  exit 2
}

rollback() {
  [ -f "$BIN.previous" ] || die "there is no previous binary on $(hostname)"
  local cur prev
  cur=$(sha_of "$BIN"); prev=$(sha_of "$BIN.previous")
  [ "$cur" = "$prev" ] && { say "the previous binary is the one already installed"; return 0; }
  cp -pf "$BIN" "$BIN.rolledback"
  swap_in "$BIN.previous" || die "could not restore the previous binary"
  mv -f "$BIN.rolledback" "$BIN.previous"
  healthy && { say "rolled back $(hostname) from $(short "$cur") to $(short "$prev"): healthy"; return 0; }
  say "FAILED: $(hostname) is not healthy after rolling back to $(short "$prev"). Needs a person."
  exit 2
}

# Through ssh the request is the forced command's original command line; nothing else from
# the caller is used.
set -f
if [ -n "${SSH_ORIGINAL_COMMAND:-}" ]; then
  # shellcheck disable=SC2086
  set -- $SSH_ORIGINAL_COMMAND
fi
lock() {
  mkdir -p "$INCOMING" 2>/dev/null || die "cannot create $INCOMING; this has to run as root"
  exec 8>"$INCOMING/.lock" || die "cannot open the lock in $INCOMING"
  flock -n 8 || die "another deploy is running on $(hostname)"
}
case "${1:-} $#" in
  "status 1") status ;;
  "deploy 2") lock; deploy "$2" ;;
  "rollback 1") lock; rollback ;;
  *) echo "usage: asaroton-deploy status | deploy SHA256 < binary | rollback" >&2; exit 64 ;;
esac
