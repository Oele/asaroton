#!/bin/bash
# Installs a new Asaroton binary on this host, restarts the service, checks that it is healthy
# and puts the previous binary back if it is not.
#
#   asaroton-deploy status
#   asaroton-deploy backup-protocol
#   asaroton-deploy deploy SHA256 [backup-v1] < binary
#   asaroton-deploy rollback [backup-v1]
#
# Runs as root: directly (sudo) on the machine that builds, or as the forced command of an ssh
# key on a remote host. In the second case the key can do nothing but the commands above:
#   restrict,command="/usr/local/sbin/asaroton-deploy" ssh-ed25519 AAAA… asaroton-deploy
#
# What a deploy does, in order: receive the binary and compare its checksum with the one the
# caller announced; run `--version` on it as the service user; if migrations may be pending,
# stop the writer and save a verified PostgreSQL dump on this host; keep the running binary as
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
# After how many days a pre-upgrade dump goes, at the end of a healthy deploy. The newest one
# always stays. Empty: they all stay.
BACKUP_KEEP_DAYS=
RESTART_CMD='systemctl restart "$UNIT"'
STOP_CMD='systemctl stop "$UNIT"'
RESET_CMD='systemctl reset-failed "$UNIT"'
ACTIVE_CMD='systemctl is-active --quiet "$UNIT"'
IMAGE_CMD=installed_image
SCHEMA_CMD=applied_migrations
DUMP_CMD='runuser -u postgres -- pg_dump --format=custom --dbname="$DB"'
# shellcheck disable=SC1090
[ -r "$CONF" ] && . "$CONF"
BACKUP_DIR=${BACKUP_DIR:-"$INCOMING/backups"}

say() { echo "$*"; echo "$(date '+%F %T') $*" >> "$LOG" 2>/dev/null; }
die() { say "FAILED: $*"; exit 1; }
sha_of() { sha256sum "$1" 2>/dev/null | cut -d' ' -f1; }
short() { printf '%.12s' "${1:-none}"; }
applied_migrations() {
  runuser -u postgres -- psql -AtX "$DB" -c \
    "SELECT 'applied=' || coalesce(string_agg(version::text, ',' ORDER BY version), '')
       FROM _sqlx_migrations HAVING bool_and(success) IS NOT FALSE"
}

fsync_path() {
  # Some sync(1) implementations flush the entire host even with a path argument.
  python3 -I -S -c '
import os, sys
fd = os.open(sys.argv[1], os.O_RDONLY | os.O_NOFOLLOW)
try:
    os.fsync(fd)
finally:
    os.close(fd)
' "$1"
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

installed_image() {
  # 0: installed image; 1: unknown; 2: the unit's live executable has different contents.
  local expected=${1:-$BIN} pid current_pid installed running compared=0
  pid=$(systemctl show -p MainPID --value "$UNIT" 2>/dev/null) || return 1
  [[ $pid =~ ^[1-9][0-9]*$ ]] || return 1
  installed=$(stat -Lc '%d:%i' -- "$expected" 2>/dev/null) || return 1
  running=$(stat -Lc '%d:%i' -- "/proc/$pid/exe" 2>/dev/null) || return 1
  if [[ $installed != "$running" ]]; then
    cmp -s -- "$expected" "/proc/$pid/exe" || compared=$?
    [[ $compared -le 1 ]] || return 1
  fi
  current_pid=$(systemctl show -p MainPID --value "$UNIT" 2>/dev/null) || return 1
  [[ $pid = "$current_pid" && -e /proc/$pid/exe ]] || return 1
  [[ $compared = 0 ]] || return 2
}

healthy() {
  # Another executable can answer the health URL if the unit points at an old binary.
  local deadline=$(( $(date +%s) + HEALTH_TIMEOUT )) streak=0
  while [ "$(date +%s)" -lt "$deadline" ]; do
    if eval "$ACTIVE_CMD" && curl -fsS -m 5 -o /dev/null "$HEALTH_URL" 2>/dev/null && eval "$IMAGE_CMD"; then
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
  local code active digest='' image=unknown fd rc=0 schema_version schema_migrations
  read_schema
  code=$(curl -s -m 5 -o /dev/null -w '%{http_code}' "$HEALTH_URL" 2>/dev/null)
  active=$(eval "$ACTIVE_CMD" && echo yes || echo no)
  # A deploy can replace BIN during this read-only check. Hash and compare the same file.
  if { exec {fd}<"$BIN"; } 2>/dev/null; then
    digest=$(sha_of "/proc/self/fd/$fd")
    if [ "$IMAGE_CMD" = installed_image ]; then
      installed_image "/proc/self/fd/$fd" || rc=$?
    else
      (eval "$IMAGE_CMD") >/dev/null 2>&1 || rc=$?
    fi
    if [[ -n $digest && "$BIN" -ef /proc/self/fd/$fd ]]; then
      case "$rc" in
        0) image=match ;;
        2) image=different ;;
      esac
    fi
    exec {fd}<&-
  fi
  echo "host=$(hostname) running=$(short "$digest") previous=$(short "$(sha_of "$BIN.previous")")" \
       "active=$active health=${code:-000} schema=$schema_version image=$image"
}

restart_installed() {
  # A unit that ran into its start limit refuses every start until that is cleared, and a
  # binary that fails at once gets there within the time this script waits for it to become
  # healthy. Without this the restart that puts the working binary back would be refused.
  eval "$RESET_CMD" >/dev/null 2>&1
  # The lock stays with this script: a service started here must not inherit it and block
  # every later deploy for as long as it runs.
  eval "$RESTART_CMD" 8>&-
}

# Only restart the known old binary while a previous writer was stopped for a backup.
# After the binary changes the new service might already have applied migrations.
resume_binary=''
partial_dump=''
tmp=''
cleanup() {
  local rc=$?
  trap - EXIT
  # A failed dump may have filled the volume. Free its space before recovery.
  [ -z "$partial_dump" ] || rm -f -- "$partial_dump"
  [ -z "$tmp" ] || rm -f -- "$tmp"
  if [ -n "$resume_binary" ]; then
    if [ "$(sha_of "$BIN")" = "$resume_binary" ] &&
       { eval "$ACTIVE_CMD" || restart_installed; } && healthy; then
      say "Resumed the previous release after the interrupted upgrade"
    else
      say "FAILED: could not confirm recovery of the previous release. Check $UNIT."
      rc=2
    fi
  fi
  exit "$rc"
}

# Called under the deployment lock immediately before preparing a new service start.
# An exact full history is the fast path. Old binaries, numeric-only schema commands,
# and inconclusive readings get the same protection as a known pending migration.
prepare_upgrade() {
  local candidate=$1 image_differs=${2:-false} embedded stamp published old parent owner mode
  read_schema
  if [ "$schema_migrations" != unknown ] &&
     embedded=$(read_line run_candidate "$candidate" migration-versions 2>/dev/null) &&
     [ "$embedded" = "$schema_migrations" ]; then
    return 0
  fi
  # A writer with access to the parent could replace even a mode-0700 child.
  parent=$(dirname -- "$BACKUP_DIR") || die "cannot resolve the backup directory"
  if ! read -r owner mode < <(stat -Lc '%u %a' -- "$parent") ||
     [[ "$owner" != 0 && "$owner" != "$EUID" ]] || (( (8#$mode & 0022) != 0 )); then
    die "the backup directory needs an existing trusted parent: $parent"
  fi
  if [ -L "$BACKUP_DIR" ] || ! mkdir -p -m 0700 -- "$BACKUP_DIR" ||
     [ "$(stat -c '%u:%a' -- "$BACKUP_DIR")" != "$EUID:700" ]; then
    die "backup directory must be private and owned by the deploy user: $BACKUP_DIR"
  fi
  command -v python3 >/dev/null || die "python3 is required to flush the pre-upgrade database dump"
  if eval "$ACTIVE_CMD"; then
    # If the unit is running another executable, starting BIN on backup failure
    # could itself start a migration. Leave the existing writer alone in this case.
    if [ ! -f "$BIN" ] || [ "$image_differs" = true ] ||
       { [ "$IMAGE_CMD" = installed_image ] && ! installed_image; }; then
      die "cannot safely resume the running image if backup fails; reconcile $UNIT with $BIN before upgrading"
    fi
    old=$(sha_of "$BIN")
    [[ $old =~ ^[0-9a-f]{64}$ ]] || die "cannot identify the binary to resume"
    resume_binary=$old
  fi
  eval "$STOP_CMD" 8>&- || die "could not stop $UNIT before the database backup"
  # Capture the version actually backed up, after the old server has drained.
  read_schema
  stamp=$(date -u +%Y%m%dT%H%M%SZ) || die "cannot timestamp the database backup"
  partial_dump=$(mktemp -- "$BACKUP_DIR/.schema-$schema_version-$stamp-XXXXXXXX") ||
    die "cannot create the database backup"
  if ! (set -o pipefail; eval "$DUMP_CMD") > "$partial_dump" 8>&- ||
     [ ! -s "$partial_dump" ] || ! pg_restore --file=/dev/null -- "$partial_dump"; then
    die "could not create and read back the pre-upgrade database dump"
  fi
  published="$BACKUP_DIR/${partial_dump##*/.}.dump"
  # The hard link makes a complete private archive visible in one step and never
  # replaces an earlier recovery point, including during retries of the same upload.
  fsync_path "$partial_dump" || die "could not flush the pre-upgrade database dump"
  ln -T -- "$partial_dump" "$published" || die "could not publish the pre-upgrade database dump"
  fsync_path "$BACKUP_DIR" || die "could not flush the database backup directory"
  rm -- "$partial_dump" || die "cannot remove the temporary link to the dump"
  partial_dump=''
  say "Saved pre-upgrade database dump at $published (schema $schema_version)"
}

# A dump is a complete copy of the database, with what has been deleted from it since. Only runs
# with the lock held, so a partial dump that is still here is left over from a run that was killed.
# The deploy has succeeded by now: a failure here is told, and changes nothing about that.
prune_dumps() {
  local minutes name count=0
  [ -n "$BACKUP_KEEP_DAYS" ] || return 0
  if ! [[ "$BACKUP_KEEP_DAYS" =~ ^[1-9][0-9]{0,4}$ ]]; then
    say "BACKUP_KEEP_DAYS has to be a number of days from 1 to 99999; no dumps removed"
    return 0
  fi
  [ -e "$BACKUP_DIR" ] || return 0
  if [ -L "$BACKUP_DIR" ] || [ "$(stat -c '%u:%a' -- "$BACKUP_DIR")" != "$EUID:700" ]; then
    say "the backup directory is not a private one of the deploy user; no dumps removed: $BACKUP_DIR"
    return 0
  fi
  minutes=$((BACKUP_KEEP_DAYS * 1440))
  while IFS= read -r name; do
    if rm -f -- "$BACKUP_DIR/$name"; then count=$((count + 1)); else say "could not remove $BACKUP_DIR/$name"; fi
  done < <(
    # Of the complete ones all but the newest, then those of them that are old enough.
    find "$BACKUP_DIR" -maxdepth 1 -type f -name 'schema-*-????????T??????Z-????????.dump' -printf '%T@ %f\n' |
      sort -rn | tail -n +2 | cut -d' ' -f2 |
      while IFS= read -r name; do
        find "$BACKUP_DIR/$name" -maxdepth 0 -mmin "+$minutes" -printf '%f\n'
      done
    find "$BACKUP_DIR" -maxdepth 1 -type f -name '.schema-*-????????T??????Z-????????' -mmin "+$minutes" -printf '%f\n'
  )
  [ "$count" = 0 ] || say "Removed $count pre-upgrade database dump(s) of more than $BACKUP_KEEP_DAYS days old from $BACKUP_DIR"
}

swap_in() {   # swap_in FILE: install FILE as the binary and restart
  install -m 0755 "$1" "$BIN.new" && mv -f "$BIN.new" "$BIN" || return 1
  resume_binary=''
  [ "$(id -u)" = 0 ] && chown root:root "$BIN"
  restart_installed
}

run_candidate() {
  if [ "$(id -u)" = 0 ]; then
    timeout 20 runuser -u "$SERVICE_USER" -- "$@" 8>&-
  else
    timeout 20 "$@" 8>&-
  fi
}

# A retained binary can outlive several unsuccessful uploads. The record identifies
# both ends so an older or manually recovered file is never silently promoted.
finish_backup() {
  local installed=$1 saved=$2
  if [ -n "$saved" ]; then
    if [ "$installed" = "$saved" ]; then
      rm -f -- "$BIN.replaced" || die "cannot remove duplicate $BIN.replaced"
    else
      mv -fT -- "$BIN.replaced" "$BIN.previous" || die "cannot promote $BIN.replaced to $BIN.previous"
    fi
  fi
  rm -f -- "$BIN.replaced-for" || die "cannot clear the completed deployment record"
}

archive_replaced() {
  local archive="$BIN.recovery-$1"
  if [ -e "$archive" ]; then
    cmp -s -- "$BIN.replaced" "$archive" || die "different file already exists at $archive"
    rm -- "$BIN.replaced" || die "cannot release the archived copy of $BIN.replaced"
  else
    mv -T -- "$BIN.replaced" "$archive" || die "cannot preserve $BIN.replaced at $archive"
  fi
  say "Saved the earlier recovery binary at $archive"
}

verify_installed() {
  local pending=${1:-false} image_status=0 state schema_version schema_migrations
  eval "$IMAGE_CMD" || image_status=$?
  if [ "$image_status" = 2 ]; then
    prepare_upgrade "$BIN" true
    say "The unit is running a different executable; restarting the installed binary on $(hostname)"
    restart_installed || die "could not restart the installed binary"
  elif [ "$pending" = true ]; then
    # A previous deploy may have stopped the writer and installed its candidate
    # without reaching the restart. Never interrupt a running or activating unit.
    state=$(systemctl show -p ActiveState --value "$UNIT" 2>/dev/null) || state=unknown
    if [[ $state = inactive || $state = failed ]]; then
      # Records left by older receivers do not prove that a dump was made.
      prepare_upgrade "$BIN"
      say "Resuming the installed candidate on $(hostname) after an interrupted deployment"
      restart_installed || die "could not start the installed candidate"
    fi
  fi
  if ! healthy; then
    say "FAILED: could not confirm that the installed binary is running and healthy on $(hostname). Recovery files retained."
    return 2
  fi
}

deploy() {
  local want=$1 got old schema_before schema_version schema_migrations migrations_before embedded started
  local saved='' candidate='' anchor='' prior_pending='' pending=false older_recovery
  [[ "$want" =~ ^[0-9a-f]{64}$ ]] || die "the checksum must be 64 hex characters"
  mkdir -p "$INCOMING" && chmod 755 "$INCOMING" || die "cannot use $INCOMING"
  rm -f "$INCOMING"/asaroton.??????
  tmp=$(mktemp "$INCOMING/asaroton.XXXXXX") || die "cannot create a file in $INCOMING"
  head -c "$MAX_BYTES" > "$tmp" || die "could not read the binary"
  got=$(sha_of "$tmp")
  [ "$got" = "$want" ] || die "checksum mismatch: announced $(short "$want"), received $(short "$got") ($(stat -c %s "$tmp") bytes)"
  old=$(sha_of "$BIN")
  [ ! -f "$BIN" ] || [ -n "$old" ] || die "cannot checksum $BIN"
  if [ -f "$BIN.replaced" ]; then
    saved=$(sha_of "$BIN.replaced")
    [[ $saved =~ ^[0-9a-f]{64}$ ]] || die "cannot checksum $BIN.replaced"
  fi
  if [ -f "$BIN.replaced-for" ]; then
    read -r candidate anchor prior_pending < "$BIN.replaced-for" || die "cannot read $BIN.replaced-for"
    if [ "$anchor" != "${saved:-none}" ]; then
      candidate=''
      prior_pending=''
    fi
    if [[ -n $old && ( $old = "$candidate" || $old = "$prior_pending" ) ]]; then pending=true; fi
  fi
  if [ "$got" = "$old" ]; then
    verify_installed "$pending" || return $?
    if [ "$pending" = true ]; then
      finish_backup "$got" "$saved"
    fi
    say "$(short "$got") is already installed and healthy on $(hostname)"
    prune_dumps
    status
    return 0
  fi
  chmod 755 "$tmp"
  # Never run an uploaded binary as root, not even for --version.
  run_candidate "$tmp" --version 2>/dev/null | grep -q '^asaroton ' || die "the upload does not run as an asaroton binary"
  older_recovery=$pending
  if [ -n "$saved" ] && [ "$saved" != "$old" ]; then
    older_recovery=true
    if [ "$pending" = false ] && [ "$candidate" != "$got" ]; then
      # Its provenance is unknown. Keep it even if the new deployment succeeds.
      archive_replaced "$saved"
      saved=''
    fi
  fi
  prepare_upgrade "$tmp"
  schema_before=$schema_version
  migrations_before=$schema_migrations
  if [ -z "$saved" ] && [ -n "$old" ] && [ "$pending" = false ]; then
    cp -pf -- "$BIN" "$BIN.replaced.new" && mv -fT -- "$BIN.replaced.new" "$BIN.replaced" ||
      die "could not save the installed binary at $BIN.replaced"
    saved=$old
  fi
  # If interrupted before the rename, the installed candidate may still need the same backup.
  prior_pending=none
  if [ "$pending" = true ]; then prior_pending=$old; fi
  printf '%s %s %s\n' "$got" "${saved:-none}" "$prior_pending" > "$BIN.replaced-for.new" && mv -fT -- "$BIN.replaced-for.new" "$BIN.replaced-for" ||
    die "could not record the candidate and its recovery binary"
  started=$(date +%s)
  swap_in "$tmp" || die "could not install or restart $(short "$got")"
  if healthy; then
    finish_backup "$got" "$saved"
    read_schema
    say "deployed $(short "$got") on $(hostname): healthy after $(( $(date +%s) - started ))s (previous $(short "$(sha_of "$BIN.previous")"), schema $schema_version)"
    prune_dumps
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
  if [ "$older_recovery" = true ]; then
    say "FAILED: $(short "$got") is not healthy on $(hostname). The preceding deployment was unresolved." \
        "Automatic rollback skipped. Recovery binaries retained. Needs a person."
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
    finish_backup "$old" "$saved"
    say "FAILED: $(short "$got") did not become healthy on $(hostname) within ${HEALTH_TIMEOUT}s; rolled back to $(short "$old"), which is healthy"
    exit 1
  fi
  say "FAILED: $(short "$got") is not healthy on $(hostname) and the rollback to $(short "$old") is not healthy either. Needs a person."
  exit 2
}

rollback() {
  [ -f "$BIN.previous" ] || die "there is no previous binary on $(hostname)"
  local cur prev schema_version schema_migrations
  cur=$(sha_of "$BIN"); prev=$(sha_of "$BIN.previous")
  if [ "$cur" = "$prev" ]; then
    verify_installed || return $?
    say "the previous binary is already installed and healthy"
    return 0
  fi
  prepare_upgrade "$BIN.previous"
  # A manual switch ends the association between the candidate and its saved binary.
  # Keep the saved executable for recovery.
  rm -f -- "$BIN.replaced-for" || die "cannot clear the pending deployment record"
  cp -pf -- "$BIN" "$BIN.rolledback" || die "could not save $BIN for rollback"
  swap_in "$BIN.previous" || die "could not restore the previous binary"
  mv -fT -- "$BIN.rolledback" "$BIN.previous" || die "could not rotate the manual rollback target"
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
trap cleanup EXIT
trap 'exit 1' HUP INT TERM
case "${1:-} $#" in
  "backup-protocol 1") echo 1 ;;
  "status 1") status ;;
  "deploy 2") lock; deploy "$2" ;;
  "deploy 3") [ "$3" = backup-v1 ] || exit 64; lock; deploy "$2" ;;
  "rollback 1") lock; rollback ;;
  "rollback 2") [ "$2" = backup-v1 ] || exit 64; lock; rollback ;;
  *) echo "usage: asaroton-deploy backup-protocol | status | deploy SHA256 [backup-v1] < binary | rollback [backup-v1]" >&2; exit 64 ;;
esac
