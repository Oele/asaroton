#!/bin/sh
# Stops Asaroton when it floods other servers, and says why. Also warns, without stopping
# anything, when it uses a processor for long, or the disk that holds the database runs low.
#
# A flood is a great deal for each server. One message in a room with thousands of servers is as
# many transactions and as many rows in the queue, and that is as it should be. So both lines have
# two halves: how much there is in all, and how much of it for one server.
#
# A homeserver that misbehaves bothers every server it federates with: better an hour of downtime
# than a flood. This only ever stops the unit; it never starts it again. Once the cause is fixed,
# `systemctl start asaroton` brings it back.
#
# Runs as root from asaroton-watchdog.service. Settings come from the environment (see
# /etc/default/asaroton-watchdog); the unit and database can also be given as arguments:
#   asaroton-watchdog.sh [UNIT [DBNAME]]
#
# What was sent is read from Asaroton's own log ("transaction sent", a DEBUG line), so that part
# only works while Asaroton logs at debug level.
#
# What it does is written to $LOG and to syslog, and mailed to $WATCHDOG_MAIL_TO (default root;
# empty for no mail) with mail(1), or sendmail where there is no mail(1).
UNIT=${1:-${ASAROTON_UNIT:-asaroton}}
DB=${2:-${ASAROTON_DB:-asaroton}}
LOG=${WATCHDOG_LOG:-/var/log/asaroton-watchdog.log}
# Sent in a minute: more transactions than this in all, and either more than so many to one server
# or more than so many events and EDUs to the average one. A flood ran at 15000 a minute, some 75
# for each server; a chatty minute is a few hundred.
MAX_TXN_PER_MIN=${MAX_TXN_PER_MIN:-1000}
MAX_TXN_TO_ONE=${MAX_TXN_TO_ONE:-300}
MAX_SENT_PER_SERVER=${MAX_SENT_PER_SERVER:-60}
# Queued: more rows than this in all, and more than so many for half of the servers. For a server
# that is away some tens are kept.
MAX_OUTBOX=${MAX_OUTBOX:-5000}
MAX_OUTBOX_PER_SERVER=${MAX_OUTBOX_PER_SERVER:-100}
MAX_CPU=${MAX_CPU:-90}                     # warn above this percentage of one processor
CPU_LOOKS=${CPU_LOOKS:-60}                 # for so many looks one after the other
MIN_FREE_GB=${MIN_FREE_GB:-10}             # warn when the database's disk has less free than this
MAIL_TO=${WATCHDOG_MAIL_TO-root}
INTERVAL=${WATCHDOG_INTERVAL:-10}          # seconds between looks
# The disk to watch: where PostgreSQL keeps its data. If it fills, the database stops writing.
DISK_PATH=${DISK_PATH:-$(runuser -u postgres -- psql -At -c 'show data_directory' 2>/dev/null)}
DISK_PATH=${DISK_PATH:-/var/lib/postgresql}

note() { echo "$1" >> "$LOG"; logger -t asaroton-watchdog "$1"; }
say() {   # say SUBJECT MESSAGE: note it and mail it
  note "$2"
  [ -n "$MAIL_TO" ] || return 0
  if command -v mail >/dev/null; then
    echo "$2" | mail -s "$1" "$MAIL_TO"
  elif command -v sendmail >/dev/null; then
    printf 'To: %s\nSubject: %s\n\n%s\n' "$MAIL_TO" "$1" "$2" | sendmail -t
  fi
}

# What was sent in the last minute: transactions, the most to one server, and the events and EDUs
# to the average server. By the time in the line: after a stall of the log, what waited comes all
# at once.
sent() {
  journalctl -u "$UNIT" --since '60 sec ago' --no-pager -a -o cat 2>/dev/null |
    awk -v since="$(date -u -d '60 sec ago' +%FT%T)" '
      function field(name) {   # name=value, or "name":value in the JSON form of the log
        if (!match($0, name "\"?[=:]\"?[^ \",}]+")) return ""
        value = substr($0, RSTART + length(name), RLENGTH - length(name))
        sub(/^"?[=:]"?/, "", value)
        return value
      }
      /transaction sent/ {
        gsub(/\033\[[0-9;]*m/, "")
        if (match($0, /20[0-9][0-9]-[0-9][0-9]-[0-9][0-9]T[0-9:]+/) &&
          substr($0, RSTART, RLENGTH) < since) next
        n++
        items += field("pdu_count") + field("edu_count")
        to = field("destination")
        if (!(to in per)) servers++
        if (++per[to] > most) most = per[to]
      }
      END { print n + 0, most + 0, int(servers ? items / servers : 0) }'
}

# What is queued: all rows, and how many the server in the middle has.
queued() {
  runuser -u postgres -- psql -At -F ' ' "$DB" -c 'select coalesce(sum(n), 0),
    coalesce(percentile_disc(0.5) within group (order by n), 0)
    from (select count(*) as n from federation_outbox group by destination) as queues' 2>/dev/null
}

# The processor time that a process has used, in hundredths of a second (as Linux gives it), and
# the time since the start of the machine in the same.
used() { sed 's/.*) //' "/proc/$1/stat" 2>/dev/null | awk '{ print $12 + $13 }'; }
clock() { awk '{ print int($1 * 100) }' /proc/uptime; }

hot=0
low=0
seen=
echo "$(date '+%F %T') watchdog started (unit=$UNIT db=$DB disk=$DISK_PATH min_free=${MIN_FREE_GB}G mail=${MAIL_TO:-none})" >> "$LOG"
while :; do
  # The disk first: it fills whether Asaroton runs or not. One mail when the free space drops
  # below the line, a note when it is 2 GB above it again, and a mail the next time it drops.
  free_mb=$(df -P -BM "$DISK_PATH" 2>/dev/null | awk 'NR == 2 { sub("M", "", $4); print $4 + 0 }')
  if [ -n "$free_mb" ]; then
    if [ "$low" = 0 ] && [ "$free_mb" -lt $((MIN_FREE_GB * 1024)) ]; then
      low=1
      say "asaroton: disk nearly full on $(hostname)" \
        "$(date '+%F %T') LOW DISK: $((free_mb / 1024))G free on the disk that holds $DISK_PATH (the line is ${MIN_FREE_GB}G). If it fills, PostgreSQL can no longer write and asaroton goes down. Nothing was stopped."
    elif [ "$low" = 1 ] && [ "$free_mb" -ge $(((MIN_FREE_GB + 2) * 1024)) ]; then
      low=0
      note "$(date '+%F %T') disk recovered: $((free_mb / 1024))G free on the disk that holds $DISK_PATH"
    fi
  fi
  sleep "$INTERVAL"
  systemctl is-active --quiet "$UNIT" || continue
  pid=$(systemctl show -p MainPID --value "$UNIT")

  # A processor in use for long hurts nobody else: one mail, and one line when it is over.
  now=$(clock)
  time=$(used "$pid")
  if [ -n "$time" ] && [ "$seen" = "$pid" ] && [ "$now" -gt "$then" ]; then
    cpu=$(((time - before) * 100 / (now - then)))
    if [ "$cpu" -gt "$MAX_CPU" ]; then
      hot=$((hot + 1))
      [ "$hot" -eq "$CPU_LOOKS" ] && say "asaroton: busy for long on $(hostname)" \
        "$(date '+%F %T') BUSY: $UNIT used more than ${MAX_CPU}% of a processor for $((hot * INTERVAL)) seconds, ${cpu}% now. Nothing was stopped."
    else
      [ "$hot" -ge "$CPU_LOOKS" ] && note "$(date '+%F %T') no longer busy: ${cpu}% of a processor"
      hot=0
    fi
  else
    hot=0
  fi
  seen=$pid before=$time then=$now

  # shellcheck disable=SC2046  # numbers, to be split
  set -- $(sent)
  txn=${1:-0} to_one=${2:-0} each=${3:-0}
  # shellcheck disable=SC2046
  set -- $(queued)
  outbox=${1:-0} middle=${2:-0}
  reason=""
  if [ "$txn" -gt "$MAX_TXN_PER_MIN" ]; then
    if [ "$to_one" -gt "$MAX_TXN_TO_ONE" ] || [ "$each" -gt "$MAX_SENT_PER_SERVER" ]; then
      reason="$txn federation transactions in the last minute, up to $to_one to one server, with $each events and EDUs for the average one"
    fi
  fi
  if [ "$outbox" -gt "$MAX_OUTBOX" ] && [ "$middle" -gt "$MAX_OUTBOX_PER_SERVER" ]; then
    reason="${reason:+$reason; }$outbox rows queued in federation_outbox, $middle or more for half of the servers"
  fi
  if [ -n "$reason" ]; then
    systemctl stop "$UNIT"
    say "asaroton watchdog stopped $UNIT on $(hostname)" "$(date '+%F %T') STOPPED $UNIT: $reason"
  fi
done
