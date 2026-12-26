#!/usr/bin/env bash
# Entrypoint for the Complement image. Starts a local PostgreSQL or MySQL or uses a SQLite
# file (ASAROTON_DATABASE), mints a federation certificate for $SERVER_NAME signed by
# Complement's CA, writes the config, runs Asaroton.
set -euo pipefail

: "${SERVER_NAME:=localhost}"
: "${ASAROTON_DATABASE:=postgres}"
PGDATA=/var/lib/postgresql/data
MYSQL_RUN=/run/mysqld
run=()

case $ASAROTON_DATABASE in
postgres)
  PGBIN=$(ls -d /usr/lib/postgresql/*/bin | head -1)
  if [ ! -s "$PGDATA/PG_VERSION" ]; then
    mkdir -p "$PGDATA" && chown postgres:postgres "$PGDATA"
    su postgres -c "$PGBIN/initdb -D $PGDATA --auth=trust -U postgres" >/dev/null
  else
    # An image that Complement made of a container: the first writer of each file waits while the
    # storage driver copies it. PostgreSQL fails when a signal comes in that time ("could not
    # open file ...: Interrupted system call"), as happened on a busy machine. So copy them now.
    find "$PGDATA"/base/[0-9][0-9]* "$PGDATA/global" -type f -exec sh -c 'for f; do : >> "$f"; done' sh {} +
  fi
  su postgres -c "$PGBIN/pg_ctl -D $PGDATA -o '-c listen_addresses=localhost -c fsync=off -c synchronous_commit=off -c full_page_writes=off' -w start" >/dev/null
  su postgres -c "psql -tc \"SELECT 1 FROM pg_database WHERE datname='asaroton'\" | grep -q 1 || createdb asaroton" >/dev/null
  database_url="postgres://postgres@localhost/asaroton"
  ;;
sqlite)
  # The file and its WAL stay in the container across Complement's restarts of it. The commits
  # do not wait for the disk, as in the other two: with dozens of servers at once some took
  # seconds and tests ran into their deadlines.
  mkdir -p /var/lib/asaroton
  run=(eatmydata)
  database_url="sqlite:///var/lib/asaroton/asaroton.sqlite"
  ;;
mysql)
  # What an earlier start of this container left there names a server that is gone.
  rm -rf "$MYSQL_RUN" && mkdir -p "$MYSQL_RUN" && chown mysql:mysql "$MYSQL_RUN"
  echo "CREATE DATABASE IF NOT EXISTS asaroton;" > /var/lib/mysql/init.sql
  # --daemonize returns once the server answers. Many of these run at a time, for one short
  # test each: little memory, and no waiting for the disk.
  LD_LIBRARY_PATH=/opt/mysql/lib64/mysql/private /opt/mysql/bin/mysqld --no-defaults --daemonize --user=mysql \
    --basedir=/opt/mysql --datadir=/var/lib/mysql/data --init-file=/var/lib/mysql/init.sql \
    --socket="$MYSQL_RUN/mysql.sock" --pid-file="$MYSQL_RUN/mysql.pid" --log-error=/var/lib/mysql/error.log \
    --skip-networking --mysqlx=OFF --skip-log-bin --performance-schema=OFF --secure-file-priv=NULL \
    --innodb-buffer-pool-size=64M --innodb-redo-log-capacity=32M --innodb-flush-method=nosync \
    --innodb-doublewrite=OFF --innodb-flush-log-at-trx-commit=2 \
    || { tail -20 /var/lib/mysql/error.log >&2; exit 1; }
  database_url="mysql://root@localhost/asaroton?socket=%2Frun%2Fmysqld%2Fmysql.sock&ssl-mode=DISABLED"
  ;;
*)
  echo "ASAROTON_DATABASE must be postgres, sqlite or mysql, not $ASAROTON_DATABASE" >&2
  exit 2
  ;;
esac

# Federation TLS: certificate for SERVER_NAME signed by the Complement CA.
mkdir -p /etc/asaroton
if [ -f /complement/ca/ca.crt ] && [ -f /complement/ca/ca.key ]; then
  openssl req -new -newkey rsa:2048 -nodes -sha256 \
    -keyout /etc/asaroton/tls.key -subj "/CN=$SERVER_NAME" \
    -addext "subjectAltName=DNS:$SERVER_NAME" -out /etc/asaroton/tls.csr >/dev/null 2>&1
  openssl x509 -req -in /etc/asaroton/tls.csr -CA /complement/ca/ca.crt -CAkey /complement/ca/ca.key \
    -CAcreateserial -days 30 -sha256 -copy_extensions copy -out /etc/asaroton/tls.crt >/dev/null 2>&1
  cp /complement/ca/ca.crt /usr/local/share/ca-certificates/complement.crt
  update-ca-certificates >/dev/null 2>&1 || true
else
  openssl req -x509 -newkey rsa:2048 -nodes -sha256 -days 30 -subj "/CN=$SERVER_NAME" \
    -addext "subjectAltName=DNS:$SERVER_NAME" -keyout /etc/asaroton/tls.key -out /etc/asaroton/tls.crt >/dev/null 2>&1
fi

cat > /etc/asaroton/asaroton.toml <<CFG
server_name = "$SERVER_NAME"
database_url = "$database_url"

[listeners.client]
bind = "0.0.0.0:8008"

[listeners.federation]
bind = "0.0.0.0:8448"
tls_cert = "/etc/asaroton/tls.crt"
tls_key = "/etc/asaroton/tls.key"

[federation]
# Complement's CA signs every peer's certificate.
extra_ca_certs = ["/complement/ca/ca.crt"]
# Everything in a Complement run lives on private Docker networks.
allowed_internal_ranges = ["0.0.0.0/0", "::/0"]
# A test expects the name of a device on another server, as Synapse's image is set to give it.
share_device_names = true

[registration]
enabled = true
shared_secret = "complement"

[rate_limiting]
enabled = false

[server_notices]
enabled = true
user_localpart = "_server"

[appservices]
registration_dir = "/complement/appservice"

[media]
# Complement downloads media it has just uploaded over the deprecated unauthenticated
# endpoints (TestContent, TestMediaFilenames, TestMediaWithoutFileName, the v3 subtests of
# TestLocalPngThumbnail and TestRemotePngThumbnail, TestAsyncUpload/Not_yet_uploaded). The
# default freeze answers those with 404, as Synapse's does (Complement skips them for
# Synapse); open, they keep testing what the endpoints still do for media from before a
# freeze. The freeze itself is tested by scripts/legacymediatest.py.
legacy_unauthenticated = "open"
CFG

export RUST_LOG="${RUST_LOG:-info,asaroton_federation=debug}"
# Asaroton ends when it is told to stop, and the container ends with its first process. This
# PostgreSQL or MySQL does not write a commit to disk at once, so it has to be shut down too, or what was committed in the last moments is gone when Complement starts
# the container again. Hence no exec: the shell passes the signal on and stops the database.
"${run[@]}" asaroton --config /etc/asaroton/asaroton.toml &
server=$!
trap 'kill -TERM "$server" 2>/dev/null' TERM INT
status=0
wait "$server" || status=$?
# A signal ends the first wait; the second waits for the server itself.
wait "$server" 2>/dev/null || true
case $ASAROTON_DATABASE in
postgres)
  su postgres -c "$PGBIN/pg_ctl -D $PGDATA -m fast -w stop" >/dev/null 2>&1 || true
  ;;
mysql)
  # It removes its pid file as the last thing it does.
  kill -TERM "$(cat "$MYSQL_RUN/mysql.pid")" 2>/dev/null || true
  for _ in $(seq 100); do
    [ -e "$MYSQL_RUN/mysql.pid" ] || break
    sleep 0.1
  done
  ;;
esac
exit "$status"
