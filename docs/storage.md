# Storage

Asaroton keeps everything but uploaded files in one database: PostgreSQL, SQLite or MySQL 8.4.
One binary supports all three, and the scheme of `database_url` in the configuration chooses.

| | PostgreSQL | SQLite | MySQL 8.4 |
| --- | --- | --- | --- |
| `database_url` | `postgres://USER:PASSWORD@HOST/NAME` | `sqlite:///var/lib/asaroton/asaroton.sqlite` | `mysql://USER:PASSWORD@HOST:3306/NAME` |
| What it needs | a PostgreSQL server | nothing | an Oracle MySQL 8.4 server with InnoDB |
| Suits | any homeserver | a homeserver for a few people | a place where MySQL is run already |

PostgreSQL is what the Compose example and the systemd deployment scripts set up, and what the
project's own servers run. With SQLite one write happens at a time, so a busy homeserver is
better off with one of the others. The conformance suite and the end-to-end tests run on all
three. A homeserver can [move to another database](deployment.md#moving-to-another-database)
later, and [a Synapse homeserver](deployment.md#migrating-from-synapse) can move into any of them.

Each database has migrations of its own, which `asaroton migrate` and `asaroton serve` apply. See
[upgrading](deployment.md#upgrading-an-existing-asaroton-database).

## PostgreSQL

The Compose example comes with a PostgreSQL server that is ready for use. On a server of your own,
create an account and an empty database, as a superuser and with a password of your choice:

```sql
CREATE ROLE asaroton LOGIN PASSWORD 'PASSWORD';
CREATE DATABASE asaroton OWNER asaroton;
REVOKE ALL ON DATABASE asaroton FROM PUBLIC;
```

```toml
database_url = "postgres://asaroton:PASSWORD@127.0.0.1/asaroton"
```

Without the last statement every account on that server can connect to the database, though not
read its tables. An existing database can still be given it, while Asaroton runs. Give other
accounts that need the database, for a backup for example, `CONNECT` on it by name.

The extension `pg_trgm` has to be available on the server. Asaroton switches it on itself. It is
part of PostgreSQL's additional modules, which some distributions put in a package of their own,
such as `postgresql-contrib`.

## SQLite

The file is created on first use, readable to its owner only. The directory must be writable,
as SQLite keeps two more files beside the database (`-wal` and `-shm`). Every transaction is
flushed to the disk. Use a local disk, not a network file system. Asaroton brings its own SQLite.

```toml
server_name = "example.org"
database_url = "sqlite:///var/lib/asaroton/asaroton.sqlite"
data_dir = "/var/lib/asaroton"
```

A relative path has two slashes: `sqlite://db/asaroton.sqlite`.

## MySQL

Asaroton checks at startup that it talks to Oracle MySQL 8.4 with InnoDB as the default storage
engine. MariaDB is not supported. Create an empty database and an account for it, and keep the
password that MySQL prints:

```sql
CREATE DATABASE asaroton CHARACTER SET utf8mb4;
CREATE USER 'asaroton'@'127.0.0.1' IDENTIFIED BY RANDOM PASSWORD;
GRANT ALL PRIVILEGES ON asaroton.* TO 'asaroton'@'127.0.0.1';
```

```toml
database_url = "mysql://asaroton:PASSWORD@127.0.0.1:3306/asaroton"
```

Percent-encode special characters in the password. The schema has triggers. With binary logging
on, MySQL lets such an account create them only when `log_bin_trust_function_creators` is `ON`
(error 1419 otherwise). Asaroton keeps at most 32 connections.

## Container

The [release image](deployment.md#container) supports the three databases as well. For a small
homeserver on SQLite, put `asaroton.toml` in a directory of its own with `data_dir = "/data"`,
`database_url = "sqlite:///data/asaroton.sqlite"` and the client listener on `0.0.0.0:8008`. The
container's user must be able to read the configuration and write to the directory.

```sh
docker run --rm --mount "type=bind,source=$PWD,target=/data" -p 127.0.0.1:8008:8008 asaroton
```

For MySQL, join the Docker network of the database with `--network`, use its host name in
`database_url`, and create the account for connections from that network.

## Deleted messages

When a message is deleted (redacted), the database keeps only what the Matrix specification leaves
of the event, and which thread it was in, as unread counts need that. The text is gone from the
tables at once. Versions before this one kept the whole event next to it. After the upgrade a
background job takes that out, a batch at a time while the server runs, and logs one line with the
number of events when it is done.

The text can outlive that in backups made before the deletion, and in the free space of the
database files until the database uses that space again. On SQLite the words of a deleted message
also stay in the search index for up to a day, where a search no longer finds them: once a day, if
something was deleted, the server writes that index anew, in small steps.

## Deleted files

Pictures and other uploaded files are not deleted with the message that shows them. An app can ask
for that after it deleted the message: `DELETE
/_matrix/client/unstable/org.matrix.msc2278/media/{serverName}/{mediaId}` ([MSC2278]) takes the
file, its thumbnails and its record away, for the user who uploaded it. The server does not delete
a file by itself when nothing shows it any more.

A file stays as long as a user of this server has it as avatar, or an event that is not deleted
names it anywhere in its content. The table `event_media` has which events those are (the first 100
files of an event). An edit does not count once the event that it edits is deleted, as clients do
not show it any more, nor does an event that this server did not accept. In an encrypted room the server cannot see that, and deletes the file. After
the upgrade to the first version with this table, a background job goes through the events that
were stored before, and logs one line when it is done. Until then all files of before the upgrade
stay.

Other servers that have fetched the file keep their copy, and so do backups.

[MSC2278]: https://github.com/matrix-org/matrix-spec-proposals/pull/2278

## Backup and restore

Before an upgrade, stop the homeserver and leave MySQL running if used. Save the
database, configuration and data directory together. Include any certificates or
secret files the configuration references elsewhere. Choose a private backup
directory outside the instance directory or container bind mount. In the examples,
`source_dir` is the absolute path to a checkout of the source.

```sh
umask 077
install -d -m 700 "$HOME/asaroton-backups"
backup=$(mktemp -d "$HOME/asaroton-backups/backup-XXXXXXXX")
```

**Source installation.** From the instance directory, save the configuration and
the entire data directory, including uploaded media and optional state.

```sh
cp -p asaroton.toml "$backup/"
cp -a data "$backup/"
```

For SQLite, run the project's backup tool. It includes committed WAL data, checks
the standalone database and refuses to replace an earlier snapshot.

```sh
python3 "$source_dir/scripts/sqlite-backup.py" db/asaroton.sqlite "$backup/database.sqlite"
```

**Container installation.** From the host directory mounted at `/data`, save
everything in the mount, including `asaroton.toml`, `media/`, saved sync state
and any `acme/` directory. Use a backup account that can traverse the mount and
read its private files. With rootless Docker, some files are readable only by the
host user ID mapped to the container user. For SQLite, snapshot the database separately.

```sh
tar --exclude='./asaroton.sqlite' --exclude='./asaroton.sqlite-wal' \
  --exclude='./asaroton.sqlite-shm' --exclude='./asaroton.sqlite-journal' \
  -cf "$backup/mount.tar" .
python3 "$source_dir/scripts/sqlite-backup.py" asaroton.sqlite "$backup/database.sqlite"
```

For a MySQL container, archive the whole mount with `tar -cf "$backup/mount.tar" .`.
For either MySQL installation, use the Oracle 8.4 client tools to dump the configured
database. Substitute its host, port and database name in the local example below.
Use a client on the database's Docker network if needed.

```sh
mysqldump --host=127.0.0.1 --port=3306 --user=asaroton --password --single-transaction \
  --no-tablespaces --set-gtid-purged=OFF --hex-blob --triggers asaroton > "$backup/database.sql"
```

Check every command's exit status before accepting the backup. For a source
installation, restore the binary, saved configuration and `data/` to a fresh
instance directory. For SQLite, create `db/` there and copy `database.sqlite` to
`db/asaroton.sqlite`.

For a container, restore the archive into a new empty host directory.

```sh
restore=$(mktemp -d "$HOME/asaroton-restored-XXXXXXXX")
tar -xf "$backup/mount.tar" -C "$restore"
```

For SQLite, also run `cp -p "$backup/database.sqlite" "$restore/asaroton.sqlite"`.
Mount the restored directory at `/data`. Give the container's mapped non-root user
permission to read the configuration, write to the directory and update the
restored SQLite database, media and other writable files.

For MySQL, provision an empty database with the application's grants, such as
`asarotonrestored`, then import it.

```sh
mysql --host=127.0.0.1 --port=3306 --user=asaroton --password asarotonrestored < "$backup/database.sql"
```

Keep the original server name and set the restored configuration's database URL to
the restored file or database. Restore the external files referenced by the
configuration. In isolation, run `migrate`, `show-key` and `serve` against
the restored copy. `show-key` changes nothing: it can also be run beside the server, and
asks for `migrate` when the copy is of an older version. Compare the original key ID and public key, fetch the last
acknowledged message with an existing session, and download a known upload to verify
its bytes.
