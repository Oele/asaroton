# Deployment

## Container

`docker build -t asaroton .` builds a distroless image with the release binary.
`deploy/docker-compose.yml` runs it alongside PostgreSQL 18. From the repository root,
create `deploy/data/`, copy `deploy/asaroton.example.toml` to `deploy/data/asaroton.toml`
and set `server_name`. Compose mounts that directory at `/data`. Make sure the container's
non-root user can read the configuration and write to the directory. For the first install
and after updating the checkout, run `docker compose -f deploy/docker-compose.yml up -d --build`.
The `--build` flag builds Asaroton from the current checkout even when `asaroton:latest`
already exists locally. For an ordinary start using the existing image, omit `--build`.

### Backup and restore

PostgreSQL holds the server's private signing key, accounts, sessions, events and media
metadata. Uploaded files live in `data_dir/media` (`deploy/data/media/` with Compose).
Back up the database, the data directory and the configuration together. Include any
certificate files or other secrets referenced from outside the directory. Keep the backup
private because it contains the server identity and account credentials.

For a consistent offline backup, stop Asaroton, leave PostgreSQL running, take a database
dump with `pg_dump -Fc` and copy the files before restarting Asaroton. Rehearse a restore
in isolation with a fresh database, the same `server_name` and the matching files. After
`pg_restore`, start the restored server and compare its public signing key and key ID with
the original. Check that an existing session works and a known upload downloads unchanged.

### The name of the server

`server_name` is part of every account, room and event, so it cannot change. The database notes
it at the first start. Asaroton refuses to start with a `server_name` that differs from it, even
in one capital, and the message says what the name has to be. Before this was noted, the accounts
tell. As long as there are no accounts, a mistake in the name can still be corrected.

A database that was used under a wrong name for a while can have accounts of both names, and the
wrong one noted. With the server stopped, correct the note:

```sql
UPDATE server_settings SET value = 'example.org' WHERE name = 'server_name';
```

## Upgrading an existing Asaroton database

Before deploying, compare the database's recorded versions with the candidate binary's
forward migrations for the same backend. The command reads no configuration and opens no
database connection.

| Database | Candidate command | Directory under `crates/asaroton-store/` | Query on the installed database |
| --- | --- | --- | --- |
| PostgreSQL | `asaroton migration-versions` | `migrations` | `SELECT version, success FROM _sqlx_migrations ORDER BY version;` |
| SQLite | `asaroton migration-versions --database sqlite` | `migrations-sqlite` | `SELECT version, success FROM _sqlx_migrations ORDER BY version;` |
| MySQL | `asaroton migration-versions --database mysql` | `migrations-mysql` | `SELECT version, success FROM asaroton_mysql_migrations ORDER BY version;` |

Omitting `--database` selects PostgreSQL. From a checkout at the candidate commit,
`git ls-tree --name-only HEAD:crates/asaroton-store/migrations` lists the PostgreSQL
files. For SQLite or MySQL, substitute the directory listed for that backend. After
migration, every row should report success and the ordered versions should match the
binary's list.

Asaroton brings the database to its own version when it starts, and answers nobody until that
is done. It is a matter of seconds on a small server. A large one can take minutes: a database
with 6 million events and 630,000 memberships took just over two. To know beforehand, run
`asaroton --config asaroton.toml migrate` against a restored copy.

### Going back to an earlier version

If the two versions have the same migrations, stop Asaroton, put the old binary back and start it.
If the new version has already added migrations, the old one refuses to start on that database, and
no command takes them back. Then the database has to go back too:

1. Stop Asaroton. Keep the database of the new version until you are satisfied.
2. [Restore](#backup-and-restore) the backup from before the upgrade into a new, empty database,
   with the files that belong to it.
3. Run the statements for its kind on the restored database, and remove
   `sliding-sync-connections.json` from `data_dir`.
4. Set `database_url` to that database, put the old binary back and start it.

```sql
-- PostgreSQL
SELECT setval(name::regclass, (extract(epoch FROM clock_timestamp()) * 1000)::bigint)
  FROM unnest(ARRAY['events_stream_seq', 'account_data_seq', 'receipts_seq', 'to_device_seq',
    'device_lists_seq', 'thread_subscriptions_seq', 'profile_updates_seq']) AS name;
SELECT setval('events_backfill_seq', (extract(epoch FROM clock_timestamp()) * -1000)::bigint);
UPDATE one_time_keys SET claimed_ts = extract(epoch FROM clock_timestamp()) * 1000 WHERE claimed_ts IS NULL
  AND (user_id, device_id) NOT IN (SELECT user_id, device_id FROM dehydrated_devices);
-- SQLite
UPDATE sync_stream_positions SET position = unixepoch() * 1000;
UPDATE event_stream_positions SET live = unixepoch() * 1000, backfill = unixepoch() * -1000;
UPDATE one_time_keys SET claimed_ts = unixepoch() * 1000 WHERE claimed_ts IS NULL
  AND (user_id, device_id) NOT IN (SELECT user_id, device_id FROM dehydrated_devices);
-- MySQL
UPDATE sync_stream_positions SET position = UNIX_TIMESTAMP() * 1000;
UPDATE event_backfill_position SET position = CAST(UNIX_TIMESTAMP() AS SIGNED) * -1000;
UPDATE one_time_keys k JOIN one_time_key_scopes s ON s.scope_id = k.scope_id
  SET k.claimed_ts = UNIX_TIMESTAMP() * 1000 WHERE k.claimed_ts IS NULL
  AND (s.user_hash, s.device_hash) NOT IN (SELECT u.user_hash, d.device_hash FROM dehydrated_devices h
    JOIN users u ON u.id = h.user_pk JOIN devices d ON d.id = h.device_pk);
```

Events, messages between devices (which bring the keys of encrypted rooms), receipts and everything
else in a sync are numbered, and those numbers are in the positions of clients and in the
transactions for application services. The old version would go on from the numbers in the backup and
give out once more what the new one gave out already. A client that has used the new version then
misses what comes in, until the old one has got further than that. The statements let the numbers go
on from the clock, which is past all that was ever given out. The last one counts the one-time keys as
given out: another device may have had one from the new version, and each is good for one use. The
devices upload new ones. The file has what the new version told its sliding sync clients. Without it
they start over with what is in the restored database. The statements do not make clients and other
servers fetch the device lists again.

What came after the backup is not in it: messages, uploads, new accounts and changed passwords. So
decide soon after an upgrade. `asaroton-deploy rollback` changes the binary only. After a migration
the server does not start until the database is back as well.

### Moving to another database

`asaroton convert-database` copies a homeserver's database to an empty one of another kind,
in any direction between PostgreSQL, SQLite and MySQL. Accounts, sessions, keys, rooms and
settings all go along, and clients continue with the sync position they had. Uploaded files
stay where they are, in `data_dir/media`.

1. Stop Asaroton and [back up](#backup-and-restore). Install the version you want to keep
   using and run `asaroton --config asaroton.toml migrate`, so that the old database has the
   schema of that version.
2. Create the new database, empty. For SQLite there is nothing to do: the file is made.
3. Set `database_url` in `asaroton.toml` to the new database. Give the old one in the
   environment, where other users of the machine cannot read its password:

   ```sh
   export ASAROTON_CONVERT_FROM='postgresql://asaroton:PASSWORD@localhost/asaroton'
   asaroton --config asaroton.toml convert-database
   unset ASAROTON_CONVERT_FROM
   ```

   The command copies one table after another. It then reads the new database back and
   compares every table and every counter with the old one, and ends with the number of rows
   that are the same in both.
4. Start Asaroton, check that an existing session works, and keep the old database until you
   are satisfied. What people do after the start is only in the new one.

The old database is only read. The command stops if something else still uses it
or if it changed in the meantime. A new database with something in it is refused and stays as
it is. If a conversion is interrupted, Asaroton refuses to start on the unfinished database:
remove it, create an empty one and start again. Links to events that the database does not hold
are possible in PostgreSQL and SQLite but not in MySQL; if there are any, the command names them
before it writes anything.

### PostgreSQL systemd deployments

For PostgreSQL installations managed by `scripts/deploy.sh`, its `status` command
prints `schema=` for the local host and the configured remote host. It queries both
hosts even if the local status command fails and exits with the first failed command's
status. The `running=` value
gives the first 12 hexadecimal characters of the installed binary's SHA-256 checksum.
The receiver reports `image=match` when the unit's main process is running those bytes,
`image=different` when it runs a different executable, and `image=unknown` when it
cannot verify the process.

For example, upgrading from schema 31 to a build whose last file is
`0038_token_oauth_grants.sql` applies migrations 0032 through 0038 on first startup.
The server applies all seven even when optional OAuth and registration features are
disabled. The `migrate` command also applies pending migrations. For the effect of
migration 0038 on existing sessions, see [Administrative sessions](#administrative-sessions).

Migration 0064 (SQLite: 0050) indexes `event_txn_ids`, which has two rows for every message that
a client of this server sent. The server answers when that is done: with three million rows after
28 seconds on PostgreSQL and a busy disk, and after 3 seconds on SQLite.

For systemd deployments, update the receiver on each target host from the tested checkout.
An administrator can run `deploy/systemd/install-deploy.sh` as root without arguments to
update an existing installation. This preserves the existing settings and SSH keys.
The installed receiver must answer `asaroton-deploy backup-protocol` with `1`. The
launcher checks every selected host before the first upload.

When a candidate needs migrations, the receiver stops the local Asaroton service,
creates a PostgreSQL custom-format dump of the database selected by the receiver's
`DB` setting and decodes the archive with `pg_restore --file=/dev/null`. It takes the
same precaution if either migration list is unavailable. An exact match between the
database and candidate histories skips the dump. Allow space in `BACKUP_DIR` (default
`/var/lib/asaroton-deploy/backups` with the standard settings). Use a private directory
under an administrator-controlled parent on each host. Install Python 3 on each receiver
host. The receiver uses its standard library to flush the verified dump to disk before
publishing it, then flushes the backup directory before starting the candidate.
The receiver logs the final path and retains earlier dumps.

The server is away for as long as the dump and reading it back take, and then for its migrations.
Of a large database that can be long, and most of it goes into the compression. With `pg_dump` 16 or
newer, built with Zstandard as the packages of Debian, Ubuntu and PostgreSQL are, this line in
`/etc/default/asaroton-deploy` makes it shorter:

```sh
DUMP_CMD='runuser -u postgres -- pg_dump --format=custom --compress=zstd:3 --dbname="$DB"'
```

A dump is a complete copy of the database, with everything that is deleted from it later. Set
`BACKUP_KEEP_DAYS=30` in `/etc/default/asaroton-deploy` to have dumps of more than thirty days old
removed at the end of each healthy deploy. The newest dump always stays, and so do files with
other names. Without the setting they all stay.

The receiver starts the candidate only after the dump succeeds. If the dump fails,
it removes the partial file and resumes the previously running service. Clients can
reconnect once the service has restarted. The archive includes committed writes up
to the stop. Keep the dump with the matching binary. Restoring it later returns the
database to that point in time. Keep regular backups of media, configuration and the server's other
files as described under [Backup and restore](#backup-and-restore).

A health check can time out while PostgreSQL is still applying a migration. The
receiver restores the old binary
automatically only if the database already recorded every candidate migration before
startup and the same complete list is present at the deadline. It leaves the candidate
installed and retains the replaced binary as `.replaced` if a migration was pending or
either list is unavailable. This includes candidates predating `migration-versions`
and custom `SCHEMA_CMD` settings that return only a numeric version.

After a deploy or rollback, the receiver verifies two consecutive times that the unit is
active, its main process runs the installed executable, and the client API answers.

If a deployment stopped after installing the candidate but before starting it, retry
the same release. When the receiver recognizes the interrupted deployment and the unit
is `inactive` or `failed`, it starts the installed candidate. If the migration lists
differ or either is unknown, it first creates and verifies a fresh dump, preserving
earlier dumps. If the candidate is already starting or running, the retry checks its
health without interrupting a migration.

If the active unit is running a different executable, a retry restarts it once when
the complete migration lists match. If a dump is required, the receiver leaves that
process running. Use the unit's `MainPID` to identify the running executable and
check `ExecStart` against the receiver's `BIN` setting before retrying.

If the timeout left the candidate installed, you can retry it or deploy a corrective
build. While recovery is pending, the receiver keeps the pre-upgrade binary in
`.replaced` and preserves `.previous`. If the corrective build also times out, it stays
installed because the earlier candidate may already have changed the database. Once
the receiver verifies recovery, it moves the pre-upgrade binary to `.previous`.

A `.replaced` file left by an older receiver can lack a record of the deployment it
belongs to. A same-checksum retry preserves it. Before a different upload needs that
slot, the receiver archives any distinct saved binary beside the installed binary with the suffix
`.recovery-<full SHA256>`. Manual rollback selects `.previous`, including during
recovery. Switching binaries does not restore the database. The selected binary can
apply pending migrations or refuse to start against a newer schema.

In the 31-to-38 rehearsal, SQLx stopped the schema-31 binary at startup because the
database contained migrations absent from that binary. The schema-38 binary reopened
the upgraded database. Restoring the pre-upgrade dump into a fresh database let the
schema-31 binary accept the original session and a fresh password login. For a full
recovery, restore the matching files as well. A restore recovers the state as of the
backup. See [Backup and restore](#backup-and-restore).

## Migrating from Synapse

Rehearse the move on an isolated machine or network. A rehearsal uses the same Matrix
identity as the live server and may contain real sessions and push registrations. Keep
client traffic, federation and outbound push traffic isolated during the rehearsal.

1. **Prepare the source.** The import reads the database of Synapse 1.128 or newer, and refuses
   an older one before it writes anything. Upgrade an older Synapse first, start it, and let it
   finish its background updates. Take a consistent copy of the Synapse PostgreSQL database,
   its signing key file and its `media_store_path`. Stop all Synapse writers while taking
   the final copy. Record the server name and the current key ID and public key from
   `verify_keys` in Synapse's `/_matrix/key/v2/server` response. Of several keys there, Synapse
   signs with the first one in its signing key file. That one signs here too, and the others are
   published as earlier keys. Choose an existing
   session, a room message and a local upload that you can check after the import.
2. **Prepare a fresh destination.** Set `server_name` in `asaroton.toml` to Synapse's
   original Matrix server name. Set `database_url` to a separate, empty PostgreSQL
   database owned by the Asaroton role and `data_dir` to a fresh writable directory.
   To keep the homeserver on SQLite or MySQL, set `database_url` to that database instead and
   create an empty PostgreSQL database besides, for use during the import only.
   Leave the Asaroton service stopped. Give the import process read access to the signing
   key, to the local media and to the source database: to its tables, and to its sequences as
   well, which have the numbers that Asaroton goes on after. For a role of its own:

   ```sql
   GRANT USAGE ON SCHEMA public TO synapse_reader;
   GRANT SELECT ON ALL TABLES IN SCHEMA public TO synapse_reader;
   GRANT SELECT ON ALL SEQUENCES IN SCHEMA public TO synapse_reader;
   ```

   If the role cannot read those numbers, the import says so before it writes anything. If an
   import stops partway through, retry with a fresh destination database and data directory. An
   import writes over the accounts, keys and settings that are there, and takes away nothing that a
   later copy of Synapse's database has no longer, such as a session that was signed out. So it
   refuses a database that Asaroton has served, one with an import that was cut short, and one with
   an import from another copy, also with `--force`: that goes over a finished import of the same
   copy again, for example with an option that was forgotten. A database that it refuses stays as it
   is. For the final copy use a fresh database, not that of a rehearsal.
3. **Import and compare.** In this example the two URLs refer to local databases.
   Substitute your connection settings and paths. The destination URL passed to the
   comparison script must refer to the database configured in `asaroton.toml`.

   ```sh
   SYNAPSE_URL='postgresql://synapse_reader@localhost/synapse_copy'
   ASAROTON_URL='postgresql://asaroton@localhost/asaroton'
   asaroton --config asaroton.toml import-synapse --from "$SYNAPSE_URL" \
     --signing-key /backup/synapse/server.signing.key \
     --media-src /backup/synapse/media_store
   scripts/compare-synapse.py "$SYNAPSE_URL" "$ASAROTON_URL"
   asaroton --config asaroton.toml show-key
   ```

   For a homeserver on SQLite or MySQL, add `--staging "$ASAROTON_URL"` with the URL of the
   extra PostgreSQL database. The import goes there first and is then
   [converted](#moving-to-another-database). Run the comparison script on that database, and
   remove it when you are done.

   Look for `import finished` and review any skipped events and missing media files in
   the import output. Under `left behind in Synapse` it counts what did not come along; see
   [What stays behind](#what-stays-behind). The comparison checks deactivation, administrator
   privileges, guest status, lock, suspension, shadow ban, account type and rate limit for each
   Matrix user ID. For active accounts it compares the display name,
   avatar URL and custom profile fields, along with each saved filter ID and its JSON
   definition. It expects deactivated accounts to have empty profiles. The report
   identifies profile mismatches by Matrix user ID.
   For each selected room it checks the room version and whether the room is listed
   in the public directory. Each local alias for a selected room must point to the same
   room after the import. The script compares each selected state group's ID, room and
   parent group. If the source parent is missing or belongs to an excluded room, the
   imported group must have no parent. For each event type and state key in a selected
   room, the script compares the current event ID and membership value. It reports
   current-state differences by room. It compares what each active account is in every room,
   also in those that it left, was invited to or knocked on, and whether it forgot the room.
   The script also checks email addresses, blocked rooms, registration tokens, quarantined
   media, record counts, latest stream positions and forward extremities. It prints `OK` when
   all comparisons agree. Investigate any differences before proceeding.

   Check the key ID and public key from `show-key` against the recorded Synapse key, then start
   Asaroton in isolation. Use the existing session to read the chosen message and
   download the upload. Check its contents, sign in again and send a message. For an
   account with custom notification rules, compare their order, enabled settings and
   actions with Synapse. The importer reports any rule setting it could not apply.
4. **Switch traffic.** Repeat the verified procedure on the final, frozen source.
   Before opening client or federation traffic, go through what stayed behind
   and check the settings for any external authentication service,
   application services and push delivery you use. Keep the original database, key
   and media together. Until Asaroton accepts live writes, you can route traffic back
   to Synapse and restart it. After live writes begin, reverting to the old copy would
   lose those changes.

The importer selects rooms with a membership record for an active local user and skips
rooms still listed in Synapse's `partial_state_rooms`. Let Synapse finish joining any
such rooms you need before taking the final copy. It also leaves out rooms of a version that
Asaroton does not know, such as the experimental ones whose name begins with `org.matrix.`, and
names each of them. Rooms that everybody on this server has left
come along too, so that they can be read back, and so do open invitations and knocks in rooms on
other servers. Deactivated accounts retain their
IDs. For active users the importer copies the display name, avatar and any custom
profile fields, including `m.tz`. It also copies sessions, keys, pushers, email addresses,
dehydrated devices and thread subscriptions. Messages between devices that wait for another server,
such as room keys, are sent by Asaroton in the same order. Events that a client scheduled come
along; one whose time has passed is sent when Asaroton starts. An email address signs in when
`asaroton.toml` has an `[email]` section. An account from the time when names could have
capitals signs in with its name in any case, and nobody else can register that name. Where two
accounts have names that differ only in that, each signs in with exactly its own, and a name typed
in another way is that of the one in lower case, if there is one. A deactivated account does not
count there when the other is active. Uploads come along
whoever made them, since a picture stays in its room when the account that sent it is
deactivated. Clients can finish a pending upload at its original MXC URI within Asaroton's
24-hour window, measured from the time the client reserved the ID on Synapse.
The comparison script checks each user's counts of pending and completed uploads. Uploads that
Synapse gave only to clients with an access token need one here as well: the import puts the
freeze of the [unauthenticated media endpoints](#operations) at the oldest of them, also when the
new server was started before the import and has a later time, and says which time counts. A server that
was imported before Asaroton did this can set `[media] legacy_frozen_since` to the time from which
Synapse asked for a token (`enable_authenticated_media`, on by default since Synapse 1.120).
The rooms that an application service lists in a directory of its own come along when
`asaroton.toml` names its registration; the importer reports the services it does not know.

Asaroton has no approval of new accounts. An account that waits for it in Synapse is locked by the
import, which lists these accounts. To let one in, an administrator unlocks it:
`PUT /_synapse/admin/v2/users/<user ID>` with `{"locked": false}`.

What administrators set comes along: locked, suspended and shadow-banned accounts, the
account types `bot` and `support`, rate limits per account, blocked rooms, registration tokens,
quarantined and protected media, and the reports that users made. Where a ban or a kick also hid
what the user had said in the room (Synapse's experimental MSC4293), those events come along
redacted by that ban. Asaroton has no such bans itself: it does not hide messages of that user that
it fetches from another server later.

Links to an OpenID Connect provider come along when `asaroton.toml` names that provider under
[`[[oauth.oidc_providers]]`](#link-an-external-openid-connect-account) during the import. Give it
the `id` that is its `idp_id` in Synapse's `oidc_providers`, or `oidc` when Synapse has it under
the older `oidc_config`. The link is made with the subject that Synapse stored, so this works when
Synapse identified accounts by the `sub` claim, as it does unless `subject_claim` or
`subject_template` says otherwise. People whose link does not come along can sign in with their
password and link the accounts again.

### What stays behind

The import counts these at the end, if there are any:

- rooms that Synapse had not finished joining, rooms of a version that Asaroton does not know, and
  rooms that no active account is or was in, with their addresses;
- phone numbers, since nothing here uses one;
- notifications by email: Asaroton sends its notifications to push gateways only;
- links to sign-in providers that `asaroton.toml` does not name;
- end dates of accounts, the version of the terms that an account agreed to, and account types
  other than `bot` and `support`;
- the pictures of link previews and the copies of files on other servers. Both are fetched again
  when somebody needs them, so a file is lost when its server no longer has it;
- events that an application service has not taken yet. Synapse sends these while it runs: leave it
  running until the queue is empty, if you can;
- scheduled events that an application service gave a time of their own;
- events that Asaroton cannot read, such as one with a fraction in a room of version 5 or older. The
  import names each of them. Where one was in the state of a room, that entry is left out of it, and
  the import says which entry the room now lacks.

PostgreSQL does not keep a NUL character in what it reads as JSON or text. It is left out of names,
settings, keys and messages between devices. Events stay as they are.

Not counted: which experimental features Synapse switched on for single accounts, and which events
other servers had missed: they fetch those when the next event in the room reaches them. Nor
presence, typing notifications, unread counts (they are made anew from the read receipts), and
statistics such as the daily active users. Settings in `homeserver.yaml` do not come along either;
set what you need in `asaroton.toml`. When Synapse has a `pepper` in its `password_config`, the
imported passwords do not work, and everybody needs a new one: sessions go on.

## Federation

Other servers reach `https://<server_name>:8448` (or the address given by
`/.well-known/matrix/server` or an SRV record). Either give the federation listener a
certificate (see "Without a reverse proxy" below) or terminate TLS in a reverse proxy in front
of it. The client listener is plain HTTP by default and is normally proxied with TLS as well.

For outgoing joins, knocks and leaves, Asaroton tries each remote server once, in the
order it first appears in the candidate list. After a successful join, the INFO message
`joined a room on another server` names the successful server in `via`.
`via_attempts` counts the candidates tried, and
`total_ms` measures elapsed time from the first attempt through completion. The
`send_join_ms`, `check_ms` and `store_ms` fields measure the successful attempt's
`send_join` exchange, verification and storage, respectively.

### Private federation

By default Asaroton federates with the public Matrix network. For **one standalone
server**, set `disabled = true` or `allowed_servers = []` in the existing `[federation]`
section of `asaroton.toml`. Either shuts down federation on both listeners. Local chat,
push notifications and application services continue to work. `disabled = true` takes
precedence over any list.

For **a private group of servers**, use the same list on every participant and restart
each server. For example, on both of these servers use

```toml
[federation]
allowed_servers = ["north.example.org", "south.example.org:8448"]
```

Use the exact Matrix server names found in user IDs, including a port only where the ID
includes one. The local name is implicit. There are no wildcard or subdomain matches.
On a Synapse participant, use the same names in
[`federation_domain_whitelist`](https://element-hq.github.io/synapse/latest/usage/configuration/config_documentation.html#federation_domain_whitelist).

- Asaroton checks signed requests against the list before looking up keys, and checks
  outgoing requests before discovery. It skips unlisted destinations when queuing
  messages. Old queued items for removed partners remain subject to normal expiry and
  may be sent if you later add a partner back.
- With a list, Asaroton uses only explicitly configured `trusted_key_servers` on that
  list, and names the others in the log when it starts. It no longer defaults to asking `matrix.org` for signing keys. For a private
  certificate authority, set `extra_ca_certs` to an array of PEM file paths.
- Asaroton checks current joined members when admitting users to a room. It refuses to
  import a remote room if a joined server is outside the list or the resident returns
  incomplete membership. Matrix supplies the state **after** the signed join. The
  resident may already have shared the join, including the user's ID and profile.
  Asaroton then requests a leave, which can fail. Every partner must enforce the same
  boundary. A partner can omit members or share data with others.
- Review existing rooms before tightening a list. The setting does not remove members,
  erase history or split an existing room. For a clean separation, create new rooms
  after all servers have switched.

To let signed-in users other than guests inspect the configured list, set
`whitelist_endpoint_enabled = true` in `[federation]`. By default the Synapse-compatible
`GET /_synapse/client/v1/config/federation_whitelist` endpoint is off. When enabled it
requires a bearer token. A standalone server reports `whitelist_enabled: true` with an
empty list. An open server reports `whitelist_enabled: false`.

**Network isolation.** The list controls Matrix identities. An allowed server can
delegate to a different host. Public endpoints such as signing keys and version
information can still be reachable. For a closed network, also limit incoming and
outgoing traffic with firewall rules, including the client listener and any reverse
proxy on port 443. For peers on private addresses, exempt only their required ranges
in `allowed_internal_ranges`. Those exceptions also apply to URL previews, push
gateways and media redirects. Ranges in `denied_ranges` are reached by none of them.
Review those services and any bridges separately.

## First admin

For accounts managed by Asaroton, you can create the first admin while public registration
is closed. Generate a secret with `openssl rand -hex 32` and set `shared_secret` to that
value in the configuration file's `[registration]` section. Keep `enabled = false` for
closed registration. Start or restart Asaroton so it reads the setting.

With Docker Compose, run the helper **on the host** from the repository root, using the
configuration file mounted into the container. It prompts for the new account's password.

```sh
scripts/adduser.py NAME --admin --config deploy/data/asaroton.toml
```

For the supplied systemd service, `sudo scripts/adduser.py NAME --admin` reads
`/etc/asaroton/asaroton.toml`. Replace `NAME` with the account's local name.
Omit `--admin` to create an ordinary account. Behind a reverse proxy, set the top-level
`public_base_url` to the HTTPS address clients use to sign in.

To promote an existing account, including one created through public registration, add its
full Matrix user ID to the top-level `admins` list and restart Asaroton. An existing admin
can also grant the role through the Synapse-compatible API under `/_synapse/admin/`, which
supports managing users and rooms, deletion, history purge and server notices.

### Hear about reports

When someone reports a message, a room or a user, every local administrator gets a server
notice naming the reporter, what was reported, a link to it and the reason. This needs
`[server_notices] enabled = true`; without it reports are only stored, and the log says so.
One reporter's reports beyond five in an hour are stored without a notice each; the next
notice says how many were held back. All reports stay listed in the
[administration API](admin-api.md) and in Ketesa's moderation reports.

### Send notices to users

With `[server_notices] enabled = true` an administrator can write to a user in the name of the
server (`POST /_synapse/admin/v1/send_server_notice`). The notices come from an account of the
server itself, `@server:example.org`, or the name in `user_localpart`, and reach users whatever
they have set about invitations, also when they ignore that account. The server makes the account
when it starts, and nobody can sign in to it: registration, application services and administrators
cannot have it. After a change of `user_localpart` the former account speaks for the server no
more: who ignores it does not see its old notices.

`display_name` is the name of that account and of the rooms that it makes. When you change it, the
account has the new name from the next start on, also in place of one that it got through the
administration API, and its rooms follow in the background. Rooms that exist keep the name that
they were made with.

An account that the server uses itself, this one or the one of the announcement rooms, cannot be
deactivated, locked, suspended, shadow-banned or made an administrator (403). If that was done
with an earlier version, undo it and restart the server: `PUT /_synapse/admin/v2/users/{user}` with
`{"deactivated":false,"locked":false,"suspended":false}`, and for a shadow ban
`DELETE /_synapse/admin/v1/users/{user}/shadow_ban`.

If the name belongs to somebody, that account stays as it is, no notices are sent, and the log has
an `ERROR` line at each start (`no server notices are sent`). Set another `user_localpart` then. An
account that an earlier version made for the notices is recognised and goes on sending them. That
is an account that has sent a notice, with no password, device, linked identity, email address or
settings, and in no room that somebody else made.

### Appoint a room administrator

When a room needs a new administrator, a homeserver administrator can use
`POST /_synapse/admin/v1/rooms/{room_id_or_alias}/make_room_admin` with an
[administrative session](#administrative-sessions). Supply an empty JSON object
to select your own account, or a full Matrix user ID such as
`{"user_id":"@alex:example.org"}` to select someone else. Percent-encode the
room ID or alias when using it in a URL.

In [Ketesa](https://github.com/etkecc/ketesa), sign in to the homeserver as a
server administrator. Under **Rooms**, search for the room by alias, open its
name and select **Members → Assign admin**. Enter the target user's Matrix ID
and confirm with **Make admin**. Ketesa 1.5.2 also provides account and device management, room blocking, moderation
reports, media inspection, registration tokens and federation diagnostics. See the
[operator route catalogue](admin-api.md) for availability and storage-specific details.

The homeserver sends a normal power-level event on behalf of a joined local
member who can grant the role. Like Synapse, it considers members listed in
the room's power levels and creators with implicit authority. The target
receives the highest eligible local member's level,
or level 100 when acting through a creator of a version 12 room. The original
creators keep their special role. If all eligible members belong to another
homeserver, ask one of them or their homeserver administrator for help. In a
private room, a new invitee must accept the invitation to use the role. When their
settings refuse or ignore an invitation from that local member, the answer is an error
and nothing is granted.

## Registration by invitation

For local Matrix accounts, set `enabled = true` and `require_token = true` in
`[registration]`. A local operator can issue a single-use invitation after the
database has reached migration 0034. For a code that expires in one hour, run

```sh
asaroton -c /etc/asaroton/asaroton.toml registration-token --valid-for-seconds 3600
```

By default a code lasts 24 hours. Give the printed code privately to the person
creating the account. The database stores its digest and expiration time. The
classic Matrix registration form accepts the code, as does browser registration
when enabled under `[oauth]`. Both use the same invitations. If the requested
username is already taken, the person can choose another name and use the same code.
A successful registration consumes the code.

## Verified email at signup

Set `require_email = true` in `[registration]` to require mailbox verification
for new public accounts. Enable registration and configure mail delivery under
`[email]`. The setting is off by default. Existing accounts can continue signing in.

Classic Matrix clients request a code at `/_matrix/client/v3/register/email/requestToken`,
confirm it at the returned `submit_url`, and complete the `m.login.email.identity`
registration stage. On the OAuth signup page, request a code and enter it in the
same browser. If the browser form asks for a fresh code after a failed signup,
request one before submitting again.

Both flows verify the exact mailbox local-part and fold the domain to lower case.
A successful signup attaches that address to the new account, where it is
available for sign-in. Invitations and terms can be required alongside the
mailbox. Account creation, mailbox attachment, terms recording and invitation
redemption commit together.

## Terms at signup

To require agreement when people create a local account, add a `terms` entry in
`[registration]`. Publish the terms at a versioned HTTPS URL and change the
version when the text changes. A minimal configuration looks like this.

```toml
[registration]
enabled = true
terms = { version = "1", url = "https://matrix.example.org/terms/1" }
```

Classic Matrix clients receive the terms in the registration challenge. The OAuth
signup page shows a link and asks the user to accept. When invitations are also
required, the same signup must satisfy both conditions. Migration 0035 records
the version, URL and time of acceptance when the account is created. Existing
accounts can continue signing in. The default configuration does not request agreement.

## Authentication service

With `[mas] enabled = true` Asaroton validates access tokens through Matrix Authentication
Service and MAS provisions users and devices through `/_synapse/mas/*`. In the MAS
configuration set `matrix.kind: synapse`, `matrix.homeserver` to the server name,
`matrix.endpoint` to Asaroton's client listener and `matrix.secret` to the same value as
`mas.secret`. Route `/_matrix/client/*/login`, `/logout` and `/refresh` to MAS in the reverse
proxy; Asaroton answers them with an error when delegation is on. Clients discover MAS through
`/_matrix/client/v1/auth_metadata` and `/.well-known/matrix/client`.

Asaroton does not keep the email addresses that MAS sends along with a user (`set_emails`). The
administration API shows none and finds nobody by them: look them up in MAS.

## Operations

- `rate_limiting`: token buckets per client address (logins, registration, and the public room
  list and room summaries for who is not signed in: `directory`; codes from verification mails
  count at the rate of logins, apart from them) and per user, on all devices
  together (sends, joins, invites and link previews that have to be made), returning
  `M_LIMIT_EXCEEDED` with `retry_after_ms`. Setting one's presence and changing a field of one's
  profile count at the rate of sends, each apart from those and from each other. The people invited along with a new room count as
  invites as well, and there can be no more of them than the `burst` of `invites` (10 by
  default). An application service that acts as one of its
  users is counted per user, unless its registration has `rate_limited: false`; what it does
  as itself is not counted.
  For calls there are two: `calls`, per user, for the tokens to join one and the delayed
  leaves handed to the server (200 at once, then one every two seconds: a client may need a
  token of each server that has somebody in the call); and `calls_per_origin` (300 at once,
  then two a second) for all users of another homeserver together, and for each client address
  from which older clients show OpenID tokens. Behind a reverse proxy that needs
  `trust_x_forwarded_for`, or all of these are one address.
  Whether these are on or not, an account takes ten wrong passwords at once and then one every six
  seconds. Those tried in an app that is signed in, those at `/login` with a name, and those with
  an email address or on the OAuth pages are counted apart. So are, of the last two, those from an
  address where the account signed in before (the last eight, until a restart). A name that nobody
  has is answered in the same way. The OAuth pages limit the sign-ins of each client address
  besides.
- `retention`: a periodic job purges non-state events older than a room's
  `m.room.retention` `max_lifetime` (or the configured default), by their own time and by when
  they came here. A room's own lifetime is
  clamped into `allowed_lifetime_min_ms` (default one day; `0` turns it off) and
  `allowed_lifetime_max_ms` (none by default), as MSC1763 describes.
- A display name can have at most 512 characters and the address of a profile picture 1024 bytes,
  whoever sets them: a longer one is 400 `M_PROFILE_TOO_LARGE`. Of a longer name that an account has
  from an earlier version the first 512 characters are shown, and such an address is not shown.
- The name of a device can have at most 512 characters as well (400 `M_TOO_LARGE`), whoever sets it.
  Of a longer one from an earlier version, or from another server, the first 512 are shown.
- A whole profile, with the name, the picture and all other fields, stays below 64 KiB. A change
  that would make it larger is 400 `M_PROFILE_TOO_LARGE`.
- A status message (`PUT /presence/{userId}/status`) can have at most 4096 bytes.
- An application service, or a reverse proxy before it, that answers a transaction with 413 is sent
  it in parts: first the events and then the typing notices, receipts and presence, and after
  another 413 half as much each time. Nothing is left out but a single piece of such ephemeral data
  that is still too large. A single event that is refused with 413 is tried again until it is
  taken, at most five minutes apart, and what comes after it waits; the log has a warning each time.
- Transaction IDs of clients are known for thirty days: a request that is sent again within that
  time is not done twice. So are the changes to the devices and keys of users; of older changes the
  last one of each device stays, which is all that a sync needs. What is older is removed five
  minutes after a start and then once a day, while the server goes on. With millions of rows the
  first time can take hours.
- Logs go to standard output. What is logged is `[logging] filter`, by default
  `info,asaroton=debug`: everything from `info` on, and of Asaroton itself also `debug`.
  `RUST_LOG` takes its place when it is set.
- Outbound federation: events and to-device messages are sent as soon as they are queued.
  Transactions that carry only presence, typing, receipts or device lists are paced: bursts
  share a transaction, each destination gets at most 30 at once and then one every 5 seconds,
  and all destinations together stay under `federation.max_edu_transactions_per_minute`
  (600 by default). A minute with more transactions than that logs an error ("outbound
  federation is unusually busy"). A transaction that fails is retried unchanged, with the
  same ID, backing off from 2 seconds to an hour and waiting longer when the destination
  asks; only a `400` or `403` answer discards it. A queued event or EDU without a canonical
  JSON form cannot be signed: it is left out, and logs an error with its row and type.
  Once an hour Asaroton forgets inbound transactions older than a day and, for destinations
  that have been failing for a week, drops of what is queued all but the newest event per
  room, the newest membership in it of each user of this server, the newest news of each
  user's devices and the to-device messages of the last week.
- Inbound federation: a transaction from another server that fails on a fault of this server
  (typically the database pool timing out) is answered with `500 M_UNKNOWN` and not noted as
  received, so that the other server sends it again; each such attempt logs a warning ("an
  incoming transaction failed on a local error"). On the next attempt, events that were stored
  are skipped, and a to-device message whose `message_id` was taken in before is not delivered
  again (those IDs are kept for a day). What is wrong with an event itself still gets a 200
  with that event's error. An event or EDU that fails again after three failures, the first of
  that server at least `federation.local_failure_retry_secs` (300 by default) ago, is left out
  and logged as a warning ("keeps failing on a local error and is left out"): an error that does
  not go away must not hold up that server for good. Failures count only while the database takes
  another write, so nothing is left out in an outage of it, however long.
- Inbound federation: an event is checked against the events it cites as its authorisation.
  When one of those cannot be obtained (the server that has to hand it over is down, or it
  is signed with a key that nobody can produce at the moment) the event cannot be checked.
  It is then set aside: kept, but not shown, and logged as a warning ("an event could not be
  checked and is set aside"). It is tried again after `federation.unchecked_event_retry_secs`
  (120 by default), then after ever longer waits up to six hours, for a week. Once the
  missing event can be had, the event gets its normal checks and reaches clients as a
  message that arrived late, together with the events that were rejected meanwhile only
  because they cite it. A warning "giving up on an event that was set aside a week ago"
  means it never could be checked. Leaving and rejoining a room has Asaroton fetch the
  room's state afresh and looks at its set-aside and rejected messages again; that is the
  way to repair a room by hand.
- After an outage that is too long to catch up with, the state of a room comes from another
  server. While a part of it cannot be fetched or checked (a server that is too busy, or one that
  does not answer for its keys, also when a notary has none of them), new events of that room wait
  rather than being judged by half a state, for at most five times
  `federation.unchecked_event_retry_secs`, or ten times that when each new event lacks yet another
  part. Then the room goes on without it, and a warning "going on without an event of the state
  after a gap" names each event that is left out. It does so at once when all that it lacks are
  keys of servers to which nothing has got through for more than a day. The next event of the room
  brings in those that wait. When none comes, Asaroton asks for them again by itself, at the times
  given above: for the last twenty that a server sent for a room, as these bring in the ones
  before them.
  What was left out because its server does not answer for its keys is looked at again as after a
  join (see below), for the last four gaps of a room. What can be checked then comes into the room
  with an event of a user of this server that clients do not show, if it holds against what the
  room has by then: a ban does, unless it was taken back, and a topic that is older than the one
  that is there does not.
- A ban or a kick that cannot come into the state of a room yet, as the member event of its user
  cannot be checked, counts all the same for what that user sends: Asaroton does not show it. The
  log says so ("a ban or kick cannot come into the state of the room for now"). The user stays in
  the member list, and their server goes on getting what is sent in the room. This is over when the
  ban is in the state or is refused, when somebody else than that user gives them another membership
  (after a ban an invitation does not count), and after a kick or an unban when the user comes back.
  In a room with a policy server only a ban or a kick that carries its signature counts like this.
  For users of this server the state alone decides.
- Once, from ten minutes after the first start of the version that brings it, Asaroton compares
  the state of each room that it shares with other servers with what one of them has: the state
  before an event which that server sent itself. It asks about one room at a time, with ten
  seconds in between, so a few hundred rooms take about an hour. Nothing in a room changes. For a
  room in which the other server has more, the log has the line "another server has more in the
  state of a room than this one", with the types of those events: `lacking` for what this server
  does not have in the state of the room, `refused` for what it has refused, and `unread` for how
  much could not be read. The last line, "the state of the rooms was compared with what other
  servers have", counts the rooms: `looked_at`, `skipped` (no server could be asked, or it gave no
  answer), `different`, and `unclear` when all that differs could not be read. A room that lacks
  something is repaired by hand as above, by leaving and rejoining it. A restart halfway begins
  the look anew, and pausing the background work of the [admin API](admin-api.md) holds it up.
- The state of a room that is joined over federation counts by the signatures of the servers
  that sent it. What belongs to a server that does not answer for its keys during the join is
  left out, unless a notary has them, and one line in the log gives the numbers ("part of a
  joined room could not be checked"). Those servers are asked again after
  `federation.unchecked_event_retry_secs`, and three more times with pauses that are four times
  as long each: with the default the last is almost three hours after the join. When one
  sends something in the room before that, what belongs to it is looked at right away. What
  can be checked then is in the room from that moment, with the messages that were refused
  for want of it. The line "part of a joined room stays out" tells what is given up in the
  end, which is normal in old rooms: many of their servers are gone.
- A resident may send events while Asaroton is still joining its room. An incoming
  transaction with events for that room waits for the join to finish before processing
  any part of the transaction. Normal room and membership checks then apply, including
  after a failed join. Up to 16 transactions can wait at once, each for up to 60 seconds
  across all its rooms. At either limit Asaroton returns `503 M_UNKNOWN` and leaves
  the transaction unrecorded so the sender can retry it.
- Events for a room this server is not in are refused and counted; once an hour a line
  "refused events for rooms this server is not in" gives the total and the busiest room. They
  arrive as long as another server lists an account of this server as a member there. If
  this server has no record of that membership (the room was left out of a migration),
  `scripts/leave-unrecorded.py` sends a proper leave through a server in the room; it takes
  a list of room, user and servers, and uses `POST /_asaroton/admin/v1/remote_leave`.
- A signature on an event counts only while its key was valid: in room versions 5 and later
  an event dated after the validity its server states for the signing key is refused, as
  the specification requires.
- The number that a push brings for the app's icon (`counts.unread`) is that of the rooms with
  something unread, as most clients show it; `[push] badge = "messages"` makes it that of the
  unread messages, of which the specification speaks. An open invitation adds one to either, unless
  the user ignores who sent it, or their invitation settings or push rules hold it back. When the
  number goes down because the user read on another device, answered an invitation or left a room,
  or because a message was removed, the user's push gateways get a notification with the number
  alone: once there was nothing more to read for five seconds, or after half a minute, and only if
  they were told a higher number since the server started. Zero is sent as `0`, not left out.
- URL previews can be switched off with `[media] url_previews = false`: `/media/preview_url`
  then answers 403 `M_FORBIDDEN`, and the `m.preview_url` capability tells clients (Matrix
  v1.20) so that they stop asking. The pictures of previews are held to `[media]
  preview_pictures_max_mib` on disk (1024 by default; 0, no limit): beyond it those fetched
  longest ago are removed, and a preview that is asked for again fetches its picture again.
- Copies of other servers' media can be held to `[media] remote_cache_max_mib` on disk,
  thumbnails included (0, no limit, by default; 10240 holds them to 10 GiB). Beyond it the
  copies fetched longest ago are removed, hourly and after fetches, and fetched again when
  asked for; those of a server that is gone are lost. Without a limit, users can fill the
  disk by asking for other servers' large files. One fetch per file runs at a time, either way.
- A file of another server is in memory while it is fetched. It is fetched as a small one first, up
  to 4 MiB: eight at once from one server and 32 in all. One that turns out larger is asked for
  again, up to 100 MiB: three at once from one server and six in all. With every place taken by the
  largest file for it, that is some 730 MiB, and up to twice that for a moment, as each is copied
  out of the answer it came in. This does not depend on the settings.
- A user may upload files of `[media] max_upload_mib` at most (100 by default), which clients are
  told, and `max_upload_per_day_mib` a day together (0, no limit, by default). A day goes from
  midnight to midnight UTC, and a small file counts for 4 KiB. An upload that would make it more is
  refused with 403 `M_FORBIDDEN`. The limit of a day does not hold for the users of an application
  service with `rate_limited: false`, nor for an account whose rate limit an administrator took
  away. A higher `max_upload_mib` needs a reverse proxy that lets it through, and other servers may
  not fetch files that large: Asaroton fetches those of others up to 100 MiB, whatever is set here.
- Uploads are kept until their uploader or an administrator deletes them. Deleting a message does
  not delete the file it shows; an app can ask for that separately, for the user's own uploads.
  See [deleted files](storage.md#deleted-files).
- The deprecated unauthenticated media endpoints, `/_matrix/media/v3/download` (with and
  without a file name), `/_matrix/media/v3/thumbnail` and their `r0` forms, are frozen, as
  Matrix v1.11 asks: they serve only media stored here before the freeze, which is local
  uploads completed by then and other servers' media cached by then, thumbnails of it
  included. Anything newer gets 404 `M_NOT_FOUND`, also when it exists, and nothing is
  fetched from other servers for them, so that nobody without an account can make the
  server fetch, keep and serve other servers' files. Clients that support v1.11 use
  `/_matrix/client/v1/media/*`, which needs an access token and is not affected. The
  freeze time is recorded in the database (`server_settings`) at the first start that does
  not leave the endpoints open, and kept: links to media from before that start keep
  working. `[media] legacy_frozen_since = 2026-12-01T00:00:00Z` puts it elsewhere (it wins
  over the recorded time, which stays). `[media] legacy_unauthenticated` is `"frozen"` by
  default; `"open"` serves everything and fetches for anyone, as before; `"off"` answers
  404 to everything. The start logs one line saying which. Refusals are not logged.
- URLs that somebody else chose only lead to the public internet: URL previews (the page,
  its redirects and its image), the gateways of users' pushers, media that another
  homeserver redirects to, and other homeservers (their names, `.well-known` answers and its
  redirects, SRV targets). Loopback, private, link-local and similar addresses are refused,
  also when a public name resolves to them, so that nobody can make the server talk to
  services on its own host or network. A push gateway, homeserver or other target on an
  internal address needs its range listed in `federation.allowed_internal_ranges`; servers
  listed in `federation.insecure_http_servers` (test servers) are exempt. Application
  services are configured by the operator and are not affected.
- The host of the server can have public addresses, and so can its neighbours: the other hosts
  on the networks of its interfaces, which are read for each request. An address from DHCPv6 comes
  without its network, and there the routes of Linux say what is on the same link. If they do not,
  nobody counts as a neighbour; a range in `denied_ranges` closes it then. URL previews, push
  gateways and media redirects lead to the host itself only on ports 80 and 443, so that a site
  on it has its previews. The same goes for neighbours with a public IPv4 address, which with a
  hosting company are often the servers of other customers. They lead to no neighbour's IPv6
  address, as at home a printer has one as well; a site that also has an IPv4 address is
  reached there. Other homeservers can be neighbours and are reached there on any port, only the
  redirects of their `.well-known` stay on ports 80 and 443 there. A push gateway or site that
  this refuses (`not pushing to this gateway` and `URL preview failed` in the log say why) needs
  its address in `federation.allowed_internal_ranges`.
- What the server has nothing to look for at goes in `federation.denied_ranges`. Nothing is
  reached there, other homeservers included, and it wins from `allowed_internal_ranges`. List
  there a public IPv4 network that is yours alone, when what its hosts serve on ports 80 and 443
  is not for the world. The server cannot see from its interfaces which other public addresses
  lead back to it or are yours: the address of a router with port forwarding, that of the host
  around a container, other hosts of yours.
- `deploy/systemd/asaroton.service` is the unit the server runs under. It restarts the server
  when it dies, and gives up after ten failed starts within a minute, so that a start
  that cannot succeed is not tried every three seconds for ever. A database that cannot be
  reached does not count as such: each start waits half a minute for it. A unit that gave up has
  to be cleared with `systemctl reset-failed asaroton` before it starts again.
- On SIGTERM (`systemctl stop` and `restart`, so every deploy) the server takes no new
  connections, answers the syncs that are waiting, gives the requests it is working on five
  seconds to finish and then ends with status 0. Its last log line says whether every
  request was finished or how many were not. `TimeoutStopSec` of the unit, 90 seconds unless
  set, has to stay above those five seconds.
- With `NotifyAccess=main`, `FileDescriptorStoreMax=4` and `FileDescriptorStorePreserve=restart`
  in the unit (systemd 254 or later), the server hands systemd a copy of each listening socket
  it binds, and the next process of the service takes them back (matched by address): during
  a restart the sockets stay open, so a request waits a few seconds and is answered instead of
  being refused, and the proxy in front gives no 502. A `systemctl stop` releases them, so a
  stopped server stays stopped; a changed `bind` takes effect after a stop and start, not a
  restart (the old socket is reported as unused). The log says per listener whether it is
  `bound here` or a `socket from systemd`. Sockets from a socket unit are taken the same way.
  `scripts/fdstoretest.py` tries it on a systemd user instance.
- `deploy/systemd/` also holds a watchdog that runs beside Asaroton as its own service and stops
  it when it floods other servers. A homeserver that misbehaves bothers every server it federates
  with, and an hour of downtime is better than that. It looks at what each server gets, as one
  message in a room with thousands of servers is as many transactions:
  - more than 1000 transactions in a minute (`MAX_TXN_PER_MIN`) on top of 30 for each server that
    got any (`MAX_TXN_PER_SERVER`);
  - more than 5000 rows in the queue (`MAX_OUTBOX`), with more than 100 for half of the servers
    (`MAX_OUTBOX_PER_SERVER`).

  Both numbers come from PostgreSQL and not from the log, which has text in it from others. With
  SQLite or MySQL it only watches the processor and the disk: set `DISK_PATH` there.
  It logs the reason to `/var/log/asaroton-watchdog.log` and syslog and mails it to
  `WATCHDOG_MAIL_TO` (default root; set it where root's mail stays on the host). It also mails, and
  stops nothing, when Asaroton keeps using more than 90% of a processor (`MAX_CPU`) for ten minutes,
  and, once each time, when the disk that holds PostgreSQL's data has less than `MIN_FREE_GB` free
  (default 10). Install it with
  `deploy/systemd/install-watchdog.sh [UNIT [DBNAME]]` as root; it is enabled at boot and
  never starts Asaroton again by itself. Thresholds go in `/etc/default/asaroton-watchdog`.
- `deploy/systemd/asaroton-deploy.sh` installs a new binary on a host: it compares the
  checksum with the one announced, runs `--version` as the service user, restarts, waits for
  the client API to answer and checks the [migration history](#upgrading-an-existing-asaroton-database)
  before automatically restoring the previous binary on a timeout. It clears the unit's failed state
  before each restart: a binary that fails at once runs into the unit's start limit within the
  minute the tool waits, and the restart with the old binary would otherwise be refused.
  `install-deploy.sh` sets it up and
  can admit an ssh key that is allowed to run only this tool. `scripts/deploy.sh` drives it:
  it deploys what is on `origin/main` after `scripts/check.sh` passes, the building machine
  first, then checks the local status after half a minute. It proceeds to the remote host
  when the installed checksum matches the release, the unit is active, HTTP returns 200
  and the receiver reports `image=match`. With a legacy local receiver that omits the
  image field, the launcher warns and uses the checksum, unit and HTTP checks. Earlier
  launchers ignore the image field. Each release builds in a temporary directory under
  Cargo’s configured target directory. The launcher removes it after deployment.
- With a room of more than 100,000 members, count on about 2 GiB of memory for Asaroton, and on about
  4 GiB with several of them: estimates from
  [measurements](performance.md#whole-states-of-very-large-rooms-2026-12-28). The database comes on
  top of that. The process stays as large as it was at its peak, though most of that is free inside it
  and is used again.
- What comes from other servers has a bound of its own within that. The answers to joins of large rooms
  take 1 GiB of text together at most, and the states and authorization chains that are fetched for
  received events take 1 GiB of memory together at most. A join whose answer does not fit fails, and the
  client is told to try again later. An event whose state does not fit waits and is looked at again; the
  log then says `there is no memory now for what … builds on`.
- `scripts/loadtest.py` is a synthetic client swarm for capacity checks and
  `scripts/fuzz.sh` runs the fuzz targets under `fuzz/` (needs the nightly toolchain).

## The request log

Asaroton logs one line for every request it answers, at INFO under the target
`asaroton::request`, whatever runs in front of it (nginx, another proxy, or nothing). When
whoever reads the log is held up (journald, by a slow disk), lines wait in memory and come later:
the time in the line is when it happened. Beyond 8 MiB lines are left out, and a warning says how
many. Each entry of the log is one line: control characters in it are written out, a line break as
`\n`. Unlike a proxy's access log it says who asked and which Matrix error came back. A line has,
when known:

| Field | What |
|---|---|
| `method` | `GET`, `POST`, ... |
| `route` | the endpoint's path with its parameters as names, e.g. `/_matrix/client/v3/rooms/{room_id}/messages`; for a path that is no endpoint, the path as asked (at most 120 characters). Never the query string, which can carry an access token. |
| `status` | the HTTP status |
| `ms` | milliseconds until the answer's head was sent (a sync that waits for news counts its wait; a download counts until its first bytes) |
| `bytes` | the length of the answer's body, when known in advance |
| `user`, `device` | the signed-in account and device (after an application service's `user_id`/`device_id`) |
| `server` | the server that signed a federation request |
| `errcode` | the Matrix error code of an error answer |
| `detail` | for `M_UNKNOWN_POS` only, the error text, which says why a sync position was not taken: no such connection (expired, dropped to stay within the limits, or never made), the connection was started over (a request without a position on it, such as a second process of the same client), older than the last two answers, or too many receipts changed since it |
| `agent` | the client's `User-Agent`, at most 120 characters |
| `client` | the client's address, only with `request_client_address = true` under `[logging]`; behind a reverse proxy it is the proxy's own address unless `rate_limiting.trust_x_forwarded_for` is on (then the last `X-Forwarded-For` entry, the one the proxy added) |
| `origin` | the HTTP(S) origin supplied by the client, for example `https://chat.example.org`. If the `Origin` header is absent, Asaroton extracts the origin from `Referer`. Only the scheme, host and optional port are recorded. Use this field to recognize a web app whose user agent names the browser. |

For example:

```
INFO asaroton::request: request method=GET route=/_matrix/client/v3/rooms/{room_id}/messages status=200 ms=70 bytes=1844 user=@alice:example.org device=XROYZYYEQG agent="Element X/1.0"
INFO asaroton::request: request method=POST route=/_matrix/client/unstable/org.matrix.simplified_msc3575/sync status=400 ms=3 bytes=82 user=@alice:example.org device=XROYZYYEQG errcode=M_UNKNOWN_POS detail="Unknown or expired sliding sync position: no such connection." agent="Element X/1.0"
```

The log includes CORS preflight responses. A proxy can also answer before a request reaches
Asaroton, for example if the server is down. Such requests have no Asaroton log entry.
A missing entry cannot establish which status a proxy returned or whether the client
received the response body.

`asaroton::request=off` in `logging.filter` switches it off. Sync answers and failures have
lines of their own at DEBUG (`sliding sync answered`, `sliding sync failed`, `sync answered`,
`sync failed`) with the connection and how long the server waited. With the embedded
authorization server enabled, its requests are recorded under the configured OAuth mount.
The logged route omits dynamic identifiers and query parameters.

When a successful read of the event authorization graph takes at least one second,
the store logs `slow auth subgraph read` at INFO. `seed_count` is the number of
starting events and `edge_count` is the number of links returned. `acquire_ms`
measures time spent obtaining a database connection. `fetch_ms` covers the query
and transfer of its results to the server process.

## Sign-in through OAuth 2.0

With `[oauth] enabled = true` Asaroton serves the spec's OAuth 2.0 API itself: the
authorization server [Lithostroton](https://github.com/Oele/lithostroton) runs in the process,
on the client listener under `oauth.path` (default `/_lithostroton`). Clients find it through
`/_matrix/client/v1/auth_metadata`; its issuer is `public_base_url` + `oauth.path`. It has
login and consent pages, client registration, the authorization code flow with PKCE, refresh
and revocation, and (with `oauth.device_authorization`, on by default) the device
authorization grant and the rendezvous (under `/_matrix/client`) that signing in with a QR code uses,
and account pages (sessions, password, cross-signing reset and account deactivation) at
`oauth.path` + `/account/`. Users can confirm deactivation with their password and choose
whether to erase their content. Deactivation signs out their devices. With erasure, people
who join a room afterwards see the user's earlier events redacted. The pages, and the mails with
codes that they send, are in English or Dutch, by the language that the browser asks for.

A browser stays signed in to these pages for a week as long as an app that it let in is signed in,
and for an hour without one. It is signed out before that when an app of the user that it knows of
signs out, wherever that app is, when the password changes (in whichever way) and when the user
signs out of every device (`POST /_matrix/client/v3/logout/all`). After the last two, what it
approved and no app has used yet has ended too. Apps that are signed in stay so after a new
password, unless their sessions are signed out with it.

### Administrative sessions

An administrator can use a classic Matrix password login for local administration.
To let an OAuth tool request administrator access, add its exact registered client
ID to the homeserver configuration and restart Asaroton. For example,

```toml
[oauth]
enabled = true
admin_clients = ["<registered-client-id>"]
```

Use the `client_id` returned by this homeserver when the tool registered. Check
the tool and its registered redirect URIs before adding it. The list is empty by
default. With at least one entry, the OAuth metadata advertises
`urn:synapse:admin:*`. The tool requests it alongside the normal Matrix API and
device scopes. The consent page names the application and asks the administrator
to approve administrative access. Administrative access is granted only through
the ordinary sign-in in a browser (the authorization code grant). The device
code grant refuses `urn:synapse:admin:*` with `invalid_scope`: its tokens go to
whoever holds the device code, so one approval of a link someone else sent would
hand them administrator access.

The server checks the client's ID and the user's current administrator role when
issuing and refreshing the grant and when authenticating its access token.
A locked, suspended or deactivated account cannot use the grant for administration.
To withdraw trust, remove the client ID and restart the homeserver. Existing
ordinary OAuth sessions keep ordinary Matrix permissions, including sessions
for an administrator using a listed client.

Before schema 38 the OAuth grant was stored on the device. During the upgrade,
the server carries forward the recorded ordinary grant for matching tokens on
a device with one identifiable refresh-token family. Older tokens on an OAuth
device with ambiguous ownership keep ordinary access until they expire. Sign
in again if the OAuth client can no longer refresh, or use a fresh classic
password login if a shared device previously provided administrative access.

### Link an external OpenID Connect account

To let people sign in to an existing Matrix account through an identity provider,
enable `[oauth]` and add a provider to the homeserver configuration. For example,

```toml
[[oauth.oidc_providers]]
id = "work"
label = "Work account"
issuer = "https://id.example.org"
client_id = "matrix"
# Set client_secret here if this provider registered a confidential client.
```

Copy the provider's issuer exactly, including any trailing slash. Register the
callback URI with the provider. For a homeserver at `https://matrix.example.org`
using the default OAuth path, the example above uses
`https://matrix.example.org/_lithostroton/oidc/work/callback`. Use the configured
`oauth.path` if you have changed it.

Sign in to the Matrix account page, confirm the Matrix password, and sign in at
the provider to link the accounts. Subsequent browser sign-ins can use the
provider. The link identifies the account by the exact issuer and subject, so
changing a display name or email address at the provider preserves the link.
Removing a provider from the configuration and restarting the homeserver stops
new sign-ins through that provider. Existing links remain on the account page,
where users can disconnect them with their Matrix password, even after the last
provider has been removed.

### Browser registration

To let people create accounts on the OAuth sign-in page, set `registration = true` in
`[oauth]` and `enabled = true` in `[registration]`. Browser signup is off by default.
With `registration.require_token = true`, the form asks for an invitation. It creates
ordinary local accounts. Each application service keeps its sender ID and the usernames
in its exclusive namespaces.

Set `minimum_password_length` in `[registration]` to require a minimum for newly
chosen passwords, including password changes and recovery. The default is zero.
The server counts Unicode scalar values. Public signup also caps each password at 512
bytes, so the configured minimum can be at most 512 when public registration is open.
Existing users can still sign in with their current passwords.

The embedded server issues Asaroton access tokens. Password login remains available.
The `lithostroton_store` table holds registered clients and sign-ins in progress. Behind a reverse proxy, route
`oauth.path` to the client listener as well, and follow the [reverse proxy
setup](#behind-a-reverse-proxy-on-port-443) for client-address rate limits.
The built-in OAuth server cannot be combined with `[mas]`.
With `rate_limiting.enabled = false` (labs only) its own rate limits are off as well.

## Email addresses on accounts

With `[email] enabled = true` users can add email addresses to their accounts, verified by
Asaroton itself (no identity server): `requestToken` mails a six-digit code and a link,
`/account/3pid/add` puts the confirmed address on the account with the user's password, and
`m.3pid_changes` is on. An address belongs to one account; a deactivated account frees its
addresses. Mail goes over SMTP (`smtp_host`, `smtp_port`, `smtp_tls` = `none`, `starttls` or
`tls`, optionally `smtp_username` and `smtp_password_file`; a mail server on the same machine
needs `none`), or for labs into a directory as `.eml` files (`transport = "directory"`,
`directory = "/path"`). `from` is the sender. The service's unit has `NoNewPrivileges`, which
rules out a setgid `sendmail`; use SMTP to the local mail server instead. Password reset by
email is available on the embedded OAuth server when both `[oauth]` and `[email]` are enabled.

A mailbox gets one verification mail a minute, whoever asks for it; one client address can ask for
five of them, and then five an hour, so that others can still ask. Who has to wait is told how
long. A code takes five wrong tries. After twenty in a day for one mailbox a code takes one, so
its owner should open the link in the mail and confirm there, or type the code right. These
numbers are kept in memory and start again with the server; the mails of the OAuth pages are counted there.

Whether an address is on an account here is told to nobody but its owner. A request for a code for
such an address is answered like any other, where the specification has `M_THREEPID_IN_USE`, and the
mail says that it is on an account. A sign-in with an address that is refused gets the same answer
after the same time, whether there is such an account or not.

With `[email]` enabled, a Matrix client can sign in with a verified address and a password
by sending an `m.id.thirdparty` identifier with `medium` set to `email`. The address may be
typed in whatever case, here and on the OAuth pages. An address that is on an account in
another case is in use, for every account.

Accounts from before that can have one address, each in another case. Nothing is changed about
them: each signs in with the address as it is on its own account, and an address typed in a
third case is nobody's. Once one of the two has it off, it is the other's in whatever case. At its
start Asaroton logs how many such addresses there are, without saying which. This lists them, on
PostgreSQL and SQLite:

```sql
SELECT lower(address) FROM user_threepids WHERE medium = 'email'
 GROUP BY lower(address) HAVING count(DISTINCT user_id) > 1;
```

and on MySQL:

```sql
SELECT LOWER(CONVERT(MIN(address) USING utf8mb4)) FROM user_threepids WHERE medium = 'email'
 GROUP BY any_case_hash HAVING COUNT(DISTINCT user_pk) > 1;
```

`GET /_synapse/admin/v1/threepid/email/users/{address}` then names the accounts that have one of
them (see [admin-api.md](admin-api.md)).

On the OAuth account page, a user can add a mailbox by entering the code delivered to it.
The user can then sign in on the OAuth page with that address and their password. The
password recovery form at `oauth.path` + `/recover` sends a single-use code to a verified
address. Resetting the password signs out browsers and devices. A user with encrypted rooms
may need their key backup to read older messages after signing in again.

OAuth preserves the mailbox local-part and folds the domain to lower case. Mail goes to the
address as it is on the account, not as it was typed. Use the spelling
shown in the account's verified address list when removing an address. Classic account-management verification
continues to send mail to the lower-case address it records. OAuth verification and recovery
mail waits in a bounded in-memory queue for the configured transport. Users can request a
fresh code if the server restarts before delivery or delivery fails.

## Behind a reverse proxy on port 443

Set `public_base_url = "https://matrix.example.org"` so `.well-known/matrix/client` and login
responses carry the public URL, and `federation.well_known_server = "matrix.example.org:443"` so
Asaroton serves `.well-known/matrix/server` and other servers reach it through the proxy instead
of port 8448 (the federation listener can then be disabled). Proxy `/_matrix`, `/_synapse` and
`/.well-known/matrix` to the client listener with `nocanon` and `AllowEncodedSlashes NoDecode`
(Apache) or the equivalent, keep the proxy timeout above the longest `/sync` long-poll, let
WebSocket upgrades through on `/_matrix` if calls are enabled (Apache: `upgrade=websocket` on the
`ProxyPass`; nginx: `proxy_http_version 1.1` and the `Upgrade`/`Connection` headers).

Let the proxy pass on bodies of up to 50 MiB for `/_matrix/federation/v1/send` (nginx:
`client_max_body_size 50m`; without it the limit is 1 MB). With a lower limit the proxy answers a
large transaction with 413, and the other server, such as a Synapse, sends the same one again and
again, and nothing else until it is taken.

Before enabling `rate_limiting.trust_x_forwarded_for`, make the proxy the only public route
to **both** Matrix listeners. Asaroton uses the last address in `X-Forwarded-For` for rate
limits and, if enabled, request logging. Configure the internet-facing proxy to set or
append its peer's address (nginx `$remote_addr` or `$proxy_add_x_forwarded_for`). A second
proxy in front would make that address the second proxy's.

- If Asaroton and the proxy run directly on the same host, set `listeners.client.bind`
  to `"127.0.0.1:8008"`. Set `listeners.federation.enabled = false` when federation
  also uses the proxied client listener on port 443. Keep the `bind` entry in
  `[listeners.federation]`. The configuration requires an address even when that
  listener is disabled.
- If the proxy runs on the host and Asaroton uses the supplied Compose file, **replace**
  the two entries under the Asaroton service's `ports` with `"127.0.0.1:8008:8008"`.
  Point the proxy at `http://127.0.0.1:8008`. Keep the listener bound to
  `0.0.0.0:8008` inside the container.
- If the proxy is another Compose service, place it on a private Docker network with
  Asaroton and only trusted services. Remove the Asaroton service's `ports` section and
  point the proxy at `http://asaroton:8008` on that network.

For a remote proxy, restrict access to each backend listener to that proxy's address
in the firewall. Once the network restrictions are in effect, set
`rate_limiting.trust_x_forwarded_for = true` and restart Asaroton.

Without that setting all clients behind the proxy count as one address in the limits. The log has a
warning when it looks like that: at the start, if the client listener is bound to a loopback
address, and at most once an hour when a request with `X-Forwarded-For` comes from this host or a
private network.

## Without a reverse proxy

Asaroton can face the internet itself, with TLS on its own listeners. A listener gets its
certificate in one of two ways.

**From files**, `tls_cert` (the full chain) and `tls_key`, from certbot or any other source.
Asaroton looks at both files every `tls_check_secs` seconds (60 by default; 0 never looks) and
loads them again when their contents or metadata changed and they have stood still since the
previous look, so that a certificate and key written one after the other are not read halfway.
A renewal is served within two minutes, without a restart; connections that are open keep
the certificate they started with. The log says so at INFO ("loaded the changed TLS
certificate"). Files that cannot be loaded (missing, unreadable, a key that does not fit the
certificate) leave the previous certificate in use, with a warning that names them, once per
change. certbot keeps its keys readable by root only; a deploy hook copies them for the
server's user, and Asaroton picks the copies up by itself:

```sh
#!/bin/sh
# /etc/letsencrypt/renewal-hooks/deploy/asaroton  (run once by hand with RENEWED_LINEAGE set)
[ "$RENEWED_LINEAGE" = /etc/letsencrypt/live/matrix.example.org ] || exit 0
install -d -o root -g asaroton -m 0750 /etc/asaroton/tls
install -o root -g asaroton -m 0640 "$RENEWED_LINEAGE/fullchain.pem" "$RENEWED_LINEAGE/privkey.pem" /etc/asaroton/tls/
```

```toml
[listeners.client]
bind = "[::]:443"
tls_cert = "/etc/asaroton/tls/fullchain.pem"
tls_key = "/etc/asaroton/tls/privkey.pem"
```

**From Let's Encrypt, by Asaroton itself**: `acme = true` on the listener, and an `[acme]`
section where the defaults do not fit. Asaroton asks the ACME directory for a certificate for
`acme.domains` (the server name unless set), answers the certificate authority's validation on
the listener itself (TLS-ALPN-01: a TLS handshake on port 443, so nothing has to listen on
port 80), keeps the account key and the certificate in `acme.cache_dir` (`acme` in `data_dir`
unless set). Use a dedicated directory owned by the service user with mode 0700. Asaroton
creates it with that mode if needed, checks that it is private and writable, and renews the certificate
when a third of its lifetime is left (for 90 days: after 60). Listeners with `acme = true`
share the one certificate. The validation always comes to port 443 of each name in `domains`,
so one of them must answer there, directly or through a port forward. Until the first
certificate is there, TLS handshakes on these listeners fail; the log follows the order
("ACME: serving a new certificate from the certificate authority", or an error, which is
retried with growing waits). Try a new setup with `staging = true`: Let's Encrypt's staging
certificates are trusted by no client, but it allows far more attempts; remove it once that
works, and the next start asks for a real certificate. `acme = true` and `tls_cert`/`tls_key`
on the same listener exclude each other: Asaroton refuses to start with both.

```toml
[listeners.client]
bind = "[::]:443"
acme = true

[acme]
# domains = ["matrix.example.org"]     # default: the server name
contact = ["admin@example.org"]         # optional: for the certificate authority
# staging = true                        # Let's Encrypt's staging directory, to try a setup
# directory_url = "https://ca.example.org/acme/directory"   # another ACME CA
# extra_ca_certs = ["/etc/asaroton/ca.pem"]                 # its root, if it has its own
# cache_dir = "/var/lib/asaroton/acme"  # default: acme in data_dir
```

### Ports 443 and 8448 without root

Ports below 1024 need a privilege that the server's user does not have. Either give the
service that one capability, in the unit or a drop-in (`systemctl edit asaroton`); it works
with the shipped unit's `NoNewPrivileges=true`:

```ini
[Service]
AmbientCapabilities=CAP_NET_BIND_SERVICE
CapabilityBoundingSet=CAP_NET_BIND_SERVICE
```

or let systemd open the ports in a socket unit and hand them over. Asaroton takes the
sockets systemd passes (`LISTEN_FDS`) and gives each to the listener whose `bind` is exactly
its address; a listener without one binds its address itself, and a socket that matches no
listener is reported in the log and not used. `ListenStream=443` makes a socket on `[::]:443`
(IPv6 and IPv4 together), which matches `bind = "[::]:443"`; `ListenStream=0.0.0.0:443`
matches `bind = "0.0.0.0:443"`. The socket unit is named after the service, so that systemd
passes its sockets to it:

```ini
# /etc/systemd/system/asaroton.socket
[Socket]
ListenStream=443
# ListenStream=8448     # for a federation listener with bind = "[::]:8448"

[Install]
WantedBy=sockets.target
```

`systemctl enable --now asaroton.socket`, then `systemctl restart asaroton`. The log says
`socket from systemd` for each listener that got one. Like the file descriptor store (see
"Operations"), the socket stays open while the service restarts, so a request in between
waits instead of being refused.

### Client and federation on one port

Other servers look for this server at port 8448 of the server name unless
`https://<server_name>/.well-known/matrix/server` names another place. Either keep the
federation listener on 8448 with TLS as above (with `acme = true` on both listeners they share
the certificate, validated on the client listener's 443), or serve everything on 443: both
listeners serve the same routes, so the client listener answers other servers as well. Set

```toml
[listeners.federation]
enabled = false

[federation]
well_known_server = "example.org:443"
```

and Asaroton answers `/.well-known/matrix/server` itself with that delegation. That works when
Asaroton runs on the host of the server name, which then also reaches its
`/.well-known/matrix/client`; `public_base_url` defaults to `https://<server_name>` when the
client listener has TLS. When the server name's host is another machine (a website at
`example.org`, Asaroton at `matrix.example.org`), that website serves both `.well-known`
files, pointing at `matrix.example.org:443` and `https://matrix.example.org`, and Asaroton gets
`acme.domains = ["matrix.example.org"]` and `public_base_url = "https://matrix.example.org"`.

### What changes, and what a proxy still does

Without a proxy, each connection's address is the client's own. The rate limits per address
then need no `rate_limiting.trust_x_forwarded_for`, which must stay off (with it, anyone could
pick an address by sending the header), and with `logging.request_client_address = true` the
request log (see "The request log") names the real client.

On each listener, a client has 30 seconds after the connection is accepted (after the
handshake for TLS) to send the first request headers. Subsequent HTTP/1 requests also
have 30 seconds to send their headers. Uploads and long-polling syncs can continue past
that time once the headers have arrived.

For client sync (including sliding sync), room history, full room state, member lists and
the public room directory, Asaroton negotiates gzip or Brotli through `Accept-Encoding`.
It compresses successful JSON responses of at least 1 KiB and includes
`Vary: Accept-Encoding` on those responses. Smaller responses are sent as plain JSON.

To send browsers arriving over HTTP to the public HTTPS address, enable a redirect listener.
It answers GET and HEAD with a permanent redirect (308) to `public_base_url`, preserving
the request path and query. The target must use HTTPS. For a client listener with TLS,
`public_base_url` defaults to `https://<server_name>`. Set it explicitly for a delegated
hostname or a different HTTPS port.

```toml
[listeners.http_redirect]
bind = "[::]:80"
```

Port 80 needs the same binding capability or a systemd socket as port 443. Matrix clients
and federation can use HTTPS directly. To serve several sites on the same address and port,
such as the homeserver and Element Web, use a reverse proxy or give them separate addresses.

## Message search

`/search` uses PostgreSQL full-text search by default (`search.mode = "word"`): English lexemes,
so only whole words match and URLs, version strings and stop words are poor search terms.
In a language that puts no spaces between its words (Chinese, Japanese, Thai) mostly everything
between two punctuation marks counts as one word, on every database, so a word of a sentence is
mostly not found: use one of the two other modes there.
For a stop word within a quoted phrase PostgreSQL takes any word ("salt and pepper" also finds
"salt or pepper"), where SQLite and MySQL want that word itself.
`mode = "substring"` matches case-insensitive substrings of the plain text through a `pg_trgm`
index, language-agnostic; `"both"` returns the union, ranked by the full-text rank with substring-
only hits last. Terms shorter than `substring_min_length` (default 3) are ignored, except in the
scripts that have words of one or two characters (Chinese, Japanese, Korean, and Thai and others of
South-East Asia); double-quoted phrases are matched as one substring. The index has no entry for a
term shorter than three characters: PostgreSQL then reads the text of all messages in the rooms
that are searched, in our measurement a second for half a million, which is what a term costs
that a tenth of the messages have. SQLite and MySQL have no such index and read them for every
term. In rooms that the user left, or whose history can hide something from a member, the matches
are gone through up to twice more, to find those that the user may see. The plain text is stored
from the moment substring search is enabled; run `asaroton --config ... search-backfill` once (safe
while the server runs) to cover older messages. Expect the text plus its trigram index to add
roughly a third to the size of the search table.

Filters on what a message is (`contains_url`, and the `net.oele.search_filters` extension's
message kinds and links; see docs/spec-coverage.md) read each matching event's JSON at query
time, so they need no backfill; a period uses an index on the room and the time. A search
without words (`net.oele.search_without_words`) with such a filter reads every message of the
rooms searched to count them: roughly 4 µs per event, a fifth of a second for 50,000.

## Voice and video calls

Calls (Element Call, in Element Web, Element X and the standalone app) use MatrixRTC over
LiveKit: the clients exchange call membership as room events and send media through a LiveKit
SFU. Asaroton implements the homeserver side of MSC4195 itself. The SFU can run in two ways:

- **In Asaroton's own process** (`in_process = true`): Asaroton has
  [Musivum](https://github.com/Oele/musivum) built in, a port of LiveKit's media server to Rust
  that speaks LiveKit's protocol. There is no other service to run and no `livekit.yaml`:
  Asaroton opens the media and TURN ports itself and serves the signalling under its own
  address. This is new (November 2026). It has carried calls with Element Call in browsers,
  Element X on Android and on iOS (also over mobile networks and through a phone's hotspot), and
  calls with users of a server that runs `livekit-server`, and, on a host behind NAT (port
  forwarding on a router), clients that could reach it only through its TURN server.
  A restart of Asaroton
  (an upgrade) now also interrupts the calls: a stopping Asaroton tells their clients to
  reconnect, and they join the new process by themselves, which in tests took a few seconds.
  After a crash they find out by themselves; Musivum then logs
  `could not handle new participant ... could not restart participant` once per participant,
  as LiveKit does.
- **As a separate `livekit-server`** on the same host: Asaroton relays its signalling and writes
  its configuration (`asaroton livekit-config`). The long-tried way.

Everything below applies to both, except where it names `livekit-server`.

To look into calls with the SFU in the process, list Musivum's components whose DEBUG lines
you want under `[logging]`, e.g. `sfu_debug_components = ["pion.turn", "transport"]` for its
TURN server and the connections' ICE; Musivum's other DEBUG lines stay out. (Its own
`logging` settings do not apply inside Asaroton.)

```toml
[rtc.livekit]
# in_process = true                          # the SFU inside asaroton: no livekit-server
api_key = "APIabc123"                        # from `livekit-server generate-keys`, or any pair of random strings
api_secret = "the-secret-from-livekit-server-generate-keys"
# remote_can_publish = ["north.example.org", "south.example.org:8448"]

[rtc.livekit.turn]                           # media relay over TLS for clients without UDP
# domain = "matrix.example.org"              # defaults to the host of public_base_url
# tls_port = 5349
# cert_file = "/etc/livekit/tls/fullchain.pem"
# key_file = "/etc/livekit/tls/privkey.pem"
# allow_peer_cidrs = ["10.0.0.5/32"]         # the SFU's own address, only when it is private (NAT)
```

Omitting `remote_can_publish` or setting it to `true` lets remote room members publish
media and data on this SFU. To allow only selected homeservers to publish here,
uncomment the array above and list their exact Matrix server names, including the port
when it is part of the name. Unlisted remote participants can only subscribe.
Set `remote_can_publish = false` or use an empty array (`[]`) to apply that restriction
to all remote participants.
Local publishing rights and room membership checks stay the same.

Upgrade Asaroton before using an array. Before rolling back to a version that only
accepts a boolean, replace the array with `false` or `true`.

```sh
asaroton --config /etc/asaroton/asaroton.toml livekit-config > /etc/livekit/livekit.yaml
```

produces the complete `livekit.yaml`: signalling and API on 127.0.0.1:7880, media on UDP
50000–60000 and TCP 7881, the key, the webhook back to Asaroton and the TURN section.
`[rtc.livekit.sfu]` changes those ports and the bind address. Open UDP 50000–60000, TCP 7881
and (with TURN) TCP 5349 to the world; nothing else. Behind a router, forward the same ports
and, when the public IPv4 address is fixed, state it with `public_ip = "203.0.113.7"` in
`[rtc.livekit.sfu]`: the SFU otherwise discovers the address at every start and checks that
it leads back to itself through the router, and when that check fails it may tell clients
only its local addresses, so that calls work at home and nowhere else. Clients open their LiveKit WebSocket on
Asaroton's own URL, under `/_matrix/client/unstable/io.element.msc4195/rtc/livekit/signal`, and
Asaroton relays it to the SFU. The reverse proxy must let WebSocket upgrades through on
`/_matrix`, which a proxy set up for Synapse does not do by default: Apache 2.4.47+ takes
`upgrade=websocket` on the existing `ProxyPass /_matrix ...` line, nginx needs
`proxy_set_header Upgrade $http_upgrade;` and `proxy_set_header Connection "upgrade";` in the
`/_matrix` location, Caddy and Traefik need nothing. If the SFU's WebSocket is exposed in some
other way, set `url` to it instead.

Asaroton advertises the SFU through `/rtc/transports` and the `org.matrix.msc4143.rtc_foci`
entry of `.well-known/matrix/client`, checks room membership, signs the LiveKit access tokens,
creates the LiveKit rooms, serves the federation endpoint through which users of other
homeservers join calls hosted here (and asks the remote server for tokens when a local user
joins a call on another server's SFU), keeps the delayed leave event alive while a participant
is connected and sends it the moment the SFU reports the disconnection (webhook, with a poll
every fifteen seconds as the fallback, also for a leave that could not be sent), and removes
participants who leave or are kicked from the Matrix room.

Each time that a client connects to the SFU, Asaroton looks whether its user may be in the call at
that moment: a member of the room, whose account is not locked, suspended or deactivated, with a
device that is not signed out. Others get 403, however new their token is. While the database does
not answer, whoever is in the call may connect again; others get 503 and their client tries again.
This holds for an SFU in Asaroton's own process and for a `livekit-server` behind Asaroton's
signalling relay. Only tokens that Asaroton gave out are taken there: one that another service signed
with the same key gets 403.

A device that is signed out, in whatever way, is taken out of its calls at once, and its delayed
leave is sent. Of another server's user the device is not known here, and one of our users who is in
a call at another server's SFU is that server's to take out. Calls from before 29 December 2026 have
no device either: when somebody with such a call signs out a device, all of theirs are taken out, and
may have to join once more.

Deleting a room as an administrator, with `purge` or without, ends its calls for everybody, also for
the users of other servers. In a room that this server has left nobody gets into a call on its SFU.

Every ten minutes the server asks the SFU who is in which call, and takes out whoever may not be
there: a removal can fail while the SFU is away, and somebody can lose their place in a room without
an event that says so. This asks a `livekit-server` for its rooms (`ListRooms`), once, and for the
participants of each. Calls of other services in the same SFU are left alone.

With a `url` of its own, clients reach `livekit-server` without Asaroton in between. Asaroton then
takes out whoever may not be there as soon as `livekit-server` says that they connected. From version
1.14 on, `livekit-server` can also refuse the tokens that somebody had before being taken out: set
`token_revocation = true` in `[rtc.livekit.sfu]` and write `livekit.yaml` again. An older
`livekit-server` does not start with that setting.

Older clients that still expect a
separate LiveKit JWT service find one at the same URL prefix, including the OpenID token exchange
it relies on; no `lk-jwt-service` is needed. A website that serves `.well-known/matrix/client` in
Asaroton's place has to name the same `livekit_service_url` as Asaroton does there: an OpenID
token that a client asked for another address (`net.oele.openid_audience`) is refused.

### Clients without UDP (VPNs, strict firewalls)

Every participant talks to the SFU directly, over UDP when it can. On a VPN or corporate network
that blocks UDP, a browser only falls back to the SFU's TCP port after its UDP attempts time out,
which means up to a minute of black tiles. The `[rtc.livekit.turn]` section makes
`livekit-server` also offer a TURN relay over TLS: the client then has a working candidate in
its first round of connectivity checks and connects at once. It is a listener of the SFU itself,
not a separate TURN server, and the relayed media never leaves the host.

LiveKit tells clients to find that relay on port 443 whatever port it listens on (its
maintainers assume a load balancer in front). Asaroton's signalling relay corrects the port in
the SFU's answers, so the relay can use 5349 or any other free port, and 443 is only needed
for the strictest networks, which allow nothing else: give it a second address then, or an
SNI router in front of 443. The relay forwards only to the SFU itself, and LiveKit refuses to
relay to private addresses unless they are listed, so on a host behind NAT (cloud 1:1 NAT
included) put the SFU's own private address in `allow_peer_cidrs`. The SFU needs a readable
copy of a certificate for the TURN domain;
with certbot a deploy hook keeps it current:

```sh
#!/bin/sh
# /etc/letsencrypt/renewal-hooks/deploy/livekit  (run once by hand with RENEWED_LINEAGE set)
install -d -o livekit -g livekit -m 0750 /etc/livekit/tls
install -o livekit -g livekit -m 0640 "$RENEWED_LINEAGE/fullchain.pem" "$RENEWED_LINEAGE/privkey.pem" /etc/livekit/tls/
systemctl try-restart livekit
```
