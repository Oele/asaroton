# Scripts

Run the commands below from the repository root. Run `scripts/check.sh` before every
commit. For storage changes, also run [the storage lints](#checks).

## Checks

Run `scripts/check.sh` on Linux with Python 3.11 or later and `flock` (util-linux).
With a rustup installation, set up the Rust tools once:

```sh
rustup component add rustfmt clippy
cargo install cargo-nextest --locked
```

The default build has all [three databases](../docs/storage.md). For storage changes, including
shared test fixtures, also check the builds with fewer of them, which can report different
warnings. With the CI toolchain and Clippy installed, run the following from the repository root.

```sh
RUSTUP_TOOLCHAIN=1.99.1 scripts/check-storage-lints.sh
```

This runs the two CI lint commands separately and stops at the first failure.
Pass `sqlite` or `mysql` to repeat just one. These lints need no running database.

The store tests create and remove databases for individual tests. On a fresh **local
development** PostgreSQL instance (15 or newer, with `pg_trgm` available), run the
following SQL as a PostgreSQL administrator:

```sql
CREATE ROLE asaroton LOGIN CREATEDB PASSWORD 'asaroton';
CREATE DATABASE asaroton OWNER asaroton;
```

This matches the default connection in [.env.example](../.env.example). If you already
have a test role with `CREATEDB` and a database it owns, export `DATABASE_URL` with that
connection before running the checks. The tests use the dependency versions in
`Cargo.lock`; commit any lockfile update alongside the corresponding manifest.

| Script | What it does |
|---|---|
| `scripts/check.sh` | Checks the dependency pins, formatting and Clippy, then runs the workspace tests with cargo-nextest against PostgreSQL |
| `scripts/check-storage-lints.sh [postgres\|sqlite\|mysql]` | Runs Clippy on the server and store built for PostgreSQL alone, with SQLite and with MySQL, or for the one that is named |
| `scripts/complement.sh [go test args]` | Builds the image in `tests/complement/` and runs the [Complement](https://github.com/matrix-org/complement) conformance suite; needs Docker, Go and a checkout of Complement in `~/src/complement` (or `COMPLEMENT_DIR`). The image is tagged with the checkout's directory name; each run removes the `complement-asaroton` tags of checkouts the repository no longer has (`git worktree list`). Each test binary runs through `scripts/complement-test-exec.sh` with a `TMPDIR` of its own, so that packages run side by side do not overwrite each other's federation certificate. `COMPLEMENT_DATABASE=sqlite` or `mysql` tests it on SQLite or MySQL 8.4 instead of PostgreSQL; its image is tagged `CHECKOUT.sqlite` or `CHECKOUT.mysql` |
| `scripts/fuzz.sh` | Runs the fuzz targets under `fuzz/` (nightly toolchain) |

## End-to-end tests

Each of these starts a throwaway server from `target/debug/asaroton` with a database of its
own (through `fedlab.py`, which also plays the other homeservers, or starts two real ones).
Those with an optional `[URL]` run against a server that is already there (registration
open) when given one; `rtctest.py` and `loadtest.py` always need one.
For a local lab, build the binary with `cargo build --locked -p asaroton`, put the
PostgreSQL client (`psql`) on your path, and use the development role described above.
Install PyNaCl in your Python environment (for example, `python3 -m pip install PyNaCl`
in an active virtual environment). From the repository root, `scripts/createroomtest.py`
starts a temporary server and exercises room creation.

They run on PostgreSQL unless `ASAROTON_LAB_BACKEND` is `sqlite` or `mysql`. For MySQL each script starts a MySQL 8.4 server of its own in Docker.
To share one between many scripts, start `scripts/mysql_lab.py shared` and set the two variables
it prints; it keeps the server until you stop it. A check that needs PostgreSQL itself is left
out and says so, and a script that is all about PostgreSQL exits with status 77.

On Linux, parallel labs reserve each port chosen by `fedlab.free_port()` until the lab
process exits. The reservation uses an abstract Unix socket so the server can bind and
rebind its TCP port. Programs outside the lab can still claim the TCP port independently.

| Script | What it checks |
|---|---|
| `python3 scripts/roomadminfedtest.py` | A homeserver administrator can appoint a room administrator through a sufficiently privileged local member. Two homeservers check the resulting room state and refusal cases in room versions 11 and 12. |
| `scripts/adminroutestest.py BINARY` | Requests every documented admin method as an ordinary account and without a session. Exercises the public version and shared-secret registration operations separately. |
| `scripts/admintaskownertest.py BACKEND BINARY` | Tests two live homeservers with shared and copied data directories, a worker crash, retained legacy reservations, and recovery without repeating a room shutdown. |
| `scripts/adminbackgroundtest.py BACKEND BINARY` | Tests maintenance pause, restart, duplicate submissions and actual changes to the database's planner statistics and directory. `BACKEND` is `postgres`, `sqlite` or `mysql`. |
| `scripts/adminresigntest.py BACKEND BINARY` | Rotates a local signing key between two disposable homeservers, checks the added and original signatures and the saved checkpoint, and confirms that the remote message stays intact. |
| `scripts/adminroomstest.py`, `scripts/adminredactiontest.py`, `scripts/federationadmintest.py` | On disposable homeservers, check local admission, room shutdown, filtered history, actor-authorized redaction, retransmission after a federation retry reset, and room and destination progress after a peer rejects an event. |
| `scripts/adminaccountstest.py`, `scripts/adminregistrationtest.py` | Exercise account search and expiry, device revocation and invitation quotas through real client sessions. |
| `scripts/adminmediatest.py BACKEND BINARY`, `scripts/adminexperimentaltest.py BACKEND BINARY` | Verify media moderation, report storage, and per-device notification delivery. Both accept `--base-binary PREVIOUS` to populate the previous schema before the upgrade. |
| `scripts/adminnoticetest.py BINARY` | Check notice transaction replay protection and the audience of configured announcements. |
| `scripts/emulab/` | Element X calls in an Android emulator with headless Element Web. See the [emulator lab guide](emulab/README.md). |
| `scripts/authsettest.py` | An event's auth events must be exactly the right set: one named twice, or one of a type the event does not need (also on an outlier it rests on), gets it rejected |
| `scripts/backfillordertest.py` | One server in a room cannot end everyone's history: with a mock that has the most members and answers every /backfill with a fresh event of its own, a user on another Asaroton still pages back through all of the room's history |
| `scripts/fedpresencetest.py` | Checks 30 successful syncs per device with conflicting presence settings. Counts each presence EDU sent to the second server, including updates batched together, and checks that both servers see the user online. |
| `scripts/test-convert.py` | Fills every table of a PostgreSQL database and converts it to SQLite, MySQL and back. Compares all rows, derived tables and counters, and checks that changed or missing rows are noticed. Needs Docker and PostgreSQL |
| `scripts/crowdtest.py` | Sixteen clients register, log in, create and join rooms, send, redact, upload keys and log out at the same moments. No request may fail, on MySQL despite its deadlocks |
| `scripts/convertdbtest.py` | One homeserver moves from PostgreSQL to SQLite, MySQL and back with `asaroton convert-database`, while its clients keep their sessions and sync positions. Checks messages, search, keys, media and federation after each move, and what the command refuses. Needs Docker |
| `scripts/oauthconverttest.py` | The same moves seen from OAuth: sessions, a refresh whose answer was lost, a signed-in browser, a device that waits for approval and an unused code all go on after each move; revoked sessions, replaced refresh tokens and used codes stay refused |
| `scripts/oauthclientexpirytest.py` | A registration of an OAuth client that nobody signs in with expires; one with a sign-in is kept, as is one from before this was recorded |
| `scripts/importsynapsetest.py` | A real Synapse in Docker is used by two people, then imported into PostgreSQL, SQLite and MySQL. After each import `compare-synapse.py` has to agree, the clients go on with the sessions they had, and an application service keeps its room directory |
| `python3 scripts/storagesynctest.py` | Two clients sync local and federated messages across two rooms. After an offline PostgreSQL dump is restored into a fresh database, both clients resume from their old cursors and verify every acknowledged event exactly once. Uses fedlab, `pg_dump`, `createdb` and `pg_restore`. |
| `python3 scripts/storagesynctest.py --backend sqlite` | Runs the same HTTP workload with a SQLite primary and a PostgreSQL peer, stops the primary, takes a verified SQLite snapshot and resumes the original sessions on a fresh copy. |
| `python3 scripts/storagesynctest.py --backend mysql` | Runs the same two-client federation and sync checks with a MySQL primary and PostgreSQL peer. Docker starts a private Oracle MySQL 8.4 container. The primary restarts against a new database restored with the container’s native dump tools. |
| `python3 scripts/storageupgradetest.py --backend sqlite --old-bin /path/to/old/asaroton --new-bin /path/to/new/asaroton` | The old server acknowledges a file message before shutdown. The new server upgrades in place. Both versions must then recover the original session, signing key, last message and exact file bytes from independent copies of one offline backup. Use `--backend mysql` for the private Docker fixture or `--backend postgres` with `DATABASE_URL` set to a disposable PostgreSQL cluster on which you can create databases. The `storage-sync` CI job runs it for every database, with the homeserver of the pull request's base commit or the commit before a push as the old one. |
| `scripts/ssinvitetest.py [URL]` | Check long polls and room renames while invited, the invitee's join, the same history through pagination and sliding sync, and the other participant in a direct chat |
| `scripts/syncaccesstest.py [URL]` | Sync shows a user only what they may read: knocks, bans, declined invites, history visibility |
| `scripts/synclazytest.py` | Lazy loading in `/sync`: every sender in a timeline comes with a member event unless the client has it (repeated after a lost answer, from an older token, on another device, after a restart, or with `include_redundant_members`), and a gap gives who came, left or changed in it, also on another branch of the room. The same with `use_state_after`; left rooms, hidden messages and ignored users bring no members they should not |
| `scripts/syncfiltertest.py` | The filter of a classic sync, part by part: account data, receipts, typing, presence, timeline and state by type, sender, room and `url`; the federation format; what is kept out wakes no waiting sync, and unread counts stay right |
| `scripts/syncrenametest.py` | Your own new name or picture is one event in `/sync`, not a room joined anew: no old timeline, no full state, nobody in `device_lists`. A first join, an accepted invitation, and leaving, a kick or a ban with a return in one window still send the room whole, also in a room of another server that has not heard of the leave |
| `scripts/syncwaketest.py [URL]` | A waiting sync wakes for an invitation or a room created on another device |
| `scripts/ssleaveracetest.py [URL] [TRIALS]` | A leave or ban that commits while a sliding sync answer is built still reaches the client as the user's own membership in `required_state`; kicked and banned rooms stay in the lists (MSC4186); a self-left room does not |
| `scripts/ssresubscribetest.py [URL]` | Reopen a room with and without missed messages. Check message identity, recover older messages beyond the expanded timeline and verify that nothing is replayed when there is no gap. |
| `scripts/invitedreadtest.py` | Someone who is only invited reads a room's state and members (`/state`, `/members`) only where its history is visible to the invited (`invited` or `world_readable`); joined members always |
| `scripts/invitestatetest.py` | The stripped state another server sends with an invite reaches the invitee only in the spec's form: no entries without a sender or with a non-object content, none over 16 KiB, one per type and state key, at most 50 |
| `scripts/joinhistorytest.py` | After joining a room over federation whose newest event was a state event, the joiner still pages back through the history before the join (two Asaroton servers) |
| `scripts/joinanswertest.py` | What a resident server gives back for a join is the join that was sent, with the signatures it added, or the join fails; other rooms keep their state |
| `scripts/joininboxtest.py` | Messages arriving during a remote join, failed join recovery and transaction retries |
| `scripts/slowjointest.py` | Joining a room with many servers that are gone: their keys are asked for once and at the same time; joins during a join wait for it; a join, a knock and a summary do not hang on one server that is silent |
| `scripts/claimkeystest.py` | One-time keys are claimed from all servers at once: those that are gone take no longer than the client's `timeout` and are among the failures, and a server gives keys of its own users only |
| `scripts/keyformtest.py` | Uploaded keys have the spec's form and a sensible size: malformed or oversized device keys, more than 200 one-time keys in one upload, or one over 4 KiB are refused; a real set is taken and served |
| `scripts/mediacachetest.py` | Other servers' media is fetched once at a time (ten requests at once, one fetch), and the copies keep to `media.remote_cache_max_mib`: the oldest are removed and fetched again when asked for |
| `scripts/passwordlimittest.py` | Wrong passwords for one account are limited wherever they are tried (interactive auth, /login): ten, then one every six seconds; a right one clears the count |
| `scripts/pushrulelimittest.py` | Push rules are limited (pattern 256 bytes, 20 conditions, 50 keyword rules, 1,000 rules, 4 KiB a rule, 512 KiB in all), and a keyword rule from before the limits that makes ruma's regex builder panic does not stop the push worker or the user's sync |
| `scripts/remotereceipttest.py` | Read receipts from another server count only for users in the room, and not for events of another room |
| `scripts/sslazytest.py` | Sliding sync with lazily loaded members hands out the memberships a timeline is about |
| `scripts/v4synctest.py` | `/v4/sync` (MSC4186 as accepted), rooms: `pos`/`timeout` in the body, `M_UNKNOWN_POS` (made up, another device's, the other endpoint's), `pos` as `from` in `/messages`, waking; `M_INVALID_PARAM` for 101 lists or subscriptions, a bad list key, an unknown `set_presence`, a backwards range; one `range` or none, `count`; `membership` and `lists`; no counts or `txn_id`; `stripped_state` for an invite and a knock; `include`/`exclude`/`lazy_members` (`include: [{}]` stays lazy) and lazy rule 3; `name`/`avatar` as `null`, `is_dm: false`; the `tags`/`not_tags` and `spaces` filters; a `StateStub` after a staged state reset; heroes: joined, invited, then left, also with an alias |
| `scripts/v4exttest.py` | `/v4/sync` extensions as their MSCs have them: to-device `messages`, `M_BAD_JSON` for `limit: 0`, `M_INVALID_PARAM` for a `since` never given out, acknowledgement across connections, 250 messages in pages without waiting (MSC4538); e2ee without `device_lists` when nothing changed, `/keys/changes` between two `pos` (MSC4543); account data in full when enabled later, `m.push_rules` once (MSC4548); bare receipts, own receipts on entry, receipts on an expanded timeline, no private receipts of others (MSC4551); bare typing (MSC4508); nothing for a room Alice was kicked or banned from; a room that drops out of range and comes back gets the tag, receipt and typing of while it was out, or `M_UNKNOWN_POS` after more than 100 receipts changed (then a new connection gets the initial receipts); `rooms` names subscriptions only; an unknown extension is ignored |
| `scripts/synclogtest.py` | A sync is in the server's log with who asked: an answered sliding or classic sync with the device; a failed sliding sync (`M_UNKNOWN_POS`) with user, device and error code; the request log's line of a failed sync (a position or access token the server does not know) with status, error code, device and the app's user agent; no access token in the log |
| `scripts/tlsreloadtest.py` | Replaces the certificate and key of a running TLS listener. Checks which certificate new clients receive after renewal or a broken update, and verifies the local admin client's certificate checks. |
| `scripts/acmetest.py` | Exercises TLS-ALPN-01 issuance against a local Pebble test CA, checks the certificate chain and confirms that a restart uses the cache. Requires rootless Docker. |
| `scripts/roomcompressiontest.py` | Gzip and Brotli negotiation for large room data, a small incremental sync and an uploaded JSON file |
| `scripts/requestlogtest.py` | The request log (`asaroton::request`, one line per request): route with parameters as names, status, time, user and device, or the signing server; the Matrix error code of an error answer, which still reaches the client whole; a path that is no endpoint without its query; no access token, also not from the query; no client address unless `logging.request_client_address` is on |
| `scripts/createroomtest.py` | CreateRoom under pressure: several rooms at once, and a sync that shows a new room whole or not yet |
| `scripts/clientendpointstest.py` | Check r0 capabilities, the empty 3pid list, /keys/changes and pagination. Verify what a second user sees before and after a deletion in room versions 10 and 12 through classic sync, sliding sync and /messages. |
| `scripts/fedinvitetest.py` | An invitation to another server goes there once, over /invite |
| `scripts/roomnametest.py` | A name for one room only: a member's own `PUT /state/m.room.member` join is a new join event with the client's name (state, `/members`, `/sync`); the same content or a copy of the current one returns that event; a plain `/join` again changes nothing; the user directory keeps to the profile's name; `{"membership": "join"}` alone brings the profile's name back |
| `scripts/messagesbacktest.py` | `prev_content`, `prev_sender` and `replaces_state` on `/messages` pages backwards and forwards, whole, from a token, and with a `senders` filter that leaves events out (they still name the skipped event they replaced); `unsigned.transaction_id` on the reader's own messages only, and `unsigned.membership` for a reader who joins, leaves and rejoins, on whole, filtered and split pages; a page backwards takes one state lookup and one membership lookup, not one per state event |
| `scripts/v120test.py` | What Matrix v1.20 asks of a server besides sticky and delayed events: the `m.preview_url` capability and `[media] url_previews = false` (403), `/relations` with `dir=f` from the oldest, `unsigned.prev_sender` also for later joiners, a negative PDU depth refused |
| `scripts/stickytest.py` | Sticky events (MSC4354) in both dialects. Covers sending (also delayed), the marker and time left in `unsigned`, late joins and incremental `/sync`, the sliding sync extension (MSC4480) with its per-room limit, pushes to a joining server, and a soft-failed event accepted after a state change. Checks history visibility on `/event`, `/backfill` and `/get_missing_events` before expiry, after expiry and after the last member on the remote server leaves. |
| `scripts/erasetest.py` | Account erasure (`erase: true` on `/account/deactivate`, v1.10). Existing members keep the originals. Later joiners get redacted copies in `/sync`, sliding sync, `/messages`, `/event`, `/context`, `/relations` and `prev_content`, with no bundled edit, search hit or sticky event from the erased account. Current room state stays. Checks sticky messages on `/event`, `/backfill` and `/get_missing_events` for servers joining before and after erasure, and the sticky push to a new server. Account data, push rules, filters, email addresses and profile are removed. No redactions are sent. Deactivation without `erase` preserves messages. |
| `scripts/moderationtest.py` | Account locking and suspension (v1.12, v1.13) and their admin endpoints and capability (v1.18): a non-admin gets 403 before any lookup, the same for an existing and an unknown account; 400/404/403 for a remote user, an unknown account, another admin, the admin's own; `m.account_moderation` for admins only. Locked: 401 `M_USER_LOCKED` with `soft_logout` on `/sync`, `/send`, `/profile` (also the token-less `GET`), `/versions`, `/login`, `/refresh` and the rest, `/logout` works, the tokens stay and work again once unlocked; the same for a session from the OAuth sign-in (`[oauth]`), which turns a locked account away. Suspended: sync, `/messages`, leave and reject, own redactions (`/send` and `/redact`), key backup, keys, cross-signing, to-device and a new login work (the new session and the OAuth one suspended too); sending, joining, accepting and sending invites, profile changes, `/createRoom`, state, typing, uploads and redacting others' events give 403 `M_USER_SUSPENDED`; a public receipt is kept private; a delayed message scheduled before is not sent, a call's delayed leave is; lifted, everything works again |
| `scripts/policytest.py` | Policy servers (v1.18): a room whose `m.room.policy` names a mock policy server with a member has every event signed (signed federation request, signature stored and sent, the `m.room.policy` event never asked about); a refusal reaches the client verbatim and nothing is stored or sent, unless it is an answer the spec does not define for `/sign` (then a plain 403); a wrong signature is refused; the room can drop its policy server without it; `/send_join`, invitations and upgrades are signed or refused; events from another server without a valid signature are asked about once and soft-failed or accepted; a policy server that does not answer gives a 502 after 5 s and is then not asked for a while; a room whose policy server has no member there, and a room without one, ask nothing |
| `scripts/softfailtest.py` | A soft-failed event (a banned user's message that builds on older history) is kept and not shown to clients |
| `scripts/localfailuretest.py` | A local failure fails the transaction, not the event (debug build, failures made on purpose with `ASAROTON_TEST_LOCAL_FAILURES`): 500 `M_UNKNOWN` and nothing noted as received; sent again, the event is stored once and a to-device message delivered once, also one that the failed attempt took in (`message_id`), and also in another transaction; a local failure while fetching a missing prev event fails the transaction instead of refusing the pushed event; a bad signature or failed auth rules still get a 200; a transaction that keeps failing is taken in without what fails after three attempts and `local_failure_retry_secs`, once, with a warning |
| `scripts/todevicetest.py` | Deliver 250 to-device messages per device over classic and sliding sync. Check each sender, marker and page, retry the unacknowledged first page and confirm the queue stays empty after acknowledgement. |
| `scripts/todeviceretrytest.py` | Two sending devices can use the same transaction ID. Retrying after a restart delivers no extra copies, even to a newly added device. |
| `scripts/deviceactivitytest.py` | Concurrent requests record one last-seen update per user and device in PostgreSQL. Repeating the requests immediately leaves the timestamps unchanged. |
| `scripts/todeviceatomictest.py` | A failed local inbox or transaction write leaves both inboxes empty. Retrying delivers one copy per device. |
| `scripts/todeviceoutboxtest.py` | A failed federation queue write rolls back the local inbox and both outgoing messages. Retrying queues one message per allowed destination. |
| `scripts/todevicereceipttest.py` | After a receipt write fails, two servers restart with a second message queued. Both clients receive each message once, even when the federation transaction ID changes. |
| `scripts/todevicekepttest.py` | Local and remote messages reach existing devices and leave the inbox at logout. Retrying remote messages that matched no named device or no devices for `*` leaves a later login's inbox empty. |
| `scripts/crossroomtest.py` | An event cannot pull in another room's events by naming them: prev or auth events of another room are refused, and nothing of a private room comes back through state, state_ids, backfill or event_auth of another room, also from links stored before the fix |
| `scripts/devicelisttest.py` | Device lists as other servers see them: cross-signing signatures, prev_id, one stream ID per device, no device names unless the server is set to share them |
| `scripts/remotedeviceliststest.py` | Device lists of users on another server are kept: updates applied, gaps noticed and fetched again, answers while that server is away and after a restart, nothing from before a time without a shared room, only that server's own users, the viewer's own signature on a master key, no list that got too large, few requests however many updates or clients |
| `scripts/devicelistpairtest.py` | Device lists between two Asaroton servers: a new device, a new name, a master key, a logout, changes while the asking server is down and between leaving and coming back, for hardly any requests |
| `scripts/droppedrequesttest.py` | Interrupted writes leave no open transactions or duplicate deliveries. Concurrent retries of a federation transaction get identical replies, store the answer once and deliver the to-device message once. |
| `scripts/refreshtest.py` | A refresh whose answer is lost does not end the session: the old refresh token is good until the new pair is used |
| `scripts/stoptest.py` | A server that is told to stop answers who waits, finishes the writes and leaves no message to be sent twice. Neither does one that is killed |
| `scripts/stopdelayedtest.py` | A server is told to stop while it sends a delayed event that a slow policy server has to sign, and a second one comes due during the stop. Both end up in the room and at the other server in it, once. So does one that a killed server was sending. One that comes due while the policy server does not answer is sent when it does within half a minute, and else given up with the error. About a minute and a half. |
| `scripts/dehydratedtest.py` | Dehydrated devices (MSC3814). Check paged delivery, rollback on rejected uploads and late storage failures, same-ID refresh, replacement, immediate key claims and deletion. |
| `scripts/closedservertest.py` | A server with federation disabled still calls push gateways and feeds application services |
| `scripts/privatefederationtest.py` | Two servers and two signed peers check private federation, mixed rooms, removing a partner, the optional client endpoint and standalone operation |
| `scripts/pushlagtest.py` | One gateway returns 503 and holds the retry open. Check that the other receives all six messages in order within two seconds of each send. Release the retry and verify delivery order and device keys at both gateways. |
| `scripts/rejectpushtest.py` | Move a pusher to another gateway while a request is in flight. A rejection from the old gateway must spare the new registration. A rejection from the current gateway must remove it. |
| `scripts/queuedpushtest.py` | Hold the first POST until a second gateway sees both messages. Move, disable or remove the pusher, change its format, log out, redact the messages, leave the room, lock the account or ignore the sender. After a 503, check that the stale retry and queued message are suppressed. With MSC3881, disable only the phone through the retry delay. Verify uninterrupted delivery to the second device and fresh delivery to the phone after re-enabling it. Remove one key and check that another key for the same app and session still works. After logout, check that only the second device stays registered before reusing the old key. Also transfer the key to another session at the same URL before logout. Both keys must survive the old session's logout and receive fresh messages. Logging out everywhere removes both registrations. Also check that a queued message in another joined room survives a display name change, that unlocking restores delivery and that ignoring one sender leaves others unaffected. After a switch to `event_id_only` at the same URL, check that the new notification omits the message content and forwards the format and custom device data without the URL. |
| `scripts/redactpushtest.py` | Pause the push worker in a disposable PostgreSQL lab, then redact a message before the worker reads it. Check that the gateway receives only the surrounding messages and that both badges agree with sync. |
| `scripts/publicroomstest.py` | The room directory: `server=` fetches another server's over federation (signed-in users only), a search or a filter on room types looks at every room before paging and stays fast with thousands of public rooms, federation GET lists and POST searches |
| `scripts/presencetest.py` | A sync with `set_presence=offline` is no activity: a user who keeps their presence to themselves does not show as "last active just now"; an ordinary sync brings them back online |
| `scripts/statustest.py` | A status of one's own (MSC4426, unstable `org.matrix.msc4426.status`): set, read, cleared; text over 256 or emoji over 32 bytes is M_TOO_LARGE, emoji of several graphemes fit; `m.status` stays free-form while the MSC is open |
| `scripts/profilestest.py` | Profile updates in sliding sync (MSC4262): all set fields first, then only changes, cleared fields as removed, `null` after the last shared room, `fields`/`lists` filters, a waiting request wakes for a status change. In classic sync (MSC4429): every asked field, `null` for one that is not set, on the first sync, for someone who comes into the room and once after a restart. A custom field of another server's user reaches their server once in a few minutes |
| `scripts/oauthtest.py` | Sign-in through OAuth 2.0 with the embedded authorization server (`[oauth]`): discovery, client registration, login and consent pages, tokens that are Asaroton's own, refresh rotation with the retry window, revocation, a replayed code, the device authorization grant, the QR-login rendezvous (MSC4108 2024 and MSC4388 discovery), the account pages and a cross-signing reset approved there (`m.oauth`), a device ID with `+`, `/` and `=` (as QR login makes them), password login beside it |
| `scripts/knocktest.py` | Knocking as the knocker's sliding sync sees it: the knocked room in the lists as stripped state with its name, the answer (let in, refused, withdrawn) at once; invited rooms named too |
| `scripts/registrationemailtest.py` | Browser and classic signup with verified email, exact mailbox delivery, invitations and terms, and classic-only email sign-in and removal |
| `scripts/oauthregistrationtest.py` | Browser and Matrix signup with open and closed registration, one-use invitations, acceptance of versioned terms, and the minimum length for new passwords |
| `scripts/oauthgranttest.py` | Compare the Matrix capabilities of classic and OAuth sessions for one administrator. Check explicit consent through the authorization code and device flows, token refresh and withdrawal of client trust |
| [`scripts/oauthsdktest.py`](#oauth-sdk-lab) | Sign in to Asaroton with the Matrix Rust SDK and an OAuth device client, then refresh and end both sessions |
| `scripts/oauthexternaltest.py` | Sign in through a linked test provider, verify the Matrix user and device, and disconnect the identity after the last provider is removed |
| `scripts/oauthemailtest.py` | OAuth email verification, sign-in and password recovery through the browser forms, with directory mail and a local test account |
| `scripts/emailtest.py` | Email addresses on accounts (`[email]`): a mailed code (into a directory in the lab), idempotent by `send_attempt`, wrong codes refused and running out, the link in the mail, add with password, one account per address, delete, freed by deactivation |
| `scripts/smtptest.py` | Mail over plain SMTP to a mail server on localhost, as production sends it (defaults: `localhost:25`, no TLS): envelope and headers, the code in subject and body; a refused recipient gives a 500 and a log line |
| `scripts/internaladdrtest.py` | Federation does not go to internal addresses: server names that are or resolve to loopback addresses, in any spelling, are not contacted, test servers in `insecure_http_servers` still are, and with the range exempted the same lookups go through |
| `scripts/joinreplaytest.py` | What another server learns through its own membership events: a join or knock that it sends again gets the first answer while the membership stands and none after it, and a template for a leave is only for who is in the room, invited or knocking, also after everybody here has left |
| `scripts/outsidergaptest.py` | What a server outside a room can have this one fetch: the events before its event and the state there are asked for only when the event shows how its sender came in, no room is locked meanwhile, and a server whose join got lost is still heard |
| `scripts/serverlimitstest.py` | What one other server can make this one hold: key documents, to-device messages, events, presence, `/state_ids` answers and request bodies are limited, and what is ordinary is taken |
| `scripts/invitepushtest.py` | An invitation pushes the invited user (`.m.rule.invite_for_me`), on this server and from another one over `/invite`; messages after the join push as before; nobody else is woken |
| `scripts/staleinvitepushtest.py` | A delayed worker skips accepted and replaced invitations. The new invitation and a message after joining still reach the device. |
| `scripts/queuedinvitepushtest.py` | Hold the first invitation POST while a second invitation queues. Accept the first and replace the second before returning 503. Check the exact sequence and contents at both gateways, including a message after joining. |
| `scripts/fedstaleinvitepushtest.py` | A remote server withdraws an invitation while the push worker waits and another during a gateway POST. Check sync, suppress the stale push and the retry after a 503, and deliver the new invitation once before a local message. |
| `scripts/prejoinpushtest.py` | A new member can read shared history without getting delayed pushes for it. Changing a display name still allows pushes for earlier messages received as a member. |
| `scripts/rejoinpushtest.py` | A reader marks a thread root as read, leaves and rejoins. Both replies appear in shared history. Only the mention sent after the reader returns triggers a push and counts as unread. |
| `scripts/rtcinvitepushtest.py` | A call invitation rings (MSC4075, unstable names): one that mentions a user is pushed to that user with `sound: ring` at high priority, one that mentions the room to every member, but not from a sender who may not notify the room; rules stored before these existed gain them in their default place and keep the user's changes; an `event_id_only` device gets the tweaks too; an ordinary message has no sound and low priority |
| `scripts/redactionretrytest.py` | Check that a retry of a redaction through `/send` returns the original event ID even after a restart or leaving the room. Each `/redact` target has its own transaction. |
| `scripts/txnechotest.py` | Send messages during classic and sliding sync (40 rounds each). The sending device gets one copy with the right `unsigned.transaction_id` for each message and for a redaction. The sender's other device gets the last five messages in order without transaction IDs. A delayed event comes with its `delay_id`. About a minute. |
| `scripts/pushcatchuptest.py` | Match catch-up ranges to burst messages in Bob's rooms. Check that his gateway receives each of those 400 messages once and none of the 800 sent elsewhere. The next message must arrive once within two seconds with the same unread count as sync. |
| `scripts/aclglobtest.py` | A server ACL with a pattern of many stars costs no time: set, then a message out and a typing notice in, each at once; the ACL still shuts out a denied server |
| `scripts/aclendpointstest.py` | A server denied by the room's ACL gets 403 on every federation endpoint for that room, although it still has a member there: joins, leaves, knocks, invites, state, history; back in when the ACL lets it |
| `scripts/kickbantest.py` | A kick does not lift a ban and an unban does not remove a member: each 403 with the membership unchanged; kicking a member, an invited and a knocking user, and unbanning, work |
| `scripts/uiasessiontest.py` | An interactive authentication session is for one call (another device, the password or the account in it: 403, nothing done), and a registration or password change sent again in its session gets the same answer |
| `scripts/crosssigninguploadtest.py` | Self-signing and user-signing keys need the master key's signature: 400 without a master key or with a wrong signature, with nothing stored; the uploads that clients do work |
| `scripts/specdetailstest.py` | Small points of the specification that Sytest found: typing without a timeout, unknown receipt types, lazy loading in `/context`, tags after a room upgrade, error codes of other servers, fractions in federation requests, transactions that are too large, the notary and key IDs, `prev_id` after a join, a room joined and left between two syncs, `inhibit_login`, invitations by e-mail address |
| `scripts/userdirectorytest.py` | The user directory finds the members of the searcher's rooms and of every room that anyone may join or read, and nobody else; order, limit and new names |
| `scripts/upgradetest.py` | An upgraded room and its successor point at each other, between room versions 1 to 12: `predecessor.event_id` is the tombstone (left out into version 12); an upgrade that fails halfway or is refused leaves no tombstone and no new room; the old room is closed at a level that its users do not have; levels that are strings (versions 1 to 9) become integers |
| `scripts/oldroomstest.py` | Rooms of version 1 and 2 with a mock and a second real server: templates and events refer to others by ID and reference hash; joins, leaves, declined invitations, invitations and messages both ways, upgrades to 11 and 12; newer rooms keep bare IDs |
| `scripts/invitev1test.py` | Invitations over v1 of the federation API for rooms of version 1 and 2: received with the answers of v2, refused for newer rooms, the room's version settled at the join; sent after a 400 or 404 to v2, and nobody invited by a wrong answer |
| `scripts/roomversioninvitetest.py` | An invitation does not decide a room's version: after one with another version a join or a later invitation puts it right, messages go both ways, both invited users can sync and decline; refused once this server has the room; an invitation that the room itself does not have ends for the client too when someone else joins |
| `scripts/lostmembershiptest.py` | A user whom state resolution puts out of a room (a join while an admin elsewhere closes it) hears that they left in `/sync` and sliding sync, at once or when they come back later, and can be invited and join again; room versions 10, 11 and 12 |
| `scripts/declineinvitetest.py` | An invitation from another server can always be declined, also when that server is gone, refuses or errors; a waiting sync hears it at once, and a new invitation is shown again |
| `scripts/inviteordertest.py` | An invitation that overtakes the unban before it stays, and what comes after it ends it |
| `scripts/guestaccesstest.py` | Guests join only rooms that allow them, here and on another server, and leave when that ends: by a change here, a redaction, a change from another server, or at the start of a server that had not removed them yet, and at a later attempt when the room's policy server refused it; they make no rooms and choose no name or device when they register; other users are not affected |
| `scripts/invitedetailstest.py` | Refused invitations keep their error code, bodies without an event get 400, a changed invitation is shown without the change, templates name at most twenty events, `additional_creators` is ignored where a version has none |
| `scripts/notificationlisttest.py` | `GET /notifications`: messages of others in all rooms, newest first, with actions, time and what was read; mentions alone; paging without a gap or a repeat, also past 2300 messages of a muted room; the end of the list where the user came to the room; nothing of a room that was left, an ignored user or from before the join. |
| `scripts/roomversionerrortest.py` | `M_INCOMPATIBLE_ROOM_VERSION` with the room's version: to a server that cannot use it (make_join, make_knock, an invite here) and to a client whose join or knock another server refused with it |
| `scripts/backupversiontest.py` | Key backup versions created at the same moment for one user each get their own number; the newest is current |
| `scripts/previewtest.py` | URL previews of pages a site does not give (a 406 from a site firewall, a redirect to it, a 404) are empty, not titled after the error; an image that answers with an error is left out; and the limits on previews: their size, how many at once and per user, their rate, and what their pictures take on disk |
| `scripts/nultest.py` | A remote member's state event with NUL (a display name) stalls no room; one with NUL in its state key is refused alone; local NUL is a 400; a remote message with NUL in its body is found by `/search`, also with the content filters |
| `scripts/missingparamtest.py` | A query parameter that is missing is M_MISSING_PARAM, a wrong one M_INVALID_PARAM; `openid/userinfo` without a token is a 401 |
| `scripts/missingeventstest.py` | `/get_missing_events` answers with the events nearest to `latest_events`: with a fork in range a small limit still gives the direct prev events, oldest first; `earliest_events` stops the walk |
| `scripts/outagegaptest.py` | Messages missed during an outage come in their place: 35 of them between two Asaroton servers, through sync, oldest first and unread, with pushes for the newest ten; a gap larger than the bound of 500 events stays a gap (`limited`, the rest by paging back) and is not fetched again for the next event of the transaction; a server that gives the same events every time, two servers with the same gap, a room whose depth was reset; no history from before a join as new; a slow server holds up neither a message sent here nor one from another server |
| `scripts/depthresettest.py` | A remote server that resets (or inflates) `depth` does not decide what a first sync shows: events built on the room with depth 0, 1, 2 and 10^9 come first, in the order they were built, before older events with a higher depth |
| `scripts/fedreadtest.py` | Federation readers given an event ID hand out only what the caller may see: `/event` applies history visibility (redacted before the join in a `joined` room), `/event_auth` answers only for an event of the named room |
| `scripts/searchfiltertest.py` | `/search` filters in the query: senders, types, `contains_url` and ignored users with the right count, full pages and `next_batch`; the `net.oele.search_filters` extension: period, message kind (an edit by its new content), links (true and false; `www.` addresses), refused bad values; context only when asked; `keys`; search without words (`net.oele.search_without_words`, newest first, a 400 without a filter) |
| `scripts/ignoretest.py` | Events of an ignored user stay out of /messages, /context, /event, /relations, /threads, /search and pushes; state events stay |
| `scripts/ignorereadtest.py` | Ignore a sender and remove them from the list without any new room events. Check mentions, thread counts and push badges. A topic change from an ignored sender stays visible in classic and sliding sync without generating a notification. |
| `scripts/membershipbadgetest.py` | Trigger a push in a second room before syncing. Compare its unread badge with both rooms' counts after a display name change, leaving and rejoining, and reading a thread. |
| `scripts/membercountreadtest.py` | Compare cached and fresh notification counts for two readers who mute small rooms. Check main and thread counts in classic and sliding sync when a fourth member joins and leaves. |
| `scripts/membercountbadgetest.py` | Mute messages in rooms with exactly three members. Check the push badge in a second room before sync when a fourth member joins, leaves and rejoins. Compare both rooms' counts after main and private thread receipts. |
| `scripts/powerreadtest.py` | Grant and revoke a sender's permission to notify the room. Compare cached and fresh highlight counts for an unread room mention on the main timeline and in a thread in classic and sliding sync. |
| `scripts/powerbadgetest.py` | Mute senders who can notify the room. Grant and revoke that permission in one room, then check the push badge in a second room before sync and compare both rooms' unread counts. |
| `scripts/displaynamereadtest.py` | Mute messages containing the reader's display name. Compare cached and fresh unread thread counts in classic and sliding sync when a rename starts or stops matching an older reply. |
| `scripts/displaynamebadgetest.py` | Change the reader's display name so a mute rule starts and stops matching an unread thread reply. Check the push badge in a second room before sync, then compare both rooms' unread counts. |
| `scripts/highlighttest.py` | Set the highlight tweak twice in both orders, then omit it. Compare the stored actions, push priority and device tweaks with highlight counts in classic and sliding sync. |
| `scripts/ownsendreadtest.py` | Check that replying clears unread messages and mentions in the right thread or main timeline. Compare both participants' counts in classic and sliding sync without sending read receipts. |
| `scripts/rejoinreadtest.py` | Leave and rejoin a room with a public or private read receipt. Check that classic and sliding sync exclude hidden thread mentions from unread counts and preserve new mentions across profile changes. |
| `scripts/profilereadtest.py` | Change a display name twice after rejoining. Check that classic and sliding sync keep unread thread mentions with no receipt or only scoped receipts and exclude replies from before rejoining. |
| `scripts/threadreadtest.py` | Read a thread and the main timeline in both orders. Check that older messages and mentions elsewhere stay unread in classic and sliding sync until a room-wide receipt covers them. |
| `scripts/ssreceiptstest.py` | Sliding sync returns the public read receipt for the right room and event, including on retries and after a lost answer. Only the reader sees the private receipt on that same event. Covers `lists`, `rooms` and their defaults. |
| `scripts/ssprevbatchtest.py` | Check message IDs, senders and text in the initial and incremental sliding sync timelines. Page backwards from the incremental `prev_batch` in one page and across two pages, checking for gaps and duplicates. |
| `scripts/syncgapstest.py` | A sync that leaves messages out says so. Checks `limited`, the timeline and paging back from `prev_batch` in classic and sliding sync: with messages of ignored users between the new ones, and at gaps in the history (one the user gets no event of, two in one answer, one that came after the user left). |
| `scripts/socketactivationtest.py` | A request during a restart waits for the next server when the lab holds the client socket open, even when its descriptor is 10 or higher. Without socket activation the connection is refused. |
| `scripts/fdstoretest.py` | Under systemd (`--user`, transient unit): with the fd store settings no request is refused during a restart; without them some are; a stop closes the port |
| `scripts/ssrestarttest.py` | Resume sliding sync after an orderly restart. Check message IDs, senders, typing, presence and snapshot files. After a crash, check `M_UNKNOWN_POS`, reload the history and receive only the new message on the next sync. |
| `scripts/idlewaketest.py` | A waiting `/sync` or sliding sync is not woken by the device lists of people it shares no room with, and is woken at once by those of a room mate |
| `scripts/roomdatareadtest.py` | Change and remove a setting in an otherwise idle room. Check classic sync for the new value, member summary and unread counts with and without separate thread counts. |
| `scripts/rulesreadtest.py` | Mute and unmute an idle room on a second device. Check that classic and sliding sync on the first device deliver the changed rules and unread counts together, then skip the unchanged room. Compare classic totals and thread counts with full sync. |
| `scripts/subscriptionreadtest.py` | Use a custom rule that mutes replies to subscribed threads. Unsubscribe and resubscribe on another device. Check classic totals, thread counts and sliding sync when no messages or receipts arrive. |
| `scripts/subscriptionbadgetest.py` | Mute replies to threads the reader does not follow. Change the subscription on another device and check the push badge in a second room before syncing. Compare both rooms' counts and check that muted replies never reach the gateway. |
| `scripts/redactreadtest.py` | Redact a thread mention and a main message. Compare cached and fresh unread counts in classic and sliding sync. Check that removing a user's reply preserves their read position in that timeline. |
| `scripts/forgetredactedtest.py` | The text of a deleted message, edit, thread message and picture caption is nowhere in a dump of the database. What an earlier version kept is taken out once by the background job, and clients see the same as before. |
| `scripts/fedredactreadtest.py` | Redact a thread mention and its root on one homeserver. Check incremental sync and compare cached and fresh unread counts on the other homeserver in classic and sliding sync. |
| `scripts/redactionordertest.py` | A redaction that comes before the event it redacts, in rooms of version 1, 10, 11 and 12: clients get it only once it counts, and the event only in its redacted form, whether pushed, fetched or read back from history, in classic and sliding sync, `/messages` and `/event`. Who may redact: the same server, someone with the power, nobody else and not across rooms; our own users only their own events |
| `scripts/statebeforeforktest.py` | The state before a state event that names two earlier events: `/state_ids` and `/state` give all of it, with what the event replaced, and clients get the old content with the new |
| `scripts/purgedredactiontest.py` | Purge messages but not the redactions of them, then let a server send events that follow those messages. They come back from that server with their text, and clients get them redacted, whether by the sender or by a moderator. |
| `scripts/ssaccountdatatest.py [ROUNDS]` | A change to global account data reaches the user's sliding sync, also when the connection is being answered for another reason at that moment |
| `scripts/partialjointest.py` | Partial-state joins (`omit_members`) on the resident server. Checks heroes in an unnamed room, `servers_in_room` and the auth chain, which is complete by itself for a join without the flag. Both `/state_ids` and `/state` must return the exact events before a user rejoins, including their earlier leave, and the whole auth chain. A later v1 join gets the full state with that user back in the room. |
| `scripts/bodylimittest.py` | A request body costs the server little before it knows who sent it: unauthenticated bodies over 1 MiB and signed federation bodies over 20 MiB are refused, a made-up origin before its body is read; JSON values only on demand (peak memory measured per request) |
| `scripts/callmoderationtest.py` | Who may no longer be in a call (kicked, locked, suspended) is removed from the in-process SFU, and again when a token from before connects (LiveKit's webhook signed with the lab key) |
| `scripts/restrictedjointest.py` | A restricted room vouches only for joiners in a room its join rule allows: `make_join` refuses the others, and `send_join` refuses a join that names a local user without `make_join`; `send_leave` takes only a leave |
| `scripts/grantedjointest.py` | A join to a restricted room that only another server can grant, while this server is in the room: what the other server has not got yet (a member, a name) is not undone here, and what is missing here comes along; a join that does not hold here is taken back there |
| `scripts/visibilitytest.py` | What a room's history visibility hides stays hidden in every way to read the room: relations, threads and edits, paging back, the events around one, search with its count and pages, and the state for who left, was banned or declined an invitation |
| `scripts/outliervisibilitytest.py` | `/event` of an event whose state is not known (an outlier) goes out redacted where history visibility may forbid it, as other events do; the create event and the asking server's own memberships come whole |
| `scripts/responselimittest.py` | An answer from another server is read only up to its limit (64 MiB for a profile query): announced larger, it is refused; streamed without a length, it is cut off; a small one still comes through |
| `scripts/remoteerrortest.py` | An error answer from another server costs little however large: a 24 MiB one is read only to 64 KiB (it took 922 MB of memory), no log line over 4 KiB, ordinary remote errors still reach the client as they were. |
| `scripts/fedsendertest.py` | Checks queue order, overlapping messages and progress at other destinations while one fails. After a restart, checks both saved retry deadlines and transaction identity. Verifies that successful retries clear the queue and failure state. Measures delivery time per message during typing bursts and under a low rate limit. After HTTP 413, checks that only an item still too large on its own is discarded. |
| `scripts/fedretrytest.py` | Federation queue recovery after a failed startup scan, retry state read or write, receipt write, or deletion of refused or vanished items. Checks per-room progress when a peer accepts only part of a transaction and the first local receipt write fails. |
| `scripts/fedcontacttest.py` | Checks when contact from a destination shortens a retry delay, how the spacing between early attempts and both forms of `Retry-After` survive a restart, and which message arrives after a refusal and restart. |
| `scripts/fedrechecktest.py` | Events that could not be checked when they came are checked again later |
| `scripts/fedthirdpartyinvitetest.py` | An invite posing as a third-party invite with a broken content hash is used in its redacted form, so it needs the sender's server's signature: no unsigned invites in an admin's name in room versions 1-10 (tracker #438) |
| `scripts/fedrelaytest.py` | Events relayed by a third server. Two servers using the same transaction ID get their own original replies after the receiver restarts, without rewriting either stored reply. |
| `scripts/keyrotationtest.py` | A server that changes its signing key |
| `scripts/outboundtest.py` | Requests to addresses somebody else chose (previews, pushers, media) reach public addresses only |
| `scripts/remoteleavetest.py` | Leaving and being removed from rooms on other servers |
| `scripts/remotemediatest.py` | Media fetched from other servers |
| `scripts/mediastreamtest.py` | Downloads are streamed from disk: eight at once of a 48 MiB file cost +7 MB of peak memory (+604 MB before), four federation downloads +5 MB (+347 MB); the file arrives whole with its length, type, disposition and CORS headers. |
| `scripts/legacymediatest.py` | The deprecated unauthenticated media endpoints, frozen (`[media] legacy_unauthenticated`): the freeze recorded once at the first frozen start and kept; uploads and cached remote media from before it served over v3, r0, with a file name and as thumbnails (made from the file here); newer uploads, an ID reserved before and uploaded after, unknown IDs and remote media fetched after it get 404 `M_NOT_FOUND`, with or without a token, while the authenticated endpoints serve them; no request reaches the remote server and nothing is logged; `legacy_frozen_since` overrides the recorded time; `off` refuses everything, `open` fetches for anyone as before |
| `scripts/inviteblocktest.py [URL]` | Invite filtering (MSC4155) |
| `scripts/delayedeventstest.py [URL]` | Delayed events (MSC4140) |
| `scripts/delayedstabletest.py` | Delayed events through the stable API: schedule, GET with `finalised`, send/cancel/restart with the 200 and 409 cases, a failed send left scheduled, the worker sending and cancelling with the error, and looking again soon when the database fails, `unsigned.delay_id` for the sender only (`/messages`, `/sync`, sliding sync); the unstable API unchanged |
| `scripts/keyuploadtest.py [URL]` | A device is visible to others only once its one-time keys are there |
| `scripts/rtctest.py` | The MatrixRTC endpoints against a local LiveKit (see the note on its key in the script) |
| `scripts/fedrtctest.py` | A call across two homeservers: tokens for the other server's SFU (in-process), the legacy flow, which token service an OpenID token is for, the errors (fedlab's `run_pair`) |
| `scripts/forgetleavetest.py` | A room left and forgotten on one device is shown as left, once, to another device's sliding sync connection; invite and joined, both dialects. |
| `scripts/reinvitetest.py` | A new invite after one declined and forgotten at once reaches sliding sync, unstable and v4. |
| `scripts/quarantinetest.py` | Quarantined media is served nowhere, cached thumbnails included. |
| `scripts/forgettest.py` | `/forget` is refused while an invite or knock is pending and works once rejected or withdrawn. |
| `scripts/appservicetest.py` | What an application service is asked for (users and aliases that are not there yet, third-party lookups, also at the paths of older services and next to one that fails) and what its namespaces give it: users and aliases that nobody else makes or deletes, room directories of its own, deactivating its users. The room goes on while it is asked. What it is told: a transaction whose answer is lost comes again with the same ID and events, also after a restart; an invitation from another server; what came before the last of its users left a room, and that event. |
| `scripts/appservicedevicetest.py` | An application service registers a user, creates devices for it (201), acts as one (400 for one that does not exist), and deletes them without UIA (v1.17, MSC4190/MSC4326); a normal user still needs UIA. |

### OAuth SDK lab

The lab starts Asaroton on loopback HTTPS and creates an ordinary account in a disposable
PostgreSQL database. The Matrix Rust SDK completes browser consent, checks the account,
refreshes the session and logs out. The OAuth device client completes the device grant,
refreshes its session and revokes it.

Use the local lab prerequisites above, a direct loopback PostgreSQL URL, and `openssl` on
your path. In a separate
Lithostroton checkout at the revision pinned in Asaroton's root `Cargo.toml`, build the
checker with `cargo build --locked -p lithostroton-sdk-check`. From the Asaroton root, run

```sh
LITHOSTROTON_SDK_CHECK=/path/to/lithostroton/target/debug/lithostroton-sdk-check scripts/oauthsdktest.py
```

Set `ASAROTON_BIN` if your homeserver build is outside `target/debug/asaroton`. The clients
trust the lab's temporary certificate authority for this run. When the checker exits,
the lab stops the server before removing its database and work directory. If stopping
the server fails, the lab keeps both and prints their names. Confirm that the server
has stopped before removing them.

## Tools

| Script | What it does |
|---|---|
| `scripts/adduser.py NAME [--admin] [--config FILE]` | Registers a user on the client listener from the selected configuration. The default is `/etc/asaroton/asaroton.toml`. |
| `scripts/deploy.sh [status]` | Checks, builds and deploys: this machine first, then the remote host named in `ASAROTON_DEPLOY_REMOTE` (see `docs/deployment.md`) |
| `scripts/loadtest.py --users 50` | A synthetic client swarm against a running server |
| `scripts/compare-synapse.py SYNAPSE_DSN ASAROTON_DSN` | After `asaroton import-synapse`: checks deactivation, administrator privileges and guest status by Matrix ID, and reports differences in the selected room and user data |
| `scripts/leave-unrecorded.py LIST` | After a migration that left rooms out: makes this server's accounts leave rooms that other servers still count them in |
