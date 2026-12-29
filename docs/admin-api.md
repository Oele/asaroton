# Homeserver administration API

Synapse 1.166.0 registers 107 distinct HTTP method and path combinations under `/_synapse/admin`. The table covers all 107. Four additional client routes expose the same whois operation. Asaroton implements the protocol independently. Paths below start at `/_synapse/admin/v1/` unless a different version is shown. Braces identify one URL-encoded path segment. An exposed route has a local handler. The validation criteria below distinguish that from an end-to-end compatibility claim. [Synapse 1.166.0 operator route catalogue](https://github.com/element-hq/synapse/tree/v1.166.0/synapse/rest/admin)

## Using the admin interface

Sign in to your homeserver in Ketesa with a local server-administrator account. With delegated OAuth, the application also needs the administrative scope. The following views were exercised with Ketesa 1.5.2.

| To do this | Open in Ketesa |
| --- | --- |
| Find a local account, review its devices or change its status | **Users**, then select the account |
| Find a room or appoint one of its members as administrator | **Rooms**, search for the room, then **Members → Assign admin** |
| Look up an upload or review an abuse report | **Media**, **Reported events** or **Reported users** |
| Review rooms published in the local directory | **Room directory** |
| Check deliveries to another homeserver | **Federation**, then select the destination |
| Issue an invitation with a use limit | **Registration tokens → Create**. Set the limit, save and check the new entry. |
| Check the outcome of room maintenance | **Scheduled tasks** |

The API tables below also cover operations for which Ketesa has no control, including pausing database maintenance. For operator access and the room rules that apply when appointing an administrator, see the [deployment guide](deployment.md#appoint-a-room-administrator).

## Accounts and sessions

| Method | Path | Asaroton behavior |
| --- | --- | --- |
| GET | `server_version` | Reports the running server's version and accepts anonymous requests. |
| GET, POST | `register` | Shared-secret registration. POST requires a valid nonce and authenticated registration payload. |
| GET | `registration_tokens`, `registration_tokens/{token}` | Reads managed invitations and their pending and completed use counts. |
| POST | `registration_tokens/new` | Issues a managed registration token with requested expiry and quota. |
| PUT, DELETE | `registration_tokens/{token}` | Updates or removes a managed token. |
| GET | `username_available` | Checks local account availability. |
| GET | `v2/users`, `v3/users` | Lists and filters local accounts. |
| GET, PUT | `v2/users/{user}` | Reads, creates or updates a local account. A `password` or the role of administrator for a deactivated account is 400, unless the request also sets `deactivated` to false. An empty `displayname` or `avatar_url` takes it away, as null does; anything else that is no text is 400. The whole request is checked before any of it is carried out. |
| GET, PUT | `users/{user}/admin` | Inspects or changes server-admin privileges. A deactivated account can lose them, not get them (400). |
| POST | `deactivate/{user}`, `reset_password/{user}` | Account deactivation and local password reset. A reset is 404 for an unknown account and 400 for a deactivated one. An account that the server uses itself (notices, announcements) cannot be deactivated, locked, suspended, shadow-banned or made an administrator: 403. |
| GET, POST, DELETE | `users/{user}/override_ratelimit` | Reads, changes or removes an account rate limit. |
| PUT | `suspend/{user}` | Changes suspension state. |
| GET | `whois/{user}` | Returns the last recorded connection for each device. The client aliases use `/_matrix/client/{version}/admin/whois/{user}` with `api/v1`, `r0`, `v3` and `unstable`. |
| GET | `users/{user}/joined_rooms`, `users/{user}/memberships`, `users/{user}/accountdata`, `users/{user}/pushers` | Reads local account and membership records. |
| GET | `threepid/{medium}/users/{address}`, `auth_providers/{provider}/users/{external_id}` | Resolves identities recorded for the requested address or provider. An email address is found in whatever case. Where two accounts have it, each in another case, `accounts` lists the `address` and `user_id` of each, and `user_id` is the one with the requested spelling, or is left out if neither has that one. |
| GET, POST | `v2/users/{user}/devices` | Lists or creates device records. A deactivated account gets none (400), and a device ID has at most 255 bytes. |
| GET, PUT, DELETE | `v2/users/{user}/devices/{device}` | Reads, updates or deletes a device. |
| POST | `v2/users/{user}/delete_devices` | Removes the selected user's specified devices. |
| GET | `search_users/{user}` | Searches local account names. The legacy projection omits password verifiers. |
| POST | `account_validity/validity` | Sets or renews the expiry of a locally authenticated account. See the account renewal settings below. |
| POST | `users/{user}/login` | Starts a user-approved support request. The response is HTTP 202 with a request ID. |
| POST, DELETE | `users/{user}/shadow_ban` | Applies or removes local shadow moderation. The authenticated session carries the flag into the client and room handlers. |
| POST | `users/{user}/_allow_cross_signing_replacement_without_uia` | The configured external authentication service attests to the account owner's reauthentication and receives the approval deadline. |
| GET | `users/{user}/sent_invite_count`, `users/{user}/cumulative_joined_room_count` | Counts retained, accepted membership events from the requested timestamp by local receipt time. The joined-room counter counts distinct rooms. |
| GET, PUT | `experimental_features/{user}` | Changes MSC3881 pusher behavior for an individual local account. Reports the original MSC3575 implementation as unavailable. |

## Rooms and events

| Method | Path | Asaroton behavior |
| --- | --- | --- |
| GET | `rooms`, `rooms/{room}` | Lists locally known rooms or reads one room's summary. |
| GET | `rooms/{room}/members`, `rooms/{room}/state` | Returns local membership and state. |
| GET | `fetch_event/{event}` | Direct lookup of a locally retained event by ID. |
| GET | `rooms/{room}/hierarchy` | Traverses the locally known Space hierarchy. |
| GET | `rooms/{room}/messages`, `rooms/{room}/context/{event}`, `rooms/{room}/timestamp_to_event` | Traverses retained history with the room in scope. |
| GET, DELETE | `rooms/{room}/forward_extremities` | Inspects local graph tips or trims them to one. |
| GET, PUT | `rooms/{room}/block` | Reads or sets the local room admission block. |
| POST | `join/{roomOrAlias}`, `rooms/{roomOrAlias}/make_room_admin` | Joins a local user or grants room power under that room version's authorization rules: 404 for an account that is not there, 400 for a deactivated one. A room that asks for an invitation gets one for the user first. For the join it comes from you: you have to be in the room and be allowed to invite, else the answer is 403. It is 403 as well, and nothing is granted, when the account refuses or ignores the invitation. |
| DELETE | `rooms/{room}`, `v2/rooms/{room}` | The v1 response contains the shutdown result. The v2 response contains the durable job ID. What is still queued for other servers, such as the leaves of the local members, stays queued with its content until it is delivered, for at most 90 days. In the queue for a server that has been failing for a week, only the newest membership of each user stays of it, normally the leave: that event, with the ID of the room and of the user. Which events of the room other servers have (`federation/destinations/{destination}/rooms`) is forgotten with the room. A member's device that was away meanwhile is told at its next sync that the user left. For that, the event of the leave is kept for 90 days, and nothing else of the room. With `force_purge`, a member who could not be made to leave has no such event, so the room stays on that member's devices. Neither is one kept for an account without a device: an application service that syncs for a user should give that user a device, and name it with `device_id`. An application service that is behind with its transactions still gets the events of those who left, in order with the others, as far as it is interested in the room and has been away for less than 90 days. The other events of the room that it has not had yet, it does not get any more. The deletion does not wait for it. Once the local members are out, the room is gone for everybody, and what was stored of it is removed after that, some hundred events at a time, so that the database stays usable. The answer of v1 and the end of the job of v2 come when all is removed. If the server stops before that, the job counts as complete and the hourly clean-up removes the rest. Until then the room's ID cannot be used: who joins the room or invites to it is told to try again later (429 `M_LIMIT_EXCEEDED`). |
| GET | `v2/rooms/{room}/delete_status`, `v2/rooms/delete_status/{id}` | Looks up local shutdown work and its recorded outcome. |
| POST | `purge_history/{room}`, `purge_history/{room}/{event}` | Purges local history up to an event or a time. A time (`purge_up_to_ts`) deletes what came here before it and is dated before it as well. The answer is the durable `purge_id`; the purge itself goes on after it, some hundred events at a time, so that the room and the database stay usable. |
| GET | `purge_history_status/{id}` | Tells how a purge goes: `status` is `active`, `complete` or `failed`, and `deleted_events` counts what is gone so far. After a failure, submit the purge again to delete the rest. |

## Media and moderation

| Method | Path | Asaroton behavior |
| --- | --- | --- |
| GET, DELETE | `media/{server}/{mediaId}` | Reads metadata or removes a stored media item. When a file is deleted while it is in quarantine, here or in another way, its content stays in quarantine. The metadata then says who quarantined it, and its hash; `media_length` and `user_id` are null. It is in no list of uploads any more, and lifting the quarantine removes the rest. |
| GET | `room/{room}/media` | Enumerates media references in locally retained room events. |
| GET, DELETE | `users/{user}/media` | Inspects or removes that user's local uploads. |
| POST | `media/quarantine/{server}/{mediaId}`, `media/unquarantine/{server}/{mediaId}` | Changes quarantine state. The other files here with exactly the same content go with it, also those of other servers, except those that are protected. A file of another server can be quarantined before anybody here asked for it; its content is not known then, so no other file goes with that one. A file with that content that is uploaded or fetched later is in quarantine from the start: the upload is answered as always, and the log says it at `INFO`. Copies of what was quarantined before Asaroton did this are taken when the file is quarantined again. |
| POST | `room/{room}/media/quarantine`, `quarantine_media/{room}`, `user/{user}/media/quarantine` | Applies quarantine to eligible items associated with a room or user. Of a room these are all files that its events name, wherever they do, and also those of other servers that are not here yet: they are not fetched any more. The profile pictures of its members show everywhere, so they are left out unless you add `?member_avatars=true`; one that was also posted in the room goes along. What an event says in an encrypted room cannot be seen. |
| POST | `/_asaroton/admin/v1/room/{room}/media/unquarantine` | Takes out of quarantine what the quarantine of this room put there, with the other files with that content, and tells how many in `num_unquarantined`. A file of the room that is there for another reason as well (by itself, with the files of a user, for another room) stays. So does one that was quarantined with an older version, which did not keep the reason. `num_kept` counts them: take them out one by one, or add `?all=true`, which lifts the quarantine of all files of the room. Add `?member_avatars=true` for the profile pictures of the members, which older versions quarantined with the rest. |
| GET | `media/quarantine_changes` | Reads the local quarantine change stream. Each copy that goes along has its own entry. |
| POST | `media/protect/{mediaId}`, `media/unprotect/{mediaId}` | Changes a local upload's protection. It is about that upload alone, not about others with the same content. |
| POST | `media/delete`, `media/{server}/delete`, `purge_media_cache` | Removes eligible old uploads or cached remote media. |
| GET | `event_reports`, `user_reports` | Lists stored reports. |
| GET, DELETE | `event_reports/{id}`, `user_reports/{id}` | Reads or deletes one report. |
| GET | `server_announcements`, `server_announcements/{configId}` | Reads configured broadcast rooms and their metadata. The accounts of `allowed_user_ids` are put in their room when the server starts, whatever they have set about invitations. When that cannot be done for one of them (who is banned from the room, for example), the log has an `ERROR` line with the room, the account and the reason, and the server starts without that speaker. The same goes for a name, topic, picture or power levels that cannot be set: an administrator who gave themselves the power in the room with `make_room_admin` has to give it up before the levels are set from the configuration again. |
| POST | `server_announcements/{configId}/send` | Publishes to a configured broadcast room. |
| PUT | `server_announcements/{configId}/send/{txnId}` | Supplies a transaction ID for replay protection. |
| POST | `user/{user}/redact` | Starts a durable job under the signed-in operator’s room permissions, with inclusive time filters and a per-room event limit. An empty `rooms` stands for every room that the user is or was in, also after a ban, a kick or the deactivation of the account. |
| GET | `user/redact_status/{id}` | Reads the job outcome and the individual events the operator could not redact. |
| POST | `send_server_notice` | Delivers an operator notice, in a room that the notices account makes for the user the first time: only the two of them are in it, and its invitation cannot be declined. It reaches users whatever they have set about invitations. The answer is an error (404, 400 for a deactivated account) when there is nobody to invite. |
| PUT | `send_server_notice/{txnId}` | Delivers a notice using a client-supplied transaction ID. |

Bulk redactions are ordinary Matrix room events. For another local account, submit `use_admin: true` so that redactions carry the actual operator’s identity. Without that option the request is refused. A user can redact their own messages wherever the usual room rules allow it.

Asaroton also provides local room report list and detail operations at `/_asaroton/admin/v1/room_reports` and an operator remote-leave operation at `/_asaroton/admin/v1/remote_leave`.

## Federation, storage and tasks

| Method | Path | Asaroton behavior |
| --- | --- | --- |
| GET | `federation/destinations`, `federation/destinations/{destination}` | Inspects outbound queue destinations, retry timing and acknowledged event positions. The last position is the highest of the rooms that are still here. |
| GET | `federation/destinations/{destination}/rooms` | Returns each room's highest acknowledged outbound event position. Historical checkpoints begin with the first successful delivery after installing the tracking schema. |
| POST | `federation/destinations/{destination}/reset_connection` | Clears a recorded retry delay for a known destination and wakes the existing transaction sender. |
| GET | `statistics/users/media` | Aggregates recorded upload counts and bytes per user. |
| GET | `statistics/database/rooms` | Estimates the ten largest rooms. PostgreSQL uses sampled room frequencies and relation sizes. MySQL apportions room-indexed InnoDB table and index space by row counts. SQLite counts the stored bytes of event and room-state values. |
| GET | `scheduled_tasks` | The local room maintenance ledger supplies task IDs, status, timestamps and outcomes for room shutdown, history purge and bulk redaction. |

PostgreSQL's estimates reflect the last statistics sample. A recently created database can have no room samples yet. MySQL's estimate includes events, state groups, current state and room memberships. SQLite excludes indexes and unused pages. All three measurements exclude media files. A destination that has received only ephemeral events can have a successful connection with no successful room-event position.

## Contract differences for administration clients

The following operations need client handling specific to Asaroton. A registered URL alone does not establish behavioral compatibility.

- **Support sessions.** `POST users/{user}/login` starts a request scoped to the operator's current device session. The account owner can review, approve or refuse it under `/_asaroton/client/v1/support/requests`. After approval the operator exchanges the request under `/_asaroton/admin/v1/support/requests/{id}/ticket`. The ticket can read account ID/display name, joined room IDs and a joined room's summary for up to five minutes. Either party can revoke it. An admin UI expecting a Matrix access token in the initial response cannot log in as the other account.
- **Review in the user's session.** The returned `review_url` uses the homeserver’s `public_base_url` and opens a public help page in English or Dutch. Behind a reverse proxy, set that base URL to the client-facing HTTPS address. It displays no account or request data and cannot grant access. A compatible client uses its own authenticated device session to read `GET /_asaroton/client/v1/support/requests/{id}`; show the operator, reason, scope and deadline. `POST .../{id}/decision` with `{"approve":true}` or `{"approve":false}` records the account owner's choice. `DELETE .../{id}` revokes the grant. Approval requires a device that already existed when the operator started the request. If the person's client has no support screen, the unanswered request expires.
- **Cross-signing resets.** In external MAS mode, the callback authenticates the configured provider and records its authority and target account. A personal server-admin token is insufficient. A real replacement consumes the grant once within ten minutes. An identical upload leaves it available. A restart clears outstanding grants. In standalone mode the callback returns HTTP 404. Standalone password UIA and the embedded OAuth account page remain the reset paths for their respective sign-ins.
- **Account lifetimes and identity data.** With external MAS the provider owns expiry. Local renewal applies only to accounts enrolled by an administrator. Legacy account search omits password hashes. The account detail reports the version and time of acceptance for terms the user accepted during registration. Accounts with no recorded acceptance have null values. Asaroton does not send versioned policy reminders or require existing accounts to accept revised terms. Device whois keeps one recorded connection per device. The incoming membership counters cover retained local history; purging or missing historical events can reduce totals.
- **Account types.** Shared-secret registration and the v2 account PUT accept `user_type` values `bot` and `support`. Ordinary accounts have a null type. On PUT, omitting the field preserves the current type and sending null clears it. Both versions of the directory support `order_by=user_type` and repeated `not_user_type` exclusions. An empty exclusion value filters out ordinary accounts.
- **Identity bindings.** On locally authenticated accounts the v2 account PUT accepts the existing `threepids` and `external_ids` arrays. Sending a subset removes omitted bindings, and an empty array removes all bindings of that kind. Omit a field to leave its bindings alone. Removing an external login requires an active account. To add an address or provider identity, use the account's verification flow. A PUT that introduces a new binding returns HTTP 403 before changing other fields. With external MAS, the provider manages changes to identity bindings.
- **Experimental protocols.** Enabling the original MSC3575 protocol returns an error. Simplified sliding sync and supported Matrix sync endpoints are available separately. MSC3881 changes apply to the selected local account.
- **Bulk moderation and rooms.** Bulk redaction records each result and uses the operator's actual room permissions. Requests for another local account require `use_admin: true`. Room hierarchy, event lookup and room-history inspection use data retained by this server. Pagination tokens belong to the server that supplied them.
- **Federation and storage measurements.** Per-room delivery positions begin when the tracking schema is installed. Historical positions cannot be reconstructed from removed queue entries. Room size estimates use the backend-specific measures above. The scheduled-task API lists the local shutdown, purge and redaction ledger.

### Background maintenance

The following operations require a current server administrator.

| Method | Path | Behavior |
| --- | --- | --- |
| GET | `background_updates/enabled` | Returns the persisted worker setting. A new database starts enabled. |
| POST | `background_updates/enabled` | Accepts a boolean `enabled`. Disabling pauses work after the current batch. Enabling resumes at the saved position. |
| GET | `background_updates/status` | Returns `enabled` and `current_updates`. Active work reports its name, count, elapsed milliseconds and average processing rate under `master`. The additional `jobs` array includes queued, paused, completed and failed work, the last checkpoint and any mismatch count. A paused job retains its phase and `enabled` is false. |
| POST | `background_updates/start_job` | Queues `populate_stats_process_rooms`, `regenerate_directory` or `event_resign`, including while paused. Requeuing an outstanding job returns HTTP 400. A completed or failed job can run again. |

`populate_stats_process_rooms` refreshes database planner statistics for the tables used in room statistics and size estimates. It runs one table per checkpoint (eight on PostgreSQL, four on SQLite or MySQL). Counts returned by the room APIs come from the current state and memberships. On MySQL a crash between `ANALYZE TABLE` and the checkpoint can repeat that table's analysis safely.

`regenerate_directory` verifies the live membership data used by the people search. It compares current membership events with the searchable join entries, including the display name and avatar. It repairs stale display fields from the effective current member event after locking that event and the matching state and membership rows. In a room that anyone may join or read, the search knows a repaired name from the next restart on. Each batch scans up to 128 events from the history present when the job was queued. The status includes the number of entries checked, rows repaired and unresolved differences. A missing or conflicting membership record produces a failure for operator review. The operation preserves event content and signatures, membership, sender, stream order and the user’s forgotten-room flag.

The `jobs` array also has the jobs that an upgrade queues, which cannot be started by hand: `forget_redacted` and `event_media` (see [storage](storage.md#deleted-messages)), and `room_state_look`, which compares the state of the rooms with what other servers have (see [deployment](deployment.md)): `item_count` has the rooms that were compared, `mismatches` those in which the other server has more. Pausing the worker pauses these too, and users cannot delete older uploads until `event_media` has completed.

All these jobs persist across restarts. A database lock permits one maintenance batch at a time across processes.

Use `event_resign` after the homeserver has rotated its own signing key. `old_key` optionally selects one retired local key by its published ID and base64 public key, separated by a space. Omitting it selects the local keys already retired when the job started. An unknown key or an installation with no retired key returns HTTP 400. `before_ts` optionally limits the job to events received strictly before that Unix time in milliseconds.

The worker scans the recorded stream range in batches of 32. For a local sender it checks the stored event ID, room, full content hash and a local signature under the rules of that room version. The event may not be from after the time at which the key was retired. It adds only the current signature, preserving existing signatures and content. Remote-sender events, redacted events, outliers, rejected events, and events already bearing the current key are skipped. A further local key rotation stops the job so an operator can make a new selection.

In `background_updates/status`, `event_resign_selection` shows the old key IDs, new key ID and optional time boundary. For this job `item_count` counts scanned rows, `repaired` counts added signatures, and `mismatches` counts local candidates that could not be verified and were left alone. `elapsed_ms` accumulates processing time. The event changes and stream checkpoint commit together. This operation updates local historical copies; it does not redistribute them to peers.

### Optional local account renewal

An operator can set one local account’s expiry by sending `user_id` and an `expiration_ts` in Unix milliseconds to `POST /_synapse/admin/v1/account_validity/validity`. To use a standard renewal period, add the following section to the homeserver configuration. The example uses a 30-day period and opens renewals seven days before expiry.

```toml
[account_validity]
period_ms = 2592000000
renew_before_ms = 604800000
```

With a period configured, omitting `expiration_ts` sets the selected account’s deadline to the current time plus that period. Installing this configuration alone leaves existing accounts and future signups unenrolled. An operator enrolls each account through the API. Omit `renew_before_ms` to use administrator-only renewals. Supplying a reminder window requires a configured `[email]` transport. With `[mas]` no reminders are sent, and the log says so when the server starts.

For an enrolled account, `enable_renewal_emails` defaults to true when reminders are configured. Set it to false to suppress mail and invalidate pending links. During the window the server sends a reminder to the earliest still-linked email address. A user with a valid access token can request another message through `POST /_matrix/client/v3/account_validity/send_mail`, including after account expiry. The answer is 400, with the reason, when that sends none: the account does not expire, not within `renew_before_ms`, has no email address or has these mails switched off. Resends are limited to one every five minutes (429).

Opening the emailed link displays a confirmation form. Submitting the form extends the account once, from the time of confirmation, while the verified address remains attached to the same account. Links expire after seven days by default. Override this with `link_lifetime_ms` in the same section. Administrative deadline changes invalidate outstanding links. The server stores only a digest of the link token.

### Account records and outgoing moderation

Account lists report `creation_ts` in milliseconds. The individual account endpoint reports account creation in seconds. Both expose the latest recorded device activity in milliseconds when available. `whois` exposes one recorded connection per observed device. Each account can inspect its own connections, and inspecting another local account requires server administration privileges.

Setting `shadow_ban` keeps an account's read access. Room messages, to-device messages and invitations can receive a success response without reaching local or federated recipients. Repeated sends with a transaction ID keep their acknowledgement. The homeserver also checks previously scheduled events before dispatch. Leaving a room publishes ordinary membership without a caller-supplied reason. Some other outward actions, including joining a room or obtaining a call token, receive a refusal. Account lists and account details report the stored flag. Removing the restriction permits new sends.

### Interrupted room shutdown, purge and bulk redaction

Each operation reserves its room or user in the database and holds a kernel lock in `data_dir/operator-task-locks` until it records its result. Another server process can read the status. Starting that process preserves existing reservations, including when both servers share a data directory. When the original Linux installation restarts on the same boot, it can mark an abandoned job failed after acquiring the original lock. That check uses the kernel boot ID and the device and inode of the lock file. Copying a data directory to a new location preserves the reservation in the shared database. Recovery releases the reservation without replaying destructive work. Inspect the room, replacement room, aliases or redactions for changes the previous worker already made before submitting a fresh request.

If the host rebooted, the original directory was lost, or the database contains an active task from an older release without a recorded owner, the task stays reserved. For this transition stop all old server processes before upgrading. For offline reconciliation, stop every Asaroton instance using that database and verify the original worker has exited on each host. Take a current database backup, inspect the task and its effects, then use a transaction in that database's administrator console. On PostgreSQL, SQLite and MySQL, select the single confirmed ID and release it with the following statements. Replace `TASK_ID` in both queries and `MILLISECONDS` with the current Unix time in milliseconds as an integer.

```sql
BEGIN;
SELECT task_id, room_id, action, status, failure FROM admin_room_tasks WHERE task_id = 'TASK_ID';
UPDATE admin_room_tasks
SET status = 'failed', active_room = NULL, updated_ms = MILLISECONDS,
    failure = 'Operator verified that the original worker stopped. Review its earlier changes.'
WHERE task_id = 'TASK_ID' AND status = 'active' AND active_room IS NOT NULL;
```

Commit after exactly one row changed. Roll back and recheck the ID for any other count. Restart the intended instances and verify the result in **Scheduled tasks**. An already completed or failed task keeps its original outcome.

## Release criteria

1. Probe each advertised route with an administrator and an ordinary local user. Check the no-token response as well as OAuth administrative scopes and explicitly allowed self-service cases.
2. For mutations, inspect the resulting state using a separate request or session. Repeat transaction-ID operations, exercise invalid identifiers and check that another user's data is unaffected.
3. For lists, cover multiple pages, inverse ordering, literal filters, empty results and stable ties. For each durable job, check completion, failure and restart behavior.
4. Exercise each storage-backed claim on PostgreSQL, SQLite and MySQL. Check that unavailable measurements and worker-specific operations produce meaningful responses. Include a real sender retry and a real admin UI interaction against the version being released.
