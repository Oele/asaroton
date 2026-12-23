# Architecture

Asaroton is a Cargo workspace with one binary and six library crates. When one of these
crates depends on another, its dependency appears earlier in the table.

| Crate | Responsibility |
|---|---|
| `asaroton-core` | Pure protocol logic, no I/O: PDU formats per room version, canonical JSON, hashing, signing, redaction, auth rules, state resolution. Wraps `ruma`. |
| `asaroton-store` | The `Store` trait (domain-typed, async) and its implementations for PostgreSQL, SQLite and MySQL (`sqlx`, migrations). |
| `asaroton-store-macros` | The attribute that runs a store method on MySQL again after a deadlock. |
| `asaroton-auth` | Access-token resolution: legacy tokens + UIA flows, and MSC3861 delegation to Matrix Authentication Service. |
| `asaroton-service` | Local event creation, room membership and timelines, classic and Simplified Sliding Sync, E2EE key storage, push, presence, typing, receipts and notifications. |
| `asaroton-federation` | Inbound room and ephemeral events, missing history and state resolution. Outbound server key retrieval, request signing and per-destination transaction queues. |
| `asaroton-api` | axum routers for the client-server, server-server, media, appservice, admin and well-known APIs. Thin handlers. |
| `asaroton` | Binary: config, CLI, startup wiring, TLS listeners, metrics, tracing. |

## The event pipeline

A [local send](../crates/asaroton-service/src/rooms/pipeline.rs) builds a signed room event on
the current state. The service checks that the sender is allowed to perform the action, stores
the event, notifies local consumers and queues it for the other servers in the room.

An [incoming federation event](../crates/asaroton-federation/src/receive.rs) can refer to a
different branch of the room's history. The receiver verifies the event, fetches any missing
history it needs and checks authorization against the state before the event. For a live event
it also checks the current state. An event that passes the first check and fails the second is
stored as a soft failure and leaves the current state unchanged. When accepted branches diverge,
the receiver runs state resolution to determine the new current state. Both paths use the
store's event persistence transaction.

## Requests that are cut off

If a client disconnects during a write, the [router](../crates/asaroton-api/src/router.rs)
lets the handler finish in a separate task. For example, a message send can finish updating
the room, notifying listeners and recording the transaction ID. A retry of that transaction
waits for the first attempt and receives the same result.

`GET`, `HEAD` and the two sliding sync endpoints run within the connection and can be
cancelled when the client disconnects. Reading older messages can fetch and store history
from another server. That database work runs in its own task. The PostgreSQL store also
starts each transaction in a separate task to handle cancellation while sqlx sends `BEGIN`.
The [disconnect test](../scripts/droppedrequesttest.py) interrupts requests and checks the
resulting state.

On SIGTERM or SIGINT the server stops accepting connections, wakes long-polling requests
and gives active connections five seconds to finish. It also waits for writes whose clients
have disconnected and logs any that are still running at the shutdown deadline.

## Stream positions

The [classic sync token](../crates/asaroton-service/src/sync.rs) records positions for events,
account data, receipts, to-device messages, device lists, thread subscriptions and profile
updates from PostgreSQL. It also records two in-memory positions for typing and presence.
On the next incremental sync these positions tell the server which changes to return.

## Storage

PostgreSQL, SQLite and MySQL 8.4 are [supported](storage.md); the deployment tooling uses
PostgreSQL. PostgreSQL is always compiled in, the others with the default features `sqlite` and
`mysql` of the `asaroton` crate. Each backend has its own migrations under
`crates/asaroton-store/`. The runtime services reach whichever backend the
database URL selects through the asynchronous [`Store` traits](../crates/asaroton-store/src/lib.rs). The
[Synapse importer](../crates/asaroton/src/import_synapse.rs) uses SQL directly to read the
source database and populate Asaroton's tables on PostgreSQL. The [conversion between
databases](../crates/asaroton-store/src/convert/mod.rs) takes them to the others.

MySQL ends a deadlock by rolling one of the transactions back, and simultaneous writes do meet that
way. [`#[retry_deadlocks]`](../crates/asaroton-store-macros/src/lib.rs) above each implementation of
a store trait runs the method again. So a method keeps what it writes in one transaction, or does
no harm when it writes twice.
