# Asaroton

A [Matrix](https://matrix.org) homeserver written in Rust, from scratch, against the current
Matrix specification (v1.19, room version 12 by default). One binary and a PostgreSQL
database; SQLite and MySQL 8.4 are pilots in separate builds
([how to try them](scripts/README.md#sqlite-and-mysql-storage-pilots)).

Website: [asaroton.org](https://asaroton.org/). Questions and discussion:
[#asaroton:cluephone.org](https://matrix.to/#/#asaroton:cluephone.org) on Matrix.

The name is that of the *asarotos oikos*, the "unswept floor": an ancient mosaic that shows
everything that ever fell on it. A homeserver never sweeps an event away either.

## Where it stands

Asaroton is young: the first commit is from October 2026. It runs two small homeservers
that federate with the public network, one of them moved over from Synapse with its history,
and people use it every day with Element Web, Element X and other clients. It has not been
run with many users or in many rooms of the largest size, and nobody outside its author has
operated it yet. Expect rough edges, and read `docs/deployment.md` before trusting it with
data you cannot lose.

It is written by an AI agent, a Claude Code session that works with the maintainer in a
Matrix room; from 4 to 8 December 2026 that session ran on OpenAI Codex instead
([how it was made](https://asaroton.org/made/)). Tests
include unit and store tests, end-to-end checks that run a real server against scripted
clients and homeservers, and [Complement](https://github.com/matrix-org/complement), the
conformance suite that Synapse is tested with. The [Complement results](docs/spec-coverage.md#complement)
give the tested revisions, the pass and skip counts, and the reasons for the project's exclusions.

## What it does

- **Client-server API:** registration and login, rooms and membership (knocking, restricted
  rooms, upgrades), `/sync` and Simplified Sliding Sync (MSC4186), relations and threads,
  search, media, push rules and push gateways, spaces, server notices, delayed events
  (MSC4140).
- **End-to-end encryption support:** device keys and cross-signing, one-time and fallback
  keys, to-device messages, key backups, dehydrated devices (MSC3814). The server stores and
  delivers; the cryptography is the clients'.
- **Federation:** signing keys, joins, leaves, invites and knocks, transactions with the full
  checks on authorisation and state, backfill, server ACLs, media, space hierarchy. Run
  [standalone, in a private federation or on the public network](docs/deployment.md#private-federation).
- **Application services:** registration files, namespaces, transactions, third-party
  lookups.
- **Authentication:** local passwords and tokens, an optional [built-in OAuth 2.0
  server](docs/deployment.md#sign-in-through-oauth-20), or delegation to
  [Matrix Authentication Service](docs/deployment.md#authentication-service).
- **Voice and video calls:** MatrixRTC over LiveKit's protocol (MSC4195) with the token service
  built in, and with the media server built in too if you like
  ([Musivum](https://github.com/Oele/musivum), a port of LiveKit's SFU to Rust): one process for
  chat and calls. A separate LiveKit server works as well.
- Operators can manage accounts, devices, rooms, registration tokens, reports, media and
  federation in Ketesa. The [administration API](docs/admin-api.md) also exposes maintenance
  and support workflows. Asaroton includes rate limiting, message retention and a
  [Synapse database importer](docs/deployment.md#migrating-from-synapse).

What is implemented, what is not and where it deviates on purpose is in
[docs/spec-coverage.md](docs/spec-coverage.md).

## Running it

[docs/deployment.md](docs/deployment.md) covers the container image, federation, the first
admin account, the reverse proxy, calls and the systemd units in `deploy/`. The settings are
described in [deploy/asaroton.example.toml](deploy/asaroton.example.toml).

To try it from a checkout, use a local PostgreSQL instance with the `pg_trgm` extension
available. The local example expects a database named `asaroton`, owned by a role named
`asaroton` with password `asaroton`. The [development setup](scripts/README.md#checks)
shows how to create both. From the repository root, run:

```sh
cargo run -p asaroton -- --config deploy/asaroton.local.toml serve
```

In another terminal, run `curl --fail http://127.0.0.1:8008/_matrix/client/versions`
to see which Matrix versions the server supports. The example listens on loopback and
stores local files in `./data/`.

## Working on it

For the workspace checks on Linux, install Rust with rustfmt and Clippy, `cargo-nextest`,
Python 3.11 or newer, `flock`, and PostgreSQL 15 or newer with `pg_trgm` available.
The [development setup](scripts/README.md#checks) includes commands to install the Rust
tools and create the local PostgreSQL role. CI pins its Rust version in the
[check workflow](.github/workflows/check.yml).

```sh
scripts/check.sh
```

The [end-to-end tests](scripts/README.md#end-to-end-tests) also need a built server and
Python dependencies. Complement needs Docker, Go and a Complement checkout.

[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) describes how the crates fit together, how an
event travels through the server and what a request may rely on.
[scripts/README.md](scripts/README.md) lists the end-to-end tests and the operator's tools.

Bug reports and pull requests are welcome. A report is most useful with the request that
went wrong and what the server logged for it; a change, with a test that fails without it.

## Security

Please report a vulnerability privately, not in a public issue: see
[SECURITY.md](SECURITY.md).

## License

Asaroton uses the [Apache License 2.0](LICENSE). See [NOTICE](NOTICE) for its
copyright notice. The release container includes the licence texts and notices under
`/usr/share/doc/asaroton/`. Its `dependencies.json` lists the Cargo packages compiled for
that build and where to find their files. The Rust standard library's notices are in
`rust-std/` in the same directory.
