# Performance notes

## Load test, October 2026

These runs used a release build on a 16-core desktop with PostgreSQL 18 on the same machine.
Client threads issued sends and incremental syncs back to back against a database populated
by earlier runs. The benchmark at the time counted all attempts, including failed responses,
in its throughput and latency figures. The published figures omit error counts. The [current benchmark](../scripts/loadtest.py) reports successes and errors
separately and computes latency for successful requests.

| Scenario (100 users, 10 shared rooms, 48 client threads) | 2026-10-25 | 2026-10-26 |
|---|---|---|
| Sends | 177 attempts/s, p50 67 ms, p95 140 ms | 338 attempts/s, p50 26 ms, p95 62 ms |
| Incremental sync under that load | p50 544 ms, p95 724 ms | p50 349 ms, p95 429 ms |
| Initial sync under that load | p50 914 ms | p50 645 ms |
| Joins | 990 attempts in 1.5 s | 990 attempts in 1.2 s |

Quiet server, user in ten rooms: an incremental sync with one new event takes 8 ms, an idle one
3.5 ms.

## Where the time goes

`perf` on the release binary under load put over 20% of CPU in socket writes to PostgreSQL and
most of the rest in allocation: the server is bound by database round trips, not computation.
Statement logging (`log_min_duration_statement = 0`) gives the counts per request.

Statements per request, before and after the 2026-10-26 work:

| Request | Before | After |
|---|---|---|
| Message send (authentication, de-duplication, room load, persist, fan-out bookkeeping) | 35 | 10, of which 3 inside the persist transaction |
| Idle incremental sync | 20 | 12 |
| Incremental sync with one new event in one room | 40 | 30 |
| Initial sync of one fresh room with ten timeline events | 39 | 35 (was 88 with three rooms, 55 now) |

What changed:

- The persist path writes the event with its edges, auth links, missing-prev bookkeeping and the
  relation and search indexes in one statement; the state group and its delta are one statement;
  the current-state delta (including the denormalised membership rows) is one statement; the
  forward extremities are replaced in one statement.
- Access tokens are cached for 30 seconds after validation (logout, device deletion and account
  changes drop the entries), and a device's last-seen timestamp is written at most once a minute.
  That removes three statements from every authenticated request.
- A sync token is built from one query over all stream positions instead of six.
- Push rule evaluation loads only the create event, the power levels and the user's own membership
  (not the whole room state and member list), and parsed rulesets are cached per user.
- Presence collects the users sharing a room through one join query instead of one query per room,
  and a sync reads the user's joined rooms and the membership changes in them once for both the
  device-list and the presence sections.
- Hot rooms keep their context (current state, extremities with hashes, next depth) in memory
  after a local write. A send validates it with one forward-extremities query, which every write,
  local or over federation, moves; redactions and purges drop the entry; the cache is bounded by
  the total number of state events it holds.
- History-visibility filtering settles in one lookup for a member of a room whose visibility has
  always been `shared` or `world_readable`; `prev_content` for a contiguous slice comes from one
  state lookup at the slice's start instead of one state-group walk per state event.
- The push worker keeps a cached set of users that have pushers; unread counts are cached
  incrementally per room and user; idle rooms are skipped in incremental syncs through two set
  queries.

## State resolution in large rooms (2026-12-02)

Incoming federation events that build on several branches are resolved under the room lock,
and resolution used to read the full auth chain of every state map and load every event in
it: in a room with thousands of members, most of the room. It now reads only the chains of
the conflicted events and settles the rest by a short walk upwards from the few events whose
place in the unconflicted state's chain matters (`crates/asaroton-federation/src/state_res.rs`
explains why that gives the same auth difference). `measure_a_large_room` in its tests
(`cargo test --release -p asaroton-federation --lib measure_a_large_room -- --ignored
--nocapture`) builds a room of 5,000 members with membership histories, power level and join
rule changes and 20,000 messages (38,049 events), and resolves a fork where both branches
changed a little state (two state maps of 5,004 and 5,006 events, 4,997 the same). Medians of
7 to 11 rounds, release build, a shared and busy machine:

| | Before | After |
|---|---|---|
| Events loaded, empty cache | 10,068 | 33 |
| Events loaded, current state cached | 5,056 | 13 |
| `resolve_states`, empty cache | 266-613 ms | 56-61 ms |
| `resolve_states`, current state cached | 197-380 ms | 14-18 ms |

Most of the 56-61 ms with an empty cache is one 40 ms wait: sqlx 0.9 does not set
`TCP_NODELAY` on its connections, and a query whose parameters come to more than some 25 KB
(here an array of 900 event IDs) then waits for a delayed acknowledgement. Measured with an
array of text IDs and `SELECT 'x' FROM unnest($1) LIMIT 1`: 500 IDs take 41 ms, 100 take
0.1 ms; with `TCP_NODELAY` set (a patched sqlx-core, not committed) 500 IDs take 0.2 ms and
5,000 take 1 ms. With it the same room resolves in 16-18 ms with an empty cache (before:
483-495 ms) and 12-17 ms with the state cached (before: 121-126 ms). Any query with large
parameters pays this wait over TCP, not only this one.

After the first measurements, state resolution was updated to include the auth chains of
the new event’s auth events, even before the new event is stored. Room
version 12 also includes the conflicted state subgraph, computed from events already in
memory. Repeating the measurement on a machine with a load average of 20–30 gave 33 events
loaded in 59 ms with an empty cache and 13 in 16 ms with the state cached. The full-chain
implementation took 612 ms and 227 ms respectively. With `BIG_ROOM_VERSION=12` the counts
stayed the same and the timings were 73 ms and 14 ms.

## Rooms with very many members (2026-12-28)

What changes a room is judged by the few state events that matter for it: the power levels, the join
rules, the membership of the sender. Asaroton reads those, and finds what an event changes from the
state group before it, so that neither depends on how many members the room has. The servers in a
room come from an index. Only where the state is not known from the event before does it still read
all of it: for the first event of another server after a start or after our own users changed the
state, after a gap that another server fills, or where branches meet that parted long ago (see
"Rooms with branches").

Measured in a generated room with 130,000 members on 2,000 servers, release builds, on a machine that
was busy with other work (load average 15-61 on 16 cores). Before is the version from before any of
this for the first row (e04fd3b), and the one that had only the first row's part for the others (7c8221c):

| | PostgreSQL, before | after | SQLite, before | after |
|---|---|---|---|---|
| A message or a setting of our own users | 3.3-5.3 s | 13-42 ms | 3.5-4.3 s | 11-59 ms |
| A message of another server that follows another one | 3.6-7.8 s | 17-39 ms | not measured | not measured |
| 12 messages of other servers that are 2 behind | 69-98 s | 15-17 s | 99-100 s | 16-17 s |
| The same, 8 behind | 75-95 s | 22-27 s | 111-131 s | 27-28 s |

One message of our own took 1.4 s on PostgreSQL, of which 0.02 s on the processor: it was waiting.
Forty received messages left the process at 0.2 GiB, and it stayed under 0.6 GiB with branches. MySQL
was not measured.

## Rooms with branches (2026-12-28)

Servers that write at the same time make branches: events that do not know of each other. What the
room's state is after that comes out of the state of each branch. Asaroton asks the store where the
branches parted, and what each has changed since then, and resolves those places. Of what they share
it looks up the few places that matter for that. For branches that parted a little while ago this
depends on how much they changed, and no longer on how many members the room has.

Measured with events of another server, sent one after another, with release builds on a machine that
was busy with other work (load average 30-87 on 16 cores). Before is the version before this change.
The numbers are the lowest and the highest median of three rounds:

| A message or a setting on one of two branches | before | after |
|---|---|---|
| PostgreSQL, 5,000 members | 131-175 ms | 41-65 ms |
| PostgreSQL, 100,000 members | 2.3-4.6 s | 28-68 ms |
| SQLite, 5,000 members | 105-137 ms | 8-20 ms |
| SQLite, 100,000 members | 3.1-4.9 s | 9-18 ms |
| MySQL, 5,000 members | 173-252 ms | 24-35 ms |
| MySQL, 100,000 members | 2.3-4.7 s | 48-105 ms |

JIT compilation was off on PostgreSQL in both. With 5,000 members the statements for such an event gave
some 15,000 rows before, and 50-80 after, on each of the three.

## User directory (2026-12-27)

A search finds the members of the searcher's own rooms and those of every open room. The members
of the open rooms are kept in memory, one line of text each. The text follows the changes member
by member; what is found in it is looked up in the database before it goes out.

Measured with a `dev` build and PostgreSQL, on a machine that was busy with other work (load
average 25-55 on 16 cores). With 36,101 open rooms, 60,001 memberships in them and 10,002 accounts,
a search takes 32-189 ms (medians of seven, over seven terms and two users), and 144-243 ms right
after somebody joined a room of 5,000. The whole text is gone through each time, so that grows with
the number of members.

The process grew by 9 MB with 7,221 open rooms and by 31 MB with 72,201 (120,001 memberships). That
is about 150 MB for 361,000 rooms. That was measured while the first read still asked for 20 rooms at
a time. It now asks for up to 10,000, and right after it the process is about 25 MB larger than it was
then, with 72,201 rooms.

The two builds in turns, each time on a new database, load average 59-77:

| First read, `dev` build, median (range) | Starts | 20 rooms at a time | now |
|---|---|---|---|
| 7,221 rooms | 8 | 2.4 s (2.0-3.0) | 0.9 s (0.8-1.6) |
| 72,201 rooms | 6 | 25.4 s (17.3-32.9) | 14.3 s (11.2-18.4) |

With 72,201 rooms PostgreSQL took 2.7 s of that to find the open rooms, for which it looks up 184,404
events, and 0.17 s for the members of 10,000 rooms. A search that comes before the first read is done
waits for it.

After that, only a room that opens is read as a whole. A search waits for that for a tenth of a second
at most. While a room of 130,000 members was being read in, beside 7,221 others, a search by somebody
who is not in it took 138-141 ms, and nine in ten took no more than 243 ms (medians of three runs of
40 seconds, load average 63-67). Without that it took 54-71 ms.

## Public room list (2026-12-27)

A page of the list takes two queries: one for the state events that its entries show, one that counts
the members of its rooms. The rest of the state is not read, so what grows with the size of a room is
the count.

Measured with a `dev` build, on a machine that was busy with other work (load average 37-47 on 16
cores). A page with five rooms of 20,001 members each, medians of 5 first and 80 later requests over
ten starts of the server:

| | SQLite | PostgreSQL |
|---|---|---|
| First request after a start | 36 ms (23-83) | 75 ms (64-83) |
| Later requests | 32 ms | 60 ms |

A page with one of those rooms takes 8 ms on SQLite and 13 ms on PostgreSQL (medians of 40).

## Whole states of very large rooms (2026-12-28)

Most events are judged without the whole state of the room. Where all of it is needed, that is one
entry for everybody who ever was in the room, and each takes memory. So what comes from other servers
or goes to them reads the whole states of larger rooms a few at a time, counted over all rooms. Events
that come in, joins of our own users to rooms on other servers, and answers to other servers have
places of their own. A room with up to 1,000 entries never waits for one, and a room with up to 20,000
does not wait for a larger one. The events in an answer to another server are read in parts.

The state where branches of a room meet is worked out once for all the events that name the same
branches. It is worked out again when an event that it rests on has changed, by a redaction for
instance.

Measured in a generated room with 130,000 members on 2,000 servers, with release builds and PostgreSQL,
on a machine that was busy with other work (load average 20-40 on 16 cores). Three rounds, one after the
other in the same process. Before is the version with the changes of "Rooms with very many members"
only (21e3119):

| At the same moment | Last answer, before | now | Most memory, now |
|---|---|---|---|
| Eight joins from other servers, and one that asks for no members | 47-190 s | 56-65 s | 1.1-1.5 GiB |
| Four requests for the state, four joins, and one join that asks for no members | up to 73 s | 39-42 s | 1.0-1.4 GiB |

Each full answer is 79 MiB of text. Messages in a small room took 0.02-0.04 s beside the eight joins
(medians), and 1.8 s at most.

## Joining a large room over another server (2026-12-29)

The events of the answer to a join are kept as text from their check on, and are read from the answer one
by one. The memory that a join adds at its peak, measured with release builds and generated rooms, with
several runs each. Before is c96872d:

| Members | Database | Before | Now |
|---|---|---|---|
| 30,000 | PostgreSQL | 312-332 MiB | 120-147 MiB |
| 30,000 | SQLite | 250-270 MiB | 113-137 MiB |
| 30,000 | MySQL | 249-267 MiB | 100-130 MiB |
| 130,000 | PostgreSQL | 1,394-1,427 MiB | 457-570 MiB |

The processor time of a join of 30,000 members stayed the same.

## Follow-up ideas from the benchmark runs

1. The incremental sync with new events still spends most of its statements per room (timeline,
   receipts, unread counts, state lookups for the summary); a per-room batch for several rooms at
   once is the next step.
2. Profile federation fan-out separately; the sender batches per destination already.
3. Connections to PostgreSQL over TCP without `TCP_NODELAY` (see above): a unix socket, or a
   sqlx that sets it.
