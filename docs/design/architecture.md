# Architecture

## Data flow

```
  relay: wss://<host>/xrpc/com.atproto.sync.subscribeRepos
          │  WebSocket frames (DAG-CBOR)
          ▼
  ┌──────────────────────────────────────────────────────────┐
  │ horizon-firehose                                         │
  │                                                          │
  │  ws_reader ──▶ decoder ──▶ router ──▶ publisher ──┐      │
  │  (relay        (CBOR/CAR   (NSID      (XADD,      │      │
  │   supervisor)   decode)     filter)    cursor)    │      │
  │       ▲                                    │      │      │
  │       └──── current cursor per relay ──────┘      │      │
  │                                                   │      │
  │  cursor persister (every 5 s) ────────────────────┤      │
  │  metrics emitter (every 10 s, logs only)          │      │
  └───────────────────────────────────────────────────┼──────┘
                                                      ▼
                     Redis
                       ├─ firehose:events            (XADD, MAXLEN ~)
                       └─ firehose:cursor:{base64url(relay_url)}
                                                      │
                                                      ▼
                     downstream consumers (XREADGROUP)
```

This is the whole pipeline with every optional feature off, which is
the default. 0.3.0 adds three optional parts, each started only when
its setting asks for it:

```
ws_reader ─▶ decoder ─▶ router ─▶ [verifier] ─▶ [repo gate] ─▶ publisher ─▶ Redis stream
                        (tracked    verify.mode   repos.mode        ▲         or outbox ─▶ GET /stream
                         DIDs,      warn | drop   = "tracked"       │
                         NSIDs)                     │  ▲            │ backfill entries
                                                    │  │ reports    │
                              admin API ─ commands ─┘  └── backfill workers ◀─ jobs (from the gate)
                                                              │
                                             DID resolver (shared, cached) ◀─ verifier, workers

state store (one file in [state] dir): tracked repos, held-back events,
                                       outbox and cursors (WebSocket output)
HTTP server (server.bind):             admin API, /health, /stream
```

## Tasks

Each stage is its own tokio task, joined by bounded channels of 1024
slots each.

1. **ws_reader (relay supervisor).** Holds the connection to the
   active relay through proto-blue's `WebSocketKeepAlive`, chooses
   which relay to use, handles cooldown and failover, and pushes raw
   frames downstream. See
   [cursors-and-relays.md](cursors-and-relays.md).
2. **decoder.** Checks frame size and nesting depth, decodes the
   frame, extracts operations, and turns each frame into either a
   `Publish` op (an event to write) or a `Skip` op (a seq to move the
   cursor past without writing anything, such as a `#sync` frame). It
   also routes `#info` and error frames to the configured policies.
3. **router.** Drops commit operations whose collection is not in
   `filter.record_types`. An empty list passes everything.
4. **publisher.** Serialises each event to JSON, enforces the size
   limit, applies the replay guard, XADDs to the stream, and advances
   the in-memory cursor only after Redis confirms the write. It is the
   only code that writes the cursor.
5. **cursor persister.** Every `cursor.save_interval_seconds` (default
   5) it writes each relay's in-memory cursor to Redis. It runs once
   more at shutdown.
6. **metrics emitter.** Every 10 seconds it logs a `periodic_metrics`
   line. It reads counters only and is not on the data path.

The optional stages:

7. **verifier** (`verify.mode` is `warn` or `drop`). Sits after the
   router. For each commit and sync it resolves the account's signing
   key and checks the commit signature and the operations; see
   [hardening.md](hardening.md#signature-verification). It works on up
   to `verify.resolve_concurrency` events at once and releases them in
   the order they came in.
8. **repo gate** (`repos.mode = "tracked"`). Owns the tracked repos:
   it is the only writer of their state. Events for a repo that is
   `active` pass straight through. Events for a repo still being
   backfilled are held back in the state store, and a skip goes on in
   their place so the cursor keeps moving; they are published when the
   repo's snapshot is complete. Admin API writes and worker reports
   reach it as commands, applied between two events, so every change
   has a definite place in the event order. See
   [Tracked repos and backfill](#tracked-repos-and-backfill).
9. **backfill workers** (tracked mode with `repos.backfill`).
   `repos.backfill_concurrency` workers take jobs from the gate: resolve
   the DID, fetch the repo from its PDS, check it, and hand `backfill`
   entries to the publisher on a second input. The publisher prefers
   live events but takes one backfill entry after every
   `repos.backfill_share` live items, so neither starves the other.
10. **state flusher.** Writes to the state store on the hot path are
    not synced one by one. A flusher thread makes them durable every
    `state.flush_interval_ms`, and the cursor persister does the same
    before every cursor save.
11. **HTTP server** (tracked mode or WebSocket output). The admin API,
    `/health`, and `/stream`.

All channels between stages carry the same item type (`PublishOp`), so
skips travel in order with the events around them. This is what keeps
the cursor correct; see "Cursor ownership" in
[cursors-and-relays.md](cursors-and-relays.md).

## Tracked repos and backfill

In tracked mode the router drops every event whose DID is not tracked,
before the record filter and before any verification, so the rest of
the network costs nothing beyond decoding. The tracked set is read
without a lock and replaced only by the gate, after the change is on
disk.

Each tracked repo is in one of five states:

| State | Meaning | Its live events |
| --- | --- | --- |
| `pending` | Added or reset; waiting for a worker | Held back |
| `backfilling` | A worker is fetching and publishing its snapshot | Held back |
| `active` | Snapshot published (or backfill is off) | Published as they arrive |
| `error` | The backfill failed; retried after 1 minute, doubling to 1 hour | Held back |
| `error`, reason `car_too_large` | The repo is larger than `repos.max_car_bytes`. Not retried on a timer: only on `POST /repos/resync`, or at a start with a larger limit | Skipped |
| `desynced` | The account is unavailable (deactivated, taken down, suspended, deleted, or its DID does not resolve) | Skipped |

**The handoff.** The point of the gate is that adding a repo loses
nothing between "its history" and "its live events". While a repo is
fetched, its live events are held back. When the snapshot at rev R is
fully published, the gate publishes the held-back events in order,
leaving out commits at or below R (the snapshot already has them), and
only then marks the repo `active` and deletes the held-back copies, in
one durable write. A crash at any point before that write leaves the
repo unfinished with its held-back events intact; the next start
fetches a new snapshot. The resulting order on the stream is specified
in [event-format.md](event-format.md#backfill).

**Starting over.** A repo's backfill starts over (state `pending`, held
events discarded, a new attempt with a higher `gen`) when an operator
asks (`POST /repos/resync`), when more than
`repos.max_buffer_events_per_repo` events pile up for it, when a
`#sync` frame says the repo changed in a way the commit stream did not
carry, or when, in `drop` mode, the signing key for one of its events
cannot be obtained (the event cannot be checked, so the repo is fetched
afresh rather than left with a hole).
Discarding the held events is safe because the new snapshot is fetched
later than every one of them. A `desynced` repo is tried again when a
commit, a `#sync` or an `account` event with `active: true` arrives for
it, or after `repos.desynced_retry_hours`.

**What is held where.** Held-back events are in the state store, not in
memory, so a slow backfill does not grow the process. A worker holds
one whole repo in memory, about three times its size while it is
checked; `repos.backfill_concurrency × repos.max_car_bytes × 3` is the
ceiling (about 3 GB at the defaults, reached only if four repos near
the 256 MiB limit are fetched at once).

**Without backfill** (`repos.backfill = false`) an added repo is
`active` at once and nothing is fetched. Repos an earlier run left
unfinished are released at startup: their held-back events are
published and they become `active`.

## WebSocket output

With `output.kind = "websocket"` the publisher writes to an outbox
table in the state store instead of Redis. Each entry is written
together with the relay cursor it covers, in one transaction, so the
two cannot disagree after a crash. The HTTP server sends entries to the
client only once they are durable. The protocol is in
[event-format.md](event-format.md#websocket-stream).

## Backpressure

Every channel is bounded. If Redis or a downstream stage slows down,
the channels fill and the WebSocket reader stops reading. TCP buffers
then fill, and the relay eventually drops the connection as a slow
reader (typically after one to two minutes). On reconnect the consumer
resumes from its cursor and the relay replays from there.

No events are lost in this path. The consumer falls behind live tip
for a while and catches up once the slowdown clears.

With the WebSocket output, a slow or absent client does not
backpressure the relay: entries accumulate in the outbox on disk, up to
`output.max_unacked_entries`, and are then dropped oldest first (the
client is told with a `gap`).

## Redis outages

The publisher retries Redis indefinitely, with exponential backoff
capped at 30 seconds and a WARN log every 30 seconds that includes
total downtime. Events wait in the channels, which backpressures the
relay as described above. When Redis returns the channels drain and
publishing continues. A Redis outage never makes the process exit.

## Shutdown

On SIGTERM or SIGINT:

1. `shutdown_initiated` is logged.
2. The ws_reader stops reading and drops the connection without
   waiting for a close handshake.
3. The decoder drains its input, then closes its output.
4. The router does the same.
5. The verifier and the repo gate, when present, do the same in turn.
   Backfill workers are cancelled; a snapshot that was not finished is
   fetched again after the restart.
6. The publisher drains its input and writes everything left. It stops
   taking backfill entries at the signal.
7. The cursor persister writes the final cursor, which now covers
   every written event.
8. With a state store: stream clients are closed (code 1001), the
   acknowledged position is saved, and a clean-shutdown mark is written
   last.
9. `shutdown_metrics` is logged and the process exits zero.

The ws_reader stops on the shutdown signal. Every later stage exits
when its input channel closes, which happens only after the stage
before it has finished draining. That gives drain-first ordering
without per-stage shutdown logic. The exceptions are described below.

Each stage's `tokio::select!` is `biased` with the input channel
checked before the shutdown signal. Tokio's `select!` otherwise picks
at random among ready branches, which would sometimes exit with events
still queued.

The publisher's Redis retry loop is the exception: there, shutdown is
checked first, so shutting down during a Redis outage exits promptly.
The in-flight event is not lost; the cursor does not cover it, so it
is replayed on the next start.

**The verifier and the repo gate do not wait on a stuck publisher.**
These two stages sit in front of the publisher. If shutdown begins
while the publisher is not taking events (its output is down, or it is
simply behind and the channel to it is full), they stop instead of
waiting, and log `verifier_stopped_undrained` or
`repo_gate_stopped_undrained`. Otherwise a publisher that cannot write
would hold them, and the whole shutdown, until the budget ran out with
no final cursor save. The events they had not handed on were never
covered by a saved cursor, so the relay sends them again after the
restart: nothing is lost, and delivery stays at-least-once. The cost is
that such a shutdown publishes fewer of the in-flight events than a
full drain would. With a publisher that keeps up, both stages drain
completely, as every other stage does.

**A call that hangs does not hold the shutdown.** A write to the output
can neither succeed nor fail (a connection that has gone silent without
closing). Three things keep such a call from running the budget out:

- Every Redis command is given 10 seconds for its reply. After that it
  counts as failed and is retried with the usual backoff.
- The publisher's retry loop watches the shutdown signal while a write
  is in flight, not only while it sleeps between attempts. When the
  publisher's 20 seconds are up, it gives up the write it is waiting
  on. The write was never confirmed, so the cursor does not cover the
  event and it is published again after the restart (twice, if the
  write did reach the output).
- The cursor persister stops without waiting for a save that is under
  way, and the final cursor save is given 3 seconds. If that runs out,
  the process logs `final_cursor_save_timed_out` at ERROR and goes on
  to exit; the stored cursor is then at most one save interval old,
  and the next start replays from it.

The metrics task gives up a read that has not returned in the same way.
Before 0.3.0 none of this was bounded, and a hung write could hold the
process until the 30 seconds ran out, with no final cursor save.

The whole sequence has a 30-second budget. If it runs over, the
process logs at ERROR and exits non-zero. Give your orchestrator a
stop grace period of at least 35 seconds (see
[../deployment.md](../deployment.md)).

## Failures and exit codes

The process exits non-zero only for:

- invalid configuration at startup,
- a task panicking (it attempts a graceful shutdown first),
- a policy set to `exit` firing (`on_stale_cursor`,
  `on_protocol_error`, `on_oversize = "fail_hard"`),
- the shutdown budget running out.

Relay and Redis problems are retried, not treated as fatal.

## Modules

```
src/
├── main.rs            config load, task startup, shutdown coordination
├── config.rs          TOML + env parsing, validation, version check
├── ws_reader.rs       relay supervisor and WebSocket task
├── decoder.rs         frame preflight, CBOR/CAR decode, frame policies
├── router.rs          tracked-DID and NSID filtering
├── verify.rs          commit signature and operation checks, the verifier stage
├── identity.rs        DID resolution: bounded cache, shared lookups
├── gate.rs            the repo gate: held-back events, dispatch, activation
├── repos.rs           per-repo state and the commands that change it
├── backfill.rs        backfill workers: fetch, check, chunk
├── fetch_guard.rs     where repos and DID documents may be fetched from
├── publisher.rs       serialisation, size limit, replay guard, writes
├── backend.rs         Redis backend and in-memory test backend
├── outbox.rs          WebSocket output: outbox backend and stream protocol
├── store.rs           the embedded state store and its flusher
├── server.rs          HTTP server: admin API, /health, /stream
├── cursor.rs          per-relay cursor tracker and persister
├── event.rs           event types and JSON serialisation
├── metrics.rs         counters and the periodic metrics emitter
├── error.rs           error types
└── bin/
    └── capture-fixtures.rs   records raw frames for test fixtures
```
