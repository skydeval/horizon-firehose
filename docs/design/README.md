# horizon-firehose design

horizon-firehose is an ATProto firehose consumer written in Rust. It
connects to a relay's `com.atproto.sync.subscribeRepos` WebSocket,
decodes the CBOR/CAR frames into structured events, and publishes them
as JSON to a Redis stream. Any number of downstream services can then
read that stream independently through Redis consumer groups.

Since 0.3.0 it can also follow a chosen set of accounts instead of the
whole network, backfill each account's existing records when it is
added, verify commit signatures, and serve the stream itself over a
WebSocket so that Redis is not needed. All of that is optional and off
by default.

These pages describe the system as it is built today. They are written
for people who want to run it, change it, or understand why it behaves
the way it does.

| Page | Covers |
| --- | --- |
| [architecture.md](architecture.md) | The pipeline, its tasks and channels, tracked repos and backfill, backpressure, shutdown |
| [cursors-and-relays.md](cursors-and-relays.md) | Cursor semantics, relay failover, reconnects, the replay guard, cursors without Redis |
| [event-format.md](event-format.md) | The event JSON schema, `backfill` entries, the Redis stream layout, the WebSocket stream protocol, metrics |
| [hardening.md](hardening.md) | Hostile-frame and hostile-repo defences, signature verification, fetch targets, the HTTP server, TLS, credential handling |
| [review-history.md](review-history.md) | How the design was reviewed and what changed because of it |

Configuration and operations are covered in
[../deployment.md](../deployment.md).

## Why it exists

It was built to replace a Python firehose consumer in a running
AppView stack. That consumer published to a Redis stream, and a
separate worker read the stream and wrote to Postgres. horizon-firehose
replaces only the publishing side and keeps the stream format, so the
downstream worker does not change. That made it possible to run both
consumers side by side against the same stream before deciding on any
cutover.

It is meant to be useful to anyone running an ATProto AppView or
indexer, not only the stack it was built for.

## Goals

1. **Compatible stream output.** Events go to a Redis stream with
   `type`, `data` and `seq` fields, in a format that is a strict subset
   of what the existing downstream worker accepts.
2. **Decoding in Rust.** Frames are decoded with the
   [proto-blue](https://github.com/dollspace-gay/proto-blue) SDK's CBOR,
   CAR and repo crates. proto-blue is the project's only ATProto
   dependency.
3. **Record-type filtering.** Operators can list the NSIDs they want;
   everything else is dropped. An empty list passes everything through.
4. **No gaps after a crash.** The saved cursor means "last event
   confirmed written to Redis", never "last frame read from the
   socket".
5. **Clean shutdown.** On SIGTERM or SIGINT the pipeline drains, saves
   the cursor, and exits within a fixed budget.
6. **Structured logs.** Everything is logged through `tracing` with
   structured fields. There are no `println!` calls.
7. **One binary, small image.** A single release binary and a
   distroless container image, gated at 50 MiB in CI.
8. **Relay failover.** One primary relay plus optional fallbacks, with
   a cursor stored per relay because sequence numbers are relay-scoped.
9. **Protocol-aware errors.** Firehose error frames (such as
   `OutdatedCursor`) are handled separately from transport errors,
   each with its own configurable policy.
10. **Versioned config.** The config file carries `config_version`,
    checked at startup.
11. **A self-describing stream (0.2.0).** Every entry carries a `_cap`
    stamp saying what the consumer publishes. Optional `sync` and
    `resume` entries and op-less filtered commits let a downstream
    indexer track each repo's rev chain and every loss point exactly.
    All three are off by default, so an existing deployment's stream
    is unchanged apart from `_cap`.
12. **Following chosen accounts (0.3.0).** Repos can be added and
    removed at runtime through a local admin API; everything else is
    dropped right after decoding.
13. **Backfill with a gapless handoff (0.3.0).** When a repo is added,
    its existing records are published first and its live events
    after, with no live event lost in between and every entry marked
    as live or backfill.
14. **Redis optional (0.3.0).** A built-in WebSocket server with client
    acknowledgements and a durable on-disk outbox can replace the Redis
    stream.
15. **Signature verification (0.3.0).** Commit signatures and the
    operations they cover can be checked, and failing events left out.
    Since 0.4.0 a commit that carries `prevData` is also checked to
    list exactly the change it made.
16. **Old configs keep working.** A 0.2.0 config loads unchanged in
    0.3.0 and produces the same stream apart from three added JSON
    fields.

## Non-goals

- **Writing to a database.** horizon-firehose publishes a stream and
  stops there. Indexing is a downstream concern.
- **Fan-out without Redis.** Redis remains the way to let several
  independent consumers share one firehose connection. The WebSocket
  output serves one acknowledging consumer per instance.
- **Proving a repo's history is complete.** Verification checks each
  commit on its own: its signature, each listed operation against the
  signed tree, and, when the commit carries `prevData`, that the list
  is the whole change from that tree. It does not check that
  `prevData` is the tree of the commit before, so it cannot tell that
  a whole commit is missing. A commit without `prevData` is not proven
  to list its whole change.
- **Discovering repos.** Accounts to follow are named by the operator.
  There is no "every repo with records in collection X" or "every repo
  on a PDS".
- **Reconciling deletions.** After a re-backfill, removing records that
  no longer exist is the consumer's job, using the complete snapshot.
- **Custom lexicon handling.** Records with unknown `$type` values pass
  through as generic JSON. Typed handling of custom lexicons is future
  work.
- **A metrics endpoint.** Metrics are structured log lines. A
  Prometheus endpoint is future work.
- **Consuming several relays at once.** Failover keeps one relay
  active at a time. Parallel consumption with deduplication would need
  its own design.
- **Exiting when Redis is down.** The process would restart straight
  back into the same outage. It retries Redis indefinitely instead and
  lets backpressure hold the relay.

## Current status

- Running in production alongside the Python consumer it was built to
  replace, publishing to the same stream. The downstream worker
  deduplicates, so double publication is safe.
- CI runs fmt, clippy (warnings denied), the full test suite, a
  proto-blue SHA integrity check, `cargo audit`, and a Docker build
  with a size gate and smoke test.

Known open items:

- **Golden-file compatibility check.** The harness that compares this
  consumer's output against the Python consumer's is in place
  (`src/golden_test.rs`), but the golden files have not been generated
  yet, so that test currently skips. See
  [tests/golden/REGENERATE.md](../../tests/golden/REGENERATE.md).
- **Custom-CA TLS handshake.** Loading `tls_extra_ca_file` is
  unit-tested, but no test yet performs a full handshake against a
  server signed by a private CA.
- **Real-Redis checks.** Approximate `MAXLEN ~` trimming and cursor
  round-trips are tested against an in-memory backend; a few behaviours
  are marked in `src/backend.rs` for confirmation against real Redis.

## Future work

- Streaming repo parsing, so a backfill does not hold a whole repo in
  memory.
- Several acknowledging consumers on the WebSocket output.
- A Rust replacement for the downstream Postgres worker. Running it in
  the same process would allow in-memory hand-off instead of
  JSON-over-Redis, while Redis stays for other consumers.
- Typed handling of custom lexicons.
- A Prometheus metrics endpoint built from the existing metric events.
- Consuming several relays in parallel with CID-based deduplication.
