# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.4.0] - 2026-12-30

Verification is stricter for commits that carry `prevData`. No config
change is needed, the stream format is unchanged, and a 0.3 state store
opens as it is. With `verify.mode = "off"` nothing changes.

### Changed

- With `verify.mode = "warn"` or `"drop"`, a `#commit` that carries
  `prevData` must list exactly the change it made. Every operation of
  the frame is undone on the tree the commit signs, and the result
  must be the tree `prevData` names. A commit fails if it leaves an
  operation out, lists one that did not happen, or gives a wrong
  `prev` or a wrong `prevData`. It also fails if it has two operations
  on one path, an update or delete without `prev`, a create with a
  `prev`, an operation whose action is not create, update or delete,
  or a CAR whose first root is not the commit. The check runs on all
  of the frame's operations, including those `filter.record_types`
  keeps out of the stream. It is proto-blue's `verify_commit_event`.
- **In `drop` mode, commits that 0.3 published can now be left out of
  the stream.** In `warn` mode they are published and counted. To see
  what `drop` would remove before turning it on, run `warn` and watch
  `inversion_failures_in_window`.
- A failure of the new check does not refresh the account's signing
  key; only a signature that does not verify does that, as before.
- A commit whose frame lacks a tree block needed to undo an operation
  passes on its signature and is counted in
  `op_proof_incomplete_in_window`, as a commit whose frame lacks a
  block needed to look an operation up already was.
- Commits without `prevData` and `#sync` events are checked as in 0.3.
- With verification on, the decoder keeps each `prevData` commit's CAR
  bytes next to the decoded blocks until the commit has been verified:
  up to one more frame's worth of memory for each of the
  `verify.resolve_concurrency` events being verified at once.
- proto-blue is pinned to
  `e024aec79a23fd420599d0d20ad3d72ee70a99d1`.

Still not checked: that `prevData` is the tree of the commit this
process saw before. Each commit is checked on its own, so a whole
commit withheld or replayed by a relay is not detected. A consumer that
needs that follows each repo's `since` and `rev`.

### Added

- `inversion_failures_in_window` in the `verify` group of
  `periodic_metrics`: commits that failed the new check. They are not
  counted in `signature_failures_in_window`, which keeps its meaning.
  The `verification_failed` log line gives the reason for each.

### Security

- RUSTSEC-2026-0387 (crypto-bigint, timing variability on secret
  integers) no longer applies: the proto-blue update moves k256 and
  p256 to 0.14 and with them crypto-bigint from 0.5.5 to 0.7.11. CI's
  `cargo audit` no longer ignores the advisory.
- serde_json is updated from 1.0.149 to 1.0.157 for RUSTSEC-2026-0649,
  RUSTSEC-2026-0650 and RUSTSEC-2026-0659. serde moves to 1.0.230 and
  pin-project-lite to 0.2.19.

## [0.3.2] - 2026-11-28

Three fixes from running 0.3.1 against live relays and PDSes. No config
change is needed, and a 0.3.0 or 0.3.1 state store opens as it is.

### Changed

- Redirects are followed when a repo or a `did:web` document is
  fetched, three at most for one fetch. Some PDS hosts answer `getRepo`
  with a redirect to the host that holds the repo; accounts on such a
  host could never be backfilled (`redirect_refused`). Each redirect is
  checked like the first target: it must be `https`, an IP address in
  the URL must be public, and a host name must resolve only to public
  addresses. A redirect that fails the check, or a fourth one, still
  ends in `redirect_refused`. With `repos.allow_private_fetch = true`
  redirects are followed without those checks; the limit of three
  stays.
- A repo larger than `repos.max_car_bytes` is no longer fetched again on
  a timer. It stays in `error` with `car_too_large`, no
  `next_attempt_at`, and the limit it exceeded in a new `max_car_bytes`
  field of `GET /repos/{did}`. Its live events are skipped while it
  waits instead of being held back. It is fetched again on
  `POST /repos/resync`, or when the process starts with a larger
  `repos.max_car_bytes`. Repos that were already in `car_too_large`
  before the upgrade are tried once at the first start.
- Log lines: `ws_client_connected` writes `mode` as `ack` or `tail` and
  `cursor` as a number or `null`; `ws_client_disconnected` writes
  `close_code` the same way; `backfill_failed` writes `state` as `error`
  or `desynced`. New INFO line `parked_repos_requeued` at startup when
  repos that were too large are tried again.

### Fixed

- A repo over `repos.max_car_bytes` was downloaded again, up to the
  limit, on every retry (as often as hourly, without end), and the
  events held back for it eventually filled its buffer, which started
  the fetch over once more.
- The `resume_published` log line printed `reason` as `NoSavedCursor`
  and an unknown `saved_cursor` as `None`. It now writes what the
  `resume` entry carries: `no_saved_cursor`, `outdated_cursor` or
  `relay_seq_reset`, and a number or `null`.

## [0.3.1] - 2026-11-28

### Security

- Dependency updates for RustSec advisories: openssl 0.10.82
  (RUSTSEC-2026-0474, -0476, -0477), url 2.5.9 (RUSTSEC-2026-0592),
  rustix 1.1.6 (RUSTSEC-2026-0486). horizon-firehose does not call the
  affected functions.

## [0.3.0] - 2026-11-27

horizon-firehose can now follow a chosen set of accounts, backfill
them, verify signatures, and serve its stream without Redis. All of it
is opt-in. A 0.2.0 config file loads unchanged (no `config_version`
bump, and `_cap.v` stays 1), and with it the stream is the same as
0.2.0 apart from three added JSON fields: `live` on every commit, and
`collection` and `rkey` on every operation.

### Added

- `"live": true` on every `commit` entry, and `"collection"` and
  `"rkey"` on every operation, next to `path`. Always present. A delete
  now names its record without parsing `path`.
- Tracked repos (`[repos] mode = "tracked"`): only events for tracked
  DIDs are published; everything else is dropped after decoding, and
  the cursor still moves. `repos.dids` seeds the list at startup.
- Admin API on a local HTTP server (`[server] bind`, default
  `127.0.0.1:2480`): `POST /repos/add`, `/repos/remove`,
  `/repos/resync`, `GET /repos`, `GET /repos/{did}`, `GET /stats`,
  `GET /health`. Optional bearer token (`server.token`), required for
  a non-loopback bind unless `server.allow_insecure_bind` is set.
- Backfill (`repos.backfill`, default true in tracked mode): when a
  repo is added, its records are fetched from its PDS and published as
  `backfill` entries (`gen`, `chunk`, `last`, `"live": false`,
  `"_relay": null`), then its live events follow. Live events that
  arrive during the fetch are held back on disk and published after
  the snapshot, without a `seq`; commits the snapshot already contains
  are left out. `filter.record_types` applies to backfill too.
- Per-repo state (`pending`, `backfilling`, `active`, `error`,
  `desynced`) with retry and backoff. A repo's backfill starts over on
  `POST /repos/resync`, on a `#sync` frame newer than what was
  published, and when too many events are held back for it
  (`repos.max_buffer_events_per_repo`).
- WebSocket output (`[output] kind = "websocket"`): entries are kept in
  a durable outbox and served at `GET /stream` with cumulative client
  acks, flow control (`output.max_in_flight`), `gap` notices,
  heartbeats, and resume after reconnect or restart. Redis is not
  needed in this mode; `[redis]` becomes optional. One acknowledging
  consumer per instance; `output.allow_multiple_clients` adds
  read-only `?mode=tail` connections.
- Embedded state store (`[state] dir`), one file, required for tracked
  mode and for the WebSocket output. It holds tracked repos, held-back
  events, and in WebSocket mode the outbox, relay cursors and ack
  position.
- `horizon-firehose state reset-cursor --relay <url>`: deletes one
  relay's cursor from the state store while the process is stopped.
- Signature verification (`[verify] mode = "warn" | "drop"`): each
  commit's signature is checked against the account's signing key, and
  each operation against the repo tree the commit signs; `#sync` frames
  and backfilled repos are checked by signature. `drop` leaves failing
  events out; `warn` only logs and counts them. Not checked: that a
  commit lists all of its changes.
- DID resolution for verification and backfill (`verify.plc_url`), with
  a cache that serves stale entries while refreshing them
  (`verify.did_cache_ttl_seconds`), is bounded in size
  (`verify.did_cache_max_entries`, default 100,000, least recently used
  dropped first), shares concurrent lookups of one DID, and refetches a
  document at most once a minute after a failed signature so key
  rotations are picked up.
- `_cap` capabilities `"tracked"`, `"backfill"` and `"verified"`
  (`drop` mode only), after the existing ones.
- `periodic_metrics` fields `repos`, `backfill`, `verify`, `outbox`
  (one JSON object each, present only while the feature is on) and
  `did_cache_entries`. `startup_metrics` fields `output_kind`,
  `repos_mode`, `verify_mode`, `server_bind`, `tracked_repos`.
- `config.example.toml` documents every new key with its default.

### Changed

- `[redis]` is required only when `output.kind = "redis"` (the
  default). `startup_metrics.redis_url_host` and `max_stream_len` are
  null without it.
- With verification or tracked mode on, the stages in front of the
  publisher stop without draining if shutdown begins while the
  publisher is not taking events. Nothing is lost: what they held was
  not covered by a saved cursor and is replayed by the relay on the
  next start. Shutdown without those features is unchanged.
- Minimum supported Rust version is 1.90 (was 1.88).

### Fixed

- A Redis command that got no answer at all (a connection gone silent
  without closing) could hold shutdown until the 30 seconds ran out,
  and the process then exited non-zero without its final cursor save.
  Present since 0.1.0. Now every Redis command is given 10 seconds for
  its reply and is then retried like a failed one, shutdown gives up a
  write that has not returned once the publisher's 20 seconds are up,
  and the final cursor save is given 3 seconds
  (`final_cursor_save_timed_out`, at ERROR, if it runs out). Nothing is
  lost in any of these cases: the cursor never covers a write that was
  not confirmed, so those events are published again after the restart.

### Security

- Repos and `did:web` documents are fetched from hosts that accounts
  choose. By default such a host must be `https` and resolve only to
  public addresses (checked on the addresses actually connected to),
  redirects are never followed, and environment proxy settings are not
  used. `repos.allow_private_fetch = true` lifts the address, scheme
  and proxy restrictions for test servers and egress proxies; redirects
  stay refused.
- A hostile repo cannot overflow the stack or exhaust memory: tree
  depth is limited to 64 levels before any recursive code runs, repo
  downloads are capped while they stream (`repos.max_car_bytes`), and
  each backfill and verification is isolated from panics. A repo that
  crashes the process three times while being parsed is set aside
  (`suspected_crash`) instead of causing a restart loop.
- Dependency updates for RustSec advisories: rustls 0.23.46,
  rustls-webpki 0.103.16, webpki-roots 1.0.11, h2 0.4.20, tokio 1.54.1,
  anyhow 1.0.104.
- RUSTSEC-2026-0387 (crypto-bigint 0.5.5, timing variability on
  secret integers) is ignored in CI: it is reached only through
  proto-blue's elliptic-curve code, and this project holds no secret
  keys and never signs. Signature verification, new in this release,
  handles public keys and signatures only. The ignore can be removed
  once proto-blue moves to newer RustCrypto crates.

## [0.2.0] - 2026-11-03

All new stream behaviour is opt-in. With the new options at their
defaults, the stream is the same as 0.1.0 apart from the `_cap` field,
and existing config files load unchanged (no `config_version` bump).

### Added

- `_cap` on every stream entry's `data`: `{"v": 1, "caps": [...]}`
  listing the enabled optional behaviours (`sync`, `resume`,
  `oplessFiltered`), plus `record_types` when the filter is non-empty.
  Also reported in `startup_metrics` as `cap`.
- `publisher.publish_sync` (default false): publish `#sync` frames as
  `sync` entries (`did`, `rev`, `time`, `_relay`) instead of skipping
  them.
- `publisher.publish_resume` (default false): publish a `resume` entry
  at each point where events were lost: an `OutdatedCursor` handled
  under `live_tip`, a dial with no saved cursor, or a relay sequence
  reset accepted under `live_tip`. Fields: `reason`, `saved_cursor`,
  `first_lost_seq`, `continues_from`, `_relay`. Resume entries have no
  stream-level `seq`, and are never published for frames the replay
  guard drops.
- `filter.forward_opless_commits` (default false): with a non-empty
  record filter, forward a commit whose ops all filter out as a commit
  with `ops: []` instead of dropping it, keeping each repo's rev chain
  whole.
- Commit events carry the frame's `since` (the rev of the repo's
  previous commit), or `null` when absent.
- Replay guard: events at or below a relay's published cursor are
  dropped before XADD. A long run of drops
  (`cursor.relay_reset_after_seconds`, default 600) is treated as a
  relay sequence reset and handled by `on_stale_cursor`.
- Public documentation under `docs/`: design, deployment guide and
  retrospective.

### Changed

- Repository reorganized: the crate, its Dockerfile, example config
  and Compose example now live in `horizon-firehose/`, which is also
  the Docker build context. Repo-level files (README, CHANGELOG,
  `docs/`, CI) stay at the root.
- Repository checkup: internal notes and local tooling state are no
  longer tracked. The root `DESIGN.md`, `DEPLOYMENT.md` and
  `RETROSPECTIVE.md` are replaced by the docs under `docs/`.

### Fixed

- Every reconnect, including the SDK's internal reconnects after a
  stall, now resumes from the current cursor. Previously they re-used
  the cursor from the original connection and could replay hours of
  history.
- A commit dropped entirely by the record filter now moves the cursor
  past it. Previously, with a narrow filter, the cursor lagged behind
  and a restart re-read those commits.

## [0.1.0] - 2026-04-20

First release.

### Added

- Firehose consumer: connects to a relay's
  `com.atproto.sync.subscribeRepos` WebSocket, decodes CBOR/CAR frames
  with proto-blue, and publishes `#commit`, `#identity`, `#account`,
  `#handle` and `#tombstone` events as JSON to a Redis stream
  (`type`, `data`, `seq` fields; `MAXLEN ~` trimming).
- Record-type filtering by NSID. An empty list publishes everything.
  Records with an unknown `$type` pass through as plain JSON.
- Per-relay cursors in Redis. A cursor is the last seq confirmed
  written, so a crash never leaves a gap. The publisher is the only
  cursor writer, and `#sync` skips travel in order with events.
- Relay failover across a primary and ordered fallbacks, with
  per-relay cooldown and a failure-count reset after 60 seconds of
  clean operation.
- Configurable policies for stale cursors, protocol error frames and
  oversized events.
- Hostile-frame defences: 5 MB frame limit, CBOR nesting-depth
  preflight, panic isolation in the decoder, and a circuit breaker
  that fails over after 10 consecutive decode failures.
- TLS through the platform's native stack by default, or rustls with
  an extra CA file (`tls_extra_ca_file`), validated at startup.
- Credential safety: relay URLs with userinfo are rejected, URLs are
  sanitised in all output, and startup metrics use a field allowlist.
- Indefinite Redis retry with backoff; Redis outages never cause an
  exit.
- Drain-first graceful shutdown on SIGTERM/SIGINT with a 30-second
  budget and a final cursor flush.
- Structured `tracing` logs (JSON or pretty) with startup, periodic
  and shutdown metrics.
- TOML config with `config_version` checking and `HORIZON_FIREHOSE_*`
  environment overrides; `HF_CONFIG_PATH` selects the file.
- `capture-fixtures` binary for recording raw frames as test fixtures.
- Distroless, non-root container image, with an example Compose file.
- CI: fmt, clippy, tests, proto-blue SHA verification, `cargo audit`,
  and a Docker build with a 50 MiB size gate and smoke test.
