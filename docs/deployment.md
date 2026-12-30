# Deploying horizon-firehose

horizon-firehose is a single process. In its default configuration it
needs network access to an ATProto relay and to a Redis instance, and
nothing else: no database, no HTTP port, no disk beyond its config
file.

The optional features of 0.3.0 change that list, and each is off until
configured:

| Feature | Setting | Adds |
| --- | --- | --- |
| Follow chosen accounts only | `repos.mode = "tracked"` | A state directory on disk, a local HTTP port (admin API), outbound HTTPS to the PLC directory and to each account's PDS |
| Serve the stream without Redis | `output.kind = "websocket"` | A state directory on disk, a local HTTP port (`/stream`); Redis is no longer needed |
| Verify signatures | `verify.mode = "warn"` or `"drop"` | Outbound HTTPS to the PLC directory (and to `did:web` hosts) |

They are described in [Tracked repos](#tracked-repos),
[WebSocket output](#websocket-output) and
[Signature verification](#signature-verification) below.

## Requirements

- **Redis** reachable from the consumer, unless the WebSocket output is
  used. Redis 7 is what the example uses. Persistence (AOF or RDB) is
  recommended so cursors survive a Redis restart.
- **A relay** firehose endpoint, for example
  `wss://bsky.network/xrpc/com.atproto.sync.subscribeRepos`.
- **Docker** (recommended), or a Rust toolchain at 1.90 or newer to
  build from source.
- **Memory:** typical use is well under 512 MB. The example limits are
  512 MB reserved and 2 GB maximum. Backfill needs more while it runs:
  see [Tracked repos](#tracked-repos).
- **Disk**, only with a state directory: small for tracked repos alone;
  with the WebSocket output, up to about 1 to 2 KB per retained entry
  (5 to 10 GB at the default `max_unacked_entries` if the client stops
  acknowledging).
- **Build memory:** the release build uses LTO; give the Docker builder
  about 4 GB.

## 1. Write the config

Copy [config.example.toml](../horizon-firehose/config.example.toml) to `config.toml`
and edit it. Every field is documented in that file. The ones you will
usually change:

```toml
config_version = 1

[relay]
url = "wss://bsky.network/xrpc/com.atproto.sync.subscribeRepos"
fallbacks = []

[redis]
url = "redis://redis:6379"
stream_key = "firehose:events"
max_stream_len = 500000

[filter]
record_types = []          # empty = publish every record type

[logging]
level = "info"
format = "json"            # "pretty" for local development
```

Things to know:

- `[relay]` is required, and so is `[redis]` unless
  `output.kind = "websocket"`. The process will not start without them.
- A config file written for 0.2.0 loads unchanged and behaves as it did.
  The new sections (`[repos]`, `[state]`, `[output]`, `[server]`,
  `[verify]`) are optional; `config.example.toml` lists every key with
  its default.
- Relay URLs, including fallbacks, must end in
  `/xrpc/com.atproto.sync.subscribeRepos`. The path is not added for
  you.
- Relay URLs must not contain credentials (`user:pass@`). They are
  rejected at startup.
- Size `max_stream_len` for your slowest consumer. 500,000 entries is
  about five minutes at typical firehose rates. If a consumer can be
  down longer than that, raise it or that consumer will miss events.

### Optional stream entries

Three options add to what goes on the stream. All are off by default.
Turn them on only once every consumer of the stream understands them:
a reader that rejects unknown entry types will fail on `sync` and
`resume`.

```toml
[filter]
forward_opless_commits = false   # fully filtered commits as commits with ops: []

[publisher]
publish_sync = false             # #sync frames as "sync" entries
publish_resume = false           # a "resume" entry at each loss point
```

Every entry also carries a `_cap` field listing which of these are on.
It needs no setting. See
[design/event-format.md](design/event-format.md#_cap) for the formats.

### Environment overrides

Any field can be overridden with `HORIZON_FIREHOSE_` plus the section
and field, using a **double** underscore between section and field:

```sh
HORIZON_FIREHOSE_REDIS__URL=redis://prod-redis:6379
HORIZON_FIREHOSE_RELAY__RECONNECT_INITIAL_DELAY_MS=2000
HORIZON_FIREHOSE_LOGGING__LEVEL=debug
HORIZON_FIREHOSE_CONFIG_VERSION=1        # top-level field, no __
```

The config file path is set separately with `HF_CONFIG_PATH` (default
`./config.toml`; `/app/config.toml` in the container).

Use environment variables for anything secret, such as a Redis URL
with a password or the server token
(`HORIZON_FIREHOSE_SERVER__TOKEN`), rather than writing it into the
TOML.

### Tracked repos

By default every repo on the network is published. To follow a chosen
set of accounts instead:

```toml
[repos]
mode = "tracked"
dids = ["did:plc:..."]     # optional: added at startup if not tracked yet

[state]
dir = "/var/lib/horizon-firehose"

[server]
bind = "127.0.0.1:2480"
```

Events for every other account are dropped right after decoding. The
tracked list lives in the state directory and is changed at runtime
through the [admin API](#admin-api); `repos.dids` only seeds it.
Removing a DID from `repos.dids` does not untrack it.

**Backfill.** With `repos.backfill = true` (the default), adding a repo
first fetches its existing records from its PDS and publishes them as
`backfill` entries, then continues with its live events, with nothing
lost in between. Your consumer must understand `backfill` entries and
entries without a `seq`; read
[design/event-format.md](design/event-format.md#backfill) before
turning this on. With `repos.backfill = false` an added repo's live
events simply start flowing.

Sizing for backfill:

- **Memory.** Each running backfill holds one repo in memory, about
  three times its size while it is checked. The ceiling is
  `backfill_concurrency × max_car_bytes × 3`: about 3 GB at the
  defaults, reached only when four repos near the 256 MiB limit are
  fetched at once. On a small host lower `backfill_concurrency` or
  `max_car_bytes`.
- **Redis.** `max_stream_len` counts entries, and a `backfill` entry is
  up to `backfill_entry_bytes` (512 KiB by default), hundreds of times
  a live event. Size Redis memory for backfill bursts, or lower
  `backfill_entry_bytes`.
- **Outbound access.** Workers need HTTPS to the PLC directory and to
  whatever PDS each account uses. See
  [Fetching through a proxy](#fetching-through-a-proxy) if your network
  restricts egress.

### WebSocket output

To serve the stream directly instead of writing it to Redis:

```toml
[output]
kind = "websocket"

[state]
dir = "/var/lib/horizon-firehose"

[server]
bind = "127.0.0.1:2480"
```

Remove `[redis]`, or leave it; it is ignored with a WARN. A client
connects to `ws://<bind>/stream`, receives entries, and acknowledges
them. The protocol is in
[design/event-format.md](design/event-format.md#websocket-stream).

- **One consumer per instance.** There is one acknowledged position. A
  second consumer connecting to the same instance takes the stream over
  and the first is disconnected. Run one instance per consumer, or use
  the Redis output when several consumers share one stream.
  (`output.allow_multiple_clients` allows extra read-only connections
  that do not acknowledge.)
- Entries stay on disk until acknowledged, within the retention limits,
  so a consumer that is down does not lose events and does not slow the
  relay connection down. If it stays down past `max_unacked_entries`,
  the oldest entries are dropped and it is told with a `gap`.
- Delivery is at-least-once. The consumer must tolerate an entry
  arriving twice.

### Signature verification

```toml
[verify]
mode = "drop"        # or "warn"
```

Each commit's signature is checked against the account's signing key,
and its operations against the repo tree the commit signs. Since 0.4.0
a commit that carries `prevData` must also list exactly the change it
made: no operation left out, none added, each with the right `prev`.

- **`warn` publishes everything**, including events that fail. It only
  logs (`verification_failed`) and counts them. Use it to see what
  `drop` would remove.
- **`drop`** leaves failing events out of the stream and adds
  `"verified"` to `_cap`.
- Neither mode checks that a repo's commits follow one another without
  a gap, and a commit without `prevData` is not checked to list *all*
  of its changes; see
  [design/hardening.md](design/hardening.md#signature-verification)
  for exactly what is and is not covered.
- Upgrading from 0.3 in `drop` mode: the `prevData` check is new, so a
  commit that was published before can now be left out. Run `warn`
  first if you want to see how many (`inversion_failures_in_window`,
  and the `verification_failed` lines for the reasons).
- With `repos.mode = "all"` this looks up the DID of every active
  account on the network. It works, but it is a steady load on the PLC
  directory and a dependency on it: while the directory is down, the
  stream slows to a crawl. It fits tracked mode much better.

### The state directory

`[state] dir` is required for tracked mode and for the WebSocket
output. It holds one file, `horizon-firehose.redb`.

- It must be writable by the process and must persist across restarts.
  In a container, mount a volume there; the image runs as UID 65532, so
  the volume must be writable by that user.
- One process per directory. A second one refuses to start.
- It holds the tracked list and each repo's state, the live events held
  back during backfills, and with the WebSocket output the outbox, the
  relay cursors and the acknowledged position.
- Deleting it is a full reset: nothing is tracked (apart from
  `repos.dids`, which are added and backfilled again), the outbox is
  empty, and with the WebSocket output every relay resumes from its
  live tip.

### The HTTP server

Started only in tracked mode or with the WebSocket output. It binds
`server.bind`, loopback by default.

- To reach it from another host or container, bind a non-loopback
  address **and** set `server.token`; startup refuses a non-loopback
  bind without a token (unless `allow_insecure_bind` is set). Clients
  send `Authorization: Bearer <token>`.
- It speaks plain HTTP. Keep it on a private network or behind a
  TLS-terminating proxy.
- `GET /health` needs no token and answers
  `{"status": "ok", "version": "..."}`.

## 2. Run it

### Docker

```sh
docker build -t horizon-firehose:local horizon-firehose

docker run -d --name horizon-firehose \
    --restart unless-stopped \
    --stop-timeout 35 \
    -v "$(pwd)/config.toml:/app/config.toml:ro" \
    horizon-firehose:local
```

With a state directory, add a volume for it and, if other containers
or the host need the HTTP server, publish its port (and bind it to
`0.0.0.0` inside the container, with a token):

```sh
    -v horizon-firehose-state:/var/lib/horizon-firehose \
    -p 127.0.0.1:2480:2480 \
    -e HORIZON_FIREHOSE_SERVER__BIND=0.0.0.0:2480 \
    -e HORIZON_FIREHOSE_SERVER__TOKEN="$TOKEN" \
```

A new named volume is owned by root. Make it writable for UID 65532
once, for example with
`docker run --rm -v horizon-firehose-state:/state busybox chown 65532:65532 /state`.

The first build takes several minutes. Later builds reuse the cached
dependency layer unless `Cargo.toml` or `Cargo.lock` changes.

The image is distroless and runs as non-root (UID 65532). It has no
shell, so `docker exec` into it will not work; use logs for
diagnostics.

### Docker Compose

[examples/docker-compose.yml](../horizon-firehose/examples/docker-compose.yml)
runs the consumer next to a Redis service on a private network. Copy it
out of `horizon-firehose/examples/` and adapt it. The parts that matter for any compose setup:

```yaml
  horizon-firehose:
    build: { context: ./horizon-firehose }   # path to the crate folder
    volumes:
      - ./config.toml:/app/config.toml:ro
    depends_on:
      - redis
    restart: unless-stopped
    stop_grace_period: 35s
```

The consumer depends only on Redis. It does not need to wait for any
downstream service. With the WebSocket output it does not depend on
Redis either; drop the `redis` service and add a volume for the state
directory.

### From source

The crate lives in the `horizon-firehose/` folder of the repository.

```sh
cargo build --release --locked --manifest-path horizon-firehose/Cargo.toml --bin horizon-firehose
HF_CONFIG_PATH=./config.toml ./horizon-firehose/target/release/horizon-firehose
```

## 3. Check it started

With `format = "json"`, look for these in order:

1. `startup_metrics`: the resolved relays, Redis host, whether a
   custom CA loaded, and which optional features are on
   (`output_kind`, `repos_mode`, `verify_mode`, `server_bind`,
   `tracked_repos`).
2. With a state directory: `state_store_opened`, then `server_started`.
3. `connecting to relay` / `dialling relay`, then `relay_connected`.
4. `pipeline_started`.
5. `periodic_metrics` every 10 seconds, with `events_per_sec_in_window`
   above zero. (In tracked mode it counts only tracked accounts'
   events, so it can legitimately be zero for a while.)

Then confirm entries are arriving. With Redis:

```sh
redis-cli XLEN firehose:events
redis-cli XREVRANGE firehose:events + - COUNT 1
```

With the WebSocket output, or in tracked mode:

```sh
curl -s http://127.0.0.1:2480/health
curl -s -H "Authorization: Bearer $TOKEN" http://127.0.0.1:2480/stats
```

## Admin API

Available in tracked mode, on `server.bind`. Bodies and answers are
JSON; an error is `{"error": "..."}`. Send the bearer token if one is
set.

```sh
API=http://127.0.0.1:2480
AUTH="Authorization: Bearer $TOKEN"

# Track repos. Already-tracked DIDs are left alone.
curl -s -X POST "$API/repos/add" -H "$AUTH" -H 'content-type: application/json' \
    -d '{"dids": ["did:plc:aaaa...", "did:plc:bbbb..."]}'
# → {"added": 2, "existing": 0}

# Stop tracking. Nothing is written to the stream for a removal.
curl -s -X POST "$API/repos/remove" -H "$AUTH" -H 'content-type: application/json' \
    -d '{"dids": ["did:plc:aaaa..."]}'
# → {"removed": 1}

# Backfill a tracked repo again from scratch.
curl -s -X POST "$API/repos/resync" -H "$AUTH" -H 'content-type: application/json' \
    -d '{"dids": ["did:plc:bbbb..."]}'
# → {"reset": 1, "untracked": 0}

# One repo, a page of repos, totals.
curl -s -H "$AUTH" "$API/repos/did:plc:bbbb..."
curl -s -H "$AUTH" "$API/repos?state=error&limit=100"
curl -s -H "$AUTH" "$API/stats"
```

| Route | Notes |
| --- | --- |
| `POST /repos/add` | Any invalid DID fails the whole request with 400 and nothing is added. Adding a tracked DID again does not backfill it again; use `resync` |
| `POST /repos/remove` | Also discards the repo's held-back events and cancels its backfill |
| `POST /repos/resync` | 409 when `repos.backfill = false` |
| `GET /repos` | `{"repos": [{"did", "state", "gen", "rev", "error"}], "cursor"}` in DID order. `limit` defaults to 100, at most 1000. Pass the returned `cursor` back for the next page; it is null on the last. `state` filters |
| `GET /repos/{did}` | The repo's full row: also `added_at`, `last_rev`, `attempts`, `crash_attempts`, `next_attempt_at` (times in Unix milliseconds) and `max_car_bytes` (null except for a repo that was too large; see [Repo states](#repo-states)). 404 if not tracked |
| `GET /stats` | `{"repos": {"tracked", "by_state", "buffered_events"}, "outbox": {"depth", "oldest_id", "last_id", "durable_id"}}`; a part is null when its feature is off |

Answers to a write other than 200:

- **202 `{"queued": true}`**: the change is queued and will apply, but
  had not within 5 seconds, because the pipeline is blocked (usually
  the output is down). Do not send it again.
- **503**: shutting down, or the queue itself was full. The change was
  not accepted; send it again later.
- **409**: the route does not apply to this configuration.
- **500**: the state store refused the write. Nothing changed.

A write that answered 200 is on disk.

### Repo states

`GET /repos/{did}` shows where a repo is:

| `state` | Meaning |
| --- | --- |
| `pending` | Waiting for a backfill worker |
| `backfilling` | Being fetched and published |
| `active` | Live |
| `error` | The backfill failed; `error` says why and `next_attempt_at` when it is tried again (1 minute, doubling to 1 hour). A repo that was too large (`car_too_large`) has no `next_attempt_at`: see below |
| `desynced` | The account is unavailable. Tried again when an event arrives for it, or after `desynced_retry_hours` |

Reasons in `error` state:

| `error` | Cause |
| --- | --- |
| `http_<status>` | The PDS answered `getRepo` with that status |
| `fetch_failed`, `fetch_timeout` | The PDS could not be reached, or the fetch exceeded `fetch_timeout_seconds` |
| `car_too_large` | The repo is larger than `max_car_bytes`. Not retried on a timer; see [Repos that are too large](#repos-that-are-too-large) |
| `invalid_repo` | The fetched data is malformed, belongs to another account, or (in `drop` mode) its signature does not verify |
| `resolve_failed` | The DID could not be resolved just now (directory error or timeout) |
| `fetch_target_refused` | The account's PDS, or its `did:web` host, is not public `https`; see [Fetching through a proxy](#fetching-through-a-proxy) |
| `redirect_refused` | The PDS answered with a redirect that was not followed: to plain `http`, to a loopback or private address, or the fourth redirect in a row |
| `snapshot_behind_sync` | The PDS served a snapshot older than a change the relay had already announced. Normally one retry settles it |
| `suspected_crash` | The process died three times while parsing this repo. Retried after 1 hour, doubling to 24 |
| `state_store_failed` | The state store could not be written before parsing began |
| `panic`, `verify_thread_unavailable` | An internal failure while checking the repo; see the ERROR log |

Reasons in `desynced` state: `repo_takendown`, `repo_deactivated`,
`repo_suspended`, `repo_not_found` (the PDS said so), `did_not_found`
(the DID does not resolve or is tombstoned), `no_pds_endpoint` (the DID
document names no PDS).

### Repos that are too large

A repo larger than `repos.max_car_bytes` fails with `car_too_large`.
Fetching it again under the same limit would download up to
`max_car_bytes` and fail the same way, so it is not retried on a
timer. While it waits:

- its row is in `error` with `"error": "car_too_large"`,
  `"next_attempt_at": null`, and `"max_car_bytes"` set to the limit it
  exceeded;
- its live events are skipped, not held back (they would only pile up
  for a backfill that is not coming). Nothing is lost for good: when
  the repo is eventually backfilled, the snapshot is taken later than
  all of them.

It is fetched again when either of these happens:

- you `POST /repos/resync` with its DID; or
- the process starts with `repos.max_car_bytes` larger than the value
  on its row. Raise the limit, restart, and every repo that failed
  under a smaller limit is queued again. Memory use grows with the
  limit; see [Tracked repos](#tracked-repos).

To list them: `GET /repos?state=error` and look for `car_too_large`,
or read `repos_by_error_reason` in `periodic_metrics`.

After an upgrade from 0.3.0 or 0.3.1, repos already in `error` with
`car_too_large` have no recorded limit. Each is tried once at the first
start, and if it is still too large it then waits as described above.

### Fetching through a proxy

Repos are fetched from hosts that accounts choose, so by default those
fetches must go to public `https` addresses, follow a redirect only to
another such address, and ignore `HTTPS_PROXY`-style environment
settings.

If your network only allows outbound traffic through a proxy, set

```toml
[repos]
allow_private_fetch = true
```

This makes the fetches use the environment's proxy settings. **It also
turns off the built-in check that keeps them away from loopback and
private addresses**; the two cannot be had separately. Configure the
proxy itself to refuse internal destinations. Redirects are followed in
both modes, three at most for one fetch; with this setting on they are
not checked either.

## Shutdown and restarts

SIGTERM or SIGINT starts a drain: the consumer stops reading, writes
everything already queued, saves the cursor, and exits. It allows
itself 30 seconds. Docker's default stop timeout is 10 seconds, so set
it to 35 (`--stop-timeout 35`, `docker stop --time 35`, or
`stop_grace_period: 35s`), or the drain may be cut short. A cut-short
drain does not lose events; it just means a few are published twice
after restart.

Two cases where a shutdown does less than a full drain, neither of
which loses events:

- **The output is not taking events.** With verification or tracked
  mode on, if the publisher is stuck or behind when the signal arrives,
  the stages in front of it stop without handing over what they hold
  (`verifier_stopped_undrained`, `repo_gate_stopped_undrained` in the
  log). Those events were never covered by a saved cursor, so the relay
  sends them again after the restart. A backfill that was in progress
  starts over.
- **A write that hangs.** A write to Redis can neither succeed nor fail
  (a connection gone silent without closing). Every Redis command is
  given 10 seconds for its reply and is then retried like a failed
  one, and shutdown does not wait for a write that has not returned:
  the publisher gets 20 seconds to drain and then gives the write up,
  and the final cursor save gets 3 seconds. The process still exits
  inside its 30 seconds. If the final save could not be written
  (`final_cursor_save_timed_out` in the log, at ERROR), the next start
  replays from the last periodic save, at most
  `cursor.save_interval_seconds` older.

In tracked mode and with the WebSocket output, an exit that did not
complete (a kill, an overrun) is noticed at the next start
(`state_store_opened` with `clean_shutdown = false`). It costs nothing
by itself; it is what lets the process recognise a repo that crashes it
repeatedly.

Without a state directory there is no health-check endpoint; with one,
`GET /health` answers while the process is up. Either way the process
exits non-zero on anything it cannot recover from, so let your
orchestrator restart it (`restart: unless-stopped` or equivalent).
Relay and Redis outages are retried internally and do not cause exits.

## Cursors

Each relay's cursor is stored in Redis at
`firehose:cursor:<base64url of the relay URL, no padding>`:

```sh
redis-cli KEYS 'firehose:cursor:*'

URL='wss://bsky.network/xrpc/com.atproto.sync.subscribeRepos'
KEY="firehose:cursor:$(printf '%s' "$URL" | base64 -w0 | tr '+/' '-_' | tr -d '=')"
redis-cli GET "$KEY"
```

On restart the consumer resumes from that seq. Deleting the key makes
it start from the relay's live tip, accepting a gap. If a stored cursor
is not a valid number, startup fails with instructions to inspect,
repair or delete it.

With the WebSocket output the cursors are in the state directory
instead. To make one relay start from its live tip, stop the process
and run:

```sh
horizon-firehose state reset-cursor --relay 'wss://bsky.network/xrpc/com.atproto.sync.subscribeRepos'
```

It reads the same config file as the consumer (`HF_CONFIG_PATH`) to
find the state directory, and refuses to run while the consumer has the
store open.

## Running beside an existing consumer

You can run horizon-firehose next to another firehose publisher on the
same stream, then retire the old one later. This is safe only if your
downstream consumers handle duplicate events (for example with
`ON CONFLICT` upserts), because every event will arrive twice.

During the overlap, compare event rates between the two publishers,
watch your consumers' error rates and write rates, and keep an eye on
`oldest_event_age_seconds` since the stream fills twice as fast.

To cut over, stop the old publisher and watch your consumers for an
hour. Rates should stay about the same. If anything looks wrong,
start the old publisher again; nothing is lost.

## Metrics to watch

All metrics are fields on the `periodic_metrics` log line. See
[design/event-format.md](design/event-format.md#metrics) for the full
list.

| Field | Healthy | Investigate when |
| --- | --- | --- |
| `events_per_sec_in_window` | Steady, roughly 1,000–2,000 on the main network | Drops to zero |
| `cursor_ages_seconds` (active relay) | A few seconds | Keeps growing |
| `channel_depths` | Near zero | Pinned near 1024: something downstream is slow |
| `redis_errors_in_window`, `redis_healthy` | 0, true | Any sustained errors |
| `relay_reconnects_in_window` | 0 | Repeated reconnects |
| `decode_errors_in_window` | 0 or close | A steady stream of errors |
| `oldest_event_age_seconds` | Comfortably above your slowest consumer's lag | Approaching that lag |
| `replayed_events_dropped_in_window` | 0, or a burst after a reconnect | Sustained for minutes |

With the optional features on, `periodic_metrics` also carries one
JSON object per feature:

| Field → key | Healthy | Investigate when |
| --- | --- | --- |
| `repos` → `repos_by_state` | Mostly `active`; `pending` and `backfilling` drain after adds | `error` grows: read `repos_by_error_reason`. `pending` does not drain: workers are stuck or the output is down |
| `repos` → `gate_buffered_events` | Rises during backfills, returns to 0 | Keeps growing with nothing `backfilling` |
| `repos` → `gate_buffer_overflows_in_window` | 0 | Repeated: a repo is busier than `max_buffer_events_per_repo` allows during its backfill |
| `backfill` → `backfill_missing_records_in_window`, `backfill_bad_records_in_window` | 0 or small | Large: a PDS is serving damaged repos |
| `verify` → `signature_failures_in_window` | 0 | Anything sustained: read the `verification_failed` lines |
| `verify` → `inversion_failures_in_window` | 0 | Anything sustained: a relay or host is sending commits whose operations are not the change they made; read the `verification_failed` lines |
| `verify` → `resolution_failures_in_window` | 0 | Sustained: the PLC directory is unreachable or slow |
| `outbox` → `outbox_unacked` | Near 0 | Growing: the client is down or not acknowledging. At `max_unacked_entries` entries are dropped |
| `outbox` → `outbox_durable_lag` | Small | Growing: the state directory's disk is slow or failing |
| `outbox` → `ws_takeovers_in_window` | 0 | Repeated: two consumers are fighting over one instance |
| `did_cache_entries` | At or below `verify.did_cache_max_entries` | Pinned at the limit with a high lookup rate: raise the limit |

## Troubleshooting

**Exits immediately at startup.** Read the error line. The usual causes
are a missing `[relay]` or `[redis]` section, an unknown field, a relay
URL without the XRPC path, a `config_version` newer than the binary, or
a `tls_extra_ca_file` that cannot be loaded. With the 0.3.0 features:
`state.dir` missing or not writable, the state directory in use by
another process, `server.bind` already taken, or a non-loopback bind
without `server.token`.

**A repo stays `pending` or `backfilling`.** Check `GET /repos/{did}`.
Backfills run `backfill_concurrency` at a time in the order repos were
added, so a large batch takes a while. A snapshot is only complete once
the output has accepted all of it, so backfills also stall while Redis
is down.

**A repo is in `error`.** The `error` field says why; see
[Repo states](#repo-states). It is retried automatically, except with
`car_too_large` (see
[Repos that are too large](#repos-that-are-too-large)). To retry now,
`POST /repos/resync`.

**The stream client is disconnected with code 4001.** Another
connection took the stream over. Only one consumer can acknowledge per
instance.

**The stream client receives a `gap`.** It was behind by more than
`output.max_unacked_entries`, or it connected with a `cursor` older
than the oldest retained entry. The entries in between are gone;
`POST /repos/resync` rebuilds tracked repos if the consumer needs to
recover.

**Running but publishing nothing.** Check the relay URL includes
`/xrpc/com.atproto.sync.subscribeRepos`. Check `filter.record_types`
isn't excluding everything you expect. Check `redis_healthy`.

**Cursor not advancing.** Look at `relay_reconnects_in_window`. A relay
that keeps dropping the connection, or that sends frames that fail to
decode, will be put in cooldown and replaced by a fallback if you have
one configured.

**Many replayed events dropped.** A few thousand right after a
reconnect is normal. If it lasts, the relay is replaying history; look
for `replay_drop_started` and `replay_drop_ended`. If drops continue for
`cursor.relay_reset_after_seconds` (default 600), the consumer assumes
the relay reset its numbering:

- under `on_stale_cursor = "live_tip"` it logs `relay_seq_reset` and
  continues from the relay's new numbering;
- under `"exit"` it logs `policy_exit` and exits. The message names the
  cursor key; delete it to resume from live tip.

**Stream keeps hitting its length cap and consumers miss events.**
Raise `redis.max_stream_len`, or find out why consumers are behind.

**Image build fails.** Usually the builder ran out of memory during the
LTO link; give it about 4 GB. Build with `--locked` so the pinned
dependency versions are used.

## Upgrading

Rebuild the image and restart. The cursor is in Redis, so the new
version resumes where the old one stopped. If a release bumps
`config_version`, the startup error explains what to change.

### From 0.2.0 to 0.3.0

No config change is needed, and `config_version` stays 1. With an
unchanged config the stream differs in two additions only: every
`commit` has `"live": true`, and every operation has `"collection"` and
`"rkey"` next to `"path"`. A consumer that rejects unknown JSON keys
must be updated first; one that ignores them is unaffected.

Building from source now needs Rust 1.90 or newer.
