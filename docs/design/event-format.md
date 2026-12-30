# Event format

This is the contract downstream consumers can rely on.

Entries reach a consumer one of two ways, chosen by `output.kind`: a
Redis stream (the default) or the built-in WebSocket server. Both carry
the same three things per entry: a `type`, the event `data`, and
usually a `seq`.

- `type`: one of `commit`, `identity`, `account`, `handle`,
  `tombstone`; with the options below, `sync` and `resume`; and in
  tracked mode with backfill, `backfill`.
- `data`: the event as JSON (schema below).
- `seq`: the firehose frame's sequence number on its relay. **Entries
  that are not one firehose frame at its place in the relay's sequence
  have no `seq`**: `resume`, `backfill`, and [flushed
  entries](#flushed-entries). Per-relay seq tracking therefore never
  sees a duplicate or a step backwards.

## Redis stream

With `output.kind = "redis"`:

- **Key:** `redis.stream_key`, default `firehose:events`.
- **Length cap:** `XADD … MAXLEN ~ redis.max_stream_len`, default
  500,000. The trim is approximate, so the stream can sit slightly
  above the cap.
- **Fields per entry:** `type`, `data` (a JSON string) and `seq` (a
  string; the field is absent when the entry has no seq).

At around 1,500 events per second, 500,000 entries is roughly five
minutes of history. If your consumers can fall further behind than
that, raise `max_stream_len`. The `oldest_event_age_seconds` metric
shows how close the stream is to trimming events nobody has read.

## WebSocket stream

With `output.kind = "websocket"`, entries are kept in a durable outbox
in the state store and served at `GET /stream` on `server.bind`. No
Redis is involved. Each entry gets an `id`, a counter that only goes up
and is never reused.

**Connecting.** `GET /stream`, upgraded to a WebSocket, with
`Authorization: Bearer <server.token>` when a token is set.

- Without parameters, delivery starts after the last acknowledged id,
  or at the oldest retained entry if nothing was ever acknowledged.
- `?cursor=<id>` starts after that id instead. It does not move the
  acknowledged position. A cursor ahead of the newest durable entry is
  refused with 400.

**Server to client**, text frames in id order:

```
{"id": 1042, "type": "commit", "seq": 987654321, "data": { ...event... }}
```

`seq` is `null` for entries without one. `data` is the event object
itself, not a string.

**Client to server:** `{"ack": 1042}`. An ack is cumulative: it covers
every id up to and including that one. The server saves the position at
most once a second, and once more at shutdown, so after a crash a few
acknowledged entries can be delivered again.

Rules a client must follow:

- **Acknowledge.** At most `output.max_in_flight` (default 1000)
  entries are sent beyond the last ack; then the server waits.
- An ack above the last id sent, or any message that is not an ack,
  closes the connection with code 4400. An ack at or below the current
  position is ignored.
- Answer pings. The server pings every 20 seconds and closes a
  connection that has not answered for 60 (code 4408). WebSocket
  libraries normally answer by themselves.
- **Expect redelivery.** Delivery is at-least-once: after a reconnect
  or a restart, entries after the saved ack position are sent again,
  with the same ids. Apply entries idempotently, or skip ids at or
  below the last one applied.

**One acknowledging consumer per instance.** There is a single
acknowledged position. A new connection takes over from the previous
one, which is closed with code 4001; this is what lets a client
reconnect past its own half-open socket. Two different consumers
pointed at one instance would keep closing each other. Run one instance
per consumer, or put the fan-out behind the one consumer (or use the
Redis output, where consumer groups do this). With
`output.allow_multiple_clients = true`, extra connections can attach
with `?mode=tail`: they receive entries, send no acks, and take nothing
over. Without `cursor`, a tail starts at the newest durable entry.

**Gaps.** If the next entry is not the one right after the client's
position, because retention removed entries in between, the server
first sends

```
{"gap": {"from": 1042, "to": 1500}}
```

where `from` is the client's position and `to` is the id of the entry
that follows. Everything between was dropped unread.

**Retention.** The outbox keeps `output.max_entries` entries (default
500,000). Entries the client has not acknowledged are kept beyond that,
up to `output.max_unacked_entries` (default 5,000,000, roughly 5 to
10 GB of disk); past that the oldest are dropped and the client gets a
`gap`.

**Durability.** An entry is sent only after it is durable on disk
(`state.flush_interval_ms`, default 100 ms), so nothing a client has
seen can disappear in a crash, and no id is ever reused for a different
entry.

Close codes: 1001 server shutting down, 4001 superseded by a newer
connection, 4400 bad client message, 4408 heartbeat timeout, 1011
internal error.

## Frames

| Frame | Result |
| --- | --- |
| `#commit`, `#identity`, `#account`, `#handle`, `#tombstone` | Published as an event |
| `#sync` | With `publisher.publish_sync`: published as a `sync` event. Otherwise a known skip: no stream entry, cursor still advances, `skipped_frames` counter |
| `#info`, error frames (`op == -1`) | Control signals; handled by the cursor and protocol-error policies |
| Anything else | Unknown: logged at WARN with its name, `unknown_frame_types` counter |

The split between "known skip" and "unknown" keeps routine frames out
of the warning logs while still surfacing new frame types the
protocol adds.

## Event JSON

```
commit_event := {
  "repo":   string,          // DID
  "commit": string,          // commit CID
  "rev":    string,          // TID
  "since":  string | null,   // rev of the repo's previous commit; null if absent
  "ops":    [operation],
  "time":   string,          // ISO 8601 UTC, millisecond precision
  "live":   true,            // always true on a commit (0.3.0)
  "_relay": string           // relay URL this event came from
}

operation := {
  "action":     "create" | "update" | "delete",
  "path":       string,        // "{collection}/{rkey}"
  "collection": string,        // the part of path before the first "/" (0.3.0)
  "rkey":       string,        // the part after it (0.3.0)
  "cid":        string | null, // null for deletes
  "record":     object | null  // decoded record; null for deletes
}

identity_event  := { "did": string, "handle": string | null, "_relay": string }
account_event   := { "did": string, "active": boolean, "status": string | null, "_relay": string }
handle_event    := { "did": string, "handle": string, "_relay": string }
tombstone_event := { "did": string, "_relay": string }

// publisher.publish_sync
sync_event      := { "did": string, "rev": string, "time": string | null, "_relay": string }

// publisher.publish_resume; no stream-level seq
resume_event := {
  "reason":         "outdated_cursor" | "no_saved_cursor" | "relay_seq_reset",
  "saved_cursor":   integer | null,  // relay's cursor before the loss; null if none
  "first_lost_seq": integer | null,  // first seq not published; null if unknown
  "continues_from": integer,         // seq of the first event after the loss
  "_relay":         string
}

// repos.mode = "tracked" with repos.backfill; no stream-level seq
backfill_event := {
  "repo":   string,          // DID
  "commit": string,          // CID of the commit the snapshot was taken at
  "rev":    string,          // rev of that commit
  "gen":    integer,         // which backfill attempt this is
  "chunk":  integer,         // 0-based within this gen
  "last":   boolean,         // true on the final chunk
  "ops":    [operation],     // every action is "create"
  "time":   string,          // when the repo was fetched
  "live":   false,
  "_relay": null
}

// on every entry above, as the last key
"_cap": { "v": 1, "caps": [string], "record_types": [string] }
```

### Fields added in 0.3.0

`live` on every commit, and `collection` and `rkey` on every operation,
are always present; they are not behind an option. A reader that
ignores unknown keys is unaffected, and nothing else about a `commit`
changed.

A delete is self-describing: `repo` on the commit, and `collection` and
`rkey` on the operation, name the record that went away.

`live` tells the two kinds of record-carrying entry apart: `true` on a
`commit` (something that just happened on the network), `false` on a
`backfill` (the state of a repo when it was fetched).

### `backfill`

When a repo is added in tracked mode with `repos.backfill = true`, its
existing records are fetched from its PDS and published as `backfill`
entries: one snapshot of the repo at commit `rev`, split into chunks of
about `repos.backfill_entry_bytes`. `filter.record_types` applies to
them as it does to live commits. An empty repo is one entry with
`"ops": []` and `"last": true`.

What a consumer can rely on, per repo:

1. The chunks of one `gen` arrive in order, `chunk` 0, 1, 2, … with no
   gaps, the final one with `"last": true`.
2. After the `last` chunk come the repo's live `commit` entries with a
   rev above the snapshot's `rev`, in firehose order. That includes the
   ones that arrived while the repo was being fetched; they were held
   back and are published after the snapshot (see [flushed
   entries](#flushed-entries)). Commits at or below the snapshot's rev
   are in the snapshot and are not published again.
3. No live commit that the relay delivered after the repo was added is
   lost.

So after `last`, the consumer has the complete repo at `rev`, and the
`since` → `rev` chain of the commits that follow starts there. To
reconcile an existing copy, delete local records of that repo that the
snapshot did not contain.

What a consumer must handle:

- **An attempt can stop short.** A `gen` whose `last` chunk never
  arrives was abandoned (a restart, a resync, a removal, a failure
  after some chunks). A later `gen` for the same repo starts again at
  chunk 0. Discard the partial one.
- **A newer `gen` always replaces an older one**, complete or not.
  Gens only go up for a repo, and all chunks of one gen come before any
  chunk of the next. Ignore `backfill` entries whose `gen` is lower
  than the highest seen for that repo.
- **A missing chunk number** within a gen means entries were lost on
  the way (for example, Redis trimmed them before they were read). The
  snapshot is incomplete; ask for a new one with `POST /repos/resync`.
- Records the snapshot could not include are skipped and counted, not
  fatal: a record block missing from the fetched repo, one that cannot
  be decoded, or one too large for `publisher.max_event_size_bytes`.

Order across repos is not promised: one repo's backfill and held-back
entries interleave with other repos' live events.

`MAXLEN` counts entries, not bytes. A backfill puts entries of up to
`backfill_entry_bytes` (default 512 KiB) on the stream, far larger than
a typical live event, so with the Redis output size Redis memory and
`max_stream_len` for backfill bursts, not only for the live rate.

### Flushed entries

Live events for a repo that is still being backfilled are held back and
published once its snapshot is complete. They are ordinary `commit`,
`identity`, `account`, `handle` and `tombstone` entries (and `sync`
with `publisher.publish_sync`), with `"live": true` on commits, except
that they have **no `seq`**: by the time they are published the relay's
cursor has long passed them. They keep their order within the repo.

### `_cap`

Every entry's `data` ends with `_cap`, which describes what this
consumer puts on the stream:

- `v`: the stamp's format version, currently 1.
- `caps`: the optional behaviours that are on, in this order:
  `"sync"` (`publisher.publish_sync`), `"resume"`
  (`publisher.publish_resume`), `"oplessFiltered"`
  (`filter.forward_opless_commits`), `"tracked"`
  (`repos.mode = "tracked"`), `"backfill"` (tracked mode with
  `repos.backfill`), `"verified"` (`verify.mode = "drop"`). Empty when
  none are.
- `record_types`: the filter's NSIDs, present only when the filter is
  non-empty.

Because every entry carries it, a reader can tell from any single
entry what to expect. An entry with no `_cap` comes from a version
before 0.2.0. A capability missing from `caps` means that behaviour is
off.

`"verified"` means every `commit` and `sync` on the stream passed the
checks described in [hardening.md](hardening.md#signature-verification),
and those that did not were left out. For a commit that is: it is
signed by the account's key, each operation on the stream is in the
tree the commit signs, and, when the relay's frame carried `prevData`
(since 0.4.0), the frame's operations are exactly the change from that
tree to the signed one. It does not mean the commit follows the last
one on the stream for that repo: a consumer checks that itself, with
`since` and `rev`. It is not stamped in `warn` mode, where failing
events are published too. `v` is still 1: it versions the stamp's own
layout, which has not changed.

### `resume`

A `resume` entry marks a point where events on one relay were not
published. Events with seqs in `[first_lost_seq, continues_from)` are
missing. It is published only at real loss points:

| `reason` | When | `saved_cursor` / `first_lost_seq` |
| --- | --- | --- |
| `outdated_cursor` | The relay rejected the cursor (`OutdatedCursor`) under `on_stale_cursor = "live_tip"` and continued from its oldest retained event | The cursor, and cursor + 1 |
| `no_saved_cursor` | A dial went out with no saved cursor, so the relay started at its live tip (first start, or failover to a relay with no cursor yet) | Usually null. Not null if events from an earlier connection were published before this dial's first event |
| `relay_seq_reset` | The replay guard accepted a relay sequence reset under `live_tip` (see [cursors-and-relays.md](cursors-and-relays.md#relay-sequence-resets)) | The old cursor, and the first seq dropped during the reset window |

The first two are held until the first event (or `#sync` / filtered
commit) on that relay that moves its cursor forward, and published
just before it. Frames at or below the cursor, such as the overlap
after an ordinary reconnect, are dropped by the replay guard and never
trigger one. If that first event is the very next seq after the
cursor, nothing was lost and no `resume` is published.

A `resume` entry does not move the cursor; the event after it does.
After a crash between the two, the same loss is reported again on
restart. A `no_saved_cursor` resume can also repeat while a relay is
being redialled before anything has been published. Treat repeats as
the same loss.

Encoding rules:

- CIDs are written as base32-lower multibase strings (`bafyrei…`).
  ATProto allows only CIDv1 on the wire; proto-blue rejects anything
  else, which shows up as a decode error rather than a silent
  conversion. A sample of 79,651 CIDs from 1,000 captured frames was
  100% CIDv1.
- Byte fields are lowercase hex with no `0x` prefix.
- Null fields are written as `null`, never omitted.
- `_relay` is always present, even with a single relay. Credentials
  are stripped from it (see [hardening.md](hardening.md)). It is a
  string on every entry except `backfill`, where it is `null`: a
  snapshot comes from the repo's PDS, not from a relay.
- Records keep their DAG-CBOR field order.
- Records with an unknown `$type` pass through as plain JSON with
  `$type` preserved, and increment `unknown_type_count`. They are never
  rejected.

### Size limit

Events larger than `publisher.max_event_size_bytes` (default 1 MiB)
are handled by `publisher.on_oversize`: `skip_with_log` (default)
drops the event, logs at WARN and moves the cursor past it;
`fail_hard` exits non-zero. Either way `oversize_events` is counted.

## Filtering

`filter.record_types` is a list of NSIDs such as
`["app.bsky.feed.post"]`. Commit operations in other collections are
dropped. An empty list publishes everything. Non-record events
(identity, account, handle, tombstone, sync) always pass. The same
filter selects the records of a `backfill`.

With `repos.mode = "tracked"`, a second filter runs first: every event
whose DID is not tracked is dropped, whatever its type (`repo` for a
commit, `did` for the others). The cursor still moves past it.

A commit whose operations all filter out is dropped, and its seq still
moves the cursor. With `filter.forward_opless_commits`, it is
published instead as an ordinary `commit` entry with `"ops": []`
(`repo`, `commit`, `rev`, `since` and `time` intact), so a consumer
following each repo's `since` → `rev` chain sees every link.

## Metrics

Metrics are structured log lines under the target
`horizon_firehose::metrics`, identified by an `event_type` field.

**`startup_metrics`** (once). Only fields on a fixed allowlist are
included, so new config fields cannot leak into logs by accident:
`config_version`, `consumer_version`, `relay_primary`,
`relay_fallbacks`, `redis_url_host` (host only, never the full URL),
`max_stream_len`, `filter_nsid_count`, `tls_custom_ca_loaded`, `cap`
(the `_cap` stamp every entry will carry), and since 0.3.0
`output_kind`, `repos_mode`, `verify_mode`, `server_bind` (null when
the HTTP server does not run; the token is never logged) and
`tracked_repos` (null outside tracked mode). `redis_url_host` and
`max_stream_len` are null with the WebSocket output.

**`resume_published`** (INFO, once per `resume` entry): `relay`,
`reason`, `saved_cursor`, `first_lost_seq`, `continues_from`, with the
values the entry carries, written the same way: `reason` is
`no_saved_cursor`, `outdated_cursor` or `relay_seq_reset`, and
`saved_cursor` and `first_lost_seq` are a number or `null`.

**`periodic_metrics`** (every 10 seconds):

| Field | Meaning |
| --- | --- |
| `window_seconds` | Length of the window |
| `events_in_window`, `events_per_sec_in_window`, `bytes_in_window` | Throughput |
| `decode_errors_in_window`, `redis_errors_in_window` | Errors |
| `relay_reconnects_in_window`, `total_reconnects_since_start`, `reconnects_last_hour` | Connection churn |
| `unknown_type_count_in_window`, `unknown_frame_types_in_window`, `skipped_frames_in_window`, `oversize_events_in_window` | Frame handling |
| `replayed_events_dropped_in_window`, `relay_seq_resets_in_window` | Replay guard |
| `active_relay` | Relay in use |
| `channel_depths` | Items queued in `ws_to_decoder`, `decoder_to_router`, `router_to_publisher`; `null` means that channel is draining after its producer exited |
| `cursor_ages_seconds` | Per relay: seconds since its cursor last moved. An object, not one number, so a stale fallback is not hidden behind a healthy primary |
| `oldest_event_age_seconds` | Age of the oldest entry in the stream; `null` if empty or unreadable |
| `redis_healthy` | Whether the last Redis read succeeded |
| `uptime_seconds` | Process uptime |

With the WebSocket output, the fields named after Redis describe the
outbox instead: `redis_errors_in_window` counts failed outbox writes,
`redis_healthy` says whether the state store could be read, and
`oldest_event_age_seconds` is the age of the oldest retained entry.

The optional features each add one field, present only while the
feature is on. A configuration that uses none of them emits exactly the
fields above. Each of the four is a JSON object written as a string,
like `channel_depths`.

**`repos`** (`repos.mode = "tracked"`):

| Key | Meaning |
| --- | --- |
| `tracked_repos` | Repos tracked |
| `repos_by_state` | Count per state: `pending`, `backfilling`, `active`, `error`, `desynced` (all five always listed) |
| `repos_by_error_reason` | Repos in `error`, per reason (see [deployment.md](../deployment.md#repo-states)). `car_too_large` counts repos that wait for a larger `repos.max_car_bytes` or a resync |
| `gate_buffered_events` | Live events currently held back for repos being backfilled (none for a `car_too_large` repo, whose events are skipped) |
| `gate_buffer_overflows_in_window` | Repos whose backfill started over because too many events were held back |
| `repo_resets_in_window` | Backfills started over, per cause: `resync`, `overflow`, `sync`, `unverifiable`, `desynced_wake` |

The counts in `repos` are refreshed about once a second (every five
seconds above 50,000 tracked repos), so they can trail the admin API by
that much.

**`backfill`** (tracked mode with `repos.backfill`):

| Key | Meaning |
| --- | --- |
| `backfills_completed_in_window` | Snapshots published in full |
| `backfill_records_in_window` | Records published in `backfill` entries |
| `backfill_missing_records_in_window` | Records listed in a repo whose block was not in the fetched data |
| `backfill_bad_records_in_window` | Records that could not be decoded |

**`verify`** (`verify.mode` is `warn` or `drop`):

| Key | Meaning |
| --- | --- |
| `signature_failures_in_window` | Commits, syncs and snapshots that failed verification on the signature, the commit, or (for a commit without `prevData`) an operation against the signed tree (published anyway in `warn`, left out in `drop`) |
| `inversion_failures_in_window` | Since 0.4.0. Commits with `prevData` whose signature verified and whose operations are not exactly the change from `prevData` to the signed tree, or are malformed (published anyway in `warn`, left out in `drop`). Not included in `signature_failures_in_window` |
| `op_proof_incomplete_in_window` | Commits that verified by signature but carried too little of the tree to check every operation, or to undo every operation back to `prevData` |
| `resolution_failures_in_window` | Events whose signing key could not be obtained |
| `unverifiable_dropped_in_window` | Of those, events left out of the stream in `drop` mode with nothing to recover them (see [hardening.md](hardening.md#signature-verification)) |

**`outbox`** (`output.kind = "websocket"`):

| Key | Meaning |
| --- | --- |
| `outbox_depth` | Entries retained |
| `outbox_unacked` | Retained entries the client has not acknowledged |
| `outbox_durable_lag` | Entries written but not yet durable (and so not yet sent) |
| `ws_clients` | Connections open |
| `ws_takeovers_in_window` | Times a new connection replaced the acknowledging one |

`outbox_depth` and `outbox_unacked` are `null` on a tick where the
state store could not be read.

**`did_cache_entries`** (a number; present whenever DIDs are resolved,
that is with verification on or with backfill): DID documents held in
memory, at most `verify.did_cache_max_entries`.

In tracked mode, `#sync` frames are handed to the tracked-repo stage
instead of being skipped by the decoder, so they are not part of
`skipped_frames_in_window` there.

**`shutdown_metrics`** (once, on clean shutdown): `uptime_seconds`,
`total_events_published`, `total_decode_errors`, `total_redis_errors`,
`total_reconnects`, `total_replayed_events_dropped`,
`total_relay_seq_resets`, `final_cursor_per_relay`.

Other counters that appear in logs: `decoder_panics_total` and
`decoder_circuit_opens_total` (see [hardening.md](hardening.md)).

Other events worth knowing, all under the same target:

| `event_type` | Level | Meaning |
| --- | --- | --- |
| `state_store_opened`, `state_store_closed` | INFO | The state store was opened (with whether the previous run shut down cleanly), and closed cleanly |
| `server_started` | INFO | The HTTP server is listening |
| `tracked_repos_loaded` | INFO | Tracked repos at startup, and how many came from `repos.dids` |
| `backfill_completed` | INFO | One repo's snapshot was published |
| `backfill_failed` | WARN | One repo's backfill failed: `reason`, the `state` it is left in (`error` or `desynced`), `attempts`, and `retry_in_secs`. A repo that was too large (`car_too_large`) is not retried on a timer; its line has `max_car_bytes` (the limit it exceeded) in place of `retry_in_secs` |
| `parked_repos_requeued` | INFO | At startup: repos that had been too large are tried again, because `repos.max_car_bytes` was raised or no limit was recorded for them |
| `backfill_job_panicked` | ERROR | A backfill hit a bug or hostile data; the repo is retried and the worker carries on |
| `backfill_crashed_attempt`, `backfill_suspected_crash` | WARN | After an unclean exit: a repo was being parsed when the process died; at the third time it is set aside |
| `gate_buffer_overflow` | WARN | Too many events were held back for a repo; its backfill starts over |
| `verification_failed` | WARN | An event failed verification |
| `verification_unresolvable` | WARN | An event's signing key could not be obtained |
| `ws_client_connected`, `ws_client_disconnected`, `ws_client_superseded` | INFO, INFO, WARN | Stream connections. `mode` is `ack` or `tail`; `cursor` and `close_code` are a number or `null` |
| `repo_gate_stopped_undrained`, `verifier_stopped_undrained` | INFO | Shutdown began while the output was not taking events; see [architecture.md](architecture.md#shutdown) |
| `final_cursor_save_timed_out` | ERROR | The cursor save at shutdown got no answer within 3 seconds and was given up; the next start replays from the last periodic save |
