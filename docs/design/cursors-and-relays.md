# Cursors and relays

## What the cursor means

A firehose cursor is the sequence number (`seq`) to resume from. In
horizon-firehose the cursor for a relay is **the last seq that was
written to the output, or deliberately skipped**. It is never the last
seq read from the socket.

This page describes cursors as they work with the Redis output. What
differs with the WebSocket output and with tracked repos is in
[the last two sections](#cursors-with-the-websocket-output).

That distinction is what prevents gaps. If the process crashes with
events still in its channels, the saved cursor does not cover them,
so the relay sends them again on restart.

Cursors are stored per relay, at
`firehose:cursor:{base64url-no-pad(relay_url)}`, because each relay
numbers its own sequence. Using one relay's seq against another would
silently skip or replay events. A relay with no saved cursor starts
at live tip, and the gap is logged at WARN.

A cursor value in Redis that is not a valid unsigned integer stops
startup with an error that names the key and shows how to inspect,
repair, or delete it. The consumer does not quietly fall back to live
tip.

## Cursor ownership

The publisher is the only writer of the in-memory cursor.

An earlier version let the decoder advance the cursor itself when it
saw a `#sync` frame, since those produce nothing to publish. Review
found the flaw: the decoder runs ahead of the publisher by up to two
full channels. Moving the cursor at decode time could move it past
commits that were still queued. A crash at that moment, or a shutdown
while Redis was down, would save the cursor past events that were
never written.

The fix sends skips through the same channels as events, as
`PublishOp::Skip { relay, seq }` next to `PublishOp::Publish(event,
seq)`. The publisher handles them in order, so any commit queued
before a skip has been written before the cursor moves past the skip.
Tests cover the exact case: with `commit@100`, `skip@101`,
`commit@102` queued and the first XADD blocked, the cursor stays unset,
and once unblocked it moves 100 → 101 → 102.

Three kinds of frame travel as skips: `#sync` when
`publisher.publish_sync` is off, oversize events under
`skip_with_log`, and, since 0.2.0, commits the record filter dropped
entirely. Before 0.2.0 a fully filtered commit sent nothing on, so with
a narrow filter the cursor lagged and a restart re-read those commits.

Cursor advances are forward-only.

## Relay selection and failover

The supervisor tracks, per relay: last failure time, consecutive
failures, cooldown expiry, and last cursor.

It picks a relay like this:

1. The primary, unless it is in cooldown.
2. Otherwise the first fallback, in config order, that is not in
   cooldown.
3. If every relay is in cooldown, the one whose cooldown ends soonest.

A relay goes into cooldown (`failover_cooldown_seconds`, default 600)
after `failover_threshold` consecutive failures (default 5). A
connection that stays up for 60 seconds and publishes at least 10
events resets that relay's failure count. This keeps the consumer from
bouncing back to a primary that is still broken.

## Reconnects inside the SDK

proto-blue's `WebSocketKeepAlive` reconnects on its own. Two settings
control it:

- **`per_recv_timeout`** (60 s). If a relay sends nothing for this
  long the SDK drops the connection and reconnects. The firehose is a
  constant stream, so a minute of silence means something is wrong.
- **`max_reconnect_attempts`** (5). After this many consecutive failed
  connection attempts, the SDK returns `ReconnectExhausted`. The
  supervisor then puts that relay straight into cooldown and moves to
  the next one.

The counter is for failed *connections*, not timeouts. A relay that
accepts connections but then sends nothing keeps reconnecting. If
what it sends is garbage, the decoder's circuit breaker (see
[hardening.md](hardening.md)) forces the same cooldown-and-failover
path.

## Every dial uses the current cursor

The SDK calls a URL function (`WebSocketKeepAlive::with_url_fn`) on the
first dial and on every internal reconnect. That function reads the
publisher's current cursor and appends `?cursor=N`. Every connection,
whether the supervisor or the SDK opened it, resumes from the last
confirmed write. Each dial is logged as `dialling relay` with its
`connect_url`.

**Why this matters (October 2026).** Originally the supervisor built
the URL once, with the cursor as it was at connect time, and gave the
SDK that fixed string. In production, two relays stalled at the same
time. The SDK's internal reconnects re-dialled the old URL, whose
cursor was 21 and 27 hours stale. Each relay replayed that whole span,
roughly 32 and 36 million events, at about 8,000 events per second.
The shared stream's length cap was far smaller than that, so the
downstream consumer kept hitting trim gaps for over an hour.

Turning the SDK's reconnects off and letting the supervisor redial was
considered and rejected. With a zero reconnect budget, the first stall
would come back as `ReconnectExhausted`, and the supervisor would put a
healthy primary into cooldown over a single stall. Passing a URL
function keeps the backoff, reconnect budget and failover behaviour
unchanged.

The regression test is
`ws_reader::tests::reconnect_after_stall_uses_latest_saved_cursor`: a
silent mock relay records each handshake's query string while the
cursor advances between dials. On the old code it sees two dials with
the same stale cursor.

## Replay guard

A second line of defence sits in the publisher. Before each XADD, an
event whose `seq` is **at or below** the cursor already published for
its relay is dropped instead of written.

- The comparison uses that relay's own cursor. A relay with no cursor
  yet is never guarded.
- Equal is dropped: the cursor is the last written seq, so an equal
  seq is already in the stream.
- There is no race, because the publisher is the only cursor writer.
- After any reconnect, a few thousand drops are normal. Frames from
  the old connection that were still in the channels overlap with the
  start of the new connection.

Observability:

- counter `replayed_events_dropped` (`replayed_events_dropped_in_window`
  in periodic metrics, `total_replayed_events_dropped` at shutdown);
- one WARN `replay_drop_started` when a run of drops begins (relay,
  first dropped seq, cursor);
- one INFO `replay_drop_ended` when the relay moves past the cursor
  (count, first and last seq, duration).

### Relay sequence resets

A relay that is rebuilt and restarts its numbering sends live events
with seqs below the saved cursor. Dropping them forever would be a
silent outage. So if drops continue for
`cursor.relay_reset_after_seconds` (default 600) without any event
moving that relay's cursor forward, the guard treats it as a reset,
counts `relay_seq_resets`, and applies `on_stale_cursor`:

- **`live_tip`**: logs WARN `relay_seq_reset`, moves the cursor back to
  just below the current seq, and resumes publishing. Events dropped
  during the window are lost, which is what `live_tip` already means
  when a relay rejects a cursor. With `publisher.publish_resume`, a
  `resume` entry (`relay_seq_reset`) is published at the rebase.
- **`exit`**: logs ERROR `policy_exit` with a reason that names the
  cursor key and the `redis-cli DEL` command to clear it, then runs
  the normal shutdown and exits non-zero. A relay that really did reset
  will cause the same exit after every restart until the key is
  deleted, which makes the problem visible.

A false positive needs a relay that ignores `?cursor=` and replays more
than `relay_reset_after_seconds` of history. Under `exit` the process
restarts and redials with the saved cursor; under `live_tip` the rest
of the replay is republished as duplicates. Both recover without help,
which an endless silent drop would not.

## Protocol error frames

- `#info` with `OutdatedCursor`: handled by `on_stale_cursor`
  (`live_tip` by default, or `exit`). Under `live_tip` nothing
  reconnects: the relay keeps streaming on the same connection from the
  oldest event it still has, and everything between the cursor and that
  event is lost.
- Any other error frame: logged at ERROR and handled by
  `on_protocol_error` (`reconnect_from_live_tip` by default, or
  `exit`).

## Reporting loss: `resume` entries

With `publisher.publish_resume`, each point where events were lost is
published on the stream as a `resume` entry, so a consumer can record
the gap instead of inferring it. There are three: a stale cursor under
`live_tip`, a dial with no saved cursor, and an accepted relay
sequence reset.

They follow the same ordering rules as the cursor:

- **In-band markers.** The decoder sends `PublishOp::Resume` through
  the pipeline when it sees `OutdatedCursor`. For a dial with no saved
  cursor, the ws_reader's URL function flags the dial, and the reader
  sends a marker ahead of that connection's first frame. So a marker is
  always behind the previous connection's events and ahead of the new
  ones.
- **Published at the first forward op.** The publisher holds the
  marker until the next op that moves that relay's cursor forward, and
  XADDs the `resume` just before it, with `continues_from` = its seq.
  Frames the replay guard drops never trigger it, so the overlap after
  an ordinary reconnect never produces one.
- **No seq, no cursor move.** The entry has no stream-level `seq` and
  does not touch the cursor; the event after it does. A crash in
  between reports the same loss again on restart, rather than losing
  the report.

The entry format is in [event-format.md](event-format.md#resume).

## Duplicates

The design favours at-least-once delivery. A crash between an XADD
and the next cursor save (at most `save_interval_seconds` of drift),
or a forced exit mid-retry, can re-publish a few events on restart.
Downstream consumers should treat writes as idempotent.

## Cursors with the WebSocket output

With `output.kind = "websocket"` there is no Redis. Cursors live in the
state store (`[state] dir`), under the same key strings.

- Each published entry is written to the outbox **in the same
  transaction** as the cursor that covers it. After a crash the stored
  cursor is exact for everything published: the replay guard has
  nothing to drop and nothing is published twice. The cursor can trail
  only by frames that produced no entry (skips), which replay
  harmlessly.
- Those transactions are made durable in groups, every
  `state.flush_interval_ms`. A crash can lose the last few entries
  together with their cursor moves, so the relay sends exactly those
  frames again and they are published again under the same ids. A
  client is only ever sent entries that are already durable, so it
  never sees one of the lost ones.
- Stored cursors only move forward, with one exception: an accepted
  relay sequence reset (see above) writes the lower cursor durably
  before the next event is published. Otherwise every restart would go
  back to the old, higher cursor and repeat the reset window.
- `on_stale_cursor = "exit"` names a different remedy here. There is no
  Redis key to delete; stop the process and run

  ```sh
  horizon-firehose state reset-cursor --relay <relay url>
  ```

  which deletes that relay's cursor from the state store, so the next
  start resumes it from the live tip. It refuses to run while the
  consumer has the store open.

Separate from the relay cursors, the WebSocket output keeps one
**acknowledged position**: the id of the last outbox entry the client
confirmed. It decides where a reconnecting client resumes and what
retention may drop; see
[event-format.md](event-format.md#websocket-stream).

## Cursors with tracked repos

In tracked mode a live event for a repo that is still being backfilled
is not published when it arrives. It is stored in the state store, and
the cursor moves past it. That is only safe if a saved cursor never
covers an event whose stored copy could still be lost, and two rules
make it so:

1. The skip that moves the cursor is sent on only after the event's
   copy has been written to the state store.
2. Every cursor save, in either output mode, first makes the state
   store durable and only then writes the cursor: snapshot the
   cursors, sync the store, write the cursors. If the sync fails,
   no cursor is written.

A crash between an event's arrival and the next save therefore replays
that event from the relay. If its stored copy did survive, the replay
is recognised and not stored twice: a commit by its rev, any other
event by its relay and seq.

In Redis mode this means cursors are in Redis while the tracked repos
and their held-back events are in the state store. Keep both. Losing
the state store loses the tracked list (apart from `repos.dids`) and
the held-back events; repos that are added again are backfilled afresh,
which also covers what had been held back. Losing Redis loses the
cursors, and each relay resumes from its live tip.
