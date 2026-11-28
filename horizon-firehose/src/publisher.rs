//! Phase 4: Redis stream publisher.
//!
//! Takes filtered `(Event, seq)` pairs from the router, serializes each
//! to JSON, XADDs to Redis with MAXLEN trimming, and advances the
//! cursor tracker on confirmed success.
//!
//! # Cursor-advance invariant (DESIGN.md §3)
//!
//! The cursor is **only** advanced after a confirmed XADD. A crash or
//! panic between "decoded an event" and "Redis acknowledged the XADD"
//! must not advance the cursor — otherwise restart would skip an event
//! that never made it downstream. This is the load-bearing line in
//! Phase 4 and the reason for the retry loop below.
//!
//! # Retry policy (DESIGN.md §3 "Redis disconnect")
//!
//! On Redis error:
//! - Exponential backoff: start at `retry_initial`, double each attempt,
//!   cap at `retry_max` (30 s per §3).
//! - Never drop the event, never advance the cursor. Events pile up in
//!   the input channel, backpressuring the decoder → ws_reader →
//!   eventually the relay (slow-reader disconnect), which is the
//!   correct global behaviour.
//! - A WARN is emitted every `retry_warn_interval` with total downtime
//!   so operators can alert without being spammed per-retry.
//! - Shutdown (`shutdown_rx` flip) breaks out of the retry loop
//!   immediately, whether it is sleeping between attempts or waiting
//!   on a write that has not returned, and the task exits with the
//!   current stats. The outstanding event is lost from the publisher's
//!   POV but the cursor is still correct — it reflects only XADDed
//!   events.
//!
//! # Oversize policy (DESIGN.md §3 "Oversized events")
//!
//! If the serialised JSON exceeds `max_event_size_bytes`:
//! - `skip_with_log`: WARN with repo+seq+size, increment counter, drop.
//!   Cursor does **advance** past the event — we know what seq it was,
//!   the operator has decided this event isn't worth delivering, and
//!   *not* advancing would leave us permanently stuck on replay.
//! - `fail_hard`: ERROR, stop the task, return an error from the run
//!   loop. The main-task coordinator propagates it and exits non-zero.
//!
//! # Replay guard (2026-10-22)
//!
//! Before anything else, an event whose seq is at or below its
//! relay's published cursor is dropped and counted rather than
//! XADDed; a long run of such drops is handled as a relay sequence
//! reset per `on_stale_cursor`. See [`ReplayGuard`].
//!
//! # Resume entries (0.2.0, `publisher.publish_resume`)
//!
//! A `resume` entry marks a point where events were lost on one relay:
//! the relay rejected the cursor (`OutdatedCursor` under `live_tip`), a
//! dial went out with no saved cursor, or the replay guard rebased on a
//! relay sequence reset. The first two arrive as in-band
//! [`PublishOp::Resume`] markers and stay pending until the first op
//! for that relay that moves its cursor forward (a published event or
//! a forward skip). The entry is XADDed just before that op, with
//! `continues_from` = its seq. Ops the replay guard drops never trigger
//! it. The reset case is emitted at the rebase itself. A resume entry
//! has no stream-level `seq` and does not move the cursor; the op after
//! it does, so a crash in between repeats the resume, never loses it.
//!
//! # `_cap`
//!
//! Every entry's `data` ends with `"_cap":{…}`
//! ([`crate::event::Capabilities`]), computed once at startup.
//!
//! # Two inputs (0.3.0, tracked repos with backfill)
//!
//! Besides the pipeline channel the publisher can be given a
//! **backfill channel** ([`BackfillInput`]), on which the backfill
//! workers send repo snapshots as ready-serialised `backfill` entries
//! ([`BackfillOp::Entry`]). The select prefers the pipeline, but after
//! every `repos.backfill_share` pipeline items it takes one backfill
//! item first if one is ready, so a large backfill cannot starve live
//! publishing and live traffic cannot starve a backfill.
//!
//! Three kinds of entry are written with no stream-level `seq` and
//! touch no cursor, no replay guard and no pending resume marker:
//! `resume`, `backfill`, and **flushed** events
//! ([`PublishOp::Flushed`]): live events the repo gate held back during
//! a backfill. The cursor passed their seqs when they were buffered.
//! The oversize check still applies to them, on a path that moves no
//! cursor.
//!
//! A **barrier** ([`PublishOp::Barrier`], [`BackfillOp::Barrier`]) is
//! answered when the publisher reaches it, which is after everything
//! sent before it on the same channel has been written. If the
//! publisher goes away first the sender is dropped, and the waiting
//! side sees an error.
//!
//! At the shutdown signal ([`BackfillInput::stop`]) the publisher drops
//! the backfill channel, with whatever is queued in it, and goes on
//! draining the pipeline. Its exit never waits for a worker.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use thiserror::Error;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tracing::{debug, error, info, warn};

use crate::backend::{BackendError, StreamBackend};
use crate::config::{OversizePolicy, StaleCursorPolicy};
use crate::cursor::{Cursors, cursor_key};
use crate::decoder::PolicyExit;
use crate::event::{BackfillEvent, Capabilities, Event, ResumeEvent, ResumeReason};
use crate::metrics::{Metrics, json_or_null};

/// In-band pipeline message — the single item type on every channel
/// between decoder / router / publisher. Phase 8.5 review finding 1.1:
/// previously the decoder advanced the shared in-memory cursor
/// directly whenever a `#sync` frame arrived. That moved the cursor
/// past buffered commits still in flight, violating the DESIGN.md §3
/// "cursor = last XADDed seq" invariant and silently losing events
/// on hard crashes or graceful-shutdown-with-Redis-down. The fix:
/// route skip-advances as an in-band [`PublishOp::Skip`] through the
/// same channel that carries events. The publisher — already the
/// XADD-success-advances-cursor writer — becomes the *sole* cursor
/// writer, so advance ordering matches XADD ordering by construction.
#[derive(Debug)]
pub enum PublishOp {
    /// Publish `event` to Redis, advance the cursor on XADD success.
    Publish(Event, u64),
    /// Advance the cursor without publishing anything. Used for
    /// frames the decoder classified as `Skipped` (e.g. `#sync`) —
    /// they advance the firehose position but have no Redis
    /// representation.
    Skip { relay: String, seq: u64 },
    /// Events were lost on `relay` before the ops that follow. Held
    /// until the next op that moves the relay's cursor forward, then
    /// published as a `resume` entry ahead of it. Only sent with
    /// `publisher.publish_resume`.
    Resume { relay: String, reason: ResumeReason },
    /// A live event the repo gate held back while its repo was being
    /// backfilled, released at activation. Published with no
    /// stream-level `seq`; moves no cursor (the cursor passed its seq
    /// when it was buffered) and is exempt from the replay guard.
    Flushed(Event),
    /// Answered when the publisher reaches it: everything sent before
    /// it on this channel has been written. Dropped unanswered if the
    /// publisher exits first.
    Barrier(oneshot::Sender<()>),
    /// An event the verifier could not check (its DID did not resolve)
    /// under `verify.mode = "drop"` in tracked mode. Consumed by the
    /// repo gate, which resets the repo. If one reaches the publisher
    /// anyway it only moves the cursor.
    Unverifiable(Event, u64),
    /// A commit or sync on its way to the verifier, with the blocks its
    /// frame carried. Made by the decoder when `verify.mode` is not
    /// `off`, routed like a `Publish`, and consumed by the verifier,
    /// which sends a `Publish`, a `Skip` or an `Unverifiable` in its
    /// place. The blocks never go further than the verifier. If one
    /// reaches the publisher anyway, nothing checked it: it is not
    /// published, and only moves the cursor.
    Verify(Event, u64, Box<crate::verify::Proof>),
}

/// One item on the backfill channel.
#[derive(Debug)]
pub enum BackfillOp {
    /// One `backfill` entry, ready to write.
    Entry(BackfillEntry),
    /// Answered once every earlier item on the backfill channel has
    /// been written. Dropped unanswered if the publisher has stopped
    /// reading the channel.
    Barrier(oneshot::Sender<()>),
}

/// A serialised `backfill` entry ([`crate::event::BackfillEvent`] with
/// `_cap`), plus what the logs need.
#[derive(Debug)]
pub struct BackfillEntry {
    pub repo: String,
    pub generation: u64,
    pub chunk: u64,
    pub data: Vec<u8>,
}

/// The publisher's second input.
pub struct BackfillInput {
    pub rx: mpsc::Receiver<BackfillOp>,
    /// `repos.backfill_share`: pipeline items per backfill item when
    /// both are ready.
    pub share: u32,
    /// The process-wide shutdown signal. When it flips the publisher
    /// drops `rx`.
    pub stop: watch::Receiver<bool>,
}

/// Capacity of the backfill channel. Small: a queued entry is up to
/// `repos.backfill_entry_bytes` of memory, and backpressure here is
/// what paces the workers.
pub const BACKFILL_CHANNEL: usize = 16;

/// The backfill channel.
pub fn backfill_channel() -> (mpsc::Sender<BackfillOp>, mpsc::Receiver<BackfillOp>) {
    mpsc::channel(BACKFILL_CHANNEL)
}

/// Where the replay guard sends a policy exit: the same coordinator
/// channel the decoder uses for `on_stale_cursor = "exit"`, plus the
/// global shutdown watch.
#[derive(Debug, Clone)]
pub struct PolicyExitSink {
    pub policy_exit_tx: mpsc::UnboundedSender<PolicyExit>,
    pub shutdown_tx: watch::Sender<bool>,
}

#[derive(Debug, Clone)]
pub struct PublisherOptions {
    pub stream_key: String,
    pub max_stream_len: u64,
    pub max_event_size_bytes: u64,
    pub on_oversize: OversizePolicy,
    pub retry_initial: Duration,
    pub retry_max: Duration,
    /// How often to re-log a warning while Redis is down.
    pub retry_warn_interval: Duration,
    /// Replay guard: how long a run of seq ≤ cursor drops may last,
    /// with no event advancing that relay's cursor, before the relay
    /// is treated as having reset its sequence. Config:
    /// `cursor.relay_reset_after_seconds`.
    pub relay_reset_after: Duration,
    /// Replay guard: what to do on a suspected relay sequence reset.
    /// Config: `cursor.on_stale_cursor`.
    pub on_stale_cursor: StaleCursorPolicy,
    /// Replay guard: where an `Exit` goes. `None` (unit tests) logs
    /// the reset and keeps dropping.
    pub policy_exit: Option<PolicyExitSink>,
    /// `"_cap":{…}` appended to every entry's `data`
    /// ([`Capabilities::field_bytes`]).
    pub cap_field: Vec<u8>,
    /// `publisher.publish_resume`: emit a `resume` entry when the
    /// replay guard rebases on a relay sequence reset. (The other two
    /// loss points arrive as [`PublishOp::Resume`] markers, which are
    /// only sent when this is on.)
    pub publish_resume: bool,
    /// Where relay cursors are stored, for the remediation text of an
    /// `on_stale_cursor = "exit"`.
    pub cursor_store: CursorStore,
}

/// Where relay cursors are persisted. Decides which command an
/// operator is pointed at to drop a cursor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CursorStore {
    /// Redis keys (`output.kind = "redis"`).
    #[default]
    Redis,
    /// The state store (`output.kind = "websocket"`).
    StateStore,
}

impl CursorStore {
    /// How to delete the stored cursor of `relay` so it resumes from
    /// its live tip.
    pub fn reset_instruction(self, relay: &str) -> String {
        match self {
            CursorStore::Redis => format!(
                "delete the cursor key to resume from its live tip: \
                 redis-cli -u \"$REDIS_URL\" DEL {}",
                cursor_key(relay)
            ),
            CursorStore::StateStore => format!(
                "stop the process and delete the stored cursor to resume from its live tip: \
                 horizon-firehose state reset-cursor --relay {relay}"
            ),
        }
    }
}

impl PublisherOptions {
    /// Default retry knobs per DESIGN.md §3 "Redis disconnect".
    pub fn with_defaults(
        stream_key: impl Into<String>,
        max_stream_len: u64,
        max_event_size_bytes: u64,
        on_oversize: OversizePolicy,
    ) -> Self {
        Self {
            stream_key: stream_key.into(),
            max_stream_len,
            max_event_size_bytes,
            on_oversize,
            retry_initial: Duration::from_millis(500),
            retry_max: Duration::from_secs(30),
            retry_warn_interval: Duration::from_secs(30),
            relay_reset_after: Duration::from_secs(600),
            on_stale_cursor: StaleCursorPolicy::LiveTip,
            policy_exit: None,
            cap_field: Capabilities::default().field_bytes(),
            publish_resume: false,
            cursor_store: CursorStore::Redis,
        }
    }
}

#[derive(Debug, Error)]
pub enum PublisherError {
    #[error(
        "oversize event with seq={seq}, size={size} bytes exceeded max {max} — policy fail_hard"
    )]
    OversizeFailHard { seq: u64, size: u64, max: u64 },

    #[error("event serialization failed for seq={seq}: {source}")]
    Serialize {
        seq: u64,
        #[source]
        source: serde_json::Error,
    },

    /// An entry with no stream-level seq (`kind` is `backfill` or
    /// `flushed`) exceeded the size limit under `fail_hard`.
    #[error(
        "oversize {kind} entry for {repo}, size={size} bytes exceeded max {max} — policy fail_hard"
    )]
    UnsequencedOversizeFailHard {
        kind: &'static str,
        repo: String,
        size: u64,
        max: u64,
    },
}

#[derive(Debug, Default, Clone, Copy)]
pub struct PublisherStats {
    pub events_in: u64,
    pub events_published: u64,
    pub events_oversize_skipped: u64,
    pub redis_errors: u64,
    pub total_retry_wait: Duration,
    /// Phase 8.5 review finding 1.1: `PublishOp::Skip` ops processed.
    /// These advanced the cursor without XADDing anything — e.g.
    /// `#sync` frames the decoder forwarded.
    pub skip_advances: u64,
    /// 2026-10-22 replay guard: events not XADDed because their seq
    /// was at or below the cursor already published for their relay.
    pub replayed_dropped: u64,
    /// `resume` entries XADDed.
    pub resumes_published: u64,
    /// Flushed events XADDed ([`PublishOp::Flushed`]).
    pub flushed_published: u64,
    /// `backfill` entries XADDed.
    pub backfill_entries_published: u64,
    /// Barriers answered, on either channel.
    pub barriers_answered: u64,
    /// Phase 8.5 follow-up finding 4.10: true when `join`/`shutdown`
    /// surfaced a `JoinError` (the task panicked). In that case the
    /// numeric fields above are `Default` — the actual pre-panic
    /// counts are lost with the task's local state. Main's outer
    /// coordinator still detects the panic via the handle's
    /// `JoinHandle` in its `select!`, so fault reporting + non-zero
    /// exit still work; this flag is for `shutdown_metrics`
    /// accuracy so operators don't misread "zero events published"
    /// as a clean but silent session.
    pub task_panicked: bool,
}

/// Handle to the spawned publisher task.
pub struct PublisherHandle {
    pub(crate) task: JoinHandle<Result<PublisherStats, PublisherError>>,
    shutdown_tx: watch::Sender<bool>,
}

impl PublisherHandle {
    /// Wait for the publisher task to exit on its own, **without**
    /// signalling shutdown. Use this on the clean-exit path: the
    /// caller has (or will) drop the input sender, the task will
    /// drain any pending events, any mid-flight retries will resolve
    /// via eventual Redis recovery, and the task exits naturally when
    /// `input.recv()` returns `None`.
    pub async fn join(self) -> Result<PublisherStats, PublisherError> {
        // Keep `shutdown_tx` alive through the await. Dropping it
        // would cause `watch::Receiver::changed()` inside the retry
        // loop to return `Err(_)` — which `tokio::select!` treats as
        // a ready branch and exits the retry prematurely, leaking
        // an unpublished event just like an explicit shutdown would.
        let _keepalive = self.shutdown_tx;
        match self.task.await {
            Ok(r) => r,
            Err(_join_err) => Ok(PublisherStats {
                task_panicked: true,
                ..PublisherStats::default()
            }),
        }
    }

    /// Signal shutdown (preempting any retry loop) and wait for the
    /// task to exit. Use this when the caller wants an immediate
    /// bounded-time exit even if Redis is currently unreachable — the
    /// retry loop will break mid-sleep or mid-write and the task will
    /// return its current stats. Events still queued are not written
    /// once the signal is set. Any event that was in flight when shutdown fired
    /// has **not** been published, and the cursor is correspondingly
    /// not advanced past it (DESIGN.md §3 invariant).
    pub async fn shutdown(self) -> Result<PublisherStats, PublisherError> {
        let _ = self.shutdown_tx.send(true);
        match self.task.await {
            Ok(r) => r,
            Err(_join_err) => Ok(PublisherStats {
                task_panicked: true,
                ..PublisherStats::default()
            }),
        }
    }

    /// Phase 8.5 follow-up finding 2.2: await the task up to
    /// `budget`, then force-shutdown via the signal. Used by the
    /// main coordinator's shutdown cascade to guarantee the final
    /// cursor flush has time to run within the outer
    /// `SHUTDOWN_BUDGET`. If the budget elapses, the retry loop
    /// observes the shutdown watch, exits, and the task completes;
    /// the returned stats reflect events actually published before
    /// the forced exit.
    pub async fn join_with_budget(
        self,
        budget: Duration,
    ) -> Result<PublisherStats, PublisherError> {
        let Self {
            mut task,
            shutdown_tx,
        } = self;
        tokio::select! {
            r = &mut task => {
                // Completed on its own before the budget fired.
                // Keep the sender alive; the retry loop's select
                // treats `changed()` on a dropped sender as a ready
                // branch and would exit prematurely otherwise.
                let _keepalive = shutdown_tx;
                match r {
                    Ok(res) => res,
                    Err(_join_err) => Ok(PublisherStats {
                        task_panicked: true,
                        ..PublisherStats::default()
                    }),
                }
            }
            _ = tokio::time::sleep(budget) => {
                // Budget elapsed — force the retry loop out.
                let _ = shutdown_tx.send(true);
                match task.await {
                    Ok(res) => res,
                    Err(_join_err) => Ok(PublisherStats {
                        task_panicked: true,
                        ..PublisherStats::default()
                    }),
                }
            }
        }
    }
}

pub fn spawn<B: StreamBackend>(
    backend: Arc<B>,
    cursors: Cursors,
    opts: PublisherOptions,
    input: mpsc::Receiver<PublishOp>,
    metrics: Arc<Metrics>,
) -> PublisherHandle {
    spawn_with_backfill(backend, cursors, opts, input, None, metrics)
}

/// [`spawn`] with the backfill channel as a second input.
pub fn spawn_with_backfill<B: StreamBackend>(
    backend: Arc<B>,
    cursors: Cursors,
    opts: PublisherOptions,
    input: mpsc::Receiver<PublishOp>,
    backfill: Option<BackfillInput>,
    metrics: Arc<Metrics>,
) -> PublisherHandle {
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let task = crate::spawn_instrumented(
        "publisher",
        run(
            backend,
            cursors,
            opts,
            input,
            backfill,
            shutdown_rx,
            metrics,
        ),
    );
    PublisherHandle { task, shutdown_tx }
}

/// What the publisher's select produced.
enum Next {
    Pipeline(Option<PublishOp>),
    Backfill(Option<BackfillOp>),
    /// The shutdown signal: stop reading the backfill channel.
    StopBackfill,
    /// The publisher's own force-out signal, with nothing queued.
    Shutdown,
}

/// The publisher's end of the backfill channel while it is in use.
struct BackfillState {
    rx: mpsc::Receiver<BackfillOp>,
    share: u32,
    stop: Option<watch::Receiver<bool>>,
    /// Pipeline items taken since the last backfill item.
    pipeline_run: u32,
}

/// Resolves when the stop signal is set. If its sender is gone the
/// signal can never come, and this stays pending.
async fn stop_signalled(stop: &mut Option<watch::Receiver<bool>>) {
    if let Some(rx) = stop.as_mut() {
        let stopped = rx.wait_for(|stopped| *stopped).await.is_ok();
        if stopped {
            return;
        }
    }
    *stop = None;
    std::future::pending::<()>().await
}

pub async fn run<B: StreamBackend>(
    backend: Arc<B>,
    cursors: Cursors,
    opts: PublisherOptions,
    mut input: mpsc::Receiver<PublishOp>,
    backfill: Option<BackfillInput>,
    mut shutdown_rx: watch::Receiver<bool>,
    metrics: Arc<Metrics>,
) -> Result<PublisherStats, PublisherError> {
    let mut stats = PublisherStats::default();
    let mut guard = ReplayGuard::default();
    // Loss points waiting for the relay's next forward op.
    let mut pending_resume: HashMap<String, ResumeReason> = HashMap::new();
    let mut backfill = backfill.map(|b| BackfillState {
        rx: b.rx,
        share: b.share.max(1),
        stop: Some(b.stop),
        pipeline_run: 0,
    });

    loop {
        // Drain-first policy: `biased;` with `input` checked before
        // the shutdown signal means pending events are published
        // before we honour an explicit shutdown. This matches the
        // DESIGN.md §3 ordering — "Publisher task: drain its input
        // channel, XADD all remaining events to Redis" — and is how
        // tests can rely on `drop(tx); handle.shutdown()` publishing
        // every queued event before exiting. That holds for the
        // receive here only. Once the signal is set, a write is no
        // longer waited for: `xadd_with_retry` checks the signal
        // before the write and before each retry sleep, so a forced
        // stop ends at the next write instead of draining the queue.
        // The clean path (`join`) never sets the signal and drains
        // everything.
        //
        // With a backfill channel the pipeline still comes first,
        // except that after `share` pipeline items in a row the
        // backfill channel is looked at first, once.
        let next = match &mut backfill {
            None => tokio::select! {
                biased;
                recv = input.recv() => Next::Pipeline(recv),
                _ = shutdown_rx.changed() => Next::Shutdown,
            },
            Some(b) if b.pipeline_run >= b.share => tokio::select! {
                biased;
                _ = stop_signalled(&mut b.stop) => Next::StopBackfill,
                op = b.rx.recv() => Next::Backfill(op),
                recv = input.recv() => Next::Pipeline(recv),
                _ = shutdown_rx.changed() => Next::Shutdown,
            },
            Some(b) => tokio::select! {
                biased;
                _ = stop_signalled(&mut b.stop) => Next::StopBackfill,
                recv = input.recv() => Next::Pipeline(recv),
                op = b.rx.recv() => Next::Backfill(op),
                _ = shutdown_rx.changed() => Next::Shutdown,
            },
        };
        let op = match next {
            Next::Pipeline(Some(op)) => {
                if let Some(b) = &mut backfill {
                    b.pipeline_run = b.pipeline_run.saturating_add(1);
                }
                op
            }
            Next::Pipeline(None) => {
                debug!(?stats, "publisher: input channel closed");
                break;
            }
            Next::Shutdown => {
                debug!(?stats, "publisher: shutdown signalled with empty channel");
                break;
            }
            Next::StopBackfill => {
                // Dropping the receiver closes the channel: queued
                // entries are discarded (the next start backfills those
                // repos again under a new generation), queued barriers
                // are dropped unanswered, and every worker's next send
                // fails.
                debug!("publisher: shutdown signalled; dropping the backfill channel");
                backfill = None;
                continue;
            }
            Next::Backfill(None) => {
                // Every worker is gone.
                backfill = None;
                continue;
            }
            Next::Backfill(Some(op)) => {
                if let Some(b) = &mut backfill {
                    b.pipeline_run = 0;
                }
                match op {
                    BackfillOp::Barrier(reply) => {
                        stats.barriers_answered += 1;
                        let _ = reply.send(());
                    }
                    BackfillOp::Entry(entry) => {
                        let repo = entry.repo.clone();
                        match publish_unsequenced(
                            backend.as_ref(),
                            &opts,
                            &mut stats,
                            Unsequenced {
                                kind: "backfill",
                                event_type: BackfillEvent::TYPE_NAME,
                                repo: &repo,
                                data: &entry.data,
                            },
                            &mut shutdown_rx,
                            &metrics,
                        )
                        .await?
                        {
                            Written::Yes => stats.backfill_entries_published += 1,
                            Written::SkippedOversize => warn!(
                                repo = %repo,
                                generation = entry.generation,
                                chunk = entry.chunk,
                                "an oversize backfill entry was skipped; this generation's \
                                 chunk numbering has a gap"
                            ),
                            Written::ShuttingDown => {
                                debug!(?stats, "publisher: shutdown during backfill retry");
                                break;
                            }
                        }
                    }
                }
                continue;
            }
        };
        // Only the gate consumes this; here it can only move the cursor.
        let op = match op {
            PublishOp::Unverifiable(event, seq) => PublishOp::Skip {
                relay: event.relay().to_string(),
                seq,
            },
            // Only the verifier consumes this. One that got here was
            // never verified, so it is not published.
            PublishOp::Verify(event, seq, _) => {
                error!(
                    seq,
                    repo = debug_repo(&event),
                    "an unverified event reached the publisher; it is not published"
                );
                PublishOp::Skip {
                    relay: event.relay().to_string(),
                    seq,
                }
            }
            other => other,
        };
        let (event, seq) = match op {
            PublishOp::Publish(ev, seq) => (ev, seq),
            PublishOp::Barrier(reply) => {
                stats.barriers_answered += 1;
                let _ = reply.send(());
                continue;
            }
            PublishOp::Flushed(event) => {
                let data = match event.to_json_bytes_with_cap(&opts.cap_field) {
                    Ok(bytes) => bytes,
                    Err(source) => {
                        error!(error = %source, "flushed event serialization failed");
                        return Err(PublisherError::Serialize { seq: 0, source });
                    }
                };
                let repo = debug_repo(&event);
                match publish_unsequenced(
                    backend.as_ref(),
                    &opts,
                    &mut stats,
                    Unsequenced {
                        kind: "flushed",
                        event_type: event.type_name(),
                        repo: &repo,
                        data: &data,
                    },
                    &mut shutdown_rx,
                    &metrics,
                )
                .await?
                {
                    Written::Yes => {
                        stats.flushed_published += 1;
                        metrics.events_total.fetch_add(1, Ordering::Relaxed);
                        metrics
                            .bytes_total
                            .fetch_add(data.len() as u64, Ordering::Relaxed);
                    }
                    Written::SkippedOversize => {}
                    Written::ShuttingDown => {
                        debug!(?stats, "publisher: shutdown during flushed-event retry");
                        break;
                    }
                }
                continue;
            }
            // Mapped to a skip above.
            PublishOp::Unverifiable(..) | PublishOp::Verify(..) => continue,
            // Skip-advance in-band: process in channel order, so a
            // commit queued before a `#sync` is guaranteed to have
            // been XADDed (or skipped with oversize) before we touch
            // the cursor for the sync. The publisher is now the sole
            // writer to the in-memory cursor.
            PublishOp::Skip { relay, seq } => {
                let before = cursors.get(&relay).await;
                if before.is_none_or(|c| seq > c) {
                    if let Some(reason) = pending_resume.remove(&relay)
                        && let XaddOutcome::ShuttingDown = emit_resume(
                            backend.as_ref(),
                            &opts,
                            &mut stats,
                            &mut shutdown_rx,
                            &metrics,
                            pending_resume_event(reason, &relay, before, seq),
                        )
                        .await
                    {
                        break;
                    }
                    // A forward skip is progress: any replay-drop run
                    // on this relay is over.
                    guard.end_run(&relay);
                }
                cursors.advance(&relay, seq).await;
                stats.skip_advances += 1;
                continue;
            }
            PublishOp::Resume { relay, reason } => {
                pending_resume.insert(relay, reason);
                continue;
            }
        };
        stats.events_in += 1;

        let relay = event.relay().to_string();

        // 2026-10-22 replay guard: never XADD a seq this relay has
        // already published. See `ReplayGuard`.
        let resume = match guard.check(&cursors, &relay, seq, &opts, &metrics).await {
            GuardVerdict::Publish => pending_resume.remove(&relay).map(|reason| {
                // `check` returned Publish, so the cursor is below seq
                // (or unset) and has not moved since.
                (reason, None)
            }),
            GuardVerdict::PublishAfterReset {
                saved_cursor,
                first_lost_seq,
            } => {
                // The guard just moved the in-memory cursor back to
                // `seq - 1`. Tell the backend before anything is
                // published under the new numbering: a backend that
                // stores cursors forward-only would otherwise keep the
                // stale high value, and every restart would repeat the
                // reset window and its loss.
                if let XaddOutcome::ShuttingDown = rebase_with_retry(
                    backend.as_ref(),
                    &opts,
                    &mut stats,
                    &relay,
                    seq.saturating_sub(1),
                    &mut shutdown_rx,
                    &metrics,
                )
                .await
                {
                    debug!(?stats, "publisher: shutdown during cursor rebase");
                    break;
                }
                // The reset supersedes any marker still pending.
                pending_resume.remove(&relay);
                opts.publish_resume.then_some((
                    ResumeReason::RelaySeqReset,
                    Some((saved_cursor, first_lost_seq)),
                ))
            }
            GuardVerdict::Drop => {
                stats.replayed_dropped += 1;
                continue;
            }
        };
        if let Some((reason, reset)) = resume {
            let ev = match reset {
                Some((saved, first_lost)) => Some(ResumeEvent {
                    reason,
                    saved_cursor: Some(saved),
                    first_lost_seq: Some(first_lost),
                    continues_from: seq,
                    relay: relay.clone(),
                }),
                None => pending_resume_event(reason, &relay, cursors.get(&relay).await, seq),
            };
            if let XaddOutcome::ShuttingDown = emit_resume(
                backend.as_ref(),
                &opts,
                &mut stats,
                &mut shutdown_rx,
                &metrics,
                ev,
            )
            .await
            {
                break;
            }
        }

        // Serialise once: we need both the size check and the bytes we
        // eventually hand to XADD.
        let event_type = event.type_name();
        let data = match event.to_json_bytes_with_cap(&opts.cap_field) {
            Ok(bytes) => bytes,
            Err(source) => {
                // Serialisation *shouldn't* ever fail — our JSON types
                // are all well-formed — but don't panic the task.
                error!(seq, error = %source, "event serialization failed; dropping");
                return Err(PublisherError::Serialize { seq, source });
            }
        };

        // Oversize check (DESIGN.md §3 "Oversized events").
        let size = data.len() as u64;
        if size > opts.max_event_size_bytes {
            match opts.on_oversize {
                OversizePolicy::SkipWithLog => {
                    stats.events_oversize_skipped += 1;
                    metrics
                        .oversize_events_total
                        .fetch_add(1, Ordering::Relaxed);
                    warn!(
                        target: "horizon_firehose::metrics",
                        event_type = "oversize_event_skipped",
                        repo = debug_repo(&event),
                        seq,
                        size,
                        max = opts.max_event_size_bytes,
                        "dropping oversize event per on_oversize=skip_with_log"
                    );
                    // Advance the cursor past this skipped event.
                    //
                    // If we *didn't* advance, the same frame would
                    // replay forever: relay re-sends on reconnect, we
                    // drop for oversize again, cursor never moves,
                    // repeat. Advancing means the oversize event is
                    // permanently lost (by design — it exceeded our
                    // size cap and operator chose `skip_with_log`)
                    // but downstream processing continues past it.
                    cursors.advance(&relay, seq).await;
                    continue;
                }
                OversizePolicy::FailHard => {
                    metrics
                        .oversize_events_total
                        .fetch_add(1, Ordering::Relaxed);
                    error!(
                        repo = debug_repo(&event),
                        seq,
                        size,
                        max = opts.max_event_size_bytes,
                        "oversize event; on_oversize=fail_hard"
                    );
                    return Err(PublisherError::OversizeFailHard {
                        seq,
                        size,
                        max: opts.max_event_size_bytes,
                    });
                }
            }
        }

        // XADD with indefinite retry. Breaks on shutdown; otherwise
        // loops forever. On success: advance the cursor, fall through
        // to the next event.
        let xadd_result = xadd_with_retry(
            backend.as_ref(),
            &opts,
            &mut stats,
            event_type,
            &data,
            Some(seq),
            // The relay cursor this write covers. A backend that keeps
            // cursors beside the entries stores both in one commit.
            Some((relay.as_str(), seq)),
            &mut shutdown_rx,
            &metrics,
        )
        .await;

        match xadd_result {
            XaddOutcome::Ok => {
                cursors.advance(&relay, seq).await;
                stats.events_published += 1;
                metrics.events_total.fetch_add(1, Ordering::Relaxed);
                metrics.bytes_total.fetch_add(size, Ordering::Relaxed);
            }
            XaddOutcome::ShuttingDown => {
                debug!(?stats, "publisher: shutdown during retry");
                break;
            }
        }
    }

    Ok(stats)
}

/// An entry with no stream-level seq and no cursor: a `backfill` entry
/// or a flushed event.
struct Unsequenced<'a> {
    /// `backfill` or `flushed`, for logs and errors.
    kind: &'static str,
    /// Stream `type`.
    event_type: &'a str,
    repo: &'a str,
    data: &'a [u8],
}

/// What became of an [`Unsequenced`] entry.
enum Written {
    Yes,
    /// Over the size limit under `skip_with_log`: logged, counted, not
    /// written.
    SkippedOversize,
    ShuttingDown,
}

/// The oversize check and the XADD for an entry that moves no cursor.
/// `Err` only for an oversize entry under `fail_hard`.
async fn publish_unsequenced<B: StreamBackend>(
    backend: &B,
    opts: &PublisherOptions,
    stats: &mut PublisherStats,
    entry: Unsequenced<'_>,
    shutdown_rx: &mut watch::Receiver<bool>,
    metrics: &Metrics,
) -> Result<Written, PublisherError> {
    let size = entry.data.len() as u64;
    if size > opts.max_event_size_bytes {
        metrics
            .oversize_events_total
            .fetch_add(1, Ordering::Relaxed);
        return match opts.on_oversize {
            OversizePolicy::SkipWithLog => {
                stats.events_oversize_skipped += 1;
                warn!(
                    target: "horizon_firehose::metrics",
                    event_type = "oversize_event_skipped",
                    kind = entry.kind,
                    repo = entry.repo,
                    size,
                    max = opts.max_event_size_bytes,
                    "dropping oversize entry per on_oversize=skip_with_log"
                );
                Ok(Written::SkippedOversize)
            }
            OversizePolicy::FailHard => {
                error!(
                    kind = entry.kind,
                    repo = entry.repo,
                    size,
                    max = opts.max_event_size_bytes,
                    "oversize entry; on_oversize=fail_hard"
                );
                Err(PublisherError::UnsequencedOversizeFailHard {
                    kind: entry.kind,
                    repo: entry.repo.to_string(),
                    size,
                    max: opts.max_event_size_bytes,
                })
            }
        };
    }
    Ok(
        match xadd_with_retry(
            backend,
            opts,
            stats,
            entry.event_type,
            entry.data,
            None,
            None,
            shutdown_rx,
            metrics,
        )
        .await
        {
            XaddOutcome::Ok => Written::Yes,
            XaddOutcome::ShuttingDown => Written::ShuttingDown,
        },
    )
}

/// The `resume` entry for a pending marker, given the relay's cursor
/// just before the op at `continues_from`. `None` when nothing was
/// lost: the op is the very next seq after the cursor.
fn pending_resume_event(
    reason: ResumeReason,
    relay: &str,
    saved_cursor: Option<u64>,
    continues_from: u64,
) -> Option<ResumeEvent> {
    if let Some(c) = saved_cursor
        && continues_from == c.saturating_add(1)
    {
        debug!(
            relay = %relay,
            reason = reason.as_str(),
            cursor = c,
            continues_from,
            "resume marker with no gap; not publishing a resume entry"
        );
        return None;
    }
    Some(ResumeEvent {
        reason,
        saved_cursor,
        first_lost_seq: saved_cursor.map(|c| c.saturating_add(1)),
        continues_from,
        relay: relay.to_string(),
    })
}

/// XADD one `resume` entry (no stream-level `seq`, cursor untouched).
/// `None` is a no-op.
async fn emit_resume<B: StreamBackend>(
    backend: &B,
    opts: &PublisherOptions,
    stats: &mut PublisherStats,
    shutdown_rx: &mut watch::Receiver<bool>,
    metrics: &Metrics,
    resume: Option<ResumeEvent>,
) -> XaddOutcome {
    let Some(resume) = resume else {
        return XaddOutcome::Ok;
    };
    let (reason, saved, first_lost, continues_from) = (
        resume.reason,
        resume.saved_cursor,
        resume.first_lost_seq,
        resume.continues_from,
    );
    let relay = resume.relay.clone();
    let event = Event::Resume(resume);
    let data = match event.to_json_bytes_with_cap(&opts.cap_field) {
        Ok(d) => d,
        Err(e) => {
            // Plain structs; cannot fail in practice. Not worth
            // stopping the pipeline over.
            error!(error = %e, "resume entry serialization failed; not published");
            return XaddOutcome::Ok;
        }
    };
    let outcome = xadd_with_retry(
        backend,
        opts,
        stats,
        event.type_name(),
        &data,
        None,
        // A resume entry moves no cursor.
        None,
        shutdown_rx,
        metrics,
    )
    .await;
    if let XaddOutcome::Ok = outcome {
        stats.resumes_published += 1;
        // The values as the entry carries them: the reason by its
        // name, an unknown bound as `null`.
        info!(
            target: "horizon_firehose::metrics",
            event_type = "resume_published",
            relay = %relay,
            reason = reason.as_str(),
            saved_cursor = %json_or_null(saved),
            first_lost_seq = %json_or_null(first_lost),
            continues_from,
            "published resume entry for a loss point"
        );
    }
    outcome
}

/// What the replay guard decided for one event.
#[derive(Debug, PartialEq, Eq)]
enum GuardVerdict {
    Publish,
    /// Publish, after rebasing the cursor on a relay sequence reset
    /// (`live_tip`). Carries the loss for the `resume` entry.
    PublishAfterReset {
        saved_cursor: u64,
        first_lost_seq: u64,
    },
    Drop,
}

/// One unbroken run of replay drops on a relay.
#[derive(Debug)]
struct DropRun {
    started: Instant,
    first_seq: u64,
    last_seq: u64,
    count: u64,
    cursor: u64,
    /// The reset policy already fired for this run (Exit, or Exit
    /// with no sink). Prevents re-firing on every later drop.
    reset_handled: bool,
}

/// 2026-10-22 replay guard (defence in depth behind the per-dial
/// cursor fix in `ws_reader::connect_url_fn`).
///
/// # Rule
///
/// An event whose `seq` is **at or below** the cursor already
/// published for its relay is not XADDed. The cursor is "last
/// successfully XADDed (or skip-advanced) seq", so such an event is
/// one this relay already delivered downstream. Equal counts as
/// published. Seq order is per relay URL; the comparison is against
/// that relay's own cursor only. A relay with no cursor yet (fresh
/// start, live tip) is never guarded.
///
/// Drops are counted in `replayed_events_dropped_total` and logged
/// once per burst: a WARN when a run of drops starts and an INFO
/// summary when the next event advances the cursor.
///
/// Where legitimate drops come from: after a reconnect, frames from
/// the old connection still sitting in the pipeline channels (up to
/// ~3 k) are published first, then the new connection re-sends the
/// same seqs from the cursor it was given. Those duplicates are
/// dropped here instead of re-XADDed.
///
/// The publisher is the sole cursor writer, so the read-compare here
/// is race-free.
///
/// # Relay sequence reset
///
/// A relay that restarts its numbering (a rebuilt relay instance)
/// sends live events with seqs below our cursor. Dropping those
/// forever would be a silent outage. So if a drop run lasts
/// `relay_reset_after` (config `cursor.relay_reset_after_seconds`,
/// default 600 s) with no event advancing the cursor, the guard
/// treats it as a reset, counts `relay_seq_resets_total`, and applies
/// `on_stale_cursor` — the same knob as a relay rejecting our cursor:
///
/// - `exit`: log ERROR with the remediation, send a policy exit to the
///   coordinator and flip global shutdown — the same path as the
///   decoder's `OutdatedCursor` exit. The process exits non-zero after
///   the normal drain and cursor flush. A restart resumes from the
///   saved cursor; if the relay really did reset, the drops resume
///   and the process exits again every `relay_reset_after`, a visible
///   crash loop until the operator deletes the cursor key.
/// - `live_tip`: log WARN, move the relay's cursor back to just below
///   the current seq ([`Cursors::rebase`]) and publish from there on.
///   Events dropped during the window are lost, matching what
///   `live_tip` already means for a rejected cursor.
///
/// A false positive needs ≥ `relay_reset_after` of drops with no
/// advance, i.e. a relay that ignores `?cursor=` and replays more
/// than that much history. `exit` then restarts the process (which
/// re-dials with the saved cursor); `live_tip` re-publishes the rest
/// of that replay as duplicates. Both are recoverable; dropping
/// forever is not.
#[derive(Debug, Default)]
struct ReplayGuard {
    runs: std::collections::HashMap<String, DropRun>,
}

impl ReplayGuard {
    async fn check(
        &mut self,
        cursors: &Cursors,
        relay: &str,
        seq: u64,
        opts: &PublisherOptions,
        metrics: &Metrics,
    ) -> GuardVerdict {
        let cursor = match cursors.get(relay).await {
            Some(c) if seq <= c => c,
            _ => {
                self.end_run(relay);
                return GuardVerdict::Publish;
            }
        };

        metrics
            .replayed_events_dropped_total
            .fetch_add(1, Ordering::Relaxed);
        let run = self.runs.entry(relay.to_string()).or_insert_with(|| {
            warn!(
                target: "horizon_firehose::metrics",
                event_type = "replay_drop_started",
                relay = %relay,
                first_dropped_seq = seq,
                cursor,
                "relay sent events at or below the published cursor; dropping them \
                 (not XADDed) until it passes the cursor"
            );
            DropRun {
                started: Instant::now(),
                first_seq: seq,
                last_seq: seq,
                count: 0,
                cursor,
                reset_handled: false,
            }
        });
        run.last_seq = seq;
        run.count += 1;

        if run.reset_handled || run.started.elapsed() < opts.relay_reset_after {
            return GuardVerdict::Drop;
        }

        // Drops have run for `relay_reset_after` with no advance:
        // treat as a relay sequence reset.
        metrics
            .relay_seq_resets_total
            .fetch_add(1, Ordering::Relaxed);
        match opts.on_stale_cursor {
            StaleCursorPolicy::LiveTip => {
                warn!(
                    target: "horizon_firehose::metrics",
                    event_type = "relay_seq_reset",
                    relay = %relay,
                    policy = "on_stale_cursor=live_tip",
                    seq,
                    cursor = run.cursor,
                    dropped = run.count,
                    first_dropped_seq = run.first_seq,
                    drop_secs = run.started.elapsed().as_secs(),
                    "relay sequence reset suspected; accepting the relay's new numbering \
                     (cursor moves back; events dropped during the window are lost)"
                );
                let verdict = GuardVerdict::PublishAfterReset {
                    saved_cursor: run.cursor,
                    first_lost_seq: run.first_seq,
                };
                self.runs.remove(relay);
                cursors.rebase(relay, seq.saturating_sub(1)).await;
                verdict
            }
            StaleCursorPolicy::Exit => {
                run.reset_handled = true;
                let reason = format!(
                    "on_stale_cursor=exit after relay sequence reset suspected on {relay}: \
                     {} events at or below cursor {} over {}s (seq {}..={}). If the relay \
                     really reset, {}",
                    run.count,
                    run.cursor,
                    run.started.elapsed().as_secs(),
                    run.first_seq,
                    run.last_seq,
                    opts.cursor_store.reset_instruction(relay),
                );
                error!(
                    target: "horizon_firehose::metrics",
                    event_type = "policy_exit",
                    relay = %relay,
                    policy = "on_stale_cursor=exit",
                    reason = %reason,
                    "relay sequence reset suspected; initiating shutdown"
                );
                if let Some(sink) = &opts.policy_exit {
                    let _ = sink.policy_exit_tx.send(PolicyExit {
                        task: "publisher",
                        reason,
                    });
                    let _ = sink.shutdown_tx.send(true);
                }
                // Keep draining (and dropping) rather than breaking:
                // the shutdown cascade closes our input, and the
                // coordinator turns the policy exit into a non-zero
                // exit after the final cursor flush.
                GuardVerdict::Drop
            }
        }
    }

    /// The relay advanced its cursor: close any drop run with a
    /// one-line summary.
    fn end_run(&mut self, relay: &str) {
        if let Some(run) = self.runs.remove(relay) {
            info!(
                target: "horizon_firehose::metrics",
                event_type = "replay_drop_ended",
                relay = %relay,
                dropped = run.count,
                first_dropped_seq = run.first_seq,
                last_dropped_seq = run.last_seq,
                cursor = run.cursor,
                drop_secs = run.started.elapsed().as_secs_f64(),
                "relay passed the published cursor; replay drops ended"
            );
        }
    }
}

enum XaddOutcome {
    Ok,
    ShuttingDown,
}

#[allow(clippy::too_many_arguments)]
async fn xadd_with_retry<B: StreamBackend>(
    backend: &B,
    opts: &PublisherOptions,
    stats: &mut PublisherStats,
    event_type: &str,
    data: &[u8],
    seq: Option<u64>,
    cursor: Option<(&str, u64)>,
    shutdown_rx: &mut watch::Receiver<bool>,
    metrics: &Metrics,
) -> XaddOutcome {
    let mut backoff = opts.retry_initial;
    let mut outage_start: Option<Instant> = None;
    let mut last_warn: Option<Instant> = None;

    loop {
        // The write itself is raced against shutdown, like the sleep
        // below. A backend call can hang: neither succeed nor fail.
        // Awaited alone, it would hold the publisher, and the whole
        // shutdown, for as long as it hangs. Giving up here is safe:
        // the write was not confirmed, so the caller does not move the
        // cursor, and the event is published again after a restart
        // (twice, if the backend did apply the write).
        let attempt = tokio::select! {
            biased;
            _ = shutdown_rx.changed() => return XaddOutcome::ShuttingDown,
            result = backend.xadd(
                &opts.stream_key,
                opts.max_stream_len,
                event_type,
                data,
                seq,
                cursor,
            ) => result,
        };
        match attempt {
            Ok(_id) => return XaddOutcome::Ok,
            Err(err) => {
                stats.redis_errors += 1;
                metrics.redis_errors_total.fetch_add(1, Ordering::Relaxed);
                let now = Instant::now();
                outage_start.get_or_insert(now);

                let downtime = outage_start
                    .map(|s| now.duration_since(s))
                    .unwrap_or_default();
                let should_warn = match last_warn {
                    None => true,
                    Some(t) => now.duration_since(t) >= opts.retry_warn_interval,
                };
                if should_warn {
                    log_redis_outage(&err, seq, downtime, backoff);
                    last_warn = Some(now);
                }
            }
        }

        // Sleep with shutdown responsiveness. `biased;` with shutdown
        // first (the mirror image of the outer drain-first select) so
        // an operator-initiated shutdown during a Redis outage exits
        // immediately instead of waiting out the current backoff.
        tokio::select! {
            biased;
            _ = shutdown_rx.changed() => return XaddOutcome::ShuttingDown,
            _ = tokio::time::sleep(backoff) => {}
        }

        stats.total_retry_wait = stats.total_retry_wait.saturating_add(backoff);
        backoff = backoff.saturating_mul(2).min(opts.retry_max);
    }
}

/// [`StreamBackend::rebase_cursor`] with the same indefinite backoff
/// and the same shutdown escape as [`xadd_with_retry`].
async fn rebase_with_retry<B: StreamBackend>(
    backend: &B,
    opts: &PublisherOptions,
    stats: &mut PublisherStats,
    relay: &str,
    seq: u64,
    shutdown_rx: &mut watch::Receiver<bool>,
    metrics: &Metrics,
) -> XaddOutcome {
    let mut backoff = opts.retry_initial;
    let mut outage_start: Option<Instant> = None;
    let mut last_warn: Option<Instant> = None;

    loop {
        // Raced against shutdown for the same reason as the write in
        // `xadd_with_retry`: a call that hangs must not hold shutdown.
        let attempt = tokio::select! {
            biased;
            _ = shutdown_rx.changed() => return XaddOutcome::ShuttingDown,
            result = backend.rebase_cursor(relay, seq) => result,
        };
        match attempt {
            Ok(()) => return XaddOutcome::Ok,
            Err(err) => {
                stats.redis_errors += 1;
                metrics.redis_errors_total.fetch_add(1, Ordering::Relaxed);
                let now = Instant::now();
                let downtime = now.duration_since(*outage_start.get_or_insert(now));
                if last_warn.is_none_or(|t| now.duration_since(t) >= opts.retry_warn_interval) {
                    warn!(
                        target: "horizon_firehose::metrics",
                        event_type = "cursor_rebase_failed",
                        relay = %relay,
                        seq,
                        downtime_secs = downtime.as_secs_f64(),
                        next_backoff_ms = backoff.as_millis() as u64,
                        error = %err,
                        "storing the rebased cursor failed; retrying before publishing further"
                    );
                    last_warn = Some(now);
                }
            }
        }

        tokio::select! {
            biased;
            _ = shutdown_rx.changed() => return XaddOutcome::ShuttingDown,
            _ = tokio::time::sleep(backoff) => {}
        }

        stats.total_retry_wait = stats.total_retry_wait.saturating_add(backoff);
        backoff = backoff.saturating_mul(2).min(opts.retry_max);
    }
}

fn log_redis_outage(
    err: &BackendError,
    seq: Option<u64>,
    downtime: Duration,
    next_backoff: Duration,
) {
    warn!(
        target: "horizon_firehose::metrics",
        event_type = "redis_outage",
        seq = ?seq,
        downtime_secs = downtime.as_secs_f64(),
        next_backoff_ms = next_backoff.as_millis() as u64,
        error = %err,
        "Redis XADD failed; retrying indefinitely (cursor will not advance until success)"
    );
}

fn debug_repo(ev: &Event) -> String {
    match ev {
        Event::Commit(c) => c.repo.clone(),
        Event::Identity(e) => e.did.clone(),
        Event::Account(e) => e.did.clone(),
        Event::Handle(e) => e.did.clone(),
        Event::Tombstone(e) => e.did.clone(),
        Event::Sync(e) => e.did.clone(),
        Event::Resume(e) => e.relay.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use serde_json::json;
    use tokio::time::timeout;

    use crate::backend::{FailMode, InMemoryBackend};
    use crate::event::{CommitEvent, IdentityEvent, Operation};

    const RELAY: &str = "wss://relay.test/xrpc/com.atproto.sync.subscribeRepos";

    fn tiny_commit(seq_hint: u64) -> Event {
        Event::Commit(CommitEvent {
            repo: format!("did:plc:{seq_hint}"),
            commit: "bafycommit".into(),
            rev: "3k2la".into(),
            since: None,
            ops: vec![Operation {
                action: "create".into(),
                path: "app.bsky.feed.post/abc".into(),
                cid: Some("bafyrecord".into()),
                record: Some(json!({"$type": "app.bsky.feed.post", "text": "hi"})),
            }],
            time: "2026-04-19T00:00:00.000Z".into(),
            relay: RELAY.into(),
        })
    }

    fn opts(max_len: u64, max_bytes: u64, policy: OversizePolicy) -> PublisherOptions {
        PublisherOptions {
            stream_key: "firehose:events".into(),
            max_stream_len: max_len,
            max_event_size_bytes: max_bytes,
            on_oversize: policy,
            // Tight retry so tests don't wait seconds.
            retry_initial: Duration::from_millis(10),
            retry_max: Duration::from_millis(40),
            retry_warn_interval: Duration::from_millis(50),
            relay_reset_after: Duration::from_secs(600),
            on_stale_cursor: StaleCursorPolicy::LiveTip,
            policy_exit: None,
            cap_field: Capabilities::default().field_bytes(),
            publish_resume: false,
            cursor_store: CursorStore::Redis,
        }
    }

    fn m() -> Arc<Metrics> {
        Arc::new(Metrics::default())
    }

    #[tokio::test]
    async fn publishes_event_and_advances_cursor_on_success() {
        let b = Arc::new(InMemoryBackend::new());
        let c = Cursors::new();
        let (tx, rx) = mpsc::channel(16);
        let handle = spawn(
            b.clone(),
            c.clone(),
            opts(1000, 1 << 20, OversizePolicy::SkipWithLog),
            rx,
            m(),
        );

        tx.send(PublishOp::Publish(tiny_commit(1), 100))
            .await
            .unwrap();
        tx.send(PublishOp::Publish(tiny_commit(2), 101))
            .await
            .unwrap();
        drop(tx);

        let stats = timeout(Duration::from_secs(2), handle.join())
            .await
            .expect("join timed out")
            .expect("ok stats");
        assert_eq!(stats.events_published, 2);
        assert_eq!(stats.events_in, 2);
        assert_eq!(c.get(RELAY).await, Some(101));
        assert_eq!(b.xlen("firehose:events").await.unwrap(), 2);
    }

    #[tokio::test]
    async fn maxlen_trimming_keeps_stream_bounded() {
        let b = Arc::new(InMemoryBackend::new());
        let c = Cursors::new();
        let (tx, rx) = mpsc::channel(64);
        let handle = spawn(
            b.clone(),
            c.clone(),
            opts(3, 1 << 20, OversizePolicy::SkipWithLog),
            rx,
            m(),
        );

        for i in 0..20u64 {
            tx.send(PublishOp::Publish(tiny_commit(i), 1000 + i))
                .await
                .unwrap();
        }
        drop(tx);

        let stats = handle.join().await.unwrap();
        assert_eq!(stats.events_published, 20);
        assert_eq!(b.xlen("firehose:events").await.unwrap(), 3);
        // Cursor always reflects the latest successfully-published seq.
        assert_eq!(c.get(RELAY).await, Some(1019));
    }

    #[tokio::test]
    async fn oversize_skip_with_log_drops_and_still_advances_cursor() {
        let b = Arc::new(InMemoryBackend::new());
        let c = Cursors::new();
        let (tx, rx) = mpsc::channel(4);
        // Tiny max so every event is oversize.
        let handle = spawn(
            b.clone(),
            c.clone(),
            opts(1000, 10, OversizePolicy::SkipWithLog),
            rx,
            m(),
        );

        tx.send(PublishOp::Publish(tiny_commit(1), 50))
            .await
            .unwrap();
        tx.send(PublishOp::Publish(tiny_commit(2), 51))
            .await
            .unwrap();
        drop(tx);

        let stats = handle.join().await.unwrap();
        assert_eq!(stats.events_oversize_skipped, 2);
        assert_eq!(stats.events_published, 0);
        assert_eq!(b.xlen("firehose:events").await.unwrap(), 0);
        // Cursor still advances past the skipped seqs so replay doesn't
        // loop forever.
        assert_eq!(c.get(RELAY).await, Some(51));
    }

    #[tokio::test]
    async fn oversize_fail_hard_returns_error() {
        let b = Arc::new(InMemoryBackend::new());
        let c = Cursors::new();
        let (tx, rx) = mpsc::channel(4);
        let handle = spawn(
            b.clone(),
            c.clone(),
            opts(1000, 10, OversizePolicy::FailHard),
            rx,
            m(),
        );
        tx.send(PublishOp::Publish(tiny_commit(1), 50))
            .await
            .unwrap();
        // drop(tx) unnecessary — task returns Err before reading more.

        let result = timeout(Duration::from_secs(2), handle.join())
            .await
            .expect("join timed out");
        match result {
            Err(PublisherError::OversizeFailHard { seq, .. }) => assert_eq!(seq, 50),
            other => panic!("expected OversizeFailHard, got {other:?}"),
        }
        // No XADD occurred, no cursor advance.
        assert_eq!(b.xlen("firehose:events").await.unwrap(), 0);
        assert_eq!(c.get(RELAY).await, None);
    }

    #[tokio::test]
    async fn retries_transient_redis_errors_then_succeeds() {
        let b = Arc::new(InMemoryBackend::new());
        let c = Cursors::new();
        // Fail the first 3 XADDs, then succeed.
        b.set_fail_mode(FailMode::FailNext(3)).await;

        let (tx, rx) = mpsc::channel(4);
        let handle = spawn(
            b.clone(),
            c.clone(),
            opts(1000, 1 << 20, OversizePolicy::SkipWithLog),
            rx,
            m(),
        );
        tx.send(PublishOp::Publish(tiny_commit(1), 77))
            .await
            .unwrap();
        drop(tx);

        let stats = timeout(Duration::from_secs(5), handle.join())
            .await
            .expect("join timed out")
            .unwrap();
        assert_eq!(stats.events_published, 1);
        assert_eq!(stats.redis_errors, 3);
        assert!(stats.total_retry_wait > Duration::from_millis(0));
        assert_eq!(c.get(RELAY).await, Some(77));
        assert_eq!(b.xlen("firehose:events").await.unwrap(), 1);
    }

    #[tokio::test]
    async fn cursor_never_advances_on_redis_failure_without_eventual_success() {
        // Publisher is trying indefinitely; we shut it down mid-retry.
        // Cursor must remain None.
        let b = Arc::new(InMemoryBackend::new());
        let c = Cursors::new();
        // 1000 failures in the queue — way more than our test window.
        b.set_fail_mode(FailMode::FailNext(1000)).await;

        let (tx, rx) = mpsc::channel(4);
        let handle = spawn(
            b.clone(),
            c.clone(),
            // Make retry backoff tight so we accumulate errors quickly.
            PublisherOptions {
                retry_initial: Duration::from_millis(5),
                retry_max: Duration::from_millis(5),
                ..opts(1000, 1 << 20, OversizePolicy::SkipWithLog)
            },
            rx,
            m(),
        );
        tx.send(PublishOp::Publish(tiny_commit(1), 9999))
            .await
            .unwrap();

        tokio::time::sleep(Duration::from_millis(100)).await;

        // Shut down while the publisher is still retrying.
        let stats = handle.shutdown().await.unwrap();
        assert_eq!(stats.events_published, 0);
        assert!(stats.redis_errors > 0);
        // This is the load-bearing assertion of Phase 4: cursor
        // never advances past an event that didn't make it to Redis.
        assert_eq!(c.get(RELAY).await, None);
        assert_eq!(b.xlen("firehose:events").await.unwrap(), 0);
    }

    /// Wait until the fake reports a hung call of `op`.
    async fn wait_for_hung(b: &InMemoryBackend, op: &str) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !b.hung_ops().await.contains(&op) {
            assert!(Instant::now() < deadline, "a {op} call must be in flight");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// A write that neither succeeds nor fails does not hold the
    /// publisher at shutdown, and the cursor stays at the last write
    /// that was confirmed.
    #[tokio::test]
    async fn shutdown_ends_a_write_that_never_returns_and_leaves_the_cursor_behind_it() {
        let b = Arc::new(InMemoryBackend::new());
        let c = Cursors::new();
        let (tx, rx) = mpsc::channel(4);
        let handle = spawn(
            b.clone(),
            c.clone(),
            opts(1000, 1 << 20, OversizePolicy::SkipWithLog),
            rx,
            m(),
        );
        tx.send(PublishOp::Publish(tiny_commit(1), 100))
            .await
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while c.get(RELAY).await != Some(100) {
            assert!(Instant::now() < deadline, "the first event must publish");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        b.set_fail_mode(FailMode::Hang).await;
        tx.send(PublishOp::Publish(tiny_commit(2), 101))
            .await
            .unwrap();
        // Queued behind the hung write; must not be written either.
        tx.send(PublishOp::Publish(tiny_commit(3), 102))
            .await
            .unwrap();
        wait_for_hung(&b, "xadd").await;

        let started = Instant::now();
        let stats = timeout(Duration::from_secs(2), handle.shutdown())
            .await
            .expect("shutdown must end a write that never returns")
            .unwrap();
        assert!(started.elapsed() < Duration::from_secs(1));

        assert_eq!(stats.events_published, 1);
        // The write did not fail; it was abandoned. One attempt, no
        // retry, no error counted.
        assert_eq!(stats.redis_errors, 0);
        assert_eq!(b.hung_ops().await, vec!["xadd"]);
        assert_eq!(
            c.get(RELAY).await,
            Some(100),
            "the cursor must not pass 100"
        );
        assert_eq!(b.xlen("firehose:events").await.unwrap(), 1);
    }

    /// The same for the cursor rebase that follows an accepted relay
    /// sequence reset: a rebase that never returns is given up at
    /// shutdown, and nothing is published after it.
    #[tokio::test]
    async fn shutdown_ends_a_cursor_rebase_that_never_returns() {
        let b = Arc::new(InMemoryBackend::new());
        let c = Cursors::new();
        c.advance(RELAY, 1_000_000).await;
        let (tx, rx) = mpsc::channel(8);
        let handle = spawn(
            b.clone(),
            c.clone(),
            PublisherOptions {
                relay_reset_after: Duration::from_millis(50),
                ..opts(1000, 1 << 20, OversizePolicy::SkipWithLog)
            },
            rx,
            m(),
        );
        send_seqs(&tx, &[1]).await;
        tokio::time::sleep(Duration::from_millis(80)).await;
        b.set_fail_mode(FailMode::Hang).await;
        send_seqs(&tx, &[2]).await;
        wait_for_hung(&b, "rebase_cursor").await;

        let stats = timeout(Duration::from_secs(2), handle.shutdown())
            .await
            .expect("shutdown must end a rebase that never returns")
            .unwrap();
        assert_eq!(stats.events_published, 0);
        assert_eq!(b.hung_ops().await, vec!["rebase_cursor"]);
        assert!(b.rebases().await.is_empty());
        assert_eq!(b.xlen("firehose:events").await.unwrap(), 0);
    }

    #[tokio::test]
    async fn identity_events_publish_and_advance_per_relay() {
        let b = Arc::new(InMemoryBackend::new());
        let c = Cursors::new();
        let (tx, rx) = mpsc::channel(4);
        let handle = spawn(
            b.clone(),
            c.clone(),
            opts(1000, 1 << 20, OversizePolicy::SkipWithLog),
            rx,
            m(),
        );

        let id_ev = Event::Identity(IdentityEvent {
            did: "did:plc:xyz".into(),
            handle: Some("alice.test".into()),
            relay: RELAY.into(),
        });
        tx.send(PublishOp::Publish(id_ev, 42)).await.unwrap();
        drop(tx);

        handle.join().await.unwrap();
        assert_eq!(c.get(RELAY).await, Some(42));
        let entries = b.stream_entries("firehose:events").await;
        assert_eq!(entries.len(), 1);
        // Verify the stream entry's `type` field is the string
        // "identity" per DESIGN.md §4.
        let (_id, _ts, fields) = &entries[0];
        let type_field = fields
            .iter()
            .find(|(k, _)| k == "type")
            .map(|(_, v)| v.clone())
            .unwrap();
        assert_eq!(type_field, b"identity");
    }

    // ─── Phase 8.5: finding 1.1 — SkipAdvance timing invariant ────

    #[tokio::test]
    async fn join_with_budget_forces_shutdown_on_elapse() {
        // Phase 8.5 follow-up finding 2.2: when the publisher is
        // stuck in the retry loop on an unreachable Redis, the
        // inner budget must fire and force the task to exit —
        // otherwise the outer `SHUTDOWN_BUDGET` would consume all
        // 30s here and starve the final cursor flush.
        let b = Arc::new(InMemoryBackend::new());
        let c = Cursors::new();
        b.set_fail_mode(FailMode::FailNext(10_000)).await;
        let (tx, rx) = mpsc::channel::<PublishOp>(4);
        let handle = spawn(
            b.clone(),
            c.clone(),
            PublisherOptions {
                retry_initial: Duration::from_millis(5),
                retry_max: Duration::from_millis(20),
                ..opts(1000, 1 << 20, OversizePolicy::SkipWithLog)
            },
            rx,
            m(),
        );
        tx.send(PublishOp::Publish(tiny_commit(1), 42))
            .await
            .unwrap();

        // 150ms budget is far shorter than the retry loop's infinite
        // patience. Must return within that window.
        let started = std::time::Instant::now();
        let stats = timeout(
            Duration::from_millis(500),
            handle.join_with_budget(Duration::from_millis(150)),
        )
        .await
        .expect("join_with_budget must respect its own budget")
        .unwrap();
        let elapsed = started.elapsed();
        assert!(
            elapsed < Duration::from_millis(400),
            "join_with_budget should have returned near its 150ms budget, not {elapsed:?}"
        );
        assert_eq!(stats.events_published, 0);
        // Cursor must NOT have advanced — the invariant holds even
        // under budget-triggered force-exit.
        assert_eq!(c.get(RELAY).await, None);
    }

    #[tokio::test]
    async fn task_panicked_flag_is_set_when_task_panics() {
        // Phase 8.5 follow-up finding 4.10: a panicking publisher
        // task should surface as `stats.task_panicked = true`
        // rather than zero stats silently replacing the real ones.
        // We can't ergonomically force the publisher to panic from
        // outside — simulate by synthesising a PublisherHandle
        // whose task IS a panicking spawn.
        let (shutdown_tx, _rx) = tokio::sync::watch::channel(false);
        let task: JoinHandle<Result<PublisherStats, PublisherError>> = tokio::spawn(async {
            panic!("synthetic publisher panic");
        });
        let handle = PublisherHandle { task, shutdown_tx };
        let stats = handle.join().await.unwrap();
        assert!(
            stats.task_panicked,
            "join must report task_panicked=true for panicked task"
        );
        assert_eq!(stats.events_published, 0);
    }

    #[tokio::test]
    async fn skip_op_advances_cursor_without_xadd() {
        // Phase 8.5 finding 1.1: `PublishOp::Skip` advances the
        // cursor the same way a published event would, but writes
        // nothing to the stream.
        let b = Arc::new(InMemoryBackend::new());
        let c = Cursors::new();
        let (tx, rx) = mpsc::channel(4);
        let handle = spawn(
            b.clone(),
            c.clone(),
            opts(1000, 1 << 20, OversizePolicy::SkipWithLog),
            rx,
            m(),
        );

        tx.send(PublishOp::Skip {
            relay: RELAY.to_string(),
            seq: 77,
        })
        .await
        .unwrap();
        drop(tx);

        let stats = handle.join().await.unwrap();
        assert_eq!(stats.events_published, 0);
        assert_eq!(stats.skip_advances, 1);
        assert_eq!(c.get(RELAY).await, Some(77));
        assert_eq!(b.xlen("firehose:events").await.unwrap(), 0);
    }

    /// The load-bearing test for Phase 8.5 review finding 1.1. The
    /// DESIGN.md §3 invariant — "cursor = last successfully XADDed
    /// seq" — held only if the publisher is the sole cursor writer.
    /// We verify that invariant in the presence of interleaved
    /// commit / skip / commit frames AND a blocked backend: the
    /// cursor must never move past a seq whose predecessor is still
    /// pending XADD.
    #[tokio::test]
    async fn skip_never_advances_cursor_past_pending_commits() {
        let b = Arc::new(InMemoryBackend::new());
        let c = Cursors::new();
        // Block every XADD. The publisher will enter its retry
        // loop on the first commit and never drain the channel.
        b.set_fail_mode(FailMode::FailNext(10_000)).await;

        let (tx, rx) = mpsc::channel::<PublishOp>(16);
        let handle = spawn(
            b.clone(),
            c.clone(),
            PublisherOptions {
                retry_initial: Duration::from_millis(5),
                retry_max: Duration::from_millis(20),
                ..opts(1000, 1 << 20, OversizePolicy::SkipWithLog)
            },
            rx,
            m(),
        );

        // Queue commit@100, skip@101, commit@102.
        tx.send(PublishOp::Publish(tiny_commit(1), 100))
            .await
            .unwrap();
        tx.send(PublishOp::Skip {
            relay: RELAY.to_string(),
            seq: 101,
        })
        .await
        .unwrap();
        tx.send(PublishOp::Publish(tiny_commit(2), 102))
            .await
            .unwrap();

        // Give the publisher time to pick up commit@100 and start
        // retrying.
        tokio::time::sleep(Duration::from_millis(80)).await;

        // Cursor must still be None. The pre-fix bug was: decoder
        // advanced to 101 on skip even though commit@100 hadn't
        // been XADDed yet. Now the skip is behind @100 in the
        // channel and the publisher processes in order.
        assert_eq!(
            c.get(RELAY).await,
            None,
            "cursor advanced past pending commit — \
             Phase 8.5 review finding 1.1 regression"
        );

        // Force shutdown; the task exits with commit@100 unpublished.
        let stats = handle.shutdown().await.unwrap();
        assert_eq!(stats.events_published, 0);
        assert_eq!(
            stats.skip_advances, 0,
            "publisher must not have processed the skip while blocked on 100"
        );
        assert_eq!(c.get(RELAY).await, None);
    }

    #[tokio::test]
    async fn skip_advances_cursor_in_channel_order_after_commit_succeeds() {
        // Mirror of the test above, but with a healthy backend.
        // commit@100 → skip@101 → commit@102 all process; the final
        // cursor must be 102, and intermediate observations must
        // show the cursor advancing monotonically through 100, 101,
        // 102 (i.e. the skip is processed between the commits, not
        // before).
        let b = Arc::new(InMemoryBackend::new());
        let c = Cursors::new();
        let (tx, rx) = mpsc::channel::<PublishOp>(16);
        let handle = spawn(
            b.clone(),
            c.clone(),
            opts(1000, 1 << 20, OversizePolicy::SkipWithLog),
            rx,
            m(),
        );

        tx.send(PublishOp::Publish(tiny_commit(1), 100))
            .await
            .unwrap();
        tx.send(PublishOp::Skip {
            relay: RELAY.to_string(),
            seq: 101,
        })
        .await
        .unwrap();
        tx.send(PublishOp::Publish(tiny_commit(2), 102))
            .await
            .unwrap();
        drop(tx);

        let stats = handle.join().await.unwrap();
        assert_eq!(stats.events_published, 2);
        assert_eq!(stats.skip_advances, 1);
        assert_eq!(c.get(RELAY).await, Some(102));
        assert_eq!(b.xlen("firehose:events").await.unwrap(), 2);
    }

    // ─── 2026-10-22 replay guard ──────────────────────────────────────

    fn commit_on(relay: &str, n: u64) -> Event {
        let Event::Commit(mut c) = tiny_commit(n) else {
            unreachable!()
        };
        c.relay = relay.into();
        Event::Commit(c)
    }

    async fn send_seqs(tx: &mpsc::Sender<PublishOp>, seqs: &[u64]) {
        for &s in seqs {
            tx.send(PublishOp::Publish(tiny_commit(s), s))
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    async fn events_at_or_below_saved_cursor_are_dropped_and_counted() {
        let b = Arc::new(InMemoryBackend::new());
        let c = Cursors::new();
        // As if loaded from Redis at startup, or published earlier.
        c.advance(RELAY, 100).await;
        let metrics = m();
        let (tx, rx) = mpsc::channel(16);
        let handle = spawn(
            b.clone(),
            c.clone(),
            opts(1000, 1 << 20, OversizePolicy::SkipWithLog),
            rx,
            metrics.clone(),
        );

        // 98, 99: replayed history. 100: equal = already published.
        // 101, 102: new.
        send_seqs(&tx, &[98, 99, 100, 101, 102]).await;
        drop(tx);

        let stats = handle.join().await.unwrap();
        assert_eq!(stats.events_in, 5);
        assert_eq!(stats.replayed_dropped, 3);
        assert_eq!(stats.events_published, 2);
        assert_eq!(
            metrics
                .replayed_events_dropped_total
                .load(Ordering::Relaxed),
            3
        );
        assert_eq!(metrics.relay_seq_resets_total.load(Ordering::Relaxed), 0);
        assert_eq!(b.xlen("firehose:events").await.unwrap(), 2);
        let seqs: Vec<_> = b
            .stream_entries("firehose:events")
            .await
            .into_iter()
            .map(|(_, _, fields)| {
                fields
                    .into_iter()
                    .find(|(k, _)| k == "seq")
                    .map(|(_, v)| String::from_utf8(v).unwrap())
                    .unwrap()
            })
            .collect();
        assert_eq!(seqs, vec!["101", "102"]);
        assert_eq!(c.get(RELAY).await, Some(102));
    }

    #[tokio::test]
    async fn replay_guard_is_per_relay() {
        // A high cursor on one relay must not drop another relay's
        // (independently numbered) events.
        const OTHER: &str = "wss://other.test/xrpc/com.atproto.sync.subscribeRepos";
        let b = Arc::new(InMemoryBackend::new());
        let c = Cursors::new();
        c.advance(RELAY, 1_000_000).await;
        let (tx, rx) = mpsc::channel(16);
        let handle = spawn(
            b.clone(),
            c.clone(),
            opts(1000, 1 << 20, OversizePolicy::SkipWithLog),
            rx,
            m(),
        );
        tx.send(PublishOp::Publish(commit_on(OTHER, 1), 5))
            .await
            .unwrap();
        tx.send(PublishOp::Publish(commit_on(RELAY, 2), 5))
            .await
            .unwrap();
        drop(tx);

        let stats = handle.join().await.unwrap();
        assert_eq!(stats.events_published, 1);
        assert_eq!(stats.replayed_dropped, 1);
        assert_eq!(c.get(OTHER).await, Some(5));
        assert_eq!(c.get(RELAY).await, Some(1_000_000));
    }

    #[tokio::test]
    async fn short_drop_runs_separated_by_progress_never_count_as_reset() {
        // Two separate overlap bursts, each well under the threshold,
        // with time passing between them: the clock restarts when the
        // relay advances, so neither is a reset.
        let b = Arc::new(InMemoryBackend::new());
        let c = Cursors::new();
        c.advance(RELAY, 100).await;
        let metrics = m();
        let (tx, rx) = mpsc::channel(16);
        let handle = spawn(
            b.clone(),
            c.clone(),
            PublisherOptions {
                relay_reset_after: Duration::from_millis(100),
                on_stale_cursor: StaleCursorPolicy::Exit,
                ..opts(1000, 1 << 20, OversizePolicy::SkipWithLog)
            },
            rx,
            metrics.clone(),
        );
        send_seqs(&tx, &[50]).await;
        tokio::time::sleep(Duration::from_millis(70)).await;
        send_seqs(&tx, &[101]).await;
        tokio::time::sleep(Duration::from_millis(70)).await;
        send_seqs(&tx, &[60, 102]).await;
        drop(tx);

        let stats = handle.join().await.unwrap();
        assert_eq!(stats.replayed_dropped, 2);
        assert_eq!(stats.events_published, 2);
        assert_eq!(metrics.relay_seq_resets_total.load(Ordering::Relaxed), 0);
        assert_eq!(c.get(RELAY).await, Some(102));
    }

    // ─── 0.2.0: resume entries and `_cap` ─────────────────────────────

    /// `(type, data, seq)` for every entry, oldest first.
    async fn entries(b: &InMemoryBackend) -> Vec<(String, serde_json::Value, Option<String>)> {
        b.stream_entries("firehose:events")
            .await
            .into_iter()
            .map(|(_, _, fields)| {
                let get = |k: &str| {
                    fields
                        .iter()
                        .find(|(f, _)| f == k)
                        .map(|(_, v)| String::from_utf8(v.clone()).unwrap())
                };
                (
                    get("type").unwrap(),
                    serde_json::from_str(&get("data").unwrap()).unwrap(),
                    get("seq"),
                )
            })
            .collect()
    }

    fn resume_opts() -> PublisherOptions {
        PublisherOptions {
            publish_resume: true,
            cap_field: Capabilities {
                resume: true,
                ..Capabilities::default()
            }
            .field_bytes(),
            ..opts(1000, 1 << 20, OversizePolicy::SkipWithLog)
        }
    }

    async fn marker(tx: &mpsc::Sender<PublishOp>, reason: ResumeReason) {
        tx.send(PublishOp::Resume {
            relay: RELAY.into(),
            reason,
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn outdated_cursor_resume_precedes_first_new_event_and_has_no_seq() {
        let b = Arc::new(InMemoryBackend::new());
        let c = Cursors::new();
        c.advance(RELAY, 100).await;
        let (tx, rx) = mpsc::channel(16);
        let handle = spawn(b.clone(), c.clone(), resume_opts(), rx, m());
        marker(&tx, ResumeReason::OutdatedCursor).await;
        send_seqs(&tx, &[500, 501]).await;
        drop(tx);

        let stats = handle.join().await.unwrap();
        assert_eq!(stats.resumes_published, 1);
        assert_eq!(stats.events_published, 2);
        let got = entries(&b).await;
        assert_eq!(got.len(), 3);
        let (t, data, seq) = &got[0];
        assert_eq!(t, "resume");
        assert_eq!(seq, &None, "resume entries carry no stream-level seq");
        assert_eq!(data["reason"], "outdated_cursor");
        assert_eq!(data["saved_cursor"], 100);
        assert_eq!(data["first_lost_seq"], 101);
        assert_eq!(data["continues_from"], 500);
        assert_eq!(data["_relay"], RELAY);
        assert_eq!(got[1].2.as_deref(), Some("500"));
        assert_eq!(got[2].2.as_deref(), Some("501"));
        // The resume entry itself never moved the cursor.
        assert_eq!(c.get(RELAY).await, Some(501));
    }

    #[tokio::test]
    async fn resume_is_never_published_for_frames_the_replay_guard_drops() {
        // An ordinary reconnect overlap: frames at or below the cursor
        // after a marker are dropped, and the resume waits for the
        // first event that really publishes.
        let b = Arc::new(InMemoryBackend::new());
        let c = Cursors::new();
        c.advance(RELAY, 100).await;
        let (tx, rx) = mpsc::channel(16);
        let handle = spawn(b.clone(), c.clone(), resume_opts(), rx, m());
        marker(&tx, ResumeReason::OutdatedCursor).await;
        send_seqs(&tx, &[90, 100]).await;
        // Only drops so far; nothing is published, resume included.
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(entries(&b).await.is_empty());
        send_seqs(&tx, &[300]).await;
        drop(tx);

        let stats = handle.join().await.unwrap();
        assert_eq!(stats.replayed_dropped, 2);
        assert_eq!(stats.resumes_published, 1);
        let got = entries(&b).await;
        let types: Vec<_> = got.iter().map(|(t, _, _)| t.as_str()).collect();
        assert_eq!(types, vec!["resume", "commit"]);
        assert_eq!(got[0].1["continues_from"], 300);
    }

    #[tokio::test]
    async fn no_saved_cursor_resume_has_null_bounds() {
        let b = Arc::new(InMemoryBackend::new());
        let c = Cursors::new();
        let (tx, rx) = mpsc::channel(16);
        let handle = spawn(b.clone(), c.clone(), resume_opts(), rx, m());
        marker(&tx, ResumeReason::NoSavedCursor).await;
        send_seqs(&tx, &[42]).await;
        drop(tx);

        handle.join().await.unwrap();
        let got = entries(&b).await;
        assert_eq!(got.len(), 2);
        let data = &got[0].1;
        assert_eq!(data["reason"], "no_saved_cursor");
        assert!(data["saved_cursor"].is_null());
        assert!(data["first_lost_seq"].is_null());
        assert_eq!(data["continues_from"], 42);
    }

    #[tokio::test]
    async fn resume_marker_with_no_gap_publishes_nothing_extra() {
        let b = Arc::new(InMemoryBackend::new());
        let c = Cursors::new();
        c.advance(RELAY, 100).await;
        let (tx, rx) = mpsc::channel(16);
        let handle = spawn(b.clone(), c.clone(), resume_opts(), rx, m());
        marker(&tx, ResumeReason::NoSavedCursor).await;
        send_seqs(&tx, &[101]).await;
        drop(tx);

        let stats = handle.join().await.unwrap();
        assert_eq!(stats.resumes_published, 0);
        let types: Vec<_> = entries(&b).await.into_iter().map(|(t, _, _)| t).collect();
        assert_eq!(types, vec!["commit"]);
    }

    #[tokio::test]
    async fn resume_is_emitted_ahead_of_a_forward_skip() {
        // The first op past the loss can be a skip (`#sync` not
        // published, or a fully filtered commit). It still marks where
        // the stream continues.
        let b = Arc::new(InMemoryBackend::new());
        let c = Cursors::new();
        c.advance(RELAY, 100).await;
        let (tx, rx) = mpsc::channel(16);
        let handle = spawn(b.clone(), c.clone(), resume_opts(), rx, m());
        marker(&tx, ResumeReason::OutdatedCursor).await;
        tx.send(PublishOp::Skip {
            relay: RELAY.into(),
            seq: 200,
        })
        .await
        .unwrap();
        send_seqs(&tx, &[201]).await;
        drop(tx);

        handle.join().await.unwrap();
        let got = entries(&b).await;
        let types: Vec<_> = got.iter().map(|(t, _, _)| t.as_str()).collect();
        assert_eq!(types, vec!["resume", "commit"]);
        assert_eq!(got[0].1["continues_from"], 200);
        assert_eq!(c.get(RELAY).await, Some(201));
    }

    #[tokio::test]
    async fn relay_reset_publishes_resume_at_the_rebase() {
        let b = Arc::new(InMemoryBackend::new());
        let c = Cursors::new();
        c.advance(RELAY, 1_000_000).await;
        let (tx, rx) = mpsc::channel(16);
        let handle = spawn(
            b.clone(),
            c.clone(),
            PublisherOptions {
                relay_reset_after: Duration::from_millis(50),
                on_stale_cursor: StaleCursorPolicy::LiveTip,
                ..resume_opts()
            },
            rx,
            m(),
        );
        send_seqs(&tx, &[1, 2]).await;
        tokio::time::sleep(Duration::from_millis(80)).await;
        send_seqs(&tx, &[3, 4]).await;
        drop(tx);

        let stats = handle.join().await.unwrap();
        assert_eq!(stats.resumes_published, 1);
        let got = entries(&b).await;
        let types: Vec<_> = got.iter().map(|(t, _, _)| t.as_str()).collect();
        assert_eq!(types, vec!["resume", "commit", "commit"]);
        let data = &got[0].1;
        assert_eq!(data["reason"], "relay_seq_reset");
        assert_eq!(data["saved_cursor"], 1_000_000);
        assert_eq!(data["first_lost_seq"], 1);
        assert_eq!(data["continues_from"], 3);
        assert_eq!(got[0].2, None);
    }

    #[tokio::test]
    async fn relay_reset_without_publish_resume_adds_no_entry() {
        let b = Arc::new(InMemoryBackend::new());
        let c = Cursors::new();
        c.advance(RELAY, 1_000_000).await;
        let (tx, rx) = mpsc::channel(16);
        let handle = spawn(
            b.clone(),
            c.clone(),
            PublisherOptions {
                relay_reset_after: Duration::from_millis(50),
                on_stale_cursor: StaleCursorPolicy::LiveTip,
                ..opts(1000, 1 << 20, OversizePolicy::SkipWithLog)
            },
            rx,
            m(),
        );
        send_seqs(&tx, &[1]).await;
        tokio::time::sleep(Duration::from_millis(80)).await;
        send_seqs(&tx, &[2]).await;
        drop(tx);

        let stats = handle.join().await.unwrap();
        assert_eq!(stats.resumes_published, 0);
        let types: Vec<_> = entries(&b).await.into_iter().map(|(t, _, _)| t).collect();
        assert_eq!(types, vec!["commit"]);
    }

    #[tokio::test]
    async fn every_entry_carries_the_configured_cap() {
        let b = Arc::new(InMemoryBackend::new());
        let c = Cursors::new();
        c.advance(RELAY, 10).await;
        let (tx, rx) = mpsc::channel(16);
        let handle = spawn(b.clone(), c.clone(), resume_opts(), rx, m());
        marker(&tx, ResumeReason::OutdatedCursor).await;
        send_seqs(&tx, &[20]).await;
        tx.send(PublishOp::Publish(
            Event::Sync(crate::event::SyncEvent {
                did: "did:plc:s".into(),
                rev: "3kzzz".into(),
                time: None,
                relay: RELAY.into(),
            }),
            21,
        ))
        .await
        .unwrap();
        drop(tx);

        handle.join().await.unwrap();
        let got = entries(&b).await;
        let types: Vec<_> = got.iter().map(|(t, _, _)| t.as_str()).collect();
        assert_eq!(types, vec!["resume", "commit", "sync"]);
        for (t, data, _) in &got {
            assert_eq!(data["_cap"], json!({"v": 1, "caps": ["resume"]}), "{t}");
        }
        assert_eq!(got[2].2.as_deref(), Some("21"));
        assert_eq!(c.get(RELAY).await, Some(21));
    }

    #[tokio::test]
    async fn relay_reset_under_live_tip_rebases_cursor_and_resumes_publishing() {
        // A relay that restarted its numbering at 1 while our cursor
        // is 1_000_000. After `relay_reset_after` of drops with no
        // advance, live_tip accepts the new numbering.
        let b = Arc::new(InMemoryBackend::new());
        let c = Cursors::new();
        c.advance(RELAY, 1_000_000).await;
        let metrics = m();
        let (tx, rx) = mpsc::channel(16);
        let handle = spawn(
            b.clone(),
            c.clone(),
            PublisherOptions {
                relay_reset_after: Duration::from_millis(50),
                on_stale_cursor: StaleCursorPolicy::LiveTip,
                ..opts(1000, 1 << 20, OversizePolicy::SkipWithLog)
            },
            rx,
            metrics.clone(),
        );
        send_seqs(&tx, &[1, 2]).await;
        tokio::time::sleep(Duration::from_millis(80)).await;
        send_seqs(&tx, &[3, 4]).await;
        drop(tx);

        let stats = handle.join().await.unwrap();
        assert_eq!(stats.replayed_dropped, 2, "1 and 2 fell inside the window");
        assert_eq!(
            stats.events_published, 2,
            "3 triggers the rebase, 4 follows"
        );
        assert_eq!(metrics.relay_seq_resets_total.load(Ordering::Relaxed), 1);
        assert_eq!(c.get(RELAY).await, Some(4));
    }

    #[tokio::test]
    async fn relay_reset_under_exit_raises_one_policy_exit_and_keeps_dropping() {
        let b = Arc::new(InMemoryBackend::new());
        let c = Cursors::new();
        c.advance(RELAY, 1_000_000).await;
        let metrics = m();
        let (exit_tx, mut exit_rx) = mpsc::unbounded_channel();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let (tx, rx) = mpsc::channel(16);
        let handle = spawn(
            b.clone(),
            c.clone(),
            PublisherOptions {
                relay_reset_after: Duration::from_millis(50),
                on_stale_cursor: StaleCursorPolicy::Exit,
                policy_exit: Some(PolicyExitSink {
                    policy_exit_tx: exit_tx,
                    shutdown_tx,
                }),
                ..opts(1000, 1 << 20, OversizePolicy::SkipWithLog)
            },
            rx,
            metrics.clone(),
        );
        send_seqs(&tx, &[1]).await;
        tokio::time::sleep(Duration::from_millis(80)).await;
        send_seqs(&tx, &[2, 3]).await;
        drop(tx);

        let stats = handle.join().await.unwrap();
        // Nothing below the cursor is ever published under `exit`,
        // and the cursor never moves back.
        assert_eq!(stats.events_published, 0);
        assert_eq!(stats.replayed_dropped, 3);
        assert_eq!(b.xlen("firehose:events").await.unwrap(), 0);
        assert_eq!(c.get(RELAY).await, Some(1_000_000));
        assert_eq!(metrics.relay_seq_resets_total.load(Ordering::Relaxed), 1);

        let exit = exit_rx.try_recv().expect("policy exit raised");
        assert_eq!(exit.task, "publisher");
        assert!(
            exit.reason.contains("on_stale_cursor=exit"),
            "{}",
            exit.reason
        );
        assert!(
            exit.reason.contains("DEL firehose:cursor:"),
            "{}",
            exit.reason
        );
        assert!(exit_rx.try_recv().is_err(), "exit must fire once per run");
        assert!(*shutdown_rx.borrow(), "global shutdown flipped");
    }

    // ─── 0.3.0: the cursor argument and rebase_cursor ─────────────────

    #[tokio::test]
    async fn published_events_pass_their_relay_cursor_and_resume_entries_pass_none() {
        let b = Arc::new(InMemoryBackend::new());
        let c = Cursors::new();
        c.advance(RELAY, 100).await;
        let (tx, rx) = mpsc::channel(16);
        let handle = spawn(b.clone(), c.clone(), resume_opts(), rx, m());
        marker(&tx, ResumeReason::OutdatedCursor).await;
        send_seqs(&tx, &[500, 501]).await;
        drop(tx);
        handle.join().await.unwrap();

        let types: Vec<_> = entries(&b).await.into_iter().map(|(t, _, _)| t).collect();
        assert_eq!(types, vec!["resume", "commit", "commit"]);
        assert_eq!(
            b.xadd_cursors().await,
            vec![
                None,
                Some((RELAY.to_string(), 500)),
                Some((RELAY.to_string(), 501)),
            ],
            "the cursor argument must match what each entry covers"
        );
        assert!(b.rebases().await.is_empty(), "no reset, no rebase");
    }

    #[tokio::test]
    async fn accepted_relay_reset_rebases_the_backend_cursor_before_publishing() {
        let b = Arc::new(InMemoryBackend::new());
        let c = Cursors::new();
        c.advance(RELAY, 1_000_000).await;
        let (tx, rx) = mpsc::channel(16);
        let handle = spawn(
            b.clone(),
            c.clone(),
            PublisherOptions {
                relay_reset_after: Duration::from_millis(50),
                on_stale_cursor: StaleCursorPolicy::LiveTip,
                ..resume_opts()
            },
            rx,
            m(),
        );
        send_seqs(&tx, &[1, 2]).await;
        tokio::time::sleep(Duration::from_millis(80)).await;
        // Fail the first two backend calls after the reset is detected:
        // both land on rebase_cursor, which must be retried, and
        // nothing may be published until it succeeds.
        b.set_fail_mode(FailMode::FailNext(2)).await;
        send_seqs(&tx, &[3, 4]).await;
        drop(tx);

        let stats = handle.join().await.unwrap();
        assert_eq!(stats.redis_errors, 2, "both failures hit the rebase");
        assert_eq!(
            b.rebases().await,
            vec![(RELAY.to_string(), 2)],
            "one rebase, to just below the triggering seq"
        );
        // Had an xadd run before the rebase succeeded, it would have
        // consumed a failure token and the rebase count would differ.
        let types: Vec<_> = entries(&b).await.into_iter().map(|(t, _, _)| t).collect();
        assert_eq!(types, vec!["resume", "commit", "commit"]);
        assert_eq!(
            b.xadd_cursors().await,
            vec![
                None,
                Some((RELAY.to_string(), 3)),
                Some((RELAY.to_string(), 4)),
            ]
        );
        assert_eq!(c.get(RELAY).await, Some(4));
    }

    #[tokio::test]
    async fn shutdown_during_a_failing_rebase_publishes_nothing() {
        let b = Arc::new(InMemoryBackend::new());
        let c = Cursors::new();
        c.advance(RELAY, 1_000_000).await;
        let (tx, rx) = mpsc::channel(16);
        let handle = spawn(
            b.clone(),
            c.clone(),
            PublisherOptions {
                relay_reset_after: Duration::from_millis(50),
                on_stale_cursor: StaleCursorPolicy::LiveTip,
                ..opts(1000, 1 << 20, OversizePolicy::SkipWithLog)
            },
            rx,
            m(),
        );
        send_seqs(&tx, &[1]).await;
        tokio::time::sleep(Duration::from_millis(80)).await;
        b.set_fail_mode(FailMode::FailNext(10_000)).await;
        send_seqs(&tx, &[2]).await;
        tokio::time::sleep(Duration::from_millis(60)).await;

        let stats = timeout(Duration::from_secs(2), handle.shutdown())
            .await
            .expect("shutdown must break the rebase retry")
            .unwrap();
        assert!(stats.redis_errors > 0);
        assert_eq!(stats.events_published, 0);
        assert!(b.rebases().await.is_empty());
        assert_eq!(b.xlen("firehose:events").await.unwrap(), 0);
    }

    #[test]
    fn cursor_reset_instruction_names_the_right_tool_for_each_store() {
        let redis = CursorStore::Redis.reset_instruction(RELAY);
        assert!(redis.contains(&format!(
            "redis-cli -u \"$REDIS_URL\" DEL {}",
            cursor_key(RELAY)
        )));
        let store = CursorStore::StateStore.reset_instruction(RELAY);
        assert!(store.contains(&format!(
            "horizon-firehose state reset-cursor --relay {RELAY}"
        )));
        assert!(!store.contains("redis-cli"));
    }

    #[tokio::test]
    async fn stale_cursor_exit_in_state_store_mode_names_reset_cursor() {
        let b = Arc::new(InMemoryBackend::new());
        let c = Cursors::new();
        c.advance(RELAY, 1_000_000).await;
        let (exit_tx, mut exit_rx) = mpsc::unbounded_channel();
        let (shutdown_tx, _shutdown_rx) = watch::channel(false);
        let (tx, rx) = mpsc::channel(16);
        let handle = spawn(
            b.clone(),
            c.clone(),
            PublisherOptions {
                relay_reset_after: Duration::from_millis(50),
                on_stale_cursor: StaleCursorPolicy::Exit,
                policy_exit: Some(PolicyExitSink {
                    policy_exit_tx: exit_tx,
                    shutdown_tx,
                }),
                cursor_store: CursorStore::StateStore,
                ..opts(1000, 1 << 20, OversizePolicy::SkipWithLog)
            },
            rx,
            m(),
        );
        send_seqs(&tx, &[1]).await;
        tokio::time::sleep(Duration::from_millis(80)).await;
        send_seqs(&tx, &[2]).await;
        drop(tx);
        handle.join().await.unwrap();

        let exit = exit_rx.try_recv().expect("a policy exit");
        assert!(
            exit.reason
                .contains("horizon-firehose state reset-cursor --relay"),
            "{}",
            exit.reason
        );
        assert!(!exit.reason.contains("redis-cli"), "{}", exit.reason);
    }

    // ─── Flushed events, barriers and the backfill channel ─────────

    fn backfill_entry(chunk: u64, bytes: usize) -> BackfillOp {
        let data = format!(
            r#"{{"repo":"did:plc:bf","chunk":{chunk},"pad":"{}"}}"#,
            "x".repeat(bytes)
        );
        BackfillOp::Entry(BackfillEntry {
            repo: "did:plc:bf".into(),
            generation: 1,
            chunk,
            data: data.into_bytes(),
        })
    }

    fn backfill_input(
        rx: mpsc::Receiver<BackfillOp>,
        share: u32,
    ) -> (BackfillInput, watch::Sender<bool>) {
        let (stop_tx, stop) = watch::channel(false);
        (BackfillInput { rx, share, stop }, stop_tx)
    }

    /// A flushed event is an ordinary entry with no stream-level seq.
    /// It moves no cursor and is not subject to the replay guard: the
    /// cursor passed its seq long ago, when it was buffered.
    #[tokio::test]
    async fn flushed_events_have_no_seq_move_no_cursor_and_pass_the_replay_guard() {
        let b = Arc::new(InMemoryBackend::new());
        let c = Cursors::new();
        let (tx, rx) = mpsc::channel(16);
        let metrics = m();
        let handle = spawn(
            b.clone(),
            c.clone(),
            opts(1000, 1 << 20, OversizePolicy::SkipWithLog),
            rx,
            metrics.clone(),
        );
        send_seqs(&tx, &[100]).await;
        // Marked pending: a flushed event must not trigger it.
        marker(&tx, ResumeReason::NoSavedCursor).await;
        tx.send(PublishOp::Flushed(commit_on(RELAY, 7)))
            .await
            .unwrap();
        tx.send(PublishOp::Flushed(Event::Identity(IdentityEvent {
            did: "did:plc:flushed".into(),
            handle: None,
            relay: RELAY.into(),
        })))
        .await
        .unwrap();
        drop(tx);
        let stats = handle.join().await.unwrap();

        let all = entries(&b).await;
        let shape: Vec<(&str, Option<&str>)> = all
            .iter()
            .map(|(t, _, seq)| (t.as_str(), seq.as_deref()))
            .collect();
        assert_eq!(
            shape,
            vec![
                ("commit", Some("100")),
                ("commit", None),
                ("identity", None)
            ]
        );
        assert_eq!(all[1].1["live"], true, "a flushed commit is a live event");
        assert!(all[1].1.get("_cap").is_some());
        assert_eq!(c.get(RELAY).await, Some(100), "the cursor did not move");
        assert_eq!(
            b.xadd_cursors().await,
            vec![Some((RELAY.to_string(), 100)), None, None],
            "flushed entries pass no cursor to the backend"
        );
        assert_eq!(stats.flushed_published, 2);
        assert_eq!(stats.replayed_dropped, 0);
        assert_eq!(stats.resumes_published, 0);
        assert_eq!(metrics.events_total.load(Ordering::Relaxed), 3);
    }

    /// The barrier is answered only after the entries sent before it
    /// are written, even when writing them needs retries.
    #[tokio::test]
    async fn barrier_is_answered_after_everything_before_it_is_written() {
        let b = Arc::new(InMemoryBackend::new());
        let (tx, rx) = mpsc::channel(16);
        let handle = spawn(
            b.clone(),
            Cursors::new(),
            opts(1000, 1 << 20, OversizePolicy::SkipWithLog),
            rx,
            m(),
        );
        b.set_fail_mode(FailMode::FailNext(3)).await;
        tx.send(PublishOp::Flushed(commit_on(RELAY, 1)))
            .await
            .unwrap();
        tx.send(PublishOp::Flushed(commit_on(RELAY, 2)))
            .await
            .unwrap();
        let (barrier, answered) = oneshot::channel();
        tx.send(PublishOp::Barrier(barrier)).await.unwrap();
        // Queued behind the barrier: not written when it is answered.
        send_seqs(&tx, &[50]).await;

        timeout(Duration::from_secs(5), answered)
            .await
            .expect("the barrier must be answered")
            .expect("answered, not dropped");
        let written = b.xlen("firehose:events").await.unwrap();
        assert!(
            (2..=3).contains(&written),
            "both flushed events are written before the answer, got {written}"
        );
        drop(tx);
        let stats = handle.join().await.unwrap();
        assert!(stats.redis_errors >= 3, "the retries happened");
        assert_eq!(stats.barriers_answered, 1);
    }

    /// A publisher that is forced out drops what is queued, barrier
    /// included: the waiting side sees an error, never a false "written".
    #[tokio::test]
    async fn barrier_is_dropped_unanswered_when_the_publisher_is_forced_out() {
        let b = Arc::new(InMemoryBackend::new());
        b.set_fail_mode(FailMode::FailNext(usize::MAX)).await;
        let (tx, rx) = mpsc::channel(16);
        let handle = spawn(
            b.clone(),
            Cursors::new(),
            opts(1000, 1 << 20, OversizePolicy::SkipWithLog),
            rx,
            m(),
        );
        tx.send(PublishOp::Flushed(commit_on(RELAY, 1)))
            .await
            .unwrap();
        let (barrier, answered) = oneshot::channel();
        tx.send(PublishOp::Barrier(barrier)).await.unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;

        let stats = timeout(Duration::from_secs(5), handle.shutdown())
            .await
            .unwrap()
            .unwrap();
        assert!(
            timeout(Duration::from_secs(5), answered)
                .await
                .unwrap()
                .is_err(),
            "an unwritten flush must not be confirmed"
        );
        assert_eq!(stats.flushed_published, 0);
        assert_eq!(stats.barriers_answered, 0);
        assert_eq!(b.xlen("firehose:events").await.unwrap(), 0);
    }

    /// With both inputs full, one backfill entry is taken after every
    /// `share` pipeline items: neither side starves the other.
    #[tokio::test]
    async fn one_backfill_item_is_taken_after_every_share_pipeline_items() {
        let b = Arc::new(InMemoryBackend::new());
        let c = Cursors::new();
        let (tx, rx) = mpsc::channel(64);
        let (bf_tx, bf_rx) = mpsc::channel(64);
        // Everything is queued before the publisher starts, so both
        // inputs are ready at every step.
        send_seqs(&tx, &(1..=12).collect::<Vec<u64>>()).await;
        for chunk in 0..5 {
            bf_tx.send(backfill_entry(chunk, 8)).await.unwrap();
        }
        let (input, _stop_tx) = backfill_input(bf_rx, 4);
        let handle = spawn_with_backfill(
            b.clone(),
            c.clone(),
            opts(1000, 1 << 20, OversizePolicy::SkipWithLog),
            rx,
            Some(input),
            m(),
        );
        drop(tx);
        let stats = handle.join().await.unwrap();

        let all = entries(&b).await;
        let order: Vec<String> = all
            .iter()
            .map(|(t, data, seq)| match t.as_str() {
                "backfill" => {
                    assert_eq!(*seq, None, "a backfill entry has no stream-level seq");
                    format!("b{}", data["chunk"])
                }
                _ => seq.clone().unwrap(),
            })
            .collect();
        assert_eq!(
            order,
            vec![
                "1", "2", "3", "4", "b0", "5", "6", "7", "8", "b1", "9", "10", "11", "12", "b2"
            ],
            "the publisher exits when the pipeline closes; it does not wait for the rest of \
             the backfill"
        );
        assert_eq!(stats.backfill_entries_published, 3);
        assert_eq!(c.get(RELAY).await, Some(12));
        let cursors = b.xadd_cursors().await;
        assert_eq!(cursors[4], None, "a backfill entry passes no cursor");
    }

    #[tokio::test]
    async fn backfill_flows_while_the_pipeline_is_idle_and_its_barrier_follows_the_entries() {
        let b = Arc::new(InMemoryBackend::new());
        let (tx, rx) = mpsc::channel::<PublishOp>(8);
        let (bf_tx, bf_rx) = mpsc::channel(8);
        let (input, _stop_tx) = backfill_input(bf_rx, 4);
        let handle = spawn_with_backfill(
            b.clone(),
            Cursors::new(),
            opts(1000, 1 << 20, OversizePolicy::SkipWithLog),
            rx,
            Some(input),
            m(),
        );
        b.set_fail_mode(FailMode::FailNext(2)).await;
        for chunk in 0..3 {
            bf_tx.send(backfill_entry(chunk, 8)).await.unwrap();
        }
        let (barrier, answered) = oneshot::channel();
        bf_tx.send(BackfillOp::Barrier(barrier)).await.unwrap();
        timeout(Duration::from_secs(5), answered)
            .await
            .expect("the barrier must be answered")
            .unwrap();
        assert_eq!(
            b.xlen("firehose:events").await.unwrap(),
            3,
            "every entry before the barrier is written when it is answered"
        );
        drop(tx);
        let stats = handle.join().await.unwrap();
        assert_eq!(stats.backfill_entries_published, 3);
        assert_eq!(stats.barriers_answered, 1);
    }

    /// At the shutdown signal the backfill channel is dropped with what
    /// is queued in it; the pipeline is still drained to the end.
    #[tokio::test]
    async fn stop_signal_drops_the_backfill_channel_and_the_pipeline_still_drains() {
        let b = Arc::new(InMemoryBackend::new());
        let c = Cursors::new();
        let (tx, rx) = mpsc::channel(64);
        let (bf_tx, bf_rx) = mpsc::channel(64);
        send_seqs(&tx, &[1, 2, 3, 4, 5, 6]).await;
        for chunk in 0..3 {
            bf_tx.send(backfill_entry(chunk, 8)).await.unwrap();
        }
        let (barrier, answered) = oneshot::channel();
        bf_tx.send(BackfillOp::Barrier(barrier)).await.unwrap();
        let (input, stop_tx) = backfill_input(bf_rx, 1);
        stop_tx.send(true).unwrap();
        let handle = spawn_with_backfill(
            b.clone(),
            c.clone(),
            opts(1000, 1 << 20, OversizePolicy::SkipWithLog),
            rx,
            Some(input),
            m(),
        );
        assert!(
            timeout(Duration::from_secs(5), answered)
                .await
                .unwrap()
                .is_err(),
            "a queued barrier is dropped, not answered"
        );
        // A worker's next send fails.
        timeout(Duration::from_secs(5), bf_tx.closed())
            .await
            .expect("the channel is closed for the workers");
        assert!(bf_tx.send(backfill_entry(9, 8)).await.is_err());

        drop(tx);
        let stats = handle.join().await.unwrap();
        assert_eq!(stats.events_published, 6, "the pipeline was drained");
        assert_eq!(stats.backfill_entries_published, 0);
        assert!(entries(&b).await.iter().all(|(t, _, _)| t == "commit"));
        assert_eq!(c.get(RELAY).await, Some(6));
    }

    #[tokio::test]
    async fn oversize_entries_without_a_seq_follow_on_oversize_and_move_no_cursor() {
        // skip_with_log: dropped and counted; the cursor stays put.
        let b = Arc::new(InMemoryBackend::new());
        let c = Cursors::new();
        let (tx, rx) = mpsc::channel(16);
        let (bf_tx, bf_rx) = mpsc::channel(16);
        let (input, _stop_tx) = backfill_input(bf_rx, 4);
        let metrics = m();
        let handle = spawn_with_backfill(
            b.clone(),
            c.clone(),
            opts(1000, 800, OversizePolicy::SkipWithLog),
            rx,
            Some(input),
            metrics.clone(),
        );
        send_seqs(&tx, &[10]).await;
        let mut big = commit_on(RELAY, 11);
        if let Event::Commit(commit) = &mut big {
            commit.ops[0].record = Some(json!({"text": "y".repeat(2000)}));
        }
        tx.send(PublishOp::Flushed(big)).await.unwrap();
        bf_tx.send(backfill_entry(0, 2000)).await.unwrap();
        bf_tx.send(backfill_entry(1, 8)).await.unwrap();
        let (barrier, answered) = oneshot::channel();
        bf_tx.send(BackfillOp::Barrier(barrier)).await.unwrap();
        timeout(Duration::from_secs(5), answered)
            .await
            .unwrap()
            .unwrap();
        drop(tx);
        let stats = handle.join().await.unwrap();
        let types: Vec<String> = entries(&b).await.into_iter().map(|(t, _, _)| t).collect();
        assert_eq!(types.iter().filter(|t| *t == "commit").count(), 1);
        assert_eq!(types.iter().filter(|t| *t == "backfill").count(), 1);
        assert_eq!(stats.events_oversize_skipped, 2);
        assert_eq!(stats.flushed_published, 0);
        assert_eq!(metrics.oversize_events_total.load(Ordering::Relaxed), 2);
        assert_eq!(c.get(RELAY).await, Some(10));

        // fail_hard: the publisher stops with an error naming the repo.
        let b = Arc::new(InMemoryBackend::new());
        let (tx, rx) = mpsc::channel::<PublishOp>(16);
        let (bf_tx, bf_rx) = mpsc::channel(16);
        let (input, _stop_tx) = backfill_input(bf_rx, 4);
        let handle = spawn_with_backfill(
            b.clone(),
            Cursors::new(),
            opts(1000, 800, OversizePolicy::FailHard),
            rx,
            Some(input),
            m(),
        );
        bf_tx.send(backfill_entry(0, 2000)).await.unwrap();
        let err = timeout(Duration::from_secs(5), handle.join())
            .await
            .unwrap()
            .unwrap_err();
        match err {
            PublisherError::UnsequencedOversizeFailHard {
                kind, repo, max, ..
            } => {
                assert_eq!(kind, "backfill");
                assert_eq!(repo, "did:plc:bf");
                assert_eq!(max, 800);
            }
            other => panic!("wrong error: {other}"),
        }
        assert_eq!(b.xlen("firehose:events").await.unwrap(), 0);
        drop(tx);
    }

    #[tokio::test]
    async fn an_unverifiable_op_that_reaches_the_publisher_only_moves_the_cursor() {
        let b = Arc::new(InMemoryBackend::new());
        let c = Cursors::new();
        let (tx, rx) = mpsc::channel(16);
        let handle = spawn(
            b.clone(),
            c.clone(),
            opts(1000, 1 << 20, OversizePolicy::SkipWithLog),
            rx,
            m(),
        );
        tx.send(PublishOp::Unverifiable(commit_on(RELAY, 1), 33))
            .await
            .unwrap();
        drop(tx);
        let stats = handle.join().await.unwrap();
        assert_eq!(b.xlen("firehose:events").await.unwrap(), 0);
        assert_eq!(c.get(RELAY).await, Some(33));
        assert_eq!(stats.skip_advances, 1);
    }
}
