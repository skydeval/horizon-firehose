//! Phase 6: structured metrics.
//!
//! A single [`Metrics`] struct holds atomic monotonic counters that
//! every task increments on the hot path. A 10-second emitter task
//! samples those counters, diffs against the previous sample, and
//! emits a `periodic_metrics` tracing event matching the DESIGN.md §4
//! schema. Gauges (channel depths, cursor ages, oldest stream entry
//! age) are sampled at emission time from their live sources —
//! [`mpsc::WeakSender`] for channels, [`crate::cursor::Cursors`] for
//! cursor ages, and [`crate::backend::StreamBackend::oldest_event_timestamp`]
//! for the stream's oldest entry.
//!
//! # Why monotonic totals + delta at emission, not swap-reset
//!
//! Two common shapes for "X-in-window" counters:
//!
//! 1. `AtomicU64::swap(0, …)` to atomically read-and-reset. One
//!    counter per metric, but the shutdown_metrics event has to be
//!    computed separately (you'd need a second cumulative counter
//!    anyway) — so the "one counter" saving is illusory.
//!
//! 2. Monotonic total + emitter-side delta. One counter per metric,
//!    the emitter holds a `last_sample` snapshot and subtracts. The
//!    shutdown path reads the totals directly without any bookkeeping.
//!
//! Phase 6 uses (2). Fewer atomic writes on the hot path (no extra
//! "total" store per event) and one canonical source for shutdown
//! reporting. The emitter's local state is the cost.
//!
//! # Shutdown model
//!
//! The emitter observes the global shutdown watch directly — it is
//! not in the pipeline cascade (nothing downstream cares if it's
//! running) so there's no channel-close signal to rely on. On
//! shutdown it simply exits; [`crate::main`] emits the final
//! `shutdown_metrics` event from the cumulative totals after the
//! pipeline cascade has drained.
//!
//! # Fields of the optional features
//!
//! Tracked repos, backfill, verification and the WebSocket output each
//! add one field to `periodic_metrics`: `repos`, `backfill`, `verify`
//! and `outbox`. Each is a JSON object (like `channel_depths`), and is
//! present only while its feature is on, so the event of a
//! configuration without them is unchanged. `did_cache_entries` is a
//! plain number, present whenever DIDs are resolved. The sources are in
//! [`FeatureSources`]; counters are read as totals and reported as the
//! difference from the previous tick, like every other `*_in_window`
//! field.
//!
//! They are grouped rather than written as one field each because a
//! `tracing` event holds at most 32 fields, and the event had 21
//! before them.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use std::collections::BTreeMap;

use serde::Serialize;
use tokio::sync::{Mutex, mpsc, watch};
use tokio::task::JoinHandle;
use tracing::{debug, info};

use crate::backend::StreamBackend;
use crate::backfill::BackfillCounters;
use crate::cursor::Cursors;
use crate::gate::{GateGauges, GateSnapshot, GateStats};
use crate::outbox::StreamHub;
use crate::store::Store;
use crate::verify::VerifyCounters;
use crate::ws_reader::WsStateReader;

/// Counters and a small reconnect-history ring buffer shared across
/// the pipeline. Every field is lock-free except the ring buffer,
/// which is contended only by the ws_reader task (single writer).
#[derive(Debug, Default)]
pub struct Metrics {
    /// Total successful XADDs since startup. DESIGN.md §4
    /// `total_events_published`.
    pub events_total: AtomicU64,
    /// Total JSON bytes XADDed to the stream.
    pub bytes_total: AtomicU64,
    /// Total CBOR/CAR decode failures. DESIGN.md §4
    /// `total_decode_errors` on shutdown, `decode_errors_in_window`
    /// per period.
    pub decode_errors_total: AtomicU64,
    /// Total Redis XADD/SET failures observed by the publisher's
    /// retry loop. DESIGN.md §4 `total_redis_errors`.
    pub redis_errors_total: AtomicU64,
    /// Total records with a `$type` we couldn't classify. Phase 6
    /// exposes the metric but leaves the counter at 0 — actual
    /// classification wants a lexicon registry and lands in a later
    /// phase.
    pub unknown_type_count_total: AtomicU64,
    /// Total events exceeding `max_event_size_bytes`.
    pub oversize_events_total: AtomicU64,
    /// Total firehose frames the decoder explicitly *skipped* (e.g.
    /// `#sync`). Phase 3 finding: these still advance the cursor but
    /// produce no Redis entry; distinct from decode errors.
    pub skipped_frames_total: AtomicU64,
    /// Total firehose frames carrying a type name we don't know.
    /// Phase 3 finding: kept separate from `decode_errors_total` so
    /// operators can alert on "ATProto added a frame type" without
    /// alerting on every corrupted CBOR frame.
    pub unknown_frame_types_total: AtomicU64,

    /// Total reconnects observed by the ws_reader supervisor. Also
    /// reported on the supervisor's own structured log lines, but
    /// we mirror here so the metrics emitter has a single source of
    /// truth.
    pub reconnects_total: AtomicU64,

    /// Phase 8.5 review finding 3.5: counts panics the decoder task
    /// caught via `std::panic::catch_unwind`. Stack overflows are
    /// not catchable (SIGABRT), so this counts everything *else*
    /// that went wrong during decode: arithmetic panics, slice
    /// out-of-bounds, unexpected unwraps in dependencies.
    pub decoder_panics_total: AtomicU64,

    /// Phase 8.5 review finding 3.4: times the decoder's consecutive
    /// error threshold was reached and it asked the supervisor for a
    /// failover. Proxy for "relay is sending garbage" — alert on any
    /// sustained increase.
    pub decoder_circuit_opens_total: AtomicU64,

    /// 2026-10-22 replay guard: events the publisher did **not** XADD
    /// because their seq was at or below the cursor already published
    /// for their relay — a relay replaying history we already sent
    /// downstream. A non-zero rate outside a brief reconnect overlap
    /// means a relay is ignoring or misreading our `?cursor=`.
    pub replayed_events_dropped_total: AtomicU64,

    /// Times the replay guard concluded a relay had reset its
    /// sequence (drops ran for `cursor.relay_reset_after_seconds`
    /// with no advance) and applied `on_stale_cursor`.
    pub relay_seq_resets_total: AtomicU64,

    /// Rolling reconnect history (for the `reconnects_last_hour`
    /// gauge) owned by the metrics struct. Written by ws_reader on
    /// each reconnect, read by the emitter on each tick. Capped at
    /// `RECONNECT_RING_CAP` to bound memory under pathological
    /// reconnect loops.
    pub reconnect_history: Mutex<std::collections::VecDeque<Instant>>,
}

const RECONNECT_RING_CAP: usize = 10_000;
const RECONNECT_HOUR: Duration = Duration::from_secs(3600);

impl Metrics {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub async fn record_reconnect(&self, now: Instant) {
        self.reconnects_total.fetch_add(1, Ordering::Relaxed);
        let mut h = self.reconnect_history.lock().await;
        h.push_back(now);
        if let Some(cutoff) = now.checked_sub(RECONNECT_HOUR) {
            while matches!(h.front(), Some(&t) if t < cutoff) {
                h.pop_front();
            }
        }
        while h.len() > RECONNECT_RING_CAP {
            h.pop_front();
        }
    }

    pub async fn reconnects_last_hour(&self, now: Instant) -> u64 {
        let mut h = self.reconnect_history.lock().await;
        if let Some(cutoff) = now.checked_sub(RECONNECT_HOUR) {
            while matches!(h.front(), Some(&t) if t < cutoff) {
                h.pop_front();
            }
        }
        h.len() as u64
    }

    fn load_snapshot(&self) -> CumulativeSnapshot {
        CumulativeSnapshot {
            events: self.events_total.load(Ordering::Relaxed),
            bytes: self.bytes_total.load(Ordering::Relaxed),
            decode_errors: self.decode_errors_total.load(Ordering::Relaxed),
            redis_errors: self.redis_errors_total.load(Ordering::Relaxed),
            unknown_type_count: self.unknown_type_count_total.load(Ordering::Relaxed),
            oversize_events: self.oversize_events_total.load(Ordering::Relaxed),
            skipped_frames: self.skipped_frames_total.load(Ordering::Relaxed),
            unknown_frame_types: self.unknown_frame_types_total.load(Ordering::Relaxed),
            reconnects: self.reconnects_total.load(Ordering::Relaxed),
            replayed_dropped: self.replayed_events_dropped_total.load(Ordering::Relaxed),
            relay_seq_resets: self.relay_seq_resets_total.load(Ordering::Relaxed),
        }
    }
}

#[derive(Debug, Default, Clone, Copy)]
struct CumulativeSnapshot {
    events: u64,
    bytes: u64,
    decode_errors: u64,
    redis_errors: u64,
    unknown_type_count: u64,
    oversize_events: u64,
    skipped_frames: u64,
    unknown_frame_types: u64,
    reconnects: u64,
    replayed_dropped: u64,
    relay_seq_resets: u64,
}

impl CumulativeSnapshot {
    fn delta(&self, prev: &Self) -> Self {
        Self {
            events: self.events.saturating_sub(prev.events),
            bytes: self.bytes.saturating_sub(prev.bytes),
            decode_errors: self.decode_errors.saturating_sub(prev.decode_errors),
            redis_errors: self.redis_errors.saturating_sub(prev.redis_errors),
            unknown_type_count: self
                .unknown_type_count
                .saturating_sub(prev.unknown_type_count),
            oversize_events: self.oversize_events.saturating_sub(prev.oversize_events),
            skipped_frames: self.skipped_frames.saturating_sub(prev.skipped_frames),
            unknown_frame_types: self
                .unknown_frame_types
                .saturating_sub(prev.unknown_frame_types),
            reconnects: self.reconnects.saturating_sub(prev.reconnects),
            replayed_dropped: self.replayed_dropped.saturating_sub(prev.replayed_dropped),
            relay_seq_resets: self.relay_seq_resets.saturating_sub(prev.relay_seq_resets),
        }
    }
}

/// WeakSender references for every bounded channel between tasks. The
/// emitter upgrades each one briefly to read capacity, then drops the
/// temporary Sender — so the metrics task does not keep channels open
/// after the producer has gone. Using `WeakSender` avoids a subtle
/// shutdown bug: if the emitter held a strong `Sender` clone, channel
/// close would only fire once the emitter exited, defeating the
/// cascade ordering in DESIGN.md §3.
#[derive(Clone)]
pub struct ChannelGauges {
    pub ws_to_decoder: mpsc::WeakSender<crate::ws_reader::Frame>,
    pub decoder_to_router: mpsc::WeakSender<crate::publisher::PublishOp>,
    pub router_to_publisher: mpsc::WeakSender<crate::publisher::PublishOp>,
}

impl ChannelGauges {
    /// Sample depth (messages buffered) for each channel. Returns
    /// `None` for a channel whose producer has already dropped its
    /// sender — at which point "depth" is meaningless: the channel
    /// is being drained, not written to.
    pub fn sample(&self) -> ChannelDepths {
        ChannelDepths {
            ws_to_decoder: depth(&self.ws_to_decoder),
            decoder_to_router: depth(&self.decoder_to_router),
            router_to_publisher: depth(&self.router_to_publisher),
        }
    }
}

fn depth<T>(w: &mpsc::WeakSender<T>) -> Option<u64> {
    w.upgrade()
        .map(|s| (s.max_capacity() - s.capacity()) as u64)
}

#[derive(Debug, Default, Clone, Copy, serde::Serialize)]
pub struct ChannelDepths {
    pub ws_to_decoder: Option<u64>,
    pub decoder_to_router: Option<u64>,
    pub router_to_publisher: Option<u64>,
}

/// Reads how many DID documents the resolver's cache holds.
pub type DidCacheGauge = Arc<dyn Fn() -> u64 + Send + Sync>;

/// The WebSocket output's parts the emitter reads.
#[derive(Clone)]
pub struct OutboxSource {
    pub store: Arc<Store>,
    pub hub: Arc<StreamHub>,
}

/// Where the fields of the optional features are read from. A source is
/// `None` when its feature is off, and its field is then absent from
/// `periodic_metrics`.
#[derive(Clone, Default)]
pub struct FeatureSources {
    /// Tracked mode: the repo gate.
    pub gate: Option<Arc<GateGauges>>,
    /// Tracked mode with backfill: the workers.
    pub backfill: Option<Arc<BackfillCounters>>,
    /// `verify.mode` other than `off`: the verifier.
    pub verify: Option<Arc<VerifyCounters>>,
    /// Whenever DIDs are resolved (verification or backfill).
    pub did_cache: Option<DidCacheGauge>,
    /// `output.kind = "websocket"`.
    pub outbox: Option<OutboxSource>,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct BackfillTotals {
    completed: u64,
    records: u64,
    missing_records: u64,
    bad_records: u64,
    signature_failures: u64,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct VerifyTotals {
    signature_failures: u64,
    inversion_failures: u64,
    op_proof_incomplete: u64,
    resolution_failures: u64,
    unverifiable_dropped: u64,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct OutboxSample {
    /// `None` when the store could not be read on this tick.
    depth: Option<u64>,
    unacked: Option<u64>,
    durable_lag: u64,
    clients: u64,
    takeovers: u64,
}

/// One reading of every feature source: totals and gauges.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
struct FeatureSample {
    gate: Option<GateSnapshot>,
    backfill: Option<BackfillTotals>,
    verify: Option<VerifyTotals>,
    did_cache_entries: Option<u64>,
    outbox: Option<OutboxSample>,
}

/// Retained entries the acknowledging client has not acknowledged.
/// Retained ids are contiguous from `oldest` to `last`. With no ack
/// position, nothing was ever acknowledged.
fn unacked_entries(depth: u64, oldest: Option<u64>, last: u64, ack: Option<u64>) -> u64 {
    let (Some(oldest), Some(ack)) = (oldest, ack) else {
        return depth;
    };
    last.saturating_sub(ack.max(oldest.saturating_sub(1)))
        .min(depth)
}

impl FeatureSources {
    async fn sample(&self) -> FeatureSample {
        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        let outbox = match &self.outbox {
            Some(source) => {
                let ack = source.hub.ack_position();
                let last = source.store.last_appended_id();
                let durable = source.store.durable_id();
                let read = source
                    .store
                    .run_blocking(|store| Ok((store.depth()?, store.oldest_id()?)))
                    .await
                    .ok();
                Some(OutboxSample {
                    depth: read.map(|(depth, _)| depth),
                    unacked: read.map(|(depth, oldest)| unacked_entries(depth, oldest, last, ack)),
                    durable_lag: last.saturating_sub(durable),
                    clients: source.hub.client_count(),
                    takeovers: source.hub.takeover_count(),
                })
            }
            None => None,
        };
        FeatureSample {
            gate: self.gate.as_ref().map(|gauges| gauges.read()),
            backfill: self.backfill.as_ref().map(|c| BackfillTotals {
                completed: load(&c.completed),
                records: load(&c.records),
                missing_records: load(&c.missing_records),
                bad_records: load(&c.bad_records),
                signature_failures: load(&c.signature_failures),
            }),
            verify: self.verify.as_ref().map(|c| VerifyTotals {
                signature_failures: load(&c.signature_failures),
                inversion_failures: load(&c.inversion_failures),
                op_proof_incomplete: load(&c.op_proof_incomplete),
                resolution_failures: load(&c.resolution_failures),
                unverifiable_dropped: load(&c.unverifiable_dropped),
            }),
            did_cache_entries: self.did_cache.as_ref().map(|read| read()),
            outbox,
        }
    }
}

/// `periodic_metrics.repos`.
#[derive(Serialize)]
struct ReposFields<'a> {
    tracked_repos: u64,
    repos_by_state: &'a BTreeMap<&'static str, u64>,
    repos_by_error_reason: &'a BTreeMap<String, u64>,
    gate_buffered_events: u64,
    gate_buffer_overflows_in_window: u64,
    repo_resets_in_window: ResetsByReason,
}

#[derive(Serialize)]
struct ResetsByReason {
    resync: u64,
    overflow: u64,
    sync: u64,
    unverifiable: u64,
    desynced_wake: u64,
}

/// `periodic_metrics.backfill`.
#[derive(Serialize)]
struct BackfillFields {
    backfills_completed_in_window: u64,
    backfill_records_in_window: u64,
    backfill_missing_records_in_window: u64,
    backfill_bad_records_in_window: u64,
}

/// `periodic_metrics.verify`.
#[derive(Serialize)]
struct VerifyFields {
    signature_failures_in_window: u64,
    inversion_failures_in_window: u64,
    op_proof_incomplete_in_window: u64,
    resolution_failures_in_window: u64,
    unverifiable_dropped_in_window: u64,
}

/// `periodic_metrics.outbox`.
#[derive(Serialize)]
struct OutboxFields {
    outbox_depth: Option<u64>,
    outbox_unacked: Option<u64>,
    outbox_durable_lag: u64,
    ws_clients: u64,
    ws_takeovers_in_window: u64,
}

/// The feature fields of one `periodic_metrics` event, each `None`
/// when its feature is off.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
struct FeatureFields {
    repos: Option<String>,
    backfill: Option<String>,
    verify: Option<String>,
    outbox: Option<String>,
    did_cache_entries: Option<u64>,
}

impl FeatureFields {
    /// The fields for the window between two readings.
    fn between(prev: &FeatureSample, now: &FeatureSample) -> Self {
        let prev_gate: GateStats = prev.gate.as_ref().map(|g| g.stats).unwrap_or_default();
        let prev_backfill = prev.backfill.unwrap_or_default();
        let prev_verify = prev.verify.unwrap_or_default();
        let prev_outbox = prev.outbox.unwrap_or_default();
        let gate_stats: GateStats = now.gate.as_ref().map(|g| g.stats).unwrap_or_default();

        let repos = now.gate.as_ref().map(|gate| {
            json(&ReposFields {
                tracked_repos: gate.tracked_repos,
                repos_by_state: &gate.repos_by_state,
                repos_by_error_reason: &gate.repos_by_error_reason,
                gate_buffered_events: gate.buffered_events,
                gate_buffer_overflows_in_window: gate
                    .stats
                    .buffer_overflows
                    .saturating_sub(prev_gate.buffer_overflows),
                repo_resets_in_window: ResetsByReason {
                    resync: gate
                        .stats
                        .resets_resync
                        .saturating_sub(prev_gate.resets_resync),
                    overflow: gate
                        .stats
                        .resets_overflow
                        .saturating_sub(prev_gate.resets_overflow),
                    sync: gate.stats.resets_sync.saturating_sub(prev_gate.resets_sync),
                    unverifiable: gate
                        .stats
                        .resets_unverifiable
                        .saturating_sub(prev_gate.resets_unverifiable),
                    desynced_wake: gate
                        .stats
                        .resets_desynced_wake
                        .saturating_sub(prev_gate.resets_desynced_wake),
                },
            })
        });
        let backfill = now.backfill.map(|b| {
            json(&BackfillFields {
                backfills_completed_in_window: b.completed.saturating_sub(prev_backfill.completed),
                backfill_records_in_window: b.records.saturating_sub(prev_backfill.records),
                backfill_missing_records_in_window: b
                    .missing_records
                    .saturating_sub(prev_backfill.missing_records),
                backfill_bad_records_in_window: b
                    .bad_records
                    .saturating_sub(prev_backfill.bad_records),
            })
        });
        let verify = now.verify.map(|v| {
            // A snapshot published although its commit signature did
            // not verify (`warn`) is a signature failure too, and an
            // unverifiable event the gate could only skip
            // (`repos.backfill = false`) is an unverifiable drop.
            let backfill_failures = now
                .backfill
                .unwrap_or_default()
                .signature_failures
                .saturating_sub(prev_backfill.signature_failures);
            let gate_dropped = gate_stats
                .unverifiable_dropped
                .saturating_sub(prev_gate.unverifiable_dropped);
            json(&VerifyFields {
                signature_failures_in_window: v
                    .signature_failures
                    .saturating_sub(prev_verify.signature_failures)
                    .saturating_add(backfill_failures),
                inversion_failures_in_window: v
                    .inversion_failures
                    .saturating_sub(prev_verify.inversion_failures),
                op_proof_incomplete_in_window: v
                    .op_proof_incomplete
                    .saturating_sub(prev_verify.op_proof_incomplete),
                resolution_failures_in_window: v
                    .resolution_failures
                    .saturating_sub(prev_verify.resolution_failures),
                unverifiable_dropped_in_window: v
                    .unverifiable_dropped
                    .saturating_sub(prev_verify.unverifiable_dropped)
                    .saturating_add(gate_dropped),
            })
        });
        let outbox = now.outbox.map(|o| {
            json(&OutboxFields {
                outbox_depth: o.depth,
                outbox_unacked: o.unacked,
                outbox_durable_lag: o.durable_lag,
                ws_clients: o.clients,
                ws_takeovers_in_window: o.takeovers.saturating_sub(prev_outbox.takeovers),
            })
        });
        Self {
            repos,
            backfill,
            verify,
            outbox,
            did_cache_entries: now.did_cache_entries,
        }
    }
}

fn json<T: Serialize>(value: &T) -> String {
    serde_json::to_string(value).unwrap_or_default()
}

/// An optional number as a log field: the number, or `null`, as JSON
/// writes it and as `periodic_metrics` logs
/// `oldest_event_age_seconds`. Log it with `%`.
pub(crate) fn json_or_null(value: Option<u64>) -> String {
    match value {
        Some(n) => n.to_string(),
        None => "null".to_string(),
    }
}

/// Handle to the spawned metrics emitter task.
pub struct EmitterHandle {
    pub(crate) task: JoinHandle<()>,
}

impl EmitterHandle {
    pub async fn join(self) {
        let _ = self.task.await;
    }
}

/// Spawn the periodic metrics emitter.
///
/// Every `interval` tick: loads the cumulative counter snapshot, diffs
/// against the previous tick, samples the channel and cursor gauges,
/// queries the backend for the oldest stream entry age, and emits a
/// single `periodic_metrics` tracing event.
///
/// Exits on `shutdown_rx.changed()` — the emitter is *not* in the
/// pipeline cascade, so it does not wait for any channel to close.
#[allow(clippy::too_many_arguments)]
pub fn spawn_emitter<B: StreamBackend>(
    metrics: Arc<Metrics>,
    channels: ChannelGauges,
    cursors: Cursors,
    ws_state: WsStateReader,
    backend: Arc<B>,
    stream_key: String,
    started_at: Instant,
    interval: Duration,
    shutdown_rx: watch::Receiver<bool>,
) -> EmitterHandle {
    spawn_emitter_with_features(
        metrics,
        channels,
        cursors,
        ws_state,
        backend,
        stream_key,
        started_at,
        interval,
        shutdown_rx,
        FeatureSources::default(),
    )
}

/// [`spawn_emitter`] with the sources of the optional features' fields.
#[allow(clippy::too_many_arguments)]
pub fn spawn_emitter_with_features<B: StreamBackend>(
    metrics: Arc<Metrics>,
    channels: ChannelGauges,
    cursors: Cursors,
    ws_state: WsStateReader,
    backend: Arc<B>,
    stream_key: String,
    started_at: Instant,
    interval: Duration,
    mut shutdown_rx: watch::Receiver<bool>,
    features: FeatureSources,
) -> EmitterHandle {
    let task = crate::spawn_instrumented("metrics_emitter", async move {
        let mut ticker = tokio::time::interval(interval);
        // The first tick fires immediately; skip it so we don't emit
        // a "just started, everything's zero" event on top of
        // startup_metrics.
        ticker.tick().await;

        let mut prev = metrics.load_snapshot();
        let mut prev_features = features.sample().await;
        let mut ticks: u64 = 0;

        loop {
            tokio::select! {
                biased;
                _ = shutdown_rx.changed() => {
                    debug!(ticks, "metrics emitter shutting down");
                    break;
                }
                _ = ticker.tick() => {
                    let now = Instant::now();
                    let current = metrics.load_snapshot();
                    let delta = current.delta(&prev);

                    let depths = channels.sample();
                    let cursor_ages = cursors.age_seconds(now).await;
                    let ws_snapshot = ws_state.snapshot(now).await;
                    // Phase 8.5 follow-up finding 4.6: distinguish
                    // three states for `oldest_event_age_seconds`:
                    //   (a) Redis reachable, stream has entries →
                    //       real age in seconds.
                    //   (b) Redis reachable, stream is empty →
                    //       `oldest_event_age_seconds = null`,
                    //       `redis_healthy = true`.
                    //   (c) Redis unreachable / XRANGE errored →
                    //       `oldest_event_age_seconds = null`,
                    //       `redis_healthy = false`.
                    // The old code reported `0` in all three cases,
                    // so alerts on "oldest_event_age_seconds > 300"
                    // couldn't fire during Redis outages. Operators
                    // should alert on `redis_healthy = false`
                    // instead for that class of incident.
                    //
                    // The read is raced against shutdown: the cascade
                    // joins this task, and a read that hangs must not
                    // hold it.
                    let oldest = tokio::select! {
                        biased;
                        _ = shutdown_rx.changed() => {
                            debug!(ticks, "metrics emitter shutting down during a backend read");
                            break;
                        }
                        oldest = backend.oldest_event_timestamp(&stream_key) => oldest,
                    };
                    let (oldest_age, redis_healthy) =
                        match oldest {
                            Ok(Some(ts)) => {
                                let age =
                                    (chrono::Utc::now() - ts).num_seconds().max(0) as u64;
                                (Some(age), true)
                            }
                            Ok(None) => (None, true),
                            Err(_) => (None, false),
                        };
                    let oldest_json = serde_json::to_string(&oldest_age).unwrap_or_default();
                    let feature_sample = features.sample().await;
                    let feature_fields =
                        FeatureFields::between(&prev_features, &feature_sample);

                    info!(
                        target: "horizon_firehose::metrics",
                        event_type = "periodic_metrics",
                        window_seconds = interval.as_secs(),
                        events_in_window = delta.events,
                        events_per_sec_in_window = (delta.events as f64)
                            / interval.as_secs_f64(),
                        bytes_in_window = delta.bytes,
                        decode_errors_in_window = delta.decode_errors,
                        redis_errors_in_window = delta.redis_errors,
                        relay_reconnects_in_window = delta.reconnects,
                        total_reconnects_since_start = current.reconnects,
                        reconnects_last_hour = ws_snapshot.reconnects_last_hour,
                        unknown_type_count_in_window = delta.unknown_type_count,
                        oversize_events_in_window = delta.oversize_events,
                        skipped_frames_in_window = delta.skipped_frames,
                        unknown_frame_types_in_window = delta.unknown_frame_types,
                        replayed_events_dropped_in_window = delta.replayed_dropped,
                        relay_seq_resets_in_window = delta.relay_seq_resets,
                        active_relay = ws_snapshot.active_relay.as_deref().unwrap_or(""),
                        channel_depths = %serde_json::to_string(&depths).unwrap_or_default(),
                        cursor_ages_seconds = %serde_json::to_string(&cursor_ages).unwrap_or_default(),
                        oldest_event_age_seconds = %oldest_json,
                        redis_healthy = redis_healthy,
                        uptime_seconds = started_at.elapsed().as_secs(),
                        // Absent (not null) when the feature is off.
                        repos = feature_fields.repos.as_deref(),
                        backfill = feature_fields.backfill.as_deref(),
                        verify = feature_fields.verify.as_deref(),
                        outbox = feature_fields.outbox.as_deref(),
                        did_cache_entries = feature_fields.did_cache_entries,
                        "periodic_metrics"
                    );

                    prev = current;
                    prev_features = feature_sample;
                    ticks += 1;
                }
            }
        }
    });
    EmitterHandle { task }
}

/// Cumulative totals for the `shutdown_metrics` event. `main` builds
/// this at the end of the shutdown cascade from the same counters the
/// emitter samples.
#[derive(Debug, Clone, Copy)]
pub struct ShutdownTotals {
    pub total_events_published: u64,
    pub total_decode_errors: u64,
    pub total_redis_errors: u64,
    pub total_reconnects: u64,
    pub total_skipped_frames: u64,
    pub total_oversize_events: u64,
    pub total_unknown_frame_types: u64,
    pub total_replayed_events_dropped: u64,
    pub total_relay_seq_resets: u64,
}

impl Metrics {
    pub fn shutdown_totals(&self) -> ShutdownTotals {
        let s = self.load_snapshot();
        ShutdownTotals {
            total_events_published: s.events,
            total_decode_errors: s.decode_errors,
            total_redis_errors: s.redis_errors,
            total_reconnects: s.reconnects,
            total_skipped_frames: s.skipped_frames,
            total_oversize_events: s.oversize_events,
            total_unknown_frame_types: s.unknown_frame_types,
            total_replayed_events_dropped: s.replayed_dropped,
            total_relay_seq_resets: s.relay_seq_resets,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn counters_start_at_zero() {
        let m = Metrics::default();
        let s = m.load_snapshot();
        assert_eq!(s.events, 0);
        assert_eq!(s.reconnects, 0);
    }

    #[test]
    fn counters_increment_and_snapshot_is_consistent() {
        let m = Metrics::default();
        m.events_total.fetch_add(42, Ordering::Relaxed);
        m.bytes_total.fetch_add(1000, Ordering::Relaxed);
        m.decode_errors_total.fetch_add(3, Ordering::Relaxed);
        let s = m.load_snapshot();
        assert_eq!(s.events, 42);
        assert_eq!(s.bytes, 1000);
        assert_eq!(s.decode_errors, 3);
    }

    #[test]
    fn delta_computes_per_window_from_two_snapshots() {
        let prev = CumulativeSnapshot {
            events: 100,
            bytes: 10_000,
            ..Default::default()
        };
        let curr = CumulativeSnapshot {
            events: 250,
            bytes: 20_000,
            ..prev
        };
        let d = curr.delta(&prev);
        assert_eq!(d.events, 150);
        assert_eq!(d.bytes, 10_000);
    }

    #[test]
    fn delta_never_underflows_on_out_of_order_samples() {
        // Theoretically impossible (totals are monotonic) but the
        // saturating_sub guards against any atomic-memory-model
        // surprise so the emitter can't produce a billion-sized
        // spurious delta.
        let prev = CumulativeSnapshot {
            events: 100,
            ..Default::default()
        };
        let curr = CumulativeSnapshot::default(); // all 0
        let d = curr.delta(&prev);
        assert_eq!(d.events, 0);
    }

    fn gate_sample(stats: GateStats) -> GateSnapshot {
        GateSnapshot {
            stats,
            tracked_repos: 7,
            repos_by_state: [
                ("active", 4),
                ("backfilling", 1),
                ("desynced", 0),
                ("error", 2),
                ("pending", 0),
            ]
            .into_iter()
            .collect(),
            repos_by_error_reason: [
                ("snapshot_behind_sync".to_string(), 1),
                ("suspected_crash".to_string(), 1),
            ]
            .into_iter()
            .collect(),
            buffered_events: 12,
        }
    }

    #[test]
    fn feature_fields_are_absent_when_no_feature_is_on() {
        let none = FeatureSample::default();
        assert_eq!(
            FeatureFields::between(&none, &none),
            FeatureFields::default()
        );
        assert_eq!(FeatureFields::default().repos, None);
    }

    #[test]
    fn feature_fields_report_gauges_as_they_are_and_counters_as_the_window() {
        let prev = FeatureSample {
            gate: Some(gate_sample(GateStats {
                buffer_overflows: 10,
                resets_resync: 1,
                resets_overflow: 10,
                resets_sync: 3,
                resets_unverifiable: 5,
                resets_desynced_wake: 2,
                unverifiable_dropped: 40,
                ..GateStats::default()
            })),
            backfill: Some(BackfillTotals {
                completed: 5,
                records: 1000,
                missing_records: 2,
                bad_records: 1,
                signature_failures: 6,
            }),
            verify: Some(VerifyTotals {
                signature_failures: 100,
                inversion_failures: 30,
                op_proof_incomplete: 50,
                resolution_failures: 20,
                unverifiable_dropped: 9,
            }),
            did_cache_entries: Some(3),
            outbox: Some(OutboxSample {
                depth: Some(1),
                unacked: Some(1),
                durable_lag: 0,
                clients: 0,
                takeovers: 4,
            }),
        };
        let now = FeatureSample {
            gate: Some(gate_sample(GateStats {
                buffer_overflows: 11,
                resets_resync: 3,
                resets_overflow: 11,
                resets_sync: 3,
                resets_unverifiable: 9,
                resets_desynced_wake: 7,
                unverifiable_dropped: 43,
                ..GateStats::default()
            })),
            backfill: Some(BackfillTotals {
                completed: 8,
                records: 1750,
                missing_records: 2,
                bad_records: 5,
                signature_failures: 8,
            }),
            verify: Some(VerifyTotals {
                signature_failures: 110,
                inversion_failures: 37,
                op_proof_incomplete: 51,
                resolution_failures: 26,
                unverifiable_dropped: 10,
            }),
            did_cache_entries: Some(99),
            outbox: Some(OutboxSample {
                depth: Some(500),
                unacked: Some(120),
                durable_lag: 7,
                clients: 2,
                takeovers: 5,
            }),
        };
        let fields = FeatureFields::between(&prev, &now);
        // Exact text: the key names and their order are what operators
        // read and what the deployment guide lists.
        assert_eq!(
            fields.repos.as_deref(),
            Some(concat!(
                r#"{"tracked_repos":7,"#,
                r#""repos_by_state":{"active":4,"backfilling":1,"desynced":0,"error":2,"pending":0},"#,
                r#""repos_by_error_reason":{"snapshot_behind_sync":1,"suspected_crash":1},"#,
                r#""gate_buffered_events":12,"#,
                r#""gate_buffer_overflows_in_window":1,"#,
                r#""repo_resets_in_window":{"resync":2,"overflow":1,"sync":0,"unverifiable":4,"desynced_wake":5}}"#,
            ))
        );
        assert_eq!(
            fields.backfill.as_deref(),
            Some(concat!(
                r#"{"backfills_completed_in_window":3,"backfill_records_in_window":750,"#,
                r#""backfill_missing_records_in_window":0,"backfill_bad_records_in_window":4}"#,
            ))
        );
        // Signature failures: 10 from the verifier and 2 snapshots
        // published unverified. Unverifiable drops: 1 by the verifier
        // and 3 by the gate.
        assert_eq!(
            fields.verify.as_deref(),
            Some(concat!(
                r#"{"signature_failures_in_window":12,"inversion_failures_in_window":7,"#,
                r#""op_proof_incomplete_in_window":1,"#,
                r#""resolution_failures_in_window":6,"unverifiable_dropped_in_window":4}"#,
            ))
        );
        assert_eq!(
            fields.outbox.as_deref(),
            Some(concat!(
                r#"{"outbox_depth":500,"outbox_unacked":120,"outbox_durable_lag":7,"#,
                r#""ws_clients":2,"ws_takeovers_in_window":1}"#,
            ))
        );
        assert_eq!(fields.did_cache_entries, Some(99));

        // The same reading twice is an empty window, with the gauges
        // unchanged.
        let quiet = FeatureFields::between(&now, &now);
        assert!(
            quiet
                .backfill
                .as_deref()
                .unwrap()
                .contains(r#""backfill_records_in_window":0"#)
        );
        assert!(
            quiet
                .repos
                .as_deref()
                .unwrap()
                .contains(r#""gate_buffered_events":12"#)
        );
        assert!(
            quiet
                .repos
                .as_deref()
                .unwrap()
                .contains(r#""resync":0,"overflow":0,"sync":0,"unverifiable":0,"desynced_wake":0"#)
        );
    }

    #[test]
    fn each_feature_field_depends_only_on_its_own_source() {
        // Verification without tracked repos: no gate, no workers.
        let only_verify = FeatureSample {
            verify: Some(VerifyTotals {
                signature_failures: 2,
                ..VerifyTotals::default()
            }),
            did_cache_entries: Some(1),
            ..FeatureSample::default()
        };
        let fields = FeatureFields::between(&FeatureSample::default(), &only_verify);
        assert_eq!(fields.repos, None);
        assert_eq!(fields.backfill, None);
        assert_eq!(fields.outbox, None);
        assert!(
            fields
                .verify
                .as_deref()
                .unwrap()
                .starts_with(r#"{"signature_failures_in_window":2,"#)
        );
        // An outbox the store could not be read for: the two counts
        // are null, the rest is still reported.
        let unread = FeatureSample {
            outbox: Some(OutboxSample {
                depth: None,
                unacked: None,
                durable_lag: 3,
                clients: 1,
                takeovers: 0,
            }),
            ..FeatureSample::default()
        };
        assert_eq!(
            FeatureFields::between(&FeatureSample::default(), &unread)
                .outbox
                .as_deref(),
            Some(concat!(
                r#"{"outbox_depth":null,"outbox_unacked":null,"outbox_durable_lag":3,"#,
                r#""ws_clients":1,"ws_takeovers_in_window":0}"#,
            ))
        );
    }

    #[test]
    fn unacked_counts_retained_entries_after_the_ack_position() {
        // Nothing retained.
        assert_eq!(unacked_entries(0, None, 0, None), 0);
        assert_eq!(unacked_entries(0, None, 9, Some(9)), 0);
        // Never acknowledged: everything retained.
        assert_eq!(unacked_entries(5, Some(1), 5, None), 5);
        // Ids 1..=10 retained, acked through 4.
        assert_eq!(unacked_entries(10, Some(1), 10, Some(4)), 6);
        // Everything acknowledged.
        assert_eq!(unacked_entries(10, Some(1), 10, Some(10)), 0);
        // Retention passed the ack position (ids 8..=10 left, ack 4):
        // only what is still there counts.
        assert_eq!(unacked_entries(3, Some(8), 10, Some(4)), 3);
        // Retention exactly at the ack position.
        assert_eq!(unacked_entries(6, Some(5), 10, Some(4)), 6);
        assert_eq!(unacked_entries(5, Some(6), 10, Some(5)), 5);
    }

    #[tokio::test]
    async fn reconnect_history_trims_past_one_hour() {
        let m = Metrics::default();
        // Record a reconnect "two hours ago" by reaching past the API.
        let old = Instant::now() - Duration::from_secs(7200);
        {
            let mut h = m.reconnect_history.lock().await;
            h.push_back(old);
        }
        assert_eq!(m.reconnect_history.lock().await.len(), 1);

        let now = Instant::now();
        m.record_reconnect(now).await;
        // Record triggers trim; the old entry should be gone.
        let hour = m.reconnects_last_hour(now).await;
        assert_eq!(hour, 1, "only the recent reconnect should remain");
    }

    #[tokio::test]
    async fn reconnect_history_ring_cap_bounds_memory() {
        let m = Metrics::default();
        let base = Instant::now();
        for i in 0..(RECONNECT_RING_CAP + 500) {
            // Clamp to recent window so time-trimming doesn't
            // intervene; we want to see the len cap kick in.
            m.record_reconnect(base + Duration::from_millis(i as u64))
                .await;
        }
        assert_eq!(m.reconnect_history.lock().await.len(), RECONNECT_RING_CAP);
    }
}
