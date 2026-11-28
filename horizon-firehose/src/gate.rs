//! The repo gate: the pipeline stage that owns the tracked repos.
//!
//! Runs only with `repos.mode = "tracked"`, between the router and the
//! publisher. It is one task, and it owns the one [`Repos`] instance,
//! which makes it the only writer of per-repo state, of the gate
//! buffer, and of the tracked set the router reads.
//!
//! The task selects over three inputs, in this order when several are
//! ready:
//!
//! - the **command channel** ([`RepoCommand`]): add, remove and resync
//!   from the admin API, and the backfill workers' reports;
//! - a **tick** (1 s): dispatch of due backfills, the periodic save of
//!   `last_rev`, and the copy of its counts that the metrics emitter
//!   reads ([`GateGauges`]);
//! - the **pipeline** (`PublishOp`s from the router).
//!
//! A command is applied between two pipeline items, never during one,
//! so every change to the tracked repos has a definite place in the
//! event order. Commands come first: they are rare, and live traffic
//! alone must not keep one waiting. While the gate is blocked sending
//! downstream (backpressure) it takes nothing; the admin API then
//! answers `202` and the command applies once the pipeline moves.
//!
//! # What it does with a pipeline item
//!
//! - `Skip`, `Resume`: forwarded unchanged.
//! - An event for a DID that is **not tracked** (it passed the router
//!   just before the DID was removed): `Skip`.
//! - **`active`**: forwarded. A commit also moves the repo's
//!   `last_rev`. A `sync` newer than `last_rev` resets the repo (with
//!   backfill on) and is then buffered like any gated event; otherwise
//!   it is forwarded only with `publisher.publish_sync`, and is a
//!   `Skip` without it, because in tracked mode the decoder forwards
//!   every `#sync` to this stage.
//! - **`pending`, `backfilling`, `error`**: the event is held back. It
//!   is deduplicated, appended to the gate buffer in the state store,
//!   and a `Skip` goes downstream in its place, so the cursor moves on.
//! - **`error` with reason `car_too_large`** (a parked repo, see
//!   "Repos that are too large" below): `Skip`. Nothing is held back
//!   and nothing resets the repo.
//! - **`desynced`**: a commit, a sync or an `account` event with
//!   `active: true` resets the repo, and the event is buffered as
//!   above. Everything else is a `Skip`.
//! - `Unverifiable` for a tracked repo: the repo is reset and a `Skip`
//!   goes downstream. With `repos.backfill = false` there is nothing to
//!   reset to, so it is only the `Skip`, counted.
//!
//! # The buffer
//!
//! One store entry per held-back event, keyed `(did, ord)` where `ord`
//! is a gate-wide counter, so a repo's events read back in arrival
//! order. The value is JSON: `{"relay", "seq", "type", "rev", "event"}`.
//!
//! **Dedupe.** A reconnect, a failover or a crash replays frames. For
//! each buffered repo the gate keeps the highest buffered commit rev
//! and the set of `(relay, seq)` of its other buffered events, rebuilt
//! from the store at startup. A commit at or below that rev, or any
//! other event whose `(relay, seq)` is already there, is a duplicate
//! and becomes a `Skip`.
//!
//! **Durability.** An append is a non-durable commit; the state flusher
//! and the cursor persister make it durable. The `Skip` is sent only
//! after the append has committed, and the persister commits the store
//! durably before it writes any cursor, so a saved cursor never covers
//! an event whose buffer entry a crash could take back. If an append
//! fails it is retried; nothing goes downstream for the event until it
//! is in the buffer.
//!
//! **Overflow.** At `repos.max_buffer_events_per_repo` the repo is
//! reset: its buffer is dropped and a new backfill, fetched later than
//! every dropped event, replaces it.
//!
//! # Reset
//!
//! A reset (admin resync, overflow, `#sync`, unverifiable, a desynced
//! repo waking) cancels the repo's outstanding job, deletes its buffer
//! and sets it `pending`, in one durable commit. The next dispatch
//! gives it a new generation.
//!
//! # Repos that are too large
//!
//! A backfill that fails with `car_too_large` (the repo is larger than
//! `repos.max_car_bytes`) would fail the same way on every retry, after
//! downloading up to the limit each time. Such a repo is **parked**: it
//! stays in `error` with that reason, with no `next_attempt_at`, and
//! its row records the limit it failed under (`max_car_bytes`). In the
//! same commit its buffer is deleted, and from then on its live events
//! are skipped instead of held back: a repo that is never backfilled
//! would otherwise fill its buffer, overflow, be reset and be fetched
//! again, forever. The events are not lost for good, since the backfill
//! that eventually succeeds is fetched later than all of them.
//!
//! A parked repo is fetched again only when:
//!
//! - an admin resync names it; or
//! - at startup, `repos.max_car_bytes` is larger than the limit the row
//!   records. A row parked by a version that did not record the limit
//!   gets one attempt at startup, which records it.
//!
//! # Dispatch
//!
//! Due repos (`pending`; `error` and `desynced` past
//! `next_attempt_at`; never a parked repo) wait in a priority queue
//! ordered by due time, then `added_at`. On each tick and after each command the gate takes
//! due repos off it while fewer than `repos.backfill_concurrency` jobs
//! are outstanding. Dispatching a repo allocates its generation from
//! the store-wide counter and writes `backfilling` durably **before**
//! the job is sent, which is what the crash-loop guard at startup reads.
//! The job goes out with `try_send` into a channel of exactly that
//! capacity, so dispatch never blocks the gate.
//!
//! **One job per DID.** A DID is not dispatched while an earlier job
//! for it is outstanding, even one that was cancelled or belongs to a
//! removed-and-re-added incarnation. Every worker report
//! (`BackfillDone`, `BackfillFailed`, `JobAbandoned`) frees the slot,
//! so generations of one repo never interleave on the stream.
//!
//! # Activation
//!
//! On `BackfillDone { rev: R }` for the repo's current generation:
//!
//! 1. Read the buffer. A buffered `sync` newer than `R` means the
//!    snapshot is already stale: the repo goes to `error`
//!    (`snapshot_behind_sync`), its buffer is deleted, and the retry
//!    fetches again.
//! 2. Commits at or below `R` are dropped (the snapshot has them).
//!    Everything else goes downstream as [`PublishOp::Flushed`], in
//!    buffer order. A buffered `sync` is flushed only with
//!    `publisher.publish_sync`.
//! 3. A [`PublishOp::Barrier`] follows, and the gate waits for the
//!    publisher to answer it. If the publisher is gone, or the shutdown
//!    signal comes first, the activation is abandoned: the repo stays
//!    `backfilling` with its buffer.
//! 4. One durable commit deletes the buffer and sets the repo `active`
//!    with `rev = R`.
//!
//! The gate takes no pipeline item while it does this, so live events
//! that arrive meanwhile are published after every flushed one.
//!
//! # Startup
//!
//! - Repos found `backfilling` go back to `pending`; their buffer is
//!   kept (the next fetch is later than all of it).
//! - **Crash-loop guard.** A backfill worker marks its repo in the
//!   state store for as long as it is parsing and verifying the fetched
//!   repo, the one part of a backfill where hostile input could abort
//!   the process (see [`crate::backfill`]). If the previous process did
//!   not shut down cleanly, each repo whose marker is still there
//!   counts a crashed attempt. At three it goes to `error`
//!   (`suspected_crash`) with a backoff of 1 h doubling to 24 h, so one
//!   repo that kills the process cannot keep it in a restart loop. A
//!   repo that was only being resolved or fetched when the process died
//!   has no marker and counts nothing, so an unrelated kill does not
//!   set innocent repos aside. The count resets on activation. The
//!   markers are emptied in the same commit that records the counts.
//! - Parked repos whose recorded limit is below the configured
//!   `repos.max_car_bytes`, or that have none recorded, go back to
//!   `pending`. The rest stay parked, and anything still in a parked
//!   repo's buffer is deleted.
//! - With `repos.backfill = false`, repos an earlier run left
//!   `pending`, `error` or `backfilling` are activated: their buffer is
//!   flushed in order (steps 2 to 4 above, with no snapshot and so
//!   nothing dropped by rev) and they become `active`. `desynced`
//!   repos stay `desynced`; an `account` event with `active: true`
//!   moves one straight to `active`.
//!
//! # Shutdown
//!
//! Once the shutdown signal is set the gate dispatches nothing and
//! ignores `BackfillDone`. It exits when its pipeline input closes (the
//! stage before it has drained), or when the stage after it has gone
//! away.
//!
//! **No wait on the publisher outlives the signal.** The publisher may
//! be unable to write (its backend is down) and it is only forced out
//! after the gate has exited, so a gate that waited for it would hold
//! the whole shutdown until the budget ran out, with no final cursor
//! save. Every wait that depends on the publisher therefore also
//! watches the shutdown signal:
//!
//! - sending downstream into a full channel: once the signal is set and
//!   the channel is still full, the gate stops. What it had not
//!   forwarded was never covered by a cursor, so the relay replays it
//!   after the restart (and a held-back event that was already in the
//!   buffer is deduplicated then);
//! - waiting for a barrier: the activation is abandoned, which leaves
//!   the repo `backfilling` with its buffer, to be backfilled again
//!   after the restart.
//!
//! With a publisher that keeps up, neither wait is ever cut short: a
//! send that can complete does, signal or not.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap, HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tracing::{debug, error, info, warn};

use crate::event::Event;
use crate::publisher::PublishOp;
use crate::repos::{
    FailureKind, REASON_CAR_TOO_LARGE, RepoCommand, RepoRow, RepoState, Repos, RowChange,
};
use crate::store::{Store, StoreError};

/// `error` reason: a buffered `sync` was newer than the snapshot.
pub const REASON_SNAPSHOT_BEHIND_SYNC: &str = "snapshot_behind_sync";
/// `error` reason: the process died three times while this repo was
/// being backfilled.
pub const REASON_SUSPECTED_CRASH: &str = "suspected_crash";

/// Unclean exits during one repo's backfill before it is set aside.
const CRASH_ATTEMPT_LIMIT: u32 = 3;
/// How often `last_rev` values that moved are saved.
const LAST_REV_SAVE_INTERVAL: Duration = Duration::from_secs(60);
/// Buffer limit when the gate runs without backfill wiring.
const DEFAULT_MAX_BUFFER_EVENTS: u64 = 100_000;
/// Up to this many tracked repos, the per-state counts the metrics
/// report are recounted on every tick. Above it, only every
/// [`GAUGE_RECOUNT_INTERVAL`], so a very large tracked set does not put
/// a pass over every row into each second of the gate's time.
const GAUGE_RECOUNT_EVERY_TICK_UP_TO: usize = 50_000;
const GAUGE_RECOUNT_INTERVAL: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, Copy)]
pub struct GateOptions {
    /// `publisher.publish_sync`.
    pub publish_sync: bool,
}

/// One backfill job, as the gate hands it to a worker.
#[derive(Debug)]
pub struct Job {
    pub did: String,
    /// The attempt this job is; stamped on every chunk and on the
    /// worker's report.
    pub generation: u64,
    /// Set to `true` when the repo is reset or removed.
    pub cancel: watch::Receiver<bool>,
}

/// What the gate needs to run backfills. Without it (`None` in
/// [`spawn_with`]) the gate buffers and never dispatches.
pub struct BackfillWiring {
    /// The job channel. Its capacity must be at least `concurrency`.
    pub jobs: mpsc::Sender<Job>,
    /// `repos.backfill_concurrency`: jobs outstanding at most.
    pub concurrency: usize,
    /// `repos.max_buffer_events_per_repo`.
    pub max_buffer_events_per_repo: u64,
    /// `repos.max_car_bytes`: recorded on a repo that fails as too
    /// large, and compared at startup with what parked repos recorded.
    pub max_car_bytes: u64,
    /// `repos.desynced_retry_hours`, as a duration.
    pub desynced_retry: Duration,
    /// First retry delay of a failed backfill; doubles up to
    /// `error_retry_max`.
    pub error_retry_initial: Duration,
    pub error_retry_max: Duration,
    /// Dispatch tick.
    pub tick: Duration,
    /// The process-wide shutdown signal.
    pub shutdown: watch::Receiver<bool>,
}

impl BackfillWiring {
    /// The wiring `main` uses for `cfg`.
    pub fn from_config(
        cfg: &crate::config::ReposConfig,
        jobs: mpsc::Sender<Job>,
        shutdown: watch::Receiver<bool>,
    ) -> Self {
        Self {
            jobs,
            concurrency: cfg.backfill_concurrency as usize,
            max_buffer_events_per_repo: cfg.max_buffer_events_per_repo,
            max_car_bytes: cfg.max_car_bytes,
            desynced_retry: Duration::from_secs(cfg.desynced_retry_hours.saturating_mul(3600)),
            error_retry_initial: Duration::from_secs(60),
            error_retry_max: Duration::from_secs(3600),
            tick: Duration::from_secs(1),
            shutdown,
        }
    }
}

/// Counters returned when the gate exits.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct GateStats {
    pub items_in: u64,
    /// Events forwarded for active repos.
    pub forwarded: u64,
    /// Events turned into skips because their DID was not tracked.
    pub untracked_skipped: u64,
    /// `sync` events for active repos turned into skips
    /// (`publish_sync` off).
    pub sync_skipped: u64,
    /// Events appended to the gate buffer.
    pub buffered: u64,
    /// Held-back events that were already in the buffer.
    pub duplicates_skipped: u64,
    /// Events for desynced repos that did not wake them.
    pub desynced_skipped: u64,
    /// Events for parked repos (too large to backfill).
    pub parked_skipped: u64,
    /// Repos parked as too large.
    pub repos_parked: u64,
    /// Parked repos put back in the queue at startup.
    pub parked_requeued: u64,
    /// Unverifiable events skipped because no reset is possible
    /// (`repos.backfill = false`).
    pub unverifiable_dropped: u64,
    pub buffer_overflows: u64,
    pub resets_resync: u64,
    pub resets_overflow: u64,
    pub resets_sync: u64,
    pub resets_unverifiable: u64,
    pub resets_desynced_wake: u64,
    pub jobs_dispatched: u64,
    /// Repos that became active.
    pub activations: u64,
    /// Activations given up because the publisher did not answer.
    pub activations_aborted: u64,
    /// Buffered events sent downstream as flushed events.
    pub flushed: u64,
    /// Buffered events dropped at activation: commits the snapshot
    /// already holds, and syncs without `publish_sync`.
    pub flush_dropped: u64,
    /// Worker reports for a generation that is no longer current.
    pub stale_reports: u64,
    /// Failed backfill attempts recorded (`error` or `desynced`).
    pub backfill_failures: u64,
    /// Repos moved to `error` because a buffered sync was newer than
    /// the snapshot.
    pub snapshots_behind_sync: u64,
    /// Repos set aside by the crash-loop guard at startup.
    pub suspected_crashes: u64,
    pub commands_applied: u64,
    pub commands_failed: u64,
}

/// What the gate knows about its repos, as last published for the
/// metrics emitter.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct GateSnapshot {
    /// The counters so far.
    pub stats: GateStats,
    pub tracked_repos: u64,
    /// Repos per state; every state is listed, with 0 if none.
    pub repos_by_state: BTreeMap<&'static str, u64>,
    /// Repos in `error`, per reason.
    pub repos_by_error_reason: BTreeMap<String, u64>,
    /// Held-back events over all repos.
    pub buffered_events: u64,
}

/// The gate's side of the periodic metrics. The gate is the only owner
/// of its repos, so it publishes a copy here: after startup, on its
/// tick, and when it exits. The counters are at most one tick old; the
/// per-state counts at most one tick, or [`GAUGE_RECOUNT_INTERVAL`] for
/// a very large tracked set. While the gate is blocked on the stage
/// after it, nothing is republished.
#[derive(Debug, Default)]
pub struct GateGauges(std::sync::Mutex<GateSnapshot>);

impl GateGauges {
    /// The last published snapshot.
    pub fn read(&self) -> GateSnapshot {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn write(&self, update: impl FnOnce(&mut GateSnapshot)) {
        update(
            &mut self
                .0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
    }
}

pub struct GateHandle {
    pub(crate) task: JoinHandle<GateStats>,
    /// Read by the metrics emitter.
    pub gauges: Arc<GateGauges>,
}

impl GateHandle {
    /// Wait for the gate to drain and exit.
    pub async fn join(self) -> GateStats {
        self.task.await.unwrap_or_default()
    }
}

#[derive(Debug, Clone, Copy)]
enum ResetReason {
    Overflow,
    Sync,
    Unverifiable,
    DesyncedWake,
}

/// Why the gate stops before its input has closed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stop {
    /// The stage after the gate has gone away.
    OutputClosed,
    /// Shutdown has begun and the stage after the gate is not taking
    /// what the gate has for it.
    ShuttingDown,
}

/// Resolves when the shutdown signal is set. Stays pending if there is
/// no signal, or if its sender is gone (then it can never come).
async fn shutdown_signalled(shutdown: &mut Option<watch::Receiver<bool>>) {
    let set = match shutdown.as_mut() {
        Some(rx) => rx.wait_for(|set| *set).await.is_ok(),
        None => false,
    };
    if !set {
        std::future::pending::<()>().await;
    }
}

/// A held-back event as stored. `rev` is the commit's rev (null for
/// every other type), kept beside the event so the dedupe state can be
/// rebuilt at startup without decoding the event.
#[derive(Serialize)]
struct StoredRef<'a> {
    relay: &'a str,
    seq: u64,
    #[serde(rename = "type")]
    kind: &'a str,
    rev: Option<&'a str>,
    event: &'a Event,
}

/// The part of a stored entry the dedupe state needs.
#[derive(Deserialize)]
struct StoredMeta {
    relay: String,
    seq: u64,
    #[serde(rename = "type")]
    kind: String,
    rev: Option<String>,
}

#[derive(Deserialize)]
struct StoredEvent {
    #[serde(rename = "type")]
    kind: String,
    event: serde_json::Value,
}

fn encode_buffered(event: &Event, seq: u64) -> Result<Vec<u8>, serde_json::Error> {
    serde_json::to_vec(&StoredRef {
        relay: event.relay(),
        seq,
        kind: event.type_name(),
        rev: match event {
            Event::Commit(commit) => Some(&commit.rev),
            _ => None,
        },
        event,
    })
}

fn decode_buffered(bytes: &[u8]) -> Result<Event, String> {
    let stored: StoredEvent = serde_json::from_slice(bytes).map_err(|e| e.to_string())?;
    let value = stored.event;
    let event = match stored.kind.as_str() {
        "commit" => serde_json::from_value(value).map(Event::Commit),
        "identity" => serde_json::from_value(value).map(Event::Identity),
        "account" => serde_json::from_value(value).map(Event::Account),
        "handle" => serde_json::from_value(value).map(Event::Handle),
        "tombstone" => serde_json::from_value(value).map(Event::Tombstone),
        "sync" => serde_json::from_value(value).map(Event::Sync),
        other => return Err(format!("unknown buffered event type {other:?}")),
    };
    event.map_err(|e| e.to_string())
}

/// Dedupe state of one repo's buffer.
#[derive(Debug, Default)]
struct Buffered {
    count: u64,
    /// Highest commit rev in the buffer.
    max_commit_rev: Option<String>,
    /// `(relay id, seq)` of every buffered event that is not a commit.
    seen: HashSet<(u32, u64)>,
}

/// A job that was sent and has not reported yet.
struct Outstanding {
    generation: u64,
    cancel: watch::Sender<bool>,
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

fn duration_ms(d: Duration) -> i64 {
    i64::try_from(d.as_millis()).unwrap_or(i64::MAX)
}

/// `initial`, doubled once per earlier attempt, capped at `max`.
fn backoff_ms(initial: Duration, max: Duration, attempt: u32) -> i64 {
    let doublings = attempt.saturating_sub(1).min(32);
    duration_ms(initial)
        .saturating_mul(1i64 << doublings)
        .min(duration_ms(max))
}

/// When a row is due for dispatch, if its state is one that is
/// dispatched at all. 0 means now.
fn due_at(row: &RepoRow) -> Option<i64> {
    match row.state {
        RepoState::Pending => Some(0),
        // Too large: fetching it again would fail the same way.
        RepoState::Error if row.is_parked() => None,
        RepoState::Error | RepoState::Desynced => Some(row.next_attempt_at.unwrap_or(0)),
        RepoState::Backfilling | RepoState::Active => None,
    }
}

fn skip(event: &Event, seq: u64) -> PublishOp {
    PublishOp::Skip {
        relay: event.relay().to_string(),
        seq,
    }
}

fn max_rev(a: Option<String>, b: Option<&str>) -> Option<String> {
    match (a, b) {
        (Some(a), Some(b)) if b > a.as_str() => Some(b.to_string()),
        (None, Some(b)) => Some(b.to_string()),
        (a, _) => a,
    }
}

struct Gate {
    repos: Repos,
    store: Arc<Store>,
    opts: GateOptions,
    stats: GateStats,
    output: mpsc::Sender<PublishOp>,
    wiring: Option<BackfillWiring>,
    /// The process-wide shutdown signal.
    shutdown: Option<watch::Receiver<bool>>,
    max_buffer: u64,
    /// Dedupe state per repo that has buffered events.
    buffers: HashMap<String, Buffered>,
    /// Relay URL → small id, for the dedupe sets.
    relays: HashMap<String, u32>,
    /// Repos waiting for dispatch: `(due, added_at, did)`, earliest
    /// first. Entries are checked against the row when they are taken,
    /// so a stale one (the repo was reset, removed or dispatched since)
    /// is simply dropped.
    due: BinaryHeap<Reverse<(i64, i64, String)>>,
    /// Jobs sent and not reported, by DID. Survives removal of the DID.
    outstanding: HashMap<String, Outstanding>,
    /// Due DIDs that could not be dispatched because an earlier job for
    /// the same DID is still outstanding.
    parked: HashSet<String>,
    last_rev_save: Instant,
    gauges: Arc<GateGauges>,
    last_gauge_recount: Instant,
}

impl Gate {
    fn shutting_down(&self) -> bool {
        self.shutdown
            .as_ref()
            .is_some_and(|shutdown| *shutdown.borrow())
    }

    /// Send `op` to the stage after the gate. A send that can complete
    /// does. One that would wait (the channel is full) also watches the
    /// shutdown signal and gives up when it is set: see the module
    /// docs.
    async fn send_downstream(&mut self, op: PublishOp) -> Result<(), Stop> {
        let Gate {
            output, shutdown, ..
        } = self;
        tokio::select! {
            biased;
            sent = output.send(op) => sent.map_err(|_| Stop::OutputClosed),
            _ = shutdown_signalled(shutdown) => Err(Stop::ShuttingDown),
        }
    }

    fn relay_id(&mut self, relay: &str) -> u32 {
        if let Some(id) = self.relays.get(relay) {
            return *id;
        }
        let id = self.relays.len() as u32;
        self.relays.insert(relay.to_string(), id);
        id
    }

    /// Put `did` on the dispatch queue if its row is in a state that
    /// gets dispatched.
    fn queue(&mut self, did: &str) {
        if let Some(row) = self.repos.row(did)
            && let Some(due) = due_at(row)
        {
            self.due.push(Reverse((due, row.added_at, did.to_string())));
        }
    }

    fn error_backoff_ms(&self, attempts: u32) -> i64 {
        match &self.wiring {
            Some(w) => backoff_ms(w.error_retry_initial, w.error_retry_max, attempts),
            None => backoff_ms(Duration::from_secs(60), Duration::from_secs(3600), attempts),
        }
    }

    // ─── Startup ───────────────────────────────────────────────────

    /// Restart recovery, the crash-loop guard, the dedupe state, and
    /// (without backfill) activation of what an earlier run left gated.
    async fn startup(&mut self) -> Result<(), Stop> {
        self.recover_backfilling().await;
        if self.repos.backfill() {
            self.requeue_parked().await;
        }
        self.rebuild_buffers().await;
        if self.repos.backfill() {
            let dids: Vec<String> = self.repos.iter().map(|(did, _)| did.clone()).collect();
            for did in dids {
                self.queue(&did);
            }
            self.dispatch().await;
            return Ok(());
        }
        // No backfill in this run: nothing would ever release these.
        let mut gated: Vec<(i64, String)> = self
            .repos
            .iter()
            .filter(|(_, row)| {
                matches!(
                    row.state,
                    RepoState::Pending | RepoState::Error | RepoState::Backfilling
                )
            })
            .map(|(did, row)| (row.added_at, did.clone()))
            .collect();
        gated.sort();
        if !gated.is_empty() {
            info!(
                target: "horizon_firehose::metrics",
                event_type = "gated_repos_activated_without_backfill",
                repos = gated.len(),
                "repos.backfill is off: releasing the buffered events of repos an earlier \
                 run left waiting for a backfill, and marking them active"
            );
        }
        for (_, did) in gated {
            self.activate(&did, None).await?;
        }
        Ok(())
    }

    /// Restart recovery. Repos found `backfilling` go back to
    /// `pending`. After an unclean exit, every repo whose risk marker
    /// is still in the store counts a crashed attempt, and at the limit
    /// is set aside (`error`, `suspected_crash`). The markers are
    /// emptied in the same commit.
    async fn recover_backfilling(&mut self) {
        let clean = self.store.was_clean_shutdown();
        // Repos whose backfill was parsing or verifying a fetched repo
        // when the previous process ended.
        let (at_risk, markers) = match self.store.run_blocking(|store| store.risk_entries()).await {
            Ok(entries) => {
                let markers = entries.len();
                let dids: HashSet<String> = entries.into_iter().map(|(did, _)| did).collect();
                (dids, markers)
            }
            Err(err) => {
                error!(error = %err, "the backfill risk markers could not be read; \
                    no crashed attempt is counted for this start");
                (HashSet::new(), 0)
            }
        };
        let count_crashes = !clean && self.repos.backfill();
        let now = now_ms();
        let mut puts = Vec::new();
        let mut suspected = 0u64;
        for (did, row) in self.repos.iter() {
            let crashed = count_crashes && at_risk.contains(did);
            if row.state != RepoState::Backfilling && !crashed {
                continue;
            }
            let mut next = row.clone();
            if next.state == RepoState::Backfilling {
                next.state = RepoState::Pending;
                next.next_attempt_at = None;
            }
            if crashed {
                next.crash_attempts = next.crash_attempts.saturating_add(1);
                // Set aside only a repo that would be fetched again. An
                // active or desynced one keeps the count for its next
                // backfill.
                let refetched = matches!(next.state, RepoState::Pending | RepoState::Error);
                if refetched && next.crash_attempts >= CRASH_ATTEMPT_LIMIT {
                    let wait = backoff_ms(
                        Duration::from_secs(3600),
                        Duration::from_secs(24 * 3600),
                        next.crash_attempts - CRASH_ATTEMPT_LIMIT + 1,
                    );
                    next.state = RepoState::Error;
                    next.error = Some(REASON_SUSPECTED_CRASH.to_string());
                    next.next_attempt_at = Some(now.saturating_add(wait));
                    next.max_car_bytes = None;
                    suspected += 1;
                    warn!(
                        target: "horizon_firehose::metrics",
                        event_type = "backfill_suspected_crash",
                        did = %did,
                        crash_attempts = next.crash_attempts,
                        retry_in_secs = wait / 1000,
                        "the process exited uncleanly {} times while this repo's snapshot was \
                         being parsed; setting it aside so the rest can proceed",
                        next.crash_attempts
                    );
                } else {
                    warn!(
                        target: "horizon_firehose::metrics",
                        event_type = "backfill_crashed_attempt",
                        did = %did,
                        crash_attempts = next.crash_attempts,
                        "the previous process exited uncleanly while this repo's snapshot was \
                         being parsed"
                    );
                }
            }
            puts.push((did.clone(), next));
        }
        if puts.is_empty() && markers == 0 {
            return;
        }
        let dids: Vec<String> = puts.iter().map(|(did, _)| did.clone()).collect();
        match self
            .repos
            .apply_recovery(RowChange {
                puts,
                clear_buffers: Vec::new(),
            })
            .await
        {
            Ok(()) => self.stats.suspected_crashes += suspected,
            Err(err) => {
                // The stored rows still say `backfilling` and the
                // markers are still there, which the next start reads
                // the same way. For this run the rows are pending.
                error!(error = %err, "restart recovery could not be saved; continuing in memory");
                for did in dids {
                    if self.repos.state_of(&did) == Some(RepoState::Backfilling) {
                        self.repos.set_state_in_memory(&did, RepoState::Pending);
                    }
                }
            }
        }
    }

    /// Put parked repos back in the queue when this start could fetch
    /// them: `repos.max_car_bytes` is larger than the limit the row
    /// recorded, or the row recorded none (it was parked, or was merely
    /// waiting for a timed retry, under a version that did not record
    /// it; one attempt now records it). Everything else stays parked.
    async fn requeue_parked(&mut self) {
        let Some(limit) = self.wiring.as_ref().map(|w| w.max_car_bytes) else {
            return;
        };
        let mut puts = Vec::new();
        let mut unknown = 0u64;
        for (did, row) in self.repos.iter() {
            if !row.is_parked() {
                continue;
            }
            match row.max_car_bytes {
                Some(recorded) if limit <= recorded => continue,
                Some(_) => {}
                None => unknown += 1,
            }
            let mut next = row.clone();
            next.state = RepoState::Pending;
            next.error = None;
            next.next_attempt_at = None;
            next.max_car_bytes = None;
            puts.push((did.clone(), next));
        }
        if puts.is_empty() {
            return;
        }
        let requeued = puts.len() as u64;
        let dids: Vec<String> = puts.iter().map(|(did, _)| did.clone()).collect();
        let saved = self
            .repos
            .apply(RowChange {
                puts,
                clear_buffers: Vec::new(),
            })
            .await;
        if let Err(err) = &saved {
            // The stored rows are still parked, which the next start
            // reads the same way. For this run they are pending.
            error!(error = %err, "re-queueing repos that were too large could not be saved; \
                continuing in memory");
            for did in &dids {
                self.repos.set_state_in_memory(did, RepoState::Pending);
            }
        }
        self.stats.parked_requeued += requeued;
        info!(
            target: "horizon_firehose::metrics",
            event_type = "parked_repos_requeued",
            repos = requeued,
            without_recorded_limit = unknown,
            max_car_bytes = limit,
            "repos that were too large to backfill are tried again: repos.max_car_bytes is \
             larger than the limit they failed under, or no limit was recorded for them"
        );
    }

    /// Rebuild the dedupe state from the stored buffer, and delete
    /// entries that belong to no gated repo.
    async fn rebuild_buffers(&mut self) {
        let scanned = self
            .store
            .run_blocking(|store| {
                let mut entries: Vec<(String, StoredMeta)> = Vec::new();
                store.gate_scan(|did, ord, value| {
                    match serde_json::from_slice::<StoredMeta>(value) {
                        Ok(meta) => entries.push((did.to_string(), meta)),
                        Err(err) => warn!(
                            did = %did,
                            ord,
                            error = %err,
                            "a gate buffer entry is not decodable; it will be dropped at flush"
                        ),
                    }
                    Ok(())
                })?;
                Ok(entries)
            })
            .await;
        let entries = match scanned {
            Ok(entries) => entries,
            Err(err) => {
                error!(error = %err, "the gate buffer could not be read at startup; \
                    replayed events may be buffered twice");
                return;
            }
        };
        let mut orphans: HashSet<String> = HashSet::new();
        for (did, meta) in entries {
            // A parked repo holds nothing back (with backfill off it is
            // about to be activated like any other gated repo, buffer
            // and all).
            let backfill = self.repos.backfill();
            let gated = self.repos.row(&did).is_some_and(|row| {
                matches!(
                    row.state,
                    RepoState::Pending | RepoState::Backfilling | RepoState::Error
                ) && !(backfill && row.is_parked())
            });
            if !gated {
                orphans.insert(did);
                continue;
            }
            let relay = self.relay_id(&meta.relay);
            let buffered = self.buffers.entry(did).or_default();
            buffered.count += 1;
            if meta.kind == "commit" {
                buffered.max_commit_rev =
                    max_rev(buffered.max_commit_rev.take(), meta.rev.as_deref());
            } else {
                buffered.seen.insert((relay, meta.seq));
            }
        }
        if !orphans.is_empty() {
            let clear: Vec<String> = orphans.into_iter().collect();
            warn!(
                repos = clear.len(),
                "deleting buffered events of repos that are no longer gated"
            );
            if let Err(err) = self
                .repos
                .apply(RowChange {
                    puts: Vec::new(),
                    clear_buffers: clear,
                })
                .await
            {
                warn!(error = %err, "could not delete orphaned gate buffer entries");
            }
        }
    }

    // ─── Pipeline items ────────────────────────────────────────────

    /// Decide what goes downstream for one pipeline item. `None` means
    /// the gate must stop without forwarding anything for it (the event
    /// could not be buffered and shutdown has begun); the cursor then
    /// stays before the event and the relay replays it.
    async fn handle(&mut self, op: PublishOp) -> Option<PublishOp> {
        self.stats.items_in += 1;
        let (event, seq, unverifiable) = match op {
            PublishOp::Publish(event, seq) => (event, seq, false),
            PublishOp::Unverifiable(event, seq) => (event, seq, true),
            other => return Some(other),
        };
        let Some(did) = event.did().map(str::to_string) else {
            // Not about a repo; nothing for the gate to decide.
            return Some(PublishOp::Publish(event, seq));
        };
        let Some((state, parked)) = self.repos.row(&did).map(|row| (row.state, row.is_parked()))
        else {
            self.stats.untracked_skipped += 1;
            return Some(skip(&event, seq));
        };
        if parked && self.repos.backfill() {
            // Too large to backfill: nothing is held back for it, and
            // nothing here may reset it into another fetch. Whatever
            // backfill it gets later is fetched after this event.
            self.stats.parked_skipped += 1;
            return Some(skip(&event, seq));
        }
        if unverifiable {
            if self.repos.backfill() {
                // The reset's backfill fetches the repo later than this
                // event, so nothing is lost by skipping it.
                self.reset(&did, ResetReason::Unverifiable).await;
            } else {
                self.stats.unverifiable_dropped += 1;
            }
            return Some(skip(&event, seq));
        }
        match state {
            RepoState::Active => self.handle_active(event, seq, &did).await,
            RepoState::Pending | RepoState::Backfilling | RepoState::Error => {
                self.buffer(event, seq, &did).await
            }
            RepoState::Desynced => self.handle_desynced(event, seq, &did).await,
        }
    }

    async fn handle_active(&mut self, event: Event, seq: u64, did: &str) -> Option<PublishOp> {
        match &event {
            Event::Sync(sync) => {
                if self.repos.backfill() {
                    let newer = self.repos.row(did).is_some_and(|row| {
                        row.last_rev
                            .as_deref()
                            .is_none_or(|last| sync.rev.as_str() > last)
                    });
                    // The repo moved to a state the commit stream did
                    // not carry: fetch it again, and hold the sync with
                    // the rest until then.
                    if newer && self.reset(did, ResetReason::Sync).await {
                        return self.buffer(event, seq, did).await;
                    }
                }
                if !self.opts.publish_sync {
                    self.stats.sync_skipped += 1;
                    return Some(skip(&event, seq));
                }
            }
            Event::Commit(commit) => self.repos.note_live_rev(&commit.repo, &commit.rev),
            _ => {}
        }
        self.stats.forwarded += 1;
        Some(PublishOp::Publish(event, seq))
    }

    async fn handle_desynced(&mut self, event: Event, seq: u64, did: &str) -> Option<PublishOp> {
        let account_active = matches!(&event, Event::Account(account) if account.active);
        if self.repos.backfill() {
            let wakes = account_active || matches!(&event, Event::Commit(_) | Event::Sync(_));
            if wakes && self.reset(did, ResetReason::DesyncedWake).await {
                return self.buffer(event, seq, did).await;
            }
        } else if account_active {
            // No backfill to wait for: the account is back, so the repo
            // is live again from this event on.
            let activated = match self.repos.row(did).cloned() {
                Some(mut row) => {
                    row.state = RepoState::Active;
                    row.error = None;
                    row.next_attempt_at = None;
                    row.max_car_bytes = None;
                    self.repos
                        .apply(RowChange {
                            puts: vec![(did.to_string(), row)],
                            clear_buffers: Vec::new(),
                        })
                        .await
                }
                None => Ok(()),
            };
            match activated {
                Ok(()) => {
                    self.stats.activations += 1;
                    self.stats.forwarded += 1;
                    return Some(PublishOp::Publish(event, seq));
                }
                Err(err) => warn!(
                    did = %did,
                    error = %err,
                    "a desynced repo could not be marked active; its event is skipped"
                ),
            }
        }
        self.stats.desynced_skipped += 1;
        Some(skip(&event, seq))
    }

    /// Hold `event` back: dedupe, append to the buffer, and answer with
    /// the `Skip` that moves the cursor past it.
    async fn buffer(&mut self, event: Event, seq: u64, did: &str) -> Option<PublishOp> {
        let relay = self.relay_id(event.relay());
        let (duplicate, full) = match self.buffers.get(did) {
            None => (false, false),
            Some(buffered) => {
                let duplicate = match &event {
                    Event::Commit(commit) => buffered
                        .max_commit_rev
                        .as_deref()
                        .is_some_and(|max| commit.rev.as_str() <= max),
                    _ => buffered.seen.contains(&(relay, seq)),
                };
                (duplicate, buffered.count >= self.max_buffer)
            }
        };
        if duplicate {
            self.stats.duplicates_skipped += 1;
            return Some(skip(&event, seq));
        }
        if full {
            self.stats.buffer_overflows += 1;
            warn!(
                target: "horizon_firehose::metrics",
                event_type = "gate_buffer_overflow",
                did = %did,
                limit = self.max_buffer,
                "a repo's buffer of held-back events is full; resetting the repo"
            );
            // On success the buffer is empty and this event starts the
            // new one. If the reset could not be saved the buffer runs
            // over its limit until the next event tries again.
            self.reset(did, ResetReason::Overflow).await;
        }

        let value = match encode_buffered(&event, seq) {
            Ok(value) => Arc::new(value),
            Err(err) => {
                // Plain structs; cannot fail in practice.
                error!(did = %did, seq, error = %err, "a held-back event could not be encoded; skipping it");
                return Some(skip(&event, seq));
            }
        };
        if !self.append_with_retry(did, value).await {
            return None;
        }
        let buffered = self.buffers.entry(did.to_string()).or_default();
        buffered.count += 1;
        match &event {
            Event::Commit(commit) => {
                buffered.max_commit_rev =
                    max_rev(buffered.max_commit_rev.take(), Some(&commit.rev));
            }
            _ => {
                buffered.seen.insert((relay, seq));
            }
        }
        self.stats.buffered += 1;
        Some(skip(&event, seq))
    }

    /// Append to the stored buffer, retrying until it commits. `false`
    /// only when shutdown begins first.
    async fn append_with_retry(&mut self, did: &str, value: Arc<Vec<u8>>) -> bool {
        let mut backoff = Duration::from_millis(100);
        loop {
            let (did_owned, bytes) = (did.to_string(), value.clone());
            let appended = self
                .store
                .run_blocking(move |store| store.gate_append(&did_owned, &bytes))
                .await;
            match appended {
                Ok(_) => return true,
                Err(err) => warn!(
                    target: "horizon_firehose::metrics",
                    event_type = "gate_buffer_append_failed",
                    did = %did,
                    next_backoff_ms = backoff.as_millis() as u64,
                    error = %err,
                    "a held-back event could not be stored; retrying before the cursor moves"
                ),
            }
            if self.shutting_down() {
                return false;
            }
            tokio::time::sleep(backoff).await;
            backoff = backoff.saturating_mul(2).min(Duration::from_secs(5));
        }
    }

    // ─── Reset ─────────────────────────────────────────────────────

    /// Reset `did` (see the module docs). `false` if the store refused
    /// the commit; nothing changed then.
    async fn reset(&mut self, did: &str, reason: ResetReason) -> bool {
        let Some(mut row) = self.repos.row(did).cloned() else {
            return false;
        };
        row.state = RepoState::Pending;
        row.error = None;
        row.next_attempt_at = None;
        row.max_car_bytes = None;
        let change = RowChange {
            puts: vec![(did.to_string(), row)],
            clear_buffers: vec![did.to_string()],
        };
        if let Err(err) = self.repos.apply(change).await {
            warn!(did = %did, ?reason, error = %err, "a repo reset could not be saved; nothing was changed");
            return false;
        }
        match reason {
            ResetReason::Overflow => self.stats.resets_overflow += 1,
            ResetReason::Sync => self.stats.resets_sync += 1,
            ResetReason::Unverifiable => self.stats.resets_unverifiable += 1,
            ResetReason::DesyncedWake => self.stats.resets_desynced_wake += 1,
        }
        debug!(did = %did, ?reason, "repo reset");
        self.after_reset(did);
        true
    }

    /// The in-memory half of a reset whose commit is done: cancel the
    /// job, forget the buffer, queue the repo.
    fn after_reset(&mut self, did: &str) {
        self.cancel_job(did);
        self.buffers.remove(did);
        self.queue(did);
    }

    fn cancel_job(&mut self, did: &str) {
        if let Some(job) = self.outstanding.get(did) {
            let _ = job.cancel.send(true);
        }
    }

    // ─── Dispatch ──────────────────────────────────────────────────

    /// Send due repos to the workers while job slots are free.
    async fn dispatch(&mut self) {
        let Some(concurrency) = self.wiring.as_ref().map(|w| w.concurrency) else {
            return;
        };
        if self.shutting_down() || !self.repos.backfill() {
            return;
        }
        let now = now_ms();
        let mut batch: Vec<(String, RepoRow)> = Vec::new();
        let mut woken = 0u64;
        while self.outstanding.len() + batch.len() < concurrency {
            match self.due.peek() {
                Some(Reverse((due, _, _))) if *due <= now => {}
                _ => break,
            }
            let Some(Reverse((due, _, did))) = self.due.pop() else {
                break;
            };
            let Some(row) = self.repos.row(&did) else {
                continue;
            };
            if due_at(row) != Some(due) {
                // Stale: reset, retried or dispatched since it was
                // queued. Its current entry, if any, is elsewhere in
                // the queue.
                continue;
            }
            if self.outstanding.contains_key(&did) {
                // One job per DID: wait for the earlier one to report.
                self.parked.insert(did);
                continue;
            }
            if batch.iter().any(|(queued, _)| *queued == did) {
                continue;
            }
            let mut next = row.clone();
            if next.state == RepoState::Desynced {
                woken += 1;
            }
            next.state = RepoState::Backfilling;
            next.next_attempt_at = None;
            next.generation = self.repos.allocate_gen();
            batch.push((did, next));
        }
        if batch.is_empty() {
            return;
        }
        // `backfilling` is on disk before any worker starts: a process
        // that dies during the job is recognisable at the next start.
        let jobs: Vec<(String, u64)> = batch
            .iter()
            .map(|(did, row)| (did.clone(), row.generation))
            .collect();
        if let Err(err) = self
            .repos
            .apply(RowChange {
                puts: batch,
                clear_buffers: Vec::new(),
            })
            .await
        {
            warn!(error = %err, "dispatching backfills could not be saved; retrying on a later tick");
            for (did, _) in jobs {
                self.queue(&did);
            }
            return;
        }
        self.stats.resets_desynced_wake += woken;
        for (did, generation) in jobs {
            let (cancel_tx, cancel_rx) = watch::channel(false);
            let job = Job {
                did: did.clone(),
                generation,
                cancel: cancel_rx,
            };
            let sent = self
                .wiring
                .as_ref()
                .is_some_and(|wiring| wiring.jobs.try_send(job).is_ok());
            if sent {
                self.stats.jobs_dispatched += 1;
                self.outstanding.insert(
                    did,
                    Outstanding {
                        generation,
                        cancel: cancel_tx,
                    },
                );
            } else {
                // No worker can take it (they are gone, or the channel
                // is smaller than the concurrency). Pending again.
                warn!(did = %did, "a backfill job could not be handed to a worker");
                self.repos.set_state_in_memory(&did, RepoState::Pending);
            }
        }
    }

    /// A worker reported on `did`: its slot and the DID's one-job lock
    /// are free again.
    fn job_reported(&mut self, did: &str, generation: u64) {
        if self
            .outstanding
            .get(did)
            .is_some_and(|job| job.generation == generation)
        {
            self.outstanding.remove(did);
            if self.parked.remove(did) {
                self.queue(did);
            }
        }
    }

    /// Whether `generation` is the attempt `did` is on right now.
    fn is_current(&self, did: &str, generation: u64) -> bool {
        self.repos
            .row(did)
            .is_some_and(|row| row.state == RepoState::Backfilling && row.generation == generation)
    }

    // ─── Activation ────────────────────────────────────────────────

    /// Flush the buffer of `did` and make it active. `rev` is the rev
    /// of the snapshot that was just published, or `None` when there is
    /// no snapshot (`repos.backfill = false`).
    async fn activate(&mut self, did: &str, rev: Option<&str>) -> Result<(), Stop> {
        let did_owned = did.to_string();
        let read = self
            .store
            .run_blocking(move |store| store.gate_read(&did_owned))
            .await;
        let stored = match read {
            Ok(stored) => stored,
            Err(err) => {
                warn!(did = %did, error = %err, "the buffer could not be read at activation");
                self.retry_after_store_failure(did);
                return Ok(());
            }
        };
        let mut events = Vec::with_capacity(stored.len());
        for (ord, bytes) in stored {
            match decode_buffered(&bytes) {
                Ok(event) => events.push(event),
                Err(err) => {
                    error!(did = %did, ord, error = %err, "dropping an undecodable buffered event");
                    self.stats.flush_dropped += 1;
                }
            }
        }

        // 1. A sync newer than the snapshot: the snapshot is stale.
        if let Some(rev) = rev
            && events
                .iter()
                .any(|event| matches!(event, Event::Sync(sync) if sync.rev.as_str() > rev))
        {
            self.snapshot_behind_sync(did).await;
            return Ok(());
        }

        // 2. Flush in buffer order.
        let mut highest: Option<String> = None;
        for event in events {
            let keep = match &event {
                Event::Commit(commit) => {
                    let newer = rev.is_none_or(|rev| commit.rev.as_str() > rev);
                    if newer {
                        highest = max_rev(highest, Some(&commit.rev));
                    }
                    newer
                }
                // Any sync still here is at or below the snapshot (a
                // newer one stopped the activation above). Only commits
                // are dropped by rev; a sync is an event the consumer
                // asked for, or did not.
                Event::Sync(_) => self.opts.publish_sync,
                _ => true,
            };
            if !keep {
                self.stats.flush_dropped += 1;
                continue;
            }
            self.send_downstream(PublishOp::Flushed(event)).await?;
            self.stats.flushed += 1;
        }

        // 3. Wait until the publisher has written all of it, but not
        //    past the shutdown signal: a publisher that cannot write is
        //    only forced out after this stage has exited.
        let (barrier_tx, mut barrier_rx) = oneshot::channel();
        self.send_downstream(PublishOp::Barrier(barrier_tx)).await?;
        let confirmed = {
            let shutdown = &mut self.shutdown;
            tokio::select! {
                biased;
                answered = &mut barrier_rx => answered.is_ok(),
                _ = shutdown_signalled(shutdown) => false,
            }
        };
        if !confirmed {
            // The publisher was forced out, or shutdown began before it
            // answered. The repo keeps its state and its buffer; the
            // next start backfills it again.
            self.stats.activations_aborted += 1;
            warn!(
                did = %did,
                shutting_down = self.shutting_down(),
                "activation abandoned: the publisher did not confirm the flush"
            );
            return Ok(());
        }

        // 4. Buffer gone and repo active, together.
        let Some(mut row) = self.repos.row(did).cloned() else {
            return Ok(());
        };
        row.state = RepoState::Active;
        if let Some(rev) = rev {
            row.rev = Some(rev.to_string());
        }
        row.last_rev = max_rev(max_rev(row.last_rev.take(), rev), highest.as_deref());
        row.error = None;
        row.attempts = 0;
        row.crash_attempts = 0;
        row.next_attempt_at = None;
        row.max_car_bytes = None;
        let change = RowChange {
            puts: vec![(did.to_string(), row)],
            clear_buffers: vec![did.to_string()],
        };
        match self.repos.apply(change).await {
            Ok(()) => {
                self.buffers.remove(did);
                self.stats.activations += 1;
                debug!(did = %did, rev = ?rev, "repo active");
            }
            Err(err) => {
                // The flushed events are published and the buffer is
                // still there, so a later attempt publishes them again.
                warn!(did = %did, error = %err, "activation could not be saved");
                self.retry_after_store_failure(did);
            }
        }
        Ok(())
    }

    /// The store failed while `did` was being activated. With backfill
    /// the repo is backfilled again (the stored row still says
    /// `backfilling`, which a restart reads the same way). Without it
    /// the repo stays gated until the next start.
    fn retry_after_store_failure(&mut self, did: &str) {
        if self.repos.backfill() {
            self.repos.set_state_in_memory(did, RepoState::Pending);
            self.queue(did);
        }
    }

    async fn snapshot_behind_sync(&mut self, did: &str) {
        let Some(mut row) = self.repos.row(did).cloned() else {
            return;
        };
        row.attempts = row.attempts.saturating_add(1);
        let wait = self.error_backoff_ms(row.attempts);
        row.state = RepoState::Error;
        row.error = Some(REASON_SNAPSHOT_BEHIND_SYNC.to_string());
        row.next_attempt_at = Some(now_ms().saturating_add(wait));
        row.max_car_bytes = None;
        let change = RowChange {
            puts: vec![(did.to_string(), row)],
            clear_buffers: vec![did.to_string()],
        };
        match self.repos.apply(change).await {
            Ok(()) => {
                self.stats.snapshots_behind_sync += 1;
                self.buffers.remove(did);
                self.queue(did);
                info!(
                    did = %did,
                    retry_in_secs = wait / 1000,
                    "the snapshot is older than a buffered sync; backfilling again"
                );
            }
            Err(err) => {
                warn!(did = %did, error = %err, "snapshot_behind_sync could not be saved");
                self.retry_after_store_failure(did);
            }
        }
    }

    // ─── Commands ──────────────────────────────────────────────────

    async fn apply(&mut self, command: RepoCommand) -> Result<(), Stop> {
        // A dropped reply receiver means the admin request gave up
        // waiting (it answered 202); the change is made all the same.
        let failed = match command {
            RepoCommand::Add { dids, reply } => {
                let result = self.repos.add(dids.clone()).await;
                let failed = failure(&result, "add");
                if !failed {
                    for did in &dids {
                        self.queue(did);
                    }
                }
                let _ = reply.send(result.map_err(|e| e.to_string()));
                failed
            }
            RepoCommand::Remove { dids, reply } => {
                let result = self.repos.remove(dids.clone()).await;
                let failed = failure(&result, "remove");
                if !failed {
                    for did in &dids {
                        self.cancel_job(did);
                        self.buffers.remove(did);
                        self.parked.remove(did);
                    }
                }
                let _ = reply.send(result.map_err(|e| e.to_string()));
                failed
            }
            RepoCommand::Resync { dids, reply } => {
                let result = self.repos.resync(dids.clone()).await;
                let failed = failure(&result, "resync");
                if let Ok(outcome) = &result {
                    self.stats.resets_resync += outcome.reset;
                    for did in &dids {
                        if self.repos.state_of(did).is_some() {
                            self.after_reset(did);
                        }
                    }
                }
                let _ = reply.send(result.map_err(|e| e.to_string()));
                failed
            }
            RepoCommand::BackfillDone {
                did,
                generation,
                rev,
                commit: _,
            } => {
                self.job_reported(&did, generation);
                if self.shutting_down() {
                    // The repo stays `backfilling`; the next start
                    // backfills it again under a new generation.
                    debug!(did = %did, generation, "backfill finished during shutdown; ignored");
                } else if self.is_current(&did, generation) {
                    self.activate(&did, Some(&rev)).await?;
                } else {
                    self.stats.stale_reports += 1;
                }
                false
            }
            RepoCommand::BackfillFailed {
                did,
                generation,
                kind,
                reason,
            } => {
                self.job_reported(&did, generation);
                if self.is_current(&did, generation) {
                    self.backfill_failed(&did, kind, reason).await;
                } else {
                    self.stats.stale_reports += 1;
                }
                false
            }
            RepoCommand::JobAbandoned { did, generation } => {
                self.job_reported(&did, generation);
                // A job abandoned without a reset or a removal (its
                // generation is still current) would leave the repo
                // `backfilling` with nobody working on it.
                if self.is_current(&did, generation) && !self.shutting_down() {
                    self.repos.set_state_in_memory(&did, RepoState::Pending);
                    self.queue(&did);
                }
                false
            }
        };
        if failed {
            self.stats.commands_failed += 1;
        } else {
            self.stats.commands_applied += 1;
        }
        self.dispatch().await;
        Ok(())
    }

    async fn backfill_failed(&mut self, did: &str, kind: FailureKind, reason: String) {
        let Some(mut row) = self.repos.row(did).cloned() else {
            return;
        };
        let now = now_ms();
        row.attempts = row.attempts.saturating_add(1);
        row.error = Some(reason.clone());
        row.max_car_bytes = None;
        let mut clear_buffers = Vec::new();
        // `None`: no retry on a timer.
        let wait = match kind {
            FailureKind::Error if reason == REASON_CAR_TOO_LARGE => {
                // Parked. The limit it failed under goes on the row, so
                // a later start can tell whether the limit was raised.
                row.state = RepoState::Error;
                row.max_car_bytes = self.wiring.as_ref().map(|w| w.max_car_bytes);
                clear_buffers.push(did.to_string());
                None
            }
            FailureKind::Error => {
                row.state = RepoState::Error;
                Some(self.error_backoff_ms(row.attempts))
            }
            FailureKind::Desynced => {
                row.state = RepoState::Desynced;
                clear_buffers.push(did.to_string());
                Some(
                    self.wiring
                        .as_ref()
                        .map(|w| duration_ms(w.desynced_retry))
                        .unwrap_or(24 * 3_600_000),
                )
            }
        };
        row.next_attempt_at = wait.map(|wait| now.saturating_add(wait));
        let attempts = row.attempts;
        let max_car_bytes = row.max_car_bytes;
        let state = row.state.as_str();
        let buffer_cleared = !clear_buffers.is_empty();
        let change = RowChange {
            puts: vec![(did.to_string(), row)],
            clear_buffers,
        };
        match self.repos.apply(change).await {
            Ok(()) => {
                self.stats.backfill_failures += 1;
                if buffer_cleared {
                    self.buffers.remove(did);
                }
                self.queue(did);
                match wait {
                    Some(wait) => warn!(
                        target: "horizon_firehose::metrics",
                        event_type = "backfill_failed",
                        did = %did,
                        reason = %reason,
                        state,
                        attempts,
                        retry_in_secs = wait / 1000,
                        "backfill failed"
                    ),
                    None => {
                        self.stats.repos_parked += 1;
                        warn!(
                            target: "horizon_firehose::metrics",
                            event_type = "backfill_failed",
                            did = %did,
                            reason = %reason,
                            state,
                            attempts,
                            max_car_bytes,
                            "backfill failed: the repo is larger than repos.max_car_bytes. It \
                             is not retried on a timer and its live events are skipped; raise \
                             repos.max_car_bytes and restart, or POST /repos/resync, to try again"
                        );
                    }
                }
            }
            Err(err) => {
                warn!(did = %did, reason = %reason, error = %err, "a failed backfill could not be saved; retrying it");
                self.retry_after_store_failure(did);
            }
        }
    }

    // ─── Tick ──────────────────────────────────────────────────────

    async fn on_tick(&mut self) {
        self.dispatch().await;
        if self.last_rev_save.elapsed() >= LAST_REV_SAVE_INTERVAL {
            self.last_rev_save = Instant::now();
            self.save_live_revs().await;
        }
        let recount = self.repos.len() <= GAUGE_RECOUNT_EVERY_TICK_UP_TO
            || self.last_gauge_recount.elapsed() >= GAUGE_RECOUNT_INTERVAL;
        self.publish_gauges(recount);
    }

    /// Publish the counters for the metrics emitter and, with
    /// `recount`, the per-state counts (a pass over every row).
    fn publish_gauges(&mut self, recount: bool) {
        let stats = self.stats;
        if !recount {
            self.gauges.write(|snapshot| snapshot.stats = stats);
            return;
        }
        self.last_gauge_recount = Instant::now();
        let mut by_state: BTreeMap<&'static str, u64> = [
            RepoState::Pending,
            RepoState::Backfilling,
            RepoState::Active,
            RepoState::Error,
            RepoState::Desynced,
        ]
        .into_iter()
        .map(|state| (state.as_str(), 0))
        .collect();
        let mut by_reason: BTreeMap<String, u64> = BTreeMap::new();
        for (_, row) in self.repos.iter() {
            *by_state.entry(row.state.as_str()).or_default() += 1;
            if row.state == RepoState::Error {
                let reason = row.error.as_deref().unwrap_or("unknown");
                match by_reason.get_mut(reason) {
                    Some(count) => *count += 1,
                    None => {
                        by_reason.insert(reason.to_string(), 1);
                    }
                }
            }
        }
        let snapshot = GateSnapshot {
            stats,
            tracked_repos: self.repos.len() as u64,
            repos_by_state: by_state,
            repos_by_error_reason: by_reason,
            buffered_events: self.buffers.values().map(|buffer| buffer.count).sum(),
        };
        self.gauges.write(|published| *published = snapshot);
    }

    async fn save_live_revs(&mut self) {
        if !self.repos.has_unsaved_revs() {
            return;
        }
        if let Err(err) = self.repos.save_live_revs().await {
            warn!(error = %err, "saving last_rev failed; retrying at the next interval");
        }
    }
}

fn failure<T>(result: &Result<T, StoreError>, command: &'static str) -> bool {
    match result {
        Ok(_) => false,
        Err(err) => {
            warn!(command, error = %err, "repo command failed; nothing was changed");
            true
        }
    }
}

/// Spawn the gate over `repos` with no backfill wiring: it never
/// dispatches a job. Enough for `repos.backfill = false`.
pub fn spawn(
    repos: Repos,
    opts: GateOptions,
    input: mpsc::Receiver<PublishOp>,
    commands: mpsc::Receiver<RepoCommand>,
    output: mpsc::Sender<PublishOp>,
) -> GateHandle {
    spawn_with(repos, opts, None, input, commands, output)
}

/// Spawn the gate over `repos`. The shutdown signal is the one in
/// `wiring`; without wiring the gate has none.
pub fn spawn_with(
    repos: Repos,
    opts: GateOptions,
    wiring: Option<BackfillWiring>,
    input: mpsc::Receiver<PublishOp>,
    commands: mpsc::Receiver<RepoCommand>,
    output: mpsc::Sender<PublishOp>,
) -> GateHandle {
    let shutdown = wiring.as_ref().map(|wiring| wiring.shutdown.clone());
    spawn_full(repos, opts, wiring, shutdown, input, commands, output)
}

/// Spawn the gate over `repos`, with the process-wide shutdown signal
/// given whether or not backfill is wired. `main` uses this: the gate
/// waits on the publisher in both configurations (see "Shutdown" in the
/// module docs).
pub fn spawn_full(
    repos: Repos,
    opts: GateOptions,
    wiring: Option<BackfillWiring>,
    shutdown: Option<watch::Receiver<bool>>,
    mut input: mpsc::Receiver<PublishOp>,
    mut commands: mpsc::Receiver<RepoCommand>,
    output: mpsc::Sender<PublishOp>,
) -> GateHandle {
    let gauges = Arc::new(GateGauges::default());
    let task_gauges = gauges.clone();
    let task = crate::spawn_instrumented("repo_gate", async move {
        let tick_every = wiring
            .as_ref()
            .map(|w| w.tick)
            .unwrap_or(Duration::from_secs(1));
        let max_buffer = wiring
            .as_ref()
            .map(|w| w.max_buffer_events_per_repo)
            .unwrap_or(DEFAULT_MAX_BUFFER_EVENTS);
        let mut gate = Gate {
            store: repos.store().clone(),
            repos,
            opts,
            stats: GateStats::default(),
            output,
            wiring,
            shutdown,
            max_buffer,
            buffers: HashMap::new(),
            relays: HashMap::new(),
            due: BinaryHeap::new(),
            outstanding: HashMap::new(),
            parked: HashSet::new(),
            last_rev_save: Instant::now(),
            gauges: task_gauges,
            last_gauge_recount: Instant::now(),
        };
        let started = gate.startup().await;
        gate.publish_gauges(true);
        if let Err(stop) = started {
            debug!(?stop, "repo gate: stopped during startup");
            return gate.stats;
        }
        let mut tick = tokio::time::interval_at(Instant::now() + tick_every, tick_every);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut commands_open = true;
        loop {
            tokio::select! {
                biased;
                command = commands.recv(), if commands_open => match command {
                    Some(command) => {
                        if let Err(stop) = gate.apply(command).await {
                            debug!(?stop, "repo gate: stopped while applying a command");
                            break;
                        }
                    }
                    // Every sender is gone; the pipeline goes on.
                    None => commands_open = false,
                },
                _ = tick.tick() => gate.on_tick().await,
                received = input.recv() => {
                    let Some(op) = received else {
                        debug!(stats = ?gate.stats, "repo gate: input channel closed");
                        break;
                    };
                    let Some(forward) = gate.handle(op).await else {
                        debug!("repo gate: stopping with an event it could not buffer");
                        break;
                    };
                    match gate.send_downstream(forward).await {
                        Ok(()) => {}
                        Err(Stop::OutputClosed) => {
                            debug!("repo gate: output channel closed");
                            break;
                        }
                        Err(Stop::ShuttingDown) => {
                            info!(
                                target: "horizon_firehose::metrics",
                                event_type = "repo_gate_stopped_undrained",
                                "shutdown began while the publisher was not taking events; \
                                 the repo gate stops without draining, and what it did not \
                                 forward is replayed by the relay after the restart"
                            );
                            break;
                        }
                    }
                }
            }
        }
        // Jobs still running belong to nobody now.
        for job in gate.outstanding.values() {
            let _ = job.cancel.send(true);
        }
        gate.save_live_revs().await;
        gate.publish_gauges(true);
        gate.stats
    });
    GateHandle { task, gauges }
}
