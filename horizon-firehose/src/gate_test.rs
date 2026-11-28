//! Tests for the repo gate: a real state store in a temp directory, the
//! real gate task, and the test standing in for the stages around it
//! (it feeds the pipeline input, reads the output as the publisher
//! would, takes the jobs a worker would take, and sends the reports a
//! worker would send).

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::timeout;

use crate::backend::{FailMode, InMemoryBackend, StreamBackend};
use crate::cursor::{Cursors, cursor_key};
use crate::event::{
    AccountEvent, CommitEvent, Event, IdentityEvent, Operation, ResumeReason, SyncEvent,
    TombstoneEvent,
};
use crate::gate::{
    self, BackfillWiring, GateHandle, GateOptions, GateStats, Job, REASON_SNAPSHOT_BEHIND_SYNC,
    REASON_SUSPECTED_CRASH,
};
use crate::publisher::PublishOp;
use crate::repos::{
    AddOutcome, FailureKind, RemoveOutcome, RepoCommand, RepoRow, RepoState, Repos, ResyncOutcome,
    TrackedSet, command_channel,
};
use crate::store::Store;

const RELAY: &str = "wss://relay.test";
const RELAY_B: &str = "wss://relay-b.test";
const A: &str = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa";
const B: &str = "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb";
const C: &str = "did:plc:cccccccccccccccccccccccc";
const D: &str = "did:plc:dddddddddddddddddddddddd";
const WAIT: Duration = Duration::from_secs(5);

fn commit_on(did: &str, rev: &str, relay: &str) -> Event {
    Event::Commit(CommitEvent {
        repo: did.into(),
        commit: "bafycommit".into(),
        rev: rev.into(),
        since: None,
        ops: vec![],
        time: "2026-11-27T00:00:00.000Z".into(),
        relay: relay.into(),
    })
}

fn commit(did: &str, rev: &str) -> Event {
    commit_on(did, rev, RELAY)
}

fn sync(did: &str, rev: &str) -> Event {
    Event::Sync(SyncEvent {
        did: did.into(),
        rev: rev.into(),
        time: None,
        relay: RELAY.into(),
    })
}

fn identity_on(did: &str, relay: &str) -> Event {
    Event::Identity(IdentityEvent {
        did: did.into(),
        handle: None,
        relay: relay.into(),
    })
}

fn identity(did: &str) -> Event {
    identity_on(did, RELAY)
}

fn account(did: &str, active: bool) -> Event {
    Event::Account(AccountEvent {
        did: did.into(),
        active,
        status: None,
        relay: RELAY.into(),
    })
}

/// What came out of the gate, reduced to what the tests compare.
#[derive(Debug, PartialEq, Eq)]
enum Out {
    Publish(u64),
    Skip(u64),
    /// `type`, plus `:rev` for a commit or a sync.
    Flushed(String),
    Barrier,
    Resume,
}

fn label(event: &Event) -> String {
    match event {
        Event::Commit(c) => format!("commit:{}", c.rev),
        Event::Sync(s) => format!("sync:{}", s.rev),
        other => other.type_name().to_string(),
    }
}

#[derive(Clone)]
struct Opts {
    backfill: bool,
    publish_sync: bool,
    output_capacity: usize,
    /// Give the gate a job channel (otherwise it never dispatches).
    wiring: bool,
    concurrency: usize,
    max_buffer: u64,
    retry_initial: Duration,
    desynced_retry: Duration,
    /// `repos.max_car_bytes` as the gate sees it.
    max_car_bytes: u64,
}

impl Default for Opts {
    fn default() -> Self {
        Self {
            backfill: true,
            publish_sync: true,
            output_capacity: 256,
            wiring: true,
            concurrency: 4,
            max_buffer: 1000,
            retry_initial: Duration::from_secs(60),
            desynced_retry: Duration::from_secs(24 * 3600),
            max_car_bytes: 1_000_000,
        }
    }
}

struct Rig {
    store: Arc<Store>,
    tracked: TrackedSet,
    input: mpsc::Sender<PublishOp>,
    commands: mpsc::Sender<RepoCommand>,
    output: mpsc::Receiver<PublishOp>,
    jobs: Option<mpsc::Receiver<Job>>,
    shutdown_tx: watch::Sender<bool>,
    gate: GateHandle,
    dir: Arc<tempfile::TempDir>,
}

/// Start a gate over the store in `dir`, as a process start would.
async fn start_in(dir: Arc<tempfile::TempDir>, opts: &Opts, seed: &[&str]) -> Rig {
    let store = Arc::new(Store::open(dir.path()).unwrap());
    start_on(dir, store, opts, seed).await
}

async fn start_on(
    dir: Arc<tempfile::TempDir>,
    store: Arc<Store>,
    opts: &Opts,
    seed: &[&str],
) -> Rig {
    let mut repos = Repos::load(store.clone(), opts.backfill).unwrap();
    repos
        .add(seed.iter().map(|d| d.to_string()).collect())
        .await
        .unwrap();
    let tracked = repos.tracked_set();
    let (input, input_rx) = mpsc::channel(64);
    let (commands, commands_rx) = command_channel();
    let (output_tx, output) = mpsc::channel(opts.output_capacity);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (wiring, jobs) = if opts.wiring {
        let (jobs_tx, jobs_rx) = mpsc::channel(opts.concurrency);
        let wiring = BackfillWiring {
            jobs: jobs_tx,
            concurrency: opts.concurrency,
            max_buffer_events_per_repo: opts.max_buffer,
            max_car_bytes: opts.max_car_bytes,
            desynced_retry: opts.desynced_retry,
            error_retry_initial: opts.retry_initial,
            error_retry_max: Duration::from_secs(3600),
            tick: Duration::from_millis(20),
            shutdown: shutdown_rx,
        };
        (Some(wiring), Some(jobs_rx))
    } else {
        (None, None)
    };
    let gate = gate::spawn_with(
        repos,
        GateOptions {
            publish_sync: opts.publish_sync,
        },
        wiring,
        input_rx,
        commands_rx,
        output_tx,
    );
    Rig {
        store,
        tracked,
        input,
        commands,
        output,
        jobs,
        shutdown_tx,
        gate,
        dir,
    }
}

async fn start(opts: &Opts, seed: &[&str]) -> Rig {
    start_in(Arc::new(tempfile::tempdir().unwrap()), opts, seed).await
}

/// A gate with no job channel, so nothing is ever dispatched.
async fn rig(backfill: bool, publish_sync: bool, seed: &[&str], output_capacity: usize) -> Rig {
    start(
        &Opts {
            backfill,
            publish_sync,
            output_capacity,
            wiring: false,
            ..Opts::default()
        },
        seed,
    )
    .await
}

fn row_in(store: &Store, did: &str) -> Option<RepoRow> {
    store
        .repos_get(did)
        .unwrap()
        .map(|bytes| RepoRow::decode(did, &bytes).unwrap())
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

impl Rig {
    async fn send(&self, event: Event, seq: u64) {
        self.input
            .send(PublishOp::Publish(event, seq))
            .await
            .unwrap();
    }

    async fn raw(&mut self) -> PublishOp {
        timeout(WAIT, self.output.recv())
            .await
            .expect("the gate must forward something")
            .expect("the gate is still running")
    }

    /// The next item out of the gate. A barrier is answered at once,
    /// as a publisher that has written everything before it would.
    async fn next(&mut self) -> Out {
        match self.raw().await {
            PublishOp::Publish(_, seq) => Out::Publish(seq),
            PublishOp::Skip { seq, .. } => Out::Skip(seq),
            PublishOp::Flushed(event) => Out::Flushed(label(&event)),
            PublishOp::Barrier(reply) => {
                let _ = reply.send(());
                Out::Barrier
            }
            PublishOp::Resume { .. } => Out::Resume,
            other => panic!("unexpected {other:?}"),
        }
    }

    /// The next item as `("publish" | "skip" | "resume", seq)`.
    async fn next_kind(&mut self) -> (&'static str, u64) {
        match self.raw().await {
            PublishOp::Publish(_, seq) => ("publish", seq),
            PublishOp::Skip { relay, seq } => {
                assert_eq!(relay, RELAY, "a skip must name the event's relay");
                ("skip", seq)
            }
            PublishOp::Resume { .. } => ("resume", 0),
            other => panic!("unexpected {other:?}"),
        }
    }

    /// Nothing comes out of the gate for `for_ms`.
    async fn quiet(&mut self, for_ms: u64) {
        tokio::time::sleep(Duration::from_millis(for_ms)).await;
        if let Ok(op) = self.output.try_recv() {
            panic!("the gate must not have forwarded {op:?}");
        }
    }

    async fn job(&mut self) -> Job {
        timeout(WAIT, self.jobs.as_mut().expect("a job channel").recv())
            .await
            .expect("a job must be dispatched")
            .expect("the gate is still running")
    }

    /// No job is dispatched for `for_ms`.
    async fn no_job(&mut self, for_ms: u64) {
        tokio::time::sleep(Duration::from_millis(for_ms)).await;
        if let Ok(job) = self.jobs.as_mut().expect("a job channel").try_recv() {
            panic!("no job may be dispatched, got {job:?}");
        }
    }

    async fn report(&self, command: RepoCommand) {
        self.commands.send(command).await.unwrap();
    }

    async fn done(&self, did: &str, generation: u64, rev: &str) {
        self.report(RepoCommand::BackfillDone {
            did: did.into(),
            generation,
            rev: rev.into(),
            commit: "bafysnapshot".into(),
        })
        .await;
    }

    async fn failed(&self, did: &str, generation: u64, kind: FailureKind, reason: &str) {
        self.report(RepoCommand::BackfillFailed {
            did: did.into(),
            generation,
            kind,
            reason: reason.into(),
        })
        .await;
    }

    async fn abandoned(&self, did: &str, generation: u64) {
        self.report(RepoCommand::JobAbandoned {
            did: did.into(),
            generation,
        })
        .await;
    }

    async fn add(&self, dids: &[&str]) -> AddOutcome {
        let (reply, rx) = oneshot::channel();
        self.report(RepoCommand::Add {
            dids: dids.iter().map(|d| d.to_string()).collect(),
            reply,
        })
        .await;
        timeout(WAIT, rx).await.unwrap().unwrap().unwrap()
    }

    async fn remove(&self, dids: &[&str]) -> RemoveOutcome {
        let (reply, rx) = oneshot::channel();
        self.report(RepoCommand::Remove {
            dids: dids.iter().map(|d| d.to_string()).collect(),
            reply,
        })
        .await;
        timeout(WAIT, rx).await.unwrap().unwrap().unwrap()
    }

    async fn resync(&self, dids: &[&str]) -> ResyncOutcome {
        let (reply, rx) = oneshot::channel();
        self.report(RepoCommand::Resync {
            dids: dids.iter().map(|d| d.to_string()).collect(),
            reply,
        })
        .await;
        timeout(WAIT, rx).await.unwrap().unwrap().unwrap()
    }

    fn stored(&self, did: &str) -> Option<RepoRow> {
        row_in(&self.store, did)
    }

    fn buffered(&self) -> u64 {
        self.store.gate_len().unwrap()
    }

    /// Wait until the stored row of `did` is in `state`.
    async fn wait_state(&self, did: &str, state: RepoState) -> RepoRow {
        let deadline = std::time::Instant::now() + WAIT;
        loop {
            if let Some(row) = self.stored(did)
                && row.state == state
            {
                return row;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "{did} must become {state:?}, is {:?}",
                self.stored(did)
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// The store as a crash right now would leave it.
    fn crashed(&self) -> (tempfile::TempDir, Store) {
        let dir = tempfile::tempdir().unwrap();
        self.store.crash_copy_into(dir.path());
        let store = Store::open(dir.path()).unwrap();
        (dir, store)
    }

    /// Close the pipeline input and collect the gate's stats.
    async fn finish(self) -> GateStats {
        drop(self.input);
        timeout(WAIT, self.gate.join())
            .await
            .expect("the gate must exit when its input closes")
    }

    /// End this "process": the gate exits, and the store is closed,
    /// with or without the clean-shutdown marker. Returns the directory
    /// for the next start.
    async fn stop(self, clean: bool) -> (Arc<tempfile::TempDir>, GateStats) {
        let Rig {
            store,
            input,
            gate,
            dir,
            ..
        } = self;
        drop(input);
        let stats = timeout(WAIT, gate.join())
            .await
            .expect("the gate must exit when its input closes");
        if clean {
            store.mark_clean_shutdown().unwrap();
        }
        let deadline = std::time::Instant::now() + WAIT;
        while Arc::strong_count(&store) > 1 {
            assert!(
                std::time::Instant::now() < deadline,
                "everything must let go of the store"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        drop(store);
        (dir, stats)
    }
}

// ─── Without backfill ──────────────────────────────────────────────

#[tokio::test]
async fn active_repos_pass_untracked_dids_become_skips_and_markers_are_untouched() {
    let mut r = rig(false, true, &[A], 64).await;
    r.send(commit(A, "3kaaa"), 1).await;
    r.send(commit(B, "3kaaa"), 2).await;
    r.send(identity(A), 3).await;
    r.send(
        Event::Tombstone(TombstoneEvent {
            did: B.into(),
            relay: RELAY.into(),
        }),
        4,
    )
    .await;
    r.input
        .send(PublishOp::Skip {
            relay: RELAY.into(),
            seq: 5,
        })
        .await
        .unwrap();
    r.input
        .send(PublishOp::Resume {
            relay: RELAY.into(),
            reason: ResumeReason::NoSavedCursor,
        })
        .await
        .unwrap();
    r.send(account(A, true), 6).await;

    // Same order out as in, one item out per item in.
    let mut seen = Vec::new();
    for _ in 0..7 {
        seen.push(r.next_kind().await);
    }
    assert_eq!(
        seen,
        vec![
            ("publish", 1),
            ("skip", 2),
            ("publish", 3),
            ("skip", 4),
            ("skip", 5),
            ("resume", 0),
            ("publish", 6),
        ]
    );
    let stats = r.finish().await;
    assert_eq!(stats.items_in, 7);
    assert_eq!(stats.forwarded, 3);
    assert_eq!(stats.untracked_skipped, 2);
}

#[tokio::test]
async fn sync_for_an_active_repo_is_a_skip_unless_publish_sync_is_on() {
    let mut off = rig(false, false, &[A], 64).await;
    off.send(sync(A, "3kaaa"), 10).await;
    off.send(commit(A, "3kbbb"), 11).await;
    assert_eq!(off.next_kind().await, ("skip", 10));
    assert_eq!(off.next_kind().await, ("publish", 11));
    let stats = off.finish().await;
    assert_eq!(stats.sync_skipped, 1);

    let mut on = rig(false, true, &[A], 64).await;
    on.send(sync(A, "3kaaa"), 10).await;
    // Untracked syncs are skips whatever the option says.
    on.send(sync(B, "3kaaa"), 11).await;
    match on.raw().await {
        PublishOp::Publish(Event::Sync(s), 10) => assert_eq!(s.did, A),
        other => panic!("expected the sync to be forwarded, got {other:?}"),
    }
    assert_eq!(on.next_kind().await, ("skip", 11));
    let stats = on.finish().await;
    assert_eq!(stats.sync_skipped, 0);
    assert_eq!(stats.untracked_skipped, 1);
    assert_eq!(
        stats.resets_sync, 0,
        "without backfill a sync never resets a repo"
    );
}

/// A command takes effect between pipeline items: events sent before
/// it is applied see the old state, events sent after its reply see
/// the new one, and the store and tracked set already hold the change
/// when the reply arrives.
#[tokio::test]
async fn commands_change_what_later_events_do() {
    let mut r = rig(false, true, &[], 64).await;
    r.send(commit(A, "3kaaa"), 1).await;
    assert_eq!(r.next_kind().await, ("skip", 1));

    assert_eq!(
        r.add(&[A]).await,
        AddOutcome {
            added: 1,
            existing: 0
        }
    );
    assert!(
        r.tracked.contains(A),
        "tracked by the time the reply arrives"
    );
    assert_eq!(r.stored(A).unwrap().state, RepoState::Active);
    r.send(commit(A, "3kbbb"), 2).await;
    assert_eq!(r.next_kind().await, ("publish", 2));

    assert_eq!(r.remove(&[A]).await, RemoveOutcome { removed: 1 });
    assert!(!r.tracked.contains(A));
    assert_eq!(r.stored(A), None);
    r.send(commit(A, "3kccc"), 3).await;
    assert_eq!(r.next_kind().await, ("skip", 3));

    let stats = r.finish().await;
    assert_eq!(stats.commands_applied, 2);
    assert_eq!(stats.commands_failed, 0);
}

#[tokio::test]
async fn forwarded_commits_move_last_rev_and_a_state_change_saves_it() {
    let mut r = rig(true, true, &[], 64).await;
    // With backfill on, an added repo is pending, and its events are
    // held back, not forwarded.
    r.add(&[A]).await;
    assert_eq!(r.stored(A).unwrap().state, RepoState::Pending);
    r.send(commit(A, "3kaaa"), 1).await;
    assert_eq!(r.next_kind().await, ("skip", 1));
    assert_eq!(r.resync(&[A]).await.reset, 1);
    assert_eq!(
        r.stored(A).unwrap().last_rev,
        None,
        "a commit that was not forwarded must not count as forwarded"
    );
    let stats = r.finish().await;
    assert_eq!(stats.buffered, 1);
    assert_eq!(stats.forwarded, 0);

    let mut r = rig(false, true, &[A], 64).await;
    r.send(commit(A, "3kccc"), 1).await;
    r.send(commit(A, "3kbbb"), 2).await;
    assert_eq!(r.next_kind().await, ("publish", 1));
    assert_eq!(r.next_kind().await, ("publish", 2));
    r.resync(&[A]).await;
    assert_eq!(r.stored(A).unwrap().last_rev.as_deref(), Some("3kccc"));
    r.finish().await;
}

/// `last_rev` moves in memory only; it is written when the gate exits
/// (and every 60 s while it runs).
#[tokio::test]
async fn last_rev_is_saved_when_the_gate_exits() {
    let mut r = rig(false, true, &[A, B], 64).await;
    r.send(commit(A, "3kaaa"), 1).await;
    r.send(commit(A, "3kbbb"), 2).await;
    assert_eq!(r.next_kind().await, ("publish", 1));
    assert_eq!(r.next_kind().await, ("publish", 2));
    assert_eq!(
        r.stored(A).unwrap().last_rev,
        None,
        "forwarding a commit is not a store write"
    );
    let (dir, _) = r.stop(true).await;
    let store = Store::open(dir.path()).unwrap();
    assert_eq!(
        row_in(&store, A).unwrap().last_rev.as_deref(),
        Some("3kbbb")
    );
    assert_eq!(row_in(&store, B).unwrap().last_rev, None);
}

#[tokio::test]
async fn a_failed_command_reports_the_error_and_the_gate_keeps_running() {
    let mut r = rig(false, true, &[], 64).await;
    r.store.fail_next_repos_commit();
    let (reply, rx) = oneshot::channel();
    r.commands
        .send(RepoCommand::Add {
            dids: vec![A.into()],
            reply,
        })
        .await
        .unwrap();
    let err = timeout(WAIT, rx).await.unwrap().unwrap().unwrap_err();
    assert!(err.contains("injected"), "{err}");
    assert!(!r.tracked.contains(A));
    r.send(commit(A, "3kaaa"), 1).await;
    assert_eq!(r.next_kind().await, ("skip", 1));

    assert_eq!(r.add(&[A]).await.added, 1);
    let stats = r.finish().await;
    assert_eq!(stats.commands_failed, 1);
    assert_eq!(stats.commands_applied, 1);
}

/// While the gate is blocked sending downstream it applies nothing;
/// the command waits in the queue and is applied, in its place, when
/// the pipeline moves again.
#[tokio::test]
async fn a_command_waits_while_the_gate_is_blocked_downstream_and_then_applies() {
    let mut r = rig(false, true, &[A], 1).await;
    // Output capacity 1: the first item fills it, the second blocks
    // the gate in `send`.
    r.send(commit(A, "3kaaa"), 1).await;
    r.send(commit(A, "3kbbb"), 2).await;
    r.send(commit(B, "3kccc"), 3).await;
    tokio::time::sleep(Duration::from_millis(100)).await;

    let (reply, mut rx) = oneshot::channel();
    r.commands
        .send(RepoCommand::Add {
            dids: vec![B.into()],
            reply,
        })
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(rx.try_recv().is_err(), "no reply while the gate is blocked");
    assert!(!r.tracked.contains(B));
    assert_eq!(r.stored(B), None);

    // Downstream starts reading: the blocked item goes out, and the
    // command is applied before the next pipeline item is taken.
    assert_eq!(r.next_kind().await, ("publish", 1));
    assert_eq!(r.next_kind().await, ("publish", 2));
    assert_eq!(
        r.next_kind().await,
        ("publish", 3),
        "the event for B came after the add in the gate's order"
    );
    let outcome = timeout(WAIT, &mut rx).await.unwrap().unwrap().unwrap();
    assert_eq!(outcome.added, 1);
    assert!(r.tracked.contains(B));
    r.finish().await;
}

#[tokio::test]
async fn the_gate_exits_when_its_input_closes_even_with_a_command_sender_alive() {
    let r = rig(false, true, &[A], 64).await;
    let commands = r.commands.clone();
    let stats = r.finish().await;
    assert_eq!(stats, GateStats::default());
    // The queue is closed with it: a late command is refused, not
    // left unanswered.
    let (reply, _rx) = oneshot::channel();
    assert!(
        commands
            .send(RepoCommand::Add {
                dids: vec![B.into()],
                reply,
            })
            .await
            .is_err()
    );
}

#[tokio::test]
async fn the_gate_keeps_forwarding_after_every_command_sender_is_gone() {
    let mut r = rig(false, true, &[A], 64).await;
    let (unused, _) = command_channel();
    drop(std::mem::replace(&mut r.commands, unused));
    tokio::time::sleep(Duration::from_millis(50)).await;
    r.send(commit(A, "3kaaa"), 1).await;
    assert_eq!(r.next_kind().await, ("publish", 1));
    let stats = r.finish().await;
    assert_eq!(stats.forwarded, 1);
}

#[tokio::test]
async fn the_gate_exits_when_the_stage_after_it_is_gone() {
    let Rig {
        input,
        output,
        gate,
        commands: _commands,
        store: _store,
        tracked: _tracked,
        jobs: _jobs,
        shutdown_tx: _shutdown_tx,
        dir: _dir,
    } = rig(false, true, &[A], 64).await;
    drop(output);
    input
        .send(PublishOp::Publish(commit(A, "3kaaa"), 1))
        .await
        .unwrap();
    timeout(WAIT, gate.join())
        .await
        .expect("the gate must not outlive its output");
}

/// With backfill off there is nothing to reset to, so an
/// unverifiable event is skipped and counted, and the repo stays live.
#[tokio::test]
async fn unverifiable_without_backfill_is_skipped_and_counted() {
    let mut r = rig(false, true, &[A], 64).await;
    r.input
        .send(PublishOp::Unverifiable(commit(A, "3kaaa"), 1))
        .await
        .unwrap();
    r.send(commit(A, "3kbbb"), 2).await;
    assert_eq!(r.next().await, Out::Skip(1));
    assert_eq!(r.next().await, Out::Publish(2));
    assert_eq!(r.stored(A).unwrap().state, RepoState::Active);
    let stats = r.finish().await;
    assert_eq!(stats.unverifiable_dropped, 1);
    assert_eq!(stats.resets_unverifiable, 0);
}

// ─── Buffer and flush ──────────────────────────────────────────────

/// The order on the stream: backfill for generation g, then the live
/// events that were held back, in arrival order, minus commits the
/// snapshot already
/// has; live events that arrive during the flush come after it. The
/// repo is active, and its buffer gone, only once the publisher has
/// confirmed the flush.
#[tokio::test]
async fn held_back_events_are_flushed_in_order_after_the_backfill_and_old_revs_are_dropped() {
    let mut r = start(&Opts::default(), &[A]).await;
    let job = r.job().await;
    assert_eq!((job.did.as_str(), job.generation), (A, 1));
    // `backfilling` and the generation were durable before the job was
    // sent: a crash at this point finds them.
    let (_crash_dir, crashed) = r.crashed();
    let row = row_in(&crashed, A).unwrap();
    assert_eq!((row.state, row.generation), (RepoState::Backfilling, 1));
    assert_eq!(crashed.next_gen().unwrap(), 2);
    drop(crashed);

    let mut with_op = commit(A, "3kddd");
    if let Event::Commit(c) = &mut with_op {
        c.since = Some("3kccc".into());
        c.ops.push(Operation {
            action: "create".into(),
            path: "app.bsky.feed.post/abc".into(),
            cid: Some("bafyrecord".into()),
            record: Some(serde_json::json!({"$type": "app.bsky.feed.post", "text": "hi"})),
        });
    }
    let original = serde_json::to_value(&with_op).unwrap();
    let held = [
        commit(A, "3kaaa"), // below the snapshot
        identity(A),
        commit(A, "3kccc"), // exactly the snapshot
        with_op,
        commit(A, "3keee"),
    ];
    for (i, event) in held.into_iter().enumerate() {
        let seq = 10 + i as u64;
        r.send(event, seq).await;
        assert_eq!(r.next().await, Out::Skip(seq));
        assert_eq!(
            r.buffered(),
            i as u64 + 1,
            "the entry is in the store by the time its skip is out"
        );
    }

    r.done(A, 1, "3kccc").await;
    match r.raw().await {
        PublishOp::Flushed(event) => assert_eq!(label(&event), "identity"),
        other => panic!("expected the identity first, got {other:?}"),
    }
    match r.raw().await {
        PublishOp::Flushed(event) => assert_eq!(
            serde_json::to_value(&event).unwrap(),
            original,
            "an event comes out of the buffer exactly as it went in"
        ),
        other => panic!("expected the commit, got {other:?}"),
    }
    assert_eq!(r.next().await, Out::Flushed("commit:3keee".into()));
    let PublishOp::Barrier(confirm) = r.raw().await else {
        panic!("a barrier follows the flushed events");
    };

    // Not confirmed yet: still backfilling, buffer intact, and a live
    // event that arrives now waits.
    r.send(commit(A, "3kfff"), 20).await;
    r.quiet(100).await;
    assert_eq!(r.stored(A).unwrap().state, RepoState::Backfilling);
    assert_eq!(r.buffered(), 5);

    confirm.send(()).unwrap();
    assert_eq!(
        r.next().await,
        Out::Publish(20),
        "live events during the flush are published after it, not buffered"
    );
    let row = r.stored(A).unwrap();
    assert_eq!(row.state, RepoState::Active);
    assert_eq!(row.rev.as_deref(), Some("3kccc"));
    assert_eq!(
        row.last_rev.as_deref(),
        Some("3keee"),
        "max(R, highest flushed rev)"
    );
    assert_eq!((row.attempts, row.crash_attempts), (0, 0));
    assert_eq!(r.buffered(), 0);
    // Buffer deletion and activation were one durable commit.
    let (_crash_dir, crashed) = r.crashed();
    assert_eq!(row_in(&crashed, A).unwrap().state, RepoState::Active);
    assert_eq!(crashed.gate_len().unwrap(), 0);

    let stats = r.finish().await;
    assert_eq!(stats.buffered, 5);
    assert_eq!(stats.flushed, 3);
    assert_eq!(stats.flush_dropped, 2);
    assert_eq!(stats.activations, 1);
    assert_eq!(stats.jobs_dispatched, 1);
}

/// Dedupe: a reconnect replays the same frames; a failover replays
/// them from another relay whose seqs collide with the first one's.
/// Neither double-buffers, and the dedupe state survives a restart.
#[tokio::test]
async fn replays_after_a_reconnect_or_a_failover_are_not_buffered_twice() {
    let mut r = start(&Opts::default(), &[A]).await;
    let _job = r.job().await;
    let skip_from = |op: PublishOp| match op {
        PublishOp::Skip { relay, seq } => (relay, seq),
        other => panic!("expected a skip, got {other:?}"),
    };

    r.send(commit(A, "3kaaa"), 10).await;
    r.send(identity(A), 11).await;
    assert_eq!(skip_from(r.raw().await), (RELAY.to_string(), 10));
    assert_eq!(skip_from(r.raw().await), (RELAY.to_string(), 11));
    assert_eq!(r.buffered(), 2);

    // Reconnect: the same relay sends both again.
    r.send(commit(A, "3kaaa"), 10).await;
    r.send(identity(A), 11).await;
    assert_eq!(skip_from(r.raw().await), (RELAY.to_string(), 10));
    assert_eq!(skip_from(r.raw().await), (RELAY.to_string(), 11));
    assert_eq!(r.buffered(), 2, "replayed frames are duplicates");

    // Failover: another relay, its own numbering. Its seq 11 is the
    // commit the first relay sent as 10, and its seq 10 is a different
    // identity event than the first relay's seq 11.
    r.send(commit_on(A, "3kaaa", RELAY_B), 11).await;
    assert_eq!(skip_from(r.raw().await), (RELAY_B.to_string(), 11));
    assert_eq!(r.buffered(), 2, "the same commit, known by its rev");
    r.send(identity_on(A, RELAY_B), 11).await;
    assert_eq!(skip_from(r.raw().await), (RELAY_B.to_string(), 11));
    assert_eq!(
        r.buffered(),
        3,
        "a colliding seq from another relay is a different event and is kept"
    );
    r.send(commit_on(A, "3kbbb", RELAY_B), 12).await;
    assert_eq!(skip_from(r.raw().await), (RELAY_B.to_string(), 12));
    assert_eq!(r.buffered(), 4);

    // Restart: the dedupe state is rebuilt from the store.
    let (dir, stats) = r.stop(true).await;
    assert_eq!(stats.buffered, 4);
    assert_eq!(stats.duplicates_skipped, 3);
    let mut r = start_in(dir, &Opts::default(), &[]).await;
    let job = r.job().await;
    assert!(job.generation > 1, "a restart backfills under a new gen");
    r.send(commit(A, "3kaaa"), 10).await;
    r.send(identity(A), 11).await;
    r.send(identity_on(A, RELAY_B), 11).await;
    r.send(commit_on(A, "3kbbb", RELAY_B), 12).await;
    for _ in 0..4 {
        skip_from(r.raw().await);
    }
    assert_eq!(r.buffered(), 4, "everything replayed was already buffered");
    r.send(commit(A, "3kccc"), 13).await;
    skip_from(r.raw().await);
    assert_eq!(r.buffered(), 5);
    let stats = r.finish().await;
    assert_eq!(stats.duplicates_skipped, 4);
}

/// Durability, Redis mode: an event is buffered without an fsync
/// and its skip moves the in-memory cursor. Whatever instant the
/// process dies at, a saved cursor never covers an event whose buffer
/// entry is not on disk, and the replay of an uncovered frame is
/// absorbed by dedupe.
#[tokio::test]
async fn a_saved_cursor_never_covers_an_event_whose_buffer_entry_could_be_lost() {
    let mut r = start(
        &Opts {
            wiring: false,
            ..Opts::default()
        },
        &[A],
    )
    .await;
    let backend = Arc::new(InMemoryBackend::new());
    let cursors = Cursors::new();
    let key = cursor_key(RELAY);

    // The publisher's part for a skip: advance the in-memory cursor.
    r.send(commit(A, "3kaaa"), 5).await;
    assert_eq!(r.next().await, Out::Skip(5));
    cursors.advance(RELAY, 5).await;

    // Killed before any cursor save: the entry is lost, and so is the
    // cursor move. The relay replays seq 5.
    let (_d, crashed) = r.crashed();
    assert_eq!(crashed.gate_len().unwrap(), 0);
    assert_eq!(backend.get_cursor(&key).await.unwrap(), None);
    drop(crashed);

    // A save is snapshot, durable commit, cursor write.
    let outcome = cursors
        .persist_all_after_flush(backend.as_ref(), Some(&r.store))
        .await;
    assert_eq!((outcome.written, outcome.failed), (1, 0));
    let (_d, crashed) = r.crashed();
    assert_eq!(backend.get_cursor(&key).await.unwrap(), Some(5));
    assert_eq!(
        crashed.gate_len().unwrap(),
        1,
        "the cursor covers seq 5 and the entry is on disk"
    );
    drop(crashed);

    // Killed between the durable commit and the cursor write.
    r.send(commit(A, "3kbbb"), 6).await;
    assert_eq!(r.next().await, Out::Skip(6));
    cursors.advance(RELAY, 6).await;
    backend.set_fail_mode(FailMode::FailNext(1)).await;
    let outcome = cursors
        .persist_all_after_flush(backend.as_ref(), Some(&r.store))
        .await;
    assert_eq!(outcome.failed, 1, "the cursor write was the injected crash");
    assert_eq!(backend.get_cursor(&key).await.unwrap(), Some(5));
    let crash_dir = Arc::new(tempfile::tempdir().unwrap());
    r.store.crash_copy_into(crash_dir.path());

    // A flush that fails writes no cursor at all.
    r.send(commit(A, "3kccc"), 7).await;
    assert_eq!(r.next().await, Out::Skip(7));
    cursors.advance(RELAY, 7).await;
    r.store.fail_next_flush();
    cursors
        .persist_all_after_flush(backend.as_ref(), Some(&r.store))
        .await;
    assert_eq!(
        backend.get_cursor(&key).await.unwrap(),
        Some(5),
        "no cursor is written past an entry that was not made durable"
    );
    r.finish().await;

    // The restart after the second crash: the cursor says 5, so the
    // relay replays seq 6, which is already in the buffer.
    let mut restarted = start_in(
        crash_dir,
        &Opts {
            wiring: false,
            ..Opts::default()
        },
        &[],
    )
    .await;
    assert_eq!(restarted.buffered(), 2);
    restarted.send(commit(A, "3kbbb"), 6).await;
    assert_eq!(restarted.next().await, Out::Skip(6));
    assert_eq!(restarted.buffered(), 2, "the replay is deduplicated");
    let stats = restarted.finish().await;
    assert_eq!(stats.duplicates_skipped, 1);
}

// ─── Stale reports, resets, one job per DID ────────────────────────

/// A resync while a job runs: the job is cancelled, the buffer is
/// dropped, and the repo is not dispatched again until the old job has
/// reported. Its late `BackfillDone` activates nothing.
#[tokio::test]
async fn a_stale_done_after_a_resync_is_ignored_and_a_new_generation_runs() {
    let mut r = start(&Opts::default(), &[A]).await;
    let first = r.job().await;
    r.send(commit(A, "3kaaa"), 1).await;
    assert_eq!(r.next().await, Out::Skip(1));
    assert_eq!(r.buffered(), 1);

    assert_eq!(r.resync(&[A]).await.reset, 1);
    assert!(*first.cancel.borrow(), "the running job is cancelled");
    assert_eq!(r.stored(A).unwrap().state, RepoState::Pending);
    assert_eq!(r.buffered(), 0, "a reset clears the buffer");
    r.no_job(150).await;

    r.send(commit(A, "3kbbb"), 2).await;
    assert_eq!(r.next().await, Out::Skip(2));
    // The old worker finished just before it saw the cancellation.
    r.done(A, first.generation, "3kzzz").await;
    let second = r.job().await;
    assert!(second.generation > first.generation);
    assert!(!*second.cancel.borrow());
    r.quiet(50).await;
    assert_eq!(
        r.stored(A).unwrap().state,
        RepoState::Backfilling,
        "the stale completion activated nothing"
    );
    assert_eq!(r.buffered(), 1);

    r.done(A, second.generation, "3kaaa").await;
    assert_eq!(r.next().await, Out::Flushed("commit:3kbbb".into()));
    assert_eq!(r.next().await, Out::Barrier);
    r.wait_state(A, RepoState::Active).await;
    let stats = r.finish().await;
    assert_eq!(stats.stale_reports, 1);
    assert_eq!(stats.resets_resync, 1);
    assert_eq!(stats.activations, 1);
    assert_eq!(stats.jobs_dispatched, 2);
}

/// Overflow: at the limit the repo is reset, so the new backfill
/// is fetched later than every event that was dropped.
#[tokio::test]
async fn a_full_buffer_resets_the_repo_and_the_old_job_s_done_is_ignored() {
    let mut r = start(
        &Opts {
            max_buffer: 3,
            ..Opts::default()
        },
        &[A],
    )
    .await;
    let first = r.job().await;
    for (seq, rev) in [(1, "3kaaa"), (2, "3kbbb"), (3, "3kccc")] {
        r.send(commit(A, rev), seq).await;
        assert_eq!(r.next().await, Out::Skip(seq));
    }
    assert_eq!(r.buffered(), 3);
    assert!(!*first.cancel.borrow());

    r.send(commit(A, "3kddd"), 4).await;
    assert_eq!(r.next().await, Out::Skip(4));
    assert!(*first.cancel.borrow(), "overflow cancels the running job");
    assert_eq!(r.buffered(), 1, "only the event that overflowed remains");
    assert_eq!(r.stored(A).unwrap().state, RepoState::Pending);
    r.no_job(100).await;

    r.done(A, first.generation, "3kccc").await;
    let second = r.job().await;
    assert!(second.generation > first.generation);
    assert_eq!(r.stored(A).unwrap().state, RepoState::Backfilling);

    r.done(A, second.generation, "3kccc").await;
    assert_eq!(r.next().await, Out::Flushed("commit:3kddd".into()));
    assert_eq!(r.next().await, Out::Barrier);
    r.wait_state(A, RepoState::Active).await;
    let stats = r.finish().await;
    assert_eq!(stats.buffer_overflows, 1);
    assert_eq!(stats.resets_overflow, 1);
    assert_eq!(stats.stale_reports, 1);
}

/// Remove then add of the same DID while its job still runs: the new
/// incarnation waits for the old job's report, and gets a generation
/// the old one never had.
#[tokio::test]
async fn a_stale_done_after_remove_and_re_add_is_ignored_and_generations_do_not_overlap() {
    let mut r = start(&Opts::default(), &[A]).await;
    let first = r.job().await;
    r.send(commit(A, "3kaaa"), 1).await;
    assert_eq!(r.next().await, Out::Skip(1));

    assert_eq!(r.remove(&[A]).await.removed, 1);
    assert!(*first.cancel.borrow(), "removal cancels the job");
    assert_eq!(r.stored(A), None);
    assert_eq!(r.buffered(), 0, "removal deletes the buffer");
    assert_eq!(r.add(&[A]).await.added, 1);
    assert_eq!(r.stored(A).unwrap().state, RepoState::Pending);
    r.no_job(150).await;

    r.done(A, first.generation, "3kaaa").await;
    let second = r.job().await;
    assert!(
        second.generation > first.generation,
        "generations are unique across incarnations"
    );
    r.quiet(50).await;
    assert_eq!(r.stored(A).unwrap().state, RepoState::Backfilling);
    let stats = r.finish().await;
    assert_eq!(stats.stale_reports, 1);
    assert_eq!(stats.activations, 0);
}

/// A cancelled worker reports `JobAbandoned`; that frees the DID too.
#[tokio::test]
async fn an_abandoned_job_frees_its_slot_and_the_reset_repo_is_dispatched_again() {
    let mut r = start(
        &Opts {
            concurrency: 1,
            ..Opts::default()
        },
        &[A],
    )
    .await;
    let first = r.job().await;
    r.add(&[B]).await;
    r.no_job(100).await; // the one slot is taken
    r.resync(&[A]).await;
    r.no_job(100).await;
    r.abandoned(A, first.generation).await;
    // A and B were added at different times; the earlier one goes first.
    let next = r.job().await;
    assert_eq!(next.did, A);
    assert!(next.generation > first.generation);
    r.no_job(100).await;
    r.abandoned(A, next.generation).await;
    let stats = r.finish().await;
    assert_eq!(stats.stale_reports, 0);
}

// ─── Crash recovery ────────────────────────────────────────────────

/// A crash between the flush and the activation commit. The repo
/// is found `backfilling`, goes back to `pending` with its buffer, and
/// a new generation runs.
#[tokio::test]
async fn a_crash_between_flush_and_activation_keeps_the_buffer_and_runs_a_new_generation() {
    let mut r = start(&Opts::default(), &[A]).await;
    let first = r.job().await;
    r.send(commit(A, "3kbbb"), 1).await;
    r.send(identity(A), 2).await;
    assert_eq!(r.next().await, Out::Skip(1));
    assert_eq!(r.next().await, Out::Skip(2));
    // The flusher's (or the cursor persister's) durable commit: from
    // here on a saved cursor may cover both events.
    r.store.flush(None).unwrap();

    r.done(A, first.generation, "3kaaa").await;
    assert!(matches!(r.raw().await, PublishOp::Flushed(_)));
    assert!(matches!(r.raw().await, PublishOp::Flushed(_)));
    let PublishOp::Barrier(_never_answered) = r.raw().await else {
        panic!("a barrier follows the flushed events");
    };
    // The process dies here: flushed and confirmed nowhere.
    let crash_dir = Arc::new(tempfile::tempdir().unwrap());
    r.store.crash_copy_into(crash_dir.path());

    let mut restarted = start_in(crash_dir, &Opts::default(), &[]).await;
    let second = restarted.job().await;
    assert_eq!(second.did, A);
    assert!(second.generation > first.generation);
    assert_eq!(restarted.buffered(), 2, "the buffer survived the crash");
    let row = restarted.stored(A).unwrap();
    assert_eq!(row.state, RepoState::Backfilling);
    assert_eq!(row.generation, second.generation);
    assert_eq!(
        row.crash_attempts, 0,
        "the exit was not clean, but the snapshot had been parsed long before: \
         no risk marker, no crashed attempt"
    );

    // The new snapshot is later; what it does not hold is flushed again.
    restarted.done(A, second.generation, "3kbbb").await;
    assert_eq!(restarted.next().await, Out::Flushed("identity".into()));
    assert_eq!(restarted.next().await, Out::Barrier);
    restarted.wait_state(A, RepoState::Active).await;
    restarted.finish().await;
}

/// What a backfill worker does when it starts parsing the fetched repo
/// of `job`: the durable marker the crash-loop guard reads.
fn enter_risky_section(r: &Rig, job: &Job) {
    r.store.risk_enter(&job.did, job.generation).unwrap();
}

/// Crash-loop guard: a repo whose snapshot was being parsed at
/// three unclean exits is set aside with `suspected_crash`, and the
/// rest of the backfill goes on. Only the repo that was inside the
/// risky section is counted: another repo that was merely being
/// fetched at the same unclean exits is not.
#[tokio::test]
async fn three_unclean_exits_during_a_parse_set_the_repo_aside_and_others_proceed() {
    let opts = Opts::default();
    // A is being parsed when the process dies; C is only being fetched.
    let mut r = start(&opts, &[A, C]).await;
    let mut last_gen = 0;
    for _ in 0..2 {
        let job = r.job().await;
        if job.did == A {
            last_gen = job.generation;
            enter_risky_section(&r, &job);
        }
    }
    let mut dir = r.stop(false).await.0;

    for expected_attempts in 1..=2u32 {
        let mut r = start_in(dir, &opts, &[]).await;
        let first = r.job().await;
        let second = r.job().await;
        assert!(
            r.store.risk_entries().unwrap().is_empty(),
            "recovery empties the markers it has counted"
        );
        for job in [first, second] {
            assert!(job.generation > last_gen, "every attempt has its own gen");
            if job.did == A {
                enter_risky_section(&r, &job);
            }
        }
        assert_eq!(r.stored(A).unwrap().crash_attempts, expected_attempts);
        assert_eq!(
            r.stored(C).unwrap().crash_attempts,
            0,
            "C was dispatched but never inside the risky section"
        );
        last_gen = r
            .stored(A)
            .unwrap()
            .generation
            .max(r.stored(C).unwrap().generation);
        dir = r.stop(false).await.0;
    }

    // Third unclean exit with A mid-parse.
    let before = now_ms();
    let mut r = start_in(dir, &opts, &[]).await;
    let row = r.wait_state(A, RepoState::Error).await;
    assert_eq!(row.error.as_deref(), Some(REASON_SUSPECTED_CRASH));
    assert_eq!(row.crash_attempts, 3);
    let wait = row.next_attempt_at.unwrap() - before;
    assert!(
        (3_590_000..=3_610_000).contains(&wait),
        "first backoff is one hour, got {wait} ms"
    );
    // C, innocent, is simply backfilled again.
    let job = r.job().await;
    assert_eq!(job.did, C);
    assert_eq!(r.stored(C).unwrap().crash_attempts, 0);
    r.no_job(150).await;

    // Another repo is not held up by A.
    r.add(&[B]).await;
    let job = r.job().await;
    assert_eq!(job.did, B);
    // Events for the repo that was set aside are still held back.
    r.send(commit(A, "3kaaa"), 1).await;
    assert_eq!(r.next().await, Out::Skip(1));
    assert_eq!(r.buffered(), 1);
    let (dir, stats) = r.stop(false).await;
    assert_eq!(stats.suspected_crashes, 1);

    // A fourth unclean exit counts against nobody: A was not being
    // backfilled, and B and C were dispatched but not being parsed.
    let mut r = start_in(dir, &opts, &[]).await;
    let first = r.job().await.did;
    let second = r.job().await.did;
    let mut again = vec![first, second];
    again.sort();
    assert_eq!(
        again,
        vec![B.to_string(), C.to_string()],
        "B and C are backfilled again; A still waits out its backoff"
    );
    assert_eq!(r.stored(A).unwrap().crash_attempts, 3);
    assert_eq!(r.stored(B).unwrap().crash_attempts, 0);
    assert_eq!(r.stored(C).unwrap().crash_attempts, 0);
    assert_eq!(r.buffered(), 1, "A's held-back event is still there");
    r.finish().await;
}

/// The guard's scope: an unclean exit while a repo's backfill was
/// dispatched but had not reached the parse (it was resolving, or
/// fetching) counts nothing, however often it happens. Three unrelated
/// kills do not set an innocent repo aside.
#[tokio::test]
async fn unclean_exits_during_a_plain_fetch_do_not_count_against_the_repo() {
    let opts = Opts::default();
    let mut dir = Arc::new(tempfile::tempdir().unwrap());
    let mut last_gen = 0;
    for start_number in 0..5 {
        let seed: &[&str] = if start_number == 0 { &[A] } else { &[] };
        let mut r = start_in(dir, &opts, seed).await;
        // Dispatched every time: never set aside.
        let job = r.job().await;
        assert_eq!(job.did, A);
        assert!(job.generation > last_gen);
        last_gen = job.generation;
        let row = r.stored(A).unwrap();
        assert_eq!(row.state, RepoState::Backfilling);
        assert_eq!(
            row.crash_attempts, 0,
            "start {start_number}: the repo was not being parsed when the process died"
        );
        assert_eq!(row.error, None);
        // The worker is "fetching": no marker. The process dies.
        let (next_dir, stats) = r.stop(false).await;
        assert_eq!(stats.suspected_crashes, 0);
        dir = next_dir;
    }
}

/// A marker left behind by a process that then shut down cleanly (its
/// verification thread was still running at exit) is not a crash: it is
/// emptied without being counted.
#[tokio::test]
async fn a_marker_left_by_a_clean_shutdown_counts_nothing_and_is_removed() {
    let opts = Opts::default();
    let mut r = start(&opts, &[A]).await;
    let job = r.job().await;
    enter_risky_section(&r, &job);
    let (dir, _) = r.stop(true).await;

    let mut r = start_in(dir, &opts, &[]).await;
    let job = r.job().await;
    assert_eq!(job.did, A);
    assert_eq!(r.stored(A).unwrap().crash_attempts, 0);
    assert!(r.store.risk_entries().unwrap().is_empty());
    // And the removal is on disk: a crash now does not bring it back.
    let (_copy, crashed) = r.crashed();
    assert!(crashed.risk_entries().unwrap().is_empty());
    drop(crashed);
    r.finish().await;
}

/// The count and the removal of the markers are one commit. A crash
/// right after recovery finds the attempt counted once and no marker;
/// the next unclean start does not count it a second time.
#[tokio::test]
async fn a_crashed_attempt_is_counted_once_even_if_the_next_start_crashes_too() {
    let opts = Opts::default();
    let mut r = start(&opts, &[A]).await;
    let job = r.job().await;
    enter_risky_section(&r, &job);
    let (dir, _) = r.stop(false).await;

    // Start, recover (count = 1), and die at once, before any worker
    // has marked anything.
    let mut r = start_in(dir, &opts, &[]).await;
    let _job = r.job().await;
    let (_copy, crashed) = r.crashed();
    assert!(crashed.risk_entries().unwrap().is_empty());
    assert_eq!(row_in(&crashed, A).unwrap().crash_attempts, 1);
    drop(crashed);
    let (dir, _) = r.stop(false).await;

    let mut r = start_in(dir, &opts, &[]).await;
    let _job = r.job().await;
    assert_eq!(
        r.stored(A).unwrap().crash_attempts,
        1,
        "the second unclean exit had no marker for A"
    );
    r.finish().await;
}

/// Routine restarts never count against a repo.
#[tokio::test]
async fn graceful_restarts_during_a_backfill_leave_crash_attempts_at_zero() {
    let opts = Opts::default();
    let mut dir = Arc::new(tempfile::tempdir().unwrap());
    let mut last_gen = 0;
    for start_number in 0..4 {
        let seed: &[&str] = if start_number == 0 { &[A] } else { &[] };
        let mut r = start_in(dir, &opts, seed).await;
        let job = r.job().await;
        assert_eq!(job.did, A);
        assert!(job.generation > last_gen);
        last_gen = job.generation;
        let row = r.stored(A).unwrap();
        assert_eq!(row.state, RepoState::Backfilling);
        assert_eq!(
            row.crash_attempts, 0,
            "start {start_number}: a clean shutdown is not a crash"
        );
        dir = r.stop(true).await.0;
    }
}

// ─── #sync ─────────────────────────────────────────────────────────

/// Drive `did` through one backfill at `rev` so it is active.
async fn activate(r: &mut Rig, did: &str, rev: &str) -> u64 {
    let job = r.job().await;
    assert_eq!(job.did, did);
    r.done(did, job.generation, rev).await;
    assert_eq!(r.next().await, Out::Barrier);
    r.wait_state(did, RepoState::Active).await;
    job.generation
}

/// A sync newer than `last_rev` means the commit stream skipped
/// something, so the repo is reset; and a buffered sync newer than the
/// snapshot keeps the repo from activating on a stale snapshot. The
/// retry runs under a new generation.
///
/// One job slot: a second repo takes it at the moment the stale
/// snapshot is refused, so the `error` row stays as it is until the
/// test has read it, however long that takes.
#[tokio::test]
async fn a_sync_resets_an_active_repo_and_a_newer_buffered_sync_blocks_activation() {
    const BACKOFF_MS: i64 = 200;
    let mut r = start(
        &Opts {
            retry_initial: Duration::from_millis(BACKOFF_MS as u64),
            concurrency: 1,
            ..Opts::default()
        },
        &[A],
    )
    .await;
    let first = activate(&mut r, A, "3kccc").await;

    // At or below last_rev: nothing changes; it is an ordinary event.
    r.send(sync(A, "3kccc"), 1).await;
    assert_eq!(r.next().await, Out::Publish(1));
    r.send(commit(A, "3kddd"), 2).await;
    assert_eq!(r.next().await, Out::Publish(2));
    r.send(sync(A, "3kddd"), 3).await;
    assert_eq!(r.next().await, Out::Publish(3));
    assert_eq!(r.stored(A).unwrap().state, RepoState::Active);

    // Newer: reset, and the sync is held with the rest.
    r.send(sync(A, "3kfff"), 4).await;
    assert_eq!(r.next().await, Out::Skip(4));
    let row = r.stored(A).unwrap();
    assert_eq!(row.state, RepoState::Pending);
    assert_eq!(
        row.last_rev.as_deref(),
        Some("3kddd"),
        "the reset saved last_rev"
    );
    assert_eq!(r.buffered(), 1);
    let second = r.job().await;
    assert!(second.generation > first);

    // The PDS served a snapshot from before the sync. B, added first,
    // waits for the slot and gets it in the step that refuses the
    // snapshot. The gate read its clock once between the two readings
    // here, so `next_attempt_at` lies between them, each moved by the
    // backoff.
    r.add(&[B]).await;
    let before = now_ms();
    r.done(A, second.generation, "3keee").await;
    let blocking = r.job().await;
    let after = now_ms();
    assert_eq!(blocking.did, B, "the freed slot goes to the waiting repo");
    let row = r.stored(A).unwrap();
    assert_eq!(row.state, RepoState::Error);
    assert_eq!(row.error.as_deref(), Some(REASON_SNAPSHOT_BEHIND_SYNC));
    assert_eq!(row.attempts, 1);
    let next_attempt_at = row.next_attempt_at.unwrap();
    assert!(
        (before + BACKOFF_MS..=after + BACKOFF_MS).contains(&next_attempt_at),
        "the normal backoff of {BACKOFF_MS} ms, got {} to {} ms",
        next_attempt_at - after,
        next_attempt_at - before
    );
    assert_eq!(r.buffered(), 0, "the buffer is cleared");
    r.quiet(20).await; // nothing was flushed

    // Events keep being held while the repo waits for its retry.
    r.send(commit(A, "3kggg"), 5).await;
    assert_eq!(r.next().await, Out::Skip(5));

    // With the slot free again, the retry comes once the backoff has
    // passed. It is a new generation, and this time the snapshot is
    // current.
    r.done(B, blocking.generation, "3kbbb").await;
    assert_eq!(r.next().await, Out::Barrier);
    let third = r.job().await;
    assert_eq!(third.did, A);
    assert!(third.generation > second.generation);
    assert!(
        now_ms() >= next_attempt_at,
        "the retry waited for next_attempt_at"
    );
    r.done(A, third.generation, "3kfff").await;
    assert_eq!(r.next().await, Out::Flushed("commit:3kggg".into()));
    assert_eq!(r.next().await, Out::Barrier);
    let row = r.wait_state(A, RepoState::Active).await;
    assert_eq!(row.rev.as_deref(), Some("3kfff"));
    assert_eq!((row.attempts, row.error), (0, None));
    let stats = r.finish().await;
    assert_eq!(stats.resets_sync, 1);
    assert_eq!(stats.snapshots_behind_sync, 1);
    assert_eq!(stats.activations, 3, "A twice, and B");
}

/// A buffered sync reaches the stream only with `publish_sync`.
#[tokio::test]
async fn buffered_syncs_are_flushed_only_with_publish_sync() {
    // With a snapshot: a held sync that does not block activation (it
    // is not newer than the snapshot) is flushed in its place, or
    // dropped.
    for publish_sync in [true, false] {
        let mut r = start(
            &Opts {
                publish_sync,
                ..Opts::default()
            },
            &[A],
        )
        .await;
        let job = r.job().await;
        r.send(sync(A, "3kaaa"), 1).await;
        r.send(commit(A, "3kccc"), 2).await;
        assert_eq!(r.next().await, Out::Skip(1));
        assert_eq!(r.next().await, Out::Skip(2));
        r.done(A, job.generation, "3kaaa").await;
        if publish_sync {
            assert_eq!(r.next().await, Out::Flushed("sync:3kaaa".into()));
        }
        assert_eq!(r.next().await, Out::Flushed("commit:3kccc".into()));
        assert_eq!(r.next().await, Out::Barrier);
        r.wait_state(A, RepoState::Active).await;
        let stats = r.finish().await;
        assert_eq!(stats.flush_dropped, u64::from(!publish_sync));
    }

    // Without a snapshot (backfill off) a buffered sync is flushed
    // with publish_sync and dropped without.
    for (publish_sync, expected) in [
        (true, vec![Out::Flushed("sync:3kaaa".into()), Out::Barrier]),
        (false, vec![Out::Barrier]),
    ] {
        let mut r = start(&Opts::default(), &[A]).await;
        let _job = r.job().await;
        r.send(sync(A, "3kaaa"), 1).await;
        assert_eq!(r.next().await, Out::Skip(1));
        let (dir, _) = r.stop(true).await;
        let mut r = start_in(
            dir,
            &Opts {
                backfill: false,
                wiring: false,
                publish_sync,
                ..Opts::default()
            },
            &[],
        )
        .await;
        let mut seen = Vec::new();
        for _ in 0..expected.len() {
            seen.push(r.next().await);
        }
        assert_eq!(seen, expected);
        r.wait_state(A, RepoState::Active).await;
        r.finish().await;
    }
}

// ─── Failures, backoff, desynced ───────────────────────────────────

/// Fail the outstanding job of `did` while `blocker`, added just
/// before, waits for the only job slot. The gate records the failure
/// and hands the slot to `blocker` in one step, so the `error` row of
/// `did` cannot be dispatched, and stays as it is, until the test
/// reports on the blocker's job (the returned generation).
///
/// Returns the stored row, checked against `backoff_ms`: the gate read
/// its clock once between the two readings taken here, so
/// `next_attempt_at` lies between them, each moved by the backoff.
async fn fail_behind_a_blocker(
    r: &mut Rig,
    did: &str,
    generation: u64,
    blocker: &str,
    backoff_ms: i64,
) -> (RepoRow, u64) {
    r.add(&[blocker]).await;
    let before = now_ms();
    r.failed(did, generation, FailureKind::Error, "http_500")
        .await;
    let blocking = r.job().await;
    let after = now_ms();
    assert_eq!(blocking.did, blocker, "the freed slot goes to the blocker");

    let row = r.stored(did).unwrap();
    assert_eq!(row.state, RepoState::Error);
    assert_eq!(row.error.as_deref(), Some("http_500"));
    let next_attempt_at = row.next_attempt_at.unwrap();
    assert!(
        (before + backoff_ms..=after + backoff_ms).contains(&next_attempt_at),
        "a backoff of {backoff_ms} ms, got {} to {} ms",
        next_attempt_at - after,
        next_attempt_at - before
    );
    (row, blocking.generation)
}

/// Each failure doubles the wait, the retry is not dispatched before
/// `next_attempt_at`, and it runs under a new generation.
///
/// One job slot, so that a second repo can hold it while the failed
/// repo's row is read: with the slot free, that row is replaced by the
/// retry as soon as the backoff has passed, however long the test took
/// to look.
#[tokio::test]
async fn a_failed_backfill_is_retried_with_a_doubling_backoff_under_new_generations() {
    const BACKOFF_MS: i64 = 200;
    let mut r = start(
        &Opts {
            retry_initial: Duration::from_millis(BACKOFF_MS as u64),
            concurrency: 1,
            ..Opts::default()
        },
        &[A],
    )
    .await;
    let first = r.job().await;
    r.send(commit(A, "3kaaa"), 1).await;
    assert_eq!(r.next().await, Out::Skip(1));

    let (row, blocking) = fail_behind_a_blocker(&mut r, A, first.generation, B, BACKOFF_MS).await;
    assert_eq!(row.attempts, 1);
    assert_eq!(r.buffered(), 1, "an error keeps the buffer");

    // The slot is free again, well inside the backoff: from here on
    // only `next_attempt_at` holds the retry back.
    r.done(B, blocking, "3kbbb").await;
    assert_eq!(r.next().await, Out::Barrier);
    let second = r.job().await;
    assert_eq!(second.did, A);
    assert!(second.generation > first.generation);
    assert!(
        now_ms() >= row.next_attempt_at.unwrap(),
        "the retry waited for next_attempt_at"
    );

    let (row, blocking) =
        fail_behind_a_blocker(&mut r, A, second.generation, C, 2 * BACKOFF_MS).await;
    assert_eq!(row.attempts, 2);

    r.done(C, blocking, "3kccc").await;
    assert_eq!(r.next().await, Out::Barrier);
    let third = r.job().await;
    assert_eq!(third.did, A);
    assert!(third.generation > second.generation);
    assert!(
        now_ms() >= row.next_attempt_at.unwrap(),
        "the second retry waited for next_attempt_at"
    );

    r.done(A, third.generation, "3kaaa").await;
    assert_eq!(r.next().await, Out::Barrier);
    let row = r.wait_state(A, RepoState::Active).await;
    assert_eq!(
        (row.attempts, row.error, row.next_attempt_at),
        (0, None, None)
    );
    let stats = r.finish().await;
    assert_eq!(stats.backfill_failures, 2);
    assert_eq!(stats.jobs_dispatched, 5);
}

/// A desynced repo holds nothing and skips everything, until a
/// commit (or a sync, or an account event with `active: true`) wakes
/// it; the waking event is then held for the new backfill.
#[tokio::test]
async fn a_desynced_repo_skips_events_and_wakes_on_a_commit() {
    let mut r = start(&Opts::default(), &[A, B, C]).await;
    let mut gens = std::collections::HashMap::new();
    for _ in 0..3 {
        let job = r.job().await;
        gens.insert(job.did.clone(), job.generation);
    }
    r.send(commit(A, "3kaaa"), 1).await;
    assert_eq!(r.next().await, Out::Skip(1));
    assert_eq!(r.buffered(), 1);

    let before = now_ms();
    for did in [A, B, C] {
        r.failed(did, gens[did], FailureKind::Desynced, "repo_takendown")
            .await;
    }
    let row = r.wait_state(A, RepoState::Desynced).await;
    r.wait_state(C, RepoState::Desynced).await;
    assert_eq!(row.error.as_deref(), Some("repo_takendown"));
    let wait = row.next_attempt_at.unwrap() - before;
    assert!(
        (86_390_000..=86_410_000).contains(&wait),
        "the daily retry, got {wait} ms"
    );
    assert_eq!(r.buffered(), 0, "going desynced clears the buffer");

    // These do not wake it, and are not held.
    r.send(identity(A), 2).await;
    r.send(account(A, false), 3).await;
    assert_eq!(r.next().await, Out::Skip(2));
    assert_eq!(r.next().await, Out::Skip(3));
    assert_eq!(r.buffered(), 0);
    assert_eq!(r.stored(A).unwrap().state, RepoState::Desynced);
    r.no_job(100).await;

    // A commit wakes A, a sync wakes B, account-active wakes C.
    r.send(commit(A, "3kbbb"), 4).await;
    r.send(sync(B, "3kbbb"), 5).await;
    r.send(account(C, true), 6).await;
    for seq in 4..=6 {
        assert_eq!(r.next().await, Out::Skip(seq));
    }
    assert_eq!(r.buffered(), 3, "each waking event is held");
    let mut woken = Vec::new();
    for _ in 0..3 {
        let job = r.job().await;
        assert!(job.generation > gens[&job.did]);
        woken.push(job.did);
    }
    woken.sort();
    assert_eq!(woken, vec![A, B, C]);
    let stats = r.finish().await;
    assert_eq!(stats.desynced_skipped, 2);
    assert_eq!(stats.resets_desynced_wake, 3);
}

/// The desynced retry timer: a repo whose retry time has passed is
/// dispatched again; one whose time is still ahead is not.
#[tokio::test]
async fn a_desynced_repo_is_retried_when_its_timer_fires() {
    let dir = Arc::new(tempfile::tempdir().unwrap());
    let store = Arc::new(Store::open(dir.path()).unwrap());
    let desynced = |next_attempt_at: i64| RepoRow {
        state: RepoState::Desynced,
        generation: 3,
        added_at: 1_700_000_000_000,
        rev: None,
        last_rev: None,
        error: Some("repo_deactivated".into()),
        attempts: 1,
        crash_attempts: 0,
        next_attempt_at: Some(next_attempt_at),
        max_car_bytes: None,
    };
    store
        .repos_commit(
            &[
                (A.into(), desynced(now_ms() - 1_000).encode().unwrap()),
                (B.into(), desynced(now_ms() + 3_600_000).encode().unwrap()),
            ],
            &[],
        )
        .unwrap();
    let mut r = start_on(dir, store, &Opts::default(), &[]).await;
    let job = r.job().await;
    assert_eq!(job.did, A);
    assert_eq!(r.stored(A).unwrap().state, RepoState::Backfilling);
    r.no_job(100).await;
    assert_eq!(r.stored(B).unwrap().state, RepoState::Desynced);
    let stats = r.finish().await;
    assert_eq!(stats.resets_desynced_wake, 1);
}

/// In tracked `drop` mode an event that cannot be verified
/// resets the repo; the new backfill fetches it later than the event.
#[tokio::test]
async fn an_unverifiable_event_resets_the_repo() {
    let mut r = start(&Opts::default(), &[A]).await;
    let first = activate(&mut r, A, "3kaaa").await;
    r.input
        .send(PublishOp::Unverifiable(commit(A, "3kbbb"), 7))
        .await
        .unwrap();
    assert_eq!(r.next().await, Out::Skip(7));
    assert_eq!(r.stored(A).unwrap().state, RepoState::Pending);
    assert_eq!(r.buffered(), 0, "the unverifiable event itself is not held");
    let job = r.job().await;
    assert!(job.generation > first);
    let stats = r.finish().await;
    assert_eq!(stats.resets_unverifiable, 1);
    assert_eq!(stats.unverifiable_dropped, 0);
}

// ─── Repos that are too large ──────────────────────────────────────

const TOO_LARGE: &str = "car_too_large";

/// A repo over `repos.max_car_bytes` would fail the same way on every
/// retry. It stays in `error` with no retry time and the limit it
/// failed under, its buffer goes in the same commit, and from then on
/// its live events are skipped: however many arrive, nothing is held
/// back, nothing overflows and nothing fetches it again. An
/// unverifiable event does not reset it either. A resync does.
#[tokio::test]
async fn a_repo_that_is_too_large_is_parked_and_its_live_events_are_skipped() {
    const BACKOFF_MS: u64 = 40;
    let mut r = start(
        &Opts {
            // An ordinary error would be retried after 40 ms.
            retry_initial: Duration::from_millis(BACKOFF_MS),
            max_buffer: 3,
            max_car_bytes: 4096,
            ..Opts::default()
        },
        &[A],
    )
    .await;
    let gauges = r.gate.gauges.clone();
    let first = r.job().await;
    r.send(commit(A, "3kaaa"), 1).await;
    assert_eq!(r.next().await, Out::Skip(1));
    assert_eq!(r.buffered(), 1);

    r.failed(A, first.generation, FailureKind::Error, TOO_LARGE)
        .await;
    let row = r.wait_state(A, RepoState::Error).await;
    assert_eq!(row.error.as_deref(), Some(TOO_LARGE));
    assert_eq!(row.next_attempt_at, None, "no retry on a timer");
    assert_eq!(row.max_car_bytes, Some(4096), "the limit it failed under");
    assert_eq!(row.attempts, 1);
    assert!(row.is_parked());
    // Row and buffer changed in one durable commit.
    let (_crash_dir, crashed) = r.crashed();
    assert_eq!(row_in(&crashed, A).unwrap(), row);
    assert_eq!(crashed.gate_len().unwrap(), 0, "the buffer went with it");
    assert_eq!(r.buffered(), 0);

    // Many times the backoff of an ordinary error: no new job.
    r.no_job(10 * BACKOFF_MS).await;
    assert_eq!(r.stored(A).unwrap(), row);

    // Far more live events than the buffer limit. Each is a skip (the
    // cursor moves on), none is held, and the repo is left alone.
    for seq in 2..=13u64 {
        let event = match seq % 3 {
            0 => identity(A),
            1 => sync(A, &format!("3kb{seq:02}")),
            _ => commit(A, &format!("3kb{seq:02}")),
        };
        r.send(event, seq).await;
        assert_eq!(r.next().await, Out::Skip(seq));
        assert_eq!(r.buffered(), 0, "nothing is held for a parked repo");
    }
    // In tracked `drop` mode this resets any other repo.
    r.input
        .send(PublishOp::Unverifiable(commit(A, "3kccc"), 14))
        .await
        .unwrap();
    assert_eq!(r.next().await, Out::Skip(14));
    r.no_job(5 * BACKOFF_MS).await;
    assert_eq!(r.stored(A).unwrap(), row, "nothing touched the row");

    let snapshot = wait_gauges(&gauges, "the skips for the parked repo", |s| {
        s.stats.parked_skipped == 13
    })
    .await;
    assert_eq!(snapshot.repos_by_state.get("error"), Some(&1));
    assert_eq!(
        snapshot
            .repos_by_error_reason
            .iter()
            .map(|(reason, count)| (reason.as_str(), *count))
            .collect::<Vec<_>>(),
        [(TOO_LARGE, 1)]
    );
    assert_eq!(snapshot.buffered_events, 0);

    // A resync is the operator saying "try again".
    assert_eq!(r.resync(&[A]).await.reset, 1);
    let second = r.job().await;
    assert_eq!(second.did, A);
    assert!(second.generation > first.generation);
    let row = r.stored(A).unwrap();
    assert_eq!(row.state, RepoState::Backfilling);
    assert_eq!((row.error, row.max_car_bytes), (None, None));
    // Its events are held back again while it is fetched.
    r.send(commit(A, "3kddd"), 15).await;
    assert_eq!(r.next().await, Out::Skip(15));
    assert_eq!(r.buffered(), 1);
    r.done(A, second.generation, "3kccc").await;
    assert_eq!(r.next().await, Out::Flushed("commit:3kddd".into()));
    assert_eq!(r.next().await, Out::Barrier);
    r.wait_state(A, RepoState::Active).await;

    let stats = r.finish().await;
    assert_eq!(stats.repos_parked, 1);
    assert_eq!(stats.parked_skipped, 13);
    assert_eq!(stats.jobs_dispatched, 2, "the first attempt and the resync");
    assert_eq!(
        (
            stats.buffer_overflows,
            stats.resets_overflow,
            stats.resets_sync,
            stats.resets_unverifiable
        ),
        (0, 0, 0, 0)
    );
}

/// A parked repo survives restarts as it is. Only a start whose
/// `repos.max_car_bytes` is larger than the limit on its row puts it
/// back in the queue; the same limit, or a smaller one, does not.
#[tokio::test]
async fn a_restart_fetches_a_parked_repo_again_only_with_a_larger_limit() {
    let opts = |max_car_bytes: u64| Opts {
        max_car_bytes,
        ..Opts::default()
    };
    let dir = Arc::new(tempfile::tempdir().unwrap());
    let mut r = start_in(dir, &opts(4096), &[A]).await;
    let first = r.job().await;
    r.failed(A, first.generation, FailureKind::Error, TOO_LARGE)
        .await;
    let parked = r.wait_state(A, RepoState::Error).await;
    assert_eq!(parked.max_car_bytes, Some(4096));
    let (mut dir, _) = r.stop(true).await;

    // The same limit, then a smaller one: nothing is dispatched, the
    // row is untouched, and live events are still skipped.
    for limit in [4096, 1024] {
        let mut r = start_in(dir, &opts(limit), &[]).await;
        r.no_job(150).await;
        assert_eq!(r.stored(A).unwrap(), parked, "limit {limit}");
        r.send(commit(A, "3kaaa"), 1).await;
        assert_eq!(r.next().await, Out::Skip(1));
        assert_eq!(r.buffered(), 0);
        let (next_dir, stats) = r.stop(true).await;
        assert_eq!((stats.parked_requeued, stats.jobs_dispatched), (0, 0));
        assert_eq!(stats.parked_skipped, 1);
        dir = next_dir;
    }

    // One byte more than the recorded limit.
    let mut r = start_in(dir, &opts(4097), &[]).await;
    let second = r.job().await;
    assert_eq!(second.did, A);
    assert!(second.generation > first.generation);
    let row = r.stored(A).unwrap();
    assert_eq!(row.state, RepoState::Backfilling);
    assert_eq!((row.error.clone(), row.max_car_bytes), (None, None));
    assert_eq!(
        row.attempts, parked.attempts,
        "the count of failures is kept"
    );
    // Still too large: parked again, now under the new limit.
    r.failed(A, second.generation, FailureKind::Error, TOO_LARGE)
        .await;
    let row = r.wait_state(A, RepoState::Error).await;
    assert_eq!(row.max_car_bytes, Some(4097));
    assert_eq!(row.next_attempt_at, None);
    assert_eq!(row.attempts, 2);
    let (dir, stats) = r.stop(true).await;
    assert_eq!(stats.parked_requeued, 1);

    let mut r = start_in(dir, &opts(4097), &[]).await;
    r.no_job(150).await;
    let stats = r.finish().await;
    assert_eq!(stats.parked_requeued, 0);
}

/// A store written by 0.3.0 or 0.3.1: the row of a repo that was too
/// large has no recorded limit and a retry time, and events were held
/// back for it. Whether the limit changed since cannot be known, so the
/// first start tries it once, at once, with its held-back events kept.
/// If it is still too large it is parked with the limit recorded, and
/// later starts leave it alone.
#[tokio::test]
async fn a_too_large_repo_from_an_older_version_gets_one_attempt_and_is_then_parked() {
    // An older version's store, made by running the gate up to a held-back
    // event and then putting the row there as that version wrote it.
    let dir = Arc::new(tempfile::tempdir().unwrap());
    let mut r = start_in(dir, &Opts::default(), &[A]).await;
    let first = r.job().await;
    r.send(commit(A, "3kaaa"), 1).await;
    assert_eq!(r.next().await, Out::Skip(1));
    let (dir, _) = r.stop(true).await;
    let store = Arc::new(Store::open(dir.path()).unwrap());
    let retry_at = now_ms() + 3_600_000;
    let old_row = format!(
        r#"{{"state":"error","gen":{},"added_at":1700000000000,"rev":null,"last_rev":null,"error":"car_too_large","attempts":6,"crash_attempts":0,"next_attempt_at":{retry_at}}}"#,
        first.generation
    );
    store
        .repos_commit(&[(A.into(), old_row.into_bytes())], &[])
        .unwrap();
    assert_eq!(store.gate_len().unwrap(), 1);

    let mut r = start_on(dir, store, &Opts::default(), &[]).await;
    let second = r.job().await;
    assert_eq!(second.did, A, "tried at once, an hour before its old timer");
    assert!(second.generation > first.generation);
    assert_eq!(r.buffered(), 1, "what was held back for it is kept");
    // A replay of the held-back event is recognised.
    r.send(commit(A, "3kaaa"), 1).await;
    assert_eq!(r.next().await, Out::Skip(1));
    assert_eq!(r.buffered(), 1);

    r.failed(A, second.generation, FailureKind::Error, TOO_LARGE)
        .await;
    let row = r.wait_state(A, RepoState::Error).await;
    assert_eq!(row.max_car_bytes, Some(Opts::default().max_car_bytes));
    assert_eq!(row.next_attempt_at, None);
    assert_eq!(row.attempts, 7);
    assert_eq!(r.buffered(), 0);
    let (dir, stats) = r.stop(true).await;
    assert_eq!(stats.parked_requeued, 1);

    let mut r = start_in(dir, &Opts::default(), &[]).await;
    r.no_job(150).await;
    assert_eq!(r.stored(A).unwrap(), row);
    let stats = r.finish().await;
    assert_eq!((stats.parked_requeued, stats.jobs_dispatched), (0, 0));
}

// ─── Dispatch ──────────────────────────────────────────────────────

/// A bulk add against workers that never finish. Outstanding jobs
/// stay at the cap, the gate keeps answering, and live traffic keeps
/// flowing.
#[tokio::test(flavor = "multi_thread")]
async fn a_bulk_add_of_10000_repos_never_blocks_live_traffic_and_jobs_stay_at_the_cap() {
    let mut r = start(&Opts::default(), &[A]).await;
    let _first = activate(&mut r, A, "3kaaa").await;

    let dids: Vec<String> = (0..10_000).map(|n| format!("did:plc:bulk{n:05}")).collect();
    let refs: Vec<&str> = dids.iter().map(String::as_str).collect();
    assert_eq!(r.add(&refs).await.added, 10_000);

    let mut dispatched = Vec::new();
    for _ in 0..4 {
        dispatched.push(r.job().await);
    }
    r.no_job(200).await;
    let mut names: Vec<&str> = dispatched.iter().map(|j| j.did.as_str()).collect();
    names.sort();
    assert_eq!(
        names,
        &refs[0..4],
        "added together, so dispatched in DID order"
    );

    // Live traffic: an active repo, a pending one, an untracked one.
    let started = std::time::Instant::now();
    for i in 0..300u64 {
        let seq = 100 + i * 3;
        r.send(commit(A, &format!("3kb{i:04}")), seq).await;
        r.send(commit(&dids[5_000], &format!("3kb{i:04}")), seq + 1)
            .await;
        r.send(commit(B, "3kaaa"), seq + 2).await;
        assert_eq!(r.next().await, Out::Publish(seq));
        assert_eq!(r.next().await, Out::Skip(seq + 1));
        assert_eq!(r.next().await, Out::Skip(seq + 2));
    }
    assert!(
        started.elapsed() < Duration::from_secs(20),
        "900 events took {:?}",
        started.elapsed()
    );
    assert_eq!(r.buffered(), 300);

    // A slot frees: exactly one more job goes out.
    let freed = &dispatched[0];
    r.failed(&freed.did, freed.generation, FailureKind::Error, "http_500")
        .await;
    let fifth = r.job().await;
    assert_eq!(fifth.did, refs[4]);
    r.no_job(150).await;

    let backfilling = {
        let store = r.store.clone();
        let counts = crate::repos::count_by_state(&store).unwrap();
        counts[&RepoState::Backfilling]
    };
    assert_eq!(backfilling, 4, "outstanding jobs stay at the cap");
    let stats = r.finish().await;
    assert_eq!(stats.jobs_dispatched, 6);
}

// ─── Shutdown ──────────────────────────────────────────────────────

/// If the publisher is forced out before it confirms the
/// flush, the activation is abandoned and nothing is deleted.
#[tokio::test]
async fn a_barrier_error_aborts_activation_and_keeps_the_buffer() {
    let mut r = start(&Opts::default(), &[A]).await;
    let job = r.job().await;
    r.send(commit(A, "3kbbb"), 1).await;
    assert_eq!(r.next().await, Out::Skip(1));
    r.done(A, job.generation, "3kaaa").await;
    assert!(matches!(r.raw().await, PublishOp::Flushed(_)));
    let PublishOp::Barrier(confirm) = r.raw().await else {
        panic!("a barrier follows the flushed events");
    };
    drop(confirm);

    // The gate goes on with the pipeline.
    r.send(commit(A, "3kccc"), 2).await;
    assert_eq!(r.next().await, Out::Skip(2));
    let row = r.stored(A).unwrap();
    assert_eq!(row.state, RepoState::Backfilling);
    assert_eq!(row.generation, job.generation);
    assert_eq!(r.buffered(), 2);
    let stats = r.finish().await;
    assert_eq!(stats.activations_aborted, 1);
    assert_eq!(stats.activations, 0);
}

/// After the shutdown signal the gate dispatches nothing and
/// ignores `BackfillDone`; the repo is backfilled again after restart.
#[tokio::test]
async fn after_the_shutdown_signal_done_is_ignored_and_nothing_is_dispatched() {
    let mut r = start(
        &Opts {
            concurrency: 1,
            ..Opts::default()
        },
        &[A],
    )
    .await;
    let job = r.job().await;
    r.add(&[B]).await;
    r.send(commit(A, "3kbbb"), 1).await;
    assert_eq!(r.next().await, Out::Skip(1));

    r.shutdown_tx.send(true).unwrap();
    r.done(A, job.generation, "3kaaa").await;
    r.quiet(150).await; // no flush
    r.no_job(50).await; // B is not dispatched into the freed slot
    assert_eq!(r.stored(A).unwrap().state, RepoState::Backfilling);
    assert_eq!(r.stored(B).unwrap().state, RepoState::Pending);
    assert_eq!(r.buffered(), 1);

    // The pipeline still drains through the gate.
    r.send(commit(A, "3kccc"), 2).await;
    assert_eq!(r.next().await, Out::Skip(2));
    let (dir, stats) = r.stop(true).await;
    assert_eq!(stats.activations, 0);
    assert_eq!(stats.jobs_dispatched, 1);

    let mut r = start_in(dir, &Opts::default(), &[]).await;
    let mut restarted: Vec<(String, u64)> = Vec::new();
    for _ in 0..2 {
        let job = r.job().await;
        restarted.push((job.did, job.generation));
    }
    restarted.sort();
    assert_eq!(restarted[0].0, A);
    assert!(restarted[0].1 > job.generation);
    assert_eq!(r.buffered(), 2);
    assert_eq!(r.stored(A).unwrap().crash_attempts, 0);
    r.finish().await;
}

/// A gate that waits for the publisher's barrier must not outlive the
/// shutdown signal: the publisher may be unable to write, and it is
/// only forced out after the gate has exited. The wait is real (the
/// gate does nothing else while it lasts), the signal ends it at once,
/// the activation is abandoned with the repo still `backfilling` and
/// its buffer intact, and the next start backfills it again.
#[tokio::test]
async fn shutdown_ends_the_wait_for_a_barrier_and_abandons_the_activation() {
    let mut r = start(&Opts::default(), &[A]).await;
    let job = r.job().await;
    r.send(commit(A, "3kbbb"), 1).await;
    assert_eq!(r.next().await, Out::Skip(1));
    r.store.flush(None).unwrap();
    r.done(A, job.generation, "3kaaa").await;
    assert!(matches!(r.raw().await, PublishOp::Flushed(_)));
    // The publisher holds the barrier and never answers it (it is
    // stuck retrying a write). It is not dropped either.
    let PublishOp::Barrier(held) = r.raw().await else {
        panic!("a barrier follows the flushed events");
    };

    // The stage before the gate has drained and closed its channel.
    // Without the signal the gate still waits for the barrier.
    let Rig {
        store,
        input,
        gate,
        shutdown_tx,
        dir,
        output,
        ..
    } = r;
    drop(input);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        !gate.task.is_finished(),
        "the gate waits for the barrier as long as nothing tells it otherwise"
    );

    let signalled = std::time::Instant::now();
    shutdown_tx.send(true).unwrap();
    let stats = timeout(Duration::from_millis(1000), gate.join())
        .await
        .expect("the gate must exit promptly once shutdown is signalled");
    assert!(
        signalled.elapsed() < Duration::from_millis(500),
        "exit took {:?}",
        signalled.elapsed()
    );
    assert_eq!(stats.activations_aborted, 1);
    assert_eq!(stats.activations, 0);
    // The barrier was neither answered nor dropped up to here: the gate
    // gave up because of the signal.
    drop(held);

    // Nothing was committed: the repo is still mid-backfill with its
    // held-back event.
    let row = row_in(&store, A).unwrap();
    assert_eq!(row.state, RepoState::Backfilling);
    assert_eq!(row.generation, job.generation);
    assert_eq!(store.gate_len().unwrap(), 1);
    drop(output);

    // A clean shutdown follows; the next start runs a new generation
    // over the same buffer.
    store.mark_clean_shutdown().unwrap();
    let deadline = std::time::Instant::now() + WAIT;
    while Arc::strong_count(&store) > 1 {
        assert!(std::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    drop(store);
    let mut r = start_in(dir, &Opts::default(), &[]).await;
    let again = r.job().await;
    assert_eq!(again.did, A);
    assert!(again.generation > job.generation);
    assert_eq!(r.buffered(), 1);
    assert_eq!(r.stored(A).unwrap().crash_attempts, 0);
    r.done(A, again.generation, "3kaaa").await;
    assert_eq!(r.next().await, Out::Flushed("commit:3kbbb".into()));
    assert_eq!(r.next().await, Out::Barrier);
    r.wait_state(A, RepoState::Active).await;
    r.finish().await;
}

/// The same for a send into a full channel: the publisher is not
/// taking anything, the gate is blocked handing it the next item, and
/// the shutdown signal makes it stop instead of waiting. What it had
/// not forwarded was never covered by a cursor, so the relay replays
/// it; an event that was already in the buffer is recognised then and
/// not buffered twice.
#[tokio::test]
async fn shutdown_ends_a_send_into_a_full_channel_and_the_replay_loses_nothing() {
    let opts = Opts {
        output_capacity: 1,
        ..Opts::default()
    };
    let r = start(&opts, &[A]).await;
    let Rig {
        store,
        input,
        gate,
        shutdown_tx,
        dir,
        mut output,
        mut jobs,
        ..
    } = r;
    let _job = timeout(WAIT, jobs.as_mut().unwrap().recv())
        .await
        .unwrap()
        .unwrap();
    // Three events for the gated repo. Nobody reads the output: the
    // first skip fills the channel, the gate blocks sending the second.
    for (seq, rev) in [(1, "3kaaa"), (2, "3kbbb"), (3, "3kccc")] {
        input
            .send(PublishOp::Publish(commit(A, rev), seq))
            .await
            .unwrap();
    }
    let deadline = std::time::Instant::now() + WAIT;
    while store.gate_len().unwrap() < 2 {
        assert!(std::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(!gate.task.is_finished(), "the gate is blocked, not gone");
    assert_eq!(
        store.gate_len().unwrap(),
        2,
        "the third event is not taken while the second cannot be forwarded"
    );

    let signalled = std::time::Instant::now();
    shutdown_tx.send(true).unwrap();
    let stats = timeout(Duration::from_millis(1000), gate.join())
        .await
        .expect("the gate must stop once shutdown is signalled");
    assert!(signalled.elapsed() < Duration::from_millis(500));
    assert_eq!(stats.buffered, 2);

    // Downstream got the first skip and nothing else: the cursor can
    // have moved to 1 at most.
    assert!(matches!(
        output.recv().await,
        Some(PublishOp::Skip { seq: 1, .. })
    ));
    assert!(output.recv().await.is_none(), "the gate is gone");
    drop(input);

    // Restart: the relay replays from seq 2. The event the gate had
    // already buffered is a duplicate; the one it never took is new.
    store.mark_clean_shutdown().unwrap();
    let deadline = std::time::Instant::now() + WAIT;
    while Arc::strong_count(&store) > 1 {
        assert!(std::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    drop(store);
    let mut r = start_in(dir, &Opts::default(), &[]).await;
    let _job = r.job().await;
    r.send(commit(A, "3kbbb"), 2).await;
    r.send(commit(A, "3kccc"), 3).await;
    assert_eq!(r.next().await, Out::Skip(2));
    assert_eq!(r.next().await, Out::Skip(3));
    assert_eq!(r.buffered(), 3, "each event is in the buffer exactly once");
    let stats = r.finish().await;
    assert_eq!(stats.duplicates_skipped, 1);
    assert_eq!(stats.buffered, 1);
}

/// With a publisher that keeps up, the signal cuts nothing short: after
/// it is set the gate still forwards everything it is given, and exits
/// only when its input closes.
#[tokio::test]
async fn after_the_shutdown_signal_the_gate_still_drains_into_a_publisher_that_keeps_up() {
    let mut r = start(
        &Opts {
            backfill: false,
            wiring: true,
            ..Opts::default()
        },
        &[A],
    )
    .await;
    r.shutdown_tx.send(true).unwrap();
    for seq in 1..=300u64 {
        r.send(commit(A, &format!("3k{seq:09}")), seq).await;
        assert_eq!(r.next().await, Out::Publish(seq));
    }
    let stats = r.finish().await;
    assert_eq!(stats.forwarded, 300);
}

// ─── repos.backfill switched off between runs ──────────────────────

/// A run with backfill leaves repos pending, in
/// error, mid-backfill and desynced, some with held-back events. The
/// next start has `repos.backfill = false`: the gated repos' events are
/// published in the order they arrived and the repos become active, in
/// the same commit that deletes their buffer. Desynced repos stay
/// desynced until an account event says the account is active again.
#[tokio::test]
async fn gated_repos_are_flushed_and_activated_when_backfill_is_switched_off() {
    let mut r = start(&Opts::default(), &[A, B, C, D]).await;
    let mut gens = std::collections::HashMap::new();
    for _ in 0..4 {
        let job = r.job().await;
        gens.insert(job.did.clone(), job.generation);
    }
    // A: pending (reset, its old job never reports). B: error.
    // C: desynced. D: still backfilling.
    r.resync(&[A]).await;
    r.failed(B, gens[B], FailureKind::Error, "http_500").await;
    r.failed(C, gens[C], FailureKind::Desynced, "repo_deactivated")
        .await;
    r.wait_state(B, RepoState::Error).await;
    r.wait_state(C, RepoState::Desynced).await;

    r.send(commit(A, "3kaaa"), 1).await;
    r.send(identity(A), 2).await;
    r.send(commit(B, "3kbbb"), 3).await;
    r.send(commit(A, "3kccc"), 4).await;
    r.send(commit(D, "3kddd"), 5).await;
    for seq in 1..=5 {
        assert_eq!(r.next().await, Out::Skip(seq));
    }
    assert_eq!(r.buffered(), 5);
    let before: Vec<RepoState> = [A, B, C, D]
        .iter()
        .map(|did| r.stored(did).unwrap().state)
        .collect();
    assert_eq!(
        before,
        vec![
            RepoState::Pending,
            RepoState::Error,
            RepoState::Desynced,
            RepoState::Backfilling
        ]
    );
    let (dir, _) = r.stop(true).await;

    // The setting is flipped.
    let off = Opts {
        backfill: false,
        wiring: false,
        ..Opts::default()
    };
    let mut r = start_in(dir, &off, &[]).await;
    // A first (the repos were added together; DID order breaks the tie).
    assert_eq!(r.next().await, Out::Flushed("commit:3kaaa".into()));
    assert_eq!(r.next().await, Out::Flushed("identity".into()));
    assert_eq!(r.next().await, Out::Flushed("commit:3kccc".into()));
    let PublishOp::Barrier(confirm) = r.raw().await else {
        panic!("a barrier follows A's events");
    };
    // Until the publisher confirms, nothing is committed: a crash here
    // still has A pending with all of its events.
    r.quiet(50).await;
    let (_d, crashed) = r.crashed();
    assert_eq!(row_in(&crashed, A).unwrap().state, RepoState::Pending);
    assert_eq!(crashed.gate_len().unwrap(), 5);
    drop(crashed);
    confirm.send(()).unwrap();

    assert_eq!(r.next().await, Out::Flushed("commit:3kbbb".into()));
    // By now A's activation is committed, with its buffer gone.
    let (_d, crashed) = r.crashed();
    let row = row_in(&crashed, A).unwrap();
    assert_eq!(row.state, RepoState::Active);
    assert_eq!(row.last_rev.as_deref(), Some("3kccc"));
    assert_eq!(row.rev, None, "no snapshot was taken");
    assert_eq!(crashed.gate_len().unwrap(), 2);
    drop(crashed);
    assert_eq!(r.next().await, Out::Barrier);
    assert_eq!(r.next().await, Out::Flushed("commit:3kddd".into()));
    assert_eq!(r.next().await, Out::Barrier);

    for did in [A, B, D] {
        let row = r.wait_state(did, RepoState::Active).await;
        assert_eq!(
            (row.error, row.attempts, row.next_attempt_at),
            (None, 0, None)
        );
    }
    assert_eq!(r.buffered(), 0);
    assert_eq!(r.stored(C).unwrap().state, RepoState::Desynced);

    // The activated repos are live.
    r.send(commit(A, "3keee"), 10).await;
    assert_eq!(r.next().await, Out::Publish(10));

    // C stays desynced: nothing but account-active moves it.
    r.send(commit(C, "3kaaa"), 11).await;
    r.send(account(C, false), 12).await;
    assert_eq!(r.next().await, Out::Skip(11));
    assert_eq!(r.next().await, Out::Skip(12));
    assert_eq!(r.stored(C).unwrap().state, RepoState::Desynced);
    r.send(account(C, true), 13).await;
    assert_eq!(
        r.next().await,
        Out::Publish(13),
        "straight to active: the event itself is published"
    );
    let row = r.stored(C).unwrap();
    assert_eq!((row.state, row.error), (RepoState::Active, None));
    r.send(commit(C, "3kbbb"), 14).await;
    assert_eq!(r.next().await, Out::Publish(14));
    assert_eq!(r.buffered(), 0);

    let (dir, stats) = r.stop(true).await;
    assert_eq!(stats.flushed, 5);
    assert_eq!(stats.activations, 4);
    assert_eq!(
        stats.flush_dropped, 0,
        "no snapshot, so nothing is dropped by rev"
    );

    // And it holds across another restart.
    let store = Store::open(dir.path()).unwrap();
    for did in [A, B, C, D] {
        assert_eq!(row_in(&store, did).unwrap().state, RepoState::Active);
    }
    assert_eq!(store.gate_len().unwrap(), 0);
}

// ─── Gauges for the periodic metrics ───────────────────────────────

/// Wait until the published snapshot satisfies `ready`.
async fn wait_gauges(
    gauges: &gate::GateGauges,
    what: &str,
    ready: impl Fn(&gate::GateSnapshot) -> bool,
) -> gate::GateSnapshot {
    let deadline = std::time::Instant::now() + WAIT;
    loop {
        let snapshot = gauges.read();
        if ready(&snapshot) {
            return snapshot;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the gauges must show {what}; last published: {snapshot:?}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

fn by_state(snapshot: &gate::GateSnapshot) -> Vec<(&'static str, u64)> {
    snapshot
        .repos_by_state
        .iter()
        .map(|(state, count)| (*state, *count))
        .collect()
}

/// The emitter cannot look into the gate, so the gate publishes what
/// it knows. This follows one run and checks the published copy against
/// what the gate did at each step, while the gate is still running, and
/// against the gate's own totals at the end.
#[tokio::test]
async fn the_published_gauges_follow_the_repos_while_the_gate_runs() {
    let mut r = start(
        &Opts {
            concurrency: 1,
            ..Opts::default()
        },
        &[A, B, C],
    )
    .await;
    let gauges = r.gate.gauges.clone();

    // One job slot: one repo is being backfilled, two wait.
    let first = r.job().await;
    let snapshot = wait_gauges(&gauges, "one repo backfilling", |s| {
        s.repos_by_state.get("backfilling") == Some(&1)
    })
    .await;
    assert_eq!(snapshot.tracked_repos, 3);
    assert_eq!(
        by_state(&snapshot),
        [
            ("active", 0),
            ("backfilling", 1),
            ("desynced", 0),
            ("error", 0),
            ("pending", 2)
        ],
        "every state is listed, also with no repo in it"
    );
    assert!(snapshot.repos_by_error_reason.is_empty());
    assert_eq!(snapshot.buffered_events, 0);
    assert_eq!(snapshot.stats.jobs_dispatched, 1);

    // Three events are held back, for two repos.
    let other = if first.did == A { B } else { A };
    r.send(commit(&first.did, "3kaaa"), 1).await;
    r.send(identity(other), 2).await;
    r.send(commit(other, "3kbbb"), 3).await;
    for seq in 1..=3 {
        assert_eq!(r.next().await, Out::Skip(seq));
    }
    let snapshot = wait_gauges(&gauges, "three held-back events", |s| {
        s.buffered_events == 3
    })
    .await;
    assert_eq!(snapshot.stats.buffered, 3);
    assert_eq!(r.buffered(), 3, "the gauge is what the store holds");

    // The backfill fails: the repo is in `error` under its reason, and
    // the freed slot goes to the next repo.
    r.failed(&first.did, first.generation, FailureKind::Error, "http_500")
        .await;
    let second = r.job().await;
    assert_ne!(second.did, first.did);
    let snapshot = wait_gauges(&gauges, "one repo in error", |s| {
        s.repos_by_state.get("error") == Some(&1) && s.repos_by_state.get("backfilling") == Some(&1)
    })
    .await;
    assert_eq!(
        by_state(&snapshot),
        [
            ("active", 0),
            ("backfilling", 1),
            ("desynced", 0),
            ("error", 1),
            ("pending", 1)
        ]
    );
    assert_eq!(
        snapshot
            .repos_by_error_reason
            .iter()
            .map(|(reason, count)| (reason.as_str(), *count))
            .collect::<Vec<_>>(),
        [("http_500", 1)]
    );
    assert_eq!(snapshot.buffered_events, 3, "an error keeps the buffer");
    assert_eq!(snapshot.stats.backfill_failures, 1);

    // A resync of the failed repo: it leaves `error`, its held-back
    // event is gone, and the reset is counted under its reason.
    assert_eq!(r.resync(&[first.did.as_str()]).await.reset, 1);
    let snapshot = wait_gauges(&gauges, "the reset, and no repo in error", |s| {
        s.stats.resets_resync == 1 && s.repos_by_state.get("error") == Some(&0)
    })
    .await;
    assert!(snapshot.repos_by_error_reason.is_empty());
    assert_eq!(snapshot.buffered_events, 2);
    assert_eq!(r.buffered(), 2);

    // Removing a repo shows in the tracked count.
    let removed = [A, B, C]
        .into_iter()
        .find(|did| *did != first.did && *did != second.did)
        .unwrap();
    assert_eq!(r.remove(&[removed]).await.removed, 1);
    let snapshot = wait_gauges(&gauges, "two tracked repos", |s| s.tracked_repos == 2).await;
    assert_eq!(snapshot.repos_by_state.values().sum::<u64>(), 2);

    // What is published last is the gate's final count.
    let stats = r.finish().await;
    let last = gauges.read();
    assert_eq!(last.stats, stats);
    assert_eq!(stats.resets_resync, 1);
    assert_eq!(stats.buffered, 3);
}

/// Without backfill wiring the gate still publishes: `main` reads the
/// same gauges with `repos.backfill = false`.
#[tokio::test]
async fn the_gauges_are_published_without_backfill_too() {
    let r = rig(false, true, &[A, B], 16).await;
    let gauges = r.gate.gauges.clone();
    let snapshot = wait_gauges(&gauges, "two active repos", |s| {
        s.repos_by_state.get("active") == Some(&2)
    })
    .await;
    assert_eq!(snapshot.tracked_repos, 2);
    assert_eq!(snapshot.buffered_events, 0);
    r.send(commit(A, "3kaaa"), 1).await;
    r.send(commit(B, "3kbbb"), 2).await;
    let stats = r.finish().await;
    assert_eq!(stats.forwarded, 2);
    assert_eq!(gauges.read().stats, stats);
}
