//! Phase 4: per-relay cursor tracker and Redis persister.
//!
//! DESIGN.md §3 spec:
//! - In-memory tracker maps `relay_url → last_successfully_xadded_seq`.
//! - `advance(relay, seq)` only advances *forward* — cursors never go
//!   backwards, so a stale event (reordering, failover, manual replay)
//!   can't rewind our published position.
//! - Persister wakes every `save_interval_seconds`, writes each cursor
//!   to `firehose:cursor:{base64url(relay_url)}`.
//! - On startup, callers `load_initial` to hydrate the in-memory map
//!   from any previously-persisted values.
//! - On shutdown, callers `persist_all` once more so the final cursor
//!   reflects every successful XADD (DESIGN.md §3 shutdown ordering).

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use tokio::sync::RwLock;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::{debug, error, info, warn};

use crate::backend::{BackendError, StreamBackend};
use crate::store::Store;

/// Per-relay cursor state. `seq` is the last successfully XADDed
/// firehose sequence number; `last_advanced_at` lets the metrics
/// emitter report how stale each relay's cursor is (a creeping
/// `cursor_age_seconds` is the canonical "we're not catching up"
/// indicator).
#[derive(Clone, Copy, Debug)]
struct CursorState {
    seq: u64,
    last_advanced_at: Instant,
}

/// Thread-safe per-relay cursor tracker. Cheaply cloneable — the
/// internal storage is an `Arc<RwLock>`, so every clone sees the same
/// state.
#[derive(Clone, Default, Debug)]
pub struct Cursors {
    inner: Arc<RwLock<HashMap<String, CursorState>>>,
}

impl Cursors {
    pub fn new() -> Self {
        Self::default()
    }

    /// Advance the cursor for `relay` to `seq` if and only if `seq` is
    /// strictly greater than the current value. Called by the publisher
    /// on XADD success.
    ///
    /// Returns the new value (same as old if the advance was rejected).
    pub async fn advance(&self, relay: &str, seq: u64) -> u64 {
        let mut map = self.inner.write().await;
        let now = Instant::now();
        let entry = map.entry(relay.to_string()).or_insert(CursorState {
            seq: 0,
            last_advanced_at: now,
        });
        if seq > entry.seq {
            entry.seq = seq;
            entry.last_advanced_at = now;
        }
        entry.seq
    }

    /// Set the cursor for `relay` to `seq` **even if that moves it
    /// backwards**. The only caller is the publisher's replay guard
    /// when it concludes a relay has reset its sequence and
    /// `on_stale_cursor = "live_tip"` says to accept the relay's new
    /// numbering (see `publisher::ReplayGuard`). Everything else uses
    /// the forward-only [`advance`](Self::advance).
    pub async fn rebase(&self, relay: &str, seq: u64) {
        self.inner.write().await.insert(
            relay.to_string(),
            CursorState {
                seq,
                last_advanced_at: Instant::now(),
            },
        );
    }

    /// Read the current cursor for `relay`. `None` if we've never seen
    /// (or loaded) a value for it.
    pub async fn get(&self, relay: &str) -> Option<u64> {
        self.inner.read().await.get(relay).map(|c| c.seq)
    }

    /// Snapshot all known cursors as `(relay_url, seq)` pairs. Order is
    /// arbitrary (HashMap iteration).
    pub async fn snapshot(&self) -> Vec<(String, u64)> {
        self.inner
            .read()
            .await
            .iter()
            .map(|(k, v)| (k.clone(), v.seq))
            .collect()
    }

    /// Per-relay cursor staleness in seconds, measured from `now`.
    /// Used by the periodic metrics emitter — a growing age is the
    /// canonical "we're falling behind" indicator.
    pub async fn age_seconds(&self, now: Instant) -> HashMap<String, u64> {
        self.inner
            .read()
            .await
            .iter()
            .map(|(k, v)| {
                let age = now.saturating_duration_since(v.last_advanced_at);
                (k.clone(), age.as_secs())
            })
            .collect()
    }

    /// Load cursors from Redis for every configured relay. Missing keys
    /// (no prior cursor for that relay) leave the in-memory map empty
    /// for that relay, which the ws_reader interprets as "resume from
    /// live tip" per DESIGN.md §3.
    pub async fn load_initial<B: StreamBackend>(
        &self,
        backend: &B,
        relays: &[String],
    ) -> Result<(), BackendError> {
        for relay in relays {
            let key = cursor_key(relay);
            match backend.get_cursor(&key).await? {
                Some(seq) => {
                    info!(relay = %relay, seq, key = %key, "loaded cursor on startup");
                    // `last_advanced_at = now` is a small lie — the
                    // cursor was really advanced whenever the previous
                    // process wrote it — but this keeps the age gauge
                    // clean at startup. Real stale-cursor detection
                    // lives in the firehose protocol error frames,
                    // not here.
                    self.inner.write().await.insert(
                        relay.clone(),
                        CursorState {
                            seq,
                            last_advanced_at: Instant::now(),
                        },
                    );
                }
                None => {
                    debug!(relay = %relay, key = %key, "no prior cursor; will resume from live tip");
                }
            }
        }
        Ok(())
    }

    /// Persist every known cursor through the backend. Used both by
    /// the periodic persister task and once more on shutdown.
    ///
    /// Errors on individual writes are logged and counted — we do not
    /// abort mid-flush, because a single transient failure shouldn't
    /// suppress the persistence of the other cursors in a multi-relay
    /// deployment.
    pub async fn persist_all<B: StreamBackend>(&self, backend: &B) -> PersistOutcome {
        self.persist_all_after_flush(backend, None).await
    }

    /// [`persist_all`](Self::persist_all) in the order that keeps a
    /// state store and an external cursor store sound together:
    ///
    /// 1. snapshot the in-memory cursors;
    /// 2. make a durable commit in `store` (when one is given);
    /// 3. write the snapshot through the backend.
    ///
    /// Anything the pipeline wrote to the state store for an op is
    /// committed before that op can move the in-memory cursor. So
    /// every store write the snapshot covers precedes step 2, and a
    /// saved cursor never covers state a crash could lose. If step 2
    /// fails, nothing is written this round: saving the snapshot
    /// anyway would break exactly that.
    ///
    /// Pass `None` when there is no state store, or when the backend
    /// keeps cursors in the state store itself: its cursor write is
    /// then the durable commit.
    pub async fn persist_all_after_flush<B: StreamBackend>(
        &self,
        backend: &B,
        store: Option<&Arc<Store>>,
    ) -> PersistOutcome {
        let snap = self.snapshot().await;
        let mut outcome = PersistOutcome::default();
        if let Some(store) = store
            && let Err(err) = store.run_blocking(|s| s.flush(None).map(|_| ())).await
        {
            outcome.failed = snap.len() as u64;
            warn!(
                error = %err,
                cursors = snap.len(),
                "state store flush failed; not saving cursors this round"
            );
            return outcome;
        }
        for (relay, seq) in snap {
            let key = cursor_key(&relay);
            match backend.set_cursor(&key, seq).await {
                Ok(()) => outcome.written += 1,
                Err(err) => {
                    outcome.failed += 1;
                    warn!(
                        relay = %relay,
                        key = %key,
                        seq,
                        error = %err,
                        "cursor persist failed; will retry on next tick"
                    );
                }
            }
        }
        outcome
    }

    /// The last save of a graceful shutdown:
    /// [`persist_all_after_flush`](Self::persist_all_after_flush), given
    /// at most `bound`. Returns `None` if it did not finish in time.
    ///
    /// A backend call can hang, neither succeeding nor failing. This
    /// save runs when everything else has stopped, so nothing else
    /// would ever interrupt it; without a bound it would hold the
    /// process until the shutdown budget ran out. If it is cut off,
    /// the stored cursors are those of the last save that did finish.
    /// The next start resumes from them and publishes again whatever
    /// came after: nothing is lost, some events are delivered twice.
    pub async fn persist_final_after_flush<B: StreamBackend>(
        &self,
        backend: &B,
        store: Option<&Arc<Store>>,
        bound: Duration,
    ) -> Option<PersistOutcome> {
        match tokio::time::timeout(bound, self.persist_all_after_flush(backend, store)).await {
            Ok(outcome) => Some(outcome),
            Err(_elapsed) => {
                error!(
                    target: "horizon_firehose::metrics",
                    event_type = "final_cursor_save_timed_out",
                    bound_secs = bound.as_secs_f64(),
                    "the final cursor save did not finish in time and was abandoned; \
                     the next start resumes from the last cursor that was saved and \
                     publishes the events after it again"
                );
                None
            }
        }
    }
}

#[derive(Debug, Default, Clone, Copy)]
pub struct PersistOutcome {
    pub written: u64,
    pub failed: u64,
}

/// Compute the Redis key a given relay's cursor is stored at. Using
/// base64url-no-pad keeps the key stable for unusual relay URLs (ports,
/// query strings, non-ASCII hosts) without collision risk.
pub fn cursor_key(relay_url: &str) -> String {
    format!(
        "firehose:cursor:{}",
        URL_SAFE_NO_PAD.encode(relay_url.as_bytes())
    )
}

/// Handle to a spawned persister task.
pub struct PersisterHandle {
    pub(crate) task: JoinHandle<PersisterStats>,
    shutdown_tx: watch::Sender<bool>,
}

#[derive(Debug, Default, Clone, Copy)]
pub struct PersisterStats {
    pub ticks: u64,
    pub writes_successful: u64,
    pub writes_failed: u64,
}

impl PersisterHandle {
    /// Signal shutdown, await the task, return its cumulative stats.
    /// A save that is under way is given up, not waited for: the
    /// caller's final save comes after this and covers it.
    pub async fn shutdown(self) -> PersisterStats {
        let _ = self.shutdown_tx.send(true);
        self.task.await.unwrap_or_default()
    }
}

/// Spawn the periodic cursor persister. Wakes every `interval`, writes
/// each cursor to Redis, logs any failures.
///
/// Does *not* perform the final-on-shutdown flush — that's the caller's
/// job per DESIGN.md §3 shutdown ordering, because the publisher must
/// drain *first* so the final snapshot reflects every XADDed event.
pub fn spawn_persister<B: StreamBackend>(
    cursors: Cursors,
    backend: Arc<B>,
    interval: Duration,
) -> PersisterHandle {
    spawn_persister_after_flush(cursors, backend, None, interval)
}

/// [`spawn_persister`] that makes a durable commit in `store` before
/// every save; see [`Cursors::persist_all_after_flush`].
pub fn spawn_persister_after_flush<B: StreamBackend>(
    cursors: Cursors,
    backend: Arc<B>,
    store: Option<Arc<Store>>,
    interval: Duration,
) -> PersisterHandle {
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let task = crate::spawn_instrumented("cursor_persister", async move {
        let mut stats = PersisterStats::default();
        let mut ticker = tokio::time::interval(interval);
        // The first tick fires immediately; skip it so we don't hammer
        // Redis during startup before any XADD has succeeded.
        ticker.tick().await;

        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => break,
                _ = ticker.tick() => {
                    // The save is raced against the stop signal: a
                    // backend call that hangs must not keep this task,
                    // and whoever waits for it at shutdown, from
                    // stopping. An abandoned save is no loss; the
                    // final save at shutdown comes after it.
                    let outcome = tokio::select! {
                        biased;
                        _ = shutdown_rx.changed() => break,
                        outcome = cursors
                            .persist_all_after_flush(backend.as_ref(), store.as_ref()) => outcome,
                    };
                    stats.ticks += 1;
                    stats.writes_successful += outcome.written;
                    stats.writes_failed += outcome.failed;
                }
            }
        }

        stats
    });

    PersisterHandle { task, shutdown_tx }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::{FailMode, InMemoryBackend};

    const R_A: &str = "wss://relay-a.test/xrpc/com.atproto.sync.subscribeRepos";
    const R_B: &str = "wss://relay-b.test/xrpc/com.atproto.sync.subscribeRepos";

    #[tokio::test]
    async fn cursor_key_matches_base64url_format() {
        let key = cursor_key("wss://bsky.network/xrpc/com.atproto.sync.subscribeRepos");
        assert!(key.starts_with("firehose:cursor:"));
        // URL-safe no-pad: no `=`, no `+`, no `/`.
        let suffix = &key["firehose:cursor:".len()..];
        assert!(!suffix.contains('='));
        assert!(!suffix.contains('+'));
        assert!(!suffix.contains('/'));
        // Round-trips.
        let decoded = URL_SAFE_NO_PAD.decode(suffix).unwrap();
        assert_eq!(
            decoded,
            b"wss://bsky.network/xrpc/com.atproto.sync.subscribeRepos"
        );
    }

    #[tokio::test]
    async fn cursor_key_handles_nonstandard_port_and_query_string() {
        // DESIGN.md §5 "Cursor keys for relay URLs with non-standard
        // ports are correctly stored, retrieved, and cleaned up".
        let a = cursor_key("wss://example.com:9443/xrpc/com.atproto.sync.subscribeRepos");
        let b = cursor_key("wss://example.com/xrpc/com.atproto.sync.subscribeRepos?since=10");
        assert_ne!(a, b);
        for key in [&a, &b] {
            let suffix = &key["firehose:cursor:".len()..];
            URL_SAFE_NO_PAD.decode(suffix).expect("decodes cleanly");
        }
    }

    #[tokio::test]
    async fn advance_moves_forward_only() {
        let c = Cursors::new();
        assert_eq!(c.advance(R_A, 10).await, 10);
        assert_eq!(c.advance(R_A, 20).await, 20);
        // Stale sequence is ignored.
        assert_eq!(c.advance(R_A, 15).await, 20);
        assert_eq!(c.get(R_A).await, Some(20));
    }

    #[tokio::test]
    async fn rebase_moves_backwards_then_advance_resumes() {
        let c = Cursors::new();
        c.advance(R_A, 1_000).await;
        c.rebase(R_A, 9).await;
        assert_eq!(c.get(R_A).await, Some(9));
        assert_eq!(c.advance(R_A, 10).await, 10);
    }

    #[tokio::test]
    async fn advance_isolated_per_relay() {
        let c = Cursors::new();
        c.advance(R_A, 100).await;
        c.advance(R_B, 7).await;
        assert_eq!(c.get(R_A).await, Some(100));
        assert_eq!(c.get(R_B).await, Some(7));
    }

    #[tokio::test]
    async fn concurrent_advances_are_safe_and_monotonic() {
        use std::sync::Arc as StdArc;
        let c = StdArc::new(Cursors::new());
        let mut handles = Vec::new();
        // 8 tasks each advance by a unique non-overlapping range.
        for task in 0u64..8 {
            let c = c.clone();
            handles.push(tokio::spawn(async move {
                let base = task * 1000;
                for i in 0..100 {
                    c.advance(R_A, base + i).await;
                }
            }));
        }
        for h in handles {
            h.await.unwrap();
        }
        // Highest advance wins: task 7 base=7000, last i=99 → 7099.
        assert_eq!(c.get(R_A).await, Some(7099));
    }

    #[tokio::test]
    async fn load_initial_reads_from_backend() {
        let b = InMemoryBackend::new();
        b.seed_cursor(&cursor_key(R_A), 12345).await;
        // R_B is deliberately not seeded.
        let c = Cursors::new();
        c.load_initial(&b, &[R_A.to_string(), R_B.to_string()])
            .await
            .unwrap();
        assert_eq!(c.get(R_A).await, Some(12345));
        assert_eq!(c.get(R_B).await, None);
    }

    #[tokio::test]
    async fn persist_all_writes_each_cursor_at_correct_key() {
        let b = InMemoryBackend::new();
        let c = Cursors::new();
        c.advance(R_A, 111).await;
        c.advance(R_B, 222).await;
        let out = c.persist_all(&b).await;
        assert_eq!(out.written, 2);
        assert_eq!(out.failed, 0);

        let kv = b.kv_snapshot().await;
        assert_eq!(kv.get(&cursor_key(R_A)).unwrap(), b"111");
        assert_eq!(kv.get(&cursor_key(R_B)).unwrap(), b"222");
    }

    #[tokio::test]
    async fn persist_all_counts_failures_but_keeps_going() {
        let b = InMemoryBackend::new();
        let c = Cursors::new();
        c.advance(R_A, 111).await;
        c.advance(R_B, 222).await;
        // Fail the first write, succeed the second.
        b.set_fail_mode(FailMode::FailNext(1)).await;
        let out = c.persist_all(&b).await;
        assert_eq!(out.written, 1);
        assert_eq!(out.failed, 1);
    }

    #[tokio::test]
    async fn persister_ticks_and_shuts_down_cleanly() {
        let b = Arc::new(InMemoryBackend::new());
        let c = Cursors::new();
        c.advance(R_A, 42).await;

        let handle = spawn_persister(c.clone(), b.clone(), Duration::from_millis(20));
        // Let a couple of ticks fire.
        tokio::time::sleep(Duration::from_millis(80)).await;
        let stats = handle.shutdown().await;
        assert!(stats.ticks >= 2, "expected ≥2 ticks, got {}", stats.ticks);
        // The cursor should be in Redis.
        assert_eq!(b.get_cursor(&cursor_key(R_A)).await.unwrap(), Some(42));
    }

    // ─── A cursor write that hangs ────────────────────────────────────

    /// Wait until the fake reports a hung `set_cursor`.
    async fn wait_for_hung_save(b: &InMemoryBackend) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !b.hung_ops().await.contains(&"set_cursor") {
            assert!(
                Instant::now() < deadline,
                "a cursor write must be in flight"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    #[tokio::test]
    async fn the_final_save_gives_up_at_its_bound_when_a_cursor_write_hangs() {
        let b = InMemoryBackend::new();
        let c = Cursors::new();
        c.advance(R_A, 100).await;
        assert_eq!(c.persist_all(&b).await.written, 1);
        c.advance(R_A, 200).await;

        b.set_fail_mode(FailMode::Hang).await;
        let bound = Duration::from_millis(200);
        let started = Instant::now();
        let outcome = tokio::time::timeout(
            Duration::from_secs(5),
            c.persist_final_after_flush(&b, None, bound),
        )
        .await
        .expect("the final save must end at its bound");
        let elapsed = started.elapsed();
        assert!(
            outcome.is_none(),
            "a save that was cut off reports no outcome"
        );
        assert!(elapsed >= bound, "gave up early, after {elapsed:?}");
        assert_eq!(b.hung_ops().await, vec!["set_cursor"]);
        // What is stored is the last save that finished. A restart
        // resumes from 100 and publishes 101..=200 again.
        assert_eq!(b.kv_snapshot().await.get(&cursor_key(R_A)).unwrap(), b"100");
    }

    #[tokio::test]
    async fn the_final_save_reports_its_outcome_when_the_backend_answers() {
        let b = InMemoryBackend::new();
        let c = Cursors::new();
        c.advance(R_A, 111).await;
        c.advance(R_B, 222).await;
        b.set_fail_mode(FailMode::FailNext(1)).await;
        let outcome = c
            .persist_final_after_flush(&b, None, Duration::from_secs(5))
            .await
            .expect("a save that finishes reports its outcome");
        assert_eq!((outcome.written, outcome.failed), (1, 1));
    }

    #[tokio::test]
    async fn the_persister_stops_while_one_of_its_saves_is_hung() {
        let b = Arc::new(InMemoryBackend::new());
        let c = Cursors::new();
        c.advance(R_A, 42).await;
        b.set_fail_mode(FailMode::Hang).await;

        let handle = spawn_persister(c.clone(), b.clone(), Duration::from_millis(10));
        wait_for_hung_save(&b).await;
        let stats = tokio::time::timeout(Duration::from_secs(2), handle.shutdown())
            .await
            .expect("a hung save must not keep the persister from stopping");
        assert_eq!(stats.ticks, 0, "the abandoned save is not counted as done");
        assert!(b.kv_snapshot().await.is_empty());
    }

    // ─── 0.3.0: persister order with a state store ────────────────────

    fn open_store(dir: &tempfile::TempDir) -> Arc<Store> {
        Arc::new(Store::open(dir.path()).unwrap())
    }

    #[tokio::test]
    async fn persist_flushes_the_state_store_before_it_writes_cursors() {
        let dir = tempfile::tempdir().unwrap();
        let store = open_store(&dir);
        let b = InMemoryBackend::new();
        let c = Cursors::new();
        c.advance(R_A, 111).await;
        // A pending non-durable write, as a gate buffer append would be.
        store.append("commit", b"{}", Some(111), None).unwrap();
        assert_eq!(store.durable_id(), 0);

        let out = c.persist_all_after_flush(&b, Some(&store)).await;
        assert_eq!((out.written, out.failed), (1, 0));
        assert_eq!(store.durable_id(), 1, "the pending write was made durable");
        assert_eq!(b.get_cursor(&cursor_key(R_A)).await.unwrap(), Some(111));
    }

    #[tokio::test]
    async fn persist_writes_no_cursor_when_the_flush_fails() {
        // The crash this guards against: cursor saved, store write it
        // covers lost. If the flush did not happen, the cursor must
        // not be saved.
        let dir = tempfile::tempdir().unwrap();
        let store = open_store(&dir);
        let b = InMemoryBackend::new();
        let c = Cursors::new();
        c.advance(R_A, 111).await;
        c.advance(R_B, 222).await;
        store.append("commit", b"{}", Some(111), None).unwrap();

        store.fail_next_flush();
        let out = c.persist_all_after_flush(&b, Some(&store)).await;
        assert_eq!((out.written, out.failed), (0, 2));
        assert!(
            b.kv_snapshot().await.is_empty(),
            "no cursor may be written after a failed flush"
        );
        assert_eq!(store.durable_id(), 0);

        // The next round succeeds and saves both.
        let out = c.persist_all_after_flush(&b, Some(&store)).await;
        assert_eq!((out.written, out.failed), (2, 0));
        assert_eq!(store.durable_id(), 1);
    }

    #[tokio::test]
    async fn persist_saves_the_snapshot_taken_before_the_flush() {
        // An op processed while the flush is running may have store
        // writes the flush does not cover. Its cursor move must not be
        // saved this round: the saved value is the pre-flush snapshot.
        let dir = tempfile::tempdir().unwrap();
        let store = open_store(&dir);
        let b = InMemoryBackend::new();
        let c = Cursors::new();
        c.advance(R_A, 100).await;

        let (flush_started_tx, flush_started_rx) = std::sync::mpsc::channel::<()>();
        let (resume_tx, resume_rx) = std::sync::mpsc::channel::<()>();
        let resume_rx = std::sync::Mutex::new(resume_rx);
        store.set_on_flush(move || {
            let _ = flush_started_tx.send(());
            // Hold the flush until the test has moved the cursor.
            let _ = resume_rx.lock().unwrap().recv();
        });

        let persist = {
            let (c, b, store) = (c.clone(), b.clone(), store.clone());
            tokio::spawn(async move { c.persist_all_after_flush(&b, Some(&store)).await })
        };
        tokio::task::spawn_blocking(move || flush_started_rx.recv().unwrap())
            .await
            .unwrap();
        // The flush is in progress; the snapshot was already taken.
        c.advance(R_A, 200).await;
        resume_tx.send(()).unwrap();

        let out = persist.await.unwrap();
        assert_eq!((out.written, out.failed), (1, 0));
        assert_eq!(
            b.get_cursor(&cursor_key(R_A)).await.unwrap(),
            Some(100),
            "the value saved must be the snapshot from before the flush"
        );
        assert_eq!(c.get(R_A).await, Some(200));
    }

    #[tokio::test]
    async fn persister_with_a_store_flushes_on_every_tick() {
        let dir = tempfile::tempdir().unwrap();
        let store = open_store(&dir);
        let b = Arc::new(InMemoryBackend::new());
        let c = Cursors::new();
        c.advance(R_A, 42).await;
        store.append("commit", b"{}", Some(42), None).unwrap();

        let handle = spawn_persister_after_flush(
            c.clone(),
            b.clone(),
            Some(store.clone()),
            Duration::from_millis(20),
        );
        let mut durable = store.subscribe_durable();
        tokio::time::timeout(Duration::from_secs(5), durable.wait_for(|d| *d == 1))
            .await
            .expect("the persister must flush the store")
            .unwrap();
        // The cursor write follows the flush. Stopping the persister
        // gives up a save that is still under way, so wait for the
        // write before stopping.
        let deadline = Instant::now() + Duration::from_secs(5);
        while b.kv_snapshot().await.is_empty() {
            assert!(Instant::now() < deadline, "the cursor must be saved");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let stats = handle.shutdown().await;
        assert!(stats.ticks >= 1);
        assert_eq!(b.get_cursor(&cursor_key(R_A)).await.unwrap(), Some(42));
    }
}
