//! Backfill workers: fetch a tracked repo from its PDS and publish its
//! records as `backfill` entries.
//!
//! The repo gate dispatches a [`Job`] per repo; `repos.backfill_concurrency`
//! workers take them from the job channel. A job is one attempt, with
//! its own generation:
//!
//! 1. **Resolve** the DID to its PDS endpoint and signing key
//!    ([`RepoResolver`]). A DID that does not resolve, or whose document
//!    names no PDS, is `desynced`.
//! 2. **Fetch** `GET {pds}/xrpc/com.atproto.sync.getRepo?did=…`. The
//!    endpoint comes from the account's DID document and is not
//!    trusted: unless `repos.allow_private_fetch` is set it must be
//!    `https` and resolve only to public addresses
//!    ([`crate::fetch_guard`]). A refused target is `error`
//!    `fetch_target_refused`. Up to three redirects are followed, each
//!    held to the same rules; a redirect that breaks them, or a fourth,
//!    is `error` `redirect_refused`. The body is capped at
//!    `repos.max_car_bytes` as it arrives, whatever `Content-Length`
//!    says, and the whole fetch at `repos.fetch_timeout_seconds`. A
//!    repo over the cap is `error` `car_too_large` and is not tried
//!    again on a timer (see [`crate::gate`]). HTTP 400 with
//!    `RepoTakendown`, `RepoDeactivated`, `RepoSuspended` or
//!    `RepoNotFound` is `desynced`; any other failure is `error`.
//! 3. **Verify and walk**, on a dedicated thread with a 64 MiB stack
//!    ([`build_snapshot`]): parse the CAR (every block is checked
//!    against its CID), bound the MST depth, check the commit's DID,
//!    check its signature when `verify.mode` is not `off`, then decode
//!    each record and apply the record-type filter exactly as the
//!    router does for live commits.
//! 4. **Publish** the records as `backfill` entries of at most
//!    `repos.backfill_entry_bytes`, numbered from chunk 0, the last one
//!    marked `last`. An empty repo is one entry with no ops.
//! 5. **Barrier**: wait until the publisher has written every entry.
//! 6. Report `BackfillDone` to the gate, which then releases the live
//!    events it held back.
//!
//! Every job ends with exactly one report to the gate: `BackfillDone`,
//! `BackfillFailed` or `JobAbandoned`. The gate frees the job slot on
//! any of them.
//!
//! # Hostile input
//!
//! A CAR comes from whatever PDS a tracked account's DID document
//! names, so it is untrusted:
//!
//! - Every block handed to a recursive CBOR decoder (the CAR header,
//!   the commit, each MST node, each record) first passes the iterative
//!   depth scan the frame decoder uses.
//! - [`mst_depth_guard`] walks the MST with an explicit stack before
//!   proto-blue loads it recursively, and rejects a tree deeper than
//!   [`MST_MAX_DEPTH`] or one that reaches the same node twice.
//! - Each job runs under `catch_unwind`; a panic becomes
//!   `BackfillFailed("panic")` and frees its slot.
//! - **Risk marker.** Step 3 is where hostile input could still take
//!   the process down in a way nothing catches (an abort). The job
//!   writes a durable marker for its repo just before step 3 starts and
//!   removes it when step 3 ends ([`crate::store::Store::risk_enter`]).
//!   At the next start after an unclean exit, the gate counts a crashed
//!   attempt only against repos whose marker is present. A process
//!   killed for an unrelated reason while a repo was merely being
//!   resolved or fetched therefore counts against nobody.
//!
//! # Cancellation
//!
//! A reset or removal of the repo (the job's cancel signal) and
//! shutdown both abandon the job at its next await point, with
//! `JobAbandoned`. A verification already running on its thread
//! finishes on its own and its result is dropped; nothing waits for it.

use std::collections::HashSet;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use futures_util::FutureExt;
use proto_blue_lex_data::Cid;
use proto_blue_repo::{BlockMap, SignedCommit};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tracing::{debug, error, info, warn};

use crate::config::{OversizePolicy, VerifyMode};
use crate::decoder::{MAX_PREFLIGHT_DEPTH, lex_to_json, preflight_scan_block};
use crate::event::{BackfillEvent, Operation};
use crate::fetch_guard::{self, FetchPolicy};
use crate::gate::Job;
use crate::identity::{RepoResolver, ResolveError};
use crate::metrics::Metrics;
use crate::publisher::{BackfillEntry, BackfillOp};
use crate::repos::{FailureKind, REASON_CAR_TOO_LARGE, RepoCommand};
use crate::router::op_matches_filter;
use crate::store::Store;

/// Deepest MST accepted. Depth follows the key-hash layer, which grows
/// with log base 4 of the record count, so real repos are far
/// shallower.
pub const MST_MAX_DEPTH: usize = 64;

/// Stack of the verification thread.
const VERIFY_STACK_BYTES: usize = 64 * 1024 * 1024;

/// How much of an error response body is read to find the XRPC error
/// name.
const ERROR_BODY_LIMIT: usize = 64 * 1024;

/// `error` reason: the PDS endpoint (or a `did:web` host) is not a
/// target this process may fetch from.
pub const REASON_TARGET_REFUSED: &str = "fetch_target_refused";
/// `error` reason: the PDS answered `getRepo` with a redirect that was
/// not followed (to a target that may not be fetched from, or one
/// redirect too many).
pub const REASON_REDIRECT_REFUSED: &str = "redirect_refused";
/// `error` reason: the risk marker could not be written, so the repo
/// was not parsed.
pub const REASON_STATE_STORE: &str = "state_store_failed";

/// XRPC error names of `getRepo` that mean the account is unavailable,
/// with the reason stored for each.
const DESYNCED_ERRORS: [(&str, &str); 4] = [
    ("RepoTakendown", "repo_takendown"),
    ("RepoDeactivated", "repo_deactivated"),
    ("RepoSuspended", "repo_suspended"),
    ("RepoNotFound", "repo_not_found"),
];

/// What the workers need from the configuration.
#[derive(Debug, Clone)]
pub struct BackfillOptions {
    /// `repos.max_car_bytes`.
    pub max_car_bytes: u64,
    /// `repos.fetch_timeout_seconds`.
    pub fetch_timeout: Duration,
    /// `repos.backfill_entry_bytes`.
    pub entry_bytes: u64,
    /// `publisher.max_event_size_bytes`.
    pub max_event_size_bytes: u64,
    /// `publisher.on_oversize`.
    pub on_oversize: OversizePolicy,
    /// `filter.record_types`; empty passes everything.
    pub record_types: HashSet<String>,
    /// `verify.mode`.
    pub verify: VerifyMode,
    /// `"_cap":{…}`, appended to every entry.
    pub cap_field: Vec<u8>,
    /// `repos.allow_private_fetch`: where a repo may be fetched from.
    /// Must be the policy the HTTP client was built with
    /// ([`http_client`]).
    pub fetch_policy: FetchPolicy,
}

impl BackfillOptions {
    pub fn from_config(cfg: &crate::config::Config) -> Self {
        Self {
            max_car_bytes: cfg.repos.max_car_bytes,
            fetch_timeout: Duration::from_secs(cfg.repos.fetch_timeout_seconds),
            entry_bytes: cfg.repos.backfill_entry_bytes,
            max_event_size_bytes: cfg.publisher.max_event_size_bytes,
            on_oversize: cfg.publisher.on_oversize,
            record_types: cfg.filter.record_types.iter().cloned().collect(),
            verify: cfg.verify.mode,
            cap_field: cfg.capabilities().field_bytes(),
            fetch_policy: FetchPolicy::from_config(&cfg.repos),
        }
    }
}

/// Totals over every job, for metrics.
#[derive(Debug, Default)]
pub struct BackfillCounters {
    /// Jobs that published a whole snapshot.
    pub completed: AtomicU64,
    pub failed: AtomicU64,
    pub abandoned: AtomicU64,
    pub panics: AtomicU64,
    /// Records published.
    pub records: AtomicU64,
    /// Leaves whose record block was not in the CAR.
    pub missing_records: AtomicU64,
    /// Leaves whose record block could not be decoded.
    pub bad_records: AtomicU64,
    /// Records dropped because one alone exceeds the event size limit.
    pub oversize_records: AtomicU64,
    /// Snapshots published in `warn` mode although the commit signature
    /// did not verify.
    pub signature_failures: AtomicU64,
}

/// Everything one worker holds.
pub struct WorkerContext<R> {
    pub resolver: Arc<R>,
    pub http: reqwest::Client,
    pub opts: Arc<BackfillOptions>,
    /// The gate's command channel.
    pub reports: mpsc::Sender<RepoCommand>,
    /// The publisher's backfill channel.
    pub entries: mpsc::Sender<BackfillOp>,
    /// The process-wide shutdown signal.
    pub shutdown: watch::Receiver<bool>,
    pub counters: Arc<BackfillCounters>,
    pub metrics: Arc<Metrics>,
    /// Where the risk markers are written. `None` only in tests that
    /// run workers without a state store.
    pub store: Option<Arc<Store>>,
}

impl<R> Clone for WorkerContext<R> {
    fn clone(&self) -> Self {
        Self {
            resolver: self.resolver.clone(),
            http: self.http.clone(),
            opts: self.opts.clone(),
            reports: self.reports.clone(),
            entries: self.entries.clone(),
            shutdown: self.shutdown.clone(),
            counters: self.counters.clone(),
            metrics: self.metrics.clone(),
            store: self.store.clone(),
        }
    }
}

/// The HTTP client the workers fetch repos with, restricted by
/// `policy`: unless private targets are allowed it refuses plain
/// `http`, ignores proxy settings and connects only to public
/// addresses. It follows no redirect by itself; the fetch follows up
/// to three, each as a request of its own ([`fetch_guard::get`]).
pub fn http_client(policy: FetchPolicy) -> Result<reqwest::Client, reqwest::Error> {
    fetch_guard::restrict(http_client_builder(), policy).build()
}

/// The builder behind [`http_client`], before any restriction.
pub(crate) fn http_client_builder() -> reqwest::ClientBuilder {
    reqwest::Client::builder()
        .user_agent(concat!("horizon-firehose/", env!("CARGO_PKG_VERSION")))
        .connect_timeout(Duration::from_secs(15))
}

pub struct WorkersHandle {
    tasks: Vec<JoinHandle<()>>,
    pub counters: Arc<BackfillCounters>,
}

impl WorkersHandle {
    /// Stop the workers without waiting for them. Their jobs are
    /// abandoned; a verification thread that is still running is left
    /// to finish on its own.
    pub fn stop(self) {
        for task in self.tasks {
            task.abort();
        }
    }
}

/// Start `count` workers on the job channel.
pub fn spawn_workers<R: RepoResolver>(
    count: usize,
    jobs: mpsc::Receiver<Job>,
    ctx: WorkerContext<R>,
) -> WorkersHandle {
    let jobs = Arc::new(tokio::sync::Mutex::new(jobs));
    let counters = ctx.counters.clone();
    let tasks = (0..count.max(1))
        .map(|_| {
            let jobs = jobs.clone();
            let ctx = ctx.clone();
            crate::spawn_instrumented("backfill_worker", async move {
                loop {
                    // The lock is held only while waiting for a job.
                    let job = { jobs.lock().await.recv().await };
                    let Some(job) = job else {
                        debug!("backfill worker: job channel closed");
                        break;
                    };
                    let report = run_job(&ctx, job).await;
                    if ctx.reports.send(report).await.is_err() {
                        debug!("backfill worker: the gate is gone");
                        break;
                    }
                }
            })
        })
        .collect();
    WorkersHandle { tasks, counters }
}

/// Why a job did not finish.
#[derive(Debug, PartialEq, Eq)]
enum JobError {
    /// Cancelled, or the publisher went away. No state change.
    Abandoned,
    Failed {
        kind: FailureKind,
        reason: String,
    },
}

fn failed(kind: FailureKind, reason: impl Into<String>) -> JobError {
    JobError::Failed {
        kind,
        reason: reason.into(),
    }
}

/// What a finished job reports.
#[derive(Debug)]
struct Done {
    rev: String,
    commit: String,
}

/// Resolves when `signal` is set. If its sender is gone the signal can
/// never come, and this stays pending.
async fn signalled(signal: &mut watch::Receiver<bool>) {
    let set = signal.wait_for(|set| *set).await.is_ok();
    if !set {
        std::future::pending::<()>().await;
    }
}

/// Run one job to its report. Never panics and never hangs on a
/// cancelled job.
async fn run_job<R: RepoResolver>(ctx: &WorkerContext<R>, job: Job) -> RepoCommand {
    let Job {
        did,
        generation,
        mut cancel,
    } = job;
    let mut shutdown = ctx.shutdown.clone();
    let outcome = {
        let work = AssertUnwindSafe(backfill_repo(ctx, &did, generation)).catch_unwind();
        tokio::select! {
            biased;
            _ = signalled(&mut cancel) => None,
            _ = signalled(&mut shutdown) => None,
            result = work => Some(result),
        }
    };
    match outcome {
        None | Some(Ok(Err(JobError::Abandoned))) => {
            ctx.counters.abandoned.fetch_add(1, Ordering::Relaxed);
            debug!(did = %did, generation, "backfill job abandoned");
            RepoCommand::JobAbandoned { did, generation }
        }
        Some(Ok(Ok(done))) => {
            ctx.counters.completed.fetch_add(1, Ordering::Relaxed);
            RepoCommand::BackfillDone {
                did,
                generation,
                rev: done.rev,
                commit: done.commit,
            }
        }
        Some(Ok(Err(JobError::Failed { kind, reason }))) => {
            ctx.counters.failed.fetch_add(1, Ordering::Relaxed);
            RepoCommand::BackfillFailed {
                did,
                generation,
                kind,
                reason,
            }
        }
        Some(Err(_panic)) => {
            ctx.counters.panics.fetch_add(1, Ordering::Relaxed);
            ctx.counters.failed.fetch_add(1, Ordering::Relaxed);
            error!(
                target: "horizon_firehose::metrics",
                event_type = "backfill_job_panicked",
                did = %did,
                generation,
                "a backfill job panicked; the repo will be retried"
            );
            RepoCommand::BackfillFailed {
                did,
                generation,
                kind: FailureKind::Error,
                reason: "panic".to_string(),
            }
        }
    }
}

async fn backfill_repo<R: RepoResolver>(
    ctx: &WorkerContext<R>,
    did: &str,
    generation: u64,
) -> Result<Done, JobError> {
    let resolved = ctx
        .resolver
        .resolve(did, false)
        .await
        .map_err(|err| match err {
            ResolveError::NotFound => failed(FailureKind::Desynced, "did_not_found"),
            ResolveError::Refused => {
                warn!(did = %did, "the DID's document is on a host that may not be fetched from");
                failed(FailureKind::Error, REASON_TARGET_REFUSED)
            }
            ResolveError::Failed(message) => {
                debug!(did = %did, error = %message, "DID resolution failed");
                failed(FailureKind::Error, "resolve_failed")
            }
        })?;
    let Some(pds) = resolved.pds else {
        return Err(failed(FailureKind::Desynced, "no_pds_endpoint"));
    };

    let car = fetch_repo(&ctx.http, &pds, did, &ctx.opts).await?;
    let time = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    let car_bytes = car.len();

    // Verification, the MST walk and the packing are CPU work on
    // untrusted input: off the runtime, on a thread with a deep stack.
    let (chunk_tx, mut chunk_rx) = mpsc::channel::<SnapshotMsg>(2);
    let params = SnapshotParams {
        did: did.to_string(),
        generation,
        time,
        signing_key: resolved.signing_key,
        opts: ctx.opts.clone(),
    };
    let runtime = tokio::runtime::Handle::current();
    let resolver = ctx.resolver.clone();
    let metrics = ctx.metrics.clone();
    let refresh_did = did.to_string();
    let risk_store = ctx.store.clone();
    std::thread::Builder::new()
        .name("backfill-verify".into())
        .stack_size(VERIFY_STACK_BYTES)
        .spawn(move || {
            // On disk before the first byte of the repo is parsed, and
            // removed when this thread is done with the repo (also if
            // it unwinds). An abort leaves it for the next start.
            let section = match RiskSection::enter(risk_store, &params.did, params.generation) {
                Ok(section) => section,
                Err(err) => {
                    warn!(did = %params.did, error = %err, "the backfill risk marker could not be written; not parsing the repo");
                    let _ = chunk_tx.blocking_send(SnapshotMsg::Failed(SnapshotError::Invalid {
                        reason: REASON_STATE_STORE,
                        detail: err.to_string(),
                    }));
                    return;
                }
            };
            let mut refresh_key = || {
                runtime
                    .block_on(resolver.resolve(&refresh_did, true))
                    .ok()
                    .and_then(|resolved| resolved.signing_key)
            };
            let mut emit =
                |entry: BackfillEntry| chunk_tx.blocking_send(SnapshotMsg::Chunk(entry)).is_ok();
            let result = build_snapshot(car, &params, &mut refresh_key, &mut emit, &metrics);
            // The repo is parsed (or rejected): the marker goes before
            // the result is reported.
            drop(section);
            // The receiver is gone if the job was cancelled meanwhile.
            let _ = chunk_tx.blocking_send(match result {
                Ok(summary) => SnapshotMsg::Finished(summary),
                Err(err) => SnapshotMsg::Failed(err),
            });
        })
        .map_err(|err| {
            warn!(error = %err, "could not start a verification thread");
            failed(FailureKind::Error, "verify_thread_unavailable")
        })?;

    let summary = loop {
        match chunk_rx.recv().await {
            Some(SnapshotMsg::Chunk(entry)) => {
                // An error means the publisher stopped reading the
                // backfill channel: shutdown.
                ctx.entries
                    .send(BackfillOp::Entry(entry))
                    .await
                    .map_err(|_| JobError::Abandoned)?;
            }
            Some(SnapshotMsg::Finished(summary)) => break summary,
            Some(SnapshotMsg::Failed(SnapshotError::Stopped)) => return Err(JobError::Abandoned),
            Some(SnapshotMsg::Failed(SnapshotError::Invalid { reason, detail })) => {
                warn!(did = %did, generation, reason, detail = %detail, "repo snapshot rejected");
                return Err(failed(FailureKind::Error, reason));
            }
            // The thread ended without a result: it panicked.
            None => panic!("the verification thread for {did} died"),
        }
    };

    // Every entry is written before the gate may release live events.
    let (barrier_tx, barrier_rx) = oneshot::channel();
    ctx.entries
        .send(BackfillOp::Barrier(barrier_tx))
        .await
        .map_err(|_| JobError::Abandoned)?;
    barrier_rx.await.map_err(|_| JobError::Abandoned)?;

    let counters = &ctx.counters;
    counters
        .records
        .fetch_add(summary.records, Ordering::Relaxed);
    counters
        .missing_records
        .fetch_add(summary.missing_records, Ordering::Relaxed);
    counters
        .bad_records
        .fetch_add(summary.bad_records, Ordering::Relaxed);
    counters
        .oversize_records
        .fetch_add(summary.oversize_records, Ordering::Relaxed);
    if summary.signature_failed {
        counters.signature_failures.fetch_add(1, Ordering::Relaxed);
    }
    info!(
        target: "horizon_firehose::metrics",
        event_type = "backfill_completed",
        did = %did,
        generation,
        rev = %summary.rev,
        chunks = summary.chunks,
        records = summary.records,
        missing_records = summary.missing_records,
        bad_records = summary.bad_records,
        oversize_records = summary.oversize_records,
        signature_failed = summary.signature_failed,
        car_bytes,
        "backfill published"
    );
    Ok(Done {
        rev: summary.rev,
        commit: summary.commit,
    })
}

/// A job's stay in its risky section: the marker is written by
/// [`RiskSection::enter`] and removed when the value is dropped.
struct RiskSection {
    store: Option<Arc<Store>>,
    did: String,
    generation: u64,
}

impl RiskSection {
    fn enter(
        store: Option<Arc<Store>>,
        did: &str,
        generation: u64,
    ) -> Result<Self, crate::store::StoreError> {
        if let Some(store) = &store {
            store.risk_enter(did, generation)?;
        }
        Ok(Self {
            store,
            did: did.to_string(),
            generation,
        })
    }
}

impl Drop for RiskSection {
    fn drop(&mut self) {
        if let Some(store) = &self.store
            && let Err(err) = store.risk_exit(&self.did, self.generation)
        {
            // It stays until the next start, which empties the table;
            // if that start follows an unclean exit this repo gets one
            // crashed attempt it did not earn.
            warn!(did = %self.did, generation = self.generation, error = %err,
                "the backfill risk marker could not be removed");
        }
    }
}

// ─── Fetch ─────────────────────────────────────────────────────────

/// `getRepo` for `did` from `pds`, capped at `opts.max_car_bytes` as
/// the body streams in.
async fn fetch_repo(
    http: &reqwest::Client,
    pds: &str,
    did: &str,
    opts: &BackfillOptions,
) -> Result<Vec<u8>, JobError> {
    let url = format!(
        "{}/xrpc/com.atproto.sync.getRepo",
        pds.trim_end_matches('/')
    );
    // The endpoint is whatever the account's DID document says. The
    // scheme and an IP-literal host are checked here; a host name is
    // checked by the client's resolver when it connects.
    let mut url = match fetch_guard::check_url(&url, opts.fetch_policy) {
        Ok(url) => url,
        Err(refused) => {
            warn!(did = %did, pds = %pds, reason = %refused, "not fetching the repo");
            return Err(failed(FailureKind::Error, REASON_TARGET_REFUSED));
        }
    };
    url.query_pairs_mut().append_pair("did", did);
    let fetch = async {
        let fetch_failed = |err: reqwest::Error| {
            debug!(did = %did, error = %err, "getRepo failed");
            failed(FailureKind::Error, "fetch_failed")
        };
        let sent = fetch_guard::get(http, url, opts.fetch_policy, |request| request).await;
        let mut response = sent.map_err(|err| match err {
            fetch_guard::GetError::Refused(reason) => {
                warn!(did = %did, pds = %pds, reason = %reason, "not fetching the repo");
                failed(FailureKind::Error, REASON_TARGET_REFUSED)
            }
            fetch_guard::GetError::RedirectRefused(reason) => {
                warn!(did = %did, pds = %pds, reason = %reason,
                    "not following a redirect of getRepo");
                failed(FailureKind::Error, REASON_REDIRECT_REFUSED)
            }
            fetch_guard::GetError::Request(err) => fetch_failed(err),
        })?;
        let status = response.status();
        if status.is_redirection() {
            // Not one that could be followed: it names no location, or
            // is not a redirect of the request at all.
            warn!(did = %did, pds = %pds, status = status.as_u16(), "the PDS answered getRepo with a redirect that cannot be followed");
            return Err(failed(FailureKind::Error, REASON_REDIRECT_REFUSED));
        }
        if !status.is_success() {
            let mut body = Vec::new();
            while body.len() < ERROR_BODY_LIMIT
                && let Ok(Some(chunk)) = response.chunk().await
            {
                let room = ERROR_BODY_LIMIT - body.len();
                body.extend_from_slice(&chunk[..chunk.len().min(room)]);
            }
            if status.as_u16() == 400
                && let Ok(json) = serde_json::from_slice::<serde_json::Value>(&body)
                && let Some(name) = json.get("error").and_then(|v| v.as_str())
                && let Some((_, reason)) = DESYNCED_ERRORS.iter().find(|(xrpc, _)| *xrpc == name)
            {
                return Err(failed(FailureKind::Desynced, *reason));
            }
            return Err(failed(
                FailureKind::Error,
                format!("http_{}", status.as_u16()),
            ));
        }
        let limit = usize::try_from(opts.max_car_bytes).unwrap_or(usize::MAX);
        let mut car = Vec::new();
        // The limit is applied to the bytes that actually arrive; the
        // response's declared length is never trusted or pre-allocated.
        while let Some(chunk) = response.chunk().await.map_err(fetch_failed)? {
            if car.len().saturating_add(chunk.len()) > limit {
                return Err(failed(FailureKind::Error, REASON_CAR_TOO_LARGE));
            }
            car.extend_from_slice(&chunk);
        }
        Ok(car)
    };
    match tokio::time::timeout(opts.fetch_timeout, fetch).await {
        Ok(result) => result,
        Err(_) => Err(failed(FailureKind::Error, "fetch_timeout")),
    }
}

// ─── Snapshot ──────────────────────────────────────────────────────

/// What [`build_snapshot`] needs besides the CAR.
#[derive(Debug, Clone)]
pub(crate) struct SnapshotParams {
    pub did: String,
    pub generation: u64,
    /// When the repo was fetched.
    pub time: String,
    /// The signing key from the DID document, `did:key:z…`.
    pub signing_key: Option<String>,
    pub opts: Arc<BackfillOptions>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SnapshotSummary {
    pub rev: String,
    /// CID of the commit.
    pub commit: String,
    pub chunks: u64,
    pub records: u64,
    pub missing_records: u64,
    pub bad_records: u64,
    pub oversize_records: u64,
    /// `warn` mode only: the signature did not verify and the snapshot
    /// was published anyway.
    pub signature_failed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SnapshotError {
    /// The repo was rejected. `reason` is what the row's `error` gets.
    Invalid {
        reason: &'static str,
        detail: String,
    },
    /// Nobody is taking the chunks any more.
    Stopped,
}

fn invalid(detail: impl std::fmt::Display) -> SnapshotError {
    SnapshotError::Invalid {
        reason: "invalid_repo",
        detail: detail.to_string(),
    }
}

enum SnapshotMsg {
    Chunk(BackfillEntry),
    Finished(SnapshotSummary),
    Failed(SnapshotError),
}

/// The depth scan for one block, before any recursive decoder sees it.
fn preflight(bytes: &[u8], what: &str) -> Result<(), SnapshotError> {
    preflight_scan_block(bytes, MAX_PREFLIGHT_DEPTH)
        .map(|_| ())
        .map_err(|err| invalid(format!("{what}: {err}")))
}

/// Depth-scan the CAR header before the CAR reader decodes it. The
/// header is a varint length followed by that many bytes of DAG-CBOR.
fn preflight_car_header(car: &[u8]) -> Result<(), SnapshotError> {
    let mut len: u64 = 0;
    let mut pos = 0usize;
    loop {
        let Some(byte) = car.get(pos) else {
            return Err(invalid("CAR header length is truncated"));
        };
        if pos >= 9 {
            return Err(invalid("CAR header length is not a valid varint"));
        }
        len |= u64::from(byte & 0x7F) << (7 * pos as u32);
        pos += 1;
        if byte & 0x80 == 0 {
            break;
        }
    }
    let end = usize::try_from(len)
        .ok()
        .and_then(|len| pos.checked_add(len))
        .filter(|end| *end <= car.len())
        .ok_or_else(|| invalid("CAR header extends beyond the data"))?;
    preflight(&car[pos..end], "CAR header")
}

/// Walk the MST under `root` with an explicit stack and reject a path
/// deeper than [`MST_MAX_DEPTH`]. proto-blue loads an MST by recursing
/// once per level with no bound, so a CAR built as a long chain of
/// nodes would otherwise overflow the stack. Every node block also
/// gets its depth scan here, so the recursive load that follows only
/// decodes blocks that passed.
///
/// A tree that reaches one node twice is rejected too: in a real MST
/// every subtree holds different keys and so has a different CID, while
/// a forged one could reuse a node at every level and make the load
/// exponential.
pub(crate) fn mst_depth_guard(blocks: &BlockMap, root: &Cid) -> Result<(), SnapshotError> {
    let budget = blocks.len();
    let mut visited = 0usize;
    let mut stack: Vec<(Cid, usize)> = vec![(root.clone(), 1)];
    while let Some((cid, depth)) = stack.pop() {
        if depth > MST_MAX_DEPTH {
            return Err(invalid(format!(
                "MST is deeper than {MST_MAX_DEPTH} levels"
            )));
        }
        visited += 1;
        if visited > budget {
            return Err(invalid("MST reaches the same node more than once"));
        }
        let bytes = blocks
            .get(&cid)
            .ok_or_else(|| invalid(format!("MST node {cid} is missing")))?;
        preflight(bytes, "MST node")?;
        let value = proto_blue_lex_cbor::decode(bytes).map_err(invalid)?;
        let node = proto_blue_repo::mst::deserialize_node_data(&value).map_err(invalid)?;
        if let Some(left) = node.left {
            stack.push((left, depth + 1));
        }
        for entry in node.entries {
            if let Some(tree) = entry.tree {
                stack.push((tree, depth + 1));
            }
        }
    }
    Ok(())
}

/// Packs ops into `backfill` entries of at most `entry_bytes`.
struct Packer<'a> {
    params: &'a SnapshotParams,
    rev: &'a str,
    commit: &'a str,
    /// Serialised size of an entry with no ops (with `_cap`), taken
    /// with the widest chunk number so it is never an underestimate.
    base: usize,
    chunk: u64,
    ops: Vec<Operation>,
    /// Serialised size of `ops`, commas included.
    ops_bytes: usize,
    records: u64,
    oversize: u64,
}

impl<'a> Packer<'a> {
    fn new(
        params: &'a SnapshotParams,
        rev: &'a str,
        commit: &'a str,
    ) -> Result<Self, SnapshotError> {
        let widest = BackfillEvent {
            repo: params.did.clone(),
            commit: commit.to_string(),
            rev: rev.to_string(),
            generation: params.generation,
            chunk: u64::MAX,
            last: false,
            ops: Vec::new(),
            time: params.time.clone(),
        };
        let base = widest
            .to_json_bytes_with_cap(&params.opts.cap_field)
            .map_err(invalid)?
            .len();
        Ok(Self {
            params,
            rev,
            commit,
            base,
            chunk: 0,
            ops: Vec::new(),
            ops_bytes: 0,
            records: 0,
            oversize: 0,
        })
    }

    fn push(
        &mut self,
        op: Operation,
        emit: &mut dyn FnMut(BackfillEntry) -> bool,
        metrics: &Metrics,
    ) -> Result<(), SnapshotError> {
        let opts = &self.params.opts;
        let op_bytes = serde_json::to_vec(&op).map_err(invalid)?.len();
        let alone = (self.base + op_bytes) as u64;
        if alone > opts.max_event_size_bytes && opts.on_oversize == OversizePolicy::SkipWithLog {
            // Even alone in an entry this record is over the event
            // size limit. Under `fail_hard` it is sent anyway, alone,
            // and the publisher's oversize check stops the process as
            // it does for a live event.
            self.oversize += 1;
            metrics
                .oversize_events_total
                .fetch_add(1, Ordering::Relaxed);
            warn!(
                target: "horizon_firehose::metrics",
                event_type = "oversize_event_skipped",
                kind = "backfill_record",
                repo = %self.params.did,
                path = %op.path,
                size = alone,
                max = opts.max_event_size_bytes,
                "dropping oversize record per on_oversize=skip_with_log"
            );
            return Ok(());
        }
        let with_op = self.base + self.ops_bytes + 1 + op_bytes;
        if !self.ops.is_empty() && with_op as u64 > opts.entry_bytes {
            self.flush(false, emit)?;
        }
        if !self.ops.is_empty() {
            self.ops_bytes += 1;
        }
        self.ops_bytes += op_bytes;
        self.ops.push(op);
        self.records += 1;
        Ok(())
    }

    fn flush(
        &mut self,
        last: bool,
        emit: &mut dyn FnMut(BackfillEntry) -> bool,
    ) -> Result<(), SnapshotError> {
        let event = BackfillEvent {
            repo: self.params.did.clone(),
            commit: self.commit.to_string(),
            rev: self.rev.to_string(),
            generation: self.params.generation,
            chunk: self.chunk,
            last,
            ops: std::mem::take(&mut self.ops),
            time: self.params.time.clone(),
        };
        self.ops_bytes = 0;
        let data = event
            .to_json_bytes_with_cap(&self.params.opts.cap_field)
            .map_err(invalid)?;
        let entry = BackfillEntry {
            repo: event.repo,
            generation: event.generation,
            chunk: event.chunk,
            data,
        };
        self.chunk += 1;
        if emit(entry) {
            Ok(())
        } else {
            Err(SnapshotError::Stopped)
        }
    }
}

/// Verify a fetched CAR and turn it into `backfill` entries, handed to
/// `emit` in chunk order (`emit` returns `false` to stop). Nothing is
/// emitted unless verification passed. `refresh_key` fetches the
/// account's signing key again; it is called at most once, after a
/// signature failure.
pub(crate) fn build_snapshot(
    car: Vec<u8>,
    params: &SnapshotParams,
    refresh_key: &mut dyn FnMut() -> Option<String>,
    emit: &mut dyn FnMut(BackfillEntry) -> bool,
    metrics: &Metrics,
) -> Result<SnapshotSummary, SnapshotError> {
    let opts = &params.opts;

    preflight_car_header(&car)?;
    let (root, blocks) = proto_blue_repo::read_car_with_root(&car).map_err(invalid)?;
    drop(car);

    let commit_bytes = blocks
        .get(&root)
        .ok_or_else(|| invalid("the commit block is missing"))?;
    preflight(commit_bytes, "commit")?;
    let commit_value = proto_blue_lex_cbor::decode(commit_bytes).map_err(invalid)?;
    let commit = SignedCommit::from_lex_value(&commit_value).map_err(invalid)?;
    mst_depth_guard(&blocks, &commit.data)?;

    // The key is deliberately not passed: with a key `verify_repo`
    // fails before it loads the MST, which would leave `warn` mode with
    // nothing to walk. The signature is checked separately below.
    let repo =
        proto_blue_repo::verify_repo(blocks, &root, Some(&params.did), None).map_err(invalid)?;

    let mut signature_failed = false;
    if opts.verify != VerifyMode::Off {
        let verifies = |key: Option<&str>| {
            key.is_some_and(|key| {
                matches!(
                    proto_blue_repo::verify_commit_sig(&repo.commit, key),
                    Ok(true)
                )
            })
        };
        // A failure is only final against the newest key: the account
        // may have rotated its key since the document was cached.
        if !verifies(params.signing_key.as_deref()) && !verifies(refresh_key().as_deref()) {
            if opts.verify == VerifyMode::Drop {
                return Err(invalid("the commit signature does not verify"));
            }
            signature_failed = true;
        }
    }

    let rev = repo.commit.rev.clone();
    let commit_cid = repo.commit_cid.to_string();
    let mut packer = Packer::new(params, &rev, &commit_cid)?;
    let mut missing = 0u64;
    let mut bad = 0u64;
    for leaf in repo.mst.leaves() {
        let Some(bytes) = repo.blocks.get(&leaf.value) else {
            // Counted only if the filter would have kept the record,
            // judged by its collection as for a delete.
            let op = Operation {
                action: "create".into(),
                path: leaf.key,
                cid: None,
                record: None,
            };
            if opts.record_types.is_empty() || op_matches_filter(&op, &opts.record_types) {
                missing += 1;
            }
            continue;
        };
        let record = preflight(bytes, "record")
            .ok()
            .and_then(|()| repo.get_record(&leaf.value).ok().flatten())
            .and_then(|lex| lex_to_json(&lex).ok());
        let Some(record) = record else {
            bad += 1;
            continue;
        };
        let op = Operation {
            action: "create".into(),
            path: leaf.key,
            cid: Some(leaf.value.to_string()),
            record: Some(record),
        };
        if !opts.record_types.is_empty() && !op_matches_filter(&op, &opts.record_types) {
            continue;
        }
        packer.push(op, emit, metrics)?;
    }
    // The final entry, also when it has no ops: an empty repo is one
    // entry with `last: true`.
    packer.flush(true, emit)?;

    Ok(SnapshotSummary {
        rev: rev.clone(),
        commit: commit_cid.clone(),
        chunks: packer.chunk,
        records: packer.records,
        missing_records: missing,
        bad_records: bad,
        oversize_records: packer.oversize,
        signature_failed,
    })
}
