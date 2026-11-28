//! The verifier stage: commit signatures and operation proofs.
//!
//! Runs only with `verify.mode = "warn"` or `"drop"`, between the
//! router and the repo gate (or the publisher, when there is no gate).
//! With `verify.mode = "off"` the stage is not spawned, the decoder
//! attaches nothing, and the pipeline is what it was without it.
//!
//! # What arrives
//!
//! With verification on, the decoder sends every commit, and every
//! forwarded `#sync`, as [`PublishOp::Verify`]: the event plus a
//! [`Proof`], the blocks the frame carried. The router has already
//! dropped untracked DIDs and filtered the ops, so only what would be
//! published is checked. Everything else (`identity`, `account`,
//! `handle`, `tombstone`, skips, resume markers) carries no signature
//! and passes through.
//!
//! # What is checked
//!
//! **A commit.**
//!
//! 1. The block at the frame's `commit` CID is decoded as a signed
//!    commit (after the depth scan). Its `did` must be the event's
//!    `repo` and its `rev` the event's `rev`.
//! 2. Every op that survived the filter is checked against the tree
//!    the commit signs (`commit.data`): a create or an update claims
//!    that its path maps to its `cid`, a delete claims that its path is
//!    absent. [`lookup_key`] walks the tree for each. One claim that
//!    the tree contradicts fails the event: the frame does not say what
//!    the account signed. A claim that cannot be decided because the
//!    frame did not carry the node (`op_proof_incomplete`) is counted
//!    and passes on the signature alone.
//! 3. The commit's signature is checked against the account's signing
//!    key from its DID document ([`RepoResolver`]). If it does not
//!    verify, the key may have been rotated since the document was
//!    cached: the item asks for a refresh (shared with every other
//!    item failing for that DID, and bounded; see
//!    [`crate::identity`]) and tries once more against the newest key.
//!    It fails only if it fails against that one.
//!
//! The record of a create or an update was decoded from the block at
//! the op's `cid`, and the CAR reader checked that block against its
//! CID, so a verified op binds the published record to the signature.
//!
//! **A sync.** Step 1 and step 3 on the commit its `blocks` carries.
//!
//! Not checked: that `ops` is the complete difference to the previous
//! commit.
//!
//! # Outcomes
//!
//! | outcome | `warn` | `drop` |
//! | --- | --- | --- |
//! | verified | published | published |
//! | failed | published, counted | `Skip`, counted |
//! | unresolvable | published, counted | all mode: `Skip`, counted. Tracked mode: `Unverifiable`, on which the gate resets the repo |
//!
//! *Unresolvable* means there is no key to check against: the DID does
//! not resolve, its document has no signing key, or the lookup failed
//! twice (one retry). One item's resolution is bounded by twice
//! `verify.resolve_timeout_ms`.
//!
//! # Order
//!
//! The stage keeps firehose order. Up to `verify.resolve_concurrency`
//! items are in a window at once; they resolve concurrently and leave
//! in the order they entered. An item that needs no lookup (a cache
//! hit, a skip) is done at once, but still leaves after everything
//! ahead of it, so during a directory outage an uncached DID holds up
//! cached ones behind it for up to the resolution bound.
//!
//! An `#identity` event drops that DID's cached document as it enters
//! the window, before any later item resolves it.
//!
//! # Hostile input
//!
//! Blocks come from a relay and are untrusted. Every block is depth
//! scanned before a recursive decoder sees it; the tree walk is
//! iterative and gives up after [`MST_MAX_DEPTH`] nodes (proto-blue's
//! `verify_claims` recurses once per level with no bound); and each
//! check runs under `catch_unwind`, a panic being a failed
//! verification.
//!
//! # Shutdown
//!
//! The stage exits when its input closes and its window is empty.
//! Like the repo gate, it does not wait on the stage after it past the
//! shutdown signal: a send that would block once the signal is set
//! stops the stage, and what it had not forwarded is replayed by the
//! relay after the restart.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use futures_util::StreamExt;
use futures_util::stream::FuturesOrdered;
use proto_blue_lex_data::Cid;
use proto_blue_repo::{BlockMap, SignedCommit};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tracing::{debug, error, info, warn};

use crate::backfill::MST_MAX_DEPTH;
use crate::config::VerifyMode;
use crate::decoder::{MAX_PREFLIGHT_DEPTH, preflight_scan_block};
use crate::event::{CommitEvent, Event, SyncEvent};
use crate::identity::{RepoResolver, ResolveError};
use crate::publisher::PublishOp;

/// The verification material of one frame: the blocks it carried, each
/// already checked against its CID by the CAR reader, and the CID of
/// its commit block (`None` if the frame named none). Lives from the
/// decoder to the verifier and is never serialised or buffered.
#[derive(Default)]
pub struct Proof {
    pub commit: Option<Cid>,
    pub blocks: BlockMap,
}

impl std::fmt::Debug for Proof {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Proof")
            .field("commit", &self.commit)
            .field("blocks", &self.blocks.len())
            .finish()
    }
}

// ─── The tree walk ─────────────────────────────────────────────────

/// What the blocks of a frame say about one key of the tree.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum KeyLookup {
    /// The key is in the tree with this value.
    Found(Cid),
    /// The tree has no such key.
    Absent,
    /// A node needed to decide is not among the blocks.
    Incomplete,
    /// A node on the path is not a tree node, or the path is deeper
    /// than [`MST_MAX_DEPTH`].
    Invalid(String),
}

/// Look `key` up in the tree under `root`, using only `blocks`.
///
/// The same answer as `proto_blue_repo::verify_key_in_proof` gives
/// (found with a value, absent, or a missing block), reached with a
/// loop instead of recursion: one node per level, at most
/// [`MST_MAX_DEPTH`] nodes. Each node is depth scanned before it is
/// decoded, and keys are rebuilt as bytes, so a node with a prefix
/// length that falls inside a multi-byte character cannot panic it.
pub(crate) fn lookup_key(blocks: &BlockMap, root: &Cid, key: &str) -> KeyLookup {
    let wanted = key.as_bytes();
    let mut node = root.clone();
    for _ in 0..MST_MAX_DEPTH {
        let Some(bytes) = blocks.get(&node) else {
            return KeyLookup::Incomplete;
        };
        if let Err(err) = preflight_scan_block(bytes, MAX_PREFLIGHT_DEPTH) {
            return KeyLookup::Invalid(format!("tree node {node}: {err}"));
        }
        let value = match proto_blue_lex_cbor::decode(bytes) {
            Ok(value) => value,
            Err(err) => return KeyLookup::Invalid(format!("tree node {node}: {err}")),
        };
        let data = match proto_blue_repo::mst::deserialize_node_data(&value) {
            Ok(data) => data,
            Err(err) => return KeyLookup::Invalid(format!("tree node {node}: {err}")),
        };
        // `subtree` is the tree between the previous entry and the
        // current one: where the key is if it sorts before the current
        // entry. Keys are prefix-compressed against the previous one.
        let mut subtree = data.left;
        let mut previous: Vec<u8> = Vec::new();
        for entry in data.entries {
            let keep = entry.prefix_len.min(previous.len());
            let mut entry_key = Vec::with_capacity(keep + entry.key_suffix.len());
            entry_key.extend_from_slice(&previous[..keep]);
            entry_key.extend_from_slice(&entry.key_suffix);
            match wanted.cmp(entry_key.as_slice()) {
                std::cmp::Ordering::Less => break,
                std::cmp::Ordering::Equal => return KeyLookup::Found(entry.value),
                std::cmp::Ordering::Greater => subtree = entry.tree,
            }
            previous = entry_key;
        }
        match subtree {
            None => return KeyLookup::Absent,
            Some(child) => node = child,
        }
    }
    KeyLookup::Invalid(format!(
        "the path to the key is deeper than {MST_MAX_DEPTH} levels"
    ))
}

// ─── Checking one event ────────────────────────────────────────────

/// What the blocks alone say about an event, before any key is
/// involved.
#[derive(Debug)]
struct Structure {
    commit: SignedCommit,
    /// At least one op could not be decided for lack of a block.
    incomplete: bool,
}

/// The signed commit a proof carries.
fn load_commit(proof: &Proof) -> Result<SignedCommit, String> {
    let cid = proof
        .commit
        .as_ref()
        .ok_or("the frame carries no commit block")?;
    let bytes = proof
        .blocks
        .get(cid)
        .ok_or_else(|| format!("the commit block {cid} is not among the frame's blocks"))?;
    preflight_scan_block(bytes, MAX_PREFLIGHT_DEPTH)
        .map_err(|err| format!("commit block: {err}"))?;
    let value = proto_blue_lex_cbor::decode(bytes).map_err(|err| format!("commit block: {err}"))?;
    SignedCommit::from_lex_value(&value).map_err(|err| format!("commit block: {err}"))
}

fn check_identity(commit: &SignedCommit, did: &str, rev: &str) -> Result<(), String> {
    if commit.did != did {
        return Err(format!(
            "the commit is for {}, the event says {did}",
            commit.did
        ));
    }
    if commit.rev != rev {
        return Err(format!(
            "the commit is at rev {}, the event says {rev}",
            commit.rev
        ));
    }
    Ok(())
}

/// Steps 1 and 2 for a commit: the commit block, and every op against
/// the tree it signs.
fn check_commit_structure(event: &CommitEvent, proof: &Proof) -> Result<Structure, String> {
    let commit = load_commit(proof)?;
    check_identity(&commit, &event.repo, &event.rev)?;
    let mut incomplete = false;
    for op in &event.ops {
        let claimed = match op.action.as_str() {
            "create" | "update" => {
                let cid = op
                    .cid
                    .as_deref()
                    .ok_or_else(|| format!("{} of {} names no record", op.action, op.path))?;
                Some(
                    cid.parse::<Cid>()
                        .map_err(|err| format!("{}: {cid:?} is not a CID: {err}", op.path))?,
                )
            }
            "delete" => None,
            other => return Err(format!("unknown action {other:?} on {}", op.path)),
        };
        match (lookup_key(&proof.blocks, &commit.data, &op.path), claimed) {
            (KeyLookup::Incomplete, _) => incomplete = true,
            (KeyLookup::Invalid(why), _) => return Err(why),
            (KeyLookup::Absent, None) => {}
            (KeyLookup::Found(found), Some(claimed)) if found == claimed => {}
            (KeyLookup::Found(found), Some(claimed)) => {
                return Err(format!(
                    "{} is {found} in the signed tree, the op says {claimed}",
                    op.path
                ));
            }
            (KeyLookup::Found(found), None) => {
                return Err(format!(
                    "{} is deleted by the op but is {found} in the signed tree",
                    op.path
                ));
            }
            (KeyLookup::Absent, Some(_)) => {
                return Err(format!(
                    "{} is written by the op but is not in the signed tree",
                    op.path
                ));
            }
        }
    }
    Ok(Structure { commit, incomplete })
}

/// Step 1 for a sync.
fn check_sync_structure(event: &SyncEvent, proof: &Proof) -> Result<Structure, String> {
    let commit = load_commit(proof)?;
    check_identity(&commit, &event.did, &event.rev)?;
    Ok(Structure {
        commit,
        incomplete: false,
    })
}

fn signature_verifies(commit: &SignedCommit, key: &str) -> bool {
    matches!(proto_blue_repo::verify_commit_sig(commit, key), Ok(true))
}

/// Run a check on untrusted input; a panic is a failed check.
fn guarded<T>(what: &str, check: impl FnOnce() -> Result<T, String>) -> Result<T, String> {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(check)) {
        Ok(result) => result,
        Err(_) => {
            error!(
                what,
                "a verification check panicked; the event fails verification"
            );
            Err(format!("{what} panicked"))
        }
    }
}

/// How the verification of one event ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Outcome {
    Verified {
        /// An op could not be decided for lack of a block.
        incomplete: bool,
    },
    Failed(String),
    Unresolvable(String),
}

/// Verify one event against its proof. `timeout` bounds each lookup.
pub(crate) async fn verify_event<R: RepoResolver>(
    resolver: &R,
    event: &Event,
    proof: &Proof,
    timeout: Duration,
) -> Outcome {
    let (did, structure) = match event {
        Event::Commit(commit) => (
            commit.repo.as_str(),
            guarded("the commit check", || check_commit_structure(commit, proof)),
        ),
        Event::Sync(sync) => (
            sync.did.as_str(),
            guarded("the sync check", || check_sync_structure(sync, proof)),
        ),
        // Nothing else carries a signature.
        _ => return Outcome::Verified { incomplete: false },
    };
    let structure = match structure {
        Ok(structure) => structure,
        Err(why) => return Outcome::Failed(why),
    };

    let key = match resolve_key(resolver, did, timeout).await {
        Ok(key) => key,
        Err(why) => return Outcome::Unresolvable(why),
    };
    let verified = Outcome::Verified {
        incomplete: structure.incomplete,
    };
    let commit = &structure.commit;
    let verifies = |key: &str| {
        guarded("the signature check", || {
            Ok(signature_verifies(commit, key))
        })
        .unwrap_or(false)
    };
    if verifies(&key) {
        return verified;
    }
    // The key may have been rotated since the document was cached.
    // Every item failing for this DID shares one fetch; then each tries
    // again against whatever key is newest.
    let refreshed = tokio::time::timeout(timeout, resolver.resolve(did, true)).await;
    match refreshed {
        Ok(Ok(repo)) => match repo.signing_key {
            Some(newest) if newest != key && verifies(&newest) => verified,
            _ => Outcome::Failed("the commit signature does not verify".into()),
        },
        _ => Outcome::Failed(
            "the commit signature does not verify, and the signing key could not be refreshed"
                .into(),
        ),
    }
}

/// The signing key of `did`, with one retry of a failed lookup.
async fn resolve_key<R: RepoResolver>(
    resolver: &R,
    did: &str,
    timeout: Duration,
) -> Result<String, String> {
    let mut last = String::new();
    for _attempt in 0..2 {
        match tokio::time::timeout(timeout, resolver.resolve(did, false)).await {
            Ok(Ok(repo)) => {
                return repo
                    .signing_key
                    .ok_or_else(|| "the DID document has no signing key".to_string());
            }
            // Definite answers: asking again changes nothing.
            Ok(Err(ResolveError::NotFound)) => return Err("the DID does not resolve".into()),
            Ok(Err(ResolveError::Refused)) => {
                return Err("the DID's document is on a host that may not be fetched from".into());
            }
            Ok(Err(ResolveError::Failed(why))) => last = why,
            Err(_) => last = "the lookup timed out".into(),
        }
    }
    Err(last)
}

// ─── The stage ─────────────────────────────────────────────────────

#[derive(Debug, Clone)]
pub struct VerifierOptions {
    /// `verify.mode`: `Warn` or `Drop`. (`Off` behaves as `Warn`; the
    /// stage is not spawned for it.)
    pub mode: VerifyMode,
    /// `repos.mode = "tracked"`: a repo gate follows, and an
    /// unresolvable event under `drop` goes to it as `Unverifiable`.
    pub tracked: bool,
    /// `verify.resolve_concurrency`: items in the window at once.
    pub concurrency: usize,
    /// `verify.resolve_timeout_ms`: bound of one lookup.
    pub resolve_timeout: Duration,
}

impl VerifierOptions {
    pub fn from_config(cfg: &crate::config::Config) -> Self {
        Self {
            mode: cfg.verify.mode,
            tracked: cfg.repos.mode == crate::config::ReposMode::Tracked,
            concurrency: (cfg.verify.resolve_concurrency as usize).max(1),
            resolve_timeout: Duration::from_millis(cfg.verify.resolve_timeout_ms),
        }
    }
}

/// Totals since start, shared with whoever reports them.
#[derive(Debug, Default)]
pub struct VerifyCounters {
    /// Commits and syncs that verified.
    pub verified: AtomicU64,
    /// Events that failed verification (published in `warn`, skipped in
    /// `drop`).
    pub signature_failures: AtomicU64,
    /// Verified events with at least one op the frame's blocks could
    /// not decide.
    pub op_proof_incomplete: AtomicU64,
    /// Events with no key to verify against.
    pub resolution_failures: AtomicU64,
    /// The part of `resolution_failures` that was skipped (`drop`,
    /// `repos.mode = "all"`).
    pub unverifiable_dropped: AtomicU64,
    /// The part of `resolution_failures` handed to the repo gate as
    /// `Unverifiable` (`drop`, tracked mode).
    pub unverifiable_to_gate: AtomicU64,
}

/// Counters returned when the stage exits.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct VerifierStats {
    pub items_in: u64,
    pub items_out: u64,
    /// Items that went through a verification.
    pub checked: u64,
    /// `#identity` events that invalidated a cached document.
    pub invalidations: u64,
}

pub struct VerifierHandle {
    pub(crate) task: JoinHandle<VerifierStats>,
    pub counters: Arc<VerifyCounters>,
}

impl VerifierHandle {
    /// Wait for the stage to drain and exit.
    pub async fn join(self) -> VerifierStats {
        self.task.await.unwrap_or_default()
    }
}

type Slot = Pin<Box<dyn Future<Output = PublishOp> + Send>>;

/// Turn the outcome for `event` into what goes downstream.
fn conclude(
    opts: &VerifierOptions,
    counters: &VerifyCounters,
    event: Event,
    seq: u64,
    outcome: Outcome,
) -> PublishOp {
    let skip = |event: &Event| PublishOp::Skip {
        relay: event.relay().to_string(),
        seq,
    };
    let dropping = opts.mode == VerifyMode::Drop;
    match outcome {
        Outcome::Verified { incomplete } => {
            counters.verified.fetch_add(1, Ordering::Relaxed);
            if incomplete {
                counters.op_proof_incomplete.fetch_add(1, Ordering::Relaxed);
                debug!(
                    did = event.did().unwrap_or_default(),
                    seq,
                    "an op could not be checked against the signed tree: the frame lacks the block"
                );
            }
            PublishOp::Publish(event, seq)
        }
        Outcome::Failed(reason) => {
            counters.signature_failures.fetch_add(1, Ordering::Relaxed);
            warn!(
                target: "horizon_firehose::metrics",
                event_type = "verification_failed",
                did = event.did().unwrap_or_default(),
                kind = event.type_name(),
                seq,
                relay = event.relay(),
                reason = %reason,
                dropped = dropping,
                "an event failed verification"
            );
            if dropping {
                skip(&event)
            } else {
                PublishOp::Publish(event, seq)
            }
        }
        Outcome::Unresolvable(reason) => {
            counters.resolution_failures.fetch_add(1, Ordering::Relaxed);
            warn!(
                target: "horizon_firehose::metrics",
                event_type = "verification_unresolvable",
                did = event.did().unwrap_or_default(),
                kind = event.type_name(),
                seq,
                relay = event.relay(),
                reason = %reason,
                dropped = dropping,
                "no signing key to verify an event against"
            );
            if !dropping {
                PublishOp::Publish(event, seq)
            } else if opts.tracked {
                // The gate resets the repo: its backfill fetches the
                // repo later than this event, so nothing is lost.
                counters
                    .unverifiable_to_gate
                    .fetch_add(1, Ordering::Relaxed);
                PublishOp::Unverifiable(event, seq)
            } else {
                counters
                    .unverifiable_dropped
                    .fetch_add(1, Ordering::Relaxed);
                skip(&event)
            }
        }
    }
}

fn ready(op: PublishOp) -> Slot {
    Box::pin(std::future::ready(op))
}

/// Resolves when the shutdown signal is set. Stays pending if there is
/// no signal, or if its sender is gone.
async fn shutdown_signalled(shutdown: &mut Option<watch::Receiver<bool>>) {
    let set = match shutdown.as_mut() {
        Some(rx) => rx.wait_for(|set| *set).await.is_ok(),
        None => false,
    };
    if !set {
        std::future::pending::<()>().await;
    }
}

/// Spawn the verifier between `input` (from the router) and `output`
/// (the repo gate, or the publisher). `shutdown` is the process-wide
/// shutdown signal.
pub fn spawn<R: RepoResolver>(
    resolver: Arc<R>,
    opts: VerifierOptions,
    mut input: mpsc::Receiver<PublishOp>,
    output: mpsc::Sender<PublishOp>,
    mut shutdown: Option<watch::Receiver<bool>>,
) -> VerifierHandle {
    let counters = Arc::new(VerifyCounters::default());
    let shared = counters.clone();
    let task = crate::spawn_instrumented("verifier", async move {
        let counters = shared;
        let opts = Arc::new(opts);
        let capacity = opts.concurrency.max(1);
        let mut stats = VerifierStats::default();
        let mut window: FuturesOrdered<Slot> = FuturesOrdered::new();
        let mut input_open = true;
        loop {
            tokio::select! {
                biased;
                // The head of the window is done: it leaves first.
                Some(op) = window.next(), if !window.is_empty() => {
                    let sent = tokio::select! {
                        biased;
                        sent = output.send(op) => sent.is_ok(),
                        _ = shutdown_signalled(&mut shutdown) => {
                            info!(
                                target: "horizon_firehose::metrics",
                                event_type = "verifier_stopped_undrained",
                                "shutdown began while the next stage was not taking events; \
                                 the verifier stops without draining, and what it did not \
                                 forward is replayed by the relay after the restart"
                            );
                            false
                        }
                    };
                    if !sent {
                        debug!(?stats, "verifier: stopping, nothing more can go downstream");
                        break;
                    }
                    stats.items_out += 1;
                }
                received = input.recv(), if input_open && window.len() < capacity => {
                    let Some(op) = received else {
                        input_open = false;
                        continue;
                    };
                    stats.items_in += 1;
                    let slot = match op {
                        PublishOp::Verify(event, seq, proof) => {
                            stats.checked += 1;
                            let (resolver, opts, counters) =
                                (resolver.clone(), opts.clone(), counters.clone());
                            Box::pin(async move {
                                let outcome = verify_event(
                                    resolver.as_ref(),
                                    &event,
                                    &proof,
                                    opts.resolve_timeout,
                                )
                                .await;
                                // The blocks end here.
                                drop(proof);
                                conclude(&opts, &counters, event, seq, outcome)
                            }) as Slot
                        }
                        // A commit or a sync with nothing to check it
                        // against. The decoder attaches the blocks
                        // whenever this stage runs, so this is a wiring
                        // fault; it is not waved through.
                        PublishOp::Publish(event @ (Event::Commit(_) | Event::Sync(_)), seq) => {
                            stats.checked += 1;
                            ready(conclude(
                                &opts,
                                &counters,
                                event,
                                seq,
                                Outcome::Failed("the event arrived without its blocks".into()),
                            ))
                        }
                        PublishOp::Publish(event, seq) => {
                            if let Event::Identity(identity) = &event {
                                // Before any later item resolves it.
                                resolver.invalidate(&identity.did).await;
                                stats.invalidations += 1;
                            }
                            ready(PublishOp::Publish(event, seq))
                        }
                        other => ready(other),
                    };
                    window.push_back(slot);
                }
                else => {
                    debug!(?stats, "verifier: input closed and window empty");
                    break;
                }
            }
        }
        stats
    });
    VerifierHandle { task, counters }
}
