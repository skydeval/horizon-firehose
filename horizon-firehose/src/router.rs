//! Phase 4: record-type filter.
//!
//! Sits between the decoder and the publisher. Takes `(Event, seq)`
//! pairs, drops or rewrites them according to `filter.record_types`
//! config, forwards survivors to the publisher's channel.
//!
//! # Filter semantics (DESIGN.md §2 goal 3, §5 fixture-coverage)
//!
//! - **Empty filter** (`record_types = []`) → pass everything through
//!   unchanged.
//! - **Commits** — filter each op:
//!     - create/update: match the record's `$type` against the filter
//!       set.
//!     - delete: the record body is gone, so there's no `$type`; match
//!       on the *collection prefix* of the op path instead
//!       (`"app.bsky.feed.post/3k…"` → `"app.bsky.feed.post"`). This
//!       mirrors how `redis_consumer_worker.py` dispatches deletes: by
//!       the collection derived from the path, not by the absent record.
//!
//!   A commit whose entire op list filters out is dropped, and the
//!   router forwards an in-band `PublishOp::Skip` for its seq so the
//!   cursor still moves past it. With `filter.forward_opless_commits`
//!   it is forwarded instead as an op-less commit (`ops: []`), so a
//!   consumer sees every rev in each repo's chain.
//! - **Identity / account / handle / tombstone / sync** — always pass
//!   through. They're not record-bearing; filtering them would break
//!   AppViews that rely on identity updates regardless of record-type
//!   config.
//!
//! # Tracked repos
//!
//! With `repos.mode = "tracked"` the router first drops every event
//! whose DID is not in the tracked set: `commit` by `repo`; `sync`,
//! `identity`, `account`, `handle` and `tombstone` by `did`. A dropped
//! event becomes a `PublishOp::Skip`, so the cursor advances. The check
//! comes before the record-type filter, so untracked traffic costs one
//! set lookup and nothing else.
//!
//! # Verification
//!
//! With `verify.mode` on, commits and syncs arrive as
//! [`PublishOp::Verify`], carrying their frame's blocks for the
//! verifier stage that follows. They are routed exactly like a
//! `Publish`: an untracked or fully filtered one becomes a `Skip` (and
//! its blocks are dropped here, unverified, because nothing of it is
//! published), and a survivor goes on as `Verify` with the ops the
//! filter kept, which are the ops the verifier checks.

use std::collections::HashSet;

use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tracing::debug;

use crate::event::{CommitEvent, Event};
use crate::publisher::PublishOp;
use crate::repos::TrackedSet;

/// Outcome of filtering a single event. No `PartialEq` — `Event`
/// contains `serde_json::Value` (records) which isn't `Eq` (it can hold
/// f64). Tests use `matches!` / pattern match instead.
#[derive(Debug)]
pub enum FilterOutcome {
    /// Forward the (possibly-rewritten) event.
    Pass(Event),
    /// Drop the event entirely.
    Drop,
}

/// Pure filter function. Exposed separately from [`spawn`] so it's
/// trivial to unit-test without wiring up channels.
pub fn filter_event(event: Event, filter: &HashSet<String>) -> FilterOutcome {
    filter_event_with(event, filter, false)
}

/// [`filter_event`] with `filter.forward_opless_commits`: when true, a
/// commit whose ops all filter out passes as an op-less commit instead
/// of being dropped.
pub fn filter_event_with(
    event: Event,
    filter: &HashSet<String>,
    forward_opless: bool,
) -> FilterOutcome {
    if filter.is_empty() {
        return FilterOutcome::Pass(event);
    }

    match event {
        Event::Commit(commit) => filter_commit(commit, filter, forward_opless),
        // Non-record-bearing events always pass through per DESIGN.md
        // §3 — filtering them would lose identity updates that the
        // downstream indexer uses regardless of what record types it
        // otherwise cares about.
        other => FilterOutcome::Pass(other),
    }
}

fn filter_commit(
    mut commit: CommitEvent,
    filter: &HashSet<String>,
    forward_opless: bool,
) -> FilterOutcome {
    commit.ops.retain(|op| op_matches_filter(op, filter));
    if commit.ops.is_empty() && !forward_opless {
        FilterOutcome::Drop
    } else {
        FilterOutcome::Pass(Event::Commit(commit))
    }
}

/// Whether the record-type filter keeps `op`. Also what the backfill
/// applies to each record of a snapshot, so a repo's backfilled records
/// and its live records are selected by the same rule.
pub(crate) fn op_matches_filter(op: &crate::event::Operation, filter: &HashSet<String>) -> bool {
    // Prefer the record body's `$type` — that's authoritative. If
    // there's no record (delete op, or a malformed create), fall back
    // to the path's collection prefix.
    if let Some(record) = &op.record
        && let Some(t) = record.get("$type").and_then(|v| v.as_str())
    {
        return filter.contains(t);
    }
    // Path format: `{collection}/{rkey}`. We never see delete ops
    // without a `/`, but `split_once` guards us anyway.
    let collection = op.path.split_once('/').map(|(c, _)| c).unwrap_or(&op.path);
    filter.contains(collection)
}

/// Options for the spawned router task.
#[derive(Debug, Clone)]
pub struct RouterOptions {
    /// Allow-list of NSIDs. Empty = pass everything.
    pub record_types: Vec<String>,
    /// `filter.forward_opless_commits`.
    pub forward_opless_commits: bool,
    /// `repos.mode = "tracked"`: the set of tracked DIDs. Events for any
    /// other DID are dropped (as skips) before the record-type filter.
    /// `None` in `all` mode.
    pub tracked: Option<TrackedSet>,
}

/// Counters surfaced on shutdown.
#[derive(Debug, Default, Clone, Copy)]
pub struct RouterStats {
    pub events_in: u64,
    pub events_out: u64,
    pub events_dropped: u64,
    /// The part of `events_dropped` that was for untracked DIDs
    /// (tracked mode).
    pub untracked_dropped: u64,
}

/// Whether tracked mode drops `event`: a tracked set is in use, the
/// event names a DID (`repo` on a commit, `did` on everything else that
/// comes off a frame), and the DID is not in the set. The lookup takes
/// no lock.
pub fn is_untracked(event: &Event, tracked: Option<&TrackedSet>) -> bool {
    match (tracked, event.did()) {
        (Some(tracked), Some(did)) => !tracked.contains(did),
        _ => false,
    }
}

pub struct RouterHandle {
    pub(crate) task: JoinHandle<RouterStats>,
    shutdown_tx: watch::Sender<bool>,
}

impl RouterHandle {
    /// Signal shutdown, await the task, return cumulative stats.
    pub async fn shutdown(self) -> RouterStats {
        let _ = self.shutdown_tx.send(true);
        self.task.await.unwrap_or_default()
    }
}

/// Spawn the router task. Reads [`PublishOp`]s from `input`, applies
/// the filter to the event variant, and forwards survivors to
/// `output`. Skip-advance ops pass through unchanged — they're not
/// record-bearing (Phase 8.5 review finding 1.1).
///
/// The task exits when:
/// - `input` closes (decoder has exited and drained) — the normal
///   shutdown path via §3 ordering.
/// - `shutdown_tx` flips — caller-initiated early stop.
/// - `output` is closed — the publisher has gone away; no point
///   continuing.
pub fn spawn(
    opts: RouterOptions,
    mut input: mpsc::Receiver<PublishOp>,
    output: mpsc::Sender<PublishOp>,
) -> RouterHandle {
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let filter: HashSet<String> = opts.record_types.into_iter().collect();
    let forward_opless = opts.forward_opless_commits;
    let tracked = opts.tracked;

    let task = crate::spawn_instrumented("router", async move {
        let mut stats = RouterStats::default();

        loop {
            // Same drain-first ordering as the publisher (see
            // publisher.rs for the rationale): pending events are
            // processed before an explicit shutdown signal is honoured.
            tokio::select! {
                biased;
                recv = input.recv() => {
                    let Some(op) = recv else {
                        debug!(?stats, "router: input channel closed");
                        break;
                    };
                    stats.events_in += 1;
                    let (event, seq, proof) = match op {
                        PublishOp::Publish(event, seq) => (event, seq, None),
                        PublishOp::Verify(event, seq, proof) => (event, seq, Some(proof)),
                        // Skip-advances and resume markers pass through
                        // untouched; they carry no record body. The
                        // rest are made by the stages after the router;
                        // none of them arrives here, and one that ever
                        // does is passed on untouched.
                        other => {
                            if output.send(other).await.is_err() {
                                debug!("router: output channel closed");
                                break;
                            }
                            stats.events_out += 1;
                            continue;
                        }
                    };
                    // Tracked mode: an event for a DID outside the
                    // tracked set goes no further. This runs before the
                    // record-type filter (and before any later stage),
                    // and the skip moves the cursor past the frame
                    // exactly as a filtered commit does.
                    let forwarded = if is_untracked(&event, tracked.as_ref()) {
                        stats.events_dropped += 1;
                        stats.untracked_dropped += 1;
                        Some(PublishOp::Skip {
                            relay: event.relay().to_string(),
                            seq,
                        })
                    } else {
                        // Kept for the skip below; only needed when a
                        // filter can drop the event.
                        let relay = (!filter.is_empty()).then(|| event.relay().to_string());
                        match filter_event_with(event, &filter, forward_opless) {
                            FilterOutcome::Pass(ev) => Some(match proof {
                                Some(proof) => PublishOp::Verify(ev, seq, proof),
                                None => PublishOp::Publish(ev, seq),
                            }),
                            FilterOutcome::Drop => {
                                stats.events_dropped += 1;
                                // Move the cursor past the dropped
                                // commit, in order, as for `#sync`.
                                relay.map(|relay| PublishOp::Skip { relay, seq })
                            }
                        }
                    };
                    if let Some(op) = forwarded {
                        if output.send(op).await.is_err() {
                            debug!("router: output channel closed");
                            break;
                        }
                        stats.events_out += 1;
                    }
                }
                _ = shutdown_rx.changed() => {
                    debug!(?stats, "router: shutdown signalled with empty channel");
                    break;
                }
            }
        }

        stats
    });

    RouterHandle { task, shutdown_tx }
}

#[cfg(test)]
mod tests {
    use super::*;

    use serde_json::json;

    use crate::event::{
        AccountEvent, CommitEvent, HandleEvent, IdentityEvent, Operation, TombstoneEvent,
    };

    fn commit(ops: Vec<Operation>) -> Event {
        Event::Commit(CommitEvent {
            repo: "did:plc:abc".into(),
            commit: "bafycommit".into(),
            rev: "3k2la".into(),
            since: None,
            ops,
            time: "2026-04-19T00:00:00.000Z".into(),
            relay: "ws://test".into(),
        })
    }

    fn op_with_type(t: &str, action: &str) -> Operation {
        Operation {
            action: action.into(),
            path: format!("{t}/abc123"),
            cid: Some("bafy".into()),
            record: Some(json!({"$type": t, "text": "hi"})),
        }
    }

    fn delete_op(collection: &str) -> Operation {
        Operation {
            action: "delete".into(),
            path: format!("{collection}/xyz"),
            cid: None,
            record: None,
        }
    }

    fn filter(nsids: &[&str]) -> HashSet<String> {
        nsids.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn empty_filter_passes_everything() {
        let f = HashSet::new();
        let ev = commit(vec![op_with_type("app.bsky.feed.post", "create")]);
        assert!(matches!(filter_event(ev, &f), FilterOutcome::Pass(_)));
    }

    #[test]
    fn filter_retains_only_matching_ops_on_a_commit() {
        let f = filter(&["app.bsky.feed.post"]);
        let ev = commit(vec![
            op_with_type("app.bsky.feed.post", "create"),
            op_with_type("app.bsky.feed.like", "create"),
            op_with_type("app.bsky.graph.follow", "create"),
        ]);
        match filter_event(ev, &f) {
            FilterOutcome::Pass(Event::Commit(c)) => {
                assert_eq!(c.ops.len(), 1);
                assert_eq!(
                    c.ops[0].record.as_ref().unwrap()["$type"],
                    "app.bsky.feed.post"
                );
            }
            other => panic!("wrong outcome: {other:?}"),
        }
    }

    #[test]
    fn commit_with_all_ops_filtered_is_dropped() {
        let f = filter(&["app.bsky.feed.post"]);
        let ev = commit(vec![
            op_with_type("app.bsky.feed.like", "create"),
            op_with_type("app.bsky.graph.follow", "create"),
        ]);
        assert!(matches!(filter_event(ev, &f), FilterOutcome::Drop));
    }

    #[test]
    fn delete_ops_match_by_collection_prefix() {
        let f = filter(&["app.bsky.feed.post"]);
        let ev = commit(vec![delete_op("app.bsky.feed.post")]);
        match filter_event(ev, &f) {
            FilterOutcome::Pass(Event::Commit(c)) => {
                assert_eq!(c.ops.len(), 1);
                assert_eq!(c.ops[0].action, "delete");
            }
            other => panic!("delete should pass through: {other:?}"),
        }

        let f2 = filter(&["app.bsky.feed.like"]);
        let ev2 = commit(vec![delete_op("app.bsky.feed.post")]);
        assert!(matches!(filter_event(ev2, &f2), FilterOutcome::Drop));
    }

    #[test]
    fn identity_events_always_pass_regardless_of_filter() {
        let f = filter(&["app.bsky.feed.post"]);
        let ev = Event::Identity(IdentityEvent {
            did: "did:plc:x".into(),
            handle: Some("alice.test".into()),
            relay: "ws://t".into(),
        });
        assert!(matches!(filter_event(ev, &f), FilterOutcome::Pass(_)));
    }

    #[test]
    fn account_events_always_pass_regardless_of_filter() {
        let f = filter(&["app.bsky.feed.post"]);
        let ev = Event::Account(AccountEvent {
            did: "did:plc:x".into(),
            active: false,
            status: Some("deactivated".into()),
            relay: "ws://t".into(),
        });
        assert!(matches!(filter_event(ev, &f), FilterOutcome::Pass(_)));
    }

    #[test]
    fn handle_and_tombstone_events_always_pass_regardless_of_filter() {
        let f = filter(&["app.bsky.feed.post"]);
        assert!(matches!(
            filter_event(
                Event::Handle(HandleEvent {
                    did: "did:plc:x".into(),
                    handle: "x.test".into(),
                    relay: "ws://t".into(),
                }),
                &f,
            ),
            FilterOutcome::Pass(_)
        ));
        assert!(matches!(
            filter_event(
                Event::Tombstone(TombstoneEvent {
                    did: "did:plc:x".into(),
                    relay: "ws://t".into(),
                }),
                &f,
            ),
            FilterOutcome::Pass(_)
        ));
    }

    #[test]
    fn unknown_type_is_dropped_when_filter_is_nonempty_and_no_match() {
        // Unknown `$type` with record present but type not in filter.
        let f = filter(&["app.bsky.feed.post"]);
        let op = Operation {
            action: "create".into(),
            path: "app.custom.thing/abc".into(),
            cid: Some("bafy".into()),
            record: Some(json!({"$type": "app.custom.thing", "x": 1})),
        };
        assert!(matches!(
            filter_event(commit(vec![op]), &f),
            FilterOutcome::Drop,
        ));
    }

    #[tokio::test]
    async fn spawn_forwards_only_surviving_events() {
        let (in_tx, in_rx) = mpsc::channel::<PublishOp>(16);
        let (out_tx, mut out_rx) = mpsc::channel::<PublishOp>(16);

        let handle = spawn(
            RouterOptions {
                record_types: vec!["app.bsky.feed.post".into()],
                forward_opless_commits: false,
                tracked: None,
            },
            in_rx,
            out_tx,
        );

        // Send 3 events: one passes, one drops (wrong type), one is
        // identity (always passes).
        in_tx
            .send(PublishOp::Publish(
                commit(vec![op_with_type("app.bsky.feed.post", "create")]),
                1,
            ))
            .await
            .unwrap();
        in_tx
            .send(PublishOp::Publish(
                commit(vec![op_with_type("app.bsky.feed.like", "create")]),
                2,
            ))
            .await
            .unwrap();
        in_tx
            .send(PublishOp::Publish(
                Event::Identity(IdentityEvent {
                    did: "did:plc:x".into(),
                    handle: None,
                    relay: "ws://t".into(),
                }),
                3,
            ))
            .await
            .unwrap();

        // Drop the input so the router exits cleanly.
        drop(in_tx);

        let mut seqs = Vec::new();
        let mut skips = Vec::new();
        while let Some(op) = out_rx.recv().await {
            match op {
                PublishOp::Publish(_, seq) => seqs.push(seq),
                PublishOp::Skip { relay, seq } => skips.push((relay, seq)),
                other => panic!("the router never invents {other:?}"),
            }
        }
        assert_eq!(seqs, vec![1, 3]);
        // The dropped commit still moves the cursor, in order.
        assert_eq!(skips, vec![("ws://test".to_string(), 2)]);

        let stats = handle.shutdown().await;
        assert_eq!(stats.events_in, 3);
        assert_eq!(stats.events_out, 3);
        assert_eq!(stats.events_dropped, 1);
    }

    // ─── Tracked mode ──────────────────────────────────────────────

    const TRACKED: &str = "did:plc:tracked";
    const OTHER: &str = "did:plc:other";

    /// One event of every DID-bearing type for `did`.
    fn one_of_each(did: &str) -> Vec<Event> {
        vec![
            Event::Commit(CommitEvent {
                repo: did.into(),
                commit: "bafycommit".into(),
                rev: "3k2la".into(),
                since: None,
                ops: vec![op_with_type("app.bsky.feed.post", "create")],
                time: "2026-04-19T00:00:00.000Z".into(),
                relay: "ws://test".into(),
            }),
            Event::Sync(crate::event::SyncEvent {
                did: did.into(),
                rev: "3k2la".into(),
                time: None,
                relay: "ws://test".into(),
            }),
            Event::Identity(IdentityEvent {
                did: did.into(),
                handle: None,
                relay: "ws://test".into(),
            }),
            Event::Account(AccountEvent {
                did: did.into(),
                active: true,
                status: None,
                relay: "ws://test".into(),
            }),
            Event::Handle(HandleEvent {
                did: did.into(),
                handle: "x.test".into(),
                relay: "ws://test".into(),
            }),
            Event::Tombstone(TombstoneEvent {
                did: did.into(),
                relay: "ws://test".into(),
            }),
        ]
    }

    #[test]
    fn every_event_type_carries_its_did_for_the_tracked_check() {
        let set = TrackedSet::of(&[TRACKED]);
        for event in one_of_each(TRACKED) {
            assert_eq!(event.did(), Some(TRACKED), "{}", event.type_name());
            assert!(!is_untracked(&event, Some(&set)), "{}", event.type_name());
        }
        for event in one_of_each(OTHER) {
            assert!(is_untracked(&event, Some(&set)), "{}", event.type_name());
            // `all` mode: no set, nothing is untracked.
            assert!(!is_untracked(&event, None));
        }
    }

    /// Tracked mode end to end through the task: every event type for
    /// an untracked DID becomes a skip carrying its own relay and seq,
    /// in order, and the tracked DID's events pass.
    #[tokio::test]
    async fn tracked_mode_turns_untracked_events_into_skips_in_order() {
        let (in_tx, in_rx) = mpsc::channel::<PublishOp>(64);
        let (out_tx, mut out_rx) = mpsc::channel::<PublishOp>(64);
        let handle = spawn(
            RouterOptions {
                record_types: vec![],
                forward_opless_commits: false,
                tracked: Some(TrackedSet::of(&[TRACKED])),
            },
            in_rx,
            out_tx,
        );
        // Interleave: other, tracked, other, tracked, …
        let mut seq = 0u64;
        for (other, tracked) in one_of_each(OTHER).into_iter().zip(one_of_each(TRACKED)) {
            seq += 1;
            in_tx.send(PublishOp::Publish(other, seq)).await.unwrap();
            seq += 1;
            in_tx.send(PublishOp::Publish(tracked, seq)).await.unwrap();
        }
        drop(in_tx);

        let mut out = Vec::new();
        while let Some(op) = out_rx.recv().await {
            out.push(match op {
                PublishOp::Publish(event, seq) => {
                    assert_eq!(event.did(), Some(TRACKED));
                    ("publish", seq)
                }
                PublishOp::Skip { relay, seq } => {
                    assert_eq!(relay, "ws://test");
                    ("skip", seq)
                }
                other => panic!("the router never invents {other:?}"),
            });
        }
        let expected: Vec<(&str, u64)> = (1..=12u64)
            .map(|seq| (if seq % 2 == 1 { "skip" } else { "publish" }, seq))
            .collect();
        assert_eq!(out, expected);

        let stats = handle.shutdown().await;
        assert_eq!(stats.events_in, 12);
        assert_eq!(
            stats.events_out, 12,
            "one item out per item in: the cursor moves"
        );
        assert_eq!(stats.untracked_dropped, 6);
        assert_eq!(stats.events_dropped, 6);
    }

    /// The DID check comes before the record-type filter and is counted
    /// apart from it: an untracked commit is dropped for its DID even
    /// when its record type matches, and a tracked commit still goes
    /// through the filter.
    #[tokio::test]
    async fn tracked_check_runs_before_the_record_type_filter() {
        let (in_tx, in_rx) = mpsc::channel::<PublishOp>(16);
        let (out_tx, mut out_rx) = mpsc::channel::<PublishOp>(16);
        let handle = spawn(
            RouterOptions {
                record_types: vec!["app.bsky.feed.post".into()],
                forward_opless_commits: true,
                tracked: Some(TrackedSet::of(&["did:plc:abc"])),
            },
            in_rx,
            out_tx,
        );
        let untracked = |ops| {
            let Event::Commit(mut c) = commit(ops) else {
                unreachable!()
            };
            c.repo = OTHER.into();
            Event::Commit(c)
        };
        // Untracked, type matches the filter.
        in_tx
            .send(PublishOp::Publish(
                untracked(vec![op_with_type("app.bsky.feed.post", "create")]),
                1,
            ))
            .await
            .unwrap();
        // Untracked, type does not match: with forward_opless_commits
        // the filter alone would forward it as an op-less commit.
        in_tx
            .send(PublishOp::Publish(
                untracked(vec![op_with_type("app.bsky.feed.like", "create")]),
                2,
            ))
            .await
            .unwrap();
        // Tracked (`commit()` uses did:plc:abc), one op of each kind.
        in_tx
            .send(PublishOp::Publish(
                commit(vec![
                    op_with_type("app.bsky.feed.post", "create"),
                    op_with_type("app.bsky.feed.like", "create"),
                ]),
                3,
            ))
            .await
            .unwrap();
        drop(in_tx);

        assert!(matches!(
            out_rx.recv().await,
            Some(PublishOp::Skip { seq: 1, .. })
        ));
        assert!(
            matches!(out_rx.recv().await, Some(PublishOp::Skip { seq: 2, .. })),
            "an untracked commit must not come out as an op-less commit"
        );
        match out_rx.recv().await {
            Some(PublishOp::Publish(Event::Commit(c), 3)) => assert_eq!(c.ops.len(), 1),
            other => panic!("expected the filtered tracked commit, got {other:?}"),
        }
        assert!(out_rx.recv().await.is_none());
        let stats = handle.shutdown().await;
        assert_eq!(stats.untracked_dropped, 2);
        assert_eq!(stats.events_dropped, 2);
    }

    #[test]
    fn opless_forwarding_keeps_a_fully_filtered_commit_with_no_ops() {
        let mut f = HashSet::new();
        f.insert("app.bsky.feed.post".to_string());
        let ev = commit(vec![op_with_type("app.bsky.feed.like", "create")]);
        match filter_event_with(ev, &f, true) {
            FilterOutcome::Pass(Event::Commit(c)) => {
                assert!(c.ops.is_empty());
                assert_eq!(c.relay, "ws://test");
            }
            other => panic!("expected an op-less commit, got {other:?}"),
        }
    }

    #[test]
    fn opless_forwarding_still_filters_ops_of_partly_matching_commits() {
        let mut f = HashSet::new();
        f.insert("app.bsky.feed.post".to_string());
        let ev = commit(vec![
            op_with_type("app.bsky.feed.post", "create"),
            op_with_type("app.bsky.feed.like", "create"),
        ]);
        match filter_event_with(ev, &f, true) {
            FilterOutcome::Pass(Event::Commit(c)) => {
                assert_eq!(c.ops.len(), 1);
                assert!(c.ops[0].path.starts_with("app.bsky.feed.post/"));
            }
            other => panic!("expected the post op to survive, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn spawn_forwards_opless_commit_instead_of_skip_when_enabled() {
        let (in_tx, in_rx) = mpsc::channel::<PublishOp>(16);
        let (out_tx, mut out_rx) = mpsc::channel::<PublishOp>(16);
        let handle = spawn(
            RouterOptions {
                record_types: vec!["app.bsky.feed.post".into()],
                forward_opless_commits: true,
                tracked: None,
            },
            in_rx,
            out_tx,
        );
        in_tx
            .send(PublishOp::Publish(
                commit(vec![op_with_type("app.bsky.feed.like", "create")]),
                9,
            ))
            .await
            .unwrap();
        drop(in_tx);

        let op = out_rx.recv().await.expect("one op forwarded");
        match op {
            PublishOp::Publish(Event::Commit(c), 9) => assert!(c.ops.is_empty()),
            other => panic!("expected op-less commit at seq 9, got {other:?}"),
        }
        assert!(out_rx.recv().await.is_none());
        let stats = handle.shutdown().await;
        assert_eq!(stats.events_dropped, 0);
    }
}
