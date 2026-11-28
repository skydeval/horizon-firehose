//! Tests for the backfill: repos built with proto-blue's MST and CAR
//! writer, served by a local mock PDS over real HTTP, fetched by the
//! real workers, and (in the end-to-end tests) published through the
//! real gate and publisher into the in-memory backend.

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use proto_blue_crypto::{Keypair, P256Keypair, Signer};
use proto_blue_lex_data::{Cid, LexValue};
use proto_blue_repo::mst::{NodeData, TreeEntry, serialize_node_data};
use proto_blue_repo::{
    BlockMap, MstNode, SignedCommit, UnsignedCommit, blocks_to_car, sign_commit,
};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::timeout;

use crate::backend::{FailMode, InMemoryBackend};
use crate::backfill::{
    self, BackfillCounters, BackfillOptions, MST_MAX_DEPTH, SnapshotError, SnapshotParams,
    SnapshotSummary, WorkerContext, WorkersHandle, build_snapshot,
};
use crate::config::{OversizePolicy, VerifyMode};
use crate::cursor::Cursors;
use crate::event::{Capabilities, CommitEvent, Event, IdentityEvent, Operation};
use crate::fetch_guard::{self, FetchPolicy};
use crate::gate::{self, BackfillWiring, GateHandle, GateOptions, Job};
use crate::identity::{Identity, RepoResolver, ResolveError, ResolvedRepo};
use crate::metrics::Metrics;
use crate::publisher::{
    self, BackfillEntry, BackfillInput, BackfillOp, PublishOp, PublisherHandle, PublisherOptions,
};
use crate::repos::{FailureKind, RepoCommand, RepoRow, RepoState, Repos, command_channel};
use crate::router::{FilterOutcome, filter_event};
use crate::store::Store;

const DID: &str = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa";
const OTHER: &str = "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb";
const RELAY: &str = "wss://relay.test";
const REV: &str = "3kmmmmmmmmmmm";
const TIME: &str = "2026-11-27T00:00:00.000Z";
const WAIT: Duration = Duration::from_secs(10);

// ─── Building repos ────────────────────────────────────────────────

fn record(kind: Option<&str>, text: &str) -> LexValue {
    let mut map = std::collections::BTreeMap::new();
    if let Some(kind) = kind {
        map.insert("$type".to_string(), LexValue::String(kind.into()));
    }
    map.insert("text".to_string(), LexValue::String(text.into()));
    LexValue::Map(map)
}

fn posts(count: usize, text_len: usize) -> Vec<(String, LexValue)> {
    (0..count)
        .map(|n| {
            (
                format!("app.bsky.feed.post/3kpost{n:06}"),
                record(
                    Some("app.bsky.feed.post"),
                    &format!("{n:06}{}", "x".repeat(text_len)),
                ),
            )
        })
        .collect()
}

struct Built {
    car: Vec<u8>,
    commit: String,
}

/// A repo CAR: records, their MST, and a commit at `rev`. Signed with
/// `signer`, or carrying a signature of zeroes. `tweak` can remove or
/// replace blocks before the CAR is written.
fn build_repo(
    did: &str,
    rev: &str,
    records: &[(String, LexValue)],
    signer: Option<&dyn Signer>,
    tweak: impl FnOnce(&mut BlockMap, &[(String, Cid)]),
) -> Built {
    let mut mst = MstNode::empty();
    let mut blocks = BlockMap::new();
    let mut cids = Vec::new();
    for (key, value) in records {
        let cid = blocks.add_value(value).unwrap();
        mst = mst.add(key, cid.clone()).unwrap();
        cids.push((key.clone(), cid));
    }
    let (root, mst_blocks) = mst.get_all_blocks().unwrap();
    blocks.add_map(&mst_blocks);
    tweak(&mut blocks, &cids);
    finish_repo(did, rev, root, blocks, signer)
}

fn finish_repo(
    did: &str,
    rev: &str,
    data: Cid,
    mut blocks: BlockMap,
    signer: Option<&dyn Signer>,
) -> Built {
    let unsigned = UnsignedCommit::new(did.to_string(), data.clone(), rev.to_string(), None);
    let signed = match signer {
        Some(signer) => sign_commit(&unsigned, signer).unwrap(),
        None => SignedCommit {
            did: did.to_string(),
            version: 3,
            data,
            rev: rev.to_string(),
            prev: None,
            sig: vec![0u8; 64],
        },
    };
    let commit_cid = signed.cid().unwrap();
    blocks.set(commit_cid.clone(), signed.to_cbor().unwrap());
    Built {
        car: blocks_to_car(Some(&commit_cid), &blocks).unwrap(),
        commit: commit_cid.to_string(),
    }
}

fn plain_repo(did: &str, rev: &str, records: &[(String, LexValue)]) -> Built {
    build_repo(did, rev, records, None, |_, _| {})
}

fn options() -> BackfillOptions {
    BackfillOptions {
        max_car_bytes: 64 * 1024 * 1024,
        fetch_timeout: Duration::from_secs(10),
        entry_bytes: 4096,
        max_event_size_bytes: 1 << 20,
        on_oversize: OversizePolicy::SkipWithLog,
        record_types: HashSet::new(),
        verify: VerifyMode::Off,
        cap_field: Capabilities {
            tracked: true,
            backfill: true,
            ..Capabilities::default()
        }
        .field_bytes(),
        // The mock PDS is plain http on loopback.
        fetch_policy: FetchPolicy::ALLOW_PRIVATE,
    }
}

struct Snapshot {
    result: Result<SnapshotSummary, SnapshotError>,
    entries: Vec<BackfillEntry>,
    refreshes: usize,
    metrics: Arc<Metrics>,
}

impl Snapshot {
    fn json(&self) -> Vec<Value> {
        self.entries
            .iter()
            .map(|entry| serde_json::from_slice(&entry.data).unwrap())
            .collect()
    }

    /// `path` of every op, in stream order.
    fn paths(&self) -> Vec<String> {
        self.json()
            .iter()
            .flat_map(|entry| entry["ops"].as_array().unwrap().clone())
            .map(|op| op["path"].as_str().unwrap().to_string())
            .collect()
    }

    fn invalid_detail(&self) -> &str {
        match &self.result {
            Err(SnapshotError::Invalid { reason, detail }) => {
                assert_eq!(*reason, "invalid_repo");
                detail
            }
            other => panic!("expected the repo to be rejected, got {other:?}"),
        }
    }
}

/// Run [`build_snapshot`] on the calling thread (a test thread, with
/// its small stack) and collect what it emits.
fn snapshot(
    car: Vec<u8>,
    opts: BackfillOptions,
    signing_key: Option<String>,
    refreshed_key: Option<String>,
) -> Snapshot {
    let params = SnapshotParams {
        did: DID.to_string(),
        generation: 7,
        time: TIME.to_string(),
        signing_key,
        opts: Arc::new(opts),
    };
    let metrics = Metrics::new();
    let mut entries = Vec::new();
    let mut refreshes = 0;
    let result = build_snapshot(
        car,
        &params,
        &mut || {
            refreshes += 1;
            refreshed_key.clone()
        },
        &mut |entry| {
            entries.push(entry);
            true
        },
        &metrics,
    );
    Snapshot {
        result,
        entries,
        refreshes,
        metrics,
    }
}

// ─── Snapshot: chunking and format ─────────────────────────────────

/// Entries of at most `backfill_entry_bytes`, numbered from 0
/// with no gap, `last` on the final one only, every record exactly
/// once, in MST key order.
#[test]
fn records_are_packed_into_byte_bounded_chunks_with_gen_chunk_and_last() {
    let records = posts(60, 300);
    let built = plain_repo(DID, REV, &records);
    let opts = options();
    let limit = opts.entry_bytes as usize;
    let snap = snapshot(built.car, opts, None, None);
    let summary = snap.result.clone().unwrap();

    assert!(snap.entries.len() > 5, "the repo needs several chunks");
    let entries = snap.json();
    for (i, (entry, raw)) in entries.iter().zip(&snap.entries).enumerate() {
        assert!(
            raw.data.len() <= limit,
            "chunk {i} is {} bytes, over the {limit} limit",
            raw.data.len()
        );
        assert_eq!(entry["chunk"], i as u64, "chunks are contiguous from 0");
        assert_eq!(raw.chunk, i as u64);
        assert_eq!(entry["gen"], 7);
        assert_eq!(raw.generation, 7);
        assert_eq!(entry["last"], i == entries.len() - 1);
        assert_eq!(entry["repo"], DID);
        assert_eq!(entry["rev"], REV);
        assert_eq!(entry["commit"], built.commit);
        assert_eq!(entry["time"], TIME);
        assert_eq!(entry["live"], false);
        assert_eq!(entry["_relay"], Value::Null);
        assert_eq!(
            entry["_cap"],
            json!({"v": 1, "caps": ["tracked", "backfill"]})
        );
        assert!(!entry["ops"].as_array().unwrap().is_empty());
    }
    // The chunks are not needlessly small: all but the last are more
    // than half full.
    for raw in &snap.entries[..snap.entries.len() - 1] {
        assert!(raw.data.len() > limit / 2, "{} bytes", raw.data.len());
    }

    let mut expected: Vec<String> = records.iter().map(|(key, _)| key.clone()).collect();
    expected.sort();
    assert_eq!(snap.paths(), expected, "every record once, in key order");
    let first_op = &entries[0]["ops"][0];
    assert_eq!(first_op["action"], "create");
    assert_eq!(first_op["collection"], "app.bsky.feed.post");
    assert_eq!(first_op["rkey"], "3kpost000000");
    assert_eq!(first_op["record"]["$type"], "app.bsky.feed.post");
    assert!(first_op["cid"].as_str().unwrap().starts_with("baf"));

    // Field order of the envelope, as documented.
    let text = String::from_utf8(snap.entries[0].data.clone()).unwrap();
    assert!(
        text.starts_with(&format!(
            r#"{{"repo":"{DID}","commit":"{}","rev":"{REV}","gen":7,"chunk":0,"last":false,"ops":["#,
            built.commit
        )),
        "{}",
        &text[..200]
    );
    assert!(
        text.ends_with(
            r#"],"time":"2026-11-27T00:00:00.000Z","live":false,"_relay":null,"_cap":{"caps":["tracked","backfill"],"v":1}}"#
        ),
        "{}",
        &text[text.len() - 150..]
    );

    assert_eq!(summary.records, 60);
    assert_eq!(summary.chunks, snap.entries.len() as u64);
    assert_eq!(summary.rev, REV);
    assert_eq!(summary.commit, built.commit);
    assert_eq!(
        (
            summary.missing_records,
            summary.bad_records,
            summary.oversize_records
        ),
        (0, 0, 0)
    );
    assert_eq!(snap.refreshes, 0, "nothing is verified with verify off");
}

#[test]
fn an_empty_repo_is_one_entry_with_no_ops_and_last_true() {
    let built = plain_repo(DID, REV, &[]);
    let snap = snapshot(built.car, options(), None, None);
    let entries = snap.json();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0]["ops"], json!([]));
    assert_eq!(entries[0]["last"], true);
    assert_eq!(entries[0]["chunk"], 0);
    assert_eq!(entries[0]["rev"], REV);
    assert_eq!(snap.result.unwrap().records, 0);
}

/// A record larger than `backfill_entry_bytes` but within the event
/// size limit is published, alone in its entry. One that is over the
/// event size limit even alone follows `on_oversize`.
#[test]
fn an_oversize_record_follows_on_oversize_and_numbering_stays_contiguous() {
    let mut records = posts(6, 300);
    // Sorts between the posts' keys.
    records.push((
        "app.bsky.feed.post/3kpost000002x".to_string(),
        record(Some("app.bsky.feed.post"), &"L".repeat(6_000)),
    ));
    records.push((
        "app.bsky.feed.post/3kpost000004x".to_string(),
        record(Some("app.bsky.feed.post"), &"H".repeat(40_000)),
    ));
    let mut expected: Vec<String> = records.iter().map(|(key, _)| key.clone()).collect();
    expected.sort();

    // skip_with_log: the huge record is dropped and counted; the large
    // one gets an entry of its own, over the target size.
    let opts = BackfillOptions {
        max_event_size_bytes: 20_000,
        ..options()
    };
    let snap = snapshot(plain_repo(DID, REV, &records).car, opts, None, None);
    let summary = snap.result.clone().unwrap();
    assert_eq!(summary.oversize_records, 1);
    assert_eq!(summary.records, 7);
    assert_eq!(
        snap.metrics.oversize_events_total.load(Ordering::Relaxed),
        1
    );
    let without_huge: Vec<String> = expected
        .iter()
        .filter(|key| !key.ends_with("4x"))
        .cloned()
        .collect();
    assert_eq!(snap.paths(), without_huge);
    let entries = snap.json();
    for (i, entry) in entries.iter().enumerate() {
        assert_eq!(
            entry["chunk"], i as u64,
            "no gap where the record was dropped"
        );
        assert_eq!(entry["last"], i == entries.len() - 1);
    }
    let large: Vec<&BackfillEntry> = snap
        .entries
        .iter()
        .filter(|entry| entry.data.len() > 4096)
        .collect();
    assert_eq!(large.len(), 1, "one entry is over the target size");
    assert!(large[0].data.len() <= 20_000);
    let large: Value = serde_json::from_slice(&large[0].data).unwrap();
    assert_eq!(large["ops"].as_array().unwrap().len(), 1, "and it is alone");

    // fail_hard: the record is sent, alone, over the limit; the
    // publisher's oversize check then stops the process.
    let opts = BackfillOptions {
        max_event_size_bytes: 20_000,
        on_oversize: OversizePolicy::FailHard,
        ..options()
    };
    let snap = snapshot(plain_repo(DID, REV, &records).car, opts, None, None);
    assert_eq!(snap.result.clone().unwrap().oversize_records, 0);
    assert_eq!(snap.paths(), expected);
    let over: Vec<Value> = snap
        .entries
        .iter()
        .filter(|entry| entry.data.len() > 20_000)
        .map(|entry| serde_json::from_slice(&entry.data).unwrap())
        .collect();
    assert_eq!(over.len(), 1);
    assert_eq!(over[0]["ops"].as_array().unwrap().len(), 1);
}

// ─── Snapshot: filter parity, missing and bad records ──────────────

/// The backfill keeps exactly the records the router would keep if
/// they arrived as live creates: `$type` when the record has one, the
/// collection of its key otherwise.
#[test]
fn the_record_filter_selects_what_the_router_would_select() {
    let records: Vec<(String, LexValue)> = vec![
        (
            "app.bsky.feed.post/3kaaa".into(),
            record(Some("app.bsky.feed.post"), "a post"),
        ),
        (
            "app.bsky.feed.like/3kbbb".into(),
            record(Some("app.bsky.feed.like"), "a like"),
        ),
        // `$type` disagrees with the collection: `$type` decides.
        (
            "app.bsky.feed.like/3kccc".into(),
            record(Some("app.bsky.feed.post"), "typed as a post"),
        ),
        (
            "app.bsky.feed.post/3kddd".into(),
            record(Some("app.bsky.graph.follow"), "typed as a follow"),
        ),
        // No `$type`: the collection decides.
        (
            "app.bsky.feed.post/3keee".into(),
            record(None, "untyped in posts"),
        ),
        (
            "app.bsky.graph.follow/3kfff".into(),
            record(None, "untyped in follows"),
        ),
    ];
    let filters: [&[&str]; 4] = [
        &[],
        &["app.bsky.feed.post"],
        &["app.bsky.feed.like", "app.bsky.graph.follow"],
        &["com.example.nothing"],
    ];
    for filter in filters {
        let record_types: HashSet<String> = filter.iter().map(|s| s.to_string()).collect();
        let snap = snapshot(
            plain_repo(DID, REV, &records).car,
            BackfillOptions {
                record_types: record_types.clone(),
                ..options()
            },
            None,
            None,
        );
        snap.result.clone().unwrap();

        // The same records as one live commit through the router.
        let ops: Vec<Operation> = records
            .iter()
            .map(|(key, value)| Operation {
                action: "create".into(),
                path: key.clone(),
                cid: Some("bafy".into()),
                record: Some(crate::decoder::lex_to_json(value).unwrap()),
            })
            .collect();
        let live = Event::Commit(CommitEvent {
            repo: DID.into(),
            commit: "bafy".into(),
            rev: REV.into(),
            since: None,
            ops,
            time: TIME.into(),
            relay: RELAY.into(),
        });
        let mut by_router: Vec<String> = match filter_event(live, &record_types) {
            FilterOutcome::Pass(Event::Commit(commit)) => {
                commit.ops.into_iter().map(|op| op.path).collect()
            }
            FilterOutcome::Drop => Vec::new(),
            other => panic!("unexpected {other:?}"),
        };
        by_router.sort();
        assert_eq!(snap.paths(), by_router, "filter {filter:?}");
        if filter.is_empty() {
            assert_eq!(by_router.len(), records.len());
        }
    }
    // A filter that keeps nothing still yields the closing entry.
    let snap = snapshot(
        plain_repo(DID, REV, &records).car,
        BackfillOptions {
            record_types: ["com.example.nothing".to_string()].into(),
            ..options()
        },
        None,
        None,
    );
    let entries = snap.json();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0]["last"], true);
}

/// A leaf whose record block is absent, or cannot be decoded safely,
/// is skipped and counted; the rest of the repo is published.
#[test]
fn missing_and_undecodable_record_blocks_are_skipped_and_counted() {
    let mut records = posts(5, 20);
    // A record nested deeper than the decoder allows.
    let mut deep = LexValue::String("bottom".into());
    for _ in 0..200 {
        deep = LexValue::Array(vec![deep]);
    }
    records.push(("app.bsky.feed.post/3kzdeep".to_string(), deep));
    records.push((
        "app.bsky.feed.like/3kzlike".to_string(),
        record(Some("app.bsky.feed.like"), "a like"),
    ));

    let build = || {
        build_repo(DID, REV, &records, None, |blocks, cids| {
            // Drop one post's block and the like's block.
            for (key, cid) in cids {
                if key.ends_with("3kpost000001") || key.ends_with("3kzlike") {
                    blocks.delete(cid);
                }
            }
        })
        .car
    };
    let snap = snapshot(build(), options(), None, None);
    let summary = snap.result.clone().unwrap();
    assert_eq!(summary.missing_records, 2);
    assert_eq!(summary.bad_records, 1);
    assert_eq!(summary.records, 4);
    let paths = snap.paths();
    assert_eq!(paths.len(), 4);
    assert!(paths.iter().all(|p| p.contains("3kpost")));
    assert!(!paths.iter().any(|p| p.ends_with("3kpost000001")));

    // A missing record the filter would not have kept is not counted.
    let snap = snapshot(
        build(),
        BackfillOptions {
            record_types: ["app.bsky.feed.post".to_string()].into(),
            ..options()
        },
        None,
        None,
    );
    assert_eq!(snap.result.unwrap().missing_records, 1);
}

// ─── Snapshot: hostile input ───────────────────────────────────────

/// A chain of `nodes` MST nodes, each the left child of the next.
fn chain_repo(nodes: usize) -> Vec<u8> {
    let mut blocks = BlockMap::new();
    let mut top = blocks
        .add_value(&serialize_node_data(&NodeData {
            left: None,
            entries: Vec::new(),
        }))
        .unwrap();
    for _ in 1..nodes {
        top = blocks
            .add_value(&serialize_node_data(&NodeData {
                left: Some(top),
                entries: Vec::new(),
            }))
            .unwrap();
    }
    finish_repo(DID, REV, top, blocks, None).car
}

/// A CAR whose MST is a 100,000-node chain. proto-blue would
/// recurse once per node; this runs on a test thread's 2 MiB stack, so
/// it only passes if the chain is rejected before any recursive load.
#[test]
fn a_car_whose_mst_is_a_100000_node_chain_is_rejected_without_a_crash() {
    let snap = snapshot(chain_repo(100_000), options(), None, None);
    let detail = snap.invalid_detail();
    assert!(detail.contains("deeper than 64"), "{detail}");
    assert!(snap.entries.is_empty(), "nothing is published");
}

#[test]
fn the_mst_depth_limit_is_exactly_64_levels() {
    let at_limit = snapshot(chain_repo(MST_MAX_DEPTH), options(), None, None);
    assert_eq!(at_limit.result.unwrap().records, 0);
    assert_eq!(at_limit.entries.len(), 1, "an empty snapshot is published");

    let over = snapshot(chain_repo(MST_MAX_DEPTH + 1), options(), None, None);
    assert!(over.invalid_detail().contains("deeper than 64"));
    assert!(over.entries.is_empty());
}

/// A forged tree that uses one child twice at every level is 40 blocks
/// but 2^40 node visits for a loader that follows every pointer.
#[test]
fn an_mst_that_reuses_a_node_is_rejected_instead_of_walked_exponentially() {
    let mut blocks = BlockMap::new();
    let value = blocks.add_value(&record(None, "v")).unwrap();
    let mut top = blocks
        .add_value(&serialize_node_data(&NodeData {
            left: None,
            entries: Vec::new(),
        }))
        .unwrap();
    for level in 0..40 {
        top = blocks
            .add_value(&serialize_node_data(&NodeData {
                left: Some(top.clone()),
                entries: vec![TreeEntry {
                    prefix_len: 0,
                    key_suffix: format!("c/k{level:02}").into_bytes(),
                    value: value.clone(),
                    tree: Some(top),
                }],
            }))
            .unwrap();
    }
    let car = finish_repo(DID, REV, top, blocks, None).car;
    let started = std::time::Instant::now();
    let snap = snapshot(car, options(), None, None);
    let detail = snap.invalid_detail();
    assert!(detail.contains("more than once"), "{detail}");
    assert!(started.elapsed() < Duration::from_secs(5));
}

/// The CAR header is decoded by a recursive decoder too.
#[test]
fn a_deeply_nested_car_header_is_rejected_without_a_crash() {
    // 100,000 nested one-element arrays around a zero.
    let mut header = vec![0x81u8; 100_000];
    header.push(0x00);
    let mut car = Vec::new();
    let mut len = header.len() as u64;
    loop {
        let byte = (len & 0x7F) as u8;
        len >>= 7;
        if len == 0 {
            car.push(byte);
            break;
        }
        car.push(byte | 0x80);
    }
    car.extend_from_slice(&header);
    let snap = snapshot(car, options(), None, None);
    assert!(snap.invalid_detail().contains("CAR header"));

    for garbage in [Vec::new(), vec![0xFF; 12], vec![0x05, 0xA0]] {
        let snap = snapshot(garbage, options(), None, None);
        snap.invalid_detail();
        assert!(snap.entries.is_empty());
    }
}

#[test]
fn a_repo_that_belongs_to_another_did_is_rejected() {
    let built = plain_repo(OTHER, REV, &posts(3, 20));
    let snap = snapshot(built.car, options(), None, None);
    let detail = snap.invalid_detail();
    assert!(detail.contains("DID mismatch"), "{detail}");
    assert!(snap.entries.is_empty());
}

// ─── Snapshot: signatures ──────────────────────────────────────────

#[test]
fn the_commit_signature_is_checked_unless_verification_is_off() {
    let key = P256Keypair::generate();
    let other = P256Keypair::generate();
    let records = posts(3, 20);
    let signed = || build_repo(DID, REV, &records, Some(&key), |_, _| {}).car;
    let unsigned = || plain_repo(DID, REV, &records).car;
    let with = |verify| BackfillOptions {
        verify,
        ..options()
    };

    // A genuine signature passes in both modes, with no refresh.
    for verify in [VerifyMode::Drop, VerifyMode::Warn] {
        let snap = snapshot(signed(), with(verify), Some(key.did()), None);
        let summary = snap.result.clone().unwrap();
        assert!(!summary.signature_failed);
        assert_eq!(summary.records, 3);
        assert_eq!(snap.refreshes, 0);
    }

    // drop: a bad signature publishes nothing.
    for (car, known_key) in [
        (unsigned(), Some(key.did())),
        (signed(), Some(other.did())),
        (signed(), None),
    ] {
        let snap = snapshot(car, with(VerifyMode::Drop), known_key, Some(other.did()));
        let detail = snap.invalid_detail();
        assert!(detail.contains("signature"), "{detail}");
        assert!(snap.entries.is_empty(), "nothing is published");
        assert_eq!(snap.refreshes, 1, "the key was fetched again, once");
    }

    // The account rotated its key: the cached key fails, the freshly
    // fetched one verifies, and the snapshot passes.
    let snap = snapshot(
        signed(),
        with(VerifyMode::Drop),
        Some(other.did()),
        Some(key.did()),
    );
    assert!(!snap.result.clone().unwrap().signature_failed);
    assert_eq!(snap.refreshes, 1);
    assert_eq!(snap.paths().len(), 3);

    // warn: a bad signature still publishes the whole snapshot, and
    // says so.
    let snap = snapshot(unsigned(), with(VerifyMode::Warn), Some(key.did()), None);
    let summary = snap.result.clone().unwrap();
    assert!(summary.signature_failed);
    assert_eq!(snap.paths().len(), 3);
    assert_eq!(snap.json().last().unwrap()["last"], true);

    // off: not looked at.
    let snap = snapshot(unsigned(), with(VerifyMode::Off), None, None);
    assert!(!snap.result.unwrap().signature_failed);
    assert_eq!(snap.refreshes, 0);
}

// ─── Mock PDS ──────────────────────────────────────────────────────

#[derive(Clone)]
enum Reply {
    Car(Vec<u8>),
    Error(u16, Value),
    /// A chunked body of `chunks` × `chunk_bytes` zero bytes.
    Stream {
        chunk_bytes: usize,
        chunks: usize,
    },
    /// Never answers.
    Hang,
}

struct Pds {
    replies: Mutex<HashMap<String, Reply>>,
    hits: AtomicUsize,
    /// Chunks of a `Stream` reply the server was asked for.
    streamed: Arc<AtomicUsize>,
    /// Requests wait while this is `false`.
    open: watch::Sender<bool>,
}

impl Pds {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            replies: Mutex::new(HashMap::new()),
            hits: AtomicUsize::new(0),
            streamed: Arc::new(AtomicUsize::new(0)),
            open: watch::channel(true).0,
        })
    }

    fn serve(&self, did: &str, reply: Reply) {
        self.replies.lock().unwrap().insert(did.to_string(), reply);
    }

    fn hits(&self) -> usize {
        self.hits.load(Ordering::SeqCst)
    }

    async fn wait_hits(&self, count: usize) {
        let deadline = std::time::Instant::now() + WAIT;
        while self.hits() < count {
            assert!(
                std::time::Instant::now() < deadline,
                "the PDS must be asked {count} times, was asked {}",
                self.hits()
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
}

async fn get_repo(
    State(pds): State<Arc<Pds>>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    pds.hits.fetch_add(1, Ordering::SeqCst);
    let mut open = pds.open.subscribe();
    let _ = open.wait_for(|open| *open).await;
    let did = query.get("did").cloned().unwrap_or_default();
    let reply = pds.replies.lock().unwrap().get(&did).cloned();
    match reply {
        Some(Reply::Car(car)) => (
            [(axum::http::header::CONTENT_TYPE, "application/vnd.ipld.car")],
            car,
        )
            .into_response(),
        Some(Reply::Error(status, body)) => {
            (StatusCode::from_u16(status).unwrap(), axum::Json(body)).into_response()
        }
        Some(Reply::Stream {
            chunk_bytes,
            chunks,
        }) => {
            let streamed = pds.streamed.clone();
            let stream = futures_util::stream::iter((0..chunks).map(move |_| {
                streamed.fetch_add(1, Ordering::SeqCst);
                Ok::<_, std::io::Error>(vec![0u8; chunk_bytes])
            }));
            Body::from_stream(stream).into_response()
        }
        Some(Reply::Hang) => std::future::pending::<Response>().await,
        None => (
            StatusCode::BAD_REQUEST,
            axum::Json(json!({"error": "RepoNotFound", "message": "no such repo"})),
        )
            .into_response(),
    }
}

async fn serve(app: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr: SocketAddr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    format!("http://{addr}")
}

async fn start_pds() -> (Arc<Pds>, String) {
    let pds = Pds::new();
    let app = Router::new()
        .route("/xrpc/com.atproto.sync.getRepo", get(get_repo))
        .with_state(pds.clone());
    let url = serve(app).await;
    (pds, url)
}

/// A server that answers every request with exactly `response`, then
/// closes the connection.
async fn raw_server(response: Vec<u8>) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let response = response.clone();
            tokio::spawn(async move {
                let mut request = [0u8; 2048];
                let _ = socket.read(&mut request).await;
                let _ = socket.write_all(&response).await;
                let _ = socket.shutdown().await;
            });
        }
    });
    format!("http://{addr}")
}

// ─── Test resolver ─────────────────────────────────────────────────

#[derive(Clone, Copy, PartialEq, Eq)]
enum Resolving {
    Ok,
    NotFound,
    Fails,
    Panics,
    /// A refresh never returns.
    RefreshHangs,
}

struct TestResolver {
    pds: Option<String>,
    key: Option<String>,
    mode: Mutex<Resolving>,
    calls: AtomicUsize,
    refreshing: AtomicUsize,
}

impl TestResolver {
    fn new(pds: Option<&str>, key: Option<String>, mode: Resolving) -> Arc<Self> {
        Arc::new(Self {
            pds: pds.map(str::to_string),
            key,
            mode: Mutex::new(mode),
            calls: AtomicUsize::new(0),
            refreshing: AtomicUsize::new(0),
        })
    }

    fn to(pds: &str) -> Arc<Self> {
        Self::new(Some(pds), None, Resolving::Ok)
    }

    fn set(&self, mode: Resolving) {
        *self.mode.lock().unwrap() = mode;
    }
}

impl RepoResolver for TestResolver {
    async fn resolve(&self, _did: &str, refresh: bool) -> Result<ResolvedRepo, ResolveError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let mode = *self.mode.lock().unwrap();
        match mode {
            Resolving::NotFound => return Err(ResolveError::NotFound),
            Resolving::Fails => return Err(ResolveError::Failed("directory down".into())),
            Resolving::Panics => panic!("resolver bug"),
            Resolving::RefreshHangs if refresh => {
                self.refreshing.fetch_add(1, Ordering::SeqCst);
                std::future::pending::<()>().await;
            }
            _ => {}
        }
        Ok(ResolvedRepo {
            pds: self.pds.clone(),
            signing_key: self.key.clone(),
        })
    }

    async fn invalidate(&self, _did: &str) {}
}

// ─── Workers on their own ──────────────────────────────────────────

struct Workers {
    jobs: mpsc::Sender<Job>,
    reports: mpsc::Receiver<RepoCommand>,
    entries: Option<mpsc::Receiver<BackfillOp>>,
    shutdown: watch::Sender<bool>,
    handle: WorkersHandle,
    counters: Arc<BackfillCounters>,
}

fn start_workers(resolver: Arc<TestResolver>, opts: BackfillOptions, count: usize) -> Workers {
    start_workers_on(
        resolver,
        opts,
        count,
        None,
        backfill::http_client(FetchPolicy::ALLOW_PRIVATE).unwrap(),
    )
}

/// Workers with the state store they write their risk markers to, and
/// the HTTP client they fetch with.
fn start_workers_on(
    resolver: Arc<TestResolver>,
    opts: BackfillOptions,
    count: usize,
    store: Option<Arc<Store>>,
    http: reqwest::Client,
) -> Workers {
    let (jobs, jobs_rx) = mpsc::channel(8);
    let (reports_tx, reports) = mpsc::channel(8);
    let (entries_tx, entries) = mpsc::channel(4);
    let (shutdown, shutdown_rx) = watch::channel(false);
    let counters = Arc::new(BackfillCounters::default());
    let handle = backfill::spawn_workers(
        count,
        jobs_rx,
        WorkerContext {
            resolver,
            http,
            opts: Arc::new(opts),
            reports: reports_tx,
            entries: entries_tx,
            shutdown: shutdown_rx,
            counters: counters.clone(),
            metrics: Metrics::new(),
            store,
        },
    );
    Workers {
        jobs,
        reports,
        entries: Some(entries),
        shutdown,
        handle,
        counters,
    }
}

impl Workers {
    /// Dispatch a job; the returned sender cancels it.
    async fn dispatch(&self, did: &str, generation: u64) -> watch::Sender<bool> {
        let (cancel_tx, cancel) = watch::channel(false);
        self.jobs
            .send(Job {
                did: did.to_string(),
                generation,
                cancel,
            })
            .await
            .unwrap();
        cancel_tx
    }

    async fn report(&mut self) -> RepoCommand {
        timeout(WAIT, self.reports.recv())
            .await
            .expect("every job ends with a report")
            .expect("the workers are running")
    }

    /// Play the publisher: take entries up to the barrier and answer
    /// it.
    async fn publish_until_barrier(&mut self) -> Vec<BackfillEntry> {
        let entries = self.entries.as_mut().unwrap();
        let mut seen = Vec::new();
        loop {
            match timeout(WAIT, entries.recv()).await.unwrap().unwrap() {
                BackfillOp::Entry(entry) => seen.push(entry),
                BackfillOp::Barrier(reply) => {
                    reply.send(()).unwrap();
                    return seen;
                }
            }
        }
    }

    /// The report of a job that fails before it publishes anything.
    async fn failure(&mut self, did: &str) -> (FailureKind, String) {
        let _cancel = self.dispatch(did, 1).await;
        match self.report().await {
            RepoCommand::BackfillFailed {
                did: reported,
                generation: 1,
                kind,
                reason,
            } => {
                assert_eq!(reported, did);
                assert!(
                    self.entries.as_mut().unwrap().try_recv().is_err(),
                    "a failed job publishes nothing"
                );
                (kind, reason)
            }
            other => panic!("expected a failure, got {other:?}"),
        }
    }
}

/// A backfill job's order: entries, then the barrier, and `BackfillDone`
/// only after the publisher has answered it.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_publishes_the_snapshot_waits_for_the_barrier_and_reports_done() {
    let (pds, url) = start_pds().await;
    let records = posts(40, 300);
    let built = plain_repo(DID, REV, &records);
    pds.serve(DID, Reply::Car(built.car));
    let resolver = TestResolver::to(&url);
    let mut w = start_workers(resolver.clone(), options(), 2);

    let _cancel = w.dispatch(DID, 9).await;
    let entries = w.entries.as_mut().unwrap();
    let mut seen = Vec::new();
    let barrier = loop {
        match timeout(WAIT, entries.recv()).await.unwrap().unwrap() {
            BackfillOp::Entry(entry) => seen.push(entry),
            BackfillOp::Barrier(reply) => break reply,
        }
    };
    assert!(seen.len() > 3);
    let last: Value = serde_json::from_slice(&seen.last().unwrap().data).unwrap();
    assert_eq!(last["last"], true, "the barrier follows the final entry");
    assert_eq!(last["gen"], 9);
    // The publisher has not confirmed: no report yet.
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(
        w.reports.try_recv().is_err(),
        "done must wait for the barrier"
    );

    barrier.send(()).unwrap();
    match w.report().await {
        RepoCommand::BackfillDone {
            did,
            generation,
            rev,
            commit,
        } => {
            assert_eq!((did.as_str(), generation), (DID, 9));
            assert_eq!(rev, REV);
            assert_eq!(commit, built.commit);
        }
        other => panic!("expected done, got {other:?}"),
    }
    assert_eq!(pds.hits(), 1);
    assert_eq!(resolver.calls.load(Ordering::SeqCst), 1);
    assert_eq!(w.counters.completed.load(Ordering::Relaxed), 1);
    assert_eq!(w.counters.records.load(Ordering::Relaxed), 40);
    w.handle.stop();
}

/// Which fetch failures are `desynced` and which `error`.
#[tokio::test(flavor = "multi_thread")]
async fn fetch_failures_are_classified_as_desynced_or_error() {
    let (pds, url) = start_pds().await;
    let mut w = start_workers(TestResolver::to(&url), options(), 1);
    let cases: [(u16, &str, FailureKind, &str); 7] = [
        (
            400,
            "RepoTakendown",
            FailureKind::Desynced,
            "repo_takendown",
        ),
        (
            400,
            "RepoDeactivated",
            FailureKind::Desynced,
            "repo_deactivated",
        ),
        (
            400,
            "RepoSuspended",
            FailureKind::Desynced,
            "repo_suspended",
        ),
        (400, "RepoNotFound", FailureKind::Desynced, "repo_not_found"),
        (400, "InvalidRequest", FailureKind::Error, "http_400"),
        // The names only mean "unavailable" on a 400.
        (500, "RepoTakendown", FailureKind::Error, "http_500"),
        (503, "InternalServerError", FailureKind::Error, "http_503"),
    ];
    for (status, error, kind, reason) in cases {
        pds.serve(
            DID,
            Reply::Error(status, json!({"error": error, "message": "…"})),
        );
        assert_eq!(
            w.failure(DID).await,
            (kind, reason.to_string()),
            "{status} {error}"
        );
    }

    // A repo that fails verification is an error, not a desync.
    pds.serve(DID, Reply::Car(plain_repo(OTHER, REV, &posts(2, 10)).car));
    assert_eq!(
        w.failure(DID).await,
        (FailureKind::Error, "invalid_repo".to_string())
    );
    assert_eq!(w.counters.failed.load(Ordering::Relaxed), 8);
    w.handle.stop();
}

#[tokio::test(flavor = "multi_thread")]
async fn resolution_failures_are_classified_and_never_reach_a_pds() {
    let (pds, url) = start_pds().await;
    pds.serve(DID, Reply::Car(plain_repo(DID, REV, &[]).car));

    let mut w = start_workers(
        TestResolver::new(Some(&url), None, Resolving::NotFound),
        options(),
        1,
    );
    assert_eq!(
        w.failure(DID).await,
        (FailureKind::Desynced, "did_not_found".to_string())
    );
    w.handle.stop();

    let mut w = start_workers(
        TestResolver::new(Some(&url), None, Resolving::Fails),
        options(),
        1,
    );
    assert_eq!(
        w.failure(DID).await,
        (FailureKind::Error, "resolve_failed".to_string())
    );
    w.handle.stop();

    // A document with no PDS in it.
    let mut w = start_workers(TestResolver::new(None, None, Resolving::Ok), options(), 1);
    assert_eq!(
        w.failure(DID).await,
        (FailureKind::Desynced, "no_pds_endpoint".to_string())
    );
    w.handle.stop();
    assert_eq!(pds.hits(), 0);
}

/// The repo size cap is applied to the bytes that arrive. A chunked
/// response has no declared length at all; the fetch stops once the
/// limit is passed instead of reading the 64 MiB the server offers.
#[tokio::test(flavor = "multi_thread")]
async fn the_car_size_cap_is_enforced_while_the_body_streams() {
    let (pds, url) = start_pds().await;
    pds.serve(
        DID,
        Reply::Stream {
            chunk_bytes: 64 * 1024,
            chunks: 1024,
        },
    );
    let mut w = start_workers(
        TestResolver::to(&url),
        BackfillOptions {
            max_car_bytes: 256 * 1024,
            ..options()
        },
        1,
    );
    assert_eq!(
        w.failure(DID).await,
        (FailureKind::Error, "car_too_large".to_string())
    );
    tokio::time::sleep(Duration::from_millis(200)).await;
    let streamed = pds.streamed.load(Ordering::SeqCst);
    assert!(
        streamed < 512,
        "the fetch must stop early; the server produced {streamed} of 1024 chunks"
    );
    w.handle.stop();
}

/// A `Content-Length` that lies, in either direction, neither sizes a
/// buffer nor decides the outcome.
#[tokio::test(flavor = "multi_thread")]
async fn a_lying_content_length_is_not_trusted() {
    // Claims a terabyte, sends a few bytes, hangs up.
    let mut response =
        b"HTTP/1.1 200 OK\r\nContent-Length: 1099511627776\r\nConnection: close\r\n\r\n".to_vec();
    response.extend_from_slice(&[0u8; 512]);
    let url = raw_server(response).await;
    let mut w = start_workers(TestResolver::to(&url), options(), 1);
    assert_eq!(
        w.failure(DID).await,
        (FailureKind::Error, "fetch_failed".to_string())
    );
    w.handle.stop();

    // Claims 10 bytes and sends a megabyte: only what the claim covers
    // is read, and that is not a repo.
    let mut response =
        b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\nConnection: close\r\n\r\n".to_vec();
    response.extend_from_slice(&vec![0u8; 1024 * 1024]);
    let url = raw_server(response).await;
    let mut w = start_workers(TestResolver::to(&url), options(), 1);
    assert_eq!(
        w.failure(DID).await,
        (FailureKind::Error, "invalid_repo".to_string())
    );
    w.handle.stop();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_fetch_that_never_answers_times_out() {
    let (pds, url) = start_pds().await;
    pds.serve(DID, Reply::Hang);
    let mut w = start_workers(
        TestResolver::to(&url),
        BackfillOptions {
            fetch_timeout: Duration::from_millis(300),
            ..options()
        },
        1,
    );
    let started = std::time::Instant::now();
    assert_eq!(
        w.failure(DID).await,
        (FailureKind::Error, "fetch_timeout".to_string())
    );
    assert!(started.elapsed() >= Duration::from_millis(280));
    w.handle.stop();
}

/// Failure containment: a panic in a job becomes
/// `BackfillFailed("panic")`, and the worker (the only one here) takes
/// the next job.
#[tokio::test(flavor = "multi_thread")]
async fn a_panicking_job_reports_a_failure_and_frees_its_worker() {
    let (pds, url) = start_pds().await;
    pds.serve(DID, Reply::Car(plain_repo(DID, REV, &posts(2, 10)).car));
    let resolver = TestResolver::new(Some(&url), None, Resolving::Panics);
    let mut w = start_workers(resolver.clone(), options(), 1);

    assert_eq!(
        w.failure(DID).await,
        (FailureKind::Error, "panic".to_string())
    );
    assert_eq!(w.counters.panics.load(Ordering::Relaxed), 1);

    resolver.set(Resolving::Ok);
    let _cancel = w.dispatch(DID, 2).await;
    assert_eq!(w.publish_until_barrier().await.len(), 1);
    assert!(matches!(
        w.report().await,
        RepoCommand::BackfillDone { generation: 2, .. }
    ));
    w.handle.stop();
}

/// Cancellation (a reset or removal) and shutdown both abandon a job at
/// its next await point, here in the middle of a fetch.
#[tokio::test(flavor = "multi_thread")]
async fn cancellation_and_shutdown_abandon_a_running_job() {
    let (pds, url) = start_pds().await;
    pds.serve(DID, Reply::Hang);
    pds.serve(OTHER, Reply::Hang);
    let mut w = start_workers(TestResolver::to(&url), options(), 2);

    let cancel = w.dispatch(DID, 4).await;
    let _other = w.dispatch(OTHER, 5).await;
    pds.wait_hits(2).await;
    let started = std::time::Instant::now();
    cancel.send(true).unwrap();
    match w.report().await {
        RepoCommand::JobAbandoned { did, generation } => {
            assert_eq!((did.as_str(), generation), (DID, 4));
        }
        other => panic!("expected the cancelled job to be abandoned, got {other:?}"),
    }
    w.shutdown.send(true).unwrap();
    match w.report().await {
        RepoCommand::JobAbandoned { did, generation } => {
            assert_eq!((did.as_str(), generation), (OTHER, 5));
        }
        other => panic!("expected shutdown to abandon the job, got {other:?}"),
    }
    assert!(started.elapsed() < Duration::from_secs(2));
    assert_eq!(w.counters.abandoned.load(Ordering::Relaxed), 2);
    w.handle.stop();
}

/// Shutdown: a job whose verification thread is stuck (here: the
/// key refresh after a bad signature never returns) is abandoned at
/// once, and stopping the workers does not wait for the thread.
#[tokio::test(flavor = "multi_thread")]
async fn a_worker_stuck_in_a_blocking_verify_does_not_delay_exit() {
    let (pds, url) = start_pds().await;
    pds.serve(DID, Reply::Car(plain_repo(DID, REV, &posts(2, 10)).car));
    let resolver = TestResolver::new(
        Some(&url),
        Some(P256Keypair::generate().did()),
        Resolving::RefreshHangs,
    );
    let mut w = start_workers(
        resolver.clone(),
        BackfillOptions {
            verify: VerifyMode::Warn,
            ..options()
        },
        1,
    );
    let _cancel = w.dispatch(DID, 1).await;
    let deadline = std::time::Instant::now() + WAIT;
    while resolver.refreshing.load(Ordering::SeqCst) == 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "the verification thread must reach the refresh"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    let started = std::time::Instant::now();
    w.shutdown.send(true).unwrap();
    assert!(matches!(
        w.report().await,
        RepoCommand::JobAbandoned { generation: 1, .. }
    ));
    w.handle.stop();
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "exit took {:?} with a verification thread still blocked",
        started.elapsed()
    );
}

/// The publisher drops the backfill channel at shutdown: the job is
/// abandoned, not failed.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_whose_publisher_is_gone_is_abandoned() {
    let (pds, url) = start_pds().await;
    pds.serve(DID, Reply::Car(plain_repo(DID, REV, &posts(40, 300)).car));
    let mut w = start_workers(TestResolver::to(&url), options(), 1);
    drop(w.entries.take());
    let _cancel = w.dispatch(DID, 3).await;
    assert!(matches!(
        w.report().await,
        RepoCommand::JobAbandoned { generation: 3, .. }
    ));

    // The barrier dropped unanswered is the same.
    let mut w = start_workers(TestResolver::to(&url), options(), 1);
    let _cancel = w.dispatch(DID, 4).await;
    let entries = w.entries.as_mut().unwrap();
    loop {
        if let BackfillOp::Barrier(reply) = timeout(WAIT, entries.recv()).await.unwrap().unwrap() {
            drop(reply);
            break;
        }
    }
    assert!(matches!(
        w.report().await,
        RepoCommand::JobAbandoned { generation: 4, .. }
    ));
    w.handle.stop();
}

/// A `warn`-mode backfill with a bad signature still publishes
/// its snapshot, and counts the failure.
#[tokio::test(flavor = "multi_thread")]
async fn a_warn_mode_backfill_with_a_bad_signature_publishes_and_counts() {
    let (pds, url) = start_pds().await;
    pds.serve(DID, Reply::Car(plain_repo(DID, REV, &posts(3, 10)).car));
    let resolver = TestResolver::new(
        Some(&url),
        Some(P256Keypair::generate().did()),
        Resolving::Ok,
    );
    let mut w = start_workers(
        resolver.clone(),
        BackfillOptions {
            verify: VerifyMode::Warn,
            ..options()
        },
        1,
    );
    let _cancel = w.dispatch(DID, 1).await;
    let entries = w.publish_until_barrier().await;
    let ops: usize = entries
        .iter()
        .map(|e| {
            serde_json::from_slice::<Value>(&e.data).unwrap()["ops"]
                .as_array()
                .unwrap()
                .len()
        })
        .sum();
    assert_eq!(ops, 3);
    assert!(matches!(w.report().await, RepoCommand::BackfillDone { .. }));
    assert_eq!(w.counters.signature_failures.load(Ordering::Relaxed), 1);
    assert_eq!(
        resolver.calls.load(Ordering::SeqCst),
        2,
        "the key was fetched once more before the failure was accepted"
    );
    w.handle.stop();

    // The same repo in `drop` mode is rejected.
    let mut w = start_workers(
        resolver,
        BackfillOptions {
            verify: VerifyMode::Drop,
            ..options()
        },
        1,
    );
    assert_eq!(
        w.failure(DID).await,
        (FailureKind::Error, "invalid_repo".to_string())
    );
    w.handle.stop();
}

// ─── End to end: gate, workers, publisher ──────────────────────────

struct Pipeline {
    store: Arc<Store>,
    input: mpsc::Sender<PublishOp>,
    commands: mpsc::Sender<RepoCommand>,
    backend: Arc<InMemoryBackend>,
    cursors: Cursors,
    gate: GateHandle,
    publisher: PublisherHandle,
    workers: WorkersHandle,
    _shutdown: watch::Sender<bool>,
    _dir: tempfile::TempDir,
}

fn publisher_options() -> PublisherOptions {
    PublisherOptions {
        retry_initial: Duration::from_millis(20),
        retry_max: Duration::from_millis(40),
        cap_field: options().cap_field,
        ..PublisherOptions::with_defaults(
            "firehose:events",
            1_000_000,
            1 << 20,
            OversizePolicy::SkipWithLog,
        )
    }
}

/// Gate, workers and publisher wired as `main` wires them, over a real
/// store and the in-memory backend.
async fn pipeline(resolver: Arc<TestResolver>, opts: BackfillOptions) -> Pipeline {
    pipeline_with(resolver, opts).await
}

/// [`pipeline`] with any resolver, the production one included.
async fn pipeline_with<R: RepoResolver>(resolver: Arc<R>, opts: BackfillOptions) -> Pipeline {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(Store::open(dir.path()).unwrap());
    let repos = Repos::load(store.clone(), true).unwrap();
    let (input, gate_rx) = mpsc::channel(64);
    let (gated_tx, gated_rx) = mpsc::channel(64);
    let (commands, commands_rx) = command_channel();
    let (jobs_tx, jobs_rx) = mpsc::channel(2);
    let (entries_tx, entries_rx) = publisher::backfill_channel();
    let (shutdown, shutdown_rx) = watch::channel(false);
    let metrics = Metrics::new();
    let max_car_bytes = opts.max_car_bytes;

    let workers = backfill::spawn_workers(
        2,
        jobs_rx,
        WorkerContext {
            resolver,
            http: backfill::http_client(FetchPolicy::ALLOW_PRIVATE).unwrap(),
            opts: Arc::new(opts),
            reports: commands.clone(),
            entries: entries_tx,
            shutdown: shutdown_rx.clone(),
            counters: Arc::default(),
            metrics: metrics.clone(),
            store: Some(store.clone()),
        },
    );
    let gate = gate::spawn_with(
        repos,
        GateOptions { publish_sync: true },
        Some(BackfillWiring {
            jobs: jobs_tx,
            concurrency: 2,
            max_buffer_events_per_repo: 10_000,
            max_car_bytes,
            desynced_retry: Duration::from_secs(24 * 3600),
            error_retry_initial: Duration::from_secs(60),
            error_retry_max: Duration::from_secs(3600),
            tick: Duration::from_millis(20),
            shutdown: shutdown_rx.clone(),
        }),
        gate_rx,
        commands_rx,
        gated_tx,
    );
    let backend = Arc::new(InMemoryBackend::new());
    let cursors = Cursors::new();
    let publisher = publisher::spawn_with_backfill(
        backend.clone(),
        cursors.clone(),
        publisher_options(),
        gated_rx,
        Some(BackfillInput {
            rx: entries_rx,
            share: 4,
            stop: shutdown_rx,
        }),
        metrics,
    );
    Pipeline {
        store,
        input,
        commands,
        backend,
        cursors,
        gate,
        publisher,
        workers,
        _shutdown: shutdown,
        _dir: dir,
    }
}

/// `(type, data, seq)` of every stream entry, oldest first.
async fn stream(backend: &InMemoryBackend) -> Vec<(String, Value, Option<String>)> {
    backend
        .stream_entries("firehose:events")
        .await
        .into_iter()
        .map(|(_, _, fields)| {
            let field = |name: &str| {
                fields
                    .iter()
                    .find(|(f, _)| f == name)
                    .map(|(_, v)| String::from_utf8(v.clone()).unwrap())
            };
            (
                field("type").unwrap(),
                serde_json::from_str(&field("data").unwrap()).unwrap(),
                field("seq"),
            )
        })
        .collect()
}

impl Pipeline {
    async fn add(&self, did: &str) {
        let (reply, answered) = oneshot::channel();
        self.commands
            .send(RepoCommand::Add {
                dids: vec![did.to_string()],
                reply,
            })
            .await
            .unwrap();
        timeout(WAIT, answered).await.unwrap().unwrap().unwrap();
    }

    async fn remove(&self, did: &str) {
        let (reply, answered) = oneshot::channel();
        self.commands
            .send(RepoCommand::Remove {
                dids: vec![did.to_string()],
                reply,
            })
            .await
            .unwrap();
        timeout(WAIT, answered).await.unwrap().unwrap().unwrap();
    }

    async fn resync(&self, did: &str) {
        let (reply, answered) = oneshot::channel();
        self.commands
            .send(RepoCommand::Resync {
                dids: vec![did.to_string()],
                reply,
            })
            .await
            .unwrap();
        timeout(WAIT, answered).await.unwrap().unwrap().unwrap();
    }

    fn row(&self, did: &str) -> Option<RepoRow> {
        self.store
            .repos_get(did)
            .unwrap()
            .map(|bytes| RepoRow::decode(did, &bytes).unwrap())
    }

    async fn wait_active(&self, did: &str) -> RepoRow {
        let deadline = std::time::Instant::now() + WAIT;
        loop {
            if let Some(row) = self.row(did)
                && row.state == RepoState::Active
            {
                return row;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "{did} must become active, is {:?}",
                self.row(did)
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    async fn wait_cursor(&self, seq: u64) {
        let deadline = std::time::Instant::now() + WAIT;
        while self.cursors.get(RELAY).await != Some(seq) {
            assert!(
                std::time::Instant::now() < deadline,
                "the cursor must reach {seq}"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    async fn close(self) {
        drop(self.input);
        timeout(WAIT, self.gate.join()).await.expect("gate exits");
        self.workers.stop();
        timeout(WAIT, self.publisher.join())
            .await
            .expect("publisher exits")
            .unwrap();
    }
}

fn live_commit(did: &str, rev: &str) -> Event {
    Event::Commit(CommitEvent {
        repo: did.into(),
        commit: "bafylive".into(),
        rev: rev.into(),
        since: None,
        ops: vec![],
        time: TIME.into(),
        relay: RELAY.into(),
    })
}

/// The whole contract on the stream: the snapshot's `backfill`
/// entries first, then the live events held back while it was fetched
/// (without the commit the snapshot already contains), then live
/// events as usual. The cursor moved on while the events were held.
#[tokio::test(flavor = "multi_thread")]
async fn a_tracked_repo_is_backfilled_and_the_live_events_held_meanwhile_follow_it() {
    let (pds, url) = start_pds().await;
    let records = posts(30, 300);
    let built = plain_repo(DID, REV, &records);
    pds.serve(DID, Reply::Car(built.car));
    pds.open.send_replace(false);
    let p = pipeline(TestResolver::to(&url), options()).await;

    p.add(DID).await;
    pds.wait_hits(1).await; // the fetch is in flight
    let send = |event: Event, seq: u64| p.input.send(PublishOp::Publish(event, seq));
    send(live_commit(DID, "3kzzzzzzzzzz1"), 1).await.unwrap();
    send(
        Event::Identity(IdentityEvent {
            did: DID.into(),
            handle: Some("a.test".into()),
            relay: RELAY.into(),
        }),
        2,
    )
    .await
    .unwrap();
    // Older than the snapshot: the snapshot already reflects it.
    send(live_commit(DID, "3kaaaaaaaaaaa"), 3).await.unwrap();
    p.wait_cursor(3).await;
    assert!(
        stream(&p.backend).await.is_empty(),
        "nothing is published for the repo before its snapshot"
    );

    pds.open.send_replace(true);
    let row = p.wait_active(DID).await;
    assert_eq!(row.rev.as_deref(), Some(REV));
    assert_eq!(row.last_rev.as_deref(), Some("3kzzzzzzzzzz1"));
    send(live_commit(DID, "3kzzzzzzzzzz2"), 4).await.unwrap();
    p.wait_cursor(4).await;

    let entries = stream(&p.backend).await;
    let backfill: Vec<&(String, Value, Option<String>)> =
        entries.iter().filter(|(t, _, _)| t == "backfill").collect();
    assert!(backfill.len() > 2);
    for (i, (_, data, seq)) in backfill.iter().enumerate() {
        assert_eq!(data["chunk"], i as u64);
        assert_eq!(data["gen"], row.generation);
        assert_eq!(data["rev"], REV);
        assert_eq!(data["last"], i == backfill.len() - 1);
        assert_eq!(*seq, None, "backfill entries have no stream-level seq");
    }
    let published: usize = backfill
        .iter()
        .map(|(_, data, _)| data["ops"].as_array().unwrap().len())
        .sum();
    assert_eq!(published, 30);

    let tail: Vec<(&str, Option<&str>, Option<&str>)> = entries[backfill.len()..]
        .iter()
        .map(|(t, data, seq)| (t.as_str(), data["rev"].as_str(), seq.as_deref()))
        .collect();
    assert_eq!(
        tail,
        vec![
            // Flushed: no seq, in arrival order, the old commit gone.
            ("commit", Some("3kzzzzzzzzzz1"), None),
            ("identity", None, None),
            // Live again.
            ("commit", Some("3kzzzzzzzzzz2"), Some("4")),
        ],
        "every backfill entry precedes every held-back event"
    );
    assert_eq!(entries[backfill.len()].1["live"], true);
    assert_eq!(p.store.gate_len().unwrap(), 0);
    p.close().await;
}

/// A reset while a backfill is sending chunks. Every chunk of the
/// old generation is on the stream before chunk 0 of the new one, the
/// old generation never gets its `last`, and the new one is complete.
async fn generations_do_not_interleave(reset_by_remove_and_add: bool) {
    let (pds, url) = start_pds().await;
    let records = posts(200, 300);
    pds.serve(DID, Reply::Car(plain_repo(DID, REV, &records).car));
    let p = pipeline(
        TestResolver::to(&url),
        BackfillOptions {
            entry_bytes: 900,
            ..options()
        },
    )
    .await;

    // The publisher cannot write: the first generation gets as far as
    // filling the backfill channel and stays there.
    p.backend
        .set_fail_mode(FailMode::FailNext(usize::MAX))
        .await;
    p.add(DID).await;
    pds.wait_hits(1).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let first_gen = p.row(DID).unwrap().generation;

    if reset_by_remove_and_add {
        p.remove(DID).await;
        p.add(DID).await;
    } else {
        p.resync(DID).await;
    }
    // The cancelled worker reports, and only then is the repo fetched
    // again.
    pds.wait_hits(2).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(stream(&p.backend).await.is_empty());

    p.backend.set_fail_mode(FailMode::AlwaysOk).await;
    let row = p.wait_active(DID).await;
    assert!(row.generation > first_gen);

    let entries = stream(&p.backend).await;
    assert!(entries.iter().all(|(t, _, _)| t == "backfill"));
    let gens: Vec<u64> = entries
        .iter()
        .map(|(_, data, _)| data["gen"].as_u64().unwrap())
        .collect();
    let old: Vec<&Value> = entries
        .iter()
        .filter(|(_, data, _)| data["gen"] == first_gen)
        .map(|(_, data, _)| data)
        .collect();
    let new: Vec<&Value> = entries
        .iter()
        .filter(|(_, data, _)| data["gen"] == row.generation)
        .map(|(_, data, _)| data)
        .collect();
    assert_eq!(old.len() + new.len(), entries.len(), "two generations only");
    assert!(
        !old.is_empty(),
        "the test must have caught the first generation mid-stream"
    );
    assert!(
        old.len() < new.len(),
        "the first generation was cut short ({} of {} chunks)",
        old.len(),
        new.len()
    );
    let mut sorted = gens.clone();
    sorted.sort();
    assert_eq!(
        gens, sorted,
        "every chunk of the old generation precedes chunk 0 of the new one"
    );
    for (i, data) in old.iter().enumerate() {
        assert_eq!(data["chunk"], i as u64);
        assert_eq!(
            data["last"], false,
            "an abandoned generation has no last chunk"
        );
    }
    for (i, data) in new.iter().enumerate() {
        assert_eq!(data["chunk"], i as u64);
        assert_eq!(data["last"], i == new.len() - 1);
    }
    let published: usize = new
        .iter()
        .map(|data| data["ops"].as_array().unwrap().len())
        .sum();
    assert_eq!(published, 200, "the new generation is a whole snapshot");
    p.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_resync_during_a_backfill_never_interleaves_generations() {
    generations_do_not_interleave(false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn remove_and_re_add_during_a_backfill_never_interleaves_generations() {
    generations_do_not_interleave(true).await;
}

/// A fetch failure, end to end: the repo is in `error` with its reason
/// and a retry time, and the events held for it are still held.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_fetch_leaves_the_repo_in_error_with_backoff_and_its_events_held() {
    let (pds, url) = start_pds().await;
    pds.serve(
        DID,
        Reply::Error(500, json!({"error": "InternalServerError"})),
    );
    pds.serve(OTHER, Reply::Error(400, json!({"error": "RepoTakendown"})));
    let p = pipeline(TestResolver::to(&url), options()).await;
    let before = chrono::Utc::now().timestamp_millis();
    p.add(DID).await;
    p.add(OTHER).await;
    p.input
        .send(PublishOp::Publish(live_commit(DID, "3kzzzzzzzzzz1"), 1))
        .await
        .unwrap();
    p.wait_cursor(1).await;

    let deadline = std::time::Instant::now() + WAIT;
    let (failed, gone) = loop {
        let (a, b) = (p.row(DID).unwrap(), p.row(OTHER).unwrap());
        if a.state == RepoState::Error && b.state == RepoState::Desynced {
            break (a, b);
        }
        assert!(std::time::Instant::now() < deadline, "{a:?} {b:?}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    assert_eq!(failed.error.as_deref(), Some("http_500"));
    assert_eq!(failed.attempts, 1);
    let wait = failed.next_attempt_at.unwrap() - before;
    assert!(
        (59_000..=70_000).contains(&wait),
        "one minute, got {wait} ms"
    );
    assert_eq!(gone.error.as_deref(), Some("repo_takendown"));
    let wait = gone.next_attempt_at.unwrap() - before;
    assert!(
        (86_390_000..=86_420_000).contains(&wait),
        "desynced_retry_hours, got {wait} ms"
    );

    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(pds.hits(), 2, "no retry before the backoff has passed");
    assert_eq!(p.store.gate_len().unwrap(), 1);
    assert!(stream(&p.backend).await.is_empty());
    p.close().await;
}

// ─── Identity and main's wiring ────────────────────────────────────

fn did_document(did: &str, pds: &str) -> Value {
    json!({
        "id": did,
        "alsoKnownAs": ["at://someone.test"],
        "verificationMethod": [{
            "id": format!("{did}#atproto"),
            "type": "Multikey",
            "controller": did,
            "publicKeyMultibase": "zQ3shokFTS3brHcDQrn82RUDfCZESWL1ZdCEJwekUDPQiYBme",
        }],
        "service": [{
            "id": "#atproto_pds",
            "type": "AtprotoPersonalDataServer",
            "serviceEndpoint": pds,
        }],
    })
}

/// A PLC directory that knows `known` (pointing at `pds`), answers 410
/// for `did:plc:tombstoned`, 500 for `did:plc:broken` and 404 for the
/// rest.
async fn start_plc(known: &'static str, pds: String) -> String {
    let app = Router::new().route(
        "/{did}",
        get(move |Path(did): Path<String>| {
            let pds = pds.clone();
            async move {
                match did.as_str() {
                    d if d == known => axum::Json(did_document(known, &pds)).into_response(),
                    "did:plc:tombstoned" => StatusCode::GONE.into_response(),
                    "did:plc:broken" => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
                    _ => StatusCode::NOT_FOUND.into_response(),
                }
            }
        }),
    );
    serve(app).await
}

#[tokio::test(flavor = "multi_thread")]
async fn identity_resolves_the_pds_and_signing_key_from_the_directory() {
    let plc = start_plc(DID, "https://pds.example.test".into()).await;
    let identity = Identity::new(
        &crate::config::VerifyConfig {
            plc_url: plc,
            ..Default::default()
        },
        FetchPolicy::PUBLIC_ONLY,
    )
    .unwrap();
    assert_eq!(
        identity.resolve(DID, false).await,
        Ok(ResolvedRepo {
            pds: Some("https://pds.example.test".into()),
            signing_key: Some("did:key:zQ3shokFTS3brHcDQrn82RUDfCZESWL1ZdCEJwekUDPQiYBme".into()),
        })
    );
    assert_eq!(
        identity.resolve(DID, true).await.map(|r| r.pds.is_some()),
        Ok(true),
        "a refresh goes back to the directory and finds it again"
    );
    assert_eq!(
        identity.resolve("did:plc:unknown", false).await,
        Err(ResolveError::NotFound)
    );
    assert_eq!(
        identity.resolve("did:plc:tombstoned", false).await,
        Err(ResolveError::NotFound),
        "a tombstoned DID is gone, not a transient failure"
    );
    assert!(matches!(
        identity.resolve("did:plc:broken", false).await,
        Err(ResolveError::Failed(_))
    ));
}

fn tracked_backfill_config(state_dir: &std::path::Path, plc_url: &str) -> crate::config::Config {
    use crate::config::{
        Config, RedisConfig, RelayConfig, ReposConfig, ReposMode, ServerConfig, StateConfig,
        VerifyConfig,
    };
    Config {
        config_version: 1,
        relay: RelayConfig {
            url: "wss://relay.test/xrpc/com.atproto.sync.subscribeRepos".into(),
            fallbacks: vec![],
            reconnect_initial_delay_ms: 1000,
            reconnect_max_delay_ms: 60_000,
            failover_threshold: 5,
            failover_cooldown_seconds: 600,
            tls_extra_ca_file: String::new(),
        },
        redis: Some(RedisConfig {
            url: "redis://127.0.0.1:6379".into(),
            stream_key: "firehose:events".into(),
            max_stream_len: 1000,
            cleanup_unknown_cursors: false,
        }),
        filter: Default::default(),
        cursor: Default::default(),
        publisher: Default::default(),
        logging: Default::default(),
        repos: ReposConfig {
            mode: ReposMode::Tracked,
            dids: vec![DID.to_string()],
            backfill: true,
            backfill_concurrency: 2,
            backfill_entry_bytes: 4096,
            // The mock PDS is plain http on loopback.
            allow_private_fetch: true,
            ..Default::default()
        },
        state: StateConfig {
            dir: state_dir.to_string_lossy().into_owned(),
            flush_interval_ms: 10,
        },
        output: Default::default(),
        server: ServerConfig {
            bind: "127.0.0.1:0".into(),
            ..Default::default()
        },
        verify: VerifyConfig {
            plc_url: plc_url.to_string(),
            ..Default::default()
        },
    }
}

/// Tracked mode with `repos.backfill = true` starts, and the parts
/// `main` builds for it work together: the seeded DID is resolved
/// through the directory, fetched from the PDS its document names,
/// published, and activated.
#[tokio::test(flavor = "multi_thread")]
async fn tracked_mode_with_backfill_starts_and_backfills_the_seeded_repo() {
    let (pds, pds_url) = start_pds().await;
    pds.serve(DID, Reply::Car(plain_repo(DID, REV, &posts(12, 300)).car));
    let plc = start_plc(DID, pds_url).await;

    let dir = tempfile::tempdir().unwrap();
    let cfg = tracked_backfill_config(dir.path(), &plc);
    cfg.validate().expect("the configuration is valid");
    assert_eq!(
        cfg.capabilities().caps(),
        vec!["tracked", "backfill"],
        "the stream says so on every entry"
    );

    let store = Arc::new(Store::open(dir.path()).unwrap());
    let tracking = crate::start_tracking(&cfg, &store).await.unwrap();
    assert_eq!(tracking.repos.state_of(DID), Some(RepoState::Pending));
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let metrics = Metrics::new();
    let parts = crate::start_backfill(
        &cfg,
        backfill::http_client(FetchPolicy::from_config(&cfg.repos)).unwrap(),
        crate::build_identity(&cfg).unwrap(),
        store.clone(),
        tracking.commands_tx.clone(),
        &shutdown_rx,
        metrics.clone(),
    );

    let (input, gate_rx) = mpsc::channel::<PublishOp>(8);
    let (gated_tx, gated_rx) = mpsc::channel(8);
    let gate = gate::spawn_with(
        tracking.repos,
        GateOptions {
            publish_sync: false,
        },
        Some(parts.wiring),
        gate_rx,
        tracking.commands_rx,
        gated_tx,
    );
    let backend = Arc::new(InMemoryBackend::new());
    let publisher = publisher::spawn_with_backfill(
        backend.clone(),
        Cursors::new(),
        PublisherOptions {
            cap_field: cfg.capabilities().field_bytes(),
            ..PublisherOptions::with_defaults(
                "firehose:events",
                1_000_000,
                cfg.publisher.max_event_size_bytes,
                cfg.publisher.on_oversize,
            )
        },
        gated_rx,
        Some(parts.input),
        metrics,
    );

    let deadline = std::time::Instant::now() + WAIT;
    let row = loop {
        let row = RepoRow::decode(DID, &store.repos_get(DID).unwrap().unwrap()).unwrap();
        if row.state == RepoState::Active {
            break row;
        }
        assert!(std::time::Instant::now() < deadline, "{row:?}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    assert_eq!(row.rev.as_deref(), Some(REV));
    assert_eq!(pds.hits(), 1);

    let entries = stream(&backend).await;
    assert!(entries.len() > 1);
    let published: usize = entries
        .iter()
        .map(|(kind, data, _)| {
            assert_eq!(kind, "backfill");
            assert_eq!(data["gen"], row.generation);
            assert_eq!(
                data["_cap"],
                json!({"v": 1, "caps": ["tracked", "backfill"]})
            );
            data["ops"].as_array().unwrap().len()
        })
        .sum();
    assert_eq!(published, 12);
    assert_eq!(entries.last().unwrap().1["last"], true);
    let counters = &parts.workers.counters;
    assert_eq!(counters.completed.load(Ordering::Relaxed), 1);
    assert_eq!(counters.records.load(Ordering::Relaxed), 12);

    // Shutdown, in main's order.
    shutdown_tx.send(true).unwrap();
    drop(input);
    timeout(WAIT, gate.join()).await.expect("gate exits");
    parts.workers.stop();
    timeout(WAIT, publisher.join())
        .await
        .expect("publisher exits")
        .unwrap();
}

// ─── Where a repo may be fetched from ──────────────────────────────

/// A name lookup that answers `ip` for every name and counts its calls.
fn lookup_to(ip: &'static str) -> (fetch_guard::Lookup, Arc<AtomicUsize>) {
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let lookup: fetch_guard::Lookup = Arc::new(move |_host: String| {
        seen.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move { Ok(vec![ip.parse().unwrap()]) })
    });
    (lookup, calls)
}

fn public_only() -> BackfillOptions {
    BackfillOptions {
        fetch_policy: FetchPolicy::PUBLIC_ONLY,
        ..options()
    }
}

/// The PDS endpoint comes from the account's DID document. By default
/// one on loopback is refused before any connection is made, whether
/// it is plain http or an `https` URL with a loopback address; with
/// `repos.allow_private_fetch` the same endpoint is fetched.
#[tokio::test(flavor = "multi_thread")]
async fn a_loopback_pds_is_refused_by_default_and_fetched_with_allow_private_fetch() {
    let (pds, url) = start_pds().await;
    pds.serve(DID, Reply::Car(plain_repo(DID, REV, &posts(3, 20)).car));
    let port = url.rsplit(':').next().unwrap().to_string();

    for endpoint in [
        url.clone(),
        format!("https://127.0.0.1:{port}"),
        format!("https://[::1]:{port}"),
        format!("https://[::ffff:127.0.0.1]:{port}"),
        "http://pds.example.com".to_string(),
    ] {
        let mut w = start_workers_on(
            TestResolver::to(&endpoint),
            public_only(),
            1,
            None,
            backfill::http_client(FetchPolicy::PUBLIC_ONLY).unwrap(),
        );
        assert_eq!(
            w.failure(DID).await,
            (FailureKind::Error, "fetch_target_refused".to_string()),
            "{endpoint} must be refused"
        );
        w.handle.stop();
    }
    assert_eq!(pds.hits(), 0, "nothing was ever sent to the loopback PDS");

    // The same endpoint with the restriction lifted.
    let mut w = start_workers_on(
        TestResolver::to(&url),
        options(),
        1,
        None,
        backfill::http_client(FetchPolicy::ALLOW_PRIVATE).unwrap(),
    );
    let _cancel = w.dispatch(DID, 2).await;
    w.publish_until_barrier().await;
    assert!(matches!(w.report().await, RepoCommand::BackfillDone { .. }));
    assert_eq!(pds.hits(), 1);
    w.handle.stop();
}

/// A PDS host *name* is judged by what it resolves to, inside the
/// client's own resolver, so the address that is checked is the one
/// that would be connected to. A name that resolves to a private
/// address is refused, and so is one that resolves to the loopback
/// address a real server is listening on: that server is never
/// contacted.
#[tokio::test(flavor = "multi_thread")]
async fn a_pds_name_that_resolves_to_a_private_address_is_refused() {
    let (pds, url) = start_pds().await;
    pds.serve(DID, Reply::Car(plain_repo(DID, REV, &posts(3, 20)).car));
    let port = url.rsplit(':').next().unwrap().to_string();

    for (ip, endpoint) in [
        ("10.0.0.7", "https://pds.internal.test".to_string()),
        (
            "169.254.169.254",
            "https://metadata.internal.test".to_string(),
        ),
        ("127.0.0.1", format!("https://rebound.test:{port}")),
    ] {
        let (lookup, lookups) = lookup_to(ip);
        let http = fetch_guard::restrict_with_lookup(
            backfill::http_client_builder(),
            FetchPolicy::PUBLIC_ONLY,
            lookup,
        )
        .build()
        .unwrap();
        let mut w = start_workers_on(TestResolver::to(&endpoint), public_only(), 1, None, http);
        assert_eq!(
            w.failure(DID).await,
            (FailureKind::Error, "fetch_target_refused".to_string()),
            "{endpoint} resolving to {ip} must be refused"
        );
        assert_eq!(
            lookups.load(Ordering::SeqCst),
            1,
            "the refusal came from resolving the name"
        );
        w.handle.stop();
    }
    assert_eq!(pds.hits(), 0, "the loopback server was never contacted");

    // The same client fetches from a name that resolves to a public
    // address: the filter lets it through to a connection attempt.
    // (Nothing listens there for this test, so the fetch fails as an
    // ordinary fetch failure, not as a refusal.)
    let (lookup, lookups) = lookup_to("192.0.2.1");
    let http = fetch_guard::restrict_with_lookup(
        backfill::http_client_builder().connect_timeout(Duration::from_millis(300)),
        FetchPolicy::PUBLIC_ONLY,
        lookup,
    )
    .build()
    .unwrap();
    let mut w = start_workers_on(
        TestResolver::to("https://pds.public.test"),
        BackfillOptions {
            fetch_timeout: Duration::from_secs(2),
            ..public_only()
        },
        1,
        None,
        http,
    );
    let (kind, reason) = w.failure(DID).await;
    assert_eq!(kind, FailureKind::Error);
    assert!(
        reason == "fetch_failed" || reason == "fetch_timeout",
        "a public address is not refused, got {reason}"
    );
    assert_eq!(lookups.load(Ordering::SeqCst), 1);
    w.handle.stop();
}

// ─── Redirects ─────────────────────────────────────────────────────

const GET_REPO: &str = "/xrpc/com.atproto.sync.getRepo";

/// The certificate (DER) and private key (PKCS#8 DER) of the local
/// https server below: self-signed, valid for the names `origin.test`,
/// `mirror.test` and `web.test` and for `127.0.0.1`. Generated once per
/// test run and kept only in memory.
fn test_tls_identity() -> &'static (Vec<u8>, Vec<u8>) {
    static IDENTITY: std::sync::OnceLock<(Vec<u8>, Vec<u8>)> = std::sync::OnceLock::new();
    IDENTITY.get_or_init(|| {
        let mut params = rcgen::CertificateParams::new(vec![
            "origin.test".to_string(),
            "mirror.test".to_string(),
            "web.test".to_string(),
            "127.0.0.1".to_string(),
        ])
        .unwrap();
        // It is its own issuer, and the client trusts it as a root.
        params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let key = rcgen::KeyPair::generate().unwrap();
        let cert = params.self_signed(&key).unwrap();
        (cert.der().to_vec(), key.serialize_der())
    })
}

fn http_redirect(location: &str) -> Vec<u8> {
    format!(
        "HTTP/1.1 302 Found\r\nLocation: {location}\r\nContent-Length: 0\r\n\
         Connection: close\r\n\r\n"
    )
    .into_bytes()
}

fn http_body(content_type: &str, body: &[u8]) -> Vec<u8> {
    let mut response = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\n\
         Connection: close\r\n\r\n",
        body.len()
    )
    .into_bytes();
    response.extend_from_slice(body);
    response
}

/// A local server that speaks https with [`test_tls_identity`].
struct HttpsServer {
    port: u16,
    /// `(host name, path with query)` of every request, in order.
    requests: Arc<Mutex<Vec<(String, String)>>>,
}

impl HttpsServer {
    fn requests(&self) -> Vec<(String, String)> {
        self.requests.lock().unwrap().clone()
    }

    /// The paths asked of `host`.
    fn paths_at(&self, host: &str) -> Vec<String> {
        self.requests()
            .into_iter()
            .filter(|(name, _)| name == host)
            .map(|(_, path)| path)
            .collect()
    }
}

/// Start an https server on loopback. `respond` gets the server's
/// port, the request's host name (without the port) and its path with
/// query, and returns the whole HTTP response; the connection is closed
/// after it.
fn https_server(
    respond: impl Fn(u16, &str, &str) -> Vec<u8> + Send + Sync + 'static,
) -> HttpsServer {
    use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
    use std::io::{Read, Write};

    let (cert, key) = test_tls_identity();
    let cert = CertificateDer::from(cert.clone());
    let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key.clone()));
    let config = Arc::new(
        rustls::ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![cert], key)
        .unwrap(),
    );
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let seen = requests.clone();
    let respond = Arc::new(respond);
    std::thread::spawn(move || {
        for socket in listener.incoming() {
            let Ok(socket) = socket else { break };
            let (config, seen, respond) = (config.clone(), seen.clone(), respond.clone());
            std::thread::spawn(move || {
                let _ = socket.set_read_timeout(Some(Duration::from_secs(10)));
                let Ok(conn) = rustls::ServerConnection::new(config) else {
                    return;
                };
                let mut tls = rustls::StreamOwned::new(conn, socket);
                let mut head = Vec::new();
                let mut byte = [0u8; 1];
                while !head.ends_with(b"\r\n\r\n") {
                    match tls.read(&mut byte) {
                        Ok(1) => head.push(byte[0]),
                        // A failed handshake, or the client went away.
                        _ => return,
                    }
                }
                let head = String::from_utf8_lossy(&head).into_owned();
                let path = head.split_whitespace().nth(1).unwrap_or("").to_string();
                let host = head
                    .lines()
                    .filter_map(|line| line.split_once(':'))
                    .find(|(name, _)| name.eq_ignore_ascii_case("host"))
                    .map(|(_, value)| value.trim())
                    .and_then(|value| value.split(':').next())
                    .unwrap_or("")
                    .to_string();
                seen.lock().unwrap().push((host.clone(), path.clone()));
                let _ = tls.write_all(&respond(port, &host, &path));
                tls.conn.send_close_notify();
                let _ = tls.flush();
            });
        }
    });
    HttpsServer { port, requests }
}

/// A client under the default policy that can reach the local https
/// server: `internal.test` resolves to a private address, every other
/// name to a public one, both checked as always; a connection that the
/// check let through then goes to loopback, and the server's
/// certificate is trusted. A URL with an IP-literal host is not
/// resolved, so it connects to that address as written.
fn public_only_client() -> reqwest::Client {
    let lookup: fetch_guard::Lookup = Arc::new(|host: String| {
        Box::pin(async move {
            let ip = if host == "internal.test" {
                "10.0.0.9"
            } else {
                "93.184.216.34"
            };
            Ok(vec![ip.parse().unwrap()])
        })
    });
    fetch_guard::restrict_rerouted(
        backfill::http_client_builder()
            .connect_timeout(Duration::from_millis(500))
            .add_root_certificate(reqwest::Certificate::from_der(&test_tls_identity().0).unwrap()),
        lookup,
        "127.0.0.1".parse().unwrap(),
    )
    .build()
    .unwrap()
}

/// Some PDS hosts answer `getRepo` with a redirect to the host that
/// holds the repo. Under the default policy a redirect to another
/// public `https` host is followed, and the backfill completes from
/// there.
#[tokio::test(flavor = "multi_thread")]
async fn a_redirect_to_another_public_https_host_is_followed_and_the_backfill_completes() {
    let car = plain_repo(DID, REV, &posts(3, 20)).car;
    let server = https_server(move |port, host, path| match host {
        "origin.test" => http_redirect(&format!("https://mirror.test:{port}{path}")),
        "mirror.test" if path.starts_with(GET_REPO) => http_body("application/vnd.ipld.car", &car),
        _ => b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_vec(),
    });
    let origin = format!("https://origin.test:{}", server.port);
    let mut w = start_workers_on(
        TestResolver::to(&origin),
        public_only(),
        1,
        None,
        public_only_client(),
    );
    let _cancel = w.dispatch(DID, 1).await;
    let entries = w.publish_until_barrier().await;
    assert!(!entries.is_empty());
    match w.report().await {
        RepoCommand::BackfillDone { did, rev, .. } => {
            assert_eq!(did, DID);
            assert_eq!(rev, REV);
        }
        other => panic!("the backfill must complete, got {other:?}"),
    }
    let requests = server.requests();
    assert_eq!(requests.len(), 2, "{requests:?}");
    assert_eq!(requests[0].0, "origin.test");
    assert_eq!(requests[1].0, "mirror.test");
    assert_eq!(
        requests[0].1, requests[1].1,
        "the redirect was followed as given"
    );
    assert!(requests[1].1.starts_with(GET_REPO));
    w.handle.stop();
}

/// Under the default policy every redirect is a new target and is held
/// to the rules of the first: plain `http`, an IP literal that is not a
/// public address (private, link-local, loopback), and a name that
/// resolves to a private address are all refused as
/// `redirect_refused`, and nothing is sent to where they point. Two of
/// the targets here are servers that would answer with a valid repo.
#[tokio::test(flavor = "multi_thread")]
async fn a_redirect_to_a_target_that_may_not_be_fetched_from_is_refused() {
    let car = plain_repo(DID, REV, &posts(3, 20)).car;
    let (plain, plain_url) = start_pds().await;
    plain.serve(DID, Reply::Car(car.clone()));

    let location = Arc::new(Mutex::new(String::new()));
    let next = location.clone();
    let server = https_server(move |_, host, path| {
        if host == "origin.test" {
            http_redirect(&next.lock().unwrap())
        } else if path.starts_with("/moved") {
            // Reached only if a refused redirect is followed.
            http_body("application/vnd.ipld.car", &car)
        } else {
            b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_vec()
        }
    });
    let port = server.port;
    let origin = format!("https://origin.test:{port}");
    let plain_port = plain_url.rsplit(':').next().unwrap();
    let targets = [
        // Plain http, at a name and at the loopback server itself.
        format!("http://mirror.test:{plain_port}{GET_REPO}?did={DID}"),
        format!("{plain_url}{GET_REPO}?did={DID}"),
        // IP literals in private and link-local ranges.
        "https://10.0.0.5/moved".to_string(),
        "https://192.168.7.7:8443/moved".to_string(),
        "https://169.254.169.254/latest/meta-data".to_string(),
        "https://[fd00::7]/moved".to_string(),
        // Loopback literals. The first is this very server, whose
        // certificate covers 127.0.0.1: followed, it would succeed.
        format!("https://127.0.0.1:{port}/moved"),
        format!("https://[::1]:{port}/moved"),
        format!("https://[::ffff:127.0.0.1]:{port}/moved"),
        // A name, judged by what it resolves to.
        format!("https://internal.test:{port}/moved"),
    ];
    for target in &targets {
        *location.lock().unwrap() = target.clone();
        let mut w = start_workers_on(
            TestResolver::to(&origin),
            public_only(),
            1,
            None,
            public_only_client(),
        );
        assert_eq!(
            w.failure(DID).await,
            (FailureKind::Error, "redirect_refused".to_string()),
            "a redirect to {target} must be refused"
        );
        w.handle.stop();
    }
    let requests = server.requests();
    assert_eq!(
        server.paths_at("origin.test").len(),
        targets.len(),
        "one request per attempt, each to the first host: {requests:?}"
    );
    assert_eq!(
        requests.len(),
        targets.len(),
        "nothing was sent to a refused target: {requests:?}"
    );
    assert_eq!(plain.hits(), 0, "the plain http server was never contacted");
}

/// Three redirects are followed; a fourth is refused, under either
/// policy, and what it points to is never asked.
#[tokio::test(flavor = "multi_thread")]
async fn a_chain_of_more_than_three_redirects_is_refused() {
    // `getRepo` at origin.test starts a chain of `hops` redirects,
    // alternating between the two hosts, that ends at `/r/0`.
    let car = plain_repo(DID, REV, &posts(3, 20)).car;
    let hops = Arc::new(AtomicUsize::new(0));
    let chain = hops.clone();
    let server = https_server(move |port, host, path| {
        let other = if host == "origin.test" {
            "mirror.test"
        } else {
            "origin.test"
        };
        let left = match path.strip_prefix("/r/") {
            Some(n) => n.parse::<usize>().unwrap(),
            None => chain.load(Ordering::SeqCst),
        };
        if left == 0 {
            http_body("application/vnd.ipld.car", &car)
        } else {
            http_redirect(&format!("https://{other}:{port}/r/{}", left - 1))
        }
    });
    let origin = format!("https://origin.test:{}", server.port);
    let asked = |server: &HttpsServer| -> Vec<String> {
        server
            .requests()
            .into_iter()
            .map(|(_, path)| path)
            .filter(|path| path.starts_with("/r/"))
            .collect()
    };

    hops.store(3, Ordering::SeqCst);
    let mut w = start_workers_on(
        TestResolver::to(&origin),
        public_only(),
        1,
        None,
        public_only_client(),
    );
    let _cancel = w.dispatch(DID, 1).await;
    w.publish_until_barrier().await;
    assert!(
        matches!(w.report().await, RepoCommand::BackfillDone { .. }),
        "three redirects are followed"
    );
    w.handle.stop();
    assert_eq!(asked(&server), ["/r/2", "/r/1", "/r/0"]);

    server.requests.lock().unwrap().clear();
    hops.store(4, Ordering::SeqCst);
    let mut w = start_workers_on(
        TestResolver::to(&origin),
        public_only(),
        1,
        None,
        public_only_client(),
    );
    assert_eq!(
        w.failure(DID).await,
        (FailureKind::Error, "redirect_refused".to_string()),
        "a fourth redirect is refused"
    );
    w.handle.stop();
    assert_eq!(
        asked(&server),
        ["/r/3", "/r/2", "/r/1"],
        "the fourth redirect's target was never asked"
    );
}

/// A plain-http server on loopback whose `getRepo` starts a chain of
/// `hops` redirects that ends in the repo.
async fn redirecting_pds(hops: Arc<AtomicUsize>, car: Vec<u8>) -> (String, Arc<AtomicUsize>) {
    fn found(location: String) -> Response {
        (
            StatusCode::FOUND,
            [(axum::http::header::LOCATION, location)],
        )
            .into_response()
    }
    let served = Arc::new(AtomicUsize::new(0));
    let count = served.clone();
    let app = Router::new()
        .route(
            GET_REPO,
            get(move || {
                let left = hops.load(Ordering::SeqCst);
                async move { found(format!("/r/{}", left - 1)) }
            }),
        )
        .route(
            "/r/{left}",
            get(move |Path(left): Path<usize>| {
                let (car, count) = (car.clone(), count.clone());
                async move {
                    if left == 0 {
                        count.fetch_add(1, Ordering::SeqCst);
                        car.into_response()
                    } else {
                        found(format!("/r/{}", left - 1))
                    }
                }
            }),
        );
    (serve(app).await, served)
}

/// With `repos.allow_private_fetch` a redirect is followed without the
/// scheme and address checks: plain http, on loopback, whatever the
/// redirect status. The limit of three still holds.
#[tokio::test(flavor = "multi_thread")]
async fn with_allow_private_fetch_a_local_redirect_is_followed_up_to_the_limit() {
    let car = plain_repo(DID, REV, &posts(3, 20)).car;
    let (target, target_url) = start_pds().await;
    target.serve(DID, Reply::Car(car.clone()));
    let statuses = [
        "301 Moved Permanently",
        "302 Found",
        "307 Temporary Redirect",
        "308 Permanent Redirect",
    ];
    for status in statuses {
        let redirecting = raw_server(
            format!(
                "HTTP/1.1 {status}\r\nLocation: {target_url}{GET_REPO}?did={DID}\r\n\
                 Content-Length: 0\r\nConnection: close\r\n\r\n"
            )
            .into_bytes(),
        )
        .await;
        let mut w = start_workers(TestResolver::to(&redirecting), options(), 1);
        let _cancel = w.dispatch(DID, 1).await;
        w.publish_until_barrier().await;
        assert!(
            matches!(w.report().await, RepoCommand::BackfillDone { .. }),
            "{status}"
        );
        w.handle.stop();
    }
    assert_eq!(target.hits(), statuses.len(), "each redirect was followed");

    let hops = Arc::new(AtomicUsize::new(3));
    let (chained, served) = redirecting_pds(hops.clone(), car).await;
    let mut w = start_workers(TestResolver::to(&chained), options(), 1);
    let _cancel = w.dispatch(DID, 1).await;
    w.publish_until_barrier().await;
    assert!(matches!(w.report().await, RepoCommand::BackfillDone { .. }));
    w.handle.stop();
    assert_eq!(served.load(Ordering::SeqCst), 1);

    hops.store(4, Ordering::SeqCst);
    let mut w = start_workers(TestResolver::to(&chained), options(), 1);
    assert_eq!(
        w.failure(DID).await,
        (FailureKind::Error, "redirect_refused".to_string()),
        "the limit holds with the restrictions lifted"
    );
    w.handle.stop();
    assert_eq!(served.load(Ordering::SeqCst), 1, "the end was not reached");

    // A redirect that names no location cannot be followed.
    let nowhere = raw_server(
        b"HTTP/1.1 302 Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_vec(),
    )
    .await;
    let mut w = start_workers(TestResolver::to(&nowhere), options(), 1);
    assert_eq!(
        w.failure(DID).await,
        (FailureKind::Error, "redirect_refused".to_string())
    );
    w.handle.stop();
}

/// The same rules for a `did:web` document: a redirect to another
/// public `https` host is followed, one to a loopback address is
/// refused and reported as a refusal, not as "not found".
#[tokio::test(flavor = "multi_thread")]
async fn a_did_web_document_follows_a_redirect_only_to_a_public_https_host() {
    let location = Arc::new(Mutex::new(String::new()));
    let next = location.clone();
    let server = https_server(move |port, host, path| {
        if host == "web.test" {
            http_redirect(&next.lock().unwrap())
        } else if path == "/documents/did.json" {
            let did = format!("did:web:web.test%3A{port}");
            let document = did_document(&did, "https://pds.example.test");
            http_body("application/json", document.to_string().as_bytes())
        } else {
            b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_vec()
        }
    });
    let port = server.port;
    let did = format!("did:web:web.test%3A{port}");
    let cfg = crate::config::VerifyConfig::default();
    let identity = || {
        Identity::with_web_client(
            &cfg,
            FetchPolicy::PUBLIC_ONLY,
            crate::identity::FORCED_REFRESH_INTERVAL,
            public_only_client(),
        )
        .unwrap()
    };

    *location.lock().unwrap() = format!("https://mirror.test:{port}/documents/did.json");
    assert_eq!(
        identity().resolve(&did, false).await.map(|repo| repo.pds),
        Ok(Some("https://pds.example.test".to_string()))
    );
    assert_eq!(
        server.paths_at("mirror.test"),
        ["/documents/did.json"],
        "the document came from the host the redirect named"
    );

    for refused in [
        format!("https://127.0.0.1:{port}/documents/did.json"),
        format!("http://mirror.test:{port}/documents/did.json"),
        "https://10.0.0.5/documents/did.json".to_string(),
    ] {
        *location.lock().unwrap() = refused.clone();
        assert_eq!(
            identity().resolve(&did, false).await,
            Err(ResolveError::Refused),
            "a redirect to {refused}"
        );
    }
    assert_eq!(
        server.paths_at("mirror.test").len(),
        1,
        "no refused redirect was followed"
    );
    assert!(server.paths_at("127.0.0.1").is_empty());
}

/// End to end, for a repo over `repos.max_car_bytes`: it is fetched
/// once, left in `error` without a retry time, with the limit on its
/// row; its live events move the cursor and are not held; and a resync
/// fetches it again.
#[tokio::test(flavor = "multi_thread")]
async fn a_repo_over_the_size_limit_is_fetched_once_and_again_only_on_a_resync() {
    const LIMIT: u64 = 256 * 1024;
    let (pds, url) = start_pds().await;
    pds.serve(
        DID,
        Reply::Stream {
            chunk_bytes: 64 * 1024,
            chunks: 16,
        },
    );
    let p = pipeline(
        TestResolver::to(&url),
        BackfillOptions {
            max_car_bytes: LIMIT,
            ..options()
        },
    )
    .await;
    p.add(DID).await;
    let deadline = std::time::Instant::now() + WAIT;
    let row = loop {
        let row = p.row(DID).unwrap();
        if row.state == RepoState::Error {
            break row;
        }
        assert!(std::time::Instant::now() < deadline, "{row:?}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    assert_eq!(row.error.as_deref(), Some("car_too_large"));
    assert_eq!(row.next_attempt_at, None, "not retried on a timer");
    assert_eq!(row.max_car_bytes, Some(LIMIT));

    for seq in 1..=5u64 {
        p.input
            .send(PublishOp::Publish(
                live_commit(DID, &format!("3kzzzzzzzzzz{seq}")),
                seq,
            ))
            .await
            .unwrap();
    }
    p.wait_cursor(5).await;
    assert_eq!(p.store.gate_len().unwrap(), 0, "nothing is held back");
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(pds.hits(), 1, "fetched once");
    assert!(stream(&p.backend).await.is_empty());

    // The operator asks again (here the repo now fits).
    pds.serve(DID, Reply::Car(plain_repo(DID, REV, &posts(3, 20)).car));
    p.resync(DID).await;
    let row = p.wait_active(DID).await;
    assert_eq!(pds.hits(), 2);
    assert_eq!((row.error, row.max_car_bytes), (None, None));
    assert_eq!(row.rev.as_deref(), Some(REV));
    p.close().await;
}

/// A `did:web` DID names the host its document is fetched from. By
/// default a host that is not public `https` is refused, and reported
/// as such rather than as "not found"; with `allow_private_fetch` the
/// same DID resolves. The repo of a refused DID is an `error`, retried
/// with backoff like any other.
#[tokio::test(flavor = "multi_thread")]
async fn a_did_web_host_is_refused_unless_it_is_public() {
    let hits = Arc::new(AtomicUsize::new(0));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let did = format!("did:web:localhost%3A{port}");
    let app = {
        let (hits, did) = (hits.clone(), did.clone());
        Router::new().route(
            "/.well-known/did.json",
            get(move || {
                hits.fetch_add(1, Ordering::SeqCst);
                let document = did_document(&did, "https://pds.example.test");
                async move { axum::Json(document) }
            }),
        )
    };
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    let cfg = crate::config::VerifyConfig::default();

    // Default policy: `http://localhost:…` is refused outright.
    let identity = Identity::new(&cfg, FetchPolicy::PUBLIC_ONLY).unwrap();
    assert_eq!(
        identity.resolve(&did, false).await,
        Err(ResolveError::Refused)
    );
    // A name that resolves to a private address is refused by the
    // resolver of the restricted client.
    let (lookup, lookups) = lookup_to("10.0.0.9");
    let identity = Identity::with_options(
        &cfg,
        FetchPolicy::PUBLIC_ONLY,
        crate::identity::FORCED_REFRESH_INTERVAL,
        lookup,
    )
    .unwrap();
    assert_eq!(
        identity.resolve("did:web:internal.test", false).await,
        Err(ResolveError::Refused)
    );
    assert_eq!(lookups.load(Ordering::SeqCst), 1);
    assert_eq!(hits.load(Ordering::SeqCst), 0, "nothing was fetched");

    // The worker turns it into an error with its own reason.
    let p = pipeline_with(
        Arc::new(Identity::new(&cfg, FetchPolicy::PUBLIC_ONLY).unwrap()),
        public_only(),
    )
    .await;
    p.add(&did).await;
    let deadline = std::time::Instant::now() + WAIT;
    let row = loop {
        let row = p.row(&did).unwrap();
        if row.state == RepoState::Error {
            break row;
        }
        assert!(std::time::Instant::now() < deadline, "{row:?}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    assert_eq!(row.error.as_deref(), Some("fetch_target_refused"));
    assert!(row.next_attempt_at.is_some(), "retried with backoff");
    p.close().await;

    // Restrictions lifted: the same DID resolves.
    let identity = Identity::new(&cfg, FetchPolicy::ALLOW_PRIVATE).unwrap();
    assert_eq!(
        identity.resolve(&did, false).await.map(|repo| repo.pds),
        Ok(Some("https://pds.example.test".to_string()))
    );
    assert_eq!(hits.load(Ordering::SeqCst), 1);
}

// ─── The risk marker ───────────────────────────────────────────────

fn crashed_markers(store: &Store) -> Vec<(String, u64)> {
    let dir = tempfile::tempdir().unwrap();
    store.crash_copy_into(dir.path());
    Store::open(dir.path()).unwrap().risk_entries().unwrap()
}

async fn wait_markers(store: &Store, expected: &[(String, u64)]) {
    let deadline = std::time::Instant::now() + WAIT;
    loop {
        let markers = store.risk_entries().unwrap();
        if markers == expected {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "markers must become {expected:?}, are {markers:?}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// The crash-loop guard counts an unclean exit against a repo only if
/// the process died while that repo's fetched snapshot was being
/// parsed and verified. The worker therefore marks the repo durably
/// for exactly that part of a job: a crash while the repo is still
/// being fetched finds no marker, a crash during the parse finds it,
/// and it is gone again once the parse is over, successfully or not.
#[tokio::test(flavor = "multi_thread")]
async fn the_risk_marker_is_on_disk_only_while_a_fetched_repo_is_being_parsed() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(Store::open(dir.path()).unwrap());
    let (pds, url) = start_pds().await;
    pds.serve(DID, Reply::Car(plain_repo(DID, REV, &posts(200, 300)).car));
    pds.open.send_replace(false);
    let mut w = start_workers_on(
        TestResolver::to(&url),
        BackfillOptions {
            entry_bytes: 900,
            ..options()
        },
        1,
        Some(store.clone()),
        backfill::http_client(FetchPolicy::ALLOW_PRIVATE).unwrap(),
    );

    // The fetch is in flight: resolved, request sent, no answer yet.
    let _cancel = w.dispatch(DID, 6).await;
    pds.wait_hits(1).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(store.risk_entries().unwrap().is_empty());
    assert!(
        crashed_markers(&store).is_empty(),
        "a crash during the fetch leaves no marker"
    );

    // The repo arrives. Nobody takes the entries, so the verification
    // thread stops in the middle of the snapshot.
    pds.open.send_replace(true);
    let marked = vec![(DID.to_string(), 6)];
    wait_markers(&store, &marked).await;
    assert_eq!(
        crashed_markers(&store),
        marked,
        "a crash during the parse finds the marker on disk"
    );

    // The snapshot is taken to its end: the marker goes.
    let entries = w.publish_until_barrier().await;
    assert!(entries.len() > 20);
    assert!(matches!(
        w.report().await,
        RepoCommand::BackfillDone { generation: 6, .. }
    ));
    wait_markers(&store, &[]).await;
    assert!(crashed_markers(&store).is_empty());

    // A repo that is rejected leaves no marker either.
    pds.serve(OTHER, Reply::Car(b"this is not a CAR".to_vec()));
    let _cancel = w.dispatch(OTHER, 7).await;
    match w.report().await {
        RepoCommand::BackfillFailed {
            generation: 7,
            reason,
            ..
        } => assert_eq!(reason, "invalid_repo"),
        other => panic!("expected a failure, got {other:?}"),
    }
    wait_markers(&store, &[]).await;
    assert!(crashed_markers(&store).is_empty());
    w.handle.stop();
}

// ─── Tombstoned DIDs ───────────────────────────────────────────────

/// A DID the directory has tombstoned (HTTP 410) is gone for good: its
/// repo must end up `desynced`, not in `error` with a retry a minute
/// later.
///
/// This runs the production resolver, and through it proto-blue's
/// resolver at the pinned revision, against a directory that answers
/// 410. `identity::is_tombstoned` recognises that case by the text of
/// proto-blue's error, which nothing else pins. If a proto-blue update
/// rewords it, this test fails (the repo lands in `error`,
/// `resolve_failed`): update the match in `identity.rs`.
#[tokio::test(flavor = "multi_thread")]
async fn a_tombstoned_did_from_the_directory_leaves_the_repo_desynced() {
    let (_pds, pds_url) = start_pds().await;
    let plc = start_plc(DID, pds_url).await;
    let identity = Identity::new(
        &crate::config::VerifyConfig {
            plc_url: plc,
            ..Default::default()
        },
        FetchPolicy::ALLOW_PRIVATE,
    )
    .unwrap();
    let p = pipeline_with(Arc::new(identity), options()).await;
    let before = chrono::Utc::now().timestamp_millis();
    p.add("did:plc:tombstoned").await;
    // For contrast, a directory failure that is not a tombstone.
    p.add("did:plc:broken").await;

    let deadline = std::time::Instant::now() + WAIT;
    let (gone, broken) = loop {
        let gone = p.row("did:plc:tombstoned").unwrap();
        let broken = p.row("did:plc:broken").unwrap();
        let settled = |row: &RepoRow| matches!(row.state, RepoState::Desynced | RepoState::Error);
        if settled(&gone) && settled(&broken) {
            break (gone, broken);
        }
        assert!(std::time::Instant::now() < deadline, "{gone:?} {broken:?}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    assert_eq!(
        (gone.state, gone.error.as_deref()),
        (RepoState::Desynced, Some("did_not_found")),
        "a 410 from the directory must be recognised as a tombstone; if this fails after a \
         proto-blue update, its error text changed: see identity::is_tombstoned"
    );
    let wait = gone.next_attempt_at.unwrap() - before;
    assert!(
        (86_390_000..=86_420_000).contains(&wait),
        "desynced_retry_hours, got {wait} ms"
    );
    assert_eq!(
        (broken.state, broken.error.as_deref()),
        (RepoState::Error, Some("resolve_failed")),
        "a 500 is a failure worth retrying, not a tombstone"
    );
    p.close().await;
}

// ─── The production resolver behind the workers ────────────────────

/// A directory that serves, for `did`, a document with whatever
/// signing key is currently set, and counts its requests.
async fn start_keyed_plc(
    did: &'static str,
    pds: String,
    key: Arc<Mutex<String>>,
    hits: Arc<AtomicUsize>,
) -> String {
    let app = Router::new().route(
        "/{did}",
        get(move |Path(asked): Path<String>| {
            hits.fetch_add(1, Ordering::SeqCst);
            let mut document = did_document(did, &pds);
            let multibase = key
                .lock()
                .unwrap()
                .trim_start_matches("did:key:")
                .to_string();
            document["verificationMethod"][0]["publicKeyMultibase"] = json!(multibase);
            async move {
                if asked == did {
                    axum::Json(document).into_response()
                } else {
                    StatusCode::NOT_FOUND.into_response()
                }
            }
        }),
    );
    serve(app).await
}

/// With the production resolver: the signature check of
/// a snapshot runs on the verification thread and asks the shared
/// resolver for a refresh when the cached key does not verify.
///
/// The account rotated its key after its document was cached: the
/// snapshot fails against the cached key, one request to the directory
/// brings the new one, and the backfill completes. A snapshot signed by
/// somebody else right after that fails without another request (the
/// forced refresh is limited per DID), and leaves the repo in `error`.
#[tokio::test(flavor = "multi_thread")]
async fn a_backfill_refreshes_a_rotated_key_once_through_the_production_resolver() {
    let old = P256Keypair::generate();
    let new = P256Keypair::generate();
    let forger = P256Keypair::generate();
    let records = posts(5, 40);
    let (pds, pds_url) = start_pds().await;
    pds.serve(
        DID,
        Reply::Car(build_repo(DID, REV, &records, Some(&new), |_, _| {}).car),
    );
    let key = Arc::new(Mutex::new(old.did()));
    let hits = Arc::new(AtomicUsize::new(0));
    let plc = start_keyed_plc(DID, pds_url, key.clone(), hits.clone()).await;
    let identity = Arc::new(
        Identity::new(
            &crate::config::VerifyConfig {
                plc_url: plc,
                ..Default::default()
            },
            FetchPolicy::ALLOW_PRIVATE,
        )
        .unwrap(),
    );

    // The document with the old key is cached; then the key rotates.
    assert_eq!(
        identity.resolve(DID, false).await.unwrap().signing_key,
        Some(old.did())
    );
    *key.lock().unwrap() = new.did();
    assert_eq!(hits.load(Ordering::SeqCst), 1);

    let p = pipeline_with(
        identity.clone(),
        BackfillOptions {
            verify: VerifyMode::Drop,
            ..options()
        },
    )
    .await;
    p.add(DID).await;
    let row = p.wait_active(DID).await;
    assert_eq!(row.rev.as_deref(), Some(REV));
    assert_eq!(
        hits.load(Ordering::SeqCst),
        2,
        "the cached key failed and exactly one refresh fetched the new one"
    );
    let published: usize = stream(&p.backend)
        .await
        .iter()
        .map(|(_, data, _)| data["ops"].as_array().unwrap().len())
        .sum();
    assert_eq!(published, 5);

    // The PDS now serves a snapshot signed by somebody else.
    pds.serve(
        DID,
        Reply::Car(build_repo(DID, "3kzzzzzzzzzzz", &records, Some(&forger), |_, _| {}).car),
    );
    p.resync(DID).await;
    let deadline = std::time::Instant::now() + WAIT;
    let row = loop {
        let row = p.row(DID).unwrap();
        if row.state == RepoState::Error {
            break row;
        }
        assert!(std::time::Instant::now() < deadline, "{row:?}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    assert_eq!(row.error.as_deref(), Some("invalid_repo"));
    assert_eq!(
        hits.load(Ordering::SeqCst),
        2,
        "a second failure inside the refresh interval costs the directory nothing"
    );
    assert_eq!(pds.hits(), 2);
    p.close().await;
}
