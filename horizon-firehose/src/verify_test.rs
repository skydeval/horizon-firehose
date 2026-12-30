//! Tests for signature verification: the tree walk, the check of one
//! event, the inversion check of a commit with `prevData`, the verifier
//! stage, and the resolver's single-flight, invalidation and bounded
//! refresh.
//!
//! Repos are built with proto-blue's own tree and commit writers and
//! signed with generated keys. The resolver is a mock where the test
//! decides what a DID resolves to, and the production [`Identity`]
//! against a local mock directory where its own behaviour is the
//! subject.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use futures_util::SinkExt;
use proptest::prelude::*;
use proto_blue_crypto::{Keypair, P256Keypair, Signer};
use proto_blue_lex_data::{Cid, LexValue};
use proto_blue_repo::mst::{Mst, NodeData, TreeEntry, serialize_node_data};
use proto_blue_repo::{
    BlockMap, MstNode, RepoError, SignedCommit, UnsignedCommit, blocks_to_car, proof_for_key,
    sign_commit, verify_key_in_proof,
};
use serde_json::{Value, json};
use tokio::sync::{mpsc, watch};
use tokio::time::timeout;

use crate::backend::{InMemoryBackend, StreamBackend};
use crate::config::{OversizePolicy, RelayConfig, VerifyConfig, VerifyMode};
use crate::cursor::Cursors;
use crate::decoder::{self, DecodedFrame, decode_frame, decode_frame_with_proof};
use crate::event::{Capabilities, CommitEvent, Event, IdentityEvent, Operation, SyncEvent};
use crate::fetch_guard::{self, FetchPolicy};
use crate::gate::{self, BackfillWiring, GateOptions};
use crate::identity::{Identity, RepoResolver, ResolveError, ResolvedRepo};
use crate::metrics::Metrics;
use crate::publisher::{self, PublishOp, PublisherOptions};
use crate::repos::{RepoCommand, RepoRow, RepoState, Repos, command_channel};
use crate::router::{self, RouterOptions};
use crate::store::Store;
use crate::verify::{
    self, KeyLookup, Outcome, Proof, VerifierHandle, VerifierOptions, lookup_key, verify_event,
};
use crate::ws_reader::{self, WsReaderOptions};

const DID: &str = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa";
const OTHER: &str = "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb";
const THIRD: &str = "did:plc:cccccccccccccccccccccccc";
const RELAY: &str = "wss://relay.test";
const REV: &str = "3kmmmmmmmmmmm";
const TIME: &str = "2026-11-27T00:00:00.000Z";
const WAIT: Duration = Duration::from_secs(10);
const LOOKUP: Duration = Duration::from_secs(2);

// ─── Building repos, commits and frames ────────────────────────────

/// The record at `key`: its `$type` is the key's collection and its
/// text is the key.
fn record(key: &str) -> LexValue {
    let collection = key.split('/').next().unwrap_or_default();
    let mut map = BTreeMap::new();
    map.insert("$type".to_string(), LexValue::String(collection.into()));
    map.insert("text".to_string(), LexValue::String(key.into()));
    LexValue::Map(map)
}

fn post_key(n: usize) -> String {
    format!("app.bsky.feed.post/3kpost{n:06}")
}

fn like_key(n: usize) -> String {
    format!("app.bsky.feed.like/3klike{n:06}")
}

/// A repo's records and tree.
struct Repo {
    did: String,
    /// Record blocks and every tree node.
    blocks: BlockMap,
    /// Root of the tree (`commit.data`).
    data: Cid,
    mst: MstNode,
    cids: HashMap<String, Cid>,
}

fn repo_with(did: &str, keys: &[String]) -> Repo {
    let mut mst = MstNode::empty();
    let mut blocks = BlockMap::new();
    let mut cids = HashMap::new();
    for key in keys {
        let cid = blocks.add_value(&record(key)).unwrap();
        mst = mst.add(key, cid.clone()).unwrap();
        cids.insert(key.clone(), cid);
    }
    let (data, tree) = mst.get_all_blocks().unwrap();
    blocks.add_map(&tree);
    Repo {
        did: did.to_string(),
        blocks,
        data,
        mst,
        cids,
    }
}

/// `posts` posts and three likes.
fn repo(did: &str, posts: usize) -> Repo {
    let mut keys: Vec<String> = (0..posts).map(post_key).collect();
    keys.extend((0..3).map(like_key));
    repo_with(did, &keys)
}

impl Repo {
    fn cid(&self, path: &str) -> String {
        self.cids[path].to_string()
    }

    /// The signed commit block of this repo at `rev`.
    fn commit(&self, rev: &str, signer: &dyn Signer) -> (Cid, Vec<u8>) {
        let unsigned =
            UnsignedCommit::new(self.did.clone(), self.data.clone(), rev.to_string(), None);
        let signed = sign_commit(&unsigned, signer).unwrap();
        (signed.cid().unwrap(), signed.to_cbor().unwrap())
    }

    /// Everything a frame would carry: the commit, the whole tree and
    /// the records.
    fn proof(&self, rev: &str, signer: &dyn Signer) -> (String, Proof) {
        let (cid, bytes) = self.commit(rev, signer);
        let mut blocks = self.blocks.clone();
        blocks.set(cid.clone(), bytes);
        (
            cid.to_string(),
            Proof {
                commit: Some(cid),
                blocks,
                inversion: None,
            },
        )
    }

    fn create(&self, path: &str) -> Operation {
        Operation {
            action: "create".into(),
            path: path.into(),
            cid: Some(self.cid(path)),
            record: Some(json!({
                "$type": path.split('/').next().unwrap_or_default(),
                "text": path,
            })),
        }
    }
}

fn delete(path: &str) -> Operation {
    Operation {
        action: "delete".into(),
        path: path.into(),
        cid: None,
        record: None,
    }
}

fn commit_event(did: &str, rev: &str, commit: &str, ops: Vec<Operation>) -> Event {
    Event::Commit(CommitEvent {
        repo: did.into(),
        commit: commit.into(),
        rev: rev.into(),
        since: None,
        ops,
        time: TIME.into(),
        relay: RELAY.into(),
    })
}

/// A verifiable commit of `repo` that creates its first post.
fn good_commit(repo: &Repo, rev: &str, signer: &dyn Signer) -> (Event, Proof) {
    let (cid, proof) = repo.proof(rev, signer);
    (
        commit_event(&repo.did, rev, &cid, vec![repo.create(&post_key(0))]),
        proof,
    )
}

fn frame(kind: &str, body: BTreeMap<String, LexValue>) -> Vec<u8> {
    let mut header = BTreeMap::new();
    header.insert("t".to_string(), LexValue::String(kind.into()));
    header.insert("op".to_string(), LexValue::Integer(1));
    let mut out = proto_blue_lex_cbor::encode(&LexValue::Map(header)).unwrap();
    out.extend(proto_blue_lex_cbor::encode(&LexValue::Map(body)).unwrap());
    out
}

/// A `#commit` frame for `repo` at `rev`, signed by `signer`, with the
/// ops `(action, path, cid)`. `blocks` is what the frame's CAR holds
/// besides the commit block.
fn commit_frame_with(
    repo: &Repo,
    rev: &str,
    signer: &dyn Signer,
    seq: u64,
    ops: &[(&str, String, Option<Cid>)],
    blocks: &BlockMap,
) -> Vec<u8> {
    let (commit_cid, commit_bytes) = repo.commit(rev, signer);
    let mut car_blocks = blocks.clone();
    car_blocks.set(commit_cid.clone(), commit_bytes);
    let car = blocks_to_car(Some(&commit_cid), &car_blocks).unwrap();
    let ops = ops
        .iter()
        .map(|(action, path, cid)| {
            let mut op = BTreeMap::new();
            op.insert("action".to_string(), LexValue::String((*action).into()));
            op.insert("path".to_string(), LexValue::String(path.clone()));
            op.insert(
                "cid".to_string(),
                match cid {
                    Some(cid) => LexValue::Cid(cid.clone()),
                    None => LexValue::Null,
                },
            );
            LexValue::Map(op)
        })
        .collect();
    let mut body = BTreeMap::new();
    body.insert("seq".to_string(), LexValue::Integer(seq as i64));
    body.insert("repo".to_string(), LexValue::String(repo.did.clone()));
    body.insert("commit".to_string(), LexValue::Cid(commit_cid));
    body.insert("rev".to_string(), LexValue::String(rev.into()));
    body.insert("since".to_string(), LexValue::Null);
    body.insert("time".to_string(), LexValue::String(TIME.into()));
    body.insert("blocks".to_string(), LexValue::Bytes(car));
    body.insert("ops".to_string(), LexValue::Array(ops));
    frame("#commit", body)
}

/// A `#commit` frame that creates `paths`, carrying the whole repo.
fn commit_frame(
    repo: &Repo,
    rev: &str,
    signer: &dyn Signer,
    seq: u64,
    paths: &[String],
) -> Vec<u8> {
    let ops: Vec<(&str, String, Option<Cid>)> = paths
        .iter()
        .map(|path| ("create", path.clone(), Some(repo.cids[path].clone())))
        .collect();
    commit_frame_with(repo, rev, signer, seq, &ops, &repo.blocks)
}

/// A `#sync` frame whose `blocks` is a CAR of the signed commit.
fn sync_frame(repo: &Repo, rev: &str, signer: &dyn Signer, seq: u64) -> Vec<u8> {
    let (commit_cid, commit_bytes) = repo.commit(rev, signer);
    let mut blocks = BlockMap::new();
    blocks.set(commit_cid.clone(), commit_bytes);
    let car = blocks_to_car(Some(&commit_cid), &blocks).unwrap();
    let mut body = BTreeMap::new();
    body.insert("seq".to_string(), LexValue::Integer(seq as i64));
    body.insert("did".to_string(), LexValue::String(repo.did.clone()));
    body.insert("rev".to_string(), LexValue::String(rev.into()));
    body.insert("time".to_string(), LexValue::String(TIME.into()));
    body.insert("blocks".to_string(), LexValue::Bytes(car));
    frame("#sync", body)
}

// ─── Mock resolver ─────────────────────────────────────────────────

#[derive(Clone)]
enum Answer {
    Key(String),
    /// A lookup answers `cached`, a refresh answers `fresh`.
    Rotated {
        cached: String,
        fresh: String,
    },
    /// A document with no signing key.
    NoKey,
    NotFound,
    Refused,
    Fails,
    /// The first `n` lookups fail, then the key is returned.
    FailsFirst(usize, String),
    /// Answers after a delay.
    Slow(Duration, String),
    /// Never answers.
    Hangs,
}

#[derive(Default)]
struct MockResolver {
    answers: Mutex<HashMap<String, Answer>>,
    /// `resolve <did>`, `refresh <did>` and `invalidate <did>`, in call
    /// order.
    log: Mutex<Vec<String>>,
    in_flight: AtomicUsize,
    max_in_flight: AtomicUsize,
}

impl MockResolver {
    fn new(answers: &[(&str, Answer)]) -> Arc<Self> {
        let resolver = Self::default();
        for (did, answer) in answers {
            resolver.set(did, answer.clone());
        }
        Arc::new(resolver)
    }

    fn set(&self, did: &str, answer: Answer) {
        self.answers.lock().unwrap().insert(did.to_string(), answer);
    }

    fn log(&self) -> Vec<String> {
        self.log.lock().unwrap().clone()
    }

    fn calls(&self, prefix: &str) -> usize {
        self.log().iter().filter(|l| l.starts_with(prefix)).count()
    }
}

impl RepoResolver for MockResolver {
    async fn resolve(&self, did: &str, refresh: bool) -> Result<ResolvedRepo, ResolveError> {
        let nth = {
            let mut log = self.log.lock().unwrap();
            let verb = if refresh { "refresh" } else { "resolve" };
            log.push(format!("{verb} {did}"));
            log.iter()
                .filter(|l| l.as_str() == format!("resolve {did}"))
                .count()
        };
        let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_in_flight.fetch_max(now, Ordering::SeqCst);
        let answer = self.answers.lock().unwrap().get(did).cloned();
        let key = |key: String| {
            Ok(ResolvedRepo {
                pds: Some("https://pds.example.test".into()),
                signing_key: Some(key),
            })
        };
        let result = match answer {
            None | Some(Answer::NotFound) => Err(ResolveError::NotFound),
            Some(Answer::Key(k)) => key(k),
            Some(Answer::Rotated { cached, fresh }) => key(if refresh { fresh } else { cached }),
            Some(Answer::NoKey) => Ok(ResolvedRepo {
                pds: None,
                signing_key: None,
            }),
            Some(Answer::Refused) => Err(ResolveError::Refused),
            Some(Answer::Fails) => Err(ResolveError::Failed("directory down".into())),
            Some(Answer::FailsFirst(n, k)) => {
                if nth <= n {
                    Err(ResolveError::Failed("directory hiccup".into()))
                } else {
                    key(k)
                }
            }
            Some(Answer::Slow(delay, k)) => {
                tokio::time::sleep(delay).await;
                key(k)
            }
            Some(Answer::Hangs) => std::future::pending().await,
        };
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
        result
    }

    async fn invalidate(&self, did: &str) {
        self.log.lock().unwrap().push(format!("invalidate {did}"));
    }
}

async fn check(resolver: &MockResolver, event: &Event, proof: &Proof) -> Outcome {
    verify_event(resolver, event, proof, LOOKUP).await
}

fn failed(outcome: &Outcome) -> &str {
    match outcome {
        Outcome::Failed(why) => why,
        other => panic!("expected a failed verification, got {other:?}"),
    }
}

/// The reason of a commit whose ops are not the change it made.
fn not_the_change(outcome: &Outcome) -> &str {
    match outcome {
        Outcome::InversionFailed(why) => why,
        other => panic!("expected a failed inversion, got {other:?}"),
    }
}

fn unresolvable(outcome: &Outcome) -> &str {
    match outcome {
        Outcome::Unresolvable(why) => why,
        other => panic!("expected an unresolvable event, got {other:?}"),
    }
}

const VERIFIED: Outcome = Outcome::Verified { incomplete: false };

// ─── The tree walk ─────────────────────────────────────────────────

fn value_for(key: &str) -> Cid {
    proto_blue_lex_cbor::cid_for_lex(&LexValue::String(key.into())).unwrap()
}

/// `lookup_key` and proto-blue's `verify_key_in_proof` must say the
/// same about `key`.
fn assert_agrees(blocks: &BlockMap, root: &Cid, key: &str) {
    let ours = lookup_key(blocks, root, key);
    match verify_key_in_proof(blocks, root, key, None) {
        Err(RepoError::MissingBlock(_)) => assert_eq!(ours, KeyLookup::Incomplete, "{key}"),
        Err(other) => panic!("the reference failed on {key}: {other}"),
        Ok(true) => assert_eq!(ours, KeyLookup::Absent, "{key}"),
        Ok(false) => match ours {
            KeyLookup::Found(cid) => assert!(
                verify_key_in_proof(blocks, root, key, Some(&cid)).unwrap(),
                "{key}: the reference finds a different value than {cid}"
            ),
            other => panic!("{key}: the reference finds the key, the walker says {other:?}"),
        },
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    /// The iterative walker has the semantics of proto-blue's
    /// recursive `verify_key_in_proof`, on whole trees and on partial
    /// proofs (the blocks on the path to one key only), for keys that
    /// are present, absent, and undecidable.
    #[test]
    fn the_walker_agrees_with_proto_blue_on_generated_trees(
        keys in proptest::collection::btree_set("(app\\.a|app\\.b|com\\.c)/[a-z0-9]{1,6}", 1..80),
        probes in proptest::collection::vec("(app\\.a|app\\.b|com\\.c|zz\\.z)/[a-z0-9]{1,6}", 0..24),
        pick in any::<proptest::sample::Index>(),
    ) {
        let mut mst = MstNode::empty();
        for key in &keys {
            mst = mst.add(key, value_for(key)).unwrap();
        }
        let (root, all) = mst.get_all_blocks().unwrap();
        let every: Vec<&String> = keys.iter().chain(probes.iter()).collect();

        // The whole tree: every key is decidable, and a present key is
        // found with the value it was added with.
        for key in &every {
            assert_agrees(&all, &root, key);
        }
        for key in &keys {
            prop_assert_eq!(lookup_key(&all, &root, key), KeyLookup::Found(value_for(key)));
        }

        // A partial proof: only the nodes on the path to one key.
        let present: Vec<&String> = keys.iter().collect();
        let target = present[pick.index(present.len())];
        let partial = proof_for_key(&mst, target).unwrap();
        prop_assert_eq!(lookup_key(&partial, &root, target), KeyLookup::Found(value_for(target)));
        for key in &every {
            assert_agrees(&partial, &root, key);
        }
        // No blocks at all: nothing is decidable.
        prop_assert_eq!(lookup_key(&BlockMap::new(), &root, target), KeyLookup::Incomplete);
    }
}

/// A tree that is a chain of `levels` nodes: every node but the last
/// has only a left child, and the last holds one leaf, `key → value`.
fn chain(levels: usize, key: &str, value: &Cid) -> (Cid, BlockMap) {
    let mut blocks = BlockMap::new();
    let mut node = blocks
        .add_value(&serialize_node_data(&NodeData {
            left: None,
            entries: vec![TreeEntry {
                prefix_len: 0,
                key_suffix: key.as_bytes().to_vec(),
                value: value.clone(),
                tree: None,
            }],
        }))
        .unwrap();
    for _ in 1..levels {
        node = blocks
            .add_value(&serialize_node_data(&NodeData {
                left: Some(node),
                entries: vec![],
            }))
            .unwrap();
    }
    (node, blocks)
}

/// The walk gives up after 64 nodes, exactly, and a chain far deeper
/// than any stack is answered the same way without recursing over it.
/// (This test runs on a test thread, with a 2 MiB stack.)
#[test]
fn the_walk_stops_after_64_levels_however_deep_the_chain() {
    let key = "app.a/key";
    let value = value_for(key);
    let (root, blocks) = chain(64, key, &value);
    assert_eq!(
        lookup_key(&blocks, &root, key),
        KeyLookup::Found(value.clone())
    );
    assert_eq!(lookup_key(&blocks, &root, "app.a/aaa"), KeyLookup::Absent);

    for levels in [65, 1_000, 100_000] {
        let (root, blocks) = chain(levels, key, &value);
        match lookup_key(&blocks, &root, key) {
            KeyLookup::Invalid(why) => assert!(why.contains("deeper than 64"), "{why}"),
            other => panic!("{levels} levels must be refused, got {other:?}"),
        }
    }
}

/// Nodes that are not tree nodes, or that a careless walker would
/// panic on, are `Invalid` or simply answered.
#[test]
fn malformed_tree_nodes_do_not_panic_the_walk() {
    let value = value_for("v");
    // The root is not a tree node at all.
    let mut blocks = BlockMap::new();
    let root = blocks
        .add_value(&LexValue::String("not a node".into()))
        .unwrap();
    assert!(matches!(
        lookup_key(&blocks, &root, "app.a/key"),
        KeyLookup::Invalid(_)
    ));

    // A prefix length far beyond the previous key, a suffix that is not
    // UTF-8, and a prefix length that lands inside a multi-byte
    // character of the previous key.
    let mut blocks = BlockMap::new();
    let root = blocks
        .add_value(&serialize_node_data(&NodeData {
            left: None,
            entries: vec![
                TreeEntry {
                    prefix_len: 0,
                    key_suffix: "app.a/\u{00e9}\u{00e9}".as_bytes().to_vec(),
                    value: value.clone(),
                    tree: None,
                },
                TreeEntry {
                    prefix_len: 7,
                    key_suffix: vec![0xFF, 0xFE],
                    value: value.clone(),
                    tree: None,
                },
                TreeEntry {
                    prefix_len: usize::MAX >> 1,
                    key_suffix: b"zzz".to_vec(),
                    value: value.clone(),
                    tree: None,
                },
            ],
        }))
        .unwrap();
    for key in ["app.a/key", "app.a/\u{00e9}\u{00e9}", "zzzz", ""] {
        let result = lookup_key(&blocks, &root, key);
        assert!(
            matches!(result, KeyLookup::Found(_) | KeyLookup::Absent),
            "{key:?}: {result:?}"
        );
    }
    assert_eq!(
        lookup_key(&blocks, &root, "app.a/\u{00e9}\u{00e9}"),
        KeyLookup::Found(value)
    );
}

// ─── One event ─────────────────────────────────────────────────────

/// Valid and invalid signatures with generated keys. A genuine
/// commit verifies with no refresh; one signed with another key fails,
/// after exactly one refresh; an unsigned one fails.
#[tokio::test]
async fn a_commit_verifies_only_against_the_accounts_signing_key() {
    let key = P256Keypair::generate();
    let other = P256Keypair::generate();
    let repo = repo(DID, 12);
    let resolver = MockResolver::new(&[(DID, Answer::Key(key.did()))]);

    let (event, proof) = good_commit(&repo, REV, &key);
    assert_eq!(check(&resolver, &event, &proof).await, VERIFIED);
    assert_eq!(resolver.log(), vec![format!("resolve {DID}")]);

    // Creates, an update and a delete of an absent key, all true.
    let (cid, proof) = repo.proof(REV, &key);
    let mut update = repo.create(&post_key(3));
    update.action = "update".into();
    let event = commit_event(
        DID,
        REV,
        &cid,
        vec![
            repo.create(&post_key(1)),
            update,
            repo.create(&like_key(2)),
            delete("app.bsky.feed.post/3kgone000000"),
        ],
    );
    assert_eq!(check(&resolver, &event, &proof).await, VERIFIED);
    // An op-less commit is the signature alone.
    let event = commit_event(DID, REV, &cid, vec![]);
    assert_eq!(check(&resolver, &event, &proof).await, VERIFIED);

    // Signed by someone else.
    let resolver = MockResolver::new(&[(DID, Answer::Key(key.did()))]);
    let (event, proof) = good_commit(&repo, REV, &other);
    let outcome = check(&resolver, &event, &proof).await;
    assert!(failed(&outcome).contains("signature"), "{outcome:?}");
    assert_eq!(
        resolver.log(),
        vec![format!("resolve {DID}"), format!("refresh {DID}")],
        "a failure is final only after one refresh of the key"
    );

    // A signature of zeroes.
    let (cid, mut proof) = repo.proof(REV, &key);
    let commit_cid = proof.commit.clone().unwrap();
    let mut commit = SignedCommit::from_lex_value(
        &proto_blue_lex_cbor::decode(proof.blocks.get(&commit_cid).unwrap()).unwrap(),
    )
    .unwrap();
    commit.sig = vec![0u8; 64];
    let forged_cid = commit.cid().unwrap();
    proof
        .blocks
        .set(forged_cid.clone(), commit.to_cbor().unwrap());
    proof.commit = Some(forged_cid);
    let event = commit_event(DID, REV, &cid, vec![repo.create(&post_key(0))]);
    assert!(failed(&check(&resolver, &event, &proof).await).contains("signature"));
}

/// A forged op under a genuine signature. The commit and its
/// signature are the account's own; what the frame says the commit did
/// is not. Every such op fails the event, and it fails on the blocks
/// alone: no lookup of the key is made for it.
#[tokio::test]
async fn a_forged_op_under_a_genuine_signature_fails_the_claim_check() {
    let key = P256Keypair::generate();
    let repo = repo(DID, 12);
    let (cid, proof) = repo.proof(REV, &key);
    let resolver = MockResolver::new(&[(DID, Answer::Key(key.did()))]);

    // The relay swapped the record: the op names another record's CID.
    let mut swapped = repo.create(&post_key(0));
    swapped.cid = Some(repo.cid(&post_key(1)));
    // A create for a path the signed tree does not have.
    let mut invented = repo.create(&post_key(0));
    invented.path = "app.bsky.feed.post/3kinvented00".into();
    // A delete of a record the signed tree still has.
    let lying_delete = delete(&post_key(2));
    // A create with no CID, a CID that is not one, an unknown action.
    let mut no_cid = repo.create(&post_key(0));
    no_cid.cid = None;
    let mut bad_cid = repo.create(&post_key(0));
    bad_cid.cid = Some("not-a-cid".into());
    let mut odd = repo.create(&post_key(0));
    odd.action = "replace".into();

    for (name, forged) in [
        ("swapped record", swapped),
        ("invented record", invented),
        ("lying delete", lying_delete),
        ("no cid", no_cid),
        ("bad cid", bad_cid),
        ("unknown action", odd),
    ] {
        // Among honest ops, to show one bad op is enough.
        let event = commit_event(
            DID,
            REV,
            &cid,
            vec![repo.create(&post_key(5)), forged, repo.create(&post_key(6))],
        );
        let outcome = check(&resolver, &event, &proof).await;
        let why = failed(&outcome);
        assert!(!why.contains("signature"), "{name}: {why}");
    }
    assert!(
        resolver.log().is_empty(),
        "a frame the blocks contradict is rejected without resolving anything"
    );

    // The same ops, told truthfully, verify.
    let event = commit_event(
        DID,
        REV,
        &cid,
        vec![repo.create(&post_key(0)), repo.create(&post_key(2))],
    );
    assert_eq!(check(&resolver, &event, &proof).await, VERIFIED);
}

/// The commit block must be the one the frame names, and must be about
/// this repo at this rev: a genuine commit of another account, or an
/// older genuine commit of the same account, proves nothing here.
#[tokio::test]
async fn the_signed_commit_must_be_for_this_repo_at_this_rev() {
    let key = P256Keypair::generate();
    let repo = repo(DID, 4);
    let resolver = MockResolver::new(&[
        (DID, Answer::Key(key.did())),
        (OTHER, Answer::Key(key.did())),
    ]);
    let (cid, proof) = repo.proof(REV, &key);

    // The event claims another repo.
    let event = commit_event(OTHER, REV, &cid, vec![]);
    assert!(failed(&check(&resolver, &event, &proof).await).contains("the event says"));
    // The event claims another rev.
    let event = commit_event(DID, "3kzzzzzzzzzzz", &cid, vec![]);
    assert!(failed(&check(&resolver, &event, &proof).await).contains("rev"));

    // The commit block is missing, or the frame named none.
    let event = commit_event(DID, REV, &cid, vec![]);
    let mut without = Proof {
        commit: proof.commit.clone(),
        blocks: repo.blocks.clone(),
        inversion: None,
    };
    assert!(failed(&check(&resolver, &event, &without).await).contains("not among"));
    without.commit = None;
    assert!(failed(&check(&resolver, &event, &without).await).contains("no commit block"));

    // The block at the commit CID is not a commit.
    let mut blocks = repo.blocks.clone();
    let junk = blocks.add_value(&LexValue::String("junk".into())).unwrap();
    let not_a_commit = Proof {
        commit: Some(junk),
        blocks,
        inversion: None,
    };
    assert!(matches!(
        check(&resolver, &event, &not_a_commit).await,
        Outcome::Failed(_)
    ));
    assert!(resolver.log().is_empty());
}

/// An incomplete proof counts and passes. When the frame lacks a
/// tree node an op depends on, the op cannot be decided either way: the
/// event passes on its signature, flagged. A bad signature still fails
/// it, and an op the blocks that *are* there contradict still fails it.
#[tokio::test]
async fn an_incomplete_proof_passes_on_the_signature_and_is_flagged() {
    let key = P256Keypair::generate();
    let other = P256Keypair::generate();
    let repo = repo(DID, 40);
    let resolver = MockResolver::new(&[(DID, Answer::Key(key.did()))]);
    let incomplete = Outcome::Verified { incomplete: true };

    // Only the commit block: no tree node at all.
    let (commit_cid, commit_bytes) = repo.commit(REV, &key);
    let mut only_commit = BlockMap::new();
    only_commit.set(commit_cid.clone(), commit_bytes.clone());
    let bare = Proof {
        commit: Some(commit_cid.clone()),
        blocks: only_commit,
        inversion: None,
    };
    let event = commit_event(
        DID,
        REV,
        &commit_cid.to_string(),
        vec![repo.create(&post_key(0))],
    );
    assert_eq!(check(&resolver, &event, &bare).await, incomplete);

    // The path to one key only: that op is decided, another is not.
    let mut partial = proof_for_key(&repo.mst, &post_key(0)).unwrap();
    partial.set(commit_cid.clone(), commit_bytes);
    let undecided = (0..40)
        .map(post_key)
        .find(|key| lookup_key(&partial, &repo.data, key) == KeyLookup::Incomplete)
        .expect("a 40-record tree has more than one node");
    let partial = Proof {
        commit: Some(commit_cid.clone()),
        blocks: partial,
        inversion: None,
    };
    let event = commit_event(
        DID,
        REV,
        &commit_cid.to_string(),
        vec![repo.create(&post_key(0)), repo.create(&undecided)],
    );
    assert_eq!(check(&resolver, &event, &partial).await, incomplete);
    // Decided ops only: complete.
    let event = commit_event(
        DID,
        REV,
        &commit_cid.to_string(),
        vec![repo.create(&post_key(0))],
    );
    assert_eq!(check(&resolver, &event, &partial).await, VERIFIED);

    // An undecidable op does not excuse a contradicted one.
    let mut swapped = repo.create(&post_key(0));
    swapped.cid = Some(repo.cid(&post_key(1)));
    let event = commit_event(
        DID,
        REV,
        &commit_cid.to_string(),
        vec![repo.create(&undecided), swapped],
    );
    assert!(matches!(
        check(&resolver, &event, &partial).await,
        Outcome::Failed(_)
    ));

    // Nor a bad signature.
    let (forged_cid, forged_bytes) = repo.commit(REV, &other);
    let mut blocks = BlockMap::new();
    blocks.set(forged_cid.clone(), forged_bytes);
    let forged = Proof {
        commit: Some(forged_cid.clone()),
        blocks,
        inversion: None,
    };
    let event = commit_event(
        DID,
        REV,
        &forged_cid.to_string(),
        vec![repo.create(&post_key(0))],
    );
    assert!(failed(&check(&resolver, &event, &forged).await).contains("signature"));
}

/// `#sync`: the commit in its blocks is checked the same way.
#[tokio::test]
async fn a_sync_is_verified_by_the_commit_it_carries() {
    let key = P256Keypair::generate();
    let other = P256Keypair::generate();
    let repo = repo(DID, 2);
    let resolver = MockResolver::new(&[(DID, Answer::Key(key.did()))]);
    let sync = |rev: &str| {
        Event::Sync(SyncEvent {
            did: DID.into(),
            rev: rev.into(),
            time: Some(TIME.into()),
            relay: RELAY.into(),
        })
    };
    let proof_by = |signer: &dyn Signer| {
        let (cid, bytes) = repo.commit(REV, signer);
        let mut blocks = BlockMap::new();
        blocks.set(cid.clone(), bytes);
        Proof {
            commit: Some(cid),
            blocks,
            inversion: None,
        }
    };

    assert_eq!(
        check(&resolver, &sync(REV), &proof_by(&key)).await,
        VERIFIED
    );
    assert!(failed(&check(&resolver, &sync(REV), &proof_by(&other)).await).contains("signature"));
    assert!(
        failed(&check(&resolver, &sync("3kzzzzzzzzzzz"), &proof_by(&key)).await).contains("rev")
    );
    // A sync that carried no readable blocks has nothing to verify it.
    assert!(matches!(
        check(&resolver, &sync(REV), &Proof::default()).await,
        Outcome::Failed(_)
    ));
}

/// Refresh on failure: a commit signed with a key the cached
/// document does not have yet verifies after the refresh. One refresh,
/// and the retry is against the key it returned.
#[tokio::test]
async fn a_commit_signed_with_a_just_rotated_key_verifies_after_a_refresh() {
    let old = P256Keypair::generate();
    let new = P256Keypair::generate();
    let repo = repo(DID, 4);
    let resolver = MockResolver::new(&[(
        DID,
        Answer::Rotated {
            cached: old.did(),
            fresh: new.did(),
        },
    )]);
    let (event, proof) = good_commit(&repo, REV, &new);
    assert_eq!(check(&resolver, &event, &proof).await, VERIFIED);
    assert_eq!(
        resolver.log(),
        vec![format!("resolve {DID}"), format!("refresh {DID}")]
    );

    // A refresh that returns the same key changes nothing; one that
    // fails, or returns no key, is a failure, not "unresolvable".
    for answer in [
        Answer::Key(old.did()),
        Answer::Slow(Duration::from_millis(5), old.did()),
    ] {
        let resolver = MockResolver::new(&[(DID, answer)]);
        assert!(failed(&check(&resolver, &event, &proof).await).contains("signature"));
    }
}

/// Unresolvable: no key to check against. A definite answer (the
/// DID does not exist, its host is refused, its document has no key) is
/// taken at once; a failed lookup is retried exactly once; and a lookup
/// that never answers is bounded by twice the timeout.
#[tokio::test]
async fn an_event_is_unresolvable_when_there_is_no_key_and_lookups_are_bounded() {
    let key = P256Keypair::generate();
    let repo = repo(DID, 4);
    let (event, proof) = good_commit(&repo, REV, &key);
    let lookups = |resolver: &MockResolver| resolver.calls("resolve");

    for (answer, expected_lookups) in [
        (Answer::NotFound, 1),
        (Answer::Refused, 1),
        (Answer::NoKey, 1),
        (Answer::Fails, 2),
    ] {
        let resolver = MockResolver::new(&[(DID, answer)]);
        let outcome = check(&resolver, &event, &proof).await;
        unresolvable(&outcome);
        assert_eq!(lookups(&resolver), expected_lookups);
        assert_eq!(resolver.calls("refresh"), 0);
    }

    // One failure, then an answer: the retry is what verifies it.
    let resolver = MockResolver::new(&[(DID, Answer::FailsFirst(1, key.did()))]);
    assert_eq!(check(&resolver, &event, &proof).await, VERIFIED);
    assert_eq!(lookups(&resolver), 2);
    // Two failures: one retry only.
    let resolver = MockResolver::new(&[(DID, Answer::FailsFirst(2, key.did()))]);
    unresolvable(&check(&resolver, &event, &proof).await);
    assert_eq!(lookups(&resolver), 2);

    // A lookup that hangs.
    let resolver = MockResolver::new(&[(DID, Answer::Hangs)]);
    let started = std::time::Instant::now();
    let outcome = verify_event(
        resolver.as_ref(),
        &event,
        &proof,
        Duration::from_millis(100),
    )
    .await;
    let took = started.elapsed();
    assert!(unresolvable(&outcome).contains("timed out"));
    assert!(
        took >= Duration::from_millis(200) && took < Duration::from_millis(900),
        "two lookups of 100 ms each, took {took:?}"
    );
    assert_eq!(lookups(&resolver), 2);
}

/// Hostile input: a frame whose proof is a chain of tree nodes far
/// deeper than a recursive walk survives. It comes through the real
/// frame decoder (the frame is under the 5 MiB limit), and it fails
/// verification instead of overflowing the stack. This test runs on a
/// test thread, with a 2 MiB stack.
#[tokio::test]
async fn a_frame_with_a_deep_proof_chain_fails_verification_without_a_crash() {
    let key = P256Keypair::generate();
    let path = post_key(0);
    let value = value_for(&path);
    let (root, blocks) = chain(40_000, &path, &value);
    let deep = Repo {
        did: DID.to_string(),
        blocks: BlockMap::new(),
        data: root,
        mst: MstNode::empty(),
        cids: HashMap::new(),
    };
    let frame = commit_frame_with(
        &deep,
        REV,
        &key,
        7,
        &[("delete", path.clone(), None)],
        &blocks,
    );
    assert!(
        frame.len() < decoder::MAX_FRAME_BYTES,
        "the frame must be one a relay could send ({} bytes)",
        frame.len()
    );
    let (decoded, proof) = decode_frame_with_proof(&frame, RELAY, true).unwrap();
    let DecodedFrame::Event { event, seq: 7 } = decoded else {
        panic!("a commit frame decodes to an event");
    };
    let proof = proof.expect("the decoder attached the frame's blocks");
    assert!(proof.blocks.len() > 40_000);

    let resolver = MockResolver::new(&[(DID, Answer::Key(key.did()))]);
    let outcome = check(&resolver, &event, &proof).await;
    assert!(failed(&outcome).contains("deeper than 64"), "{outcome:?}");
}

// ─── The decoder's part ────────────────────────────────────────────

/// With verification on, the decoder hands on the frame's blocks
/// and the commit's CID; a commit decoded from a real frame verifies
/// against them, with the ops the record filter kept. Without it,
/// nothing is attached and the event is the same event.
#[tokio::test]
async fn the_decoder_attaches_the_frames_blocks_only_when_verifying() {
    let key = P256Keypair::generate();
    let repo = repo(DID, 8);
    let resolver = MockResolver::new(&[(DID, Answer::Key(key.did()))]);
    let paths = vec![post_key(0), like_key(1), post_key(4)];
    let bytes = commit_frame(&repo, REV, &key, 11, &paths);

    let (plain, none) = decode_frame_with_proof(&bytes, RELAY, false).unwrap();
    assert!(none.is_none(), "nothing is attached without verification");
    let (decoded, proof) = decode_frame_with_proof(&bytes, RELAY, true).unwrap();
    let proof = proof.expect("the blocks are attached with verification");
    let (DecodedFrame::Event { event: plain, .. }, DecodedFrame::Event { event, seq }) =
        (plain, decoded)
    else {
        panic!("a commit frame decodes to an event");
    };
    assert_eq!(seq, 11);
    assert_eq!(
        event.to_json_bytes().unwrap(),
        plain.to_json_bytes().unwrap(),
        "attaching the blocks does not change the event"
    );
    assert_eq!(
        proof.commit.as_ref().map(Cid::to_string),
        Some(repo.commit(REV, &key).0.to_string())
    );
    assert_eq!(check(&resolver, &event, &proof).await, VERIFIED);

    // After the record filter: only the ops that are published are
    // checked, and they still verify.
    let filter = ["app.bsky.feed.post".to_string()].into_iter().collect();
    let router::FilterOutcome::Pass(filtered) = router::filter_event(event, &filter) else {
        panic!("two posts survive the filter");
    };
    let Event::Commit(commit) = &filtered else {
        unreachable!()
    };
    assert_eq!(commit.ops.len(), 2);
    assert_eq!(check(&resolver, &filtered, &proof).await, VERIFIED);

    // A sync: its `blocks` is read only with verification.
    let bytes = sync_frame(&repo, REV, &key, 12);
    let (_, none) = decode_frame_with_proof(&bytes, RELAY, false).unwrap();
    assert!(none.is_none());
    let (decoded, proof) = decode_frame_with_proof(&bytes, RELAY, true).unwrap();
    let DecodedFrame::Sync { event, seq: 12 } = decoded else {
        panic!("a sync frame decodes to a sync");
    };
    let proof = proof.expect("a sync's blocks are attached");
    assert_eq!(
        check(&resolver, &Event::Sync(event), &proof).await,
        VERIFIED
    );
    // A sync with no `blocks` still decodes, with an empty proof.
    let bare = decoder::sync_frame_for_tests(DID, Some(REV), 13);
    let (_, proof) = decode_frame_with_proof(&bare, RELAY, true).unwrap();
    let proof = proof.unwrap();
    assert!(proof.commit.is_none() && proof.blocks.is_empty());
    // Other frames carry nothing to attach.
    let mut body = BTreeMap::new();
    body.insert("seq".to_string(), LexValue::Integer(14));
    body.insert("did".to_string(), LexValue::String(DID.into()));
    let (_, proof) = decode_frame_with_proof(&frame("#identity", body), RELAY, true).unwrap();
    assert!(proof.is_none());
}

// ─── The stage ─────────────────────────────────────────────────────

struct Stage {
    input: mpsc::Sender<PublishOp>,
    output: mpsc::Receiver<PublishOp>,
    shutdown: watch::Sender<bool>,
    handle: VerifierHandle,
}

fn stage<R: RepoResolver>(
    resolver: Arc<R>,
    mode: VerifyMode,
    tracked: bool,
    concurrency: usize,
    output_capacity: usize,
) -> Stage {
    let (input, input_rx) = mpsc::channel(256);
    let (output_tx, output) = mpsc::channel(output_capacity);
    let (shutdown, shutdown_rx) = watch::channel(false);
    let handle = verify::spawn(
        resolver,
        VerifierOptions {
            mode,
            tracked,
            concurrency,
            resolve_timeout: LOOKUP,
        },
        input_rx,
        output_tx,
        Some(shutdown_rx),
    );
    Stage {
        input,
        output,
        shutdown,
        handle,
    }
}

/// What came out of the stage, reduced to what the tests compare.
#[derive(Debug, PartialEq, Eq)]
enum Out {
    Publish(u64),
    Skip(u64),
    Unverifiable(u64),
    Resume,
}

impl Stage {
    async fn verify(&self, event: Event, seq: u64, proof: Proof) {
        self.input
            .send(PublishOp::Verify(event, seq, Box::new(proof)))
            .await
            .unwrap();
    }

    async fn next(&mut self) -> Out {
        match timeout(WAIT, self.output.recv())
            .await
            .expect("the stage must forward something")
            .expect("the stage is still running")
        {
            PublishOp::Publish(_, seq) => Out::Publish(seq),
            PublishOp::Skip { relay, seq } => {
                assert_eq!(relay, RELAY, "a skip names the event's relay");
                Out::Skip(seq)
            }
            PublishOp::Unverifiable(_, seq) => Out::Unverifiable(seq),
            PublishOp::Resume { .. } => Out::Resume,
            other => panic!("the stage must not forward {other:?}"),
        }
    }

    async fn take(&mut self, count: usize) -> Vec<Out> {
        let mut out = Vec::with_capacity(count);
        for _ in 0..count {
            out.push(self.next().await);
        }
        out
    }

    async fn finish(self) -> (verify::VerifierStats, Arc<verify::VerifyCounters>) {
        drop(self.input);
        let counters = self.handle.counters.clone();
        let stats = timeout(WAIT, self.handle.join())
            .await
            .expect("the stage exits when its input closes");
        (stats, counters)
    }
}

fn load(counter: &std::sync::atomic::AtomicU64) -> u64 {
    counter.load(Ordering::Relaxed)
}

/// The outcome table, in both modes: what goes downstream for a
/// verified, a failed and an unresolvable event, and what is counted.
/// Events that carry no signature pass untouched.
#[tokio::test]
async fn outcomes_follow_the_mode_and_are_counted() {
    let key = P256Keypair::generate();
    let other = P256Keypair::generate();
    let good_repo = repo(DID, 4);
    let unknown_repo = repo(OTHER, 4);

    for (mode, tracked, on_failure, on_unresolvable) in [
        (VerifyMode::Warn, false, Out::Publish(2), Out::Publish(3)),
        (VerifyMode::Warn, true, Out::Publish(2), Out::Publish(3)),
        (VerifyMode::Drop, false, Out::Skip(2), Out::Skip(3)),
        (VerifyMode::Drop, true, Out::Skip(2), Out::Unverifiable(3)),
    ] {
        let resolver = MockResolver::new(&[(DID, Answer::Key(key.did())), (OTHER, Answer::Fails)]);
        let mut s = stage(resolver, mode, tracked, 8, 64);
        let (event, proof) = good_commit(&good_repo, REV, &key);
        s.verify(event, 1, proof).await;
        let (event, proof) = good_commit(&good_repo, REV, &other);
        s.verify(event, 2, proof).await;
        let (event, proof) = good_commit(&unknown_repo, REV, &key);
        s.verify(event, 3, proof).await;
        // No signature to check: an account event, a skip, a marker.
        s.input
            .send(PublishOp::Publish(
                Event::Account(crate::event::AccountEvent {
                    did: OTHER.into(),
                    active: false,
                    status: Some("takendown".into()),
                    relay: RELAY.into(),
                }),
                4,
            ))
            .await
            .unwrap();
        s.input
            .send(PublishOp::Skip {
                relay: RELAY.into(),
                seq: 5,
            })
            .await
            .unwrap();
        s.input
            .send(PublishOp::Resume {
                relay: RELAY.into(),
                reason: crate::event::ResumeReason::NoSavedCursor,
            })
            .await
            .unwrap();
        // A commit that reached the stage without its blocks is not
        // waved through.
        let (event, _) = good_commit(&good_repo, REV, &key);
        s.input.send(PublishOp::Publish(event, 6)).await.unwrap();

        let unchecked = if mode == VerifyMode::Drop {
            Out::Skip(6)
        } else {
            Out::Publish(6)
        };
        assert_eq!(
            s.take(7).await,
            vec![
                Out::Publish(1),
                on_failure,
                on_unresolvable,
                Out::Publish(4),
                Out::Skip(5),
                Out::Resume,
                unchecked,
            ],
            "{mode:?} tracked={tracked}"
        );
        let (stats, counters) = s.finish().await;
        assert_eq!((stats.items_in, stats.items_out, stats.checked), (7, 7, 4));
        assert_eq!(load(&counters.verified), 1);
        assert_eq!(load(&counters.signature_failures), 2);
        assert_eq!(load(&counters.inversion_failures), 0);
        assert_eq!(load(&counters.resolution_failures), 1);
        let dropped = mode == VerifyMode::Drop;
        assert_eq!(
            load(&counters.unverifiable_dropped),
            u64::from(dropped && !tracked)
        );
        assert_eq!(
            load(&counters.unverifiable_to_gate),
            u64::from(dropped && tracked)
        );
        assert_eq!(load(&counters.op_proof_incomplete), 0);
    }
}

/// A verified event with an undecidable op is published and counted.
#[tokio::test]
async fn an_incomplete_proof_is_counted_by_the_stage() {
    let key = P256Keypair::generate();
    let repo = repo(DID, 4);
    let resolver = MockResolver::new(&[(DID, Answer::Key(key.did()))]);
    let mut s = stage(resolver, VerifyMode::Drop, false, 4, 16);
    let (commit_cid, commit_bytes) = repo.commit(REV, &key);
    let mut blocks = BlockMap::new();
    blocks.set(commit_cid.clone(), commit_bytes);
    let event = commit_event(
        DID,
        REV,
        &commit_cid.to_string(),
        vec![repo.create(&post_key(0))],
    );
    s.verify(
        event,
        1,
        Proof {
            commit: Some(commit_cid),
            blocks,
            inversion: None,
        },
    )
    .await;
    assert_eq!(s.next().await, Out::Publish(1));
    let (_, counters) = s.finish().await;
    assert_eq!(load(&counters.op_proof_incomplete), 1);
    assert_eq!(load(&counters.verified), 1);
}

/// Ordering under out-of-order resolution. Every fourth DID takes
/// long to resolve and the ones behind it are quick, so lookups finish
/// in a different order than they started; everything still leaves in
/// the order it entered. The lookups of a window run at the same time,
/// and never more than `resolve_concurrency` items are in it.
#[tokio::test]
async fn events_leave_in_firehose_order_whatever_order_they_resolve_in() {
    let key = P256Keypair::generate();
    let slow = Duration::from_millis(250);
    let repos: Vec<Repo> = (0..12)
        .map(|n| repo(&format!("did:plc:{:a>24}", n), 2))
        .collect();
    let answers: Vec<(String, Answer)> = repos
        .iter()
        .enumerate()
        .map(|(n, r)| {
            let answer = if n % 4 == 0 {
                Answer::Slow(slow, key.did())
            } else {
                Answer::Slow(Duration::from_millis(5 * (12 - n as u64)), key.did())
            };
            (r.did.clone(), answer)
        })
        .collect();
    let resolver = MockResolver::default();
    for (did, answer) in &answers {
        resolver.set(did, answer.clone());
    }
    let resolver = Arc::new(resolver);
    let concurrency = 4;
    let mut s = stage(resolver.clone(), VerifyMode::Drop, false, concurrency, 64);

    let mut expected = Vec::new();
    let mut seq = 0;
    for r in &repos {
        seq += 1;
        let (event, proof) = good_commit(r, REV, &key);
        s.verify(event, seq, proof).await;
        expected.push(Out::Publish(seq));
        // A skip between every two commits must keep its place too.
        seq += 1;
        s.input
            .send(PublishOp::Skip {
                relay: RELAY.into(),
                seq,
            })
            .await
            .unwrap();
        expected.push(Out::Skip(seq));
    }
    assert_eq!(s.take(expected.len()).await, expected);
    let most = resolver.max_in_flight.load(Ordering::SeqCst);
    assert!(
        (2..=concurrency).contains(&most),
        "at most {concurrency} lookups at once, and more than one: saw {most}"
    );
    s.finish().await;
}

/// Invalidation: an `#identity` event drops the DID's cached
/// document when it enters the window: after the lookups of the items
/// ahead of it have started, before any item behind it resolves.
#[tokio::test]
async fn an_identity_event_invalidates_the_did_before_later_items_resolve() {
    let key = P256Keypair::generate();
    let repo = repo(DID, 2);
    let resolver = MockResolver::new(&[(DID, Answer::Key(key.did()))]);
    let mut s = stage(resolver.clone(), VerifyMode::Drop, false, 8, 16);
    let (event, proof) = good_commit(&repo, REV, &key);
    s.verify(event, 1, proof).await;
    s.input
        .send(PublishOp::Publish(
            Event::Identity(IdentityEvent {
                did: DID.into(),
                handle: Some("new.test".into()),
                relay: RELAY.into(),
            }),
            2,
        ))
        .await
        .unwrap();
    let (event, proof) = good_commit(&repo, REV, &key);
    s.verify(event, 3, proof).await;
    assert_eq!(
        s.take(3).await,
        vec![Out::Publish(1), Out::Publish(2), Out::Publish(3)]
    );
    assert_eq!(
        resolver.log(),
        vec![
            format!("resolve {DID}"),
            format!("invalidate {DID}"),
            format!("resolve {DID}"),
        ]
    );
    let (stats, _) = s.finish().await;
    assert_eq!(stats.invalidations, 1);
}

/// The stage does not wait on the stage after it past the shutdown
/// signal: with its output full and nobody reading, the signal stops
/// it. Without the signal it waits (backpressure).
#[tokio::test]
async fn shutdown_ends_a_send_into_a_full_channel() {
    let s = stage(MockResolver::new(&[]), VerifyMode::Warn, false, 4, 1);
    for seq in 1..=3 {
        s.input
            .send(PublishOp::Skip {
                relay: RELAY.into(),
                seq,
            })
            .await
            .unwrap();
    }
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(!s.handle.task.is_finished(), "blocked, not gone");
    let signalled = std::time::Instant::now();
    s.shutdown.send(true).unwrap();
    let Stage {
        handle, mut output, ..
    } = s;
    let stats = timeout(Duration::from_secs(1), handle.join())
        .await
        .expect("the stage must stop once shutdown is signalled");
    assert!(signalled.elapsed() < Duration::from_millis(500));
    assert_eq!(stats.items_out, 1, "only what fitted went downstream");
    assert!(matches!(
        output.recv().await,
        Some(PublishOp::Skip { seq: 1, .. })
    ));
    assert!(output.recv().await.is_none());
}

// ─── The production resolver ───────────────────────────────────────

struct Directory {
    /// DID → the `did:key` its document currently has.
    keys: Mutex<HashMap<String, String>>,
    hits: AtomicUsize,
    delay: Mutex<Duration>,
}

impl Directory {
    fn set(&self, did: &str, key: &str) {
        self.keys
            .lock()
            .unwrap()
            .insert(did.to_string(), key.to_string());
    }

    fn hits(&self) -> usize {
        self.hits.load(Ordering::SeqCst)
    }
}

async fn serve_document(State(dir): State<Arc<Directory>>, Path(did): Path<String>) -> Response {
    dir.hits.fetch_add(1, Ordering::SeqCst);
    // The answer is what the directory held when the request arrived,
    // however long it takes to send.
    let key = dir.keys.lock().unwrap().get(&did).cloned();
    let delay = *dir.delay.lock().unwrap();
    tokio::time::sleep(delay).await;
    match key {
        None => StatusCode::NOT_FOUND.into_response(),
        Some(key) => axum::Json(json!({
            "id": did,
            "alsoKnownAs": ["at://someone.test"],
            "verificationMethod": [{
                "id": format!("{did}#atproto"),
                "type": "Multikey",
                "controller": did,
                "publicKeyMultibase": key.trim_start_matches("did:key:"),
            }],
            "service": [{
                "id": "#atproto_pds",
                "type": "AtprotoPersonalDataServer",
                "serviceEndpoint": "https://pds.example.test",
            }],
        }))
        .into_response(),
    }
}

async fn start_directory() -> (Arc<Directory>, String) {
    let dir = Arc::new(Directory {
        keys: Mutex::new(HashMap::new()),
        hits: AtomicUsize::new(0),
        delay: Mutex::new(Duration::ZERO),
    });
    let app = Router::new()
        .route("/{did}", get(serve_document))
        .with_state(dir.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (dir, url)
}

fn identity(plc_url: &str, forced_interval: Duration) -> Identity {
    Identity::with_options(
        &VerifyConfig {
            plc_url: plc_url.to_string(),
            ..Default::default()
        },
        FetchPolicy::PUBLIC_ONLY,
        forced_interval,
        fetch_guard::system_lookup(),
    )
    .unwrap()
}

/// Single-flight: concurrent lookups of one uncached DID share one
/// request to the directory; afterwards the answer is cached. Different
/// DIDs do not wait for each other.
#[tokio::test(flavor = "multi_thread")]
async fn concurrent_misses_for_one_did_share_one_request() {
    let (dir, url) = start_directory().await;
    let key = P256Keypair::generate().did();
    dir.set(DID, &key);
    dir.set(OTHER, &key);
    *dir.delay.lock().unwrap() = Duration::from_millis(150);
    let identity = identity(&url, Duration::from_secs(60));

    let lookups: Vec<_> = (0..24)
        .map(|_| {
            let identity = identity.clone();
            tokio::spawn(async move { identity.resolve(DID, false).await })
        })
        .collect();
    let other = tokio::spawn({
        let identity = identity.clone();
        async move { identity.resolve(OTHER, false).await }
    });
    for lookup in lookups {
        assert_eq!(
            lookup.await.unwrap().unwrap().signing_key.as_deref(),
            Some(key.as_str())
        );
    }
    other.await.unwrap().unwrap();
    assert_eq!(dir.hits(), 2, "one request per DID, not per caller");

    // Cached now.
    identity.resolve(DID, false).await.unwrap();
    assert_eq!(dir.hits(), 2);

    // A lookup whose caller goes away still completes for the others.
    dir.set(THIRD, &key);
    let abandoned = tokio::spawn({
        let identity = identity.clone();
        async move { identity.resolve(THIRD, false).await }
    });
    tokio::time::sleep(Duration::from_millis(30)).await;
    abandoned.abort();
    assert!(identity.resolve(THIRD, false).await.is_ok());
    assert_eq!(
        dir.hits(),
        3,
        "the request under way was joined, not repeated"
    );

    // A DID the directory does not know, and a failed lookup, are not
    // cached: the next lookup asks again.
    assert_eq!(
        identity.resolve("did:plc:unknown", false).await,
        Err(ResolveError::NotFound)
    );
    assert_eq!(
        identity.resolve("did:plc:unknown", false).await,
        Err(ResolveError::NotFound)
    );
    assert_eq!(dir.hits(), 5);
    // Not a DID at all: never asked for.
    assert_eq!(
        identity.resolve("did:plc:../../etc", false).await,
        Err(ResolveError::NotFound)
    );
    assert_eq!(
        identity.resolve("nonsense", false).await,
        Err(ResolveError::NotFound)
    );
    assert_eq!(dir.hits(), 5);
}

/// Invalidation with the real cache: after `invalidate` the next
/// lookup goes to the directory and sees the new document. A request
/// that was under way when the DID was invalidated still answers its
/// callers, but what it fetched is not cached.
#[tokio::test(flavor = "multi_thread")]
async fn invalidation_drops_the_cached_document_and_a_fetch_under_way() {
    let (dir, url) = start_directory().await;
    let old = P256Keypair::generate().did();
    let new = P256Keypair::generate().did();
    dir.set(DID, &old);
    let identity = identity(&url, Duration::from_secs(60));
    let key = |r: Result<ResolvedRepo, ResolveError>| r.unwrap().signing_key.unwrap();

    assert_eq!(key(identity.resolve(DID, false).await), old);
    dir.set(DID, &new);
    assert_eq!(key(identity.resolve(DID, false).await), old, "still cached");
    assert_eq!(dir.hits(), 1);
    identity.invalidate(DID).await;
    assert_eq!(key(identity.resolve(DID, false).await), new);
    assert_eq!(dir.hits(), 2);

    // A slow fetch of the old document is under way when the identity
    // event arrives.
    identity.invalidate(DID).await;
    dir.set(DID, &old);
    *dir.delay.lock().unwrap() = Duration::from_millis(200);
    let early = tokio::spawn({
        let identity = identity.clone();
        async move { identity.resolve(DID, false).await }
    });
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert_eq!(dir.hits(), 3, "the early lookup is at the directory");
    identity.invalidate(DID).await;
    *dir.delay.lock().unwrap() = Duration::ZERO;
    dir.set(DID, &new);
    // A lookup after the invalidation does not join the old request.
    assert_eq!(key(identity.resolve(DID, false).await), new);
    assert_eq!(dir.hits(), 4);
    // The early caller gets what its request fetched…
    assert_eq!(key(early.await.unwrap()), old);
    // …and that did not replace the newer document in the cache.
    assert_eq!(key(identity.resolve(DID, false).await), new);
    assert_eq!(dir.hits(), 4);
}

/// Bounded refresh, and refresh on rotation with many
/// in-window commits, with the production resolver behind the stage.
///
/// The account rotates its key. Twenty commits signed with the new key
/// are in the window at once, all against a cached document that still
/// has the old key. All of them fail their first check, all of them
/// share **one** request to the directory, and all of them are
/// published, in order. A forged commit right after fails without
/// another request (one forced fetch per DID per interval), and after
/// the interval a failure may fetch again.
#[tokio::test(flavor = "multi_thread")]
async fn many_commits_after_a_key_rotation_share_one_refresh_and_all_verify() {
    let (dir, url) = start_directory().await;
    let old = P256Keypair::generate();
    let new = P256Keypair::generate();
    let forger = P256Keypair::generate();
    let repo = repo(DID, 4);
    dir.set(DID, &old.did());
    let interval = Duration::from_millis(1500);
    let identity = Arc::new(identity(&url, interval));

    // The old key is cached, and verifies a commit signed with it.
    let mut s = stage(identity.clone(), VerifyMode::Drop, false, 32, 64);
    let (event, proof) = good_commit(&repo, REV, &old);
    s.verify(event, 1, proof).await;
    assert_eq!(s.next().await, Out::Publish(1));
    assert_eq!(dir.hits(), 1);

    // Rotation. The directory is slow enough that every commit is in
    // the window, failing, before the refresh answers.
    dir.set(DID, &new.did());
    *dir.delay.lock().unwrap() = Duration::from_millis(200);
    let rotated_at = std::time::Instant::now();
    for seq in 2..=21 {
        let (event, proof) = good_commit(&repo, REV, &new);
        s.verify(event, seq, proof).await;
    }
    let published: Vec<Out> = (2..=21).map(Out::Publish).collect();
    assert_eq!(s.take(20).await, published, "none of them is lost");
    assert_eq!(dir.hits(), 2, "twenty failures, one refresh");
    *dir.delay.lock().unwrap() = Duration::ZERO;

    // More commits with the new key: cached now, no request.
    let (event, proof) = good_commit(&repo, REV, &new);
    s.verify(event, 22, proof).await;
    assert_eq!(s.next().await, Out::Publish(22));
    assert_eq!(dir.hits(), 2);

    // Forged traffic inside the interval: fails against the newest
    // key, and costs the directory nothing.
    assert!(rotated_at.elapsed() < interval, "still inside the interval");
    for seq in 23..=30 {
        let (event, proof) = good_commit(&repo, REV, &forger);
        s.verify(event, seq, proof).await;
    }
    let skipped: Vec<Out> = (23..=30).map(Out::Skip).collect();
    assert_eq!(s.take(8).await, skipped);
    assert_eq!(dir.hits(), 2, "no forced fetch inside the interval");
    // A commit signed with the *old* key is refused too: the newest
    // key is what counts.
    let (event, proof) = good_commit(&repo, REV, &old);
    s.verify(event, 31, proof).await;
    assert_eq!(s.next().await, Out::Skip(31));

    // After the interval a failure may fetch once more, and again all
    // concurrent failures share it.
    tokio::time::sleep(interval).await;
    for seq in 32..=37 {
        let (event, proof) = good_commit(&repo, REV, &forger);
        s.verify(event, seq, proof).await;
    }
    let skipped: Vec<Out> = (32..=37).map(Out::Skip).collect();
    assert_eq!(s.take(6).await, skipped);
    assert_eq!(dir.hits(), 3, "one forced fetch per interval");

    let (_, counters) = s.finish().await;
    assert_eq!(load(&counters.verified), 22);
    assert_eq!(load(&counters.signature_failures), 15);
    assert_eq!(load(&counters.resolution_failures), 0);
}

// ─── Verifier and gate ─────────────────────────────────────────────

/// Unresolvable in tracked `drop` resets the repo. The verifier
/// cannot get a key for a tracked, active repo's commit; instead of
/// losing the event it hands it to the gate, which resets the repo, so
/// a new backfill (fetched later than the event) replaces what could
/// not be verified. Downstream sees a skip in the event's place.
#[tokio::test(flavor = "multi_thread")]
async fn an_unresolvable_event_in_tracked_drop_mode_resets_the_repo() {
    let key = P256Keypair::generate();
    let tracked_repo = repo(DID, 4);
    let resolver = MockResolver::new(&[(DID, Answer::Key(key.did()))]);

    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(Store::open(dir.path()).unwrap());
    let mut repos = Repos::load(store.clone(), true).unwrap();
    repos.add(vec![DID.to_string()]).await.unwrap();
    let (input, verifier_rx) = mpsc::channel(16);
    let (verified_tx, gate_rx) = mpsc::channel(16);
    let (gated_tx, mut gated) = mpsc::channel::<PublishOp>(16);
    let (commands, commands_rx) = command_channel();
    let (jobs_tx, mut jobs) = mpsc::channel(2);
    let (_shutdown, shutdown_rx) = watch::channel(false);
    let verifier = verify::spawn(
        resolver.clone(),
        VerifierOptions {
            mode: VerifyMode::Drop,
            tracked: true,
            concurrency: 4,
            resolve_timeout: LOOKUP,
        },
        verifier_rx,
        verified_tx,
        Some(shutdown_rx.clone()),
    );
    let gate = gate::spawn_with(
        repos,
        GateOptions {
            publish_sync: false,
        },
        Some(BackfillWiring {
            jobs: jobs_tx,
            concurrency: 2,
            max_buffer_events_per_repo: 1000,
            max_car_bytes: 64 * 1024 * 1024,
            desynced_retry: Duration::from_secs(3600),
            error_retry_initial: Duration::from_secs(60),
            error_retry_max: Duration::from_secs(3600),
            tick: Duration::from_millis(20),
            shutdown: shutdown_rx,
        }),
        gate_rx,
        commands_rx,
        gated_tx,
    );
    let row =
        |store: &Store| RepoRow::decode(DID, &store.repos_get(DID).unwrap().unwrap()).unwrap();
    let wait_state = |state: RepoState| {
        let store = store.clone();
        async move {
            let deadline = std::time::Instant::now() + WAIT;
            loop {
                let current = row(&store);
                if current.state == state {
                    return current;
                }
                assert!(std::time::Instant::now() < deadline, "{current:?}");
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
    };

    // Backfill the repo so it is active.
    let first = timeout(WAIT, jobs.recv()).await.unwrap().unwrap();
    commands
        .send(RepoCommand::BackfillDone {
            did: DID.into(),
            generation: first.generation,
            rev: "3kaaaaaaaaaaa".into(),
            commit: "bafysnapshot".into(),
        })
        .await
        .unwrap();
    match timeout(WAIT, gated.recv()).await.unwrap().unwrap() {
        PublishOp::Barrier(reply) => reply.send(()).unwrap(),
        other => panic!("expected the activation barrier, got {other:?}"),
    }
    wait_state(RepoState::Active).await;

    // A verifiable live commit passes straight through.
    let (event, proof) = good_commit(&tracked_repo, REV, &key);
    input
        .send(PublishOp::Verify(event, 1, Box::new(proof)))
        .await
        .unwrap();
    assert!(matches!(
        timeout(WAIT, gated.recv()).await.unwrap().unwrap(),
        PublishOp::Publish(Event::Commit(_), 1)
    ));

    // The directory stops answering for this DID.
    resolver.set(DID, Answer::Fails);
    let (event, proof) = good_commit(&tracked_repo, "3kzzzzzzzzzzz", &key);
    input
        .send(PublishOp::Verify(event, 2, Box::new(proof)))
        .await
        .unwrap();
    match timeout(WAIT, gated.recv()).await.unwrap().unwrap() {
        PublishOp::Skip { relay, seq: 2 } => assert_eq!(relay, RELAY),
        other => panic!("the event's place is taken by a skip, got {other:?}"),
    }
    let second = timeout(WAIT, jobs.recv())
        .await
        .expect("the reset repo is backfilled again")
        .unwrap();
    assert_eq!(second.did, DID);
    assert!(second.generation > first.generation);
    let reset = wait_state(RepoState::Backfilling).await;
    assert_eq!(reset.generation, second.generation);

    drop(input);
    let stats = timeout(WAIT, verifier.join()).await.unwrap();
    assert_eq!((stats.items_in, stats.items_out), (2, 2));
    let gate_stats = timeout(WAIT, gate.join()).await.unwrap();
    assert_eq!(gate_stats.resets_unverifiable, 1);
    assert_eq!(gate_stats.forwarded, 1);
}

// ─── End to end: relay to stream ───────────────────────────────────

async fn mock_relay(frames: Vec<Vec<u8>>) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let frames = frames.clone();
            tokio::spawn(async move {
                let Ok(mut ws) = tokio_tungstenite::accept_async(stream).await else {
                    return;
                };
                for frame in frames {
                    let message = tokio_tungstenite::tungstenite::Message::Binary(frame.into());
                    if ws.send(message).await.is_err() {
                        return;
                    }
                }
                std::future::pending::<()>().await;
            });
        }
    });
    url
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

/// A relay's frames through the real ws_reader, decoder, router,
/// verifier and publisher, wired as `main` wires `verify.mode` with
/// `repos.mode = "all"`. Returns the stream and the final cursor.
async fn run_verified(
    frames: Vec<Vec<u8>>,
    last_seq: u64,
    mode: VerifyMode,
    resolver: Arc<MockResolver>,
) -> (
    Vec<(String, Value, Option<String>)>,
    Arc<verify::VerifyCounters>,
) {
    let base = mock_relay(frames).await;
    let url = format!("{base}/xrpc/com.atproto.sync.subscribeRepos");
    let backend = Arc::new(InMemoryBackend::new());
    let cursors = Cursors::new();
    let metrics = Metrics::new();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (event_tx, event_rx) = mpsc::channel::<PublishOp>(128);
    let (filtered_tx, filtered_rx) = mpsc::channel::<PublishOp>(128);
    let (verified_tx, verified_rx) = mpsc::channel::<PublishOp>(128);

    let reader = ws_reader::spawn_with_cursors(
        RelayConfig {
            url: url.clone(),
            fallbacks: vec![],
            reconnect_initial_delay_ms: 1000,
            reconnect_max_delay_ms: 60_000,
            failover_threshold: 5,
            failover_cooldown_seconds: 600,
            tls_extra_ca_file: String::new(),
        },
        WsReaderOptions::default(),
        cursors.clone(),
        shutdown_rx.clone(),
        metrics.clone(),
    );
    let control = reader.control();
    let (exit_tx, _exit_rx) = mpsc::unbounded_channel::<decoder::PolicyExit>();
    let verifying = mode != VerifyMode::Off;
    let decoder_h = decoder::spawn(
        reader,
        event_tx,
        metrics.clone(),
        control,
        decoder::DecoderPolicies::from_cursor_config(&Default::default())
            .with_stream_options(&crate::config::PublisherConfig {
                publish_sync: true,
                ..Default::default()
            })
            .with_verification(verifying),
        shutdown_tx.clone(),
        exit_tx,
    );
    let router_h = router::spawn(
        RouterOptions {
            record_types: vec!["app.bsky.feed.post".into()],
            forward_opless_commits: false,
            tracked: None,
        },
        event_rx,
        filtered_tx,
    );
    let (verifier_h, publisher_rx) = if verifying {
        let handle = verify::spawn(
            resolver,
            VerifierOptions {
                mode,
                tracked: false,
                concurrency: 8,
                resolve_timeout: LOOKUP,
            },
            filtered_rx,
            verified_tx,
            Some(shutdown_rx.clone()),
        );
        (Some(handle), verified_rx)
    } else {
        (None, filtered_rx)
    };
    let cap = Capabilities {
        sync: true,
        record_types: vec!["app.bsky.feed.post".into()],
        verified: mode == VerifyMode::Drop,
        ..Default::default()
    };
    let publisher_h = publisher::spawn(
        backend.clone(),
        cursors.clone(),
        PublisherOptions {
            cap_field: cap.field_bytes(),
            ..PublisherOptions::with_defaults(
                "firehose:events",
                10_000,
                1 << 20,
                OversizePolicy::SkipWithLog,
            )
        },
        publisher_rx,
        metrics,
    );

    // Every frame, published or not, moves the cursor.
    let deadline = std::time::Instant::now() + WAIT;
    while cursors.get(&url).await != Some(last_seq) {
        assert!(
            std::time::Instant::now() < deadline,
            "the cursor must reach {last_seq}, is {:?}",
            cursors.get(&url).await
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let mut entries = stream(&backend).await;
    // Each run has its own mock relay, on its own port. Its URL is
    // checked here and then taken out, so runs can be compared.
    for (_, data, _) in &mut entries {
        assert_eq!(data["_relay"], url.as_str());
        data["_relay"] = json!("the relay");
    }
    assert_eq!(
        backend.xlen("firehose:events").await.unwrap() as usize,
        entries.len()
    );

    let _ = shutdown_tx.send(true);
    timeout(WAIT, decoder_h.join())
        .await
        .expect("decoder exits");
    timeout(WAIT, router_h.shutdown())
        .await
        .expect("router exits");
    let counters = match verifier_h {
        Some(handle) => {
            let counters = handle.counters.clone();
            timeout(WAIT, handle.join()).await.expect("verifier exits");
            counters
        }
        None => Arc::default(),
    };
    timeout(WAIT, publisher_h.join())
        .await
        .expect("publisher exits")
        .unwrap();
    (entries, counters)
}

/// The whole path, relay to stream. A relay sends, in this order: a
/// genuine commit, a commit with a swapped record under a genuine
/// signature, a commit signed by the wrong key, a commit for a DID that
/// does not resolve, a genuine sync, a forged sync, and a genuine
/// commit again.
///
/// - `off`: all of it is published, as before 0.3.0.
/// - `warn`: all of it is published, and what failed is counted.
/// - `drop`: only what verified is published; the rest moves the cursor
///   and nothing else. What is published is byte for byte what `off`
///   publishes for the same frame, apart from the `verified` cap.
#[tokio::test(flavor = "multi_thread")]
async fn only_verified_events_reach_the_stream_in_drop_mode() {
    let key = P256Keypair::generate();
    let wrong = P256Keypair::generate();
    let honest = repo(DID, 6);
    let stranger = repo(OTHER, 6);
    let resolver = || MockResolver::new(&[(DID, Answer::Key(key.did()))]);

    let swapped_record = commit_frame_with(
        &honest,
        REV,
        &key,
        2,
        &[(
            "create",
            post_key(1),
            // Another record's CID, whose block is in the CAR.
            Some(honest.cids[&post_key(2)].clone()),
        )],
        &honest.blocks,
    );
    let frames = vec![
        commit_frame(&honest, REV, &key, 1, &[post_key(0), like_key(0)]),
        swapped_record,
        commit_frame(&honest, REV, &wrong, 3, &[post_key(3)]),
        commit_frame(&stranger, REV, &key, 4, &[post_key(0)]),
        sync_frame(&honest, REV, &key, 5),
        sync_frame(&honest, REV, &wrong, 6),
        commit_frame(&honest, REV, &key, 7, &[post_key(4)]),
    ];
    let seqs = |entries: &[(String, Value, Option<String>)]| -> Vec<String> {
        entries
            .iter()
            .map(|(kind, _, seq)| format!("{kind}:{}", seq.clone().unwrap()))
            .collect()
    };
    let all = vec![
        "commit:1", "commit:2", "commit:3", "commit:4", "sync:5", "sync:6", "commit:7",
    ];

    let (off, _) = run_verified(frames.clone(), 7, VerifyMode::Off, resolver()).await;
    assert_eq!(seqs(&off), all);

    let (warn, counters) = run_verified(frames.clone(), 7, VerifyMode::Warn, resolver()).await;
    assert_eq!(seqs(&warn), all, "warn publishes everything");
    assert_eq!(warn, off, "and changes no entry");
    assert_eq!(load(&counters.verified), 3);
    assert_eq!(load(&counters.signature_failures), 3);
    assert_eq!(load(&counters.resolution_failures), 1);

    let (dropped, counters) = run_verified(frames, 7, VerifyMode::Drop, resolver()).await;
    assert_eq!(
        seqs(&dropped),
        vec!["commit:1", "sync:5", "commit:7"],
        "only what verified is on the stream; the cursor still reached 7"
    );
    assert_eq!(load(&counters.verified), 3);
    assert_eq!(load(&counters.signature_failures), 3);
    assert_eq!(load(&counters.resolution_failures), 1);
    assert_eq!(load(&counters.unverifiable_dropped), 1);

    // The verified entries are the entries `off` publishes for the same
    // frames, with the `verified` cap added and nothing else changed.
    for (kind, data, seq) in &dropped {
        let (_, plain, _) = off
            .iter()
            .find(|(k, _, s)| k == kind && s == seq)
            .expect("the same frame was published with verification off");
        let mut expected = plain.clone();
        expected["_cap"] = json!({
            "v": 1,
            "caps": ["sync", "verified"],
            "record_types": ["app.bsky.feed.post"],
        });
        assert_eq!(data, &expected);
    }
    // The record filter was applied before verification: the like in
    // the first commit is gone, and the commit verified without it.
    let ops = dropped[0].1["ops"].as_array().unwrap();
    assert_eq!(ops.len(), 1);
    assert_eq!(ops[0]["path"], post_key(0));
    assert_eq!(ops[0]["record"]["text"], post_key(0));

    // Sanity: the frames are real frames to the plain decoder too.
    let genuine = commit_frame(&honest, REV, &key, 1, &[post_key(0)]);
    assert!(matches!(
        decode_frame(&genuine, RELAY),
        Ok(DecodedFrame::Event { seq: 1, .. })
    ));
}

// ─── Commits with prevData ─────────────────────────────────────────

/// What a path holds after an update.
fn revised(key: &str) -> LexValue {
    let collection = key.split('/').next().unwrap_or_default();
    let mut map = BTreeMap::new();
    map.insert("$type".to_string(), LexValue::String(collection.into()));
    map.insert(
        "text".to_string(),
        LexValue::String(format!("{key}, edited")),
    );
    LexValue::Map(map)
}

fn cid_of(value: &LexValue) -> Cid {
    proto_blue_lex_cbor::cid_for_lex(value).unwrap()
}

/// The tree of exactly these records: its root and every node.
fn tree_of(records: &BTreeMap<String, Cid>) -> (Cid, BlockMap) {
    let mut mst = MstNode::empty();
    for (key, value) in records {
        mst = mst.add(key, value.clone()).unwrap();
    }
    mst.get_all_blocks().unwrap()
}

enum Write {
    Create(String),
    Update(String),
    Delete(String),
}

impl Write {
    fn path(&self) -> &str {
        match self {
            Self::Create(path) | Self::Update(path) | Self::Delete(path) => path,
        }
    }
}

/// One op as a frame carries it.
#[derive(Clone)]
struct WireOp {
    action: &'static str,
    path: String,
    cid: Option<Cid>,
    prev: Option<Cid>,
}

/// The parts of a `#commit` frame with `prevData`, before signing and
/// encoding, so a test can falsify one of them.
#[derive(Clone)]
struct Inductive {
    did: String,
    /// Root of the tree after the writes: what the commit signs.
    data: Cid,
    /// Root of the tree before them.
    prev_data: Option<Cid>,
    ops: Vec<WireOp>,
    /// What the frame's CAR holds besides the commit: the new records
    /// and, for every written path, the tree nodes needed to check it
    /// and to undo it.
    blocks: BlockMap,
    /// Every node of the tree after the writes.
    new_tree: BlockMap,
    /// The records before the writes.
    before: BTreeMap<String, Cid>,
}

/// What a correct host sends for `writes` applied to a repo holding
/// the records at `before`.
fn inductive(did: &str, before: &[String], writes: &[Write]) -> Inductive {
    let before: BTreeMap<String, Cid> = before
        .iter()
        .map(|key| (key.clone(), cid_of(&record(key))))
        .collect();
    let mut after = before.clone();
    let mut blocks = BlockMap::new();
    let mut ops = Vec::new();
    for write in writes {
        let path = write.path().to_string();
        let (action, cid, prev) = match write {
            Write::Create(_) => {
                let cid = blocks.add_value(&record(&path)).unwrap();
                assert!(after.insert(path.clone(), cid.clone()).is_none());
                ("create", Some(cid), None)
            }
            Write::Update(_) => {
                let cid = blocks.add_value(&revised(&path)).unwrap();
                let prev = after.insert(path.clone(), cid.clone()).unwrap();
                ("update", Some(cid), Some(prev))
            }
            Write::Delete(_) => ("delete", None, Some(after.remove(&path).unwrap())),
        };
        ops.push(WireOp {
            action,
            path,
            cid,
            prev,
        });
    }
    let (data, new_tree) = tree_of(&after);
    let mut out = Inductive {
        did: did.to_string(),
        data,
        prev_data: Some(tree_of(&before).0),
        ops,
        blocks,
        new_tree,
        before,
    };
    for write in writes {
        out.cover(write.path());
    }
    out
}

impl Inductive {
    /// Adds the tree nodes for `path`, as if it had been written.
    fn cover(&mut self, path: &str) {
        let proof = Mst::load(self.data.clone())
            .covering_proof(path, &self.new_tree)
            .unwrap();
        self.blocks.add_map(&proof);
    }

    /// The same commit as a host that predates `prevData` sends it.
    fn legacy(mut self) -> Self {
        self.prev_data = None;
        for op in &mut self.ops {
            op.prev = None;
        }
        self
    }

    fn frame(&self, signer: &dyn Signer, seq: u64) -> Vec<u8> {
        let unsigned =
            UnsignedCommit::new(self.did.clone(), self.data.clone(), REV.to_string(), None);
        let signed = sign_commit(&unsigned, signer).unwrap();
        let commit_cid = signed.cid().unwrap();
        let mut car_blocks = self.blocks.clone();
        car_blocks.set(commit_cid.clone(), signed.to_cbor().unwrap());
        let car = blocks_to_car(Some(&commit_cid), &car_blocks).unwrap();
        let ops = self
            .ops
            .iter()
            .map(|wire| {
                let mut op = BTreeMap::new();
                op.insert("action".to_string(), LexValue::String(wire.action.into()));
                op.insert("path".to_string(), LexValue::String(wire.path.clone()));
                op.insert(
                    "cid".to_string(),
                    wire.cid.clone().map_or(LexValue::Null, LexValue::Cid),
                );
                if let Some(prev) = &wire.prev {
                    op.insert("prev".to_string(), LexValue::Cid(prev.clone()));
                }
                LexValue::Map(op)
            })
            .collect();
        let mut body = BTreeMap::new();
        body.insert("seq".to_string(), LexValue::Integer(seq as i64));
        body.insert("repo".to_string(), LexValue::String(self.did.clone()));
        body.insert("commit".to_string(), LexValue::Cid(commit_cid));
        body.insert("rev".to_string(), LexValue::String(REV.into()));
        body.insert("since".to_string(), LexValue::Null);
        body.insert("time".to_string(), LexValue::String(TIME.into()));
        body.insert("blocks".to_string(), LexValue::Bytes(car));
        body.insert("ops".to_string(), LexValue::Array(ops));
        if let Some(prev_data) = &self.prev_data {
            body.insert("prevData".to_string(), LexValue::Cid(prev_data.clone()));
        }
        frame("#commit", body)
    }

    /// The frame through the real decoder, as the verifier gets it.
    fn decoded(&self, signer: &dyn Signer) -> (Event, Proof) {
        let (decoded, proof) =
            decode_frame_with_proof(&self.frame(signer, 1), RELAY, true).unwrap();
        let DecodedFrame::Event { event, .. } = decoded else {
            panic!("a commit frame decodes to an event");
        };
        (
            event,
            proof.expect("the decoder attached the frame's blocks"),
        )
    }
}

/// Sixty posts and three likes.
fn sixty_three() -> Vec<String> {
    let mut keys: Vec<String> = (0..60).map(post_key).collect();
    keys.extend((0..3).map(like_key));
    keys
}

fn new_post(n: usize) -> String {
    format!("app.bsky.feed.post/3knew{n:07}")
}

fn new_like(n: usize) -> String {
    format!("app.bsky.feed.like/3knew{n:07}")
}

/// A create, an update and a delete of posts, and a create of a like.
fn mixed_writes() -> Vec<Write> {
    vec![
        Write::Create(new_post(1)),
        Write::Update(post_key(20)),
        Write::Delete(post_key(41)),
        Write::Create(new_like(1)),
    ]
}

/// The event as the router hands it on with `record_types` set to
/// posts only.
fn posts_only(event: Event) -> Event {
    let filter = ["app.bsky.feed.post".to_string()].into_iter().collect();
    match router::filter_event(event, &filter) {
        router::FilterOutcome::Pass(filtered) => filtered,
        _ => panic!("a post survives the filter"),
    }
}

/// A commit that carries `prevData` is verified by inversion: the
/// decoder keeps `prevData`, every op with its `prev`, and the frame's
/// CAR, and the commit verifies with one lookup of the key. It still
/// verifies when the record filter has removed some of its ops from the
/// event, because the inversion runs on the frame's ops.
#[tokio::test]
async fn a_commit_with_prev_data_verifies_by_inversion() {
    let key = P256Keypair::generate();
    let resolver = MockResolver::new(&[(DID, Answer::Key(key.did()))]);
    let commit = inductive(DID, &sixty_three(), &mixed_writes());
    let (event, proof) = commit.decoded(&key);

    let frame = proof
        .inversion
        .as_ref()
        .expect("a frame with prevData is kept for the inversion")
        .as_ref()
        .expect("its ops can be inverted");
    assert_eq!(frame.prev_data, commit.prev_data);
    assert_eq!(frame.repo, DID);
    assert_eq!(frame.rev, REV);
    assert_eq!(Some(&frame.commit), proof.commit.as_ref());
    let kept: Vec<(&str, &str, Option<Cid>, Option<Cid>)> = frame
        .ops
        .iter()
        .map(|op| {
            (
                op.action.as_str(),
                op.path.as_str(),
                op.cid.clone(),
                op.prev.clone(),
            )
        })
        .collect();
    let sent: Vec<(&str, &str, Option<Cid>, Option<Cid>)> = commit
        .ops
        .iter()
        .map(|op| (op.action, op.path.as_str(), op.cid.clone(), op.prev.clone()))
        .collect();
    assert_eq!(kept, sent);

    assert_eq!(check(&resolver, &event, &proof).await, VERIFIED);
    assert_eq!(resolver.log(), vec![format!("resolve {DID}")]);

    // Three of the four ops are published; all four are inverted.
    let filtered = posts_only(event);
    let Event::Commit(published) = &filtered else {
        unreachable!()
    };
    assert_eq!(published.ops.len(), 3);
    assert_eq!(check(&resolver, &filtered, &proof).await, VERIFIED);

    // Each kind of write on its own, and the first record of a repo.
    for writes in [
        vec![Write::Create(new_post(2))],
        vec![Write::Update(post_key(7))],
        vec![Write::Delete(post_key(59))],
    ] {
        let (event, proof) = inductive(DID, &sixty_three(), &writes).decoded(&key);
        assert_eq!(check(&resolver, &event, &proof).await, VERIFIED);
    }
    let (event, proof) = inductive(DID, &[], &[Write::Create(new_post(3))]).decoded(&key);
    assert_eq!(check(&resolver, &event, &proof).await, VERIFIED);

    // Without verification nothing is kept, with or without prevData.
    let (_, none) = decode_frame_with_proof(&commit.frame(&key, 1), RELAY, false).unwrap();
    assert!(none.is_none());
}

/// A frame whose ops are not the change from `prevData` to the signed
/// tree, each under a genuine signature and each with every op it lists
/// agreeing with the signed tree. Only the inversion tells: the same
/// frame without `prevData` verifies.
fn frames_whose_ops_are_not_the_change() -> Vec<(&'static str, Inductive)> {
    let base = || inductive(DID, &sixty_three(), &mixed_writes());

    // The like was created, and the frame does not say so.
    let mut missing_op = base();
    missing_op.ops.retain(|op| op.path != new_like(1));

    // A create of a post that was there before and did not change.
    let mut surplus_op = base();
    let unchanged = post_key(3);
    surplus_op.blocks.add_value(&record(&unchanged)).unwrap();
    surplus_op.cover(&unchanged);
    surplus_op.ops.push(WireOp {
        action: "create",
        path: unchanged.clone(),
        cid: Some(surplus_op.before[&unchanged].clone()),
        prev: None,
    });

    // The update names another record as the one it replaced.
    let mut wrong_prev = base();
    let update = wrong_prev
        .ops
        .iter_mut()
        .find(|op| op.action == "update")
        .unwrap();
    update.prev = Some(cid_of(&record(&post_key(21))));

    // The delete names another record as the one it removed.
    let mut wrong_deleted = base();
    let delete = wrong_deleted
        .ops
        .iter_mut()
        .find(|op| op.action == "delete")
        .unwrap();
    delete.prev = Some(cid_of(&record(&post_key(42))));

    // `prevData` is the root of some other tree.
    let mut wrong_prev_data = base();
    wrong_prev_data.prev_data = Some(wrong_prev_data.data.clone());

    vec![
        ("missing op", missing_op),
        ("surplus op", surplus_op),
        ("wrong prev on an update", wrong_prev),
        ("wrong prev on a delete", wrong_deleted),
        ("wrong prevData", wrong_prev_data),
    ]
}

#[tokio::test]
async fn ops_that_are_not_the_change_from_prev_data_fail() {
    let key = P256Keypair::generate();
    for (name, commit) in frames_whose_ops_are_not_the_change() {
        let resolver = MockResolver::new(&[(DID, Answer::Key(key.did()))]);
        let (event, proof) = commit.decoded(&key);
        // As published, with the record filter on.
        let event = posts_only(event);
        let outcome = check(&resolver, &event, &proof).await;
        let why = not_the_change(&outcome);
        assert!(why.contains("prevData"), "{name}: {why}");
        assert_eq!(
            resolver.log(),
            vec![format!("resolve {DID}")],
            "{name}: not a signature failure, so the key is not refreshed"
        );

        // Without `prevData` there is nothing to compare with.
        let (event, proof) = commit.clone().legacy().decoded(&key);
        assert!(proof.inversion.is_none(), "{name}");
        assert_eq!(
            check(&resolver, &posts_only(event), &proof).await,
            VERIFIED,
            "{name}: the listed ops do agree with the signed tree"
        );
    }
}

/// Ops the inversion cannot take at all: an update with no `prev`, two
/// ops on one path, an unknown action, and a CAR whose root is not the
/// commit. The unknown action is on a record the filter removes, and
/// fails the event before any key is resolved.
#[tokio::test]
async fn malformed_ops_fail_a_commit_with_prev_data() {
    let key = P256Keypair::generate();
    let resolver = MockResolver::new(&[(DID, Answer::Key(key.did()))]);
    let base = || inductive(DID, &sixty_three(), &mixed_writes());

    let mut no_prev = base();
    no_prev
        .ops
        .iter_mut()
        .find(|op| op.action == "update")
        .unwrap()
        .prev = None;
    let (event, proof) = no_prev.decoded(&key);
    let outcome = check(&resolver, &event, &proof).await;
    assert!(not_the_change(&outcome).contains("no prev"), "{outcome:?}");

    let mut twice = base();
    let again = twice.ops[0].clone();
    twice.ops.push(again);
    let (event, proof) = twice.decoded(&key);
    let outcome = check(&resolver, &event, &proof).await;
    assert!(
        not_the_change(&outcome).contains("more than one op"),
        "{outcome:?}"
    );

    let (event, mut proof) = base().decoded(&key);
    let frame = proof.inversion.as_mut().unwrap().as_mut().unwrap();
    frame.blocks = blocks_to_car(None, &proof.blocks).unwrap();
    let outcome = check(&resolver, &event, &proof).await;
    assert!(failed(&outcome).contains("first root"), "{outcome:?}");

    let resolver = MockResolver::new(&[(DID, Answer::Key(key.did()))]);
    let mut odd = base();
    let like = odd
        .ops
        .iter_mut()
        .find(|op| op.path == new_like(1))
        .unwrap();
    like.action = "replace";
    let (event, proof) = odd.decoded(&key);
    assert!(matches!(proof.inversion, Some(Err(_))));
    let event = posts_only(event);
    let outcome = check(&resolver, &event, &proof).await;
    assert!(
        not_the_change(&outcome).contains("unknown action"),
        "{outcome:?}"
    );
    assert!(resolver.log().is_empty());
}

/// A frame that lacks a block the inversion needs is not a failure: it
/// passes on its signature, flagged, like an op that cannot be looked
/// up. Any one tree node may be left out; the event is then verified or
/// flagged, never failed. Undoing a create can need nodes that looking
/// the record up does not (the subtrees on either side of it, which
/// merge when it is removed): for such a create, leaving one of those
/// out flags the event although its op can still be looked up.
#[tokio::test]
async fn a_frame_too_small_to_invert_passes_on_the_signature_and_is_flagged() {
    let key = P256Keypair::generate();
    let other = P256Keypair::generate();
    let resolver = MockResolver::new(&[(DID, Answer::Key(key.did()))]);
    let incomplete = Outcome::Verified { incomplete: true };

    let mut only_the_inversion = 0;
    for n in 0..40 {
        // A new post right after an existing one, so the candidates
        // are spread over the tree.
        let path = format!("{}a", post_key(n));
        let full = inductive(DID, &sixty_three(), &[Write::Create(path.clone())]);
        let (event, proof) = full.decoded(&key);
        assert_eq!(check(&resolver, &event, &proof).await, VERIFIED);

        let record = full.ops[0].cid.clone().unwrap();
        let mut flagged = 0;
        for cid in full.blocks.cids() {
            if cid == record {
                continue;
            }
            let mut cut = full.clone();
            cut.blocks.delete(&cid);
            let (event, proof) = cut.decoded(&key);
            let outcome = check(&resolver, &event, &proof).await;
            if outcome == VERIFIED {
                continue;
            }
            assert_eq!(outcome, incomplete, "create {n} without {cid}");
            flagged += 1;
            if lookup_key(&proof.blocks, &cut.data, &path) != KeyLookup::Incomplete {
                only_the_inversion += 1;
            }
        }
        assert!(flagged >= 1, "create {n}: the tree's root is always needed");
        if only_the_inversion > 0 {
            break;
        }
    }
    assert!(
        only_the_inversion >= 1,
        "none of 40 creates needed a block for the inversion alone"
    );
    assert_eq!(resolver.calls("refresh"), 0);

    // A missing block does not excuse a bad signature.
    let full = inductive(DID, &sixty_three(), &mixed_writes());
    let mut cut = full.clone();
    cut.blocks.delete(&full.data);
    let (event, proof) = cut.decoded(&other);
    assert!(failed(&check(&resolver, &event, &proof).await).contains("signature"));
}

/// Key rotation with `prevData`: a commit signed with a key the cached
/// document does not have yet verifies after exactly one refresh, and
/// one signed with a key the account never had fails after exactly one.
#[tokio::test]
async fn a_commit_with_prev_data_is_retried_once_against_a_refreshed_key() {
    let old = P256Keypair::generate();
    let new = P256Keypair::generate();
    let commit = inductive(DID, &sixty_three(), &mixed_writes());
    let rotated = || {
        MockResolver::new(&[(
            DID,
            Answer::Rotated {
                cached: old.did(),
                fresh: new.did(),
            },
        )])
    };

    let resolver = rotated();
    let (event, proof) = commit.decoded(&new);
    assert!(proof.inversion.is_some());
    assert_eq!(check(&resolver, &event, &proof).await, VERIFIED);
    assert_eq!(
        resolver.log(),
        vec![format!("resolve {DID}"), format!("refresh {DID}")]
    );

    let resolver = rotated();
    let (event, proof) = commit.decoded(&P256Keypair::generate());
    assert!(failed(&check(&resolver, &event, &proof).await).contains("signature"));
    assert_eq!(
        resolver.log(),
        vec![format!("resolve {DID}"), format!("refresh {DID}")]
    );

    // A refresh that returns the same key is not tried again.
    let resolver = MockResolver::new(&[(DID, Answer::Key(old.did()))]);
    let (event, proof) = commit.decoded(&new);
    assert!(failed(&check(&resolver, &event, &proof).await).contains("signature"));
    assert_eq!(resolver.calls("refresh"), 1);

    // After the refresh the inversion still has to hold.
    let resolver = rotated();
    let (_, missing_op) = frames_whose_ops_are_not_the_change().remove(0);
    let (event, proof) = missing_op.decoded(&new);
    let outcome = check(&resolver, &event, &proof).await;
    assert!(not_the_change(&outcome).contains("prevData"), "{outcome:?}");
    assert_eq!(resolver.calls("refresh"), 1);
}

/// The outcome table for the inversion, through the stage: a commit
/// whose ops are not the change is published and counted in `warn`, and
/// skipped and counted in `drop`; one too small to invert is published
/// and counted as incomplete in both; one without `prevData` is checked
/// as before.
#[tokio::test]
async fn inversion_outcomes_follow_the_mode_and_are_counted() {
    let key = P256Keypair::generate();
    let good = inductive(DID, &sixty_three(), &mixed_writes());
    let wrong = frames_whose_ops_are_not_the_change();
    let mut small = good.clone();
    small.blocks.delete(&good.data);

    for mode in [VerifyMode::Warn, VerifyMode::Drop] {
        let on_failure: fn(u64) -> Out = if mode == VerifyMode::Drop {
            Out::Skip
        } else {
            Out::Publish
        };
        let resolver = MockResolver::new(&[(DID, Answer::Key(key.did()))]);
        let mut s = stage(resolver, mode, false, 8, 64);
        let mut expected = Vec::new();
        let mut seq = 0;
        let mut send = |commit: &Inductive, out: fn(u64) -> Out| {
            seq += 1;
            expected.push(out(seq));
            let (event, proof) = commit.decoded(&key);
            (event, seq, proof)
        };
        let mut items = vec![send(&good, Out::Publish)];
        for (_, commit) in &wrong {
            items.push(send(commit, on_failure));
        }
        items.push(send(&small, Out::Publish));
        items.push(send(&good.clone().legacy(), Out::Publish));
        for (event, seq, proof) in items {
            s.verify(event, seq, proof).await;
        }
        assert_eq!(s.take(expected.len()).await, expected, "{mode:?}");
        let (_, counters) = s.finish().await;
        assert_eq!(load(&counters.verified), 3, "{mode:?}");
        assert_eq!(
            load(&counters.inversion_failures),
            wrong.len() as u64,
            "{mode:?}"
        );
        assert_eq!(load(&counters.signature_failures), 0, "{mode:?}");
        assert_eq!(load(&counters.op_proof_incomplete), 1, "{mode:?}");
        assert_eq!(load(&counters.resolution_failures), 0, "{mode:?}");
    }
}

/// Relay to stream with `prevData`: of a genuine commit, a commit that
/// leaves out one of its ops, a commit without `prevData` and a genuine
/// commit again, `drop` publishes all but the second and `warn`
/// publishes all four. Both count one inversion failure and no
/// signature failure.
#[tokio::test(flavor = "multi_thread")]
async fn a_commit_that_hides_an_op_does_not_reach_the_stream_in_drop_mode() {
    let key = P256Keypair::generate();
    let resolver = || MockResolver::new(&[(DID, Answer::Key(key.did()))]);
    let good = inductive(DID, &sixty_three(), &mixed_writes());
    let (_, hidden) = frames_whose_ops_are_not_the_change().remove(0);
    let frames = vec![
        good.frame(&key, 1),
        hidden.frame(&key, 2),
        good.clone().legacy().frame(&key, 3),
        good.frame(&key, 4),
    ];
    let seqs = |entries: &[(String, Value, Option<String>)]| -> Vec<String> {
        entries
            .iter()
            .map(|(kind, _, seq)| format!("{kind}:{}", seq.clone().unwrap()))
            .collect()
    };

    let (warn, counters) = run_verified(frames.clone(), 4, VerifyMode::Warn, resolver()).await;
    assert_eq!(
        seqs(&warn),
        vec!["commit:1", "commit:2", "commit:3", "commit:4"]
    );
    assert_eq!(load(&counters.verified), 3);
    assert_eq!(load(&counters.inversion_failures), 1);
    assert_eq!(load(&counters.signature_failures), 0);

    let (dropped, counters) = run_verified(frames, 4, VerifyMode::Drop, resolver()).await;
    assert_eq!(seqs(&dropped), vec!["commit:1", "commit:3", "commit:4"]);
    assert_eq!(load(&counters.verified), 3);
    assert_eq!(load(&counters.inversion_failures), 1);
    assert_eq!(load(&counters.signature_failures), 0);
    assert_eq!(load(&counters.op_proof_incomplete), 0);
    // The like is filtered out of what is published; the commit was
    // verified with it.
    let ops = dropped[0].1["ops"].as_array().unwrap();
    assert_eq!(ops.len(), 3);
    assert!(ops.iter().all(|op| op["path"] != new_like(1).as_str()));
}

/// The inversion decodes tree nodes with proto-blue's CBOR decoder,
/// which is recursive. It refuses a block nested deeper than it will
/// recurse instead of overflowing the stack. (This test runs on a test
/// thread, with a 2 MiB stack.)
#[test]
fn the_cbor_decoder_refuses_a_block_nested_too_deep_to_recurse_into() {
    for depth in [1_000, 100_000] {
        // `depth` arrays of one item each, around a zero.
        let mut block = vec![0x81u8; depth];
        block.push(0x00);
        assert!(proto_blue_lex_cbor::decode(&block).is_err(), "{depth}");
    }
}
