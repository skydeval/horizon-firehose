//! Tests for the admin API and the tracked-repo wiring: a real axum
//! listener on loopback, plain HTTP requests, a real state store in a
//! temp directory, and the real router and repo gate behind it.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, watch};
use tokio::time::timeout;

use crate::event::{CommitEvent, Event};
use crate::gate::{self, GateHandle, GateOptions, GateStats};
use crate::outbox::{HubOptions, StreamHub};
use crate::publisher::PublishOp;
use crate::repos::{self, RepoAdmin, RepoRow, RepoState, Repos, TrackedSet};
use crate::router::{self, RouterHandle, RouterOptions};
use crate::server::{self, ServerHandle, ServerState};
use crate::store::Store;

const RELAY: &str = "wss://relay.test/xrpc/com.atproto.sync.subscribeRepos";
const WAIT: Duration = Duration::from_secs(5);
const A: &str = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa";
const B: &str = "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb";
const C: &str = "did:web:example.com";

/// One HTTP request; returns `(status, body as JSON)`. The body is
/// `Null` when it is not JSON.
async fn http(
    addr: SocketAddr,
    method: &str,
    path: &str,
    token: Option<&str>,
    body: Option<&str>,
) -> (u16, Value) {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let auth = token
        .map(|t| format!("Authorization: Bearer {t}\r\n"))
        .unwrap_or_default();
    let payload = body
        .map(|b| {
            format!(
                "Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{b}",
                b.len()
            )
        })
        .unwrap_or_else(|| "\r\n".to_string());
    stream
        .write_all(
            format!(
                "{method} {path} HTTP/1.1\r\nHost: test\r\nConnection: close\r\n{auth}{payload}"
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    let mut raw = Vec::new();
    timeout(WAIT, stream.read_to_end(&mut raw))
        .await
        .expect("response timed out")
        .unwrap();
    let text = String::from_utf8_lossy(&raw).to_string();
    let status = text
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or_else(|| panic!("no status line in {text:?}"));
    let body = text
        .split_once("\r\n\r\n")
        .map(|(_, b)| serde_json::from_str(b).unwrap_or(Value::Null))
        .unwrap_or(Value::Null);
    (status, body)
}

async fn get(addr: SocketAddr, path: &str) -> (u16, Value) {
    http(addr, "GET", path, None, None).await
}

async fn post(addr: SocketAddr, path: &str, body: Value) -> (u16, Value) {
    http(addr, "POST", path, None, Some(&body.to_string())).await
}

fn commit(did: &str, rev: &str) -> Event {
    Event::Commit(CommitEvent {
        repo: did.into(),
        commit: "bafycommit".into(),
        rev: rev.into(),
        since: None,
        ops: vec![],
        time: "2026-11-27T00:00:00.000Z".into(),
        relay: RELAY.into(),
    })
}

struct Setup {
    backfill: bool,
    token: &'static str,
    /// Capacity of the channel after the gate. Nothing reads it unless
    /// the test does, so a small one blocks the gate.
    output_capacity: usize,
    reply_timeout: Duration,
    seed: Vec<&'static str>,
    /// Rows written to the store before the repos are loaded, as an
    /// earlier run would have left them.
    stored_rows: Vec<(&'static str, RepoRow)>,
    with_hub: bool,
}

impl Default for Setup {
    fn default() -> Self {
        Self {
            backfill: false,
            token: "",
            output_capacity: 1024,
            reply_timeout: WAIT,
            seed: vec![],
            stored_rows: vec![],
            with_hub: false,
        }
    }
}

/// Server → gate → store, with the router in front of the gate:
/// `pipeline_in → router → gate → output`.
struct Api {
    addr: SocketAddr,
    store: Arc<Store>,
    tracked: TrackedSet,
    pipeline_in: mpsc::Sender<PublishOp>,
    output: mpsc::Receiver<PublishOp>,
    stop_tx: watch::Sender<bool>,
    shutdown_tx: watch::Sender<bool>,
    server: ServerHandle,
    router: RouterHandle,
    gate: GateHandle,
    _dir: tempfile::TempDir,
}

async fn start(setup: Setup) -> Api {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(Store::open(dir.path()).unwrap());
    let rows: Vec<(String, Vec<u8>)> = setup
        .stored_rows
        .iter()
        .map(|(did, row)| (did.to_string(), row.encode().unwrap()))
        .collect();
    store.repos_commit(&rows, &[]).unwrap();
    let mut loaded = Repos::load(store.clone(), setup.backfill).unwrap();
    loaded
        .add(setup.seed.iter().map(|d| d.to_string()).collect())
        .await
        .unwrap();
    let tracked = loaded.tracked_set();

    let (pipeline_in, router_rx) = mpsc::channel(64);
    let (router_tx, gate_rx) = mpsc::channel(64);
    let (gate_tx, output) = mpsc::channel(setup.output_capacity);
    let (commands_tx, commands_rx) = repos::command_channel();
    let router = router::spawn(
        RouterOptions {
            record_types: vec![],
            forward_opless_commits: false,
            tracked: Some(tracked.clone()),
        },
        router_rx,
        router_tx,
    );
    let gate = gate::spawn(
        loaded,
        GateOptions { publish_sync: true },
        gate_rx,
        commands_rx,
        gate_tx,
    );

    let (stop_tx, stop_rx) = watch::channel(false);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let hub = setup.with_hub.then(|| {
        StreamHub::new(store.clone(), HubOptions::new(1000, false), stop_rx.clone()).unwrap()
    });
    let admin = RepoAdmin::new(commands_tx, store.clone(), setup.backfill)
        .with_reply_timeout(setup.reply_timeout);
    let state = ServerState::new(setup.token, hub, shutdown_rx)
        .with_store(store.clone())
        .with_repos(admin);
    let listener = server::bind("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let server = server::spawn(listener, state, stop_rx).unwrap();
    Api {
        addr: server.local_addr(),
        store,
        tracked,
        pipeline_in,
        output,
        stop_tx,
        shutdown_tx,
        server,
        router,
        gate,
        _dir: dir,
    }
}

impl Api {
    fn stored(&self, did: &str) -> Option<RepoRow> {
        self.store
            .repos_get(did)
            .unwrap()
            .map(|bytes| RepoRow::decode(did, &bytes).unwrap())
    }

    async fn send(&self, event: Event, seq: u64) {
        self.pipeline_in
            .send(PublishOp::Publish(event, seq))
            .await
            .unwrap();
    }

    /// The next item out of the gate as `("publish" | "skip", seq)`.
    async fn next_kind(&mut self) -> (&'static str, u64) {
        let op = timeout(WAIT, self.output.recv())
            .await
            .expect("the gate must forward something")
            .expect("the gate is still running");
        match op {
            PublishOp::Publish(_, seq) => ("publish", seq),
            PublishOp::Skip { seq, .. } => ("skip", seq),
            other => panic!("unexpected {other:?}"),
        }
    }

    /// Stop everything; returns the gate's stats and the number of
    /// events the router dropped as untracked.
    async fn stop(self) -> (GateStats, u64) {
        let _ = self.stop_tx.send(true);
        timeout(WAIT, self.server.join())
            .await
            .expect("server must stop");
        drop(self.pipeline_in);
        let router = timeout(WAIT, self.router.shutdown())
            .await
            .expect("router must stop");
        let gate = timeout(WAIT, self.gate.join())
            .await
            .expect("gate must stop");
        (gate, router.untracked_dropped)
    }
}

// ─── Mode and authentication ───────────────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn repos_routes_are_409_outside_tracked_mode() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(Store::open(dir.path()).unwrap());
    let (stop_tx, stop_rx) = watch::channel(false);
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    let listener = server::bind("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let state = ServerState::new("", None, shutdown_rx).with_store(store.clone());
    let handle = server::spawn(listener, state, stop_rx).unwrap();
    let addr = handle.local_addr();

    let body = json!({ "dids": [A] });
    let answers = [
        get(addr, "/repos").await,
        get(addr, &format!("/repos/{A}")).await,
        post(addr, "/repos/add", body.clone()).await,
        post(addr, "/repos/remove", body.clone()).await,
        post(addr, "/repos/resync", body.clone()).await,
        // The mode is checked before the body is looked at.
        http(addr, "POST", "/repos/add", None, Some("not json")).await,
    ];
    for (status, body) in answers {
        assert_eq!(status, 409, "{body}");
        let message = body["error"].as_str().unwrap();
        assert!(message.contains("repos.mode = \"tracked\""), "{message}");
    }
    assert_eq!(store.repos_len().unwrap(), 0, "nothing was written");

    // `/stats` is not a repo route.
    let (status, body) = get(addr, "/stats").await;
    assert_eq!(status, 200);
    assert_eq!(body, json!({ "repos": null, "outbox": null }));

    let _ = stop_tx.send(true);
    timeout(WAIT, handle.join())
        .await
        .expect("server must stop");
}

#[tokio::test(flavor = "multi_thread")]
async fn admin_routes_need_the_token_and_an_unauthenticated_write_changes_nothing() {
    let api = start(Setup {
        token: "s3cret",
        ..Setup::default()
    })
    .await;
    let body = json!({ "dids": [A] }).to_string();

    for token in [None, Some("wrong")] {
        for path in ["/repos/add", "/repos/remove", "/repos/resync"] {
            let (status, _) = http(api.addr, "POST", path, token, Some(&body)).await;
            assert_eq!(status, 401, "POST {path}");
        }
        for path in ["/repos", "/stats"] {
            assert_eq!(http(api.addr, "GET", path, token, None).await.0, 401);
        }
        let path = format!("/repos/{A}");
        assert_eq!(http(api.addr, "GET", &path, token, None).await.0, 401);
    }
    assert!(api.tracked.is_empty());
    assert_eq!(api.store.repos_len().unwrap(), 0);

    let (status, answer) = http(api.addr, "POST", "/repos/add", Some("s3cret"), Some(&body)).await;
    assert_eq!(status, 200, "{answer}");
    assert_eq!(answer, json!({ "added": 1, "existing": 0 }));
    assert_eq!(
        http(api.addr, "GET", "/repos", Some("s3cret"), None)
            .await
            .0,
        200
    );
    assert_eq!(
        http(api.addr, "GET", "/stats", Some("s3cret"), None)
            .await
            .0,
        200
    );

    let (gate, _) = api.stop().await;
    assert_eq!(
        gate.commands_applied, 1,
        "the six unauthenticated writes never reached the gate"
    );
}

// ─── Writes and reads ──────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn add_list_get_and_remove_round_trip_through_the_store() {
    let api = start(Setup::default()).await;

    let (status, body) = post(api.addr, "/repos/add", json!({ "dids": [A, B] })).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body, json!({ "added": 2, "existing": 0 }));
    // Committed and tracked by the time the response is sent.
    assert_eq!(api.stored(A).unwrap().state, RepoState::Active);
    assert!(api.tracked.contains(A) && api.tracked.contains(B));
    let added_at = api.stored(A).unwrap().added_at;

    // Existing repos are counted and left alone; a repeat counts once.
    let (status, body) = post(api.addr, "/repos/add", json!({ "dids": [B, C, C, A] })).await;
    assert_eq!(status, 200);
    assert_eq!(body, json!({ "added": 1, "existing": 2 }));
    assert_eq!(api.stored(A).unwrap().added_at, added_at);

    let (status, body) = get(api.addr, "/repos").await;
    assert_eq!(status, 200);
    assert_eq!(
        body,
        json!({
            "repos": [
                { "did": A, "state": "active", "gen": 0, "rev": null, "error": null },
                { "did": B, "state": "active", "gen": 0, "rev": null, "error": null },
                { "did": C, "state": "active", "gen": 0, "rev": null, "error": null },
            ],
            "cursor": null,
        })
    );

    let (status, body) = get(api.addr, &format!("/repos/{A}")).await;
    assert_eq!(status, 200);
    assert_eq!(
        body,
        json!({
            "did": A,
            "state": "active",
            "gen": 0,
            "added_at": added_at,
            "rev": null,
            "last_rev": null,
            "error": null,
            "attempts": 0,
            "crash_attempts": 0,
            "next_attempt_at": null,
            "max_car_bytes": null,
        })
    );
    let (status, body) = get(api.addr, "/repos/did:plc:nottracked").await;
    assert_eq!(status, 404);
    assert!(body["error"].as_str().unwrap().contains("not tracked"));

    let (status, body) = post(
        api.addr,
        "/repos/remove",
        json!({ "dids": [A, "did:plc:nottracked"] }),
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(body, json!({ "removed": 1 }));
    assert_eq!(api.stored(A), None);
    assert!(!api.tracked.contains(A));
    assert_eq!(get(api.addr, &format!("/repos/{A}")).await.0, 404);
    let (_, body) = get(api.addr, "/repos").await;
    assert_eq!(body["repos"].as_array().unwrap().len(), 2);

    // An empty list is a valid request that changes nothing.
    let (status, body) = post(api.addr, "/repos/add", json!({ "dids": [] })).await;
    assert_eq!(status, 200);
    assert_eq!(body, json!({ "added": 0, "existing": 0 }));
    api.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn one_invalid_did_fails_the_whole_request_and_changes_nothing() {
    let api = start(Setup {
        seed: vec![A],
        ..Setup::default()
    })
    .await;

    let (status, body) = post(
        api.addr,
        "/repos/add",
        json!({ "dids": [B, "not-a-did", C] }),
    )
    .await;
    assert_eq!(status, 400, "{body}");
    let message = body["error"].as_str().unwrap();
    assert!(message.contains("dids[1]"), "{message}");
    assert!(message.contains("not-a-did"), "{message}");
    assert!(!api.tracked.contains(B), "the valid DIDs must not be added");
    assert!(!api.tracked.contains(C));
    assert_eq!(api.store.repos_len().unwrap(), 1);

    // The same rule for remove: the tracked DID in the request stays.
    let (status, _) = post(api.addr, "/repos/remove", json!({ "dids": [A, "did:"] })).await;
    assert_eq!(status, 400);
    assert!(api.tracked.contains(A));
    assert!(api.stored(A).is_some());

    // Bodies that are not `{"dids": [...]}`.
    for bad in [
        "not json",
        "{}",
        r#"{"dids": "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa"}"#,
        r#"{"dids": [1]}"#,
        r#"{"dids": [], "extra": true}"#,
    ] {
        let (status, body) = http(api.addr, "POST", "/repos/add", None, Some(bad)).await;
        assert_eq!(status, 400, "{bad}");
        assert!(body["error"].is_string(), "{bad}: {body}");
    }
    assert_eq!(api.store.repos_len().unwrap(), 1);

    let (gate, _) = api.stop().await;
    assert_eq!(
        gate.commands_applied + gate.commands_failed,
        0,
        "a refused request must not reach the gate"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn list_pages_with_the_cursor_and_filters_by_state() {
    let api = start(Setup {
        backfill: true,
        ..Setup::default()
    })
    .await;
    let all: Vec<String> = (0..5).map(|n| format!("did:plc:repo{n}")).collect();
    let (status, _) = post(api.addr, "/repos/add", json!({ "dids": all })).await;
    assert_eq!(status, 200);

    let dids_of = |body: &Value| -> Vec<String> {
        body["repos"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["did"].as_str().unwrap().to_string())
            .collect()
    };
    // Follow the cursor to the end.
    let mut seen = Vec::new();
    let mut cursor = String::new();
    let mut pages = 0;
    loop {
        let (status, body) = get(api.addr, &format!("/repos?limit=2&cursor={cursor}")).await;
        assert_eq!(status, 200, "{body}");
        let page = dids_of(&body);
        assert!(page.len() <= 2);
        seen.extend(page);
        pages += 1;
        match body["cursor"].as_str() {
            Some(next) => cursor = next.to_string(),
            None => break,
        }
    }
    assert_eq!(seen, all, "every repo once, in DID order");
    assert_eq!(pages, 3);

    // Empty parameters are the defaults.
    let (status, body) = get(api.addr, "/repos?state=&cursor=&limit=").await;
    assert_eq!(status, 200);
    assert_eq!(dids_of(&body), all);

    // With backfill on, added repos are pending.
    let (_, body) = get(api.addr, "/repos?state=pending&limit=1000").await;
    assert_eq!(dids_of(&body), all);
    assert_eq!(body["repos"][0]["state"], "pending");
    let (_, body) = get(api.addr, "/repos?state=active").await;
    assert_eq!(body, json!({ "repos": [], "cursor": null }));

    for bad in [
        "/repos?state=sleeping",
        "/repos?limit=0",
        "/repos?limit=1001",
        "/repos?limit=two",
    ] {
        let (status, body) = get(api.addr, bad).await;
        assert_eq!(status, 400, "{bad}");
        assert!(body["error"].is_string(), "{bad}");
    }
    api.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn resync_is_409_without_backfill_and_resets_to_pending_with_it() {
    let without = start(Setup {
        seed: vec![A],
        ..Setup::default()
    })
    .await;
    let (status, body) = post(without.addr, "/repos/resync", json!({ "dids": [A] })).await;
    assert_eq!(status, 409);
    assert!(
        body["error"].as_str().unwrap().contains("repos.backfill"),
        "{body}"
    );
    assert_eq!(without.stored(A).unwrap().state, RepoState::Active);
    let (gate, _) = without.stop().await;
    assert_eq!(gate.commands_applied, 0);

    // A repo an earlier run left in `error`: too large for the limit
    // of the time, so with no retry due.
    let failed = RepoRow {
        state: RepoState::Error,
        generation: 4,
        added_at: 1_700_000_000_000,
        rev: Some("3kaaa".into()),
        last_rev: Some("3kbbb".into()),
        error: Some("car_too_large".into()),
        attempts: 3,
        crash_attempts: 0,
        next_attempt_at: None,
        max_car_bytes: Some(268_435_456),
    };
    let with = start(Setup {
        backfill: true,
        stored_rows: vec![(A, failed.clone())],
        ..Setup::default()
    })
    .await;
    assert!(
        with.tracked.contains(A),
        "a stored row is tracked at startup"
    );
    let (_, body) = get(with.addr, "/repos?state=error").await;
    assert_eq!(body["repos"][0]["error"], "car_too_large");
    assert_eq!(body["repos"][0]["gen"], 4);
    // The full row says under which limit it was too large.
    let (_, body) = get(with.addr, &format!("/repos/{A}")).await;
    assert_eq!(body["error"], "car_too_large");
    assert_eq!(body["max_car_bytes"], 268_435_456u64);
    assert_eq!(body["next_attempt_at"], Value::Null);

    let (status, body) = post(
        with.addr,
        "/repos/resync",
        json!({ "dids": [A, "did:plc:nottracked"] }),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body, json!({ "reset": 1, "untracked": 1 }));
    // Pending and due now; what the repo was is kept.
    assert_eq!(
        with.stored(A).unwrap(),
        RepoRow {
            state: RepoState::Pending,
            error: None,
            next_attempt_at: None,
            max_car_bytes: None,
            ..failed
        }
    );
    let (_, body) = get(with.addr, &format!("/repos/{A}")).await;
    assert_eq!(body["max_car_bytes"], Value::Null);
    assert!(with.tracked.contains(A));
    let (gate, _) = with.stop().await;
    assert_eq!(gate.commands_applied, 1);
}

// ─── Ordering against the pipeline ─────────────────────────────────

/// The tracked set the admin API changes is the one the router reads:
/// an add opens the router for the DID, a remove closes it again, and
/// each takes effect for the events sent after its response.
#[tokio::test(flavor = "multi_thread")]
async fn an_add_opens_the_pipeline_for_the_repo_and_a_remove_closes_it() {
    let mut api = start(Setup::default()).await;

    api.send(commit(A, "3kaaa"), 1).await;
    assert_eq!(api.next_kind().await, ("skip", 1));

    let (status, _) = post(api.addr, "/repos/add", json!({ "dids": [A] })).await;
    assert_eq!(status, 200);
    api.send(commit(A, "3kbbb"), 2).await;
    api.send(commit(B, "3kbbb"), 3).await;
    assert_eq!(api.next_kind().await, ("publish", 2));
    assert_eq!(api.next_kind().await, ("skip", 3));

    let (status, _) = post(api.addr, "/repos/remove", json!({ "dids": [A] })).await;
    assert_eq!(status, 200);
    api.send(commit(A, "3kccc"), 4).await;
    assert_eq!(api.next_kind().await, ("skip", 4));

    let (gate, untracked_at_router) = api.stop().await;
    assert_eq!(
        untracked_at_router, 3,
        "untracked events stop at the router, before the gate"
    );
    assert_eq!(gate.forwarded, 1);
    assert_eq!(gate.untracked_skipped, 0);
}

/// When the gate is blocked on backpressure the write is
/// answered `202 {"queued": true}` after the timeout, nothing has
/// changed yet, and the command applies once the pipeline moves.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_is_answered_202_while_the_gate_is_blocked_and_applies_afterwards() {
    let mut api = start(Setup {
        seed: vec![A],
        output_capacity: 1,
        reply_timeout: Duration::from_millis(300),
        ..Setup::default()
    })
    .await;
    // Nothing reads the gate's output: the first event fills it, the
    // second leaves the gate blocked in its send.
    api.send(commit(A, "3kaaa"), 1).await;
    api.send(commit(A, "3kbbb"), 2).await;
    tokio::time::sleep(Duration::from_millis(100)).await;

    let started = std::time::Instant::now();
    let (status, body) = post(api.addr, "/repos/add", json!({ "dids": [B] })).await;
    assert_eq!(status, 202, "{body}");
    assert_eq!(body, json!({ "queued": true }));
    assert!(
        started.elapsed() >= Duration::from_millis(300),
        "202 is the answer only after waiting for the gate"
    );
    assert!(!api.tracked.contains(B), "queued is not applied");
    assert_eq!(api.stored(B), None);
    assert_eq!(get(api.addr, &format!("/repos/{B}")).await.0, 404);

    // The pipeline moves again.
    assert_eq!(api.next_kind().await, ("publish", 1));
    assert_eq!(api.next_kind().await, ("publish", 2));
    let deadline = std::time::Instant::now() + WAIT;
    while !api.tracked.contains(B) {
        assert!(
            std::time::Instant::now() < deadline,
            "the queued command must still apply"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(api.stored(B).unwrap().state, RepoState::Active);
    assert_eq!(get(api.addr, &format!("/repos/{B}")).await.0, 200);

    let (gate, _) = api.stop().await;
    assert_eq!(gate.commands_applied, 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn shutdown_refuses_writes_with_503_and_reads_still_answer() {
    let api = start(Setup {
        seed: vec![A],
        ..Setup::default()
    })
    .await;
    let _ = api.shutdown_tx.send(true);

    for (path, did) in [("/repos/add", B), ("/repos/remove", A)] {
        let (status, body) = post(api.addr, path, json!({ "dids": [did] })).await;
        assert_eq!(status, 503, "{path}: {body}");
    }
    assert!(!api.tracked.contains(B));
    assert!(api.tracked.contains(A));
    assert_eq!(api.store.repos_len().unwrap(), 1);

    assert_eq!(get(api.addr, "/repos").await.0, 200);
    assert_eq!(get(api.addr, &format!("/repos/{A}")).await.0, 200);
    assert_eq!(get(api.addr, "/stats").await.0, 200);

    let (gate, _) = api.stop().await;
    assert_eq!(gate.commands_applied, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_write_after_the_gate_has_exited_is_503() {
    let Api {
        addr,
        store,
        pipeline_in,
        output: _output,
        stop_tx,
        shutdown_tx: _shutdown_tx,
        server,
        router,
        gate,
        tracked: _tracked,
        _dir,
    } = start(Setup::default()).await;
    // The pipeline ahead of the gate drains and closes; the gate exits
    // while the server is still up.
    drop(pipeline_in);
    timeout(WAIT, router.shutdown()).await.unwrap();
    timeout(WAIT, gate.join()).await.unwrap();

    let (status, body) = post(addr, "/repos/add", json!({ "dids": [A] })).await;
    assert_eq!(status, 503, "{body}");
    assert_eq!(store.repos_len().unwrap(), 0);

    let _ = stop_tx.send(true);
    timeout(WAIT, server.join())
        .await
        .expect("server must stop");
}

// ─── Stats ─────────────────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn stats_counts_repos_by_state_and_reports_the_outbox() {
    let api = start(Setup {
        backfill: true,
        seed: vec![A, B],
        with_hub: true,
        ..Setup::default()
    })
    .await;
    for seq in 1..=3u64 {
        api.store.append("commit", b"{}", Some(seq), None).unwrap();
        if seq == 2 {
            api.store.flush(None).unwrap();
        }
    }

    let (status, body) = get(api.addr, "/stats").await;
    assert_eq!(status, 200);
    assert_eq!(
        body,
        json!({
            "repos": {
                "tracked": 2,
                "by_state": {
                    "pending": 2,
                    "backfilling": 0,
                    "active": 0,
                    "error": 0,
                    "desynced": 0,
                },
                "buffered_events": 0,
            },
            "outbox": { "depth": 3, "oldest_id": 1, "last_id": 3, "durable_id": 2 },
        })
    );
    api.stop().await;
}

// ─── Wiring in main ────────────────────────────────────────────────

fn tracked_config(state_dir: &std::path::Path, dids: &[&str]) -> crate::config::Config {
    use crate::config::{Config, RelayConfig, ReposConfig, ReposMode, ServerConfig, StateConfig};
    Config {
        config_version: 1,
        relay: RelayConfig {
            url: RELAY.into(),
            fallbacks: vec![],
            reconnect_initial_delay_ms: 1000,
            reconnect_max_delay_ms: 60_000,
            failover_threshold: 5,
            failover_cooldown_seconds: 600,
            tls_extra_ca_file: String::new(),
        },
        redis: Some(crate::config::RedisConfig {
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
            dids: dids.iter().map(|d| d.to_string()).collect(),
            backfill: false,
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
        verify: Default::default(),
    }
}

/// `repos.dids` is a seed, not the list: DIDs are added if absent,
/// existing rows are untouched, and dropping a DID from the
/// configuration does not untrack it.
#[tokio::test(flavor = "multi_thread")]
async fn configured_dids_are_added_once_and_never_untracked_by_the_config() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = tracked_config(dir.path(), &[A, B]);
    cfg.validate().expect("the test config is valid");

    let added_at = {
        let store = Arc::new(Store::open(dir.path()).unwrap());
        let tracking = crate::start_tracking(&cfg, &store).await.unwrap();
        assert!(tracking.tracked.contains(A) && tracking.tracked.contains(B));
        assert_eq!(tracking.repos.len(), 2);
        assert_eq!(tracking.repos.state_of(A), Some(RepoState::Active));
        tracking.repos.row(A).unwrap().added_at
    };

    // Restart with a different seed: B is gone from the file, C is new.
    tokio::time::sleep(Duration::from_millis(5)).await;
    let cfg = tracked_config(dir.path(), &[A, C]);
    let store = Arc::new(Store::open(dir.path()).unwrap());
    let tracking = crate::start_tracking(&cfg, &store).await.unwrap();
    assert_eq!(tracking.repos.len(), 3);
    assert!(tracking.tracked.contains(B), "B stays tracked");
    assert!(tracking.tracked.contains(C));
    assert_eq!(
        tracking.repos.row(A).unwrap().added_at,
        added_at,
        "an existing row is not rewritten"
    );
    assert!(tracking.repos.row(C).unwrap().added_at > added_at);
}

/// The services `main` starts in tracked mode on a Redis output: the
/// admin API is served over the seeded store, the stream route is
/// refused, and the persister is told to flush the store before it
/// saves cursors.
#[tokio::test(flavor = "multi_thread")]
async fn tracked_mode_services_serve_the_admin_api_over_the_seeded_store() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = tracked_config(dir.path(), &[A]);
    let store = Arc::new(Store::open(dir.path()).unwrap());
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);

    let tracking = crate::start_tracking(&cfg, &store).await.unwrap();
    let services = crate::start_state_services(
        &cfg,
        Some(store.clone()),
        &shutdown_rx,
        Some(tracking.admin.clone()),
    )
    .await
    .expect("services start");
    assert!(
        services.flush_before_cursor_save.is_some(),
        "with Redis cursors the state store is flushed before each save"
    );
    let addr = services.server.as_ref().expect("a server").local_addr();

    let (pipeline_in, gate_rx) = mpsc::channel(8);
    let (gate_tx, mut output) = mpsc::channel(8);
    let gate = gate::spawn(
        tracking.repos,
        GateOptions {
            publish_sync: false,
        },
        gate_rx,
        tracking.commands_rx,
        gate_tx,
    );

    let (_, body) = get(addr, "/repos").await;
    assert_eq!(body["repos"][0]["did"], A);
    let (status, body) = post(addr, "/repos/add", json!({ "dids": [B] })).await;
    assert_eq!(status, 200, "{body}");
    assert!(tracking.tracked.contains(B));
    pipeline_in
        .send(PublishOp::Publish(commit(B, "3kaaa"), 7))
        .await
        .unwrap();
    assert!(matches!(
        timeout(WAIT, output.recv()).await.unwrap(),
        Some(PublishOp::Publish(_, 7))
    ));

    let (status, body) = get(addr, "/stream").await;
    assert_eq!(status, 409, "{body}");
    let (_, body) = get(addr, "/stats").await;
    assert_eq!(body["repos"]["tracked"], 2);
    assert_eq!(body["outbox"], Value::Null);

    drop(pipeline_in);
    timeout(WAIT, gate.join()).await.unwrap();
    drop(tracking.admin);
    timeout(WAIT, crate::shutdown_state_services(services))
        .await
        .expect("shutdown must finish");

    // The rows outlive the process, and the exit was recorded as clean.
    let deadline = std::time::Instant::now() + WAIT;
    while Arc::strong_count(&store) > 1 {
        assert!(
            std::time::Instant::now() < deadline,
            "every service must let go of the store"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    drop(store);
    let reopened = Store::open(dir.path()).unwrap();
    assert!(reopened.was_clean_shutdown());
    assert_eq!(reopened.repos_len().unwrap(), 2);
}
