//! Tests for the WebSocket output and the state-store wiring in
//! `main`: a real axum listener on loopback, a real WebSocket client,
//! and a real state store in a temp directory.
//!
//! "Crash" here means [`Store::crash_copy_into`]: the store file is
//! copied as it is on disk while the database is still open, and the
//! copy is opened as the restarted process would open it.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, watch};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::{self, Message};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

use crate::backend::StreamBackend;
use crate::config::{OversizePolicy, StaleCursorPolicy};
use crate::cursor::{Cursors, cursor_key};
use crate::event::{CommitEvent, Event, Operation};
use crate::metrics::Metrics;
use crate::outbox::{
    CLOSE_BAD_MESSAGE, CLOSE_GOING_AWAY, CLOSE_HEARTBEAT, CLOSE_SUPERSEDED, HubOptions,
    OutboxBackend, StreamHub, spawn_ack_saver,
};
use crate::publisher::{self, CursorStore, PublishOp, PublisherOptions};
use crate::server::{self, ServerHandle, ServerState};
use crate::store::{Retention, Store};

const RELAY: &str = "wss://relay.test/xrpc/com.atproto.sync.subscribeRepos";
const WAIT: Duration = Duration::from_secs(5);

type Client = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// A stream server over one store. No flusher runs: each test decides
/// when a durable commit happens.
struct Harness {
    store: Arc<Store>,
    hub: Arc<StreamHub>,
    addr: SocketAddr,
    /// Stops the server and its connections (close 1001).
    stop_tx: watch::Sender<bool>,
    /// The process-wide shutdown signal the server observes.
    shutdown_tx: watch::Sender<bool>,
    server: ServerHandle,
}

fn hub_opts() -> HubOptions {
    HubOptions::new(1000, false)
}

async fn harness_on(store: Arc<Store>, opts: HubOptions, token: &str) -> Harness {
    let (stop_tx, stop_rx) = watch::channel(false);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let hub = StreamHub::new(store.clone(), opts, stop_rx.clone()).unwrap();
    let listener = server::bind("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let state = ServerState::new(token, Some(hub.clone()), shutdown_rx);
    let server = server::spawn(listener, state, stop_rx).unwrap();
    Harness {
        store,
        hub,
        addr: server.local_addr(),
        stop_tx,
        shutdown_tx,
        server,
    }
}

async fn harness(dir: &tempfile::TempDir, opts: HubOptions) -> Harness {
    let store = Arc::new(Store::open(dir.path()).unwrap());
    harness_on(store, opts, "").await
}

impl Harness {
    /// Append entry `n` (`{"n": n}`, stream seq `1000 + n`) without
    /// making it durable. Returns its id.
    fn put(&self, n: u64) -> u64 {
        self.store
            .append(
                "commit",
                json!({ "n": n }).to_string().as_bytes(),
                Some(1000 + n),
                None,
            )
            .unwrap()
    }

    /// Append `1..=count` and make them durable.
    fn put_durable(&self, count: u64) {
        for n in 1..=count {
            self.put(n);
        }
        self.store.flush(None).unwrap();
    }

    async fn stop(self) {
        let _ = self.stop_tx.send(true);
        timeout(WAIT, self.server.join())
            .await
            .expect("server must stop");
    }
}

async fn try_connect(
    addr: SocketAddr,
    query: &str,
    token: Option<&str>,
) -> Result<Client, tungstenite::Error> {
    let mut request = format!("ws://{addr}/stream{query}")
        .into_client_request()
        .unwrap();
    if let Some(token) = token {
        request
            .headers_mut()
            .insert("authorization", format!("Bearer {token}").parse().unwrap());
    }
    tokio_tungstenite::connect_async(request)
        .await
        .map(|(ws, _)| ws)
}

async fn connect(addr: SocketAddr, query: &str) -> Client {
    try_connect(addr, query, None).await.expect("connect")
}

/// HTTP status a refused upgrade came back with.
fn refused_status(result: Result<Client, tungstenite::Error>) -> u16 {
    match result {
        Err(tungstenite::Error::Http(response)) => response.status().as_u16(),
        Ok(_) => panic!("expected the upgrade to be refused, but it succeeded"),
        Err(other) => panic!("expected an HTTP refusal, got {other:?}"),
    }
}

/// The next text frame as JSON, skipping pings and pongs.
async fn next_json(ws: &mut Client) -> Value {
    loop {
        let message = timeout(WAIT, ws.next())
            .await
            .expect("timed out waiting for a frame")
            .expect("stream ended")
            .expect("read error");
        match message {
            Message::Text(text) => return serde_json::from_str(text.as_str()).unwrap(),
            Message::Ping(_) | Message::Pong(_) => continue,
            other => panic!("expected a text frame, got {other:?}"),
        }
    }
}

/// The ids of the next `count` entry frames.
async fn next_ids(ws: &mut Client, count: usize) -> Vec<u64> {
    let mut ids = Vec::new();
    for _ in 0..count {
        let frame = next_json(ws).await;
        ids.push(
            frame["id"]
                .as_u64()
                .unwrap_or_else(|| panic!("not an entry frame: {frame}")),
        );
    }
    ids
}

/// Assert no text frame arrives for `quiet`. Keeps reading, so pings
/// are answered meanwhile.
async fn expect_silence(ws: &mut Client, quiet: Duration) {
    let deadline = tokio::time::Instant::now() + quiet;
    loop {
        match tokio::time::timeout_at(deadline, ws.next()).await {
            Err(_) => return,
            Ok(Some(Ok(Message::Ping(_) | Message::Pong(_)))) => continue,
            Ok(other) => panic!("expected silence, got {other:?}"),
        }
    }
}

/// Read until the server's close frame; return its code.
async fn expect_close(ws: &mut Client) -> u16 {
    loop {
        let message = timeout(WAIT, ws.next())
            .await
            .expect("timed out waiting for the close frame");
        match message {
            Some(Ok(Message::Close(Some(frame)))) => return u16::from(frame.code),
            Some(Ok(Message::Close(None))) => panic!("close frame without a code"),
            Some(Ok(_)) => continue,
            Some(Err(e)) => panic!("connection failed before a close frame: {e}"),
            None => panic!("connection ended without a close frame"),
        }
    }
}

async fn ack(ws: &mut Client, n: u64) {
    ws.send(Message::Text(json!({ "ack": n }).to_string().into()))
        .await
        .unwrap();
}

/// Wait until the hub has recorded `position` as the ack position.
async fn wait_for_ack(hub: &StreamHub, position: u64) {
    let deadline = tokio::time::Instant::now() + WAIT;
    while hub.ack_position() != Some(position) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "ack position never reached {position}; it is {:?}",
            hub.ack_position()
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Wait until `store` is the only handle left. Connection tasks let
/// go of theirs a moment after their socket closes.
async fn wait_until_sole_owner(store: &Arc<Store>) {
    let deadline = tokio::time::Instant::now() + WAIT;
    while Arc::strong_count(store) > 1 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "{} other handles still hold the store",
            Arc::strong_count(store) - 1
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// A WebSocket client that completes the handshake and then only
/// reads: it never answers a ping. Returns the code of the server's
/// close frame. (A real client library answers pings by itself, which
/// is exactly what this must not do.)
async fn silent_client_close_code(addr: SocketAddr) -> u16 {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(
            b"GET /stream HTTP/1.1\r\nHost: test\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\
              Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n",
        )
        .await
        .unwrap();
    let read = async {
        // Response head, byte by byte up to the blank line.
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") {
            head.push(stream.read_u8().await.expect("handshake response"));
        }
        let head = String::from_utf8_lossy(&head).to_string();
        assert!(head.starts_with("HTTP/1.1 101"), "not upgraded: {head}");
        // Server frames are unmasked; control frames are short.
        loop {
            let opcode = stream.read_u8().await.expect("frame header") & 0x0f;
            let len = usize::from(stream.read_u8().await.expect("frame length") & 0x7f);
            assert!(len < 126, "unexpected long frame (opcode {opcode})");
            let mut payload = vec![0u8; len];
            stream
                .read_exact(&mut payload)
                .await
                .expect("frame payload");
            match opcode {
                0x9 => continue,
                0x8 => return u16::from_be_bytes([payload[0], payload[1]]),
                other => panic!("unexpected frame opcode {other}"),
            }
        }
    };
    timeout(WAIT, read)
        .await
        .expect("timed out waiting for the close frame")
}

/// Plain HTTP GET; returns `(status, body)`.
async fn http_get(addr: SocketAddr, path: &str, token: Option<&str>) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let auth = token
        .map(|t| format!("Authorization: Bearer {t}\r\n"))
        .unwrap_or_default();
    stream
        .write_all(
            format!("GET {path} HTTP/1.1\r\nHost: test\r\nConnection: close\r\n{auth}\r\n")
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
        .map(|(_, b)| b.to_string())
        .unwrap_or_default();
    (status, body)
}

// ─── Delivery and durability ───────────────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn delivery_never_exceeds_the_durable_watermark() {
    let dir = tempfile::tempdir().unwrap();
    let h = harness(&dir, hub_opts()).await;
    h.put(1);
    h.put(2);
    h.put(3);
    assert_eq!(h.store.durable_id(), 0);

    let mut ws = connect(h.addr, "").await;
    // Appended but not durable: nothing may be sent.
    expect_silence(&mut ws, Duration::from_millis(200)).await;

    h.store.flush(None).unwrap();
    let first = next_json(&mut ws).await;
    assert_eq!(
        first,
        json!({"id": 1, "type": "commit", "seq": 1001, "data": {"n": 1}}),
        "frame shape"
    );
    assert_eq!(next_ids(&mut ws, 2).await, vec![2, 3]);

    // The same holds mid-stream: 4 is durable, 5 is not yet.
    h.put(4);
    h.store.flush(None).unwrap();
    h.put(5);
    assert_eq!(next_ids(&mut ws, 1).await, vec![4]);
    expect_silence(&mut ws, Duration::from_millis(200)).await;
    h.store.flush(None).unwrap();
    assert_eq!(next_ids(&mut ws, 1).await, vec![5]);
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn entry_without_a_stream_seq_is_sent_with_null_seq() {
    let dir = tempfile::tempdir().unwrap();
    let h = harness(&dir, hub_opts()).await;
    h.store
        .append("resume", br#"{"reason":"no_saved_cursor"}"#, None, None)
        .unwrap();
    h.store.flush(None).unwrap();
    let mut ws = connect(h.addr, "").await;
    assert_eq!(
        next_json(&mut ws).await,
        json!({"id": 1, "type": "resume", "seq": null, "data": {"reason": "no_saved_cursor"}})
    );
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn ack_is_cumulative_and_a_reconnect_resumes_after_it() {
    let dir = tempfile::tempdir().unwrap();
    let h = harness(&dir, hub_opts()).await;
    h.put_durable(5);

    let mut ws = connect(h.addr, "").await;
    // Never acked: delivery starts at the oldest retained entry.
    assert_eq!(next_ids(&mut ws, 5).await, vec![1, 2, 3, 4, 5]);
    ack(&mut ws, 3).await;
    wait_for_ack(&h.hub, 3).await;
    // A lower ack is ignored, not an error.
    ack(&mut ws, 1).await;
    ack(&mut ws, 3).await;
    expect_silence(&mut ws, Duration::from_millis(100)).await;
    assert_eq!(h.hub.ack_position(), Some(3));
    drop(ws);

    let mut ws = connect(h.addr, "").await;
    assert_eq!(
        next_ids(&mut ws, 2).await,
        vec![4, 5],
        "a reconnect without cursor starts after the ack position"
    );
    expect_silence(&mut ws, Duration::from_millis(100)).await;
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn ack_position_survives_a_restart_once_saved() {
    let dir = tempfile::tempdir().unwrap();
    {
        let h = harness(&dir, hub_opts()).await;
        h.put_durable(4);
        let mut ws = connect(h.addr, "").await;
        assert_eq!(next_ids(&mut ws, 4).await, vec![1, 2, 3, 4]);
        ack(&mut ws, 2).await;
        wait_for_ack(&h.hub, 2).await;
        assert_eq!(h.store.load_ack().unwrap(), None, "not saved yet");
        h.hub.save_ack().await.unwrap();
        assert_eq!(h.store.load_ack().unwrap(), Some(2));
        h.store.flush(None).unwrap();
        drop(ws);
        let Harness {
            store,
            hub,
            stop_tx,
            server,
            ..
        } = h;
        let _ = stop_tx.send(true);
        timeout(WAIT, server.join()).await.unwrap();
        drop(hub);
        wait_until_sole_owner(&store).await;
    }
    let h = harness(&dir, hub_opts()).await;
    assert_eq!(h.hub.ack_position(), Some(2));
    let mut ws = connect(h.addr, "").await;
    assert_eq!(next_ids(&mut ws, 2).await, vec![3, 4]);
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn ack_saver_saves_a_moved_position_on_its_interval() {
    let dir = tempfile::tempdir().unwrap();
    let h = harness(&dir, hub_opts()).await;
    h.put_durable(3);
    let saver = spawn_ack_saver(
        h.hub.clone(),
        Duration::from_millis(20),
        h.stop_tx.subscribe(),
    );
    let mut ws = connect(h.addr, "").await;
    assert_eq!(next_ids(&mut ws, 3).await, vec![1, 2, 3]);
    ack(&mut ws, 3).await;

    let deadline = tokio::time::Instant::now() + WAIT;
    while h.store.load_ack().unwrap() != Some(3) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the saver never stored the ack position"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let _ = h.stop_tx.send(true);
    timeout(WAIT, saver.join()).await.expect("saver must stop");
}

#[tokio::test(flavor = "multi_thread")]
async fn cursor_starts_after_the_given_id_and_does_not_move_the_ack_position() {
    let dir = tempfile::tempdir().unwrap();
    let h = harness(&dir, hub_opts()).await;
    h.put_durable(5);

    let mut ws = connect(h.addr, "?cursor=3").await;
    assert_eq!(next_ids(&mut ws, 2).await, vec![4, 5]);
    expect_silence(&mut ws, Duration::from_millis(100)).await;
    assert_eq!(
        h.hub.ack_position(),
        None,
        "a cursor is a start point, not an ack"
    );
    // An ack at or below the cursor claims nothing new and is ignored.
    ack(&mut ws, 3).await;
    expect_silence(&mut ws, Duration::from_millis(100)).await;
    assert_eq!(h.hub.ack_position(), None);
    drop(ws);

    // cursor=0 replays everything retained.
    let mut ws = connect(h.addr, "?cursor=0").await;
    assert_eq!(next_ids(&mut ws, 5).await, vec![1, 2, 3, 4, 5]);
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn cursor_ahead_of_the_stream_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let h = harness(&dir, hub_opts()).await;
    h.put_durable(2);
    // 3 exists but is not durable, so no client can have seen it.
    h.put(3);
    assert_eq!(
        refused_status(try_connect(h.addr, "?cursor=3", None).await),
        400
    );
    assert_eq!(
        refused_status(try_connect(h.addr, "?cursor=abc", None).await),
        400
    );
    // The newest durable id itself is a valid position.
    let mut ws = connect(h.addr, "?cursor=2").await;
    h.store.flush(None).unwrap();
    assert_eq!(next_ids(&mut ws, 1).await, vec![3]);
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn gap_is_reported_when_the_start_is_below_the_oldest_retained_entry() {
    let dir = tempfile::tempdir().unwrap();
    let h = harness(&dir, hub_opts()).await;
    for n in 1..=10 {
        h.put(n);
    }
    h.store
        .flush(Some(&Retention {
            max_entries: 3,
            max_unacked_entries: 3,
        }))
        .unwrap();
    assert_eq!(h.store.oldest_id().unwrap(), Some(8));

    let mut ws = connect(h.addr, "?cursor=2").await;
    assert_eq!(
        next_json(&mut ws).await,
        json!({"gap": {"from": 2, "to": 8}}),
        "the gap frame comes first"
    );
    assert_eq!(next_ids(&mut ws, 3).await, vec![8, 9, 10]);
    drop(ws);

    // A start right before the oldest entry is not a gap.
    let mut ws = connect(h.addr, "?cursor=7").await;
    assert_eq!(next_ids(&mut ws, 3).await, vec![8, 9, 10]);
    drop(ws);

    // Neither is a first connection with no ack position: it starts
    // at the oldest retained entry.
    let mut ws = connect(h.addr, "").await;
    assert_eq!(next_ids(&mut ws, 3).await, vec![8, 9, 10]);
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn retention_past_the_ack_position_shows_up_as_a_gap_mid_stream() {
    let dir = tempfile::tempdir().unwrap();
    let mut opts = hub_opts();
    opts.max_in_flight = 2;
    let h = harness(&dir, opts).await;
    h.put_durable(2);
    let mut ws = connect(h.addr, "").await;
    assert_eq!(next_ids(&mut ws, 2).await, vec![1, 2]);
    ack(&mut ws, 1).await;
    wait_for_ack(&h.hub, 1).await;
    h.hub.save_ack().await.unwrap();

    // The client is at 2 with the ack position at 1. The outbox grows
    // past max_unacked_entries before anything more is durable, so
    // retention removes entries the client never received (3..=8).
    for n in 3..=12 {
        h.put(n);
    }
    h.store
        .flush(Some(&Retention {
            max_entries: 2,
            max_unacked_entries: 4,
        }))
        .unwrap();
    assert_eq!(h.store.oldest_id().unwrap(), Some(9));

    assert_eq!(
        next_json(&mut ws).await,
        json!({"gap": {"from": 2, "to": 9}}),
        "the hole is announced before the entry after it"
    );
    // The removed entries no longer count against the window of two.
    assert_eq!(next_ids(&mut ws, 2).await, vec![9, 10]);
    expect_silence(&mut ws, Duration::from_millis(100)).await;
    ack(&mut ws, 10).await;
    assert_eq!(next_ids(&mut ws, 2).await, vec![11, 12]);
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn at_most_max_in_flight_unacked_entries_are_sent() {
    let dir = tempfile::tempdir().unwrap();
    let mut opts = hub_opts();
    opts.max_in_flight = 2;
    let h = harness(&dir, opts).await;
    h.put_durable(5);

    let mut ws = connect(h.addr, "").await;
    assert_eq!(next_ids(&mut ws, 2).await, vec![1, 2]);
    expect_silence(&mut ws, Duration::from_millis(200)).await;
    // One ack frees one slot.
    ack(&mut ws, 1).await;
    assert_eq!(next_ids(&mut ws, 1).await, vec![3]);
    expect_silence(&mut ws, Duration::from_millis(200)).await;
    ack(&mut ws, 3).await;
    assert_eq!(next_ids(&mut ws, 2).await, vec![4, 5]);
    h.stop().await;
}

// ─── Client messages ───────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn ack_above_the_last_id_sent_closes_with_4400() {
    let dir = tempfile::tempdir().unwrap();
    let h = harness(&dir, hub_opts()).await;
    h.put_durable(2);
    let mut ws = connect(h.addr, "").await;
    assert_eq!(next_ids(&mut ws, 2).await, vec![1, 2]);
    ack(&mut ws, 3).await;
    assert_eq!(expect_close(&mut ws).await, CLOSE_BAD_MESSAGE);
    assert_eq!(
        h.hub.ack_position(),
        None,
        "a rejected ack must not move the position"
    );
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_message_that_is_not_an_ack_closes_with_4400() {
    let dir = tempfile::tempdir().unwrap();
    let h = harness(&dir, hub_opts()).await;
    for bad in [
        Message::Text("hello".into()),
        Message::Text(r#"{"ack": "2"}"#.into()),
        Message::Text(r#"{"ack": -1}"#.into()),
        Message::Binary(vec![1, 2, 3].into()),
    ] {
        let mut ws = connect(h.addr, "").await;
        ws.send(bad).await.unwrap();
        assert_eq!(expect_close(&mut ws).await, CLOSE_BAD_MESSAGE);
    }
    h.stop().await;
}

// ─── One acking client ─────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn a_new_acking_connection_takes_over_and_starts_after_the_in_memory_ack() {
    let dir = tempfile::tempdir().unwrap();
    let h = harness(&dir, hub_opts()).await;
    h.put_durable(4);

    let mut first = connect(h.addr, "").await;
    assert_eq!(next_ids(&mut first, 4).await, vec![1, 2, 3, 4]);
    ack(&mut first, 2).await;
    wait_for_ack(&h.hub, 2).await;
    assert_eq!(
        h.store.load_ack().unwrap(),
        None,
        "the ack is only in memory so far"
    );

    let mut second = connect(h.addr, "").await;
    assert_eq!(expect_close(&mut first).await, CLOSE_SUPERSEDED);
    assert_eq!(h.hub.takeover_count(), 1);
    assert_eq!(
        next_ids(&mut second, 2).await,
        vec![3, 4],
        "the new connection starts after the in-memory ack position"
    );
    // The new connection is the acking one now.
    ack(&mut second, 4).await;
    wait_for_ack(&h.hub, 4).await;
    h.put(5);
    h.store.flush(None).unwrap();
    assert_eq!(next_ids(&mut second, 1).await, vec![5]);
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_superseded_connection_leaving_does_not_evict_its_successor() {
    let dir = tempfile::tempdir().unwrap();
    let h = harness(&dir, hub_opts()).await;
    h.put_durable(1);
    let mut first = connect(h.addr, "").await;
    assert_eq!(next_ids(&mut first, 1).await, vec![1]);
    let mut second = connect(h.addr, "").await;
    assert_eq!(expect_close(&mut first).await, CLOSE_SUPERSEDED);
    drop(first);
    assert_eq!(next_ids(&mut second, 1).await, vec![1]);

    // A third connection must still find the second to supersede.
    let mut third = connect(h.addr, "").await;
    assert_eq!(expect_close(&mut second).await, CLOSE_SUPERSEDED);
    assert_eq!(h.hub.takeover_count(), 2);
    assert_eq!(next_ids(&mut third, 1).await, vec![1]);
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn tail_connections_receive_without_acking_and_take_nothing_over() {
    let dir = tempfile::tempdir().unwrap();
    let h = harness(&dir, HubOptions::new(1000, true)).await;
    h.put_durable(3);

    let mut acking = connect(h.addr, "").await;
    assert_eq!(next_ids(&mut acking, 3).await, vec![1, 2, 3]);
    ack(&mut acking, 1).await;
    wait_for_ack(&h.hub, 1).await;

    let mut tail = connect(h.addr, "?mode=tail").await;
    assert_eq!(
        next_ids(&mut tail, 1).await,
        vec![3],
        "a tail starts at the newest durable entry"
    );
    // Whatever a tail sends is not an ack, not even a too-high one.
    ack(&mut tail, 3).await;
    ack(&mut tail, 99).await;

    h.put(4);
    h.store.flush(None).unwrap();
    assert_eq!(next_ids(&mut tail, 1).await, vec![4]);
    assert_eq!(
        next_ids(&mut acking, 1).await,
        vec![4],
        "the acking connection was not taken over"
    );
    assert_eq!(h.hub.takeover_count(), 0);
    assert_eq!(h.hub.ack_position(), Some(1));
    assert_eq!(h.hub.client_count(), 2);

    // A tail with a cursor replays from there, with no flow-control
    // window to wait on.
    let mut replay = connect(h.addr, "?mode=tail&cursor=0").await;
    assert_eq!(next_ids(&mut replay, 4).await, vec![1, 2, 3, 4]);
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn tail_mode_needs_allow_multiple_clients() {
    let dir = tempfile::tempdir().unwrap();
    let h = harness(&dir, hub_opts()).await;
    assert_eq!(
        refused_status(try_connect(h.addr, "?mode=tail", None).await),
        409
    );
    assert_eq!(
        refused_status(try_connect(h.addr, "?mode=firehose", None).await),
        400
    );
    assert_eq!(h.hub.client_count(), 0);
    h.stop().await;
}

// ─── Heartbeat ─────────────────────────────────────────────────────

fn fast_heartbeat() -> HubOptions {
    HubOptions {
        ping_interval: Duration::from_millis(40),
        pong_timeout: Duration::from_millis(160),
        ..hub_opts()
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_connection_that_never_pongs_is_closed() {
    let dir = tempfile::tempdir().unwrap();
    let h = harness(&dir, fast_heartbeat()).await;
    let started = std::time::Instant::now();
    assert_eq!(silent_client_close_code(h.addr).await, CLOSE_HEARTBEAT);
    assert!(
        started.elapsed() >= Duration::from_millis(160),
        "closed before the pong timeout: {:?}",
        started.elapsed()
    );
    h.stop().await;
}

/// Read, answering every ping, until a ping arrives at or after
/// `until`. Anything but a ping or a pong fails the test: the stream is
/// idle, and a close frame means the server gave up on the connection.
async fn read_pings_until(ws: &mut Client, until: tokio::time::Instant) {
    loop {
        let message = timeout(WAIT, ws.next())
            .await
            .expect("timed out waiting for a ping");
        match message {
            Some(Ok(Message::Ping(_))) if tokio::time::Instant::now() >= until => return,
            Some(Ok(Message::Ping(_) | Message::Pong(_))) => continue,
            other => panic!("expected only pings, got {other:?}"),
        }
    }
}

/// The client here is a real WebSocket client on a real clock: it
/// answers a ping when its task next reads. So the task reads the whole
/// time (nothing in it blocks, and the store's fsync runs on another
/// thread), and the timeout is long enough that a busy machine holding
/// the test up for a moment is not mistaken for a client that stopped
/// answering.
#[tokio::test(flavor = "multi_thread")]
async fn a_connection_that_pongs_stays_open_past_the_timeout() {
    let opts = HubOptions {
        ping_interval: Duration::from_millis(100),
        pong_timeout: Duration::from_secs(1),
        ..hub_opts()
    };
    let pong_timeout = opts.pong_timeout;
    let dir = tempfile::tempdir().unwrap();
    let h = harness(&dir, opts).await;
    let mut ws = connect(h.addr, "").await;
    let connected = tokio::time::Instant::now();

    // A ping this late was sent after a heartbeat check that the
    // connection would have failed with no pong on record: the server
    // closes at its first check more than one timeout after the last
    // pong (or after the start), and nothing is sent after that close.
    read_pings_until(&mut ws, connected + 2 * pong_timeout).await;

    // Still a working stream. The client keeps reading (and answering
    // pings) while the entry is made durable.
    let store = h.store.clone();
    let appended = tokio::task::spawn_blocking(move || {
        store
            .append("commit", b"{\"n\":1}", Some(1001), None)
            .unwrap();
        store.flush(None).unwrap();
    });
    assert_eq!(next_ids(&mut ws, 1).await, vec![1]);
    appended.await.unwrap();
    h.stop().await;
}

// ─── Server: auth, routes, shutdown ────────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn token_is_required_everywhere_except_health() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(Store::open(dir.path()).unwrap());
    let h = harness_on(store, hub_opts(), "s3cret").await;
    h.put_durable(1);

    let (status, body) = http_get(h.addr, "/health", None).await;
    assert_eq!(status, 200);
    let health: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(health["status"], "ok");
    assert_eq!(health["version"], env!("CARGO_PKG_VERSION"));

    // No token, wrong token, wrong scheme: 401 and no upgrade.
    assert_eq!(refused_status(try_connect(h.addr, "", None).await), 401);
    assert_eq!(
        refused_status(try_connect(h.addr, "", Some("wrong")).await),
        401
    );
    assert_eq!(http_get(h.addr, "/stream", None).await.0, 401);
    assert_eq!(
        h.hub.client_count(),
        0,
        "an unauthenticated request must never reach the stream"
    );
    // Authentication comes before routing: an unknown path does not
    // reveal itself without the token.
    assert_eq!(http_get(h.addr, "/nope", None).await.0, 401);
    assert_eq!(http_get(h.addr, "/nope", Some("s3cret")).await.0, 404);
    // `/health` is exempt only as a GET of exactly that path.
    assert_eq!(http_get(h.addr, "/health/x", None).await.0, 401);

    let mut ws = try_connect(h.addr, "", Some("s3cret")).await.unwrap();
    assert_eq!(next_ids(&mut ws, 1).await, vec![1]);
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn without_a_token_nothing_is_required() {
    let dir = tempfile::tempdir().unwrap();
    let h = harness(&dir, hub_opts()).await;
    assert_eq!(http_get(h.addr, "/health", None).await.0, 200);
    assert_eq!(http_get(h.addr, "/nope", None).await.0, 404);
    let _ws = connect(h.addr, "").await;
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn stream_is_409_when_the_output_is_not_websocket() {
    let (stop_tx, stop_rx) = watch::channel(false);
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    let listener = server::bind("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let handle = server::spawn(listener, ServerState::new("", None, shutdown_rx), stop_rx).unwrap();
    let addr = handle.local_addr();

    assert_eq!(refused_status(try_connect(addr, "", None).await), 409);
    // Also for a plain GET, with a message naming the setting.
    let (status, body) = http_get(addr, "/stream", None).await;
    assert_eq!(status, 409);
    assert!(body.contains("output.kind"), "{body}");
    assert_eq!(http_get(addr, "/health", None).await.0, 200);

    let _ = stop_tx.send(true);
    timeout(WAIT, handle.join())
        .await
        .expect("server must stop");
}

#[tokio::test(flavor = "multi_thread")]
async fn shutdown_refuses_new_streams_and_stopping_closes_open_ones_with_1001() {
    let dir = tempfile::tempdir().unwrap();
    let h = harness(&dir, hub_opts()).await;
    h.put_durable(1);
    let mut ws = connect(h.addr, "").await;
    assert_eq!(next_ids(&mut ws, 1).await, vec![1]);

    // The process-wide signal: no new streams, but the open one keeps
    // receiving while the pipeline drains.
    let _ = h.shutdown_tx.send(true);
    assert_eq!(refused_status(try_connect(h.addr, "", None).await), 503);
    h.put(2);
    h.store.flush(None).unwrap();
    assert_eq!(next_ids(&mut ws, 1).await, vec![2]);

    // Stopping the server closes it.
    let _ = h.stop_tx.send(true);
    assert_eq!(expect_close(&mut ws).await, CLOSE_GOING_AWAY);
    timeout(WAIT, h.server.join())
        .await
        .expect("server must stop once its connections are closed");
}

// ─── OutboxBackend ─────────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn backend_appends_the_entry_and_its_cursor_together() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(Store::open(dir.path()).unwrap());
    let backend = OutboxBackend::new(store.clone());
    let key = cursor_key(RELAY);

    assert_eq!(backend.get_cursor(&key).await.unwrap(), None);
    assert_eq!(backend.oldest_event_timestamp("x").await.unwrap(), None);
    let before = chrono::Utc::now() - chrono::Duration::seconds(1);

    let id = backend
        .xadd(
            "ignored",
            1,
            "commit",
            b"{\"n\":1}",
            Some(7),
            Some((RELAY, 7)),
        )
        .await
        .unwrap();
    assert_eq!(id, "1");
    assert_eq!(backend.get_cursor(&key).await.unwrap(), Some(7));
    // No cursor argument: the cursor stays.
    backend
        .xadd("ignored", 1, "resume", b"{}", None, None)
        .await
        .unwrap();
    assert_eq!(backend.get_cursor(&key).await.unwrap(), Some(7));
    // `max_len` is a Redis notion; nothing was trimmed to 1.
    assert_eq!(backend.xlen("ignored").await.unwrap(), 2);
    let oldest = backend
        .oldest_event_timestamp("ignored")
        .await
        .unwrap()
        .expect("an oldest entry");
    assert!(oldest >= before && oldest <= chrono::Utc::now());

    let entries = store.read_after(0, u64::MAX, 10).unwrap();
    assert_eq!(entries[0].event_type, "commit");
    assert_eq!(entries[0].seq, Some(7));
    assert_eq!(entries[0].data, b"{\"n\":1}");
    assert_eq!(entries[1].seq, None);

    // The persister's write is forward-only; rebase is not.
    backend.set_cursor(&key, 3).await.unwrap();
    assert_eq!(backend.get_cursor(&key).await.unwrap(), Some(7));
    backend.set_cursor(&key, 9).await.unwrap();
    assert_eq!(backend.get_cursor(&key).await.unwrap(), Some(9));
    backend.rebase_cursor(RELAY, 2).await.unwrap();
    assert_eq!(backend.get_cursor(&key).await.unwrap(), Some(2));
}

#[tokio::test(flavor = "multi_thread")]
async fn persisted_skips_reach_the_store_and_load_back_at_startup() {
    // Skips never reach `xadd`; the persister saves them. After a
    // restart `load_initial` reads the store.
    let dir = tempfile::tempdir().unwrap();
    {
        let store = Arc::new(Store::open(dir.path()).unwrap());
        let backend = OutboxBackend::new(store.clone());
        let cursors = Cursors::new();
        cursors.advance(RELAY, 50).await;
        let out = cursors.persist_all(&backend).await;
        assert_eq!((out.written, out.failed), (1, 0));
        // The save is a durable commit: it survives a crash right
        // after it.
        let crashed = tempfile::tempdir().unwrap();
        store.crash_copy_into(crashed.path());
        let recovered = Store::open(crashed.path()).unwrap();
        assert_eq!(recovered.get_cursor(&cursor_key(RELAY)).unwrap(), Some(50));
    }
    let store = Arc::new(Store::open(dir.path()).unwrap());
    let backend = OutboxBackend::new(store);
    let cursors = Cursors::new();
    cursors
        .load_initial(
            &backend,
            &[RELAY.to_string(), "wss://other.test".to_string()],
        )
        .await
        .unwrap();
    assert_eq!(cursors.get(RELAY).await, Some(50));
    assert_eq!(cursors.get("wss://other.test").await, None);
}

// ─── Publisher on the outbox: crash and restart ────────────────────

fn commit(n: u64) -> Event {
    Event::Commit(CommitEvent {
        repo: format!("did:plc:repo{n}"),
        commit: "bafycommit".into(),
        rev: format!("3k{n:04}"),
        since: None,
        ops: vec![Operation {
            action: "create".into(),
            path: format!("app.bsky.feed.post/{n}"),
            cid: Some("bafyrecord".into()),
            record: Some(json!({"$type": "app.bsky.feed.post", "text": format!("post {n}")})),
        }],
        time: "2026-11-27T00:00:00.000Z".into(),
        relay: RELAY.into(),
    })
}

fn outbox_publisher_opts() -> PublisherOptions {
    PublisherOptions {
        retry_initial: Duration::from_millis(10),
        retry_max: Duration::from_millis(40),
        cursor_store: CursorStore::StateStore,
        ..PublisherOptions::with_defaults("outbox", 1000, 1 << 20, OversizePolicy::SkipWithLog)
    }
}

async fn wait_for_appended(store: &Store, id: u64) {
    let deadline = tokio::time::Instant::now() + WAIT;
    while store.last_appended_id() < id {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the publisher never appended entry {id}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// The crash scenario of the durable outbox: entries appended after
/// the last flush are lost with their cursor moves, the relay replays
/// exactly those frames, and the replay regenerates them. Nothing a
/// client saw changes or has its id reused.
#[tokio::test(flavor = "multi_thread")]
async fn crash_before_a_flush_is_repaired_by_the_replay_with_no_id_reuse() {
    // ── Before the crash ──
    let dir = tempfile::tempdir().unwrap();
    let h = harness(&dir, hub_opts()).await;
    let cursors = Cursors::new();
    let (tx, rx) = mpsc::channel(16);
    let publisher_h = publisher::spawn(
        Arc::new(OutboxBackend::new(h.store.clone())),
        cursors.clone(),
        outbox_publisher_opts(),
        rx,
        Metrics::new(),
    );
    let mut ws = connect(h.addr, "").await;

    for seq in [101u64, 102] {
        tx.send(PublishOp::Publish(commit(seq), seq)).await.unwrap();
    }
    wait_for_appended(&h.store, 2).await;
    h.store.flush(None).unwrap();
    let seen: Vec<Value> = vec![next_json(&mut ws).await, next_json(&mut ws).await];
    assert_eq!(seen[0]["id"], 1);
    assert_eq!(seen[0]["seq"], 101);
    assert_eq!(seen[1]["id"], 2);
    assert_eq!(seen[1]["data"]["repo"], "did:plc:repo102");
    assert_eq!(seen[1]["data"]["live"], true);

    for seq in [103u64, 104] {
        tx.send(PublishOp::Publish(commit(seq), seq)).await.unwrap();
    }
    wait_for_appended(&h.store, 4).await;
    assert_eq!(cursors.get(RELAY).await, Some(104));
    // Appended, cursor moved, but not durable: the client must not
    // have seen them.
    expect_silence(&mut ws, Duration::from_millis(200)).await;
    let before_crash = h.store.read_after(0, u64::MAX, 10).unwrap();
    assert_eq!(before_crash.len(), 4);

    // ── Crash ──
    let crashed = tempfile::tempdir().unwrap();
    h.store.crash_copy_into(crashed.path());

    // ── Restart ──
    let store = Arc::new(Store::open(crashed.path()).unwrap());
    let survived = store.read_after(0, u64::MAX, 10).unwrap();
    assert_eq!(
        survived,
        before_crash[..2].to_vec(),
        "exactly the entries the client saw survive, unchanged"
    );
    let backend = Arc::new(OutboxBackend::new(store.clone()));
    let cursors = Cursors::new();
    cursors
        .load_initial(backend.as_ref(), &[RELAY.to_string()])
        .await
        .unwrap();
    assert_eq!(
        cursors.get(RELAY).await,
        Some(102),
        "the cursor went back with the lost entries, so the relay replays them"
    );

    let (tx2, rx2) = mpsc::channel(16);
    let publisher2 = publisher::spawn(
        backend,
        cursors.clone(),
        outbox_publisher_opts(),
        rx2,
        Metrics::new(),
    );
    // The relay resumes from the cursor it is given; frames still in
    // flight from before overlap it.
    for seq in [101u64, 102, 103, 104] {
        tx2.send(PublishOp::Publish(commit(seq), seq))
            .await
            .unwrap();
    }
    drop(tx2);
    let stats = timeout(WAIT, publisher2.join()).await.unwrap().unwrap();
    assert_eq!(
        stats.replayed_dropped, 2,
        "101 and 102 were already published"
    );
    assert_eq!(stats.events_published, 2);

    let after = store.read_after(0, u64::MAX, 10).unwrap();
    assert_eq!(after.len(), 4);
    assert_eq!(after[..2], before_crash[..2], "ids 1 and 2 are not reused");
    for (regenerated, lost) in after[2..].iter().zip(&before_crash[2..]) {
        assert_eq!(regenerated.id, lost.id);
        assert_eq!(regenerated.seq, lost.seq);
        assert_eq!(
            regenerated.data, lost.data,
            "the replay regenerates the lost entry byte for byte"
        );
    }
    assert_eq!(store.get_cursor(&cursor_key(RELAY)).unwrap(), Some(104));

    // A client resuming from what it saw gets exactly the rest.
    store.flush(None).unwrap();
    let h2 = harness_on(store, hub_opts(), "").await;
    let mut ws2 = connect(h2.addr, "?cursor=2").await;
    let rest = [next_json(&mut ws2).await, next_json(&mut ws2).await];
    assert_eq!(rest[0]["id"], 3);
    assert_eq!(rest[0]["seq"], 103);
    assert_eq!(rest[1]["id"], 4);
    assert_eq!(rest[1]["seq"], 104);

    drop(tx);
    let _ = timeout(WAIT, publisher_h.join()).await;
    h2.stop().await;
    h.stop().await;
}

/// A `live_tip` relay reset moves the cursor backwards. The store
/// writes cursors forward-only, so without `rebase_cursor` the stale
/// high cursor would come back after a restart.
#[tokio::test(flavor = "multi_thread")]
async fn live_tip_relay_reset_rebase_survives_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(Store::open(dir.path()).unwrap());
    let key = cursor_key(RELAY);
    // The relay's old numbering, saved durably.
    store.set_cursor_forward(&key, 1_000_000).unwrap();
    let backend = Arc::new(OutboxBackend::new(store.clone()));
    let cursors = Cursors::new();
    cursors
        .load_initial(backend.as_ref(), &[RELAY.to_string()])
        .await
        .unwrap();
    assert_eq!(cursors.get(RELAY).await, Some(1_000_000));

    let (tx, rx) = mpsc::channel(16);
    let publisher_h = publisher::spawn(
        backend,
        cursors.clone(),
        PublisherOptions {
            relay_reset_after: Duration::from_millis(50),
            on_stale_cursor: StaleCursorPolicy::LiveTip,
            ..outbox_publisher_opts()
        },
        rx,
        Metrics::new(),
    );
    // The relay restarted its numbering.
    tx.send(PublishOp::Publish(commit(1), 1)).await.unwrap();
    tokio::time::sleep(Duration::from_millis(90)).await;
    tx.send(PublishOp::Publish(commit(2), 2)).await.unwrap();
    wait_for_appended(&store, 1).await;
    let deadline = tokio::time::Instant::now() + WAIT;
    while cursors.get(RELAY).await != Some(2) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "cursor never reached 2"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    // Crash right here: the entry for seq 2 was never flushed.
    let crashed = tempfile::tempdir().unwrap();
    store.crash_copy_into(crashed.path());
    let restarted = Store::open(crashed.path()).unwrap();
    assert_eq!(
        restarted.get_cursor(&key).unwrap(),
        Some(1),
        "the stored cursor is the rebased value (seq - 1), not the stale high one"
    );
    assert_eq!(
        restarted.depth().unwrap(),
        0,
        "the unflushed entry is gone; the relay replays seq 2 from cursor 1"
    );

    // Without a crash, the forward-only append then covers seq 2.
    assert_eq!(store.get_cursor(&key).unwrap(), Some(2));
    drop(tx);
    let stats = timeout(WAIT, publisher_h.join()).await.unwrap().unwrap();
    assert_eq!(stats.replayed_dropped, 1);
    assert_eq!(stats.events_published, 1);
}

// ─── Wiring in main ────────────────────────────────────────────────

fn websocket_config(state_dir: &std::path::Path) -> crate::config::Config {
    use crate::config::{Config, OutputConfig, OutputKind, RelayConfig, ServerConfig, StateConfig};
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
        redis: None,
        filter: Default::default(),
        cursor: Default::default(),
        publisher: Default::default(),
        logging: Default::default(),
        repos: Default::default(),
        state: StateConfig {
            dir: state_dir.to_string_lossy().into_owned(),
            flush_interval_ms: 10,
        },
        output: OutputConfig {
            kind: OutputKind::Websocket,
            ..Default::default()
        },
        server: ServerConfig {
            bind: "127.0.0.1:0".into(),
            ..Default::default()
        },
        verify: Default::default(),
    }
}

/// The state-store half of a graceful shutdown, on the services `main`
/// actually starts: the flusher delivers, the client is closed with
/// 1001, its last ack is saved, and the clean-shutdown marker is the
/// final write.
#[tokio::test(flavor = "multi_thread")]
async fn graceful_shutdown_saves_the_ack_closes_clients_and_marks_the_store_clean() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = websocket_config(dir.path());
    cfg.validate().expect("the test config is valid");
    let store = Arc::new(Store::open(dir.path()).unwrap());
    assert!(!store.was_clean_shutdown());
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);

    let services = crate::start_state_services(&cfg, Some(store.clone()), &shutdown_rx, None)
        .await
        .expect("services start");
    assert!(
        services.flush_before_cursor_save.is_none(),
        "in WebSocket mode the cursor write is the durable commit"
    );
    let addr = services.server.as_ref().expect("a server").local_addr();
    let hub = services.hub.clone().expect("a hub");

    // The real flusher makes these deliverable; nothing here calls
    // flush.
    let backend = OutboxBackend::new(store.clone());
    for seq in [1u64, 2, 3] {
        backend
            .xadd("outbox", 0, "commit", b"{}", Some(seq), Some((RELAY, seq)))
            .await
            .unwrap();
    }
    let mut ws = connect(addr, "").await;
    assert_eq!(next_ids(&mut ws, 3).await, vec![1, 2, 3]);
    ack(&mut ws, 2).await;
    wait_for_ack(&hub, 2).await;
    drop(hub);
    drop(backend);

    timeout(WAIT, crate::shutdown_state_services(services))
        .await
        .expect("shutdown must finish");
    assert_eq!(expect_close(&mut ws).await, CLOSE_GOING_AWAY);
    // Every service let go of the store.
    wait_until_sole_owner(&store).await;
    drop(store);

    let reopened = Store::open(dir.path()).unwrap();
    assert!(reopened.was_clean_shutdown());
    assert_eq!(reopened.load_ack().unwrap(), Some(2));
    assert_eq!(reopened.depth().unwrap(), 3);
    assert_eq!(reopened.get_cursor(&cursor_key(RELAY)).unwrap(), Some(3));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_taken_port_is_a_startup_error_naming_the_bind() {
    let dir = tempfile::tempdir().unwrap();
    let taken = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut cfg = websocket_config(dir.path());
    cfg.server.bind = taken.local_addr().unwrap().to_string();
    let store = Arc::new(Store::open(dir.path()).unwrap());
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    let err = match crate::start_state_services(&cfg, Some(store), &shutdown_rx, None).await {
        Ok(_) => panic!("binding a taken port must fail"),
        Err(err) => err.to_string(),
    };
    assert!(err.contains("server.bind"), "{err}");
}

/// Every setting has its pipeline stage: nothing that loads is refused
/// at startup. The DID resolver is built exactly for the settings that
/// use it, and the verifier is configured from `[verify]`.
#[tokio::test]
async fn every_setting_starts_and_the_resolver_is_built_only_when_needed() {
    use crate::config::{ReposMode, VerifyMode};
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = websocket_config(dir.path());
    cfg.validate().expect("valid");
    assert!(!crate::needs_identity(&cfg), "plain websocket output");

    // Tracked mode, with backfill (the default) and without.
    cfg.repos.mode = ReposMode::Tracked;
    assert!(cfg.repos.backfill, "backfill is on by default");
    assert!(crate::needs_identity(&cfg), "the workers resolve DIDs");
    cfg.repos.backfill = false;
    assert!(!crate::needs_identity(&cfg));

    // Verification, in both modes and with either repos mode.
    for (mode, repos_mode) in [
        (VerifyMode::Warn, ReposMode::All),
        (VerifyMode::Drop, ReposMode::All),
        (VerifyMode::Warn, ReposMode::Tracked),
        (VerifyMode::Drop, ReposMode::Tracked),
    ] {
        cfg.verify.mode = mode;
        cfg.repos.mode = repos_mode;
        cfg.validate().expect("verification settings are valid");
        assert!(crate::needs_identity(&cfg));
        assert!(
            crate::build_identity(&cfg).is_ok(),
            "the resolver for verify.mode = {mode:?} must build"
        );
        let opts = crate::verify::VerifierOptions::from_config(&cfg);
        assert_eq!(opts.mode, mode);
        assert_eq!(opts.tracked, repos_mode == ReposMode::Tracked);
        assert_eq!(opts.concurrency, cfg.verify.resolve_concurrency as usize);
        assert_eq!(
            opts.resolve_timeout,
            Duration::from_millis(cfg.verify.resolve_timeout_ms)
        );
        // Only `drop` promises that everything on the stream verified.
        assert_eq!(
            cfg.capabilities().caps().contains(&"verified"),
            mode == VerifyMode::Drop
        );
    }
}

#[test]
fn state_command_line_is_parsed_strictly() {
    use crate::{StateCommand, parse_state_command};
    let args = |list: &[&str]| list.iter().map(|s| s.to_string()).collect::<Vec<_>>();
    assert_eq!(
        parse_state_command(&args(&["reset-cursor", "--relay", RELAY])),
        Ok(StateCommand::ResetCursor {
            relay: RELAY.to_string()
        })
    );
    let bad_lines: [&[&str]; 7] = [
        &[],
        &["reset-cursor"],
        &["reset-cursor", "--relay"],
        &["reset-cursor", "--relay", ""],
        &["reset-cursor", RELAY],
        &["reset-cursor", "--relay", RELAY, "extra"],
        &["drop-everything"],
    ];
    for bad in bad_lines {
        assert!(parse_state_command(&args(bad)).is_err(), "{bad:?}");
    }
}

/// The whole `state reset-cursor` command, minus the process boundary:
/// configuration from `HF_CONFIG_PATH`, the store on disk, the
/// operator-facing lines.
#[test]
fn state_reset_cursor_command_edits_the_store_named_by_the_config() {
    figment::Jail::expect_with(|jail| {
        let state_dir = jail.directory().join("state");
        let config_path = jail.directory().join("hf.toml");
        let write_config = |dir: &str| {
            std::fs::write(
                &config_path,
                format!(
                    "config_version = 1\n\n[relay]\nurl = \"{RELAY}\"\n\
                     reconnect_initial_delay_ms = 1000\nreconnect_max_delay_ms = 60000\n\
                     failover_threshold = 5\nfailover_cooldown_seconds = 600\n\n\
                     [output]\nkind = \"websocket\"\n\n[state]\ndir = {dir:?}\n"
                ),
            )
            .unwrap();
        };
        write_config(state_dir.to_str().unwrap());
        jail.set_env(
            crate::config::CONFIG_PATH_ENV,
            config_path.to_str().unwrap(),
        );
        let args = |list: &[&str]| list.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        let reset = args(&["reset-cursor", "--relay", RELAY]);
        let key = cursor_key(RELAY);

        // No store yet: an error, and the tool creates nothing.
        let (code, message) = crate::state_command(&reset).unwrap_err();
        assert_eq!(code, 1);
        assert!(message.contains("does not exist"), "{message}");
        assert!(!state_dir.exists());

        {
            let store = Store::open(&state_dir).unwrap();
            store.set_cursor_forward(&key, 4242).unwrap();
            // While the consumer holds the store, the tool is refused.
            let (code, message) = crate::state_command(&reset).unwrap_err();
            assert_eq!(code, 1);
            assert!(message.contains("locked"), "{message}");
            assert_eq!(store.get_cursor(&key).unwrap(), Some(4242));
        }

        let message = crate::state_command(&reset).expect("reset succeeds on a closed store");
        assert!(message.contains("was 4242"), "{message}");
        assert!(message.contains(RELAY), "{message}");
        assert_eq!(
            Store::open(&state_dir).unwrap().get_cursor(&key).unwrap(),
            None
        );

        let message = crate::state_command(&reset).expect("nothing to delete is not an error");
        assert!(message.contains("no cursor is stored"), "{message}");

        // Usage errors exit 2 before any file is touched.
        let (code, message) = crate::state_command(&args(&["reset-cursor"])).unwrap_err();
        assert_eq!(code, 2);
        assert!(message.contains("usage:"), "{message}");

        // Without a state directory there is nothing to edit.
        std::fs::write(
            &config_path,
            format!(
                "config_version = 1\n\n[relay]\nurl = \"{RELAY}\"\n\
                 reconnect_initial_delay_ms = 1000\nreconnect_max_delay_ms = 60000\n\
                 failover_threshold = 5\nfailover_cooldown_seconds = 600\n\n\
                 [redis]\nurl = \"redis://localhost:6379\"\nstream_key = \"firehose:events\"\n\
                 max_stream_len = 500000\n"
            ),
        )
        .unwrap();
        let (code, message) = crate::state_command(&reset).unwrap_err();
        assert_eq!(code, 1);
        assert!(message.contains("state.dir"), "{message}");
        Ok(())
    });
}
