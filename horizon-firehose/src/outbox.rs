//! The WebSocket output: a durable outbox in the state store, and the
//! stream protocol that serves it.
//!
//! Two halves:
//!
//! - [`OutboxBackend`] is the publisher's [`StreamBackend`] in
//!   WebSocket mode. `xadd` appends an entry to the outbox together
//!   with the relay cursor it covers, in one non-durable commit; the
//!   state flusher makes it durable shortly after.
//! - [`StreamHub`] serves `/stream` connections from the outbox. It
//!   sends only entries at or below the store's durable watermark, so
//!   nothing a client has seen can be lost in a crash or have its id
//!   reused.
//!
//! # Stream protocol
//!
//! - `GET /stream[?cursor=<id>][&mode=tail]`, upgraded to a WebSocket.
//!   With `cursor`, delivery starts after that id. Without it, an
//!   acking connection starts after the ack position (or at the oldest
//!   retained entry if nothing was ever acked), and a tail connection
//!   starts at the newest durable entry.
//! - Server → client, text frames in id order:
//!   `{"id": n, "type": "...", "seq": n|null, "data": {...}}`.
//!   When the next entry is not the one right after the client's
//!   position, because retention removed entries in between, a
//!   `{"gap": {"from": position, "to": id}}` frame comes first, where
//!   `to` is the id of the entry that follows.
//! - Client → server: `{"ack": n}`, cumulative. An ack above the last
//!   id sent closes the connection with 4400; an ack at or below the
//!   connection's current position is ignored.
//! - At most `output.max_in_flight` unacked entries are in flight.
//! - One acking client: a new acking connection closes the previous
//!   one with 4001. With `output.allow_multiple_clients`, `mode=tail`
//!   connections receive entries without acking and take nothing over.
//! - The server pings every 20 s and closes a connection that has not
//!   answered with a pong for 60 s (4408).
//! - Close codes: 1001 server shutting down, 4001 superseded, 4400 bad
//!   client message, 4408 heartbeat timeout, 1011 internal error.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::extract::ws::{CloseFrame, Message, WebSocket};
use serde::Deserialize;
use tokio::sync::{oneshot, watch};
use tracing::{debug, error, info, warn};

use crate::backend::{BackendError, StreamBackend};
use crate::cursor::cursor_key;
use crate::metrics::json_or_null;
use crate::store::{OutboxEntry, Store, StoreError};

/// Close code: the server is shutting down.
pub const CLOSE_GOING_AWAY: u16 = 1001;
/// Close code: internal error (the state store failed).
pub const CLOSE_INTERNAL: u16 = 1011;
/// Close code: a newer acking connection took over.
pub const CLOSE_SUPERSEDED: u16 = 4001;
/// Close code: bad client message (an ack above the last id sent, or
/// something that is not an ack).
pub const CLOSE_BAD_MESSAGE: u16 = 4400;
/// Close code: no pong within the heartbeat timeout.
pub const CLOSE_HEARTBEAT: u16 = 4408;

/// Entries read from the store per delivery round.
const DELIVERY_BATCH: usize = 256;
/// A single frame that cannot be written for this long means the
/// client is gone.
const SEND_TIMEOUT: Duration = Duration::from_secs(30);

fn backend_err(e: StoreError) -> BackendError {
    BackendError::Store(e.to_string())
}

// ─── StreamBackend ─────────────────────────────────────────────────

/// The publisher's backend in WebSocket mode. `stream_key` and
/// `max_len` are Redis notions and are ignored: there is one outbox,
/// and retention is the flusher's job.
#[derive(Clone)]
pub struct OutboxBackend {
    store: Arc<Store>,
}

impl OutboxBackend {
    pub fn new(store: Arc<Store>) -> Self {
        Self { store }
    }
}

impl StreamBackend for OutboxBackend {
    async fn xadd(
        &self,
        _stream_key: &str,
        _max_len: u64,
        event_type: &str,
        data: &[u8],
        seq: Option<u64>,
        cursor: Option<(&str, u64)>,
    ) -> Result<String, BackendError> {
        let event_type = event_type.to_string();
        let data = data.to_vec();
        let cursor = cursor.map(|(relay, seq)| (cursor_key(relay), seq));
        let id = self
            .store
            .run_blocking(move |store| {
                store.append(
                    &event_type,
                    &data,
                    seq,
                    cursor.as_ref().map(|(key, seq)| (key.as_str(), *seq)),
                )
            })
            .await
            .map_err(backend_err)?;
        Ok(id.to_string())
    }

    async fn rebase_cursor(&self, relay: &str, seq: u64) -> Result<(), BackendError> {
        let key = cursor_key(relay);
        self.store
            .run_blocking(move |store| store.rebase_cursor(&key, seq))
            .await
            .map_err(backend_err)
    }

    /// The persister's write: forward-only, in a durable commit.
    async fn set_cursor(&self, key: &str, seq: u64) -> Result<(), BackendError> {
        let key = key.to_string();
        self.store
            .run_blocking(move |store| store.set_cursor_forward(&key, seq))
            .await
            .map_err(backend_err)
    }

    async fn get_cursor(&self, key: &str) -> Result<Option<u64>, BackendError> {
        let key = key.to_string();
        self.store
            .run_blocking(move |store| store.get_cursor(&key))
            .await
            .map_err(backend_err)
    }

    async fn xlen(&self, _stream_key: &str) -> Result<u64, BackendError> {
        self.store
            .run_blocking(|store| store.depth())
            .await
            .map_err(backend_err)
    }

    async fn oldest_event_timestamp(
        &self,
        _stream_key: &str,
    ) -> Result<Option<chrono::DateTime<chrono::Utc>>, BackendError> {
        let ms = self
            .store
            .run_blocking(|store| store.oldest_appended_at_ms())
            .await
            .map_err(backend_err)?;
        Ok(ms.and_then(chrono::DateTime::from_timestamp_millis))
    }
}

// ─── Stream hub ────────────────────────────────────────────────────

#[derive(Debug, Clone)]
pub struct HubOptions {
    /// `output.max_in_flight`.
    pub max_in_flight: u64,
    /// `output.allow_multiple_clients`.
    pub allow_multiple_clients: bool,
    pub ping_interval: Duration,
    pub pong_timeout: Duration,
}

impl HubOptions {
    pub fn new(max_in_flight: u64, allow_multiple_clients: bool) -> Self {
        Self {
            max_in_flight,
            allow_multiple_clients,
            ping_interval: Duration::from_secs(20),
            pong_timeout: Duration::from_secs(60),
        }
    }
}

/// How a connection takes part in the stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamMode {
    /// The acking client. Its acks move the ack position.
    Ack,
    /// Delivery only (`?mode=tail`).
    Tail,
}

impl StreamMode {
    /// The name used in logs.
    pub fn as_str(self) -> &'static str {
        match self {
            StreamMode::Ack => "ack",
            StreamMode::Tail => "tail",
        }
    }
}

/// Query parameters of `GET /stream`.
#[derive(Debug, Default, Deserialize)]
pub struct StreamParams {
    pub cursor: Option<u64>,
    pub mode: Option<String>,
}

/// A validated request to stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StreamRequest {
    pub mode: StreamMode,
    pub cursor: Option<u64>,
}

/// Why a stream request is refused before the upgrade.
#[derive(Debug, PartialEq, Eq)]
pub enum StreamRefusal {
    /// 400.
    BadRequest(String),
    /// 409.
    Conflict(String),
}

#[derive(Debug, Default)]
struct AckState {
    /// Highest id acked (in memory).
    position: Option<u64>,
    /// What the store holds.
    saved: Option<u64>,
}

struct AckingConn {
    id: u64,
    supersede: oneshot::Sender<()>,
}

/// How a connection ended.
enum End {
    /// The client is gone; nothing to send.
    Gone,
    /// Close with this code and reason.
    Close(u16, &'static str),
}

#[derive(Deserialize)]
struct AckMessage {
    ack: u64,
}

/// Serves `/stream` connections from the outbox and owns the ack
/// position.
pub struct StreamHub {
    store: Arc<Store>,
    opts: HubOptions,
    ack: Mutex<AckState>,
    acking: Mutex<Option<AckingConn>>,
    next_conn: AtomicU64,
    /// Flips when the server stops; every connection closes with 1001.
    stop_rx: watch::Receiver<bool>,
    clients: AtomicU64,
    takeovers: AtomicU64,
}

impl StreamHub {
    /// Build the hub, loading the saved ack position. Blocking (one
    /// store read); call it at startup.
    pub fn new(
        store: Arc<Store>,
        opts: HubOptions,
        stop_rx: watch::Receiver<bool>,
    ) -> Result<Arc<Self>, StoreError> {
        let saved = store.load_ack()?;
        Ok(Arc::new(Self {
            store,
            opts,
            ack: Mutex::new(AckState {
                position: saved,
                saved,
            }),
            acking: Mutex::new(None),
            next_conn: AtomicU64::new(1),
            stop_rx,
            clients: AtomicU64::new(0),
            takeovers: AtomicU64::new(0),
        }))
    }

    /// The in-memory ack position.
    pub fn ack_position(&self) -> Option<u64> {
        self.ack.lock().unwrap().position
    }

    /// Connections currently open.
    pub fn client_count(&self) -> u64 {
        self.clients.load(Ordering::Relaxed)
    }

    /// Times a new acking connection replaced an older one.
    pub fn takeover_count(&self) -> u64 {
        self.takeovers.load(Ordering::Relaxed)
    }

    fn record_ack(&self, n: u64) {
        let mut ack = self.ack.lock().unwrap();
        if ack.position.is_none_or(|p| n > p) {
            ack.position = Some(n);
        }
    }

    /// Save the ack position if it moved since the last save.
    pub async fn save_ack(&self) -> Result<(), StoreError> {
        let position = {
            let ack = self.ack.lock().unwrap();
            if ack.position == ack.saved {
                return Ok(());
            }
            ack.position
        };
        let Some(position) = position else {
            return Ok(());
        };
        self.store
            .run_blocking(move |store| store.save_ack(position))
            .await?;
        let mut ack = self.ack.lock().unwrap();
        if ack.saved.is_none_or(|s| position > s) {
            ack.saved = Some(position);
        }
        Ok(())
    }

    /// Check a request before the upgrade.
    pub fn check(&self, params: &StreamParams) -> Result<StreamRequest, StreamRefusal> {
        let mode = match params.mode.as_deref() {
            None | Some("ack") => StreamMode::Ack,
            Some("tail") => {
                if !self.opts.allow_multiple_clients {
                    return Err(StreamRefusal::Conflict(
                        "mode=tail needs output.allow_multiple_clients = true".into(),
                    ));
                }
                StreamMode::Tail
            }
            Some(other) => {
                return Err(StreamRefusal::BadRequest(format!(
                    "unknown mode {other:?}; expected \"tail\" or no mode"
                )));
            }
        };
        if let Some(cursor) = params.cursor {
            // A client can only have seen ids up to the durable
            // watermark. Starting above it would silently skip entries.
            let durable = self.store.durable_id();
            if cursor > durable {
                return Err(StreamRefusal::BadRequest(format!(
                    "cursor {cursor} is ahead of the stream (newest deliverable id is {durable})"
                )));
            }
        }
        Ok(StreamRequest {
            mode,
            cursor: params.cursor,
        })
    }

    /// Serve one upgraded connection until it ends.
    pub async fn serve(self: Arc<Self>, mut socket: WebSocket, request: StreamRequest) {
        let conn_id = self.next_conn.fetch_add(1, Ordering::Relaxed);
        let mut superseded = None;
        if request.mode == StreamMode::Ack {
            let (tx, rx) = oneshot::channel();
            let previous = self.acking.lock().unwrap().replace(AckingConn {
                id: conn_id,
                supersede: tx,
            });
            if let Some(previous) = previous {
                self.takeovers.fetch_add(1, Ordering::Relaxed);
                warn!(
                    target: "horizon_firehose::metrics",
                    event_type = "ws_client_superseded",
                    old_connection = previous.id,
                    new_connection = conn_id,
                    "a new acking stream connection took over; closing the previous one"
                );
                let _ = previous.supersede.send(());
            }
            superseded = Some(rx);
        }
        self.clients.fetch_add(1, Ordering::Relaxed);
        info!(
            target: "horizon_firehose::metrics",
            event_type = "ws_client_connected",
            connection = conn_id,
            mode = request.mode.as_str(),
            cursor = %json_or_null(request.cursor),
            "stream client connected"
        );

        let end = self.run(&mut socket, request, &mut superseded).await;

        let (code, reason) = match end {
            End::Gone => (None, "client closed"),
            End::Close(code, reason) => (Some(code), reason),
        };
        if let Some(code) = code {
            let frame = CloseFrame {
                code,
                reason: reason.into(),
            };
            let _ =
                tokio::time::timeout(SEND_TIMEOUT, socket.send(Message::Close(Some(frame)))).await;
        }
        if request.mode == StreamMode::Ack {
            let mut slot = self.acking.lock().unwrap();
            if slot.as_ref().is_some_and(|c| c.id == conn_id) {
                *slot = None;
            }
        }
        self.clients.fetch_sub(1, Ordering::Relaxed);
        info!(
            target: "horizon_firehose::metrics",
            event_type = "ws_client_disconnected",
            connection = conn_id,
            close_code = %json_or_null(code.map(u64::from)),
            reason,
            "stream client disconnected"
        );
    }

    async fn run(
        &self,
        socket: &mut WebSocket,
        request: StreamRequest,
        superseded: &mut Option<oneshot::Receiver<()>>,
    ) -> End {
        let mut stop_rx = self.stop_rx.clone();
        if *stop_rx.borrow_and_update() {
            return End::Close(CLOSE_GOING_AWAY, "shutting down");
        }
        let mut durable_rx = self.store.subscribe_durable();

        // Where this connection stands: the last id it has (sent on
        // this connection, or claimed by `cursor`).
        let start = match (request.cursor, request.mode) {
            (Some(cursor), _) => cursor,
            (None, StreamMode::Ack) => match self.ack_position() {
                Some(position) => position,
                // Never acked: start at the oldest retained entry.
                None => match self.store.run_blocking(|s| s.oldest_id()).await {
                    Ok(Some(oldest)) => oldest.saturating_sub(1),
                    Ok(None) => self.store.last_appended_id(),
                    Err(err) => return store_failure(&err),
                },
            },
            // Start at the newest durable entry: it is the first frame.
            (None, StreamMode::Tail) => durable_rx.borrow().saturating_sub(1),
        };
        let mut sent_hi = start;
        // Everything at or below this needs no (further) ack from this
        // connection.
        let mut conn_ack = start;

        let mut ping = tokio::time::interval(self.opts.ping_interval);
        ping.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ping.tick().await;
        let mut last_pong = Instant::now();

        loop {
            let durable = *durable_rx.borrow_and_update();
            let room = match request.mode {
                StreamMode::Ack => self
                    .opts
                    .max_in_flight
                    .saturating_sub(sent_hi.saturating_sub(conn_ack)),
                StreamMode::Tail => u64::MAX,
            };
            let can_send = sent_hi < durable && room > 0;

            tokio::select! {
                biased;
                _ = wait_superseded(superseded) => {
                    return End::Close(CLOSE_SUPERSEDED, "superseded");
                }
                _ = stop_rx.changed() => {
                    return End::Close(CLOSE_GOING_AWAY, "shutting down");
                }
                received = socket.recv() => {
                    let message = match received {
                        Some(Ok(message)) => message,
                        Some(Err(_)) | None => return End::Gone,
                    };
                    match message {
                        Message::Close(_) => return End::Gone,
                        Message::Pong(_) => last_pong = Instant::now(),
                        // The WebSocket layer answers pings itself.
                        Message::Ping(_) => {}
                        Message::Binary(_) => {
                            return End::Close(CLOSE_BAD_MESSAGE, "unexpected binary message");
                        }
                        Message::Text(text) => {
                            if request.mode == StreamMode::Tail {
                                // Tail connections do not ack.
                                continue;
                            }
                            let Ok(AckMessage { ack }) = serde_json::from_str(text.as_str())
                            else {
                                return End::Close(CLOSE_BAD_MESSAGE, "expected {\"ack\": n}");
                            };
                            if ack > sent_hi {
                                return End::Close(
                                    CLOSE_BAD_MESSAGE,
                                    "ack above the last id sent",
                                );
                            }
                            if ack > conn_ack {
                                conn_ack = ack;
                                self.record_ack(ack);
                            }
                        }
                    }
                }
                _ = ping.tick() => {
                    if last_pong.elapsed() > self.opts.pong_timeout {
                        return End::Close(CLOSE_HEARTBEAT, "heartbeat timeout");
                    }
                    if let Err(end) =
                        send(socket, Message::Ping(Default::default()), superseded, &mut stop_rx)
                            .await
                    {
                        return end;
                    }
                }
                changed = durable_rx.changed(), if !can_send => {
                    if changed.is_err() {
                        return End::Close(CLOSE_GOING_AWAY, "shutting down");
                    }
                }
                _ = std::future::ready(()), if can_send => {
                    let limit = usize::try_from(room).unwrap_or(usize::MAX).min(DELIVERY_BATCH);
                    let after = sent_hi;
                    let entries = match self
                        .store
                        .run_blocking(move |s| s.read_after(after, durable, limit))
                        .await
                    {
                        Ok(entries) => entries,
                        Err(err) => return store_failure(&err),
                    };
                    if entries.is_empty() {
                        // Nothing left between the position and the
                        // watermark: retention removed it all.
                        let gap = gap_frame(sent_hi, durable.saturating_add(1));
                        if let Err(end) = send(socket, gap, superseded, &mut stop_rx).await {
                            return end;
                        }
                        sent_hi = durable;
                        conn_ack = conn_ack.max(durable);
                        continue;
                    }
                    for entry in entries {
                        if entry.id != sent_hi.saturating_add(1) {
                            // Retention removed the entries in between.
                            let gap = gap_frame(sent_hi, entry.id);
                            if let Err(end) = send(socket, gap, superseded, &mut stop_rx).await {
                                return end;
                            }
                            // The removed ids can never be acked.
                            conn_ack = conn_ack.max(entry.id - 1);
                        }
                        let id = entry.id;
                        let Some(frame) = entry_frame(&entry) else {
                            error!(id, "outbox entry is not valid UTF-8 JSON; closing the stream");
                            return End::Close(CLOSE_INTERNAL, "internal error");
                        };
                        if let Err(end) = send(socket, frame, superseded, &mut stop_rx).await {
                            return end;
                        }
                        sent_hi = id;
                    }
                }
            }
        }
    }
}

fn store_failure(err: &StoreError) -> End {
    error!(error = %err, "state store read failed while serving the stream");
    End::Close(CLOSE_INTERNAL, "internal error")
}

/// Resolves when this connection has been superseded; never for a
/// connection that cannot be (tail mode).
async fn wait_superseded(superseded: &mut Option<oneshot::Receiver<()>>) {
    match superseded.as_mut() {
        // An error means the sender was dropped, which only a newer
        // connection replacing the slot can do.
        Some(rx) => {
            let _ = rx.await;
        }
        None => std::future::pending().await,
    }
}

/// Send one frame, giving up at once if the connection is superseded
/// or the server stops, so a client that has stopped reading cannot
/// hold either up.
async fn send(
    socket: &mut WebSocket,
    message: Message,
    superseded: &mut Option<oneshot::Receiver<()>>,
    stop_rx: &mut watch::Receiver<bool>,
) -> Result<(), End> {
    tokio::select! {
        biased;
        _ = wait_superseded(superseded) => Err(End::Close(CLOSE_SUPERSEDED, "superseded")),
        _ = stop_rx.changed() => Err(End::Close(CLOSE_GOING_AWAY, "shutting down")),
        sent = tokio::time::timeout(SEND_TIMEOUT, socket.send(message)) => match sent {
            Ok(Ok(())) => Ok(()),
            Ok(Err(_)) | Err(_) => Err(End::Gone),
        },
    }
}

/// `{"id": n, "type": "...", "seq": n|null, "data": {...}}`. `data` is
/// spliced in as stored, not re-encoded. `None` if the stored bytes
/// are not UTF-8.
fn entry_frame(entry: &OutboxEntry) -> Option<Message> {
    let data = std::str::from_utf8(&entry.data).ok()?;
    let event_type = serde_json::to_string(&entry.event_type).ok()?;
    let seq = match entry.seq {
        Some(seq) => seq.to_string(),
        None => "null".to_string(),
    };
    let mut text = String::with_capacity(data.len() + event_type.len() + 64);
    text.push_str("{\"id\":");
    text.push_str(&entry.id.to_string());
    text.push_str(",\"type\":");
    text.push_str(&event_type);
    text.push_str(",\"seq\":");
    text.push_str(&seq);
    text.push_str(",\"data\":");
    text.push_str(data);
    text.push('}');
    Some(Message::Text(text.into()))
}

fn gap_frame(from: u64, to: u64) -> Message {
    Message::Text(format!("{{\"gap\":{{\"from\":{from},\"to\":{to}}}}}").into())
}

/// Handle to the task that saves the ack position.
pub struct AckSaverHandle {
    task: tokio::task::JoinHandle<()>,
}

impl AckSaverHandle {
    pub async fn join(self) {
        let _ = self.task.await;
    }
}

/// Save the ack position at most once per `interval` while it moves.
/// Exits when `stop_rx` flips; the caller saves once more at shutdown.
pub fn spawn_ack_saver(
    hub: Arc<StreamHub>,
    interval: Duration,
    mut stop_rx: watch::Receiver<bool>,
) -> AckSaverHandle {
    let task = crate::spawn_instrumented("ack_saver", async move {
        let mut ticker = tokio::time::interval(interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ticker.tick().await;
        loop {
            tokio::select! {
                biased;
                _ = stop_rx.changed() => break,
                _ = ticker.tick() => {
                    if let Err(err) = hub.save_ack().await {
                        warn!(error = %err, "saving the stream ack position failed; will retry");
                    }
                }
            }
        }
        debug!("ack saver stopped");
    });
    AckSaverHandle { task }
}
