//! The local HTTP listener: `GET /health`, the WebSocket stream and
//! the admin API.
//!
//! One axum listener on `server.bind`, started when `repos.mode =
//! "tracked"` or `output.kind = "websocket"`.
//!
//! # Authentication
//!
//! When `server.token` is set, every request except `GET /health`
//! needs `Authorization: Bearer <token>`, compared in constant time.
//! The check runs before routing, so an unauthenticated caller cannot
//! tell which paths exist. With an empty token there is no check;
//! config validation only allows that on a loopback bind, or with
//! `server.allow_insecure_bind`.
//!
//! # Routes
//!
//! - `GET /health`: liveness, never authenticated.
//! - `GET /stream`: the WebSocket output (see [`crate::outbox`]). 409
//!   unless `output.kind = "websocket"`; 503 once shutdown has begun.
//! - `GET /stats`: repo counts per state, the number of live events
//!   held back for repos being backfilled (`repos.buffered_events`),
//!   outbox depth and durable watermark.
//! - The tracked-repo routes below. All of them answer 409 unless
//!   `repos.mode = "tracked"`.
//!
//! # Tracked-repo routes
//!
//! Bodies and responses are JSON. An error is `{"error": "<message>"}`.
//!
//! Writes take `{"dids": ["did:plc:…", …]}`. Every DID is validated
//! first, and one invalid DID fails the whole request with 400 before
//! anything changes. A DID repeated inside one request counts once.
//! Each write becomes one command to the repo gate, which applies it
//! between two pipeline items and commits it durably; the response is
//! sent after that.
//!
//! - `POST /repos/add` → `{"added": n, "existing": n}`. Existing repos
//!   are left as they are.
//! - `POST /repos/remove` → `{"removed": n}`.
//! - `POST /repos/resync` → `{"reset": n, "untracked": n}`. 409 when
//!   `repos.backfill = false`.
//!
//! Other answers to a write:
//!
//! - `202 {"queued": true}`: the gate did not get to the command
//!   within 5 s (it is blocked on backpressure). The command is in its
//!   queue and still applies.
//! - `503`: shutdown has begun, or the gate's queue stayed full for
//!   5 s. The command was not queued and does not apply.
//! - `500`: the state store refused the commit. Nothing changed.
//!
//! Reads come straight from the state store:
//!
//! - `GET /repos?state=&cursor=&limit=` →
//!   `{"repos": [{"did", "state", "gen", "rev", "error"}], "cursor"}`,
//!   in DID order. `limit` defaults to 100 and is at most 1000.
//!   `cursor` in the response is null on the last page; otherwise pass
//!   it back to get the next page. `state` keeps only repos in that
//!   state. An empty parameter is the same as an absent one.
//! - `GET /repos/{did}` → the whole row
//!   (`did`, `state`, `gen`, `added_at`, `rev`, `last_rev`, `error`,
//!   `attempts`, `crash_attempts`, `next_attempt_at`, `max_car_bytes`),
//!   or 404 if the DID is not tracked. Times are Unix milliseconds.
//!   `last_rev` is written with each state change, so it can be behind
//!   the stream. `max_car_bytes` is null except for a repo in `error`
//!   with `car_too_large`, where it is the limit the repo exceeded;
//!   such a repo has no `next_attempt_at`.

use std::net::SocketAddr;
use std::sync::Arc;

use axum::Json;
use axum::Router;
use axum::extract::rejection::JsonRejection;
use axum::extract::ws::WebSocketUpgrade;
use axum::extract::ws::rejection::WebSocketUpgradeRejection;
use axum::extract::{Path, Query, Request, State};
use axum::http::{Method, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use serde::Deserialize;
use serde_json::json;
use subtle::ConstantTimeEq;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::{error, info};

use crate::outbox::{StreamHub, StreamParams, StreamRefusal};
use crate::repos::{RepoAdmin, RepoRow, RepoState, Submitted};
use crate::store::{Store, StoreError};

/// `limit` of `GET /repos` when the request gives none.
const LIST_DEFAULT_LIMIT: usize = 100;
/// Largest `limit` of `GET /repos`.
const LIST_MAX_LIMIT: usize = 1000;

/// Everything the handlers need.
#[derive(Clone)]
pub struct ServerState {
    /// `server.token`; `None` when empty (no authentication).
    token: Option<Arc<str>>,
    /// The stream hub; `None` unless `output.kind = "websocket"`.
    hub: Option<Arc<StreamHub>>,
    /// The process-wide shutdown signal. Once it flips, new stream
    /// connections and admin writes are refused; existing stream
    /// connections stay until the server itself is stopped.
    shutdown_rx: watch::Receiver<bool>,
    /// The tracked repos; `None` unless `repos.mode = "tracked"`.
    repos: Option<RepoAdmin>,
    /// The state store, for `GET /stats`.
    store: Option<Arc<Store>>,
}

impl ServerState {
    pub fn new(
        token: &str,
        hub: Option<Arc<StreamHub>>,
        shutdown_rx: watch::Receiver<bool>,
    ) -> Self {
        Self {
            token: (!token.is_empty()).then(|| Arc::from(token)),
            hub,
            shutdown_rx,
            repos: None,
            store: None,
        }
    }

    /// Serve the tracked-repo routes (`repos.mode = "tracked"`).
    pub fn with_repos(mut self, repos: RepoAdmin) -> Self {
        self.repos = Some(repos);
        self
    }

    /// The state store `GET /stats` reads.
    pub fn with_store(mut self, store: Arc<Store>) -> Self {
        self.store = Some(store);
        self
    }

    fn shutting_down(&self) -> bool {
        *self.shutdown_rx.borrow()
    }
}

fn error_response(status: StatusCode, message: impl Into<String>) -> Response {
    (status, Json(json!({ "error": message.into() }))).into_response()
}

/// Build the router.
pub fn router(state: ServerState) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/stream", get(stream))
        .route("/stats", get(stats))
        .route("/repos", get(repos_list))
        .route("/repos/add", post(repos_add))
        .route("/repos/remove", post(repos_remove))
        .route("/repos/resync", post(repos_resync))
        .route("/repos/{did}", get(repos_get))
        .fallback(not_found)
        // Outermost, and applied to the fallback too: authentication
        // comes before routing.
        .layer(middleware::from_fn_with_state(state.clone(), require_token))
        .with_state(state)
}

async fn not_found() -> Response {
    error_response(StatusCode::NOT_FOUND, "not found")
}

/// Whether `header_value` is `Bearer <token>` for the expected token.
/// The token bytes are compared in constant time.
fn bearer_matches(header_value: Option<&str>, expected: &str) -> bool {
    let Some(provided) = header_value.and_then(|v| v.strip_prefix("Bearer ")) else {
        return false;
    };
    provided.as_bytes().ct_eq(expected.as_bytes()).into()
}

async fn require_token(State(state): State<ServerState>, request: Request, next: Next) -> Response {
    let is_health = request.method() == Method::GET && request.uri().path() == "/health";
    if let Some(expected) = &state.token
        && !is_health
    {
        let provided = request
            .headers()
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok());
        if !bearer_matches(provided, expected) {
            let mut response = error_response(StatusCode::UNAUTHORIZED, "unauthorized");
            response.headers_mut().insert(
                header::WWW_AUTHENTICATE,
                header::HeaderValue::from_static("Bearer"),
            );
            return response;
        }
    }
    next.run(request).await
}

async fn health() -> Json<serde_json::Value> {
    Json(json!({
        "status": "ok",
        "version": env!("CARGO_PKG_VERSION"),
    }))
}

async fn stream(
    State(state): State<ServerState>,
    Query(params): Query<StreamParams>,
    upgrade: Result<WebSocketUpgrade, WebSocketUpgradeRejection>,
) -> Response {
    let Some(hub) = state.hub.clone() else {
        return error_response(
            StatusCode::CONFLICT,
            "the WebSocket stream is available only with output.kind = \"websocket\"",
        );
    };
    if state.shutting_down() {
        return error_response(StatusCode::SERVICE_UNAVAILABLE, "shutting down");
    }
    let request = match hub.check(&params) {
        Ok(request) => request,
        Err(StreamRefusal::BadRequest(message)) => {
            return error_response(StatusCode::BAD_REQUEST, message);
        }
        Err(StreamRefusal::Conflict(message)) => {
            return error_response(StatusCode::CONFLICT, message);
        }
    };
    match upgrade {
        Ok(upgrade) => upgrade.on_upgrade(move |socket| hub.serve(socket, request)),
        Err(rejection) => rejection.into_response(),
    }
}

// ─── Tracked repos ─────────────────────────────────────────────────

fn store_error(err: &StoreError) -> Response {
    error!(error = %err, "admin API: state store read failed");
    error_response(StatusCode::INTERNAL_SERVER_ERROR, err.to_string())
}

/// The tracked-repo handle, or the 409 every `/repos*` route gives
/// outside tracked mode.
fn tracked_repos(state: &ServerState) -> Result<&RepoAdmin, Response> {
    state.repos.as_ref().ok_or_else(|| {
        error_response(
            StatusCode::CONFLICT,
            "the /repos routes are available only with repos.mode = \"tracked\"",
        )
    })
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct DidsBody {
    dids: Vec<String>,
}

/// The checks every write shares, in order: tracked mode (409), not
/// shutting down (503), a well-formed body (400), every DID valid
/// (400). Nothing reaches the gate unless all of them pass.
fn write_request(
    state: &ServerState,
    body: Result<Json<DidsBody>, JsonRejection>,
) -> Result<(&RepoAdmin, Vec<String>), Response> {
    let repos = tracked_repos(state)?;
    if state.shutting_down() {
        return Err(error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            "shutting down",
        ));
    }
    let Json(DidsBody { dids }) = body.map_err(|rejection| {
        error_response(
            StatusCode::BAD_REQUEST,
            format!(
                "the body must be JSON of the form {{\"dids\": [\"did:…\"]}}: {}",
                rejection.body_text()
            ),
        )
    })?;
    for (i, did) in dids.iter().enumerate() {
        if let Err(err) = proto_blue_syntax::Did::new(did) {
            return Err(error_response(
                StatusCode::BAD_REQUEST,
                format!("dids[{i}] ({did:?}) is not a valid DID: {err}; nothing was changed"),
            ));
        }
    }
    Ok((repos, dids))
}

/// The response for a write, given what became of its command.
fn write_response<T>(
    submitted: Submitted<T>,
    applied: impl FnOnce(T) -> serde_json::Value,
) -> Response {
    match submitted {
        Submitted::Applied(outcome) => Json(applied(outcome)).into_response(),
        Submitted::Queued => {
            (StatusCode::ACCEPTED, Json(json!({ "queued": true }))).into_response()
        }
        Submitted::Busy => error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            "the command queue is full; the command was not queued",
        ),
        Submitted::Closed => error_response(StatusCode::SERVICE_UNAVAILABLE, "shutting down"),
        Submitted::Failed(message) => error_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("{message}; nothing was changed"),
        ),
    }
}

async fn repos_add(
    State(state): State<ServerState>,
    body: Result<Json<DidsBody>, JsonRejection>,
) -> Response {
    let (repos, dids) = match write_request(&state, body) {
        Ok(request) => request,
        Err(response) => return response,
    };
    write_response(
        repos.add(dids).await,
        |outcome| json!({ "added": outcome.added, "existing": outcome.existing }),
    )
}

async fn repos_remove(
    State(state): State<ServerState>,
    body: Result<Json<DidsBody>, JsonRejection>,
) -> Response {
    let (repos, dids) = match write_request(&state, body) {
        Ok(request) => request,
        Err(response) => return response,
    };
    write_response(
        repos.remove(dids).await,
        |outcome| json!({ "removed": outcome.removed }),
    )
}

async fn repos_resync(
    State(state): State<ServerState>,
    body: Result<Json<DidsBody>, JsonRejection>,
) -> Response {
    if state.repos.as_ref().is_some_and(|repos| !repos.backfill()) {
        return error_response(
            StatusCode::CONFLICT,
            "resync needs repos.backfill = true: without backfill there is nothing to redo",
        );
    }
    let (repos, dids) = match write_request(&state, body) {
        Ok(request) => request,
        Err(response) => return response,
    };
    write_response(
        repos.resync(dids).await,
        |outcome| json!({ "reset": outcome.reset, "untracked": outcome.untracked }),
    )
}

/// Query of `GET /repos`. All strings, so an empty parameter (as in
/// `?state=&cursor=&limit=`) reads as absent instead of failing.
#[derive(Debug, Default, Deserialize)]
struct ListParams {
    state: Option<String>,
    cursor: Option<String>,
    limit: Option<String>,
}

fn non_empty(value: Option<String>) -> Option<String> {
    value.filter(|v| !v.is_empty())
}

async fn repos_list(
    State(state): State<ServerState>,
    Query(params): Query<ListParams>,
) -> Response {
    let repos = match tracked_repos(&state) {
        Ok(repos) => repos,
        Err(response) => return response,
    };
    let wanted = match non_empty(params.state) {
        None => None,
        Some(name) => match RepoState::parse(&name) {
            Some(state) => Some(state),
            None => {
                return error_response(
                    StatusCode::BAD_REQUEST,
                    format!(
                        "state ({name:?}) must be one of pending, backfilling, active, error, desynced"
                    ),
                );
            }
        },
    };
    let limit = match non_empty(params.limit) {
        None => LIST_DEFAULT_LIMIT,
        Some(text) => match text.parse::<usize>() {
            Ok(n) if (1..=LIST_MAX_LIMIT).contains(&n) => n,
            _ => {
                return error_response(
                    StatusCode::BAD_REQUEST,
                    format!("limit ({text:?}) must be a number from 1 to {LIST_MAX_LIMIT}"),
                );
            }
        },
    };
    match repos.list(wanted, non_empty(params.cursor), limit).await {
        Ok(page) => {
            let rows: Vec<serde_json::Value> = page
                .repos
                .iter()
                .map(|(did, row)| {
                    json!({
                        "did": did,
                        "state": row.state.as_str(),
                        "gen": row.generation,
                        "rev": row.rev,
                        "error": row.error,
                    })
                })
                .collect();
            Json(json!({ "repos": rows, "cursor": page.next_cursor })).into_response()
        }
        Err(err) => store_error(&err),
    }
}

fn full_row(did: &str, row: &RepoRow) -> serde_json::Value {
    json!({
        "did": did,
        "state": row.state.as_str(),
        "gen": row.generation,
        "added_at": row.added_at,
        "rev": row.rev,
        "last_rev": row.last_rev,
        "error": row.error,
        "attempts": row.attempts,
        "crash_attempts": row.crash_attempts,
        "next_attempt_at": row.next_attempt_at,
        "max_car_bytes": row.max_car_bytes,
    })
}

async fn repos_get(State(state): State<ServerState>, Path(did): Path<String>) -> Response {
    let repos = match tracked_repos(&state) {
        Ok(repos) => repos,
        Err(response) => return response,
    };
    match repos.get(did.clone()).await {
        Ok(Some(row)) => Json(full_row(&did, &row)).into_response(),
        Ok(None) => error_response(StatusCode::NOT_FOUND, format!("{did} is not tracked")),
        Err(err) => store_error(&err),
    }
}

/// `GET /stats`. `repos` is null outside tracked mode, `outbox` is null
/// unless `output.kind = "websocket"`.
async fn stats(State(state): State<ServerState>) -> Response {
    let Some(store) = state.store.clone() else {
        return Json(json!({ "repos": null, "outbox": null })).into_response();
    };
    let with_repos = state.repos.is_some();
    let with_outbox = state.hub.is_some();
    let read = store
        .run_blocking(move |store| {
            let repos = if with_repos {
                let counts = crate::repos::count_by_state(store)?;
                let by_state: serde_json::Map<String, serde_json::Value> = RepoState::ALL
                    .into_iter()
                    .map(|s| {
                        let count = counts.get(&s).copied().unwrap_or(0);
                        (s.as_str().to_string(), json!(count))
                    })
                    .collect();
                json!({
                    "tracked": counts.values().sum::<u64>(),
                    "by_state": by_state,
                    // Live events held back for repos that are being
                    // backfilled, over all repos.
                    "buffered_events": store.gate_len()?,
                })
            } else {
                serde_json::Value::Null
            };
            let outbox = if with_outbox {
                json!({
                    "depth": store.depth()?,
                    "oldest_id": store.oldest_id()?,
                    "last_id": store.last_appended_id(),
                    "durable_id": store.durable_id(),
                })
            } else {
                serde_json::Value::Null
            };
            Ok(json!({ "repos": repos, "outbox": outbox }))
        })
        .await;
    match read {
        Ok(body) => Json(body).into_response(),
        Err(err) => store_error(&err),
    }
}

/// Handle to the running server.
pub struct ServerHandle {
    pub(crate) task: JoinHandle<()>,
    local_addr: SocketAddr,
}

impl ServerHandle {
    /// The address actually bound (differs from the configured one
    /// when that asked for port 0).
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Wait for the server to finish after its stop signal.
    pub async fn join(self) {
        let _ = self.task.await;
    }
}

/// Bind `addr`. Separate from [`spawn`] so a bind failure is a startup
/// error, reported before the pipeline starts.
pub async fn bind(addr: SocketAddr) -> std::io::Result<TcpListener> {
    TcpListener::bind(addr).await
}

/// Serve on `listener` until `stop_rx` flips, then finish open
/// requests and return. Stream connections watch the same signal (it
/// is the hub's) and close with 1001.
pub fn spawn(
    listener: TcpListener,
    state: ServerState,
    mut stop_rx: watch::Receiver<bool>,
) -> std::io::Result<ServerHandle> {
    let local_addr = listener.local_addr()?;
    let app = router(state);
    let task = crate::spawn_instrumented("server", async move {
        info!(
            target: "horizon_firehose::metrics",
            event_type = "server_started",
            bind = %local_addr,
            "HTTP server listening"
        );
        let stop = async move {
            // An error means the sender is gone: stop as well.
            let _ = stop_rx.wait_for(|stopped| *stopped).await;
        };
        if let Err(err) = axum::serve(listener, app)
            .with_graceful_shutdown(stop)
            .await
        {
            error!(error = %err, "HTTP server failed");
        }
    });
    Ok(ServerHandle { task, local_addr })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bearer_check_needs_the_exact_scheme_and_token() {
        assert!(bearer_matches(Some("Bearer s3cret"), "s3cret"));
        assert!(!bearer_matches(None, "s3cret"));
        assert!(!bearer_matches(Some("s3cret"), "s3cret"));
        assert!(!bearer_matches(Some("bearer s3cret"), "s3cret"));
        assert!(!bearer_matches(Some("Basic s3cret"), "s3cret"));
        assert!(!bearer_matches(Some("Bearer s3cre"), "s3cret"));
        assert!(!bearer_matches(Some("Bearer s3cret "), "s3cret"));
        assert!(!bearer_matches(Some("Bearer "), "s3cret"));
        assert!(!bearer_matches(Some("Bearer S3CRET"), "s3cret"));
    }
}
