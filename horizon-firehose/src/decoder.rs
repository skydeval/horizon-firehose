//! Decode raw firehose frames into typed events.
//!
//! # Wire format
//!
//! Each binary WebSocket frame from `com.atproto.sync.subscribeRepos`
//! contains *two* consecutive DAG-CBOR objects:
//!
//! 1. **Header** — `{op: i8, t?: string}`. `op == 1` is a normal
//!    event with `t` naming the type (`#commit`, `#identity`, …);
//!    `op == -1` is an error frame with body `{error, message?}`.
//! 2. **Body** — payload object whose shape depends on `t`. For
//!    commits the `blocks` field is a CAR file packing the CIDs and
//!    CBOR bodies of every record touched by the commit.
//!
//! # Error policy
//!
//! Every decode path returns `Result<_, DecodeError>`; nothing
//! panics or unwraps on wire data. Per DESIGN.md §3 "CBOR/CAR decode
//! failure", callers (the supervisor) increment a counter and drop
//! the frame on `Err`. `OutdatedCursor` is surfaced as its own
//! `DecodedFrame` variant so the cursor module can dispatch per
//! `on_stale_cursor` config.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use proto_blue_lex_cbor::{CborError, decode, decode_all};
use proto_blue_lex_data::{Cid, LexValue};
use proto_blue_repo::firehose::{CommitEvent as FrameCommit, RepoOp, RepoOpAction};
use proto_blue_repo::read_car;
use thiserror::Error;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tracing::{debug, error, info, warn};

use crate::config::{ProtocolErrorPolicy, StaleCursorPolicy};
use crate::event::{
    AccountEvent, CommitEvent, Event, HandleEvent, IdentityEvent, Operation, ResumeReason,
    SyncEvent, TombstoneEvent,
};
use crate::metrics::Metrics;
use crate::publisher::PublishOp;
use crate::verify::Proof;
use crate::ws_reader::{Frame, WsReader, WsReaderControl};

/// Phase 10.5 finding 5.1: policy knobs the decoder consults when
/// protocol-level signal frames arrive. Parsed into this struct once
/// at startup so the decoder task has everything it needs without
/// reaching back into the `Config`.
#[derive(Debug, Clone, Copy)]
pub struct DecoderPolicies {
    pub on_stale_cursor: StaleCursorPolicy,
    pub on_protocol_error: ProtocolErrorPolicy,
    /// `publisher.publish_sync`: publish `#sync` as a `sync` event
    /// instead of an in-band skip.
    pub publish_sync: bool,
    /// Tracked mode: forward every `#sync` as a `sync` event whatever
    /// `publish_sync` says, because the repo gate acts on it. The gate
    /// turns it back into a skip when `publish_sync` is off, so the
    /// stream is unchanged.
    pub forward_sync: bool,
    /// `publisher.publish_resume`: forward loss points (stale cursor,
    /// dial with no saved cursor) to the publisher as resume markers.
    pub publish_resume: bool,
    /// `verify.mode` is not `off`: every commit, and every forwarded
    /// `#sync`, leaves the decoder with the frame's blocks attached
    /// ([`PublishOp::Verify`]) for the verifier stage. Off, nothing is
    /// attached and the decoder's output is what it always was.
    pub attach_proofs: bool,
}

impl DecoderPolicies {
    /// Map from the user-facing `[cursor]` config section. The stream
    /// options start off; set them with [`Self::with_stream_options`].
    pub fn from_cursor_config(cfg: &crate::config::CursorConfig) -> Self {
        Self {
            on_stale_cursor: cfg.on_stale_cursor,
            on_protocol_error: cfg.on_protocol_error,
            publish_sync: false,
            forward_sync: false,
            publish_resume: false,
            attach_proofs: false,
        }
    }

    /// Apply `verify.mode`: with verification on, commits and forwarded
    /// syncs carry their frame's blocks to the verifier (see
    /// [`Self::attach_proofs`]).
    pub fn with_verification(mut self, verifying: bool) -> Self {
        self.attach_proofs = verifying;
        self
    }

    /// Apply the `[publisher]` stream options.
    pub fn with_stream_options(mut self, cfg: &crate::config::PublisherConfig) -> Self {
        self.publish_sync = cfg.publish_sync;
        self.publish_resume = cfg.publish_resume;
        self
    }

    /// Apply `repos.mode`: in tracked mode `#sync` frames are always
    /// forwarded as events (see [`Self::forward_sync`]).
    pub fn with_tracked_mode(mut self, tracked: bool) -> Self {
        self.forward_sync = tracked;
        self
    }

    /// Whether a `#sync` frame leaves the decoder as an event rather
    /// than as an in-band skip.
    pub(crate) fn sync_is_forwarded(&self) -> bool {
        self.publish_sync || self.forward_sync
    }

    /// Decide what the decoder should do on an `OutdatedCursor`
    /// frame. Extracted into its own method so unit tests can
    /// exercise the policy matrix without constructing a whole
    /// WebSocket pipeline.
    pub(crate) fn outdated_cursor_action(
        &self,
        relay: &str,
        message: Option<&str>,
    ) -> PolicyAction {
        match self.on_stale_cursor {
            StaleCursorPolicy::LiveTip => PolicyAction::Continue,
            StaleCursorPolicy::Exit => PolicyAction::Exit(PolicyExit {
                task: "decoder",
                reason: format!(
                    "on_stale_cursor=exit after OutdatedCursor from {relay}: message={message:?}"
                ),
            }),
        }
    }

    /// Same shape as `outdated_cursor_action`, but for non-Outdated
    /// `#info` / `op=-1` frames that fall under `on_protocol_error`.
    pub(crate) fn protocol_error_action(
        &self,
        relay: &str,
        name: &str,
        message: Option<&str>,
    ) -> PolicyAction {
        match self.on_protocol_error {
            ProtocolErrorPolicy::ReconnectFromLiveTip => PolicyAction::Continue,
            ProtocolErrorPolicy::Exit => PolicyAction::Exit(PolicyExit {
                task: "decoder",
                reason: format!(
                    "on_protocol_error=exit after info frame `{name}` from {relay}: \
                     message={message:?}"
                ),
            }),
        }
    }
}

/// What `DecoderPolicies::*_action` returns. `Continue` keeps the
/// decoder loop running; `Exit` carries the reason string up to the
/// coordinator so it can surface a non-zero process exit with proper
/// attribution.
#[derive(Debug)]
pub(crate) enum PolicyAction {
    Continue,
    Exit(PolicyExit),
}

/// Phase 10.5 finding 5.1: reason for a clean policy-driven exit
/// the decoder forwards to the coordinator. Surfaced via a shared
/// sender so `main` can turn it into a non-zero process exit AFTER
/// the normal shutdown cascade has run (drain publisher, flush
/// cursor, etc.). Without this, a policy = Exit configuration would
/// silently continue running.
#[derive(Debug, Clone)]
pub struct PolicyExit {
    /// Pipeline task that raised the exit (`"decoder"` or
    /// `"publisher"`), for the process's final error attribution.
    pub task: &'static str,
    /// Human-readable description (e.g.
    /// `"on_stale_cursor=exit after OutdatedCursor from wss://…"`).
    pub reason: String,
}

/// Top-level result of decoding one binary frame.
#[derive(Debug)]
pub enum DecodedFrame {
    /// A republishable event, carrying the firehose sequence number
    /// that Phase 4's publisher uses as the cursor advance target.
    Event { event: Event, seq: u64 },
    /// `#info` / error frame with name `OutdatedCursor`. Supervisor
    /// branches on `cursor.on_stale_cursor` config.
    OutdatedCursor { message: Option<String> },
    /// Any other protocol-level info or error frame.
    Info {
        name: String,
        message: Option<String>,
    },
    /// `#sync`: a repo's current head without operations. Published as
    /// a `sync` event under `publisher.publish_sync`; otherwise it is a
    /// known skip (distinct from `UnknownFrameType`, which is a real
    /// decode failure for a type the protocol added without us
    /// noticing). Either way `seq` reaches the publisher in order, so
    /// the cursor still advances past it (otherwise replays would loop
    /// forever on a `#sync` at tip).
    Sync { event: SyncEvent, seq: u64 },
}

#[derive(Debug, Error)]
pub enum DecodeError {
    #[error("CBOR decode failed: {0}")]
    Cbor(#[from] CborError),

    #[error("CAR file parse failed: {0}")]
    Car(String),

    #[error("frame had {got} top-level CBOR objects, expected 2 (header + body)")]
    TruncatedFrame { got: usize },

    #[error("expected map for {context}, got {got}")]
    ExpectedMap {
        context: &'static str,
        got: &'static str,
    },

    #[error("missing required field `{0}`")]
    MissingField(&'static str),

    #[error("field `{field}` expected {expected}, got {got}")]
    TypeMismatch {
        field: &'static str,
        expected: &'static str,
        got: &'static str,
    },

    #[error("unknown frame type `{0}`")]
    UnknownFrameType(String),

    #[error("op references CID {cid} that is not present in the CAR blocks")]
    MissingCarBlock { cid: String },

    #[error("nested record decode at path `{path}` failed: {source}")]
    RecordDecode {
        path: String,
        #[source]
        source: Box<DecodeError>,
    },

    /// Phase 8.5 review finding 3.2: frame exceeds the ATProto spec's
    /// 5MB ceiling. tungstenite accepts up to its 64MB default and
    /// proto-blue-ws doesn't plumb through a `WebSocketConfig`
    /// override (tracking: proto-blue#5), so we backstop at the
    /// decoder to cap peak memory during decode.
    #[error("frame size {size} bytes exceeds AT-spec maximum {max} bytes")]
    FrameTooLarge { size: usize, max: usize },

    /// Phase 8.5 review finding 3.1: a preflight byte-scan walks
    /// the CBOR nesting depth without decoding; anything deeper than
    /// `MAX_PREFLIGHT_DEPTH` is rejected before allocation begins.
    /// A hostile frame at depth > this would otherwise stack-overflow
    /// one of three recursive decoders (ciborium, cbor_to_lex,
    /// lex_to_json), aborting the process via SIGABRT.
    #[error("frame exceeds maximum CBOR nesting depth: depth {depth} > max {max}")]
    FrameTooDeep { depth: u32, max: u32 },

    /// Defense-in-depth twin for `FrameTooDeep`: the preflight scan is
    /// the primary shield, but `lex_to_json` also carries a depth
    /// argument so a future regression in the scanner (or a legitimate
    /// but deep record that somehow slips past) can't recurse without
    /// bound.
    #[error("record exceeds maximum JSON nesting depth at depth {depth}")]
    RecordTooDeep { depth: u32 },

    /// The preflight scanner found a byte sequence that isn't
    /// well-formed DAG-CBOR (reserved info bits, indefinite-length
    /// item where DAG-CBOR requires definite length, etc.). Returned
    /// as a decode error rather than a decoder panic.
    #[error("malformed CBOR in preflight scan: {0}")]
    MalformedCbor(&'static str),

    /// Phase 10.5 review finding 3.4: the firehose spec is
    /// "header + body, exactly two top-level CBOR values." Anything
    /// beyond that would be consumed by `decode_all` (which runs
    /// until bytes are exhausted) and cause the recursive decoders
    /// — ciborium, `cbor_to_lex`, `lex_to_json` — to run on the
    /// extra values without going through the depth preflight
    /// (which caps its stack at depth-per-outer-value). A hostile
    /// frame with three or more top-level items could stack-overflow
    /// via the extras and trip SIGABRT → crashloop (cursor preserved,
    /// relay replays the same hostile frame on restart). The
    /// preflight now returns the byte offset it consumed; anything
    /// after that is rejected here.
    #[error(
        "frame has {got_bytes_after} extra byte(s) after the two top-level CBOR values; \
         firehose frames are `header` + `body` only"
    )]
    ExtraTopLevelValues { got_bytes_after: usize },
}

/// Phase 8.5 review finding 3.2: ATProto firehose spec hard maximum.
/// tungstenite's default `max_message_size` is 64 MiB, and
/// proto-blue-ws doesn't plumb through a `WebSocketConfig` override
/// yet (tracking: proto-blue#5). We backstop in the decoder so a
/// hostile or misbehaving relay can't expand a 64MB frame into
/// several hundred MB of in-memory CBOR + LexValue + JSON trees.
pub const MAX_FRAME_BYTES: usize = 5 * 1024 * 1024;

/// Phase 8.5 review finding 3.1: CBOR nesting depth cap. ATProto
/// records in the wild rarely exceed depth 8–12; 64 is generous. The
/// preflight scanner ([`preflight_scan`]) walks the byte stream and
/// rejects frames deeper than this before any recursive decoder is
/// called.
pub const MAX_PREFLIGHT_DEPTH: u32 = 64;

/// Defense-in-depth twin of `MAX_PREFLIGHT_DEPTH`: applied inside
/// [`lex_to_json`] so a regression in the preflight scanner — or a
/// deeply-nested LexValue produced some other way — can't recurse
/// without bound. Matched value, different enforcement layer.
pub const MAX_JSON_DEPTH: u32 = 64;

/// Decode one binary firehose frame.
pub fn decode_frame(bytes: &[u8], relay: &str) -> Result<DecodedFrame, DecodeError> {
    decode_frame_with_proof(bytes, relay, false).map(|(frame, _)| frame)
}

/// [`decode_frame`], and with `attach` also the verification material
/// of a `#commit` or `#sync` frame: the blocks the frame carried (each
/// already checked against its CID by the CAR reader) and the CID of
/// its commit block. A `#commit` that carries `prevData` also brings
/// what the inversion check reads: see [`Proof::inversion`]. `None` for
/// every other frame, and always `None` without `attach`.
pub fn decode_frame_with_proof(
    bytes: &[u8],
    relay: &str,
    attach: bool,
) -> Result<(DecodedFrame, Option<Proof>), DecodeError> {
    // Phase 8.5 review finding 3.2: cheap byte-length gate before
    // anything allocates.
    if bytes.len() > MAX_FRAME_BYTES {
        return Err(DecodeError::FrameTooLarge {
            size: bytes.len(),
            max: MAX_FRAME_BYTES,
        });
    }
    // Phase 8.5 review finding 3.1: depth preflight. Walks CBOR
    // length prefixes iteratively without building a tree; rejects
    // deeply-nested frames before any recursive decoder touches
    // them.
    //
    // Phase 10.5 review finding 3.4: the preflight assumes exactly
    // two top-level CBOR values (header + body). `decode_all`
    // downstream runs until bytes are exhausted, so a hostile frame
    // with three or more top-level items would get all extras
    // decoded by the recursive path WITHOUT depth protection —
    // stack overflow territory. We check the returned cursor
    // position: any leftover bytes after the preflight's two-value
    // walk is a rejection.
    let preflight_consumed = preflight_scan(bytes, MAX_PREFLIGHT_DEPTH)?;
    if preflight_consumed < bytes.len() {
        return Err(DecodeError::ExtraTopLevelValues {
            got_bytes_after: bytes.len() - preflight_consumed,
        });
    }

    let values = decode_all(bytes)?;
    if values.len() < 2 {
        return Err(DecodeError::TruncatedFrame { got: values.len() });
    }
    let header = expect_map(&values[0], "header")?;
    let op = map_int(header, "op")?;

    if op == -1 {
        // Error frame: body is `{error: string, message?: string}`.
        let body = expect_map(&values[1], "error body")?;
        let name = map_str(body, "error")?.to_string();
        let message = map_opt_str(body, "message")?.map(str::to_string);
        let frame = if name == "OutdatedCursor" {
            DecodedFrame::OutdatedCursor { message }
        } else {
            DecodedFrame::Info { name, message }
        };
        return Ok((frame, None));
    }

    let t = map_str(header, "t")?;
    let body = expect_map(&values[1], "body")?;

    let frame = match t {
        "#commit" => return decode_commit_with_proof(body, relay, attach),
        "#identity" => decode_identity(body, relay),
        "#account" => decode_account(body, relay),
        "#handle" => decode_handle(body, relay),
        "#tombstone" => decode_tombstone(body, relay),
        // `#sync` is the post-2025 firehose event that announces a
        // repo's current head without operations (used for fast
        // catch-up). The decoder task decides whether it is published
        // or skipped; either way `seq` moves the cursor past it.
        "#sync" => return decode_sync(body, relay, attach),
        "#info" => {
            // `#info` envelope (different from `op=-1` errors). DESIGN.md
            // §3 calls these out specifically for OutdatedCursor handling.
            let name = map_str(body, "name")?.to_string();
            let message = map_opt_str(body, "message")?.map(str::to_string);
            Ok(if name == "OutdatedCursor" {
                DecodedFrame::OutdatedCursor { message }
            } else {
                DecodedFrame::Info { name, message }
            })
        }
        other => Err(DecodeError::UnknownFrameType(other.to_string())),
    }?;
    Ok((frame, None))
}

// ─── per-frame decoders ────────────────────────────────────────────

fn decode_commit(
    body: &BTreeMap<String, LexValue>,
    relay: &str,
) -> Result<DecodedFrame, DecodeError> {
    decode_commit_with_proof(body, relay, false).map(|(frame, _)| frame)
}

fn decode_commit_with_proof(
    body: &BTreeMap<String, LexValue>,
    relay: &str,
    attach: bool,
) -> Result<(DecodedFrame, Option<Proof>), DecodeError> {
    let seq = map_seq(body)?;
    let repo = map_str(body, "repo")?.to_string();
    let commit_ref = map_cid(body, "commit")?;
    let commit_cid = commit_ref.to_string();
    let rev = map_str(body, "rev")?.to_string();
    // `since` is informational for consumers: a missing or non-string
    // value becomes null rather than failing the whole commit.
    let since = match body.get("since") {
        Some(LexValue::String(s)) => Some(s.clone()),
        _ => None,
    };
    let time = map_str(body, "time")?.to_string();
    let blocks_bytes = map_bytes(body, "blocks")?;
    let ops_arr = map_array(body, "ops")?;
    // `prevData` is read only for a verifier, and like `since` it never
    // fails the commit: anything but a CID is "not there".
    let prev_data = match body.get("prevData") {
        Some(LexValue::Cid(cid)) if attach => Some(cid.clone()),
        _ => None,
    };
    // Every op of the frame, for the inversion check. The router filters
    // the event's own `ops` later; these stay whole.
    let mut frame_ops: Result<Vec<RepoOp>, String> = Ok(Vec::new());

    let (_roots, block_map) =
        read_car(blocks_bytes).map_err(|e| DecodeError::Car(e.to_string()))?;

    let mut ops = Vec::with_capacity(ops_arr.len());
    for op_val in ops_arr {
        let op_map = expect_map(op_val, "ops[i]")?;
        let action = map_str(op_map, "action")?.to_string();
        let path = map_str(op_map, "path")?.to_string();

        let cid_ref: Option<&Cid> = match op_map.get("cid") {
            None | Some(LexValue::Null) => None,
            Some(LexValue::Cid(c)) => Some(c),
            Some(other) => {
                return Err(DecodeError::TypeMismatch {
                    field: "ops.cid",
                    expected: "cid|null",
                    got: lex_kind(other),
                });
            }
        };
        let cid_str = cid_ref.map(Cid::to_string);
        if prev_data.is_some() {
            frame_ops = frame_ops.and_then(|mut list| {
                list.push(frame_op(&action, &path, cid_ref, op_map)?);
                Ok(list)
            });
        }

        let record = if action == "delete" {
            None
        } else if let Some(cid) = cid_ref {
            let bytes = block_map
                .get(cid)
                .ok_or_else(|| DecodeError::MissingCarBlock {
                    cid: cid.to_string(),
                })?;
            let lex = decode(bytes).map_err(|e| DecodeError::RecordDecode {
                path: path.clone(),
                source: Box::new(DecodeError::Cbor(e)),
            })?;
            Some(lex_to_json(&lex).map_err(|e| DecodeError::RecordDecode {
                path: path.clone(),
                source: Box::new(e),
            })?)
        } else {
            // create/update without a CID is malformed per spec but we
            // shouldn't panic — emit a null record and let downstream
            // decide.
            None
        };

        ops.push(Operation {
            action,
            path,
            cid: cid_str,
            record,
        });
    }

    // The blocks were only needed to decode the records, unless a
    // verifier is going to check the commit against them.
    let proof = attach.then(|| Proof {
        commit: Some(commit_ref.clone()),
        blocks: block_map,
        inversion: prev_data.map(|prev_data| {
            frame_ops.map(|ops| {
                Box::new(FrameCommit {
                    seq: i64::try_from(seq).unwrap_or(i64::MAX),
                    // Deprecated flags, which the check ignores.
                    rebase: false,
                    too_big: false,
                    repo: repo.clone(),
                    commit: commit_ref.clone(),
                    rev: rev.clone(),
                    since: since.clone(),
                    blocks: blocks_bytes.to_vec(),
                    ops,
                    blobs: Vec::new(),
                    prev_data: Some(prev_data),
                    time: time.clone(),
                })
            })
        }),
    });
    Ok((
        DecodedFrame::Event {
            event: Event::Commit(CommitEvent {
                repo,
                commit: commit_cid,
                rev,
                since,
                ops,
                time,
                relay: relay.into(),
            }),
            seq,
        },
        proof,
    ))
}

/// One op of a `#commit` frame as the inversion check takes it: the
/// action, the path, the record's CID and `prev`, the CID the path held
/// before. Like `prevData`, a `prev` that is not a CID is "not there".
/// An action that is none of the three cannot be inverted, and is
/// reported as text for the verifier to fail the event with.
fn frame_op(
    action: &str,
    path: &str,
    cid: Option<&Cid>,
    op: &BTreeMap<String, LexValue>,
) -> Result<RepoOp, String> {
    let action = match action {
        "create" => RepoOpAction::Create,
        "update" => RepoOpAction::Update,
        "delete" => RepoOpAction::Delete,
        other => return Err(format!("unknown action {other:?} on {path}")),
    };
    let prev = match op.get("prev") {
        Some(LexValue::Cid(prev)) => Some(prev.clone()),
        _ => None,
    };
    Ok(RepoOp {
        action,
        path: path.to_string(),
        cid: cid.cloned(),
        prev,
    })
}

fn decode_identity(
    body: &BTreeMap<String, LexValue>,
    relay: &str,
) -> Result<DecodedFrame, DecodeError> {
    Ok(DecodedFrame::Event {
        event: Event::Identity(IdentityEvent {
            did: map_str(body, "did")?.to_string(),
            handle: map_opt_str(body, "handle")?.map(str::to_string),
            relay: relay.into(),
        }),
        seq: map_seq(body)?,
    })
}

fn decode_account(
    body: &BTreeMap<String, LexValue>,
    relay: &str,
) -> Result<DecodedFrame, DecodeError> {
    Ok(DecodedFrame::Event {
        event: Event::Account(AccountEvent {
            did: map_str(body, "did")?.to_string(),
            active: map_bool(body, "active")?,
            status: map_opt_str(body, "status")?.map(str::to_string),
            relay: relay.into(),
        }),
        seq: map_seq(body)?,
    })
}

fn decode_handle(
    body: &BTreeMap<String, LexValue>,
    relay: &str,
) -> Result<DecodedFrame, DecodeError> {
    Ok(DecodedFrame::Event {
        event: Event::Handle(HandleEvent {
            did: map_str(body, "did")?.to_string(),
            handle: map_str(body, "handle")?.to_string(),
            relay: relay.into(),
        }),
        seq: map_seq(body)?,
    })
}

fn decode_tombstone(
    body: &BTreeMap<String, LexValue>,
    relay: &str,
) -> Result<DecodedFrame, DecodeError> {
    Ok(DecodedFrame::Event {
        event: Event::Tombstone(TombstoneEvent {
            did: map_str(body, "did")?.to_string(),
            relay: relay.into(),
        }),
        seq: map_seq(body)?,
    })
}

/// Hand-encoded DAG-CBOR `#sync` frame for tests (the captured fixture
/// corpus has none). Keys are in canonical order; `blocks` is omitted
/// since the decoder doesn't read it. `rev = None` leaves `rev` out.
#[cfg(test)]
pub(crate) fn sync_frame_for_tests(did: &str, rev: Option<&str>, seq: u64) -> Vec<u8> {
    fn text(out: &mut Vec<u8>, s: &str) {
        let n = s.len();
        assert!(n < 256, "test helper handles short strings only");
        if n < 24 {
            out.push(0x60 + n as u8);
        } else {
            out.push(0x78);
            out.push(n as u8);
        }
        out.extend_from_slice(s.as_bytes());
    }
    let mut out = Vec::new();
    // Header {"t": "#sync", "op": 1}
    out.push(0xA2);
    text(&mut out, "t");
    text(&mut out, "#sync");
    text(&mut out, "op");
    out.push(0x01);
    // Body {"did", "rev"?, "seq", "time"}
    out.push(if rev.is_some() { 0xA4 } else { 0xA3 });
    text(&mut out, "did");
    text(&mut out, did);
    if let Some(rev) = rev {
        text(&mut out, "rev");
        text(&mut out, rev);
    }
    text(&mut out, "seq");
    // DAG-CBOR requires the shortest integer encoding.
    match seq {
        0..=23 => out.push(seq as u8),
        24..=0xFF => out.extend_from_slice(&[0x18, seq as u8]),
        0x100..=0xFFFF => {
            out.push(0x19);
            out.extend_from_slice(&(seq as u16).to_be_bytes());
        }
        0x1_0000..=0xFFFF_FFFF => {
            out.push(0x1A);
            out.extend_from_slice(&(seq as u32).to_be_bytes());
        }
        _ => {
            out.push(0x1B);
            out.extend_from_slice(&seq.to_be_bytes());
        }
    }
    text(&mut out, "time");
    text(&mut out, "2026-11-03T00:00:00.000Z");
    out
}

fn decode_sync(
    body: &BTreeMap<String, LexValue>,
    relay: &str,
    attach: bool,
) -> Result<(DecodedFrame, Option<Proof>), DecodeError> {
    let frame = DecodedFrame::Sync {
        event: SyncEvent {
            did: map_str(body, "did")?.to_string(),
            rev: map_str(body, "rev")?.to_string(),
            time: map_opt_str(body, "time")?.map(str::to_string),
            relay: relay.into(),
        },
        seq: map_seq(body)?,
    };
    // A `#sync` carries its commit as a CAR in `blocks`, the commit
    // being the CAR's root. Without a verifier the field is not read at
    // all. With one, a sync whose `blocks` is missing or unreadable
    // still decodes, with nothing to verify it against, and the
    // verifier treats that as a failed verification.
    let proof = attach.then(|| {
        let parsed = match body.get("blocks") {
            Some(LexValue::Bytes(bytes)) => read_car(bytes).ok(),
            _ => None,
        };
        match parsed {
            Some((roots, blocks)) => Proof {
                commit: roots.into_iter().next(),
                blocks,
                inversion: None,
            },
            None => Proof::default(),
        }
    });
    Ok((frame, proof))
}

/// Extract the firehose `seq` field as `u64`. The wire type is CBOR
/// signed integer; the protocol guarantees it's non-negative and
/// monotonically increasing per relay, so we reject negatives rather
/// than silently wrapping.
fn map_seq(body: &BTreeMap<String, LexValue>) -> Result<u64, DecodeError> {
    let s = map_int(body, "seq")?;
    if s < 0 {
        return Err(DecodeError::TypeMismatch {
            field: "seq",
            expected: "non-negative integer",
            got: "negative integer",
        });
    }
    Ok(s as u64)
}

// ─── LexValue → serde_json::Value ──────────────────────────────────

/// Recursively convert a decoded record body to JSON. Unknown `$type`
/// values pass through as-is — we never reject — so deployments that
/// index custom lexicons keep their data (DESIGN.md §3 "Unknown
/// `$type` values").
///
/// Depth-bounded per Phase 8.5 review finding 3.1 — the preflight
/// scan is the primary defense, this is backup.
pub(crate) fn lex_to_json(v: &LexValue) -> Result<serde_json::Value, DecodeError> {
    lex_to_json_bounded(v, 0)
}

fn lex_to_json_bounded(v: &LexValue, depth: u32) -> Result<serde_json::Value, DecodeError> {
    if depth > MAX_JSON_DEPTH {
        return Err(DecodeError::RecordTooDeep { depth });
    }
    use serde_json::Value as J;
    Ok(match v {
        LexValue::Null => J::Null,
        LexValue::Bool(b) => J::Bool(*b),
        LexValue::Integer(i) => J::Number((*i).into()),
        LexValue::String(s) => J::String(s.clone()),
        LexValue::Bytes(b) => J::String(bytes_hex(b)),
        LexValue::Cid(c) => J::String(c.to_string()),
        LexValue::Array(arr) => J::Array(
            arr.iter()
                .map(|x| lex_to_json_bounded(x, depth + 1))
                .collect::<Result<Vec<_>, _>>()?,
        ),
        LexValue::Map(m) => {
            let mut obj = serde_json::Map::with_capacity(m.len());
            for (k, v) in m {
                obj.insert(k.clone(), lex_to_json_bounded(v, depth + 1)?);
            }
            J::Object(obj)
        }
    })
}

/// Walk DAG-CBOR bytes iteratively, tracking the maximum nesting
/// depth reached. Returns `Err` if any container opens at a depth
/// exceeding `max_depth`. Does not allocate a tree — uses an
/// explicit `Vec<u64>` of remaining-items-per-level (bounded at
/// `max_depth + 2`).
///
/// DAG-CBOR is definite-length only (no indefinite-length containers)
/// so every map/array declares its child count in the length prefix.
/// That makes a non-recursive walk straightforward: push the child
/// count on entry, decrement on each completed child, pop when zero.
///
/// # What it doesn't catch
///
/// - Malformed CBOR that ciborium would later reject. We pass-through;
///   the primary decoder still runs and surfaces those errors.
/// - Byte-length truncation at the end of the frame. Same reasoning:
///   decode_all sees it, we don't try to double-validate.
pub(crate) fn preflight_scan(bytes: &[u8], max_depth: u32) -> Result<usize, DecodeError> {
    // The top-level of a firehose frame is two items (header + body).
    preflight_scan_items(bytes, 2, max_depth)
}

/// [`preflight_scan`] for one CAR block (a commit, an MST node, a
/// record): a single top-level DAG-CBOR value. Run it before handing a
/// block from an untrusted CAR to a recursive decoder.
pub(crate) fn preflight_scan_block(bytes: &[u8], max_depth: u32) -> Result<usize, DecodeError> {
    preflight_scan_items(bytes, 1, max_depth)
}

fn preflight_scan_items(
    bytes: &[u8],
    top_level_items: u64,
    max_depth: u32,
) -> Result<usize, DecodeError> {
    // Stack: remaining items at each nesting level, outermost first.
    let mut stack: Vec<u64> = Vec::with_capacity(16);
    stack.push(top_level_items);

    let mut pos = 0usize;

    while let Some(&top) = stack.last() {
        // If the innermost container is complete, pop upward until we
        // find one that still has pending items (or empty the stack).
        if top == 0 {
            stack.pop();
            if let Some(parent) = stack.last_mut() {
                *parent = parent.saturating_sub(1);
            }
            continue;
        }

        if pos >= bytes.len() {
            // Ran out of bytes mid-structure. Let `decode_all` in the
            // main path report truncation with its own error; the
            // preflight's job is depth enforcement, not completeness.
            return Ok(pos);
        }

        // Reject depth beyond the cap *before* opening a new container.
        // The stack length includes the top-level slot (= 1) plus one
        // entry per container. So `stack.len() - 1` is the current
        // container depth.
        let depth_now = (stack.len() - 1) as u32;
        if depth_now > max_depth {
            return Err(DecodeError::FrameTooDeep {
                depth: depth_now,
                max: max_depth,
            });
        }

        let initial = bytes[pos];
        pos += 1;
        let major = initial >> 5;
        let info = initial & 0x1F;

        let arg: u64 = match info {
            0..=23 => info as u64,
            24 => {
                if pos >= bytes.len() {
                    return Ok(pos);
                }
                let v = bytes[pos] as u64;
                pos += 1;
                v
            }
            25 => {
                if pos + 2 > bytes.len() {
                    return Ok(pos);
                }
                let v = u16::from_be_bytes([bytes[pos], bytes[pos + 1]]) as u64;
                pos += 2;
                v
            }
            26 => {
                if pos + 4 > bytes.len() {
                    return Ok(pos);
                }
                let v = u32::from_be_bytes([
                    bytes[pos],
                    bytes[pos + 1],
                    bytes[pos + 2],
                    bytes[pos + 3],
                ]) as u64;
                pos += 4;
                v
            }
            27 => {
                if pos + 8 > bytes.len() {
                    return Ok(pos);
                }
                let mut buf = [0u8; 8];
                buf.copy_from_slice(&bytes[pos..pos + 8]);
                let v = u64::from_be_bytes(buf);
                pos += 8;
                v
            }
            28..=30 => {
                return Err(DecodeError::MalformedCbor("reserved additional-info bits"));
            }
            31 => {
                // Indefinite-length container: not allowed in DAG-CBOR.
                return Err(DecodeError::MalformedCbor(
                    "indefinite-length item (DAG-CBOR is definite-only)",
                ));
            }
            _ => unreachable!("info is 5 bits"),
        };

        match major {
            0 | 1 | 7 => {
                // Integer / simple / float — fully-consumed scalar.
                *stack.last_mut().unwrap() = stack.last().unwrap().saturating_sub(1);
            }
            2 | 3 => {
                // Bytes / text string — skip `arg` content bytes.
                pos = pos.saturating_add(arg as usize);
                *stack.last_mut().unwrap() = stack.last().unwrap().saturating_sub(1);
            }
            4 => {
                // Array of `arg` items.
                if arg == 0 {
                    *stack.last_mut().unwrap() = stack.last().unwrap().saturating_sub(1);
                } else {
                    stack.push(arg);
                }
            }
            5 => {
                // Map of `arg` pairs = 2 * arg items.
                if arg == 0 {
                    *stack.last_mut().unwrap() = stack.last().unwrap().saturating_sub(1);
                } else {
                    stack.push(arg.saturating_mul(2));
                }
            }
            6 => {
                // Tag: the next item is the tagged value and counts as
                // the same item in the parent, so don't decrement here.
                // (Tag + tagged-value together = one item.)
            }
            _ => unreachable!("major is 3 bits"),
        }
    }

    Ok(pos)
}

fn bytes_hex(b: &[u8]) -> String {
    use std::fmt::Write;
    let mut s = String::with_capacity(b.len() * 2);
    for byte in b {
        let _ = write!(s, "{byte:02x}");
    }
    s
}

// ─── small typed-getters over LexValue maps ────────────────────────

fn expect_map<'a>(
    v: &'a LexValue,
    ctx: &'static str,
) -> Result<&'a BTreeMap<String, LexValue>, DecodeError> {
    match v {
        LexValue::Map(m) => Ok(m),
        other => Err(DecodeError::ExpectedMap {
            context: ctx,
            got: lex_kind(other),
        }),
    }
}

fn map_str<'a>(
    m: &'a BTreeMap<String, LexValue>,
    key: &'static str,
) -> Result<&'a str, DecodeError> {
    match m.get(key) {
        Some(LexValue::String(s)) => Ok(s),
        Some(other) => Err(DecodeError::TypeMismatch {
            field: key,
            expected: "string",
            got: lex_kind(other),
        }),
        None => Err(DecodeError::MissingField(key)),
    }
}

fn map_opt_str<'a>(
    m: &'a BTreeMap<String, LexValue>,
    key: &'static str,
) -> Result<Option<&'a str>, DecodeError> {
    match m.get(key) {
        None | Some(LexValue::Null) => Ok(None),
        Some(LexValue::String(s)) => Ok(Some(s)),
        Some(other) => Err(DecodeError::TypeMismatch {
            field: key,
            expected: "string|null",
            got: lex_kind(other),
        }),
    }
}

fn map_int(m: &BTreeMap<String, LexValue>, key: &'static str) -> Result<i64, DecodeError> {
    match m.get(key) {
        Some(LexValue::Integer(i)) => Ok(*i),
        Some(other) => Err(DecodeError::TypeMismatch {
            field: key,
            expected: "integer",
            got: lex_kind(other),
        }),
        None => Err(DecodeError::MissingField(key)),
    }
}

fn map_bool(m: &BTreeMap<String, LexValue>, key: &'static str) -> Result<bool, DecodeError> {
    match m.get(key) {
        Some(LexValue::Bool(b)) => Ok(*b),
        Some(other) => Err(DecodeError::TypeMismatch {
            field: key,
            expected: "bool",
            got: lex_kind(other),
        }),
        None => Err(DecodeError::MissingField(key)),
    }
}

fn map_bytes<'a>(
    m: &'a BTreeMap<String, LexValue>,
    key: &'static str,
) -> Result<&'a [u8], DecodeError> {
    match m.get(key) {
        Some(LexValue::Bytes(b)) => Ok(b),
        Some(other) => Err(DecodeError::TypeMismatch {
            field: key,
            expected: "bytes",
            got: lex_kind(other),
        }),
        None => Err(DecodeError::MissingField(key)),
    }
}

fn map_cid<'a>(
    m: &'a BTreeMap<String, LexValue>,
    key: &'static str,
) -> Result<&'a Cid, DecodeError> {
    match m.get(key) {
        Some(LexValue::Cid(c)) => Ok(c),
        Some(other) => Err(DecodeError::TypeMismatch {
            field: key,
            expected: "cid",
            got: lex_kind(other),
        }),
        None => Err(DecodeError::MissingField(key)),
    }
}

fn map_array<'a>(
    m: &'a BTreeMap<String, LexValue>,
    key: &'static str,
) -> Result<&'a [LexValue], DecodeError> {
    match m.get(key) {
        Some(LexValue::Array(a)) => Ok(a),
        Some(other) => Err(DecodeError::TypeMismatch {
            field: key,
            expected: "array",
            got: lex_kind(other),
        }),
        None => Err(DecodeError::MissingField(key)),
    }
}

fn lex_kind(v: &LexValue) -> &'static str {
    match v {
        LexValue::Null => "null",
        LexValue::Bool(_) => "bool",
        LexValue::Integer(_) => "integer",
        LexValue::String(_) => "string",
        LexValue::Bytes(_) => "bytes",
        LexValue::Cid(_) => "cid",
        LexValue::Array(_) => "array",
        LexValue::Map(_) => "map",
    }
}

// ─── Phase 5 pipeline task ─────────────────────────────────────────

/// Phase 8.5 review finding 3.4: K consecutive decode failures before
/// the circuit breaker trips and asks ws_reader to force a failover.
/// Chosen low enough that a single malformed relay is penalised
/// quickly; high enough that transient network glitches don't cause
/// oscillation.
pub const DECODER_CIRCUIT_THRESHOLD: u32 = 10;

/// Counters collected by the decoder task, emitted when the task exits.
#[derive(Debug, Default, Clone, Copy)]
pub struct DecoderStats {
    pub frames_in: u64,
    pub events_out: u64,
    pub decode_errors: u64,
    pub skipped_frames: u64,
    pub info_frames: u64,
    pub outdated_cursors: u64,
    /// Phase 8.5 review finding 3.5: decode panics caught by the
    /// task's `catch_unwind` wrapper. Stack overflows are SIGABRT
    /// and not counted here (not catchable); everything else that
    /// went wrong in the three-crate decoder chain is.
    pub decoder_panics: u64,
    /// Phase 8.5 review finding 3.4: times the consecutive-error
    /// threshold was reached and we asked for a forced failover.
    pub circuit_opens: u64,
}

/// Handle to a spawned decoder task.
pub struct DecoderHandle {
    pub(crate) task: JoinHandle<DecoderStats>,
}

impl DecoderHandle {
    /// Await the task and return its cumulative stats. The task exits
    /// when the upstream [`WsReader`] has been shut down (its frames
    /// channel closes), at which point the decoder has already
    /// forwarded everything it decoded.
    pub async fn join(self) -> DecoderStats {
        self.task.await.unwrap_or_default()
    }
}

/// Spawn the decoder task. Pulls `(bytes, relay)` frames from the
/// `WsReader`, runs [`decode_frame`] (wrapped in `catch_unwind` per
/// finding 3.5), and forwards republishable events — and skip
/// advances for `#sync` frames — to the publisher as
/// [`PublishOp`]s. The publisher is the sole writer to the
/// in-memory cursor; the decoder no longer touches it directly
/// (Phase 8.5 review finding 1.1).
///
/// Decode errors and caught panics are logged at WARN/ERROR with a
/// short hex prefix of the offending frame. After
/// `DECODER_CIRCUIT_THRESHOLD` consecutive failures the decoder
/// signals `ws_reader` to force a failover (finding 3.4); the
/// counter resets on the next successful decode.
#[allow(clippy::too_many_arguments)]
pub fn spawn(
    mut reader: WsReader,
    event_tx: mpsc::Sender<PublishOp>,
    metrics: Arc<Metrics>,
    control: WsReaderControl,
    policies: DecoderPolicies,
    shutdown_tx: watch::Sender<bool>,
    policy_exit_tx: mpsc::UnboundedSender<PolicyExit>,
) -> DecoderHandle {
    let task = crate::spawn_instrumented("decoder", async move {
        let mut stats = DecoderStats::default();
        let mut consecutive_errors: u32 = 0;

        while let Some(item) = reader.recv().await {
            let (bytes, relay) = match item {
                Frame::Data { bytes, relay } => (bytes, relay),
                Frame::DialedWithoutCursor { relay } => {
                    // Only sent when publish_resume is on. In-band, so
                    // the publisher sees it after the previous
                    // connection's events and before this one's.
                    if policies.publish_resume
                        && event_tx
                            .send(PublishOp::Resume {
                                relay,
                                reason: ResumeReason::NoSavedCursor,
                            })
                            .await
                            .is_err()
                    {
                        debug!("decoder: downstream channel closed");
                        break;
                    }
                    continue;
                }
            };
            stats.frames_in += 1;

            // Phase 8.5 review finding 3.5: `catch_unwind` stops
            // panics from killing the decoder task. Rust stack
            // overflows are SIGABRT (not unwinding), so this covers
            // arithmetic panics, slice OOB, and unwraps in deps —
            // not the stack-overflow attack (which is blocked by
            // the preflight-depth scan in `decode_frame` itself).
            let decode_result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                decode_frame_with_proof(&bytes, &relay, policies.attach_proofs)
            }));

            let (frame, proof) = match decode_result {
                Ok(Ok(decoded)) => {
                    consecutive_errors = 0;
                    decoded
                }
                Ok(Err(e)) => {
                    stats.decode_errors += 1;
                    metrics.decode_errors_total.fetch_add(1, Ordering::Relaxed);
                    if matches!(e, DecodeError::UnknownFrameType(_)) {
                        metrics
                            .unknown_frame_types_total
                            .fetch_add(1, Ordering::Relaxed);
                    }
                    let hex_prefix = hex_prefix(&bytes, 32);
                    warn!(
                        relay = %relay,
                        error = %e,
                        frame_hex_prefix = %hex_prefix,
                        "CBOR/CAR decode failed; dropping frame"
                    );
                    consecutive_errors = consecutive_errors.saturating_add(1);
                    maybe_trip_circuit(
                        &mut consecutive_errors,
                        &mut stats,
                        &metrics,
                        &control,
                        &relay,
                    );
                    continue;
                }
                Err(payload) => {
                    stats.decoder_panics += 1;
                    metrics.decoder_panics_total.fetch_add(1, Ordering::Relaxed);
                    // Panic payloads are `Box<dyn Any + Send>` — try
                    // to extract a string message, fall back to a
                    // generic note. Either way we don't re-raise.
                    let msg = panic_payload_str(&payload);
                    let hex_prefix = hex_prefix(&bytes, 32);
                    error!(
                        relay = %relay,
                        panic_message = %msg,
                        frame_hex_prefix = %hex_prefix,
                        "decoder panicked on frame (isolated); dropping and continuing"
                    );
                    consecutive_errors = consecutive_errors.saturating_add(1);
                    maybe_trip_circuit(
                        &mut consecutive_errors,
                        &mut stats,
                        &metrics,
                        &control,
                        &relay,
                    );
                    continue;
                }
            };

            match frame {
                DecodedFrame::Event { event, seq } => {
                    if event_tx.send(outgoing(event, seq, proof)).await.is_err() {
                        debug!("decoder: downstream channel closed");
                        break;
                    }
                    stats.events_out += 1;
                }
                DecodedFrame::Sync { event, seq } if policies.sync_is_forwarded() => {
                    if event_tx
                        .send(outgoing(Event::Sync(event), seq, proof))
                        .await
                        .is_err()
                    {
                        debug!("decoder: downstream channel closed");
                        break;
                    }
                    stats.events_out += 1;
                }
                DecodedFrame::Sync { seq, .. } => {
                    let kind = "#sync";
                    stats.skipped_frames += 1;
                    metrics.skipped_frames_total.fetch_add(1, Ordering::Relaxed);
                    // Phase 8.5 review finding 1.1: send an in-band
                    // skip-advance through the pipeline instead of
                    // advancing the shared cursor directly. The
                    // publisher processes this in channel order, so
                    // commits queued before a `#sync` are guaranteed
                    // to XADD (or be oversize-skipped) before the
                    // cursor moves past the `#sync` seq.
                    if event_tx
                        .send(PublishOp::Skip {
                            relay: relay.clone(),
                            seq,
                        })
                        .await
                        .is_err()
                    {
                        debug!("decoder: downstream channel closed");
                        break;
                    }
                    debug!(kind, seq, relay = %relay, "skipped frame; forwarded as PublishOp::Skip");
                }
                DecodedFrame::OutdatedCursor { message } => {
                    stats.outdated_cursors += 1;
                    // Phase 10.5 finding 5.1: consult
                    // `cursor.on_stale_cursor`. LiveTip (the default)
                    // logs and continues: the relay keeps streaming on
                    // this connection from its oldest retained event
                    // (every dial carries the cursor since 2026-10-22,
                    // so there is no cursor-less reconnect involved).
                    // Exit ships the reason to the coordinator via
                    // `policy_exit_tx` and flips the global shutdown
                    // so the cascade drains cleanly.
                    match policies.outdated_cursor_action(&relay, message.as_deref()) {
                        PolicyAction::Continue => {
                            warn!(
                                target: "horizon_firehose::metrics",
                                event_type = "outdated_cursor",
                                relay = %relay,
                                message = ?message,
                                policy = "live_tip",
                                "relay rejected cursor as stale; continuing from its oldest retained event",
                            );
                            // The publisher emits the `resume` entry
                            // ahead of the first event that actually
                            // publishes, once it knows the seq.
                            if policies.publish_resume
                                && event_tx
                                    .send(PublishOp::Resume {
                                        relay: relay.clone(),
                                        reason: ResumeReason::OutdatedCursor,
                                    })
                                    .await
                                    .is_err()
                            {
                                debug!("decoder: downstream channel closed");
                                break;
                            }
                        }
                        PolicyAction::Exit(exit) => {
                            warn!(
                                target: "horizon_firehose::metrics",
                                event_type = "policy_exit",
                                relay = %relay,
                                message = ?message,
                                policy = "on_stale_cursor=exit",
                                reason = %exit.reason,
                                "operator-configured policy_exit on OutdatedCursor; initiating shutdown",
                            );
                            let _ = policy_exit_tx.send(exit);
                            let _ = shutdown_tx.send(true);
                            break;
                        }
                    }
                }
                DecodedFrame::Info { name, message } => {
                    stats.info_frames += 1;
                    // Phase 10.5 finding 5.1: same split as above but
                    // for non-OutdatedCursor protocol-level info /
                    // error frames under `on_protocol_error`.
                    match policies.protocol_error_action(&relay, &name, message.as_deref()) {
                        PolicyAction::Continue => {
                            info!(
                                target: "horizon_firehose::metrics",
                                event_type = "protocol_info",
                                relay = %relay,
                                info_name = %name,
                                message = ?message,
                                policy = "reconnect_from_live_tip",
                                "relay info frame (policy: continue)"
                            );
                        }
                        PolicyAction::Exit(exit) => {
                            warn!(
                                target: "horizon_firehose::metrics",
                                event_type = "policy_exit",
                                relay = %relay,
                                info_name = %name,
                                message = ?message,
                                policy = "on_protocol_error=exit",
                                reason = %exit.reason,
                                "operator-configured policy_exit on protocol info frame; initiating shutdown",
                            );
                            let _ = policy_exit_tx.send(exit);
                            let _ = shutdown_tx.send(true);
                            break;
                        }
                    }
                }
            }
        }

        debug!(?stats, "decoder task exiting");
        stats
    });

    DecoderHandle { task }
}

/// What the decoder sends for a decoded event: with verification
/// material it goes to the verifier as [`PublishOp::Verify`], without
/// it as a plain [`PublishOp::Publish`].
fn outgoing(event: Event, seq: u64, proof: Option<Proof>) -> PublishOp {
    match proof {
        Some(proof) => PublishOp::Verify(event, seq, Box::new(proof)),
        None => PublishOp::Publish(event, seq),
    }
}

fn hex_prefix(b: &[u8], n: usize) -> String {
    let take = b.len().min(n);
    let mut s = String::with_capacity(take * 2);
    use std::fmt::Write;
    for byte in &b[..take] {
        let _ = write!(s, "{byte:02x}");
    }
    s
}

/// Best-effort string extraction from a `catch_unwind` panic payload.
/// Rust panics commonly carry either `&'static str` or `String`; for
/// anything else we emit a generic marker.
fn panic_payload_str(payload: &Box<dyn std::any::Any + Send>) -> String {
    if let Some(s) = payload.downcast_ref::<&'static str>() {
        (*s).to_string()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        "<panic payload not representable as str>".to_string()
    }
}

/// Phase 8.5 review finding 3.4: if we've seen
/// `DECODER_CIRCUIT_THRESHOLD` failures in a row, ask the supervisor
/// to drop the current connection and re-run relay selection.
/// Resets the counter so the next failure starts a new window —
/// otherwise a persistently broken relay would trigger the force on
/// every single frame after the first K.
fn maybe_trip_circuit(
    consecutive: &mut u32,
    stats: &mut DecoderStats,
    metrics: &Metrics,
    control: &WsReaderControl,
    relay: &str,
) {
    if *consecutive >= DECODER_CIRCUIT_THRESHOLD {
        stats.circuit_opens += 1;
        metrics
            .decoder_circuit_opens_total
            .fetch_add(1, Ordering::Relaxed);
        error!(
            target: "horizon_firehose::metrics",
            event_type = "decoder_circuit_open",
            relay = %relay,
            consecutive_errors = *consecutive,
            threshold = DECODER_CIRCUIT_THRESHOLD,
            "decoder consecutive-error threshold reached; requesting relay failover"
        );
        control.trigger_force_reconnect();
        *consecutive = 0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::fs;
    use std::path::Path;

    /// Pure-data unit test: hex encoder spits lowercase, no `0x`.
    #[test]
    fn bytes_hex_matches_design_spec() {
        assert_eq!(bytes_hex(&[]), "");
        assert_eq!(bytes_hex(&[0xab, 0xcd, 0xef, 0x00, 0xff]), "abcdef00ff");
    }

    /// Pure-data unit test: lex_to_json over a small handcrafted map.
    #[test]
    fn lex_to_json_handles_every_variant() {
        use std::collections::BTreeMap;
        let mut inner = BTreeMap::new();
        inner.insert("k".to_string(), LexValue::String("v".into()));
        let v = LexValue::Map({
            let mut m = BTreeMap::new();
            m.insert("null".into(), LexValue::Null);
            m.insert("bool".into(), LexValue::Bool(true));
            m.insert("int".into(), LexValue::Integer(-5));
            m.insert("str".into(), LexValue::String("hi".into()));
            m.insert("bytes".into(), LexValue::Bytes(vec![0xde, 0xad]));
            m.insert("arr".into(), LexValue::Array(vec![LexValue::Integer(1)]));
            m.insert("nested".into(), LexValue::Map(inner));
            m
        });
        let j = lex_to_json(&v).unwrap();
        assert!(j["null"].is_null());
        assert_eq!(j["bool"], serde_json::Value::Bool(true));
        assert_eq!(j["int"], serde_json::json!(-5));
        assert_eq!(j["str"], "hi");
        assert_eq!(j["bytes"], "dead");
        assert_eq!(j["arr"][0], 1);
        assert_eq!(j["nested"]["k"], "v");
    }

    // ─── Phase 8.5 adversarial fixtures for preflight scan ─────────
    // Hand-crafted CBOR bytes rather than committed .cbor files:
    // easier to read at the point of use, no fixture-directory churn.

    /// Build `depth` nested maps each with one key pointing to the
    /// next. Terminates with a null at the bottom. `{"a": {"a": {...}}}`.
    /// Encodes as: `a1 61 61 …` repeated `depth` times, then `f6`.
    fn nested_maps(depth: u32) -> Vec<u8> {
        let mut out = Vec::with_capacity(depth as usize * 3 + 1);
        for _ in 0..depth {
            out.push(0xA1); // map of 1 pair
            out.push(0x61); // text string, len 1
            out.push(b'a');
        }
        out.push(0xF6); // null (terminating value)
        out
    }

    /// Build a firehose-like frame: header `{op:1, t:"#identity"}`
    /// then body (the supplied payload). Two top-level items.
    fn frame_with_body(body: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        // Header: map of 2 pairs
        out.push(0xA2);
        out.extend_from_slice(&[0x62, b'o', b'p']); // key "op"
        out.push(0x01); // value 1
        out.extend_from_slice(&[0x61, b't']); // key "t"
        out.push(0x69); // text string, len 9
        out.extend_from_slice(b"#identity");
        out.extend_from_slice(body);
        out
    }

    #[test]
    fn sync_frame_decodes_to_sync_with_did_rev_time_and_seq() {
        let frame = sync_frame_for_tests("did:plc:abc", Some("3kaaa"), 42);
        match decode_frame(&frame, "ws://t").expect("decodes") {
            DecodedFrame::Sync { event, seq } => {
                assert_eq!(seq, 42);
                assert_eq!(event.did, "did:plc:abc");
                assert_eq!(event.rev, "3kaaa");
                assert_eq!(event.time.as_deref(), Some("2026-11-03T00:00:00.000Z"));
                assert_eq!(event.relay, "ws://t");
            }
            other => panic!("expected Sync, got {other:?}"),
        }
    }

    #[test]
    fn sync_frame_without_rev_is_a_decode_error() {
        let frame = sync_frame_for_tests("did:plc:abc", None, 42);
        assert!(decode_frame(&frame, "ws://t").is_err());
    }

    #[test]
    fn preflight_accepts_shallow_frame() {
        let body = nested_maps(10);
        let frame = frame_with_body(&body);
        assert!(preflight_scan(&frame, MAX_PREFLIGHT_DEPTH).is_ok());
    }

    #[test]
    fn preflight_rejects_deeply_nested_frame() {
        let body = nested_maps(128);
        let frame = frame_with_body(&body);
        let err = preflight_scan(&frame, MAX_PREFLIGHT_DEPTH).unwrap_err();
        match err {
            DecodeError::FrameTooDeep { depth, max } => {
                assert!(depth > max, "reported depth {depth} should exceed {max}");
                assert_eq!(max, MAX_PREFLIGHT_DEPTH);
            }
            other => panic!("expected FrameTooDeep, got {other:?}"),
        }
    }

    #[test]
    fn preflight_rejects_indefinite_length_container() {
        // DAG-CBOR disallows indefinite-length items; 0x9F is one.
        let body = vec![0x9F, 0x01, 0xFF];
        let frame = frame_with_body(&body);
        let err = preflight_scan(&frame, MAX_PREFLIGHT_DEPTH).unwrap_err();
        assert!(matches!(err, DecodeError::MalformedCbor(_)));
    }

    #[test]
    fn preflight_returns_consumed_byte_count_at_end_of_two_top_level_values() {
        // Phase 10.5 finding 3.4: preflight must report where the
        // second top-level value ended, so `decode_frame` can detect
        // any trailing bytes and reject them before `decode_all`
        // feeds them to the recursive decoders.
        let body = vec![0xA0]; // empty map
        let frame = frame_with_body(&body);
        let consumed = preflight_scan(&frame, MAX_PREFLIGHT_DEPTH).unwrap();
        assert_eq!(
            consumed,
            frame.len(),
            "preflight must consume all bytes of a well-formed header+body frame"
        );
    }

    #[test]
    fn decode_frame_rejects_three_top_level_values() {
        // Minimal hostile frame: valid header + valid body + stray
        // trailing CBOR integer. The preflight walks only the first
        // two (by construction: `stack.push(2)`), leaving the
        // trailing byte unconsumed — `decode_frame`'s new check fires.
        let body = vec![0xA0]; // empty map
        let mut frame = frame_with_body(&body);
        frame.push(0x00); // extra top-level CBOR integer (value 0)
        let err = decode_frame(&frame, "ws://t").unwrap_err();
        match err {
            DecodeError::ExtraTopLevelValues { got_bytes_after } => {
                assert_eq!(got_bytes_after, 1);
            }
            other => panic!("expected ExtraTopLevelValues, got {other:?}"),
        }
    }

    #[test]
    fn decode_frame_rejects_adversarial_three_top_level_fixture() {
        // Phase 10.5 finding 3.4: reads the committed adversarial
        // fixture (curated_00.bin + one trailing byte) and confirms
        // the decoder rejects it at the boundary-gap guard, not
        // later in the recursive decoders. This is the integration
        // proof for the inline `decode_frame_rejects_three_top_level_values`
        // unit test above.
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/golden/adversarial/frame_with_three_top_level_values.bin");
        let bytes = std::fs::read(&path)
            .unwrap_or_else(|e| panic!("missing adversarial fixture at {}: {e}", path.display()));
        let err = decode_frame(&bytes, "ws://t").unwrap_err();
        assert!(
            matches!(err, DecodeError::ExtraTopLevelValues { .. }),
            "expected ExtraTopLevelValues, got {err:?}"
        );
    }

    #[test]
    fn decode_frame_rejects_oversize_before_scan() {
        let bytes = vec![0u8; 6 * 1024 * 1024];
        let err = decode_frame(&bytes, "ws://t").unwrap_err();
        match err {
            DecodeError::FrameTooLarge { size, max } => {
                assert_eq!(size, 6 * 1024 * 1024);
                assert_eq!(max, MAX_FRAME_BYTES);
            }
            other => panic!("expected FrameTooLarge, got {other:?}"),
        }
    }

    #[test]
    fn decode_frame_rejects_deep_nesting_before_recursive_decoders() {
        // Phase 8.5 finding 3.1 attack: a 1000-deep frame would
        // stack-overflow the CBOR → LexValue → JSON recursion
        // absent the preflight, but is well below the 5 MB size
        // gate.
        let body = nested_maps(1000);
        let frame = frame_with_body(&body);
        let err = decode_frame(&frame, "ws://t").unwrap_err();
        assert!(
            matches!(err, DecodeError::FrameTooDeep { .. }),
            "expected FrameTooDeep, got {err:?}"
        );
    }

    #[test]
    fn lex_to_json_rejects_overly_deep_lex_tree() {
        fn nested_lex_map(depth: u32) -> LexValue {
            if depth == 0 {
                LexValue::Null
            } else {
                let mut m = BTreeMap::new();
                m.insert("a".to_string(), nested_lex_map(depth - 1));
                LexValue::Map(m)
            }
        }
        let deep = nested_lex_map(MAX_JSON_DEPTH + 10);
        let err = lex_to_json(&deep).unwrap_err();
        assert!(matches!(err, DecodeError::RecordTooDeep { .. }));
    }

    /// End-to-end: decode every captured fixture, gather stats.
    /// Skips cleanly when the fixture corpus is missing (CI without
    /// fixtures will see a SKIP message, not a failure).
    #[test]
    fn decodes_all_captured_fixtures() {
        // Absolute path via CARGO_MANIFEST_DIR — the config tests in
        // this crate use `figment::Jail`, which changes the process
        // CWD. A relative path here races with them under
        // `cargo test` (default multi-threaded test runner) and
        // intermittently fails with ENOENT even though the file is
        // on disk.
        let fixtures_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");
        let manifest_path = fixtures_dir.join("manifest.json");
        if !manifest_path.exists() {
            eprintln!(
                "SKIP decoder fixture test: tests/fixtures/manifest.json not present \
                 (run `cargo run --bin capture-fixtures` to generate)"
            );
            return;
        }

        let manifest_str = fs::read_to_string(&manifest_path).unwrap();
        let manifest: serde_json::Value = serde_json::from_str(&manifest_str).unwrap();
        let frames = manifest["frames"].as_array().expect("frames array");

        let relay = "ws://test-relay/xrpc/com.atproto.sync.subscribeRepos";
        let mut total = 0usize;
        let mut decoded_ok = 0usize;
        let mut frame_kinds: BTreeMap<&'static str, u32> = BTreeMap::new();
        let mut record_types: BTreeMap<String, u32> = BTreeMap::new();
        let mut failures: Vec<(String, String)> = Vec::new();

        for frame in frames {
            let filename = frame["filename"].as_str().unwrap();
            let path = fixtures_dir.join(filename);
            let bytes = match fs::read(&path) {
                Ok(b) => b,
                Err(e) => {
                    eprintln!("could not read {filename}: {e}");
                    continue;
                }
            };
            total += 1;

            // Wrap the decode in catch_unwind: a successful decode is
            // expected, an error is a useful finding, but a *panic* is
            // a defect we want to surface clearly per the brief
            // ("don't panic, don't use unwrap").
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                decode_frame(&bytes, relay)
            }));

            match result {
                Ok(Ok(frame)) => {
                    decoded_ok += 1;
                    *frame_kinds.entry(frame_kind_label(&frame)).or_insert(0) += 1;

                    if let DecodedFrame::Event { event: ev, .. } = &frame {
                        // Verify JSON serialisation works and the
                        // _relay invariant holds.
                        let json = serde_json::to_value(ev).expect("event serialises");
                        assert!(json.is_object(), "event JSON must be an object");
                        assert_eq!(
                            json["_relay"].as_str(),
                            Some(relay),
                            "_relay invariant violated for {filename}"
                        );

                        if let Event::Commit(c) = ev {
                            for op in &c.ops {
                                if let Some(rec) = &op.record
                                    && let Some(t) = rec.get("$type").and_then(|v| v.as_str())
                                {
                                    *record_types.entry(t.into()).or_insert(0) += 1;
                                }
                            }
                        }
                    }
                }
                Ok(Err(e)) => failures.push((filename.to_string(), e.to_string())),
                Err(_) => failures.push((filename.to_string(), "PANIC during decode".into())),
            }
        }

        let rate = if total > 0 {
            decoded_ok as f64 / total as f64 * 100.0
        } else {
            0.0
        };

        eprintln!();
        eprintln!("══════════════════════════════════════════════════════════");
        eprintln!(" Phase 3 decoder fixture stats");
        eprintln!("══════════════════════════════════════════════════════════");
        eprintln!(
            " frames: {total} total / {decoded_ok} decoded / {} failed ({rate:.2}%)",
            failures.len(),
        );
        eprintln!();
        eprintln!(" frame kinds:");
        for (k, c) in &frame_kinds {
            eprintln!("   {c:>5}  {k}");
        }
        eprintln!();
        eprintln!(" record $types ({} distinct):", record_types.len());
        let mut rec: Vec<_> = record_types.iter().collect();
        rec.sort_by_key(|(_, c)| std::cmp::Reverse(**c));
        for (t, c) in &rec {
            let marker = if **c >= 3 { "OK  " } else { "WARN" };
            eprintln!("   [{marker}] {c:>4}  {t}");
        }
        if !failures.is_empty() {
            eprintln!();
            eprintln!(" first 10 failures:");
            for (file, err) in failures.iter().take(10) {
                eprintln!("   {file}: {err}");
            }
        }
        eprintln!("══════════════════════════════════════════════════════════");
        eprintln!();

        // Phase 3 is exploratory: edge-case decode failures are useful
        // findings, not hard failures. Only fail if the rate is
        // catastrophically low (suggesting a structural bug).
        assert!(
            rate >= 50.0,
            "decode success rate {rate:.2}% is below 50% — structural bug likely"
        );
        // No panics anywhere.
        assert!(
            !failures.iter().any(|(_, e)| e.contains("PANIC")),
            "decoder panicked on at least one frame"
        );
    }

    /// Phase 8.5 follow-up finding 3.6: a curated subset of frames
    /// committed under `tests/golden/fixtures/curated_*.bin` gives CI
    /// real decoder coverage without requiring the 1000-frame bulk
    /// corpus (which is gitignored and only exists on dev machines
    /// that have run `capture-fixtures`).
    ///
    /// Every committed frame must decode cleanly. Unlike
    /// `decodes_all_captured_fixtures`, which is exploratory and
    /// tolerates up to 50% decode failures across the unvetted bulk
    /// corpus, this test is strict: a regression that breaks any
    /// curated frame fails CI immediately. Adding a new curated
    /// fixture that doesn't decode is a review signal ("why is this
    /// here?") rather than a permanent warning.
    #[test]
    fn decodes_all_curated_fixtures() {
        let fixtures_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/golden/fixtures");
        if !fixtures_dir.is_dir() {
            eprintln!("SKIP curated-fixture test: tests/golden/fixtures/ missing");
            return;
        }

        let mut curated_paths: Vec<std::path::PathBuf> = std::fs::read_dir(&fixtures_dir)
            .unwrap()
            .flatten()
            .map(|e| e.path())
            .filter(|p| {
                p.extension().and_then(|s| s.to_str()) == Some("bin")
                    && p.file_stem()
                        .and_then(|s| s.to_str())
                        .map(|n| n.starts_with("curated_"))
                        .unwrap_or(false)
            })
            .collect();
        curated_paths.sort();

        if curated_paths.is_empty() {
            eprintln!(
                "SKIP curated-fixture test: no tests/golden/fixtures/curated_*.bin \
                 committed. Populate via the script under Phase 8.5 follow-up 3.6."
            );
            return;
        }

        let mut kinds: BTreeMap<&'static str, u32> = BTreeMap::new();
        let mut record_types: BTreeMap<String, u32> = BTreeMap::new();
        let mut failures: Vec<(String, String)> = Vec::new();

        for path in &curated_paths {
            let name = path.file_name().and_then(|s| s.to_str()).unwrap_or("?");
            let bytes = match std::fs::read(path) {
                Ok(b) => b,
                Err(e) => {
                    failures.push((name.to_string(), format!("read: {e}")));
                    continue;
                }
            };
            match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                decode_frame(&bytes, "ws://curated-test-relay")
            })) {
                Ok(Ok(frame)) => {
                    *kinds.entry(frame_kind_label(&frame)).or_insert(0) += 1;
                    if let DecodedFrame::Event {
                        event: Event::Commit(c),
                        ..
                    } = &frame
                    {
                        for op in &c.ops {
                            if let Some(rec) = &op.record
                                && let Some(t) = rec.get("$type").and_then(|v| v.as_str())
                            {
                                *record_types.entry(t.into()).or_insert(0) += 1;
                            }
                        }
                    }
                }
                Ok(Err(e)) => failures.push((name.to_string(), e.to_string())),
                Err(_) => failures.push((name.to_string(), "PANIC during decode".into())),
            }
        }

        eprintln!(
            "curated fixture coverage: {} frame(s), kinds={:?}, $types={}",
            curated_paths.len(),
            kinds,
            record_types.len()
        );

        assert!(
            failures.is_empty(),
            "committed curated fixtures must all decode. Failures: {failures:?}"
        );
    }

    fn frame_kind_label(f: &DecodedFrame) -> &'static str {
        match f {
            DecodedFrame::Event {
                event: Event::Commit(_),
                ..
            } => "commit",
            DecodedFrame::Event {
                event: Event::Identity(_),
                ..
            } => "identity",
            DecodedFrame::Event {
                event: Event::Account(_),
                ..
            } => "account",
            DecodedFrame::Event {
                event: Event::Handle(_),
                ..
            } => "handle",
            DecodedFrame::Event {
                event: Event::Tombstone(_),
                ..
            } => "tombstone",
            // Never produced by `decode_frame` (sync has its own
            // variant; resume is built by the publisher).
            DecodedFrame::Event {
                event: Event::Sync(_) | Event::Resume(_),
                ..
            } => "unexpected",
            DecodedFrame::OutdatedCursor { .. } => "outdated_cursor",
            DecodedFrame::Info { .. } => "info",
            DecodedFrame::Sync { .. } => "sync",
        }
    }

    // ─── `since` pass-through ──────────────────────────────────────

    /// Bodies of every committed curated `#commit` frame, as the
    /// decoder sees them (header and body maps).
    fn curated_commit_bodies() -> Vec<(String, BTreeMap<String, LexValue>)> {
        let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/golden/fixtures");
        let mut paths: Vec<std::path::PathBuf> = fs::read_dir(&dir)
            .expect("tests/golden/fixtures is committed")
            .flatten()
            .map(|e| e.path())
            .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("bin"))
            .collect();
        paths.sort();
        let mut out = Vec::new();
        for path in paths {
            let bytes = fs::read(&path).unwrap();
            let values = decode_all(&bytes).unwrap();
            let header = expect_map(&values[0], "header").unwrap();
            if map_str(header, "t").ok() != Some("#commit") {
                continue;
            }
            let body = expect_map(&values[1], "body").unwrap().clone();
            let name = path.file_name().unwrap().to_string_lossy().into_owned();
            out.push((name, body));
        }
        out
    }

    fn decoded_since(body: &BTreeMap<String, LexValue>) -> Option<String> {
        match decode_commit(body, "ws://t").expect("commit decodes") {
            DecodedFrame::Event {
                event: Event::Commit(c),
                ..
            } => c.since,
            other => panic!("expected a commit event, got {other:?}"),
        }
    }

    #[test]
    fn commit_carries_the_frames_since() {
        let bodies = curated_commit_bodies();
        let mut with_string = 0;
        for (name, body) in &bodies {
            let want = match body.get("since") {
                Some(LexValue::String(s)) => {
                    with_string += 1;
                    Some(s.clone())
                }
                _ => None,
            };
            assert_eq!(decoded_since(body), want, "{name}");
        }
        assert!(
            with_string > 0,
            "no curated commit frame carries a string `since`; the test proves nothing"
        );
    }

    #[test]
    fn commit_since_null_absent_or_malformed_is_null_and_the_commit_still_decodes() {
        let bodies = curated_commit_bodies();
        let (_, base) = bodies
            .iter()
            .find(|(_, b)| matches!(b.get("since"), Some(LexValue::String(_))))
            .expect("a curated commit frame with a string `since`");
        assert!(decoded_since(base).is_some());

        let mut null = base.clone();
        null.insert("since".into(), LexValue::Null);
        assert_eq!(decoded_since(&null), None);

        let mut absent = base.clone();
        absent.remove("since");
        assert_eq!(decoded_since(&absent), None);

        let mut malformed = base.clone();
        malformed.insert("since".into(), LexValue::Integer(7));
        assert_eq!(decoded_since(&malformed), None);
    }

    #[test]
    fn commit_since_serialises_as_string_or_explicit_null() {
        let bodies = curated_commit_bodies();
        let (_, base) = bodies
            .iter()
            .find(|(_, b)| matches!(b.get("since"), Some(LexValue::String(_))))
            .expect("a curated commit frame with a string `since`");
        let Some(LexValue::String(want)) = base.get("since") else {
            unreachable!()
        };
        let DecodedFrame::Event { event, .. } = decode_commit(base, "ws://t").unwrap() else {
            panic!("expected an event")
        };
        let v: serde_json::Value = serde_json::from_slice(&event.to_json_bytes().unwrap()).unwrap();
        assert_eq!(v["since"], serde_json::Value::String(want.clone()));

        let mut absent = base.clone();
        absent.remove("since");
        let DecodedFrame::Event { event, .. } = decode_commit(&absent, "ws://t").unwrap() else {
            panic!("expected an event")
        };
        let v: serde_json::Value = serde_json::from_slice(&event.to_json_bytes().unwrap()).unwrap();
        assert!(v.as_object().unwrap().contains_key("since"));
        assert!(v["since"].is_null());
    }

    // ─── Phase 10.5 finding 5.1: policy-dispatch unit tests ───────────

    fn policies(stale: StaleCursorPolicy, proto: ProtocolErrorPolicy) -> DecoderPolicies {
        DecoderPolicies {
            attach_proofs: false,
            on_stale_cursor: stale,
            on_protocol_error: proto,
            publish_sync: false,
            forward_sync: false,
            publish_resume: false,
        }
    }

    #[test]
    fn outdated_cursor_with_live_tip_policy_continues() {
        let p = policies(
            StaleCursorPolicy::LiveTip,
            ProtocolErrorPolicy::ReconnectFromLiveTip,
        );
        assert!(matches!(
            p.outdated_cursor_action("wss://bsky.network", None),
            PolicyAction::Continue
        ));
    }

    #[test]
    fn outdated_cursor_with_exit_policy_yields_shutdown_reason() {
        let p = policies(
            StaleCursorPolicy::Exit,
            ProtocolErrorPolicy::ReconnectFromLiveTip,
        );
        match p.outdated_cursor_action("wss://bsky.network", Some("cursor is too old")) {
            PolicyAction::Exit(PolicyExit { reason, .. }) => {
                assert!(
                    reason.contains("on_stale_cursor=exit"),
                    "reason must name the tripping policy: {reason}"
                );
                assert!(
                    reason.contains("wss://bsky.network"),
                    "reason must include the relay URL so ops logs attribute correctly: {reason}"
                );
                assert!(
                    reason.contains("cursor is too old"),
                    "reason must echo the server message: {reason}"
                );
            }
            other => panic!("expected Exit, got {other:?}"),
        }
    }

    #[test]
    fn protocol_error_with_reconnect_policy_continues() {
        let p = policies(
            StaleCursorPolicy::LiveTip,
            ProtocolErrorPolicy::ReconnectFromLiveTip,
        );
        assert!(matches!(
            p.protocol_error_action("wss://bsky.network", "ServerOverloaded", None),
            PolicyAction::Continue
        ));
    }

    #[test]
    fn protocol_error_with_exit_policy_yields_shutdown_reason() {
        let p = policies(StaleCursorPolicy::LiveTip, ProtocolErrorPolicy::Exit);
        match p.protocol_error_action(
            "wss://bsky.network",
            "ServerOverloaded",
            Some("retry later"),
        ) {
            PolicyAction::Exit(PolicyExit { reason, .. }) => {
                assert!(
                    reason.contains("on_protocol_error=exit"),
                    "reason must name the tripping policy: {reason}"
                );
                assert!(
                    reason.contains("ServerOverloaded"),
                    "reason must include the info-frame name: {reason}"
                );
                assert!(
                    reason.contains("wss://bsky.network"),
                    "reason must echo the relay URL: {reason}"
                );
            }
            other => panic!("expected Exit, got {other:?}"),
        }
    }

    #[test]
    fn policies_are_independent_knobs() {
        // Cross-check: setting exit on one axis must NOT exit the
        // other. A stale=exit config keeps continuing on generic
        // protocol errors, and vice versa.
        let stale_only = policies(
            StaleCursorPolicy::Exit,
            ProtocolErrorPolicy::ReconnectFromLiveTip,
        );
        assert!(matches!(
            stale_only.protocol_error_action("wss://r", "Warn", None),
            PolicyAction::Continue
        ));
        assert!(matches!(
            stale_only.outdated_cursor_action("wss://r", None),
            PolicyAction::Exit(_)
        ));

        let proto_only = policies(StaleCursorPolicy::LiveTip, ProtocolErrorPolicy::Exit);
        assert!(matches!(
            proto_only.outdated_cursor_action("wss://r", None),
            PolicyAction::Continue
        ));
        assert!(matches!(
            proto_only.protocol_error_action("wss://r", "Warn", None),
            PolicyAction::Exit(_)
        ));
    }
}
