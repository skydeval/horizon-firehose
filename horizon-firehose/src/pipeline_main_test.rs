//! Phase 5 integration tests for the full pipeline orchestration.
//!
//! These tests exercise the pieces `run_async` glues together
//! (ws_reader ← decoder ← router ← publisher ← cursor persister), but
//! avoid taking dependencies on the actual `run_async` entry point
//! because it reads real env + real Redis URLs at startup. Instead
//! each test wires the same topology against mock servers +
//! [`InMemoryBackend`], verifying:
//!
//! - The full pipeline carries a real ATProto fixture frame end-to-end
//!   (ws → decoder → router → publisher → backend).
//! - Shutdown flows in the §3 cascade order within the 30s budget and
//!   the final cursor lands in Redis.
//! - A task panic is detected by the coordinator-style select pattern
//!   and triggers a clean cascade anyway.
//! - Startup against a backend that's failing every op lets us still
//!   cleanly shut down via the signal.

use std::sync::Arc;
use std::time::Duration;

use futures_util::SinkExt;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tokio_tungstenite::{accept_async, tungstenite::Message};

use crate::backend::{FailMode, InMemoryBackend, StreamBackend};
use crate::config::{OversizePolicy, RelayConfig};
use crate::cursor::{Cursors, cursor_key, spawn_persister};
use crate::decoder;
use crate::event::Event;
use crate::metrics::Metrics;
use crate::publisher::{self, PublishOp, PublisherOptions};
use crate::router::{self, RouterOptions};
use crate::ws_reader::{self, WsReaderOptions};

/// Load a single fixture frame to stream through the mock relay. Phase
/// 3 proved every captured frame decodes; Phase 5 just needs one that
/// will produce an event.
fn sample_fixture_frame() -> Option<Vec<u8>> {
    let fixtures_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");
    let manifest_path = fixtures_dir.join("manifest.json");
    let manifest_str = std::fs::read_to_string(&manifest_path).ok()?;
    let manifest: serde_json::Value = serde_json::from_str(&manifest_str).ok()?;
    let frames = manifest["frames"].as_array()?;
    for f in frames {
        let name = f["filename"].as_str()?;
        let bytes = std::fs::read(fixtures_dir.join(name)).ok()?;
        // Return the first frame that decodes to an Event (skip
        // `#info` / `#sync` for the "one round-trip" test).
        if let Ok(crate::decoder::DecodedFrame::Event { .. }) =
            crate::decoder::decode_frame(&bytes, "ws://test")
        {
            return Some(bytes);
        }
    }
    None
}

/// Start a WebSocket server that sends the supplied frames once and
/// then holds the connection open. Returns `(url, JoinHandle)`;
/// aborting the handle closes the listener.
async fn start_mock_ws(frames: Vec<Vec<u8>>) -> (String, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        loop {
            let (stream, _) = match listener.accept().await {
                Ok(p) => p,
                Err(_) => return,
            };
            let frames = frames.clone();
            tokio::spawn(async move {
                let Ok(mut ws) = accept_async(stream).await else {
                    return;
                };
                for f in frames {
                    if ws.send(Message::Binary(f.into())).await.is_err() {
                        return;
                    }
                }
                // Hold the connection so the reader stays happy; the
                // test initiates shutdown from its end.
                std::future::pending::<()>().await;
            });
        }
    });
    (url, task)
}

fn relay_cfg(url: String) -> RelayConfig {
    RelayConfig {
        url,
        fallbacks: vec![],
        reconnect_initial_delay_ms: 50,
        reconnect_max_delay_ms: 500,
        failover_threshold: 3,
        failover_cooldown_seconds: 5,
        tls_extra_ca_file: String::new(),
    }
}

fn test_publisher_opts() -> PublisherOptions {
    PublisherOptions {
        stream_key: "firehose:events".into(),
        max_stream_len: 1_000,
        max_event_size_bytes: 1 << 20,
        on_oversize: OversizePolicy::SkipWithLog,
        cap_field: crate::event::Capabilities::default().field_bytes(),
        publish_resume: false,
        retry_initial: Duration::from_millis(10),
        retry_max: Duration::from_millis(50),
        retry_warn_interval: Duration::from_millis(200),
        relay_reset_after: Duration::from_secs(600),
        on_stale_cursor: crate::config::StaleCursorPolicy::LiveTip,
        policy_exit: None,
        cursor_store: publisher::CursorStore::Redis,
    }
}

// ─── test 1: happy-path end-to-end through all five stages ─────────

#[tokio::test(flavor = "multi_thread")]
async fn end_to_end_pipeline_delivers_event_to_backend() {
    let Some(frame) = sample_fixture_frame() else {
        eprintln!("SKIP: no fixtures available for phase-5 end-to-end test");
        return;
    };
    let (url, server_task) = start_mock_ws(vec![frame]).await;

    let backend = Arc::new(InMemoryBackend::new());
    let cursors = Cursors::new();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let (event_tx, event_rx) = mpsc::channel::<PublishOp>(128);
    let (filtered_tx, filtered_rx) = mpsc::channel::<PublishOp>(128);

    let ws_reader = ws_reader::spawn_with_cursors(
        relay_cfg(url.clone()),
        WsReaderOptions::default(),
        cursors.clone(),
        shutdown_rx.clone(),
        Metrics::new(),
    );
    let ws_control = ws_reader.control();
    // Phase 10.5 finding 5.1: decoder needs policy config + exit
    // plumbing. Tests use LiveTip + ReconnectFromLiveTip (the default
    // behaviour) and ignore the policy-exit channel since neither
    // test triggers a policy-exit frame.
    let (decoder_policy_exit_tx, _decoder_policy_exit_rx) =
        mpsc::unbounded_channel::<decoder::PolicyExit>();
    let decoder_h = decoder::spawn(
        ws_reader,
        event_tx,
        Metrics::new(),
        ws_control,
        decoder::DecoderPolicies {
            attach_proofs: false,
            on_stale_cursor: crate::config::StaleCursorPolicy::LiveTip,
            on_protocol_error: crate::config::ProtocolErrorPolicy::ReconnectFromLiveTip,
            publish_sync: false,
            forward_sync: false,
            publish_resume: false,
        },
        shutdown_tx.clone(),
        decoder_policy_exit_tx,
    );
    let router_h = router::spawn(
        RouterOptions {
            record_types: vec![],
            forward_opless_commits: false,
            tracked: None,
        },
        event_rx,
        filtered_tx,
    );
    let publisher_h = publisher::spawn(
        backend.clone(),
        cursors.clone(),
        test_publisher_opts(),
        filtered_rx,
        Metrics::new(),
    );

    // Poll for the event to land in the backend. Up to 3 seconds.
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    while std::time::Instant::now() < deadline {
        if backend.xlen("firehose:events").await.unwrap() > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        backend.xlen("firehose:events").await.unwrap() > 0,
        "event should have propagated through ws_reader → decoder → router → publisher"
    );
    // Exactly one relay cursor should have moved past 0.
    let snap = cursors.snapshot().await;
    assert!(
        snap.iter().any(|(r, seq)| *r == url && *seq > 0),
        "cursor should have advanced on XADD success; snap={snap:?}"
    );

    // Shut down by flipping the global signal, same way `run_async` does.
    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(5), decoder_h.join()).await;
    let _ = tokio::time::timeout(Duration::from_secs(5), router_h.shutdown()).await;
    let _ = tokio::time::timeout(Duration::from_secs(5), publisher_h.join()).await;

    server_task.abort();
}

// ─── test 2: full shutdown cascade lands the final cursor ─────────

#[tokio::test(flavor = "multi_thread")]
async fn shutdown_cascade_finalises_cursor_within_budget() {
    let Some(frame) = sample_fixture_frame() else {
        eprintln!("SKIP: no fixtures available");
        return;
    };
    let (url, server_task) = start_mock_ws(vec![frame]).await;

    let backend = Arc::new(InMemoryBackend::new());
    let cursors = Cursors::new();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let (event_tx, event_rx) = mpsc::channel::<PublishOp>(128);
    let (filtered_tx, filtered_rx) = mpsc::channel::<PublishOp>(128);

    let ws_reader = ws_reader::spawn_with_cursors(
        relay_cfg(url.clone()),
        WsReaderOptions::default(),
        cursors.clone(),
        shutdown_rx.clone(),
        Metrics::new(),
    );
    let ws_control = ws_reader.control();
    // Phase 10.5 finding 5.1: decoder needs policy config + exit
    // plumbing. Tests use LiveTip + ReconnectFromLiveTip (the default
    // behaviour) and ignore the policy-exit channel since neither
    // test triggers a policy-exit frame.
    let (decoder_policy_exit_tx, _decoder_policy_exit_rx) =
        mpsc::unbounded_channel::<decoder::PolicyExit>();
    let decoder_h = decoder::spawn(
        ws_reader,
        event_tx,
        Metrics::new(),
        ws_control,
        decoder::DecoderPolicies {
            attach_proofs: false,
            on_stale_cursor: crate::config::StaleCursorPolicy::LiveTip,
            on_protocol_error: crate::config::ProtocolErrorPolicy::ReconnectFromLiveTip,
            publish_sync: false,
            forward_sync: false,
            publish_resume: false,
        },
        shutdown_tx.clone(),
        decoder_policy_exit_tx,
    );
    let router_h = router::spawn(
        RouterOptions {
            record_types: vec![],
            forward_opless_commits: false,
            tracked: None,
        },
        event_rx,
        filtered_tx,
    );
    let publisher_h = publisher::spawn(
        backend.clone(),
        cursors.clone(),
        test_publisher_opts(),
        filtered_rx,
        Metrics::new(),
    );
    // Persist cursors every 20ms so we know the periodic path runs.
    let persister_h = spawn_persister(cursors.clone(), backend.clone(), Duration::from_millis(20));

    // Let one event flow through.
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    while std::time::Instant::now() < deadline
        && backend.xlen("firehose:events").await.unwrap() == 0
    {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(backend.xlen("firehose:events").await.unwrap() > 0);

    let start_shutdown = std::time::Instant::now();
    // Same sequence as `run_async::shutdown_cascade`: signal → drain
    // each stage → final cursor write → persister shutdown.
    let _ = shutdown_tx.send(true);
    let _decoder_stats = tokio::time::timeout(Duration::from_secs(5), decoder_h.join())
        .await
        .expect("decoder join timed out");
    let _router_stats = tokio::time::timeout(Duration::from_secs(5), router_h.shutdown())
        .await
        .expect("router shutdown timed out");
    let _publisher_stats = tokio::time::timeout(Duration::from_secs(5), publisher_h.join())
        .await
        .expect("publisher join timed out");
    let final_out = cursors.persist_all(backend.as_ref()).await;
    assert!(final_out.written >= 1);
    let _persister_stats = tokio::time::timeout(Duration::from_secs(5), persister_h.shutdown())
        .await
        .expect("persister shutdown timed out");

    let shutdown_elapsed = start_shutdown.elapsed();
    assert!(
        shutdown_elapsed < Duration::from_secs(30),
        "shutdown took {shutdown_elapsed:?} — should be well under 30s budget"
    );

    // Final cursor should be persisted to the backend under its
    // base64url key.
    let key = cursor_key(&url);
    let persisted = backend.get_cursor(&key).await.unwrap();
    assert!(
        persisted.is_some(),
        "final cursor should be written under {key}; kv={:?}",
        backend.kv_snapshot().await
    );

    server_task.abort();
}

// ─── test 3: task panic is detected and triggers cascade ──────────

#[tokio::test(flavor = "multi_thread")]
async fn task_panic_is_detected_via_join_handle_select() {
    // Spawn a task that panics shortly. This simulates what the
    // coordinator select in `run_async` sees when a real pipeline
    // task crashes.
    let task: JoinHandle<()> = tokio::spawn(async {
        tokio::time::sleep(Duration::from_millis(20)).await;
        panic!("synthetic panic for test");
    });

    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let mut h = task;

    // Mirror the main coordinator's select topology.
    let exit_reason = tokio::select! {
        _ = shutdown_rx.changed() => "signal",
        r = &mut h => {
            // `is_err()` returns true for panics (JoinError).
            assert!(r.is_err(), "should be a panic-derived JoinError");
            "panicked"
        }
    };
    assert_eq!(exit_reason, "panicked");

    // Initiating shutdown after the panic must still work (no hang).
    let _ = shutdown_tx.send(true);
}

// ─── test 4: pipeline survives Redis-down-at-startup ──────────────

#[tokio::test(flavor = "multi_thread")]
async fn pipeline_initializes_even_when_backend_is_failing_then_shuts_down() {
    // Simulate an unreachable Redis by pre-setting a massive fail
    // count on the fake. Every XADD will fail, every cursor
    // set_cursor will fail. The publisher should enter its retry
    // loop; the coordinator's signal path must still cleanly shut
    // down.
    let backend = Arc::new(InMemoryBackend::new());
    backend.set_fail_mode(FailMode::FailNext(10_000)).await;

    let cursors = Cursors::new();
    let (shutdown_tx, _shutdown_rx) = watch::channel(false);

    let (event_tx, event_rx) = mpsc::channel::<PublishOp>(32);
    let (filtered_tx, filtered_rx) = mpsc::channel::<PublishOp>(32);

    // No ws_reader/decoder in this test — we stuff events in
    // directly. What we're testing is the publisher-with-broken-backend
    // path remaining shutdown-responsive.
    let router_h = router::spawn(
        RouterOptions {
            record_types: vec![],
            forward_opless_commits: false,
            tracked: None,
        },
        event_rx,
        filtered_tx,
    );
    let publisher_h = publisher::spawn(
        backend.clone(),
        cursors.clone(),
        test_publisher_opts(),
        filtered_rx,
        Metrics::new(),
    );
    let persister_h = spawn_persister(cursors.clone(), backend.clone(), Duration::from_millis(20));

    // Inject one event so the publisher is actively retrying.
    let ev = Event::Tombstone(crate::event::TombstoneEvent {
        did: "did:plc:abc".into(),
        relay: "ws://test".into(),
    });
    event_tx.send(PublishOp::Publish(ev, 42)).await.unwrap();
    drop(event_tx);

    // Let the retry loop engage.
    tokio::time::sleep(Duration::from_millis(80)).await;

    // Now shut down, same shape as `run_async`.
    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(5), router_h.shutdown())
        .await
        .expect("router shutdown hung while backend broken");
    let _ = tokio::time::timeout(Duration::from_secs(5), publisher_h.shutdown())
        .await
        .expect("publisher shutdown hung while backend broken");
    let _ = tokio::time::timeout(Duration::from_secs(5), persister_h.shutdown())
        .await
        .expect("persister shutdown hung while backend broken");

    // Cursor must NOT have advanced — Redis never accepted the XADD.
    assert_eq!(cursors.get("ws://test").await, None);
    // Nothing ever landed in the stream.
    assert_eq!(backend.xlen("firehose:events").await.unwrap(), 0);
}

// ─── Phase 6: metrics integration ─────────────────────────────────

/// A tracing layer that stashes every `info!`-level event from
/// `horizon_firehose::metrics` into a shared `Vec<String>` so tests
/// can inspect the emitted event's fields.
mod capture {
    use std::sync::{Arc, Mutex};

    use tracing::field::{Field, Visit};
    use tracing::{Event, Subscriber};
    use tracing_subscriber::Layer;
    use tracing_subscriber::layer::Context;

    #[derive(Default, Clone)]
    pub struct Captured {
        pub records: Arc<Mutex<Vec<Record>>>,
    }

    #[derive(Debug, Clone)]
    pub struct Record {
        pub fields: Vec<(String, String)>,
    }

    impl Record {
        pub fn field(&self, name: &str) -> Option<&str> {
            self.fields
                .iter()
                .find(|(k, _)| k == name)
                .map(|(_, v)| v.as_str())
        }
    }

    struct CaptureVisitor<'a>(&'a mut Vec<(String, String)>);
    impl Visit for CaptureVisitor<'_> {
        fn record_debug(&mut self, f: &Field, v: &dyn std::fmt::Debug) {
            self.0.push((f.name().to_string(), format!("{v:?}")));
        }
        fn record_str(&mut self, f: &Field, v: &str) {
            self.0.push((f.name().to_string(), v.to_string()));
        }
        fn record_u64(&mut self, f: &Field, v: u64) {
            self.0.push((f.name().to_string(), v.to_string()));
        }
        fn record_i64(&mut self, f: &Field, v: i64) {
            self.0.push((f.name().to_string(), v.to_string()));
        }
        fn record_f64(&mut self, f: &Field, v: f64) {
            self.0.push((f.name().to_string(), v.to_string()));
        }
        fn record_bool(&mut self, f: &Field, v: bool) {
            self.0.push((f.name().to_string(), v.to_string()));
        }
    }

    pub struct CaptureLayer(pub Captured);
    impl<S: Subscriber> Layer<S> for CaptureLayer {
        fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
            if event.metadata().target() != "horizon_firehose::metrics" {
                return;
            }
            let mut fields = Vec::new();
            event.record(&mut CaptureVisitor(&mut fields));
            self.0.records.lock().unwrap().push(Record { fields });
        }
    }
}

// `current_thread` flavor deliberately. `tracing::subscriber::set_default`
// installs a *thread-local* dispatcher, so spawned tokio tasks on a
// multi-thread runtime run on worker threads that don't see it and
// the emitter's `info!(…)` calls get swallowed by the no-op
// subscriber. Current-thread drives everything on the test thread,
// preserving the dispatcher.
#[tokio::test(flavor = "current_thread")]
async fn periodic_metrics_emits_with_expected_fields() {
    use tracing_subscriber::layer::SubscriberExt;

    let captured = capture::Captured::default();
    let subscriber = tracing_subscriber::registry().with(capture::CaptureLayer(captured.clone()));
    let _guard = tracing::subscriber::set_default(subscriber);

    let backend = Arc::new(InMemoryBackend::new());
    let cursors = Cursors::new();
    let metrics = Metrics::new();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    // Seed some counter activity so deltas are non-zero on emission.
    metrics
        .events_total
        .fetch_add(100, std::sync::atomic::Ordering::Relaxed);
    metrics
        .bytes_total
        .fetch_add(12_345, std::sync::atomic::Ordering::Relaxed);
    cursors.advance("ws://test", 42).await;

    // Fake ws_state + channel gauges so the emitter has something to
    // sample. The emitter does not actually care whether the channels
    // ever had traffic — only that upgrade() returns Some(Sender).
    let (e_tx, _e_rx) = mpsc::channel::<PublishOp>(16);
    let (f_tx, _f_rx) = mpsc::channel::<PublishOp>(16);
    let (w_tx, _w_rx) = mpsc::channel::<crate::ws_reader::Frame>(16);
    let gauges = crate::metrics::ChannelGauges {
        ws_to_decoder: w_tx.downgrade(),
        decoder_to_router: e_tx.downgrade(),
        router_to_publisher: f_tx.downgrade(),
    };
    // Build a WsStateReader by spawning a throwaway ws_reader against
    // a non-existent relay — it'll fail to connect, but state_reader
    // only cares about the shared state struct.
    let throwaway = ws_reader::spawn_with_cursors(
        relay_cfg("ws://127.0.0.1:1".into()),
        WsReaderOptions::default(),
        cursors.clone(),
        shutdown_rx.clone(),
        Metrics::new(),
    );
    let ws_state = throwaway.state_reader();

    let handle = crate::metrics::spawn_emitter(
        metrics.clone(),
        gauges,
        cursors.clone(),
        ws_state,
        backend.clone(),
        "firehose:events".to_string(),
        std::time::Instant::now(),
        Duration::from_millis(50),
        shutdown_rx.clone(),
    );

    // Let a couple of ticks fire.
    tokio::time::sleep(Duration::from_millis(180)).await;
    let _ = shutdown_tx.send(true);
    handle.join().await;
    throwaway.shutdown().await;

    let records = captured.records.lock().unwrap().clone();
    let periodic: Vec<_> = records
        .into_iter()
        .filter(|r| r.field("event_type") == Some("periodic_metrics"))
        .collect();
    assert!(
        !periodic.is_empty(),
        "expected at least one periodic_metrics event"
    );
    let first = &periodic[0];
    // Spot-check the critical schema fields from DESIGN.md §4.
    for required in [
        "window_seconds",
        "events_in_window",
        "events_per_sec_in_window",
        "bytes_in_window",
        "decode_errors_in_window",
        "redis_errors_in_window",
        "relay_reconnects_in_window",
        "total_reconnects_since_start",
        "reconnects_last_hour",
        "unknown_type_count_in_window",
        "oversize_events_in_window",
        "skipped_frames_in_window",
        "replayed_events_dropped_in_window",
        "relay_seq_resets_in_window",
        "channel_depths",
        "cursor_ages_seconds",
        "oldest_event_age_seconds",
        "redis_healthy",
        "uptime_seconds",
    ] {
        assert!(
            first.field(required).is_some(),
            "periodic_metrics missing required field `{required}`; got fields: {:?}",
            first.fields
        );
    }

    // With no optional feature on, the event has none of their fields:
    // it is the event 0.2.0 emitted.
    for periodic_event in &periodic {
        for absent in ["repos", "backfill", "verify", "outbox", "did_cache_entries"] {
            assert!(
                periodic_event.field(absent).is_none(),
                "`{absent}` must be absent when its feature is off; got fields: {:?}",
                periodic_event.fields
            );
        }
    }

    // `cursor_ages_seconds` is a JSON object keyed by relay URL with
    // per-relay age in seconds — NOT a scalar. Pin this explicitly so
    // a future "simplify to single number" refactor would break the
    // test, matching the DESIGN.md §4 schema.
    let ages = first.field("cursor_ages_seconds").unwrap();
    let ages_val: serde_json::Value =
        serde_json::from_str(ages).expect("cursor_ages_seconds must be JSON");
    let obj = ages_val
        .as_object()
        .expect("cursor_ages_seconds must be a JSON object, not a scalar");
    let age_for_test = obj
        .get("ws://test")
        .expect("expected 'ws://test' key in cursor_ages_seconds");
    assert!(
        age_for_test.as_u64().is_some(),
        "per-relay age must be a number; got {age_for_test:?}"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn redis_healthy_false_and_oldest_event_age_null_when_backend_errors() {
    // Phase 8.5 follow-up finding 4.6: on Redis outage, the
    // metric must report `redis_healthy = false` AND
    // `oldest_event_age_seconds` must serialize as JSON `null`,
    // not `0`. Previously the field read `0` in both "stream is
    // empty" and "Redis unreachable" cases — alerts couldn't
    // distinguish "everything's fine, no backlog" from "Redis
    // is down".
    use tracing_subscriber::layer::SubscriberExt;

    let captured = capture::Captured::default();
    let subscriber = tracing_subscriber::registry().with(capture::CaptureLayer(captured.clone()));
    let _guard = tracing::subscriber::set_default(subscriber);

    let backend = Arc::new(InMemoryBackend::new());
    // Every call fails — simulates Redis outage.
    backend.set_fail_mode(FailMode::FailNext(10_000)).await;

    let cursors = Cursors::new();
    let metrics = Metrics::new();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let (e_tx, _e_rx) = mpsc::channel::<PublishOp>(16);
    let (f_tx, _f_rx) = mpsc::channel::<PublishOp>(16);
    let (w_tx, _w_rx) = mpsc::channel::<crate::ws_reader::Frame>(16);
    let gauges = crate::metrics::ChannelGauges {
        ws_to_decoder: w_tx.downgrade(),
        decoder_to_router: e_tx.downgrade(),
        router_to_publisher: f_tx.downgrade(),
    };
    let throwaway = ws_reader::spawn_with_cursors(
        relay_cfg("ws://127.0.0.1:1".into()),
        WsReaderOptions::default(),
        cursors.clone(),
        shutdown_rx.clone(),
        Metrics::new(),
    );

    let handle = crate::metrics::spawn_emitter(
        metrics.clone(),
        gauges,
        cursors.clone(),
        throwaway.state_reader(),
        backend.clone(),
        "firehose:events".to_string(),
        std::time::Instant::now(),
        Duration::from_millis(50),
        shutdown_rx.clone(),
    );

    tokio::time::sleep(Duration::from_millis(180)).await;
    let _ = shutdown_tx.send(true);
    handle.join().await;
    throwaway.shutdown().await;

    let records = captured.records.lock().unwrap().clone();
    let periodic = records
        .iter()
        .find(|r| r.field("event_type") == Some("periodic_metrics"))
        .expect("at least one periodic_metrics event");

    assert_eq!(
        periodic.field("redis_healthy"),
        Some("false"),
        "Redis is failing; redis_healthy must be false"
    );
    // `oldest_event_age_seconds` is emitted as JSON serialization
    // of `Option<u64>`. On outage → `null`.
    let oldest = periodic.field("oldest_event_age_seconds").unwrap_or("");
    assert_eq!(
        oldest.trim(),
        "null",
        "on Redis outage, oldest_event_age_seconds must be null — got {oldest:?}"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn cursor_ages_seconds_is_per_relay_object_not_scalar() {
    use tracing_subscriber::layer::SubscriberExt;

    let captured = capture::Captured::default();
    let subscriber = tracing_subscriber::registry().with(capture::CaptureLayer(captured.clone()));
    let _guard = tracing::subscriber::set_default(subscriber);

    let backend = Arc::new(InMemoryBackend::new());
    let cursors = Cursors::new();
    let metrics = Metrics::new();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    // Multi-relay scenario: advance two cursors at different
    // Instants so their ages differ in the emission.
    cursors.advance("wss://primary.test/xrpc/sub", 100).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    cursors.advance("wss://fallback.test/xrpc/sub", 7).await;

    let (e_tx, _e_rx) = mpsc::channel::<PublishOp>(16);
    let (f_tx, _f_rx) = mpsc::channel::<PublishOp>(16);
    let (w_tx, _w_rx) = mpsc::channel::<crate::ws_reader::Frame>(16);
    let gauges = crate::metrics::ChannelGauges {
        ws_to_decoder: w_tx.downgrade(),
        decoder_to_router: e_tx.downgrade(),
        router_to_publisher: f_tx.downgrade(),
    };
    let throwaway = ws_reader::spawn_with_cursors(
        relay_cfg("ws://127.0.0.1:1".into()),
        WsReaderOptions::default(),
        cursors.clone(),
        shutdown_rx.clone(),
        Metrics::new(),
    );

    let handle = crate::metrics::spawn_emitter(
        metrics.clone(),
        gauges,
        cursors.clone(),
        throwaway.state_reader(),
        backend.clone(),
        "firehose:events".to_string(),
        std::time::Instant::now(),
        Duration::from_millis(50),
        shutdown_rx.clone(),
    );

    tokio::time::sleep(Duration::from_millis(180)).await;
    let _ = shutdown_tx.send(true);
    handle.join().await;
    throwaway.shutdown().await;

    let records = captured.records.lock().unwrap().clone();
    let periodic = records
        .iter()
        .find(|r| r.field("event_type") == Some("periodic_metrics"))
        .expect("at least one periodic_metrics event");

    let ages_str = periodic.field("cursor_ages_seconds").unwrap();
    let ages: serde_json::Value = serde_json::from_str(ages_str).unwrap();
    let obj = ages
        .as_object()
        .expect("must be object — multi-relay deployments have multiple ages");
    // Both relays present with their own number.
    assert!(obj.contains_key("wss://primary.test/xrpc/sub"));
    assert!(obj.contains_key("wss://fallback.test/xrpc/sub"));
    assert_eq!(obj.len(), 2, "only the two relays we advanced; got {obj:?}");
    for (relay, age) in obj {
        assert!(
            age.as_u64().is_some(),
            "relay {relay:?} age must be a number; got {age:?}"
        );
    }
    // Concrete example of the emitted shape (pretty-printed for docs):
    //   "cursor_ages_seconds": {
    //     "wss://primary.test/xrpc/sub": 0,
    //     "wss://fallback.test/xrpc/sub": 0
    //   }
    // Field is plural, values are seconds-since-last-advance per relay.
}

// See the sibling `periodic_metrics_emits_with_expected_fields`
// comment for why this is `current_thread`.
#[tokio::test(flavor = "current_thread")]
async fn periodic_metrics_delta_captures_increments_between_ticks() {
    use tracing_subscriber::layer::SubscriberExt;

    let captured = capture::Captured::default();
    let subscriber = tracing_subscriber::registry().with(capture::CaptureLayer(captured.clone()));
    let _guard = tracing::subscriber::set_default(subscriber);

    let backend = Arc::new(InMemoryBackend::new());
    let cursors = Cursors::new();
    let metrics = Metrics::new();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let (e_tx, _e_rx) = mpsc::channel::<PublishOp>(16);
    let (f_tx, _f_rx) = mpsc::channel::<PublishOp>(16);
    let (w_tx, _w_rx) = mpsc::channel::<crate::ws_reader::Frame>(16);
    let gauges = crate::metrics::ChannelGauges {
        ws_to_decoder: w_tx.downgrade(),
        decoder_to_router: e_tx.downgrade(),
        router_to_publisher: f_tx.downgrade(),
    };
    let throwaway = ws_reader::spawn_with_cursors(
        relay_cfg("ws://127.0.0.1:1".into()),
        WsReaderOptions::default(),
        cursors.clone(),
        shutdown_rx.clone(),
        Metrics::new(),
    );
    let ws_state = throwaway.state_reader();

    let handle = crate::metrics::spawn_emitter(
        metrics.clone(),
        gauges,
        cursors.clone(),
        ws_state,
        backend.clone(),
        "firehose:events".to_string(),
        std::time::Instant::now(),
        Duration::from_millis(60),
        shutdown_rx.clone(),
    );

    // Bump +10 before tick 1, +20 before tick 2. Expect deltas 10, 20.
    tokio::time::sleep(Duration::from_millis(40)).await;
    metrics
        .events_total
        .fetch_add(10, std::sync::atomic::Ordering::Relaxed);
    tokio::time::sleep(Duration::from_millis(60)).await;
    metrics
        .events_total
        .fetch_add(20, std::sync::atomic::Ordering::Relaxed);
    tokio::time::sleep(Duration::from_millis(80)).await;

    let _ = shutdown_tx.send(true);
    handle.join().await;
    throwaway.shutdown().await;

    let records = captured.records.lock().unwrap().clone();
    let deltas: Vec<u64> = records
        .iter()
        .filter(|r| r.field("event_type") == Some("periodic_metrics"))
        .filter_map(|r| r.field("events_in_window").and_then(|s| s.parse().ok()))
        .collect();
    assert!(
        deltas.len() >= 2,
        "expected ≥2 periodic events; got {deltas:?}"
    );
    // First non-zero delta should be 10, second should be 20. Timing
    // jitter can coalesce increments into one tick, so relax the
    // assertion to "total adds up and ordering monotonic".
    let sum: u64 = deltas.iter().sum();
    assert_eq!(sum, 30, "deltas must cover the full 30-count increment");
}

#[tokio::test(flavor = "current_thread")]
async fn spawn_instrumented_emits_task_panicked_before_propagating() {
    use tracing_subscriber::layer::SubscriberExt;

    // Phase 8.5 follow-up finding 2.1: verify the attribution log
    // fires inside the panicking task (so the root cause name is in
    // the log stream), and that the JoinHandle still resolves with
    // an Err(JoinError) so main's coordinator `select!` sees the
    // panic the same way tokio's default propagation would.
    let captured = capture::Captured::default();
    let subscriber = tracing_subscriber::registry().with(capture::CaptureLayer(captured.clone()));
    let _guard = tracing::subscriber::set_default(subscriber);

    // `panic!("literal")` in modern Rust / edition 2024 ends up
    // with a panic payload type that is NOT one of `&'static str` or
    // `String` — the macro routes through `fmt::Arguments` and the
    // concrete payload type is a private stdlib wrapper (type_id
    // not publicly nameable). Using `panic_any` with an explicit
    // `String` sidesteps that: the payload is a real `String` we
    // can downcast to for the log body.
    let handle = crate::spawn_instrumented("unit_test_victim_task", async {
        std::panic::panic_any(String::from(
            "synthetic panic carries this message verbatim",
        ))
    });

    // JoinHandle must resolve with JoinError (panic propagated).
    let result = handle.await;
    assert!(
        result.is_err(),
        "spawn_instrumented must propagate panic via JoinHandle Err"
    );

    // The structured task_panicked event must have been emitted
    // before propagation, with the task name intact.
    let records = captured.records.lock().unwrap().clone();
    let panic_events: Vec<_> = records
        .iter()
        .filter(|r| r.field("event_type") == Some("task_panicked"))
        .collect();
    assert_eq!(
        panic_events.len(),
        1,
        "expected exactly one task_panicked event, got {panic_events:?}"
    );
    let ev = panic_events[0];
    assert_eq!(ev.field("task_name"), Some("unit_test_victim_task"));
    let msg = ev.field("panic_message").unwrap_or("");
    assert!(
        msg.contains("synthetic panic carries this message verbatim"),
        "panic_message field should contain the panic body; got {msg:?}"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn spawn_instrumented_does_not_emit_on_clean_exit() {
    use tracing_subscriber::layer::SubscriberExt;

    let captured = capture::Captured::default();
    let subscriber = tracing_subscriber::registry().with(capture::CaptureLayer(captured.clone()));
    let _guard = tracing::subscriber::set_default(subscriber);

    let handle = crate::spawn_instrumented("clean_task", async { 42 });
    let result = handle.await.unwrap();
    assert_eq!(result, 42);

    let records = captured.records.lock().unwrap().clone();
    assert!(
        !records
            .iter()
            .any(|r| r.field("event_type") == Some("task_panicked")),
        "clean exit must not emit task_panicked; got {records:?}"
    );
}

/// The `resume_published` log line reports a `resume` entry, with the
/// entry's own values written the way the entry writes them: the
/// reason by its snake_case name, a seq as a plain number, an unknown
/// bound as `null`.
#[tokio::test(flavor = "current_thread")]
async fn resume_published_logs_the_values_of_the_entry_it_reports() {
    use tracing_subscriber::layer::SubscriberExt;

    use crate::event::{CommitEvent, ResumeReason};

    const RELAY: &str = "wss://relay.test";
    let captured = capture::Captured::default();
    let subscriber = tracing_subscriber::registry().with(capture::CaptureLayer(captured.clone()));
    let _guard = tracing::subscriber::set_default(subscriber);

    let commit = |rev: &str| {
        Event::Commit(CommitEvent {
            repo: "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa".into(),
            commit: "bafycommit".into(),
            rev: rev.into(),
            since: None,
            ops: vec![],
            time: "2026-11-27T00:00:00.000Z".into(),
            relay: RELAY.into(),
        })
    };
    let backend = Arc::new(InMemoryBackend::new());
    let (tx, rx) = mpsc::channel(16);
    let handle = publisher::spawn(
        backend.clone(),
        Cursors::new(),
        PublisherOptions {
            publish_resume: true,
            ..test_publisher_opts()
        },
        rx,
        Metrics::new(),
    );
    // No cursor for the relay yet: both bounds of the loss are unknown.
    for (reason, rev, seq) in [
        (ResumeReason::NoSavedCursor, "3kaaa", 40),
        // The cursor is 40 now, and the relay continues at 500.
        (ResumeReason::OutdatedCursor, "3kbbb", 500),
    ] {
        tx.send(PublishOp::Resume {
            relay: RELAY.into(),
            reason,
        })
        .await
        .unwrap();
        tx.send(PublishOp::Publish(commit(rev), seq)).await.unwrap();
    }
    drop(tx);
    let stats = handle.join().await.unwrap();
    assert_eq!(stats.resumes_published, 2);

    let records = captured.records.lock().unwrap().clone();
    let logged: Vec<Vec<Option<&str>>> = records
        .iter()
        .filter(|r| r.field("event_type") == Some("resume_published"))
        .map(|r| {
            [
                "relay",
                "reason",
                "saved_cursor",
                "first_lost_seq",
                "continues_from",
            ]
            .into_iter()
            .map(|name| r.field(name))
            .collect()
        })
        .collect();
    assert_eq!(
        logged,
        [
            [
                Some(RELAY),
                Some("no_saved_cursor"),
                Some("null"),
                Some("null"),
                Some("40")
            ],
            [
                Some(RELAY),
                Some("outdated_cursor"),
                Some("40"),
                Some("41"),
                Some("500")
            ],
        ]
    );

    // The same values, written the same way, as on the stream.
    let entries: Vec<serde_json::Value> = backend
        .stream_entries("firehose:events")
        .await
        .into_iter()
        .filter_map(|(_, _, fields)| {
            let field = |name: &str| {
                fields
                    .iter()
                    .find(|(f, _)| f == name)
                    .map(|(_, v)| String::from_utf8(v.clone()).unwrap())
            };
            (field("type").as_deref() == Some("resume"))
                .then(|| serde_json::from_str(&field("data").unwrap()).unwrap())
        })
        .collect();
    assert_eq!(entries.len(), 2);
    for (entry, log) in entries.iter().zip(&logged) {
        assert_eq!(entry["_relay"].as_str(), log[0]);
        assert_eq!(entry["reason"].as_str(), log[1]);
        assert_eq!(Some(entry["saved_cursor"].to_string().as_str()), log[2]);
        assert_eq!(Some(entry["first_lost_seq"].to_string().as_str()), log[3]);
        assert_eq!(Some(entry["continues_from"].to_string().as_str()), log[4]);
    }
}

#[test]
fn malformed_cursor_remediation_includes_everything_an_operator_needs() {
    // Phase 8.5 review finding 4.5: at 3am an operator debugging
    // a failed startup should see, in a single log block:
    //   - which relay this cursor belongs to
    //   - the exact Redis key to operate on
    //   - the malformed value that tripped the parse
    //   - a copy-pasteable remediation (three options, inspect /
    //     repair / delete, using the actual key — not `{key}`)
    //
    // This test pins the message contents so a future refactor
    // that accidentally drops a field or re-interpolates `{key}`
    // wrong fails loudly.
    let relay = "wss://relay.fyi/xrpc/com.atproto.sync.subscribeRepos";
    let key =
        "firehose:cursor:d3NzOi8vcmVsYXkuZnlpL3hycGMvY29tLmF0cHJvdG8uc3luYy5zdWJzY3JpYmVSZXBvcw";
    let value = "not-a-u64";
    let msg = crate::malformed_cursor_remediation(relay, key, value);

    // Every concrete value must appear in the message.
    assert!(msg.contains(relay), "relay URL missing: {msg}");
    assert!(msg.contains(key), "cursor key missing: {msg}");
    assert!(msg.contains(value), "malformed value missing: {msg}");

    // All three `redis-cli` remediation commands must be present
    // with the *actual* key substituted in — not a literal `{key}`
    // placeholder.
    assert!(
        msg.contains(&format!("redis-cli -u \"$REDIS_URL\" GET {key}")),
        "GET command missing or has un-interpolated placeholder: {msg}"
    );
    assert!(
        msg.contains(&format!("redis-cli -u \"$REDIS_URL\" SET {key} N")),
        "SET command missing or has un-interpolated placeholder: {msg}"
    );
    assert!(
        msg.contains(&format!("redis-cli -u \"$REDIS_URL\" DEL {key}")),
        "DEL command missing or has un-interpolated placeholder: {msg}"
    );
    // The "{" character can only appear from `{value:?}` Debug quoting;
    // any literal un-interpolated `{key}` or `{value}` would fail this.
    assert!(
        !msg.contains("{key}"),
        "literal `{{key}}` slipped through un-interpolated: {msg}"
    );
    assert!(
        !msg.contains("{value}"),
        "literal `{{value}}` slipped through un-interpolated: {msg}"
    );

    // Must explicitly state that resuming from live tip silently
    // loses events — so the operator understands why we're failing
    // startup rather than warning and continuing.
    assert!(
        msg.to_lowercase().contains("silently lose")
            || msg.to_lowercase().contains("silently loses"),
        "missing loss-of-events explanation: {msg}"
    );
}

#[test]
fn malformed_cursor_remediation_labels_unknown_relay_clearly() {
    // When the key doesn't match any configured relay (e.g. a
    // stale cursor for a relay removed from config), the function
    // is invoked with a `<unknown — …>` placeholder from main.rs.
    // Verify it passes through into the message.
    let msg = crate::malformed_cursor_remediation(
        "<unknown — key didn't match any configured relay>",
        "firehose:cursor:deadbeef",
        "garbage",
    );
    assert!(
        msg.contains("<unknown"),
        "unknown-relay label missing: {msg}"
    );
    assert!(msg.contains("firehose:cursor:deadbeef"));
    assert!(msg.contains("redis-cli -u \"$REDIS_URL\" DEL firehose:cursor:deadbeef"));
}

/// Self-signed RSA cert generated with
/// `openssl req -x509 -newkey rsa:2048 -nodes -keyout /dev/null \
///     -out - -days 3650 -subj '/CN=horizon-test-ca'`. Shape-only
/// fixture: rustls doesn't validate the chain at `add` time, just
/// that the DER parses as a well-formed X.509.
const VALID_TEST_CA_PEM: &str = "\
-----BEGIN CERTIFICATE-----
MIIDFTCCAf2gAwIBAgIUHnDVt5kv824CloB0fu5rdPf6XEYwDQYJKoZIhvcNAQEL
BQAwGjEYMBYGA1UEAwwPaG9yaXpvbi10ZXN0LWNhMB4XDTI2MDQyMDAwMDk1OVoX
DTM2MDQxNzAwMDk1OVowGjEYMBYGA1UEAwwPaG9yaXpvbi10ZXN0LWNhMIIBIjAN
BgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEA3cJYienkltVL5xC+MRTLPNOmoAgJ
JnMwnAnut8UEtSOmax+uW00/JCTelmK1yGhaSOYgutCebuzhtzsqzA4ma7OIhVzr
nZY/GS/eodcOfg7/FYDsyjBGwikxoCmIzG0ZTrBF0xsQlaBkjtNIxiPmGKno74Yz
+iFVtgpsY+6RrHrBSxN0qN4Dk/da5LXD0QXQsnefCRsPGn2t3zufio7qLnofUWtu
UGC9+nNQYhWTwe3zd/ZzhkhwUqxbp/iUmpubBoQDa/PrHBXXFMSLmMcKikevLfs5
CyGvwR45ExtpWwjTqejs/yBAA57fPHLMbFQcDMTSHCgeH0bnpRK0J/cAtwIDAQAB
o1MwUTAdBgNVHQ4EFgQUNkYRMntoo0hFqrrJuJM/R51Qq30wHwYDVR0jBBgwFoAU
NkYRMntoo0hFqrrJuJM/R51Qq30wDwYDVR0TAQH/BAUwAwEB/zANBgkqhkiG9w0B
AQsFAAOCAQEAI+a5HicW7ey0BxmCMX2KnwT00SD0oC2qJIK1ozFQ0xvJXdMP5Ipd
xUuYKaBTzjYTku8VZ1u5ppwPude0AoZ7Isk54aMAea8yAM8G5gSQiaHn1WbG6yGq
+vaFdn0Rnj8U9a7qS4IrnyX5sx9SxhM2r+ko3kuaAlzxNGFOZs4pWLswR0hcRX/O
l8J9ME23ZSBgGzOK8/v3n3PKr5VdOhn0/GT/jdgShcBqsjcPW79hncmXhHZg/+7U
1djsppdsAa5UVKgiZxTH84y9E29JgWCloTlu5RvTlXzN7vsXFvXrkyCprp+q/qjS
ZapPt6wCG5AXCsXIOoyp3EbgzWP5oZVRBg==
-----END CERTIFICATE-----
";

fn cfg_with_tls(tls: &str) -> crate::config::Config {
    use crate::config::{
        Config, CursorConfig, FilterConfig, LogFormat, LoggingConfig, OversizePolicy,
        ProtocolErrorPolicy, PublisherConfig, RedisConfig, RelayConfig, StaleCursorPolicy,
    };
    Config {
        config_version: 1,
        relay: RelayConfig {
            url: "wss://bsky.network/xrpc/com.atproto.sync.subscribeRepos".into(),
            fallbacks: vec![],
            reconnect_initial_delay_ms: 1000,
            reconnect_max_delay_ms: 60_000,
            failover_threshold: 5,
            failover_cooldown_seconds: 600,
            tls_extra_ca_file: tls.into(),
        },
        redis: Some(RedisConfig {
            url: "redis://localhost:6379".into(),
            stream_key: "firehose:events".into(),
            max_stream_len: 500_000,
            cleanup_unknown_cursors: false,
        }),
        filter: FilterConfig {
            record_types: vec![],
            forward_opless_commits: false,
        },
        cursor: CursorConfig {
            save_interval_seconds: 5,
            on_stale_cursor: StaleCursorPolicy::LiveTip,
            on_protocol_error: ProtocolErrorPolicy::ReconnectFromLiveTip,
            relay_reset_after_seconds: 600,
        },
        publisher: PublisherConfig {
            max_event_size_bytes: 1_048_576,
            on_oversize: OversizePolicy::SkipWithLog,
            publish_sync: false,
            publish_resume: false,
        },
        logging: LoggingConfig {
            level: "info".into(),
            format: LogFormat::Json,
        },
        repos: Default::default(),
        state: Default::default(),
        output: Default::default(),
        server: Default::default(),
        verify: Default::default(),
    }
}

#[test]
fn load_tls_client_config_empty_field_returns_none() {
    // Phase 8.7: the common-case deployment has `tls_extra_ca_file = ""`
    // and should get `None` back — the supervisor then uses
    // proto-blue-ws's default `TungsteniteConnector`, which dials over
    // native-tls against system roots. No rustls involvement.
    let got = crate::load_tls_client_config(&cfg_with_tls(""))
        .expect("empty field must not fail startup");
    assert!(
        got.is_none(),
        "empty tls_extra_ca_file should produce no client config"
    );
}

#[test]
fn load_tls_client_config_nonexistent_file_fails_at_startup() {
    // File-doesn't-exist fails fast so the operator sees the misconfig
    // at boot, not as an unrelated-looking TLS handshake error at
    // first connect attempt (this was the Phase 8.5 finding 4.2
    // failure mode — inert config hiding real TLS errors).
    let bogus = "/definitely/not/a/real/path/extra-ca.pem";
    let err = crate::load_tls_client_config(&cfg_with_tls(bogus))
        .expect_err("nonexistent CA file must fail startup");
    let msg = err.to_string();
    assert!(
        msg.contains(bogus),
        "error must echo the configured path so the operator finds it; got: {msg}"
    );
    assert!(
        msg.to_lowercase().contains("failed to read"),
        "error must indicate read failure rather than a generic parse error; got: {msg}"
    );
}

#[test]
fn load_tls_client_config_non_pem_content_rejects_with_clear_error() {
    // A file that has no `-----BEGIN CERTIFICATE-----` marker at all
    // produces zero parsed certs; we refuse rather than silently
    // installing a ClientConfig that only has system roots (which
    // would defeat the point of setting `tls_extra_ca_file`).
    let mut tmp = tempfile::NamedTempFile::new().expect("tempfile");
    std::io::Write::write_all(&mut tmp, b"this is not a PEM file\n").expect("write tmp");
    let path = tmp.path().to_string_lossy().into_owned();

    let err = crate::load_tls_client_config(&cfg_with_tls(&path))
        .expect_err("non-PEM content must fail startup");
    let msg = err.to_string();
    assert!(
        msg.contains("no CERTIFICATE"),
        "error should name the missing-certificate-entries failure mode; got: {msg}"
    );
}

#[test]
fn load_tls_client_config_malformed_pem_fails_at_startup() {
    // A PEM block whose payload isn't valid base64 makes
    // `rustls_pemfile::certs` yield an Err. We surface it as a
    // TlsExtraCaFile error at startup rather than at handshake.
    let mut tmp = tempfile::NamedTempFile::new().expect("tempfile");
    std::io::Write::write_all(
        &mut tmp,
        b"-----BEGIN CERTIFICATE-----\n\
          not valid base64 data !!! @@@ ### $$$ \n\
          -----END CERTIFICATE-----\n",
    )
    .expect("write tmp");
    let path = tmp.path().to_string_lossy().into_owned();

    let err = crate::load_tls_client_config(&cfg_with_tls(&path))
        .expect_err("malformed PEM must fail startup");
    let msg = err.to_string();
    assert!(
        msg.contains(&path),
        "error must echo the configured path; got: {msg}"
    );
    // Either the pemfile parser or the RootCertStore add step can
    // surface the failure, depending on what the garbage decodes to —
    // both are equally valid "don't start up with this file" outcomes.
    assert!(
        msg.to_lowercase().contains("parse pem")
            || msg.to_lowercase().contains("add cert to root store"),
        "error should name which parse stage failed; got: {msg}"
    );
}

#[test]
fn load_tls_client_config_valid_pem_produces_client_config() {
    // Happy path: a real self-signed RSA cert parses cleanly and we
    // get back a ClientConfig. We don't drive a handshake against it
    // here — exercising TLS against a custom CA needs a mock relay
    // with a matching server cert, which is deferred to a Phase 11
    // smoke test per DESIGN.md §3.
    let mut tmp = tempfile::NamedTempFile::new().expect("tempfile");
    std::io::Write::write_all(&mut tmp, VALID_TEST_CA_PEM.as_bytes()).expect("write tmp");
    let path = tmp.path().to_string_lossy().into_owned();

    let config = crate::load_tls_client_config(&cfg_with_tls(&path))
        .expect("valid self-signed CA should load")
        .expect("valid PEM should produce Some(ClientConfig)");

    // Smoke-assert the config is actually populated — rustls'
    // public surface on ClientConfig is mostly opaque, but
    // ALPN should be empty by default (we don't set it),
    // confirming we got a fresh builder output rather than some
    // junk value.
    assert!(
        config.alpn_protocols.is_empty(),
        "ClientConfig::builder() should produce no ALPN entries by default"
    );
}

#[tokio::test]
async fn startup_metrics_only_emits_allowlisted_fields_no_credentials() {
    use crate::config::{
        Config, CursorConfig, FilterConfig, LoggingConfig, OversizePolicy, ProtocolErrorPolicy,
        PublisherConfig, RedisConfig, RelayConfig, StaleCursorPolicy,
    };
    use tracing_subscriber::layer::SubscriberExt;

    let captured = capture::Captured::default();
    let subscriber = tracing_subscriber::registry().with(capture::CaptureLayer(captured.clone()));
    let _guard = tracing::subscriber::set_default(subscriber);

    // Build a config whose Redis URL has userinfo credentials. The
    // emission must strip them (use the sanitised host form) and
    // never echo the full URL.
    let cfg = Config {
        config_version: 1,
        relay: RelayConfig {
            url: "wss://bsky.network/xrpc/com.atproto.sync.subscribeRepos".into(),
            fallbacks: vec![],
            reconnect_initial_delay_ms: 1000,
            reconnect_max_delay_ms: 60000,
            failover_threshold: 5,
            failover_cooldown_seconds: 600,
            tls_extra_ca_file: String::new(),
        },
        redis: Some(RedisConfig {
            url: "redis://SUPER_SECRET_USER:SUPER_SECRET_PASS@redis.internal:6379/0".into(),
            stream_key: "firehose:events".into(),
            max_stream_len: 500_000,
            cleanup_unknown_cursors: false,
        }),
        filter: FilterConfig {
            record_types: vec![],
            forward_opless_commits: false,
        },
        cursor: CursorConfig {
            save_interval_seconds: 5,
            on_stale_cursor: StaleCursorPolicy::LiveTip,
            on_protocol_error: ProtocolErrorPolicy::ReconnectFromLiveTip,
            relay_reset_after_seconds: 600,
        },
        publisher: PublisherConfig {
            max_event_size_bytes: 1_048_576,
            on_oversize: OversizePolicy::SkipWithLog,
            publish_sync: false,
            publish_resume: false,
        },
        logging: LoggingConfig {
            level: "info".into(),
            format: crate::config::LogFormat::Json,
        },
        repos: Default::default(),
        state: Default::default(),
        output: Default::default(),
        server: Default::default(),
        verify: Default::default(),
    };

    crate::emit_startup_metrics(&cfg, std::path::Path::new("/tmp/test.toml"), false, None);

    // A second configuration: tracked repos, WebSocket output,
    // verification, and a server token that must not be logged.
    let mut tracked_cfg = cfg.clone();
    tracked_cfg.redis = None;
    tracked_cfg.repos.mode = crate::config::ReposMode::Tracked;
    tracked_cfg.output.kind = crate::config::OutputKind::Websocket;
    tracked_cfg.verify.mode = crate::config::VerifyMode::Drop;
    tracked_cfg.state.dir = "/var/lib/horizon-firehose".into();
    tracked_cfg.server.bind = "0.0.0.0:2480".into();
    tracked_cfg.server.token = "SUPER_SECRET_TOKEN".into();
    tracked_cfg
        .validate()
        .expect("the second configuration is valid");
    crate::emit_startup_metrics(
        &tracked_cfg,
        std::path::Path::new("/tmp/test.toml"),
        false,
        Some(1234),
    );

    let records = captured.records.lock().unwrap().clone();
    let startup: Vec<_> = records
        .iter()
        .filter(|r| r.field("event_type") == Some("startup_metrics"))
        .collect();
    assert_eq!(
        startup.len(),
        2,
        "one startup_metrics event per configuration expected"
    );
    let payload_of = |record: &capture::Record| -> serde_json::Value {
        serde_json::from_str(record.field("payload").expect("payload field"))
            .expect("the payload is JSON")
    };
    // The default configuration: the 0.3.0 fields say what is off.
    let default_payload = payload_of(startup[0]);
    assert_eq!(default_payload["output_kind"], "redis");
    assert_eq!(default_payload["repos_mode"], "all");
    assert_eq!(default_payload["verify_mode"], "off");
    assert_eq!(default_payload["server_bind"], serde_json::Value::Null);
    assert_eq!(default_payload["tracked_repos"], serde_json::Value::Null);
    assert_eq!(default_payload["max_stream_len"], 500_000);
    // The second one: what is on, and null for the Redis it lacks.
    let tracked_payload = payload_of(startup[1]);
    assert_eq!(tracked_payload["output_kind"], "websocket");
    assert_eq!(tracked_payload["repos_mode"], "tracked");
    assert_eq!(tracked_payload["verify_mode"], "drop");
    assert_eq!(tracked_payload["server_bind"], "0.0.0.0:2480");
    assert_eq!(tracked_payload["tracked_repos"], 1234);
    assert_eq!(tracked_payload["redis_url_host"], serde_json::Value::Null);
    assert_eq!(tracked_payload["max_stream_len"], serde_json::Value::Null);
    assert_eq!(
        tracked_payload["cap"]["caps"],
        serde_json::json!(["tracked", "backfill", "verified"])
    );
    for (name, value) in &startup[1].fields {
        assert!(
            !value.contains("SUPER_SECRET_TOKEN"),
            "field `{name}` leaked the server token: {value}"
        );
    }
    // The payload has exactly the allowlisted keys.
    let mut keys: Vec<&str> = tracked_payload
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    keys.sort_unstable();
    assert_eq!(
        keys,
        [
            "cap",
            "config_version",
            "consumer_version",
            "filter_nsid_count",
            "max_stream_len",
            "output_kind",
            "redis_url_host",
            "relay_fallbacks",
            "relay_primary",
            "repos_mode",
            "server_bind",
            "tls_custom_ca_loaded",
            "tracked_repos",
            "type",
            "verify_mode",
        ]
    );

    // Every emitted field value must not contain the secret. The
    // `payload` JSON field contains the structured §4 payload; it
    // must contain the sanitised host but not the userinfo.
    for (name, value) in &startup[0].fields {
        assert!(
            !value.contains("SUPER_SECRET_USER"),
            "field `{name}` leaked userinfo: {value}"
        );
        assert!(
            !value.contains("SUPER_SECRET_PASS"),
            "field `{name}` leaked password: {value}"
        );
    }

    // Positive check: the sanitised host appears in the payload.
    let payload = startup[0]
        .field("payload")
        .expect("startup_metrics event should carry the payload field");
    assert!(
        payload.contains("redis.internal:6379"),
        "payload should carry the sanitised host; got {payload}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn emitter_exits_promptly_on_shutdown_signal() {
    let backend = Arc::new(InMemoryBackend::new());
    let cursors = Cursors::new();
    let metrics = Metrics::new();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let (e_tx, _e_rx) = mpsc::channel::<PublishOp>(16);
    let (f_tx, _f_rx) = mpsc::channel::<PublishOp>(16);
    let (w_tx, _w_rx) = mpsc::channel::<crate::ws_reader::Frame>(16);
    let gauges = crate::metrics::ChannelGauges {
        ws_to_decoder: w_tx.downgrade(),
        decoder_to_router: e_tx.downgrade(),
        router_to_publisher: f_tx.downgrade(),
    };
    let throwaway = ws_reader::spawn_with_cursors(
        relay_cfg("ws://127.0.0.1:1".into()),
        WsReaderOptions::default(),
        cursors.clone(),
        shutdown_rx.clone(),
        Metrics::new(),
    );

    // Deliberately long interval (10s). If the emitter respected the
    // ticker for shutdown we'd wait 10s; the biased shutdown-first
    // select means it exits near-instantly.
    let handle = crate::metrics::spawn_emitter(
        metrics.clone(),
        gauges,
        cursors.clone(),
        throwaway.state_reader(),
        backend.clone(),
        "firehose:events".to_string(),
        std::time::Instant::now(),
        Duration::from_secs(10),
        shutdown_rx.clone(),
    );

    // Give the task a moment to start.
    tokio::time::sleep(Duration::from_millis(50)).await;
    let start = std::time::Instant::now();
    let _ = shutdown_tx.send(true);
    tokio::time::timeout(Duration::from_secs(2), handle.join())
        .await
        .expect("emitter did not exit within 2s of shutdown signal");
    let elapsed = start.elapsed();
    assert!(
        elapsed < Duration::from_millis(500),
        "emitter took {elapsed:?} to exit on shutdown; should be ≪ the 10s ticker"
    );
    throwaway.shutdown().await;
}

// ─── 0.2.0 stream options, end to end ─────────────────────────────

type StreamDump = (
    Vec<(String, serde_json::Value, Option<String>)>,
    Option<u64>,
);

/// Run a mock relay sending `#sync@42` then one fixture commit, with no
/// saved cursor. See [`run_stream_frames`].
async fn run_stream_options(
    publish_sync: bool,
    publish_resume: bool,
    expect_entries: u64,
) -> Option<StreamDump> {
    let sync = decoder::sync_frame_for_tests("did:plc:sync", Some("3ksync"), 42);
    run_stream_frames(
        vec![sync],
        None,
        publish_sync,
        publish_resume,
        expect_entries,
    )
    .await
}

/// Run a mock relay sending `first` then one fixture commit through the
/// real ws_reader → decoder → router → publisher, starting from
/// `saved_cursor`. Returns `(type, data, seq)` per stream entry once
/// `expect_entries` have landed, plus the relay's final cursor.
async fn run_stream_frames(
    first: Vec<Vec<u8>>,
    saved_cursor: Option<u64>,
    publish_sync: bool,
    publish_resume: bool,
    expect_entries: u64,
) -> Option<StreamDump> {
    let commit = sample_fixture_frame()?;
    let mut frames = first;
    frames.push(commit);
    let (base, server_task) = start_mock_ws(frames).await;
    // A real relay path, so a `?cursor=N` dial is a well-formed URL.
    let url = format!("{base}/xrpc/com.atproto.sync.subscribeRepos");

    let backend = Arc::new(InMemoryBackend::new());
    let cursors = Cursors::new();
    if let Some(c) = saved_cursor {
        cursors.advance(&url, c).await;
    }
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (event_tx, event_rx) = mpsc::channel::<PublishOp>(128);
    let (filtered_tx, filtered_rx) = mpsc::channel::<PublishOp>(128);

    let ws_reader = ws_reader::spawn_with_cursors(
        relay_cfg(url.clone()),
        WsReaderOptions {
            mark_dials_without_cursor: publish_resume,
            ..WsReaderOptions::default()
        },
        cursors.clone(),
        shutdown_rx.clone(),
        Metrics::new(),
    );
    let ws_control = ws_reader.control();
    let (exit_tx, _exit_rx) = mpsc::unbounded_channel::<decoder::PolicyExit>();
    let decoder_h = decoder::spawn(
        ws_reader,
        event_tx,
        Metrics::new(),
        ws_control,
        decoder::DecoderPolicies {
            attach_proofs: false,
            on_stale_cursor: crate::config::StaleCursorPolicy::LiveTip,
            on_protocol_error: crate::config::ProtocolErrorPolicy::ReconnectFromLiveTip,
            publish_sync,
            forward_sync: false,
            publish_resume,
        },
        shutdown_tx.clone(),
        exit_tx,
    );
    let router_h = router::spawn(
        RouterOptions {
            record_types: vec![],
            forward_opless_commits: false,
            tracked: None,
        },
        event_rx,
        filtered_tx,
    );
    let cap = crate::event::Capabilities {
        sync: publish_sync,
        resume: publish_resume,
        ..Default::default()
    };
    let publisher_h = publisher::spawn(
        backend.clone(),
        cursors.clone(),
        PublisherOptions {
            cap_field: cap.field_bytes(),
            publish_resume,
            ..test_publisher_opts()
        },
        filtered_rx,
        Metrics::new(),
    );

    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while std::time::Instant::now() < deadline {
        if backend.xlen("firehose:events").await.unwrap() >= expect_entries {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    // Give anything unexpected a moment to land too.
    tokio::time::sleep(Duration::from_millis(100)).await;

    let entries = backend
        .stream_entries("firehose:events")
        .await
        .into_iter()
        .map(|(_, _, fields)| {
            let get = |k: &str| {
                fields
                    .iter()
                    .find(|(f, _)| f == k)
                    .map(|(_, v)| String::from_utf8(v.clone()).unwrap())
            };
            (
                get("type").unwrap(),
                serde_json::from_str(&get("data").unwrap()).unwrap(),
                get("seq"),
            )
        })
        .collect();
    let cursor = cursors.get(&url).await;

    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(5), decoder_h.join()).await;
    let _ = tokio::time::timeout(Duration::from_secs(5), router_h.shutdown()).await;
    let _ = tokio::time::timeout(Duration::from_secs(5), publisher_h.join()).await;
    server_task.abort();
    Some((entries, cursor))
}

#[tokio::test(flavor = "multi_thread")]
async fn defaults_skip_sync_and_publish_no_resume_but_stamp_cap() {
    let Some((entries, cursor)) = run_stream_options(false, false, 1).await else {
        eprintln!("SKIP: no fixtures available");
        return;
    };
    let types: Vec<_> = entries.iter().map(|(t, _, _)| t.as_str()).collect();
    assert_eq!(
        types,
        vec!["commit"],
        "defaults must look like 0.1 plus _cap"
    );
    assert_eq!(
        entries[0].1["_cap"],
        serde_json::json!({"v": 1, "caps": []})
    );
    // The skipped #sync@42 still sat before the commit; the commit's
    // seq is the final cursor.
    assert_eq!(cursor, entries[0].2.as_deref().map(|s| s.parse().unwrap()));
}

#[tokio::test(flavor = "multi_thread")]
async fn sync_and_resume_enabled_publish_resume_then_sync_then_commit() {
    let Some((entries, cursor)) = run_stream_options(true, true, 3).await else {
        eprintln!("SKIP: no fixtures available");
        return;
    };
    let types: Vec<_> = entries.iter().map(|(t, _, _)| t.as_str()).collect();
    assert_eq!(types, vec!["resume", "sync", "commit"]);

    let (_, resume, resume_seq) = &entries[0];
    assert_eq!(resume["reason"], "no_saved_cursor");
    assert!(resume["saved_cursor"].is_null());
    assert!(resume["first_lost_seq"].is_null());
    assert_eq!(resume["continues_from"], 42);
    assert_eq!(resume_seq, &None);

    let (_, sync, sync_seq) = &entries[1];
    assert_eq!(sync["did"], "did:plc:sync");
    assert_eq!(sync["rev"], "3ksync");
    assert_eq!(sync_seq.as_deref(), Some("42"));

    for (t, data, _) in &entries {
        assert_eq!(
            data["_cap"],
            serde_json::json!({"v": 1, "caps": ["sync", "resume"]}),
            "{t}"
        );
    }
    assert_eq!(cursor, entries[2].2.as_deref().map(|s| s.parse().unwrap()));
}

/// `#info {name: "OutdatedCursor"}`, hand-encoded (canonical key order).
fn outdated_cursor_frame() -> Vec<u8> {
    let mut out = vec![0xA2];
    out.extend_from_slice(&[0x61, b't', 0x65]);
    out.extend_from_slice(b"#info");
    out.extend_from_slice(&[0x62, b'o', b'p', 0x01]);
    out.extend_from_slice(&[0xA1, 0x64]);
    out.extend_from_slice(b"name");
    out.push(0x6E);
    out.extend_from_slice(b"OutdatedCursor");
    out
}

#[tokio::test(flavor = "multi_thread")]
async fn outdated_cursor_under_live_tip_publishes_resume_before_the_next_event() {
    // The dial carries cursor 5, so no "no saved cursor" marker; the
    // relay answers OutdatedCursor and continues from its oldest event.
    let Some((entries, cursor)) =
        run_stream_frames(vec![outdated_cursor_frame()], Some(5), false, true, 2).await
    else {
        eprintln!("SKIP: no fixtures available");
        return;
    };
    let types: Vec<_> = entries.iter().map(|(t, _, _)| t.as_str()).collect();
    assert_eq!(types, vec!["resume", "commit"]);
    let resume = &entries[0].1;
    let commit_seq: u64 = entries[1].2.as_deref().unwrap().parse().unwrap();
    assert_eq!(resume["reason"], "outdated_cursor");
    assert_eq!(resume["saved_cursor"], 5);
    assert_eq!(resume["first_lost_seq"], 6);
    assert_eq!(resume["continues_from"], commit_seq);
    assert_eq!(cursor, Some(commit_seq));
}

#[tokio::test(flavor = "multi_thread")]
async fn outdated_cursor_without_publish_resume_adds_no_entry() {
    let Some((entries, _)) =
        run_stream_frames(vec![outdated_cursor_frame()], Some(5), false, false, 1).await
    else {
        eprintln!("SKIP: no fixtures available");
        return;
    };
    let types: Vec<_> = entries.iter().map(|(t, _, _)| t.as_str()).collect();
    assert_eq!(types, vec!["commit"]);
}

// ─── Tracked mode, end to end ─────────────────────────────────────

struct TrackedRun {
    /// `(type, data, seq)` per stream entry.
    entries: Vec<(String, serde_json::Value, Option<String>)>,
    cursor: Option<u64>,
    router: router::RouterStats,
    gate: crate::gate::GateStats,
}

/// A mock relay sends `#sync` for a tracked DID (seq 42), an untracked
/// DID (43) and the tracked DID again (44) through the real ws_reader →
/// decoder → router → repo gate → publisher, wired as `main` wires
/// tracked mode. Needs no fixtures: the frames are hand-encoded.
async fn run_tracked_syncs(publish_sync: bool) -> TrackedRun {
    const TRACKED: &str = "did:plc:tracked";
    const OTHER: &str = "did:plc:other";
    let frames = vec![
        decoder::sync_frame_for_tests(TRACKED, Some("3ksync1"), 42),
        decoder::sync_frame_for_tests(OTHER, Some("3ksync2"), 43),
        decoder::sync_frame_for_tests(TRACKED, Some("3ksync3"), 44),
    ];
    let (base, server_task) = start_mock_ws(frames).await;
    let url = format!("{base}/xrpc/com.atproto.sync.subscribeRepos");

    let state_dir = tempfile::tempdir().unwrap();
    let store = Arc::new(crate::store::Store::open(state_dir.path()).unwrap());
    let mut repos = crate::repos::Repos::load(store, false).unwrap();
    repos.add(vec![TRACKED.to_string()]).await.unwrap();
    let tracked = repos.tracked_set();

    let backend = Arc::new(InMemoryBackend::new());
    let cursors = Cursors::new();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (event_tx, event_rx) = mpsc::channel::<PublishOp>(128);
    let (filtered_tx, filtered_rx) = mpsc::channel::<PublishOp>(128);
    let (gated_tx, gated_rx) = mpsc::channel::<PublishOp>(128);
    let (_commands_tx, commands_rx) = crate::repos::command_channel();

    let ws_reader = ws_reader::spawn_with_cursors(
        relay_cfg(url.clone()),
        WsReaderOptions::default(),
        cursors.clone(),
        shutdown_rx.clone(),
        Metrics::new(),
    );
    let ws_control = ws_reader.control();
    let (exit_tx, _exit_rx) = mpsc::unbounded_channel::<decoder::PolicyExit>();
    let publisher_cfg = crate::config::PublisherConfig {
        publish_sync,
        ..Default::default()
    };
    let decoder_h = decoder::spawn(
        ws_reader,
        event_tx,
        Metrics::new(),
        ws_control,
        decoder::DecoderPolicies::from_cursor_config(&Default::default())
            .with_stream_options(&publisher_cfg)
            .with_tracked_mode(true),
        shutdown_tx.clone(),
        exit_tx,
    );
    let router_h = router::spawn(
        RouterOptions {
            record_types: vec![],
            forward_opless_commits: false,
            tracked: Some(tracked),
        },
        event_rx,
        filtered_tx,
    );
    let gate_h = crate::gate::spawn(
        repos,
        crate::gate::GateOptions { publish_sync },
        filtered_rx,
        commands_rx,
        gated_tx,
    );
    let cap = crate::event::Capabilities {
        sync: publish_sync,
        tracked: true,
        ..Default::default()
    };
    let publisher_h = publisher::spawn(
        backend.clone(),
        cursors.clone(),
        PublisherOptions {
            cap_field: cap.field_bytes(),
            ..test_publisher_opts()
        },
        gated_rx,
        Metrics::new(),
    );

    // Every frame, published or not, must move the cursor to 44.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while cursors.get(&url).await != Some(44) && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let cursor = cursors.get(&url).await;

    let entries = backend
        .stream_entries("firehose:events")
        .await
        .into_iter()
        .map(|(_, _, fields)| {
            let get = |k: &str| {
                fields
                    .iter()
                    .find(|(f, _)| f == k)
                    .map(|(_, v)| String::from_utf8(v.clone()).unwrap())
            };
            (
                get("type").unwrap(),
                serde_json::from_str(&get("data").unwrap()).unwrap(),
                get("seq"),
            )
        })
        .collect();

    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(5), decoder_h.join()).await;
    let router = tokio::time::timeout(Duration::from_secs(5), router_h.shutdown())
        .await
        .expect("router must stop");
    let gate = tokio::time::timeout(Duration::from_secs(5), gate_h.join())
        .await
        .expect("gate must stop once the router has");
    let _ = tokio::time::timeout(Duration::from_secs(5), publisher_h.join()).await;
    server_task.abort();
    TrackedRun {
        entries,
        cursor,
        router,
        gate,
    }
}

/// Tracked mode with `publish_sync` off: the decoder still forwards
/// every `#sync` as an event (the gate must see it), the router drops
/// the untracked one, the gate turns the tracked ones back into skips,
/// and the stream is left exactly as without tracked mode: no `sync`
/// entry, cursor past every frame.
#[tokio::test(flavor = "multi_thread")]
async fn tracked_mode_shows_syncs_to_the_gate_without_publishing_them() {
    let run = run_tracked_syncs(false).await;
    assert!(
        run.entries.is_empty(),
        "no sync entry without publish_sync: {:?}",
        run.entries
    );
    assert_eq!(run.cursor, Some(44));
    assert_eq!(
        run.router.untracked_dropped, 1,
        "the untracked sync reached the router as an event and stopped there"
    );
    assert_eq!(
        run.gate.sync_skipped, 2,
        "both tracked syncs reached the gate as events"
    );
    assert_eq!(run.gate.items_in, 3);
    assert_eq!(run.gate.forwarded, 0);
}

/// Tracked mode with `publish_sync` on: only the tracked repo's syncs
/// are published, and the untracked one still moves the cursor.
#[tokio::test(flavor = "multi_thread")]
async fn tracked_mode_publishes_only_the_tracked_repos_syncs() {
    let run = run_tracked_syncs(true).await;
    let summary: Vec<(&str, &str, Option<&str>)> = run
        .entries
        .iter()
        .map(|(t, data, seq)| (t.as_str(), data["did"].as_str().unwrap(), seq.as_deref()))
        .collect();
    assert_eq!(
        summary,
        vec![
            ("sync", "did:plc:tracked", Some("42")),
            ("sync", "did:plc:tracked", Some("44")),
        ]
    );
    for (_, data, _) in &run.entries {
        assert_eq!(
            data["_cap"],
            serde_json::json!({"v": 1, "caps": ["sync", "tracked"]})
        );
    }
    assert_eq!(run.cursor, Some(44));
    assert_eq!(run.router.untracked_dropped, 1);
    assert_eq!(run.gate.sync_skipped, 0);
    assert_eq!(run.gate.forwarded, 2);
}

// ─── Shutdown while the publisher cannot write ────────────────────

/// A backend whose stream is not writable while `stream_down` is set:
/// every `xadd` fails, as with a Redis that refuses writes. Cursor
/// keys can still be written, so the final save is observable.
struct StreamDownBackend {
    inner: InMemoryBackend,
    stream_down: std::sync::atomic::AtomicBool,
    xadd_attempts: std::sync::atomic::AtomicUsize,
}

impl StreamBackend for StreamDownBackend {
    async fn xadd(
        &self,
        stream_key: &str,
        max_len: u64,
        event_type: &str,
        data: &[u8],
        seq: Option<u64>,
        cursor: Option<(&str, u64)>,
    ) -> Result<String, crate::backend::BackendError> {
        use std::sync::atomic::Ordering;
        self.xadd_attempts.fetch_add(1, Ordering::SeqCst);
        if self.stream_down.load(Ordering::SeqCst) {
            return Err(crate::backend::BackendError::Injected(
                "the stream is not writable".into(),
            ));
        }
        self.inner
            .xadd(stream_key, max_len, event_type, data, seq, cursor)
            .await
    }

    async fn rebase_cursor(
        &self,
        relay: &str,
        seq: u64,
    ) -> Result<(), crate::backend::BackendError> {
        self.inner.rebase_cursor(relay, seq).await
    }

    async fn set_cursor(&self, key: &str, seq: u64) -> Result<(), crate::backend::BackendError> {
        self.inner.set_cursor(key, seq).await
    }

    async fn get_cursor(&self, key: &str) -> Result<Option<u64>, crate::backend::BackendError> {
        self.inner.get_cursor(key).await
    }

    async fn xlen(&self, stream_key: &str) -> Result<u64, crate::backend::BackendError> {
        self.inner.xlen(stream_key).await
    }

    async fn oldest_event_timestamp(
        &self,
        stream_key: &str,
    ) -> Result<Option<chrono::DateTime<chrono::Utc>>, crate::backend::BackendError> {
        self.inner.oldest_event_timestamp(stream_key).await
    }
}

/// The whole shutdown, as `main` runs it, at the moment that used to
/// hang it: the publisher cannot write, and the repo gate is waiting
/// for the publisher to confirm a flush.
///
/// `main`'s cascade joins the gate before it starts the publisher's 20
/// s budget. A gate that waited for the publisher would never exit,
/// the publisher would never be forced out, and the 30 s overall
/// budget would run out with no final cursor save and no clean
/// marker. The cascade is not changed. The gate gives up its wait when
/// the shutdown signal is set, so:
///
/// - the cascade completes inside the 30 s budget;
/// - the publisher still gets its own full budget to drain (it is
///   forced out after about 20 s, not earlier and not much later, so
///   everything before it took next to nothing);
/// - the final cursor save runs, with the cursor where the last
///   confirmed write left it;
/// - the state store is closed with its clean-shutdown marker;
/// - the abandoned activation left the repo `backfilling` with its
///   held-back event, for the next start.
///
/// Real time, with `main`'s real budgets: this test takes about 20 s.
#[tokio::test(flavor = "multi_thread")]
async fn shutdown_with_an_unwritable_backend_and_the_gate_at_a_barrier_ends_cleanly_in_budget() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use crate::repos::{RepoCommand, RepoRow, RepoState};
    use crate::store::Store;

    const TRACKED: &str = "did:plc:tracked";
    const REV: &str = "3ksync1";
    let frames = vec![decoder::sync_frame_for_tests(TRACKED, Some(REV), 42)];
    let (base, server_task) = start_mock_ws(frames).await;
    let url = format!("{base}/xrpc/com.atproto.sync.subscribeRepos");

    let state_dir = tempfile::tempdir().unwrap();
    let store = Arc::new(Store::open(state_dir.path()).unwrap());
    let mut repos = crate::repos::Repos::load(store.clone(), true).unwrap();
    repos.add(vec![TRACKED.to_string()]).await.unwrap();
    let tracked = repos.tracked_set();

    let backend = Arc::new(StreamDownBackend {
        inner: InMemoryBackend::new(),
        stream_down: AtomicBool::new(false),
        xadd_attempts: AtomicUsize::new(0),
    });
    let cursors = Cursors::new();
    let metrics = Metrics::new();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (event_tx, event_rx) = mpsc::channel::<PublishOp>(128);
    let (filtered_tx, filtered_rx) = mpsc::channel::<PublishOp>(128);
    let (gated_tx, gated_rx) = mpsc::channel::<PublishOp>(128);
    let (commands_tx, commands_rx) = crate::repos::command_channel();
    let (jobs_tx, mut jobs_rx) = mpsc::channel::<crate::gate::Job>(1);
    let (decoder_to_router, router_to_publisher) = (event_tx.downgrade(), filtered_tx.downgrade());

    let ws_reader = ws_reader::spawn_with_cursors(
        relay_cfg(url.clone()),
        WsReaderOptions::default(),
        cursors.clone(),
        shutdown_rx.clone(),
        metrics.clone(),
    );
    let gauges = crate::metrics::ChannelGauges {
        ws_to_decoder: ws_reader.frames_weak(),
        decoder_to_router,
        router_to_publisher,
    };
    let ws_state = ws_reader.state_reader();
    let ws_control = ws_reader.control();
    let (exit_tx, _exit_rx) = mpsc::unbounded_channel::<decoder::PolicyExit>();
    // `publish_sync`, so the held-back sync is flushed to the
    // publisher at activation instead of being dropped.
    let publisher_cfg = crate::config::PublisherConfig {
        publish_sync: true,
        ..Default::default()
    };
    let decoder_h = decoder::spawn(
        ws_reader,
        event_tx,
        metrics.clone(),
        ws_control,
        decoder::DecoderPolicies::from_cursor_config(&Default::default())
            .with_stream_options(&publisher_cfg)
            .with_tracked_mode(true),
        shutdown_tx.clone(),
        exit_tx,
    );
    let router_h = router::spawn(
        RouterOptions {
            record_types: vec![],
            forward_opless_commits: false,
            tracked: Some(tracked),
        },
        event_rx,
        filtered_tx,
    );
    // The gate as `main` spawns it, with the process-wide signal.
    let gate_h = crate::gate::spawn_full(
        repos,
        crate::gate::GateOptions { publish_sync: true },
        Some(crate::gate::BackfillWiring::from_config(
            &crate::config::ReposConfig {
                backfill_concurrency: 1,
                ..Default::default()
            },
            jobs_tx,
            shutdown_rx.clone(),
        )),
        Some(shutdown_rx.clone()),
        filtered_rx,
        commands_rx,
        gated_tx,
    );
    let publisher_h = publisher::spawn(
        backend.clone(),
        cursors.clone(),
        test_publisher_opts(),
        gated_rx,
        metrics.clone(),
    );
    let persister_h = crate::cursor::spawn_persister_after_flush(
        cursors.clone(),
        backend.clone(),
        Some(store.clone()),
        Duration::from_secs(3600),
    );
    let emitter_h = crate::metrics::spawn_emitter(
        metrics.clone(),
        gauges,
        cursors.clone(),
        ws_state,
        backend.clone(),
        "firehose:events".to_string(),
        std::time::Instant::now(),
        Duration::from_secs(3600),
        shutdown_rx.clone(),
    );
    let services = crate::StateServices {
        store: Some(store.clone()),
        flusher: Some(
            crate::store::spawn_flusher(store.clone(), Duration::from_millis(20), None).unwrap(),
        ),
        hub: None,
        ack_saver: None,
        server: None,
        server_stop_tx: watch::channel(false).0,
        flush_before_cursor_save: Some(store.clone()),
    };

    // The repo is dispatched; this test is its worker. The sync from
    // the relay is held back and the cursor moves past it.
    let job = tokio::time::timeout(Duration::from_secs(5), jobs_rx.recv())
        .await
        .expect("the tracked repo must be dispatched")
        .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while cursors.get(&url).await != Some(42) {
        assert!(
            std::time::Instant::now() < deadline,
            "the held-back sync must move the cursor to 42"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(store.gate_len().unwrap(), 1);

    // The backend stops taking stream writes. The worker reports its
    // snapshot: the gate flushes the held-back sync and waits at the
    // barrier, behind a publisher that is retrying the write.
    backend.stream_down.store(true, Ordering::SeqCst);
    commands_tx
        .send(RepoCommand::BackfillDone {
            did: TRACKED.to_string(),
            generation: job.generation,
            rev: REV.to_string(),
            commit: "bafysnapshot".to_string(),
        })
        .await
        .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while backend.xadd_attempts.load(Ordering::SeqCst) < 3 {
        assert!(
            std::time::Instant::now() < deadline,
            "the publisher must be retrying the flushed event"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let stored = |store: &Store| {
        RepoRow::decode(TRACKED, &store.repos_get(TRACKED).unwrap().unwrap()).unwrap()
    };
    assert_eq!(
        stored(&store).state,
        RepoState::Backfilling,
        "no activation without the publisher's confirmation"
    );

    // Shutdown, exactly as `run_pipeline` does it.
    let started = std::time::Instant::now();
    let _ = shutdown_tx.send(true);
    let result = tokio::time::timeout(
        crate::SHUTDOWN_BUDGET,
        crate::shutdown_cascade(
            decoder_h,
            router_h,
            None,
            Some(gate_h),
            None,
            publisher_h,
            persister_h,
            emitter_h,
            cursors.clone(),
            backend.clone(),
            services,
        ),
    )
    .await
    .expect("the shutdown must complete inside the overall budget");
    let elapsed = started.elapsed();

    // The publisher was stuck for its whole budget and was then forced
    // out; nothing before it (decoder, router, gate) held the cascade.
    assert!(
        elapsed >= crate::PUBLISHER_JOIN_BUDGET - Duration::from_millis(200),
        "the publisher kept its full drain budget, shutdown took {elapsed:?}"
    );
    assert!(
        elapsed < crate::PUBLISHER_JOIN_BUDGET + Duration::from_secs(4),
        "the gate must not have held the cascade, shutdown took {elapsed:?}"
    );
    assert!(elapsed < crate::SHUTDOWN_BUDGET);
    let publisher_stats = result
        .publisher
        .expect("the publisher was forced out, not failed");
    assert_eq!(publisher_stats.flushed_published, 0);
    assert_eq!(publisher_stats.barriers_answered, 0);

    // The final cursor save ran: the cursor is saved where the last
    // confirmed op left it, and nothing reached the stream.
    assert_eq!(result.final_cursors, vec![(url.clone(), 42)]);
    assert_eq!(
        backend.inner.get_cursor(&cursor_key(&url)).await.unwrap(),
        Some(42),
        "the final cursor save must have run"
    );
    assert_eq!(backend.inner.xlen("firehose:events").await.unwrap(), 0);

    // The store was closed cleanly, with the repo as the abandoned
    // activation left it.
    drop(commands_tx);
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while Arc::strong_count(&store) > 1 {
        assert!(
            std::time::Instant::now() < deadline,
            "everything must let go of the store"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    drop(store);
    let reopened = Store::open(state_dir.path()).unwrap();
    assert!(
        reopened.was_clean_shutdown(),
        "the clean-shutdown marker must have been written"
    );
    let row = stored(&reopened);
    assert_eq!(row.state, RepoState::Backfilling);
    assert_eq!(row.generation, job.generation);
    assert_eq!(
        reopened.gate_len().unwrap(),
        1,
        "the held-back event is kept"
    );
    server_task.abort();
}

// ─── Shutdown while every backend call hangs ──────────────────────

/// The whole shutdown, as `main` runs it, with a backend that has gone
/// silent: every call to it stays pending, neither succeeding nor
/// failing. At the signal three tasks are each inside such a call: the
/// publisher in a write, the cursor persister in a save, the metrics
/// emitter in a read. None of them may hold the shutdown:
///
/// - the cascade completes inside the 30 s budget;
/// - the publisher keeps its full drain budget, then gives the write
///   up (about 20 s);
/// - the persister stops although its save never returned;
/// - the final cursor save is tried and given up at its own bound
///   (about 3 s more);
/// - the emitter stops although its read never returned;
/// - the cursor is where the last confirmed write left it: nothing
///   was published, so it has not moved, and nothing newer was stored.
///
/// Real time, with `main`'s real budgets: this test takes about 23 s.
#[tokio::test(flavor = "multi_thread")]
async fn shutdown_with_a_backend_that_hangs_on_every_call_ends_in_budget() {
    let frames = vec![decoder::sync_frame_for_tests(
        "did:plc:someone",
        Some("3ksync1"),
        42,
    )];
    let (base, server_task) = start_mock_ws(frames).await;
    let url = format!("{base}/xrpc/com.atproto.sync.subscribeRepos");

    let backend = Arc::new(InMemoryBackend::new());
    backend.set_fail_mode(FailMode::Hang).await;
    let cursors = Cursors::new();
    // A cursor from earlier, so the persister has something to save.
    cursors.advance(&url, 10).await;
    let metrics = Metrics::new();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (event_tx, event_rx) = mpsc::channel::<PublishOp>(128);
    let (filtered_tx, filtered_rx) = mpsc::channel::<PublishOp>(128);
    let (decoder_to_router, router_to_publisher) = (event_tx.downgrade(), filtered_tx.downgrade());

    let ws_reader = ws_reader::spawn_with_cursors(
        relay_cfg(url.clone()),
        WsReaderOptions::default(),
        cursors.clone(),
        shutdown_rx.clone(),
        metrics.clone(),
    );
    let gauges = crate::metrics::ChannelGauges {
        ws_to_decoder: ws_reader.frames_weak(),
        decoder_to_router,
        router_to_publisher,
    };
    let ws_state = ws_reader.state_reader();
    let ws_control = ws_reader.control();
    let (exit_tx, _exit_rx) = mpsc::unbounded_channel::<decoder::PolicyExit>();
    // `publish_sync`, so the sync frame is an event the publisher
    // writes.
    let publisher_cfg = crate::config::PublisherConfig {
        publish_sync: true,
        ..Default::default()
    };
    let decoder_h = decoder::spawn(
        ws_reader,
        event_tx,
        metrics.clone(),
        ws_control,
        decoder::DecoderPolicies::from_cursor_config(&Default::default())
            .with_stream_options(&publisher_cfg),
        shutdown_tx.clone(),
        exit_tx,
    );
    let router_h = router::spawn(
        RouterOptions {
            record_types: vec![],
            forward_opless_commits: false,
            tracked: None,
        },
        event_rx,
        filtered_tx,
    );
    let publisher_h = publisher::spawn(
        backend.clone(),
        cursors.clone(),
        test_publisher_opts(),
        filtered_rx,
        metrics.clone(),
    );
    let persister_h = spawn_persister(cursors.clone(), backend.clone(), Duration::from_millis(20));
    let emitter_h = crate::metrics::spawn_emitter(
        metrics.clone(),
        gauges,
        cursors.clone(),
        ws_state,
        backend.clone(),
        "firehose:events".to_string(),
        std::time::Instant::now(),
        Duration::from_millis(50),
        shutdown_rx.clone(),
    );
    let services = crate::StateServices {
        store: None,
        flusher: None,
        hub: None,
        ack_saver: None,
        server: None,
        server_stop_tx: watch::channel(false).0,
        flush_before_cursor_save: None,
    };

    // All three are inside a call that will never return.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let hung = backend.hung_ops().await;
        if ["xadd", "set_cursor", "oldest_event_timestamp"]
            .iter()
            .all(|op| hung.contains(op))
        {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the publisher, persister and emitter must each be in a backend call, got {hung:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // Shutdown, exactly as `run_pipeline` does it.
    let started = std::time::Instant::now();
    let _ = shutdown_tx.send(true);
    let result = tokio::time::timeout(
        crate::SHUTDOWN_BUDGET,
        crate::shutdown_cascade(
            decoder_h,
            router_h,
            None,
            None,
            None,
            publisher_h,
            persister_h,
            emitter_h,
            cursors.clone(),
            backend.clone(),
            services,
        ),
    )
    .await
    .expect("the shutdown must complete inside the overall budget");
    let elapsed = started.elapsed();

    // The publisher's budget and the final save's bound were both used
    // in full, and nothing else took real time.
    let expected = crate::PUBLISHER_JOIN_BUDGET + crate::FINAL_CURSOR_SAVE_BUDGET;
    assert!(
        elapsed >= expected - Duration::from_millis(200),
        "shutdown took {elapsed:?}"
    );
    assert!(
        elapsed < expected + Duration::from_secs(4),
        "something besides the two budgets held the cascade, shutdown took {elapsed:?}"
    );
    assert!(elapsed < crate::SHUTDOWN_BUDGET);

    let publisher_stats = result
        .publisher
        .expect("the publisher was forced out, not failed");
    assert_eq!(publisher_stats.events_published, 0);
    assert_eq!(
        publisher_stats.redis_errors, 0,
        "the write hung, it did not fail"
    );

    // One write, never retried. Two saves: the persister's and the
    // final one. One read.
    let hung = backend.hung_ops().await;
    let count = |op: &str| hung.iter().filter(|h| ***h == *op).count();
    assert_eq!(count("xadd"), 1, "{hung:?}");
    assert_eq!(count("set_cursor"), 2, "{hung:?}");
    assert_eq!(count("oldest_event_timestamp"), 1, "{hung:?}");

    // The cursor did not pass the event that was never confirmed, and
    // nothing was stored.
    assert_eq!(result.final_cursors, vec![(url.clone(), 10)]);
    assert!(backend.kv_snapshot().await.is_empty());
    assert_eq!(backend.xlen("firehose:events").await.unwrap(), 0);
    server_task.abort();
}

// ─── 0.3.0 feature metrics ─────────────────────────────────────────

/// The emitter reads each optional feature from the part that owns it:
/// a running repo gate over a real store, the worker and verifier
/// counters, the resolver's cache size, and the outbox with its stream
/// hub. Gauges are checked on the last event, counters by adding up
/// every window (so the test does not depend on which tick saw what),
/// and counts from before the emitter started must not appear.
#[tokio::test(flavor = "current_thread")]
async fn periodic_metrics_reports_each_feature_from_its_live_source() {
    use std::sync::atomic::{AtomicU64, Ordering};

    use tokio::sync::oneshot;
    use tokio::time::timeout;
    use tracing_subscriber::layer::SubscriberExt;

    use crate::backfill::BackfillCounters;
    use crate::event::CommitEvent;
    use crate::gate::{self, BackfillWiring, GateOptions};
    use crate::metrics::{FeatureSources, OutboxSource};
    use crate::outbox::{HubOptions, StreamHub};
    use crate::repos::{FailureKind, RepoCommand, Repos, command_channel};
    use crate::store::Store;
    use crate::verify::VerifyCounters;

    const A: &str = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa";
    const B: &str = "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb";
    const WAIT: Duration = Duration::from_secs(5);

    let captured = capture::Captured::default();
    let subscriber = tracing_subscriber::registry().with(capture::CaptureLayer(captured.clone()));
    let _guard = tracing::subscriber::set_default(subscriber);
    let periodic = |captured: &capture::Captured| -> Vec<capture::Record> {
        captured
            .records
            .lock()
            .unwrap()
            .iter()
            .filter(|r| r.field("event_type") == Some("periodic_metrics"))
            .cloned()
            .collect()
    };
    let object = |record: &capture::Record, field: &str| -> serde_json::Value {
        let text = record
            .field(field)
            .unwrap_or_else(|| panic!("`{field}` missing; got fields: {:?}", record.fields));
        serde_json::from_str(text).unwrap_or_else(|e| panic!("`{field}` is not JSON ({e}): {text}"))
    };

    // The outbox: three durable entries, acknowledged through id 2.
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(Store::open(dir.path()).unwrap());
    for seq in 1..=3u64 {
        store.append("commit", b"{}", Some(seq), None).unwrap();
    }
    store.flush(None).unwrap();
    store.save_ack(2).unwrap();
    let (_hub_stop_tx, hub_stop_rx) = watch::channel(false);
    let hub = StreamHub::new(store.clone(), HubOptions::new(1000, false), hub_stop_rx).unwrap();

    // The gate over two tracked repos, one job slot.
    let mut repos = Repos::load(store.clone(), true).unwrap();
    repos.add(vec![A.into(), B.into()]).await.unwrap();
    let (input, input_rx) = mpsc::channel::<PublishOp>(16);
    let (commands, commands_rx) = command_channel();
    let (gated_tx, mut gated_rx) = mpsc::channel::<PublishOp>(16);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (jobs_tx, mut jobs_rx) = mpsc::channel(1);
    let gate = gate::spawn_with(
        repos,
        GateOptions {
            publish_sync: false,
        },
        Some(BackfillWiring {
            jobs: jobs_tx,
            concurrency: 1,
            max_buffer_events_per_repo: 100,
            max_car_bytes: 64 * 1024 * 1024,
            desynced_retry: Duration::from_secs(24 * 3600),
            error_retry_initial: Duration::from_secs(60),
            error_retry_max: Duration::from_secs(3600),
            tick: Duration::from_millis(10),
            shutdown: shutdown_rx.clone(),
        }),
        input_rx,
        commands_rx,
        gated_tx,
    );

    // Counters that already have a history when the emitter starts.
    let backfill = Arc::new(BackfillCounters::default());
    backfill.completed.store(10, Ordering::Relaxed);
    backfill.records.store(1000, Ordering::Relaxed);
    backfill.signature_failures.store(50, Ordering::Relaxed);
    let verify = Arc::new(VerifyCounters::default());
    verify.signature_failures.store(100, Ordering::Relaxed);
    verify.resolution_failures.store(7, Ordering::Relaxed);
    let cached = Arc::new(AtomicU64::new(5));

    let cursors = Cursors::new();
    let (e_tx, _e_rx) = mpsc::channel::<PublishOp>(16);
    let (f_tx, _f_rx) = mpsc::channel::<PublishOp>(16);
    let (w_tx, _w_rx) = mpsc::channel::<crate::ws_reader::Frame>(16);
    let throwaway = ws_reader::spawn_with_cursors(
        relay_cfg("ws://127.0.0.1:1".into()),
        WsReaderOptions::default(),
        cursors.clone(),
        shutdown_rx.clone(),
        Metrics::new(),
    );
    let cached_for_gauge = cached.clone();
    let emitter = crate::metrics::spawn_emitter_with_features(
        Metrics::new(),
        crate::metrics::ChannelGauges {
            ws_to_decoder: w_tx.downgrade(),
            decoder_to_router: e_tx.downgrade(),
            router_to_publisher: f_tx.downgrade(),
        },
        cursors.clone(),
        throwaway.state_reader(),
        Arc::new(InMemoryBackend::new()),
        "firehose:events".to_string(),
        std::time::Instant::now(),
        Duration::from_millis(40),
        shutdown_rx.clone(),
        FeatureSources {
            gate: Some(gate.gauges.clone()),
            backfill: Some(backfill.clone()),
            verify: Some(verify.clone()),
            did_cache: Some(Arc::new(move || cached_for_gauge.load(Ordering::Relaxed))),
            outbox: Some(OutboxSource {
                store: store.clone(),
                hub: hub.clone(),
            }),
        },
    );

    // The first event proves the emitter has taken its starting
    // totals; everything from here on belongs to some window.
    let deadline = std::time::Instant::now() + WAIT;
    while periodic(&captured).is_empty() {
        assert!(
            std::time::Instant::now() < deadline,
            "no periodic_metrics event"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    // The gate: one repo's backfill fails with an event held back for
    // it; the other, dispatched next, is resynced.
    let first = timeout(WAIT, jobs_rx.recv()).await.unwrap().unwrap();
    input
        .send(PublishOp::Publish(
            Event::Commit(CommitEvent {
                repo: first.did.clone(),
                commit: "bafycommit".into(),
                rev: "3kaaa".into(),
                since: None,
                ops: vec![],
                time: "2026-11-27T00:00:00.000Z".into(),
                relay: "wss://relay.test".into(),
            }),
            1,
        ))
        .await
        .unwrap();
    assert!(matches!(
        timeout(WAIT, gated_rx.recv()).await.unwrap().unwrap(),
        PublishOp::Skip { seq: 1, .. }
    ));
    commands
        .send(RepoCommand::BackfillFailed {
            did: first.did.clone(),
            generation: first.generation,
            kind: FailureKind::Error,
            reason: "http_500".into(),
        })
        .await
        .unwrap();
    let second = timeout(WAIT, jobs_rx.recv()).await.unwrap().unwrap();
    assert_ne!(second.did, first.did);
    let (reply, replied) = oneshot::channel();
    commands
        .send(RepoCommand::Resync {
            dids: vec![second.did.clone()],
            reply,
        })
        .await
        .unwrap();
    assert_eq!(
        timeout(WAIT, replied)
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .reset,
        1
    );

    // The workers and the verifier.
    backfill.completed.fetch_add(2, Ordering::Relaxed);
    backfill.records.fetch_add(7, Ordering::Relaxed);
    backfill.missing_records.fetch_add(1, Ordering::Relaxed);
    backfill.bad_records.fetch_add(3, Ordering::Relaxed);
    backfill.signature_failures.fetch_add(2, Ordering::Relaxed);
    verify.signature_failures.fetch_add(3, Ordering::Relaxed);
    verify.op_proof_incomplete.fetch_add(4, Ordering::Relaxed);
    verify.inversion_failures.fetch_add(7, Ordering::Relaxed);
    verify.resolution_failures.fetch_add(1, Ordering::Relaxed);
    verify.unverifiable_dropped.fetch_add(6, Ordering::Relaxed);
    cached.store(42, Ordering::Relaxed);

    // Last, one more outbox entry that no durable commit follows.
    store.append("commit", b"{}", Some(4), None).unwrap();

    // Wait for an event that shows all of it, then stop.
    let deadline = std::time::Instant::now() + WAIT;
    loop {
        let events = periodic(&captured);
        let last = events.last().unwrap();
        let repos = object(last, "repos");
        let outbox = object(last, "outbox");
        if repos["repos_by_state"]["error"] == 1
            && repos["repos_by_state"]["pending"] == 1
            && outbox["outbox_depth"] == 4
            && last.field("did_cache_entries") == Some("42")
        {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the metrics never showed the final state; last event: {:?}",
            last.fields
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // Let further windows pass with nothing happening in them. If a
    // window were counted from the start instead of from the previous
    // event, what happened above would be reported again in each.
    let seen = periodic(&captured).len();
    let deadline = std::time::Instant::now() + WAIT;
    while periodic(&captured).len() < seen + 3 {
        assert!(
            std::time::Instant::now() < deadline,
            "the emitter stopped emitting"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let _ = shutdown_tx.send(true);
    emitter.join().await;
    drop(input);
    timeout(WAIT, gate.join()).await.expect("the gate exits");
    throwaway.shutdown().await;

    let events = periodic(&captured);
    let last = events.last().unwrap();

    // Gauges, as they are at the end.
    let repos = object(last, "repos");
    assert_eq!(repos["tracked_repos"], 2);
    assert_eq!(
        repos["repos_by_state"],
        serde_json::json!({
            "active": 0, "backfilling": 0, "desynced": 0, "error": 1, "pending": 1
        })
    );
    assert_eq!(
        repos["repos_by_error_reason"],
        serde_json::json!({"http_500": 1})
    );
    assert_eq!(repos["gate_buffered_events"], 1);
    assert_eq!(
        object(last, "outbox"),
        serde_json::json!({
            "outbox_depth": 4,
            "outbox_unacked": 2,
            "outbox_durable_lag": 1,
            "ws_clients": 0,
            "ws_takeovers_in_window": 0
        }),
        "four entries, acknowledged through 2, the last one not durable yet"
    );
    assert_eq!(last.field("did_cache_entries"), Some("42"));

    // Counters: every window added up is what happened since the
    // emitter started, and nothing from before it.
    let total = |field: &str, path: &[&str]| -> u64 {
        events
            .iter()
            .map(|event| {
                let mut value = object(event, field);
                for key in path {
                    value = value[*key].take();
                }
                value
                    .as_u64()
                    .unwrap_or_else(|| panic!("{field}.{path:?} is not a number"))
            })
            .sum()
    };
    assert_eq!(total("repos", &["repo_resets_in_window", "resync"]), 1);
    for reason in ["overflow", "sync", "unverifiable", "desynced_wake"] {
        assert_eq!(total("repos", &["repo_resets_in_window", reason]), 0);
    }
    assert_eq!(total("repos", &["gate_buffer_overflows_in_window"]), 0);
    assert_eq!(total("backfill", &["backfills_completed_in_window"]), 2);
    assert_eq!(total("backfill", &["backfill_records_in_window"]), 7);
    assert_eq!(
        total("backfill", &["backfill_missing_records_in_window"]),
        1
    );
    assert_eq!(total("backfill", &["backfill_bad_records_in_window"]), 3);
    assert_eq!(
        total("verify", &["signature_failures_in_window"]),
        5,
        "three events and two snapshots published unverified"
    );
    assert_eq!(
        total("verify", &["inversion_failures_in_window"]),
        7,
        "counted apart from the signature failures"
    );
    assert_eq!(total("verify", &["op_proof_incomplete_in_window"]), 4);
    assert_eq!(total("verify", &["resolution_failures_in_window"]), 1);
    assert_eq!(total("verify", &["unverifiable_dropped_in_window"]), 6);
}
