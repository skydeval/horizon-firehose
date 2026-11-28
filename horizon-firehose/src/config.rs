//! Configuration loading, env-var overrides, and validation.
//!
//! Layering (lowest to highest precedence): defaults baked into the
//! struct definitions → TOML file on disk → environment variables
//! prefixed `HORIZON_FIREHOSE_` with `__` separating sections.
//!
//! Validation runs after merging. We reject impossible values eagerly so
//! the rest of the binary can treat the config as a trusted invariant.

use std::path::{Path, PathBuf};

use figment::{
    Figment,
    providers::{Env, Format, Toml},
};
use serde::{Deserialize, Serialize};

use crate::error::{Error, Result, SUPPORTED_CONFIG_VERSION};

/// Default location the loader checks if no path is supplied.
pub const DEFAULT_CONFIG_PATH: &str = "config.toml";

/// Env-var that overrides the config file path itself.
///
/// **Deliberately outside the `HORIZON_FIREHOSE_` namespace** — figment's
/// `Env::prefixed("HORIZON_FIREHOSE_").split("__")` would otherwise claim
/// any bare `HORIZON_FIREHOSE_CONFIG` as a top-level field `config`, and
/// `deny_unknown_fields` would then reject startup even though the
/// operator did nothing wrong (Phase 10.5 finding 5.2 caught this with
/// `env_var_overrides_with_config_path_env_also_set`). `HF_CONFIG_PATH`
/// lives in its own namespace so the two reading strategies coexist
/// cleanly: `main` reads this directly and passes the resolved file to
/// figment, which then merges `HORIZON_FIREHOSE_*` on top.
pub const CONFIG_PATH_ENV: &str = "HF_CONFIG_PATH";

/// Top-level config struct. Fields map 1:1 to the TOML schema in
/// DESIGN.md §4.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub config_version: u32,

    // `[relay]` is required: a silent default here would point
    // operators at the wrong relay and only surface as a connection
    // failure at runtime. `[redis]` is required for the same reason
    // whenever `output.kind = "redis"` (the default), which
    // `validate` enforces; it may be omitted only with
    // `output.kind = "websocket"`. The other sections below are tuning
    // dials with universal defaults and may be omitted. See DESIGN.md
    // §4 "required vs. optional sections".
    pub relay: RelayConfig,
    #[serde(default)]
    pub redis: Option<RedisConfig>,

    #[serde(default)]
    pub filter: FilterConfig,

    #[serde(default)]
    pub cursor: CursorConfig,

    #[serde(default)]
    pub publisher: PublisherConfig,

    #[serde(default)]
    pub logging: LoggingConfig,

    // 0.3.0 sections. All optional; a file without them behaves as
    // 0.2.0 did.
    #[serde(default)]
    pub repos: ReposConfig,

    #[serde(default)]
    pub state: StateConfig,

    #[serde(default)]
    pub output: OutputConfig,

    #[serde(default)]
    pub server: ServerConfig,

    #[serde(default)]
    pub verify: VerifyConfig,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RelayConfig {
    pub url: String,
    #[serde(default)]
    pub fallbacks: Vec<String>,
    pub reconnect_initial_delay_ms: u64,
    pub reconnect_max_delay_ms: u64,
    pub failover_threshold: u32,
    pub failover_cooldown_seconds: u64,
    #[serde(default)]
    pub tls_extra_ca_file: String,
}

// No `Default` impl: `[relay]` is required, and `config.example.toml`
// is the single documented source of recommended values.

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RedisConfig {
    pub url: String,
    pub stream_key: String,
    pub max_stream_len: u64,
    #[serde(default)]
    pub cleanup_unknown_cursors: bool,
}

// No `Default` impl: `[redis]` is required with `output.kind = "redis"`,
// same rationale as `[relay]`.

#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct FilterConfig {
    /// Empty = pass all record types through.
    #[serde(default)]
    pub record_types: Vec<String>,
    /// With a non-empty `record_types`, forward a commit whose ops all
    /// filter out as an op-less commit (`ops: []`) instead of dropping
    /// it, so a consumer still sees every rev in each repo's chain.
    /// Optional; default false.
    #[serde(default)]
    pub forward_opless_commits: bool,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct CursorConfig {
    pub save_interval_seconds: u64,
    pub on_stale_cursor: StaleCursorPolicy,
    pub on_protocol_error: ProtocolErrorPolicy,
    /// Replay guard (2026-10-22): the publisher drops events whose seq
    /// is at or below the cursor already published for their relay.
    /// If those drops run this long with no event advancing the
    /// cursor, the relay is treated as having reset its sequence and
    /// `on_stale_cursor` applies (`exit`: policy exit; `live_tip`:
    /// accept the relay's new numbering). Optional; default 600.
    #[serde(default = "default_relay_reset_after_seconds")]
    pub relay_reset_after_seconds: u64,
}

fn default_relay_reset_after_seconds() -> u64 {
    600
}

impl Default for CursorConfig {
    fn default() -> Self {
        Self {
            save_interval_seconds: 5,
            on_stale_cursor: StaleCursorPolicy::LiveTip,
            on_protocol_error: ProtocolErrorPolicy::ReconnectFromLiveTip,
            relay_reset_after_seconds: default_relay_reset_after_seconds(),
        }
    }
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum StaleCursorPolicy {
    LiveTip,
    Exit,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ProtocolErrorPolicy {
    ReconnectFromLiveTip,
    Exit,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct PublisherConfig {
    pub max_event_size_bytes: u64,
    pub on_oversize: OversizePolicy,
    /// Publish `#sync` frames as `sync` entries instead of skipping
    /// them. Optional; default false.
    #[serde(default)]
    pub publish_sync: bool,
    /// Publish a `resume` entry at each point where events were lost
    /// (stale cursor, dial with no saved cursor, relay sequence reset).
    /// Optional; default false.
    #[serde(default)]
    pub publish_resume: bool,
}

impl Default for PublisherConfig {
    fn default() -> Self {
        Self {
            max_event_size_bytes: 1_048_576,
            on_oversize: OversizePolicy::SkipWithLog,
            publish_sync: false,
            publish_resume: false,
        }
    }
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum OversizePolicy {
    SkipWithLog,
    FailHard,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct LoggingConfig {
    /// Bare level or a full EnvFilter directive
    /// (e.g. `"info,horizon_firehose=debug"`).
    pub level: String,
    pub format: LogFormat,
}

impl Default for LoggingConfig {
    fn default() -> Self {
        Self {
            level: "info".to_string(),
            format: LogFormat::Json,
        }
    }
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum LogFormat {
    Json,
    Pretty,
}

/// `[repos]`: which repos are followed, and how they are backfilled.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields, default)]
pub struct ReposConfig {
    /// `all` follows the whole network (0.2.0 behaviour); `tracked`
    /// follows only the repos added at startup or through the admin API.
    pub mode: ReposMode,
    /// DIDs added at startup if absent. Removing a DID here does not
    /// untrack it. Ignored, with a startup WARN, when `mode = "all"`.
    pub dids: Vec<String>,
    /// Backfill each repo when it is added (tracked mode only).
    pub backfill: bool,
    pub backfill_concurrency: u32,
    /// Target serialised size of one backfill entry. Must be below
    /// `publisher.max_event_size_bytes` when backfill is in use.
    pub backfill_entry_bytes: u64,
    pub max_car_bytes: u64,
    pub fetch_timeout_seconds: u64,
    pub max_buffer_events_per_repo: u64,
    /// Pipeline items per backfill item when both are ready.
    pub backfill_share: u32,
    pub desynced_retry_hours: u64,
    /// Lift the restrictions on where a repo (and a `did:web` document)
    /// may be fetched from. By default a fetch target must be `https`
    /// and must resolve only to public addresses. For local development
    /// and test PDSes; logged with a startup WARN.
    pub allow_private_fetch: bool,
}

impl Default for ReposConfig {
    fn default() -> Self {
        Self {
            mode: ReposMode::All,
            dids: Vec::new(),
            backfill: true,
            backfill_concurrency: 4,
            backfill_entry_bytes: 524_288,
            max_car_bytes: 268_435_456,
            fetch_timeout_seconds: 300,
            max_buffer_events_per_repo: 100_000,
            backfill_share: 4,
            desynced_retry_hours: 24,
            allow_private_fetch: false,
        }
    }
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ReposMode {
    All,
    Tracked,
}

impl ReposMode {
    pub fn as_str(self) -> &'static str {
        match self {
            ReposMode::All => "all",
            ReposMode::Tracked => "tracked",
        }
    }
}

/// `[state]`: the embedded state store (one file in `dir`).
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields, default)]
pub struct StateConfig {
    /// Directory holding the state store. Required when
    /// `repos.mode = "tracked"` or `output.kind = "websocket"`; empty
    /// means unset.
    pub dir: String,
    /// How often non-durable writes are made durable.
    pub flush_interval_ms: u64,
}

impl Default for StateConfig {
    fn default() -> Self {
        Self {
            dir: String::new(),
            flush_interval_ms: 100,
        }
    }
}

/// `[output]`: where events go.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields, default)]
pub struct OutputConfig {
    pub kind: OutputKind,
    /// WebSocket output: retained outbox entries.
    pub max_entries: u64,
    /// WebSocket output: retention ceiling while an ack position
    /// exists.
    pub max_unacked_entries: u64,
    /// WebSocket output: unacked entries sent before waiting for an
    /// ack.
    pub max_in_flight: u64,
    /// WebSocket output: allow `?mode=tail` connections beside the
    /// acking client.
    pub allow_multiple_clients: bool,
}

impl Default for OutputConfig {
    fn default() -> Self {
        Self {
            kind: OutputKind::Redis,
            max_entries: 500_000,
            max_unacked_entries: 5_000_000,
            max_in_flight: 1000,
            allow_multiple_clients: false,
        }
    }
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum OutputKind {
    Redis,
    Websocket,
}

impl OutputKind {
    pub fn as_str(self) -> &'static str {
        match self {
            OutputKind::Redis => "redis",
            OutputKind::Websocket => "websocket",
        }
    }
}

/// `[server]`: the local HTTP listener (admin API and WebSocket
/// stream). Started only when `repos.mode = "tracked"` or
/// `output.kind = "websocket"`.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields, default)]
pub struct ServerConfig {
    /// `ip:port` to listen on.
    pub bind: String,
    /// Bearer token for every route except `GET /health`. Empty means
    /// no authentication, which is allowed only on a loopback bind
    /// (or with `allow_insecure_bind`).
    pub token: String,
    pub allow_insecure_bind: bool,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            bind: "127.0.0.1:2480".to_string(),
            token: String::new(),
            allow_insecure_bind: false,
        }
    }
}

/// `[verify]`: commit signature verification.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields, default)]
pub struct VerifyConfig {
    pub mode: VerifyMode,
    pub plc_url: String,
    /// Entries older than this are served while refreshed in the
    /// background.
    pub did_cache_ttl_seconds: u64,
    /// Most DID documents kept in memory. Past it, the one used least
    /// recently is dropped.
    pub did_cache_max_entries: u64,
    pub resolve_timeout_ms: u64,
    pub resolve_concurrency: u32,
}

impl Default for VerifyConfig {
    fn default() -> Self {
        Self {
            mode: VerifyMode::Off,
            plc_url: "https://plc.directory".to_string(),
            did_cache_ttl_seconds: 3600,
            did_cache_max_entries: 100_000,
            resolve_timeout_ms: 5000,
            resolve_concurrency: 32,
        }
    }
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum VerifyMode {
    Off,
    Warn,
    Drop,
}

impl VerifyMode {
    pub fn as_str(self) -> &'static str {
        match self {
            VerifyMode::Off => "off",
            VerifyMode::Warn => "warn",
            VerifyMode::Drop => "drop",
        }
    }
}

impl Config {
    /// Resolve which config path to use, honouring `HF_CONFIG_PATH`
    /// or falling back to `./config.toml`.
    pub fn resolve_path() -> PathBuf {
        std::env::var(CONFIG_PATH_ENV)
            .map(PathBuf::from)
            .unwrap_or_else(|_| PathBuf::from(DEFAULT_CONFIG_PATH))
    }

    /// Load + validate a config file. Env vars override TOML values.
    pub fn load(path: &Path) -> Result<Self> {
        if !path.exists() {
            return Err(Error::ConfigNotFound(path.to_path_buf()));
        }
        Self::load_from_figment(Figment::new().merge(Toml::file(path)), Some(path))
    }

    fn load_from_figment(base: Figment, path: Option<&Path>) -> Result<Self> {
        let figment = base.merge(Env::prefixed("HORIZON_FIREHOSE_").split("__"));
        let cfg: Self = figment.extract().map_err(|source| Error::ConfigLoad {
            path: path.map(Path::to_path_buf).unwrap_or_default(),
            source,
        })?;
        cfg.validate()?;
        Ok(cfg)
    }

    /// Cross-field validation. Per-field shape checks are handled by serde
    /// (enum strings, integer parsing). Anything that requires looking at
    /// more than one field, or talking to the filesystem, lives here.
    pub fn validate(&self) -> Result<()> {
        if self.config_version > SUPPORTED_CONFIG_VERSION {
            return Err(Error::ConfigVersionTooNew {
                found: self.config_version,
                supported: SUPPORTED_CONFIG_VERSION,
            });
        }

        validate_ws_url("relay.url", &self.relay.url)?;
        for (i, fb) in self.relay.fallbacks.iter().enumerate() {
            validate_ws_url(&format!("relay.fallbacks[{i}]"), fb)?;
        }

        if self.relay.reconnect_initial_delay_ms == 0 {
            return Err(Error::ConfigValidation(
                "relay.reconnect_initial_delay_ms must be > 0".into(),
            ));
        }
        if self.relay.reconnect_max_delay_ms < self.relay.reconnect_initial_delay_ms {
            return Err(Error::ConfigValidation(format!(
                "relay.reconnect_max_delay_ms ({}) must be >= reconnect_initial_delay_ms ({})",
                self.relay.reconnect_max_delay_ms, self.relay.reconnect_initial_delay_ms,
            )));
        }
        if self.relay.failover_threshold == 0 {
            return Err(Error::ConfigValidation(
                "relay.failover_threshold must be > 0".into(),
            ));
        }

        // `[redis]` is required, and validated as it always was, only
        // when it is the output. With `output.kind = "websocket"` a
        // leftover `[redis]` section is ignored.
        if self.output.kind == OutputKind::Redis {
            let Some(redis) = &self.redis else {
                return Err(Error::ConfigValidation(
                    "the [redis] section is required when output.kind = \"redis\" \
                     (the default); add it, or set output.kind = \"websocket\""
                        .into(),
                ));
            };
            validate_redis_url("redis.url", &redis.url)?;
            if redis.stream_key.is_empty() {
                return Err(Error::ConfigValidation(
                    "redis.stream_key must not be empty".into(),
                ));
            }
            if redis.max_stream_len == 0 {
                return Err(Error::ConfigValidation(
                    "redis.max_stream_len must be > 0".into(),
                ));
            }
        }

        if self.cursor.save_interval_seconds == 0 {
            return Err(Error::ConfigValidation(
                "cursor.save_interval_seconds must be > 0".into(),
            ));
        }
        if self.cursor.relay_reset_after_seconds == 0 {
            return Err(Error::ConfigValidation(
                "cursor.relay_reset_after_seconds must be > 0".into(),
            ));
        }

        if self.publisher.max_event_size_bytes == 0 {
            return Err(Error::ConfigValidation(
                "publisher.max_event_size_bytes must be > 0".into(),
            ));
        }

        if self.logging.level.trim().is_empty() {
            return Err(Error::ConfigValidation(
                "logging.level must not be empty".into(),
            ));
        }

        self.validate_v03_sections()
    }

    /// Validation of the 0.3.0 sections (`[repos]`, `[state]`,
    /// `[output]`, `[server]`, `[verify]`). With every section at its
    /// defaults nothing here can fail, so a 0.2.0 file is unaffected.
    fn validate_v03_sections(&self) -> Result<()> {
        let positive = |name: &str, value: u64| {
            if value == 0 {
                Err(Error::ConfigValidation(format!("{name} must be > 0")))
            } else {
                Ok(())
            }
        };

        // [repos]
        positive(
            "repos.backfill_concurrency",
            self.repos.backfill_concurrency.into(),
        )?;
        positive(
            "repos.backfill_entry_bytes",
            self.repos.backfill_entry_bytes,
        )?;
        positive("repos.max_car_bytes", self.repos.max_car_bytes)?;
        positive(
            "repos.fetch_timeout_seconds",
            self.repos.fetch_timeout_seconds,
        )?;
        positive(
            "repos.max_buffer_events_per_repo",
            self.repos.max_buffer_events_per_repo,
        )?;
        positive("repos.backfill_share", self.repos.backfill_share.into())?;
        positive(
            "repos.desynced_retry_hours",
            self.repos.desynced_retry_hours,
        )?;
        if self.repos.mode == ReposMode::Tracked {
            for (i, did) in self.repos.dids.iter().enumerate() {
                if let Err(e) = proto_blue_syntax::Did::new(did) {
                    return Err(Error::ConfigValidation(format!(
                        "repos.dids[{i}] ({did:?}) is not a valid DID: {e}"
                    )));
                }
            }
            // Only checked when backfill entries can actually be
            // produced: a 0.2.0 file with a small
            // `max_event_size_bytes` and no `[repos]` must keep
            // loading.
            if self.repos.backfill
                && self.repos.backfill_entry_bytes >= self.publisher.max_event_size_bytes
            {
                return Err(Error::ConfigValidation(format!(
                    "repos.backfill_entry_bytes ({}) must be < publisher.max_event_size_bytes ({})",
                    self.repos.backfill_entry_bytes, self.publisher.max_event_size_bytes,
                )));
            }
        }

        // [state]
        positive("state.flush_interval_ms", self.state.flush_interval_ms)?;
        if self.state_required() && self.state.dir.trim().is_empty() {
            return Err(Error::ConfigValidation(
                "state.dir must be set when repos.mode = \"tracked\" or \
                 output.kind = \"websocket\" (add a [state] section with dir = \"/path\")"
                    .into(),
            ));
        }

        // [output]
        positive("output.max_entries", self.output.max_entries)?;
        positive("output.max_in_flight", self.output.max_in_flight)?;
        if self.output.max_unacked_entries < self.output.max_entries {
            return Err(Error::ConfigValidation(format!(
                "output.max_unacked_entries ({}) must be >= output.max_entries ({})",
                self.output.max_unacked_entries, self.output.max_entries,
            )));
        }

        // [server]
        let bind = self.server_bind_addr()?;
        if !bind.ip().is_loopback()
            && self.server.token.is_empty()
            && !self.server.allow_insecure_bind
        {
            return Err(Error::ConfigValidation(format!(
                "server.bind ({bind}) is not a loopback address and server.token is empty. \
                 Set server.token, bind to 127.0.0.1, or set server.allow_insecure_bind = true \
                 to serve the admin API and stream without authentication."
            )));
        }

        // [verify]
        if !(self.verify.plc_url.starts_with("https://")
            || self.verify.plc_url.starts_with("http://"))
        {
            return Err(Error::ConfigValidation(format!(
                "verify.plc_url ({:?}) must start with http:// or https://",
                self.verify.plc_url
            )));
        }
        positive(
            "verify.did_cache_ttl_seconds",
            self.verify.did_cache_ttl_seconds,
        )?;
        positive(
            "verify.did_cache_max_entries",
            self.verify.did_cache_max_entries,
        )?;
        positive("verify.resolve_timeout_ms", self.verify.resolve_timeout_ms)?;
        positive(
            "verify.resolve_concurrency",
            self.verify.resolve_concurrency.into(),
        )?;

        Ok(())
    }

    /// `server.bind` parsed as a socket address.
    pub fn server_bind_addr(&self) -> Result<std::net::SocketAddr> {
        self.server.bind.parse().map_err(|e| {
            Error::ConfigValidation(format!(
                "server.bind ({:?}) must be an ip:port socket address: {e}",
                self.server.bind
            ))
        })
    }

    /// Whether this configuration needs the state store (`[state] dir`).
    pub fn state_required(&self) -> bool {
        self.repos.mode == ReposMode::Tracked || self.output.kind == OutputKind::Websocket
    }

    /// Whether the HTTP listener is started. Same condition as the
    /// state store: the admin API and the WebSocket stream both need
    /// it.
    pub fn server_enabled(&self) -> bool {
        self.state_required()
    }

    /// `[redis]`, present whenever `output.kind = "redis"` (validated).
    pub fn redis_output(&self) -> Option<&RedisConfig> {
        match self.output.kind {
            OutputKind::Redis => self.redis.as_ref(),
            OutputKind::Websocket => None,
        }
    }

    /// Host:port form of the Redis URL with any `user:pass@` userinfo
    /// stripped — safe to log under `startup_metrics.redis_url_host`.
    /// `None` without a Redis output.
    pub fn redis_url_host(&self) -> Option<String> {
        self.redis_output().map(|r| sanitize_redis_host(&r.url))
    }

    /// The `_cap` stamp this configuration puts on every stream entry.
    pub fn capabilities(&self) -> crate::event::Capabilities {
        crate::event::Capabilities {
            sync: self.publisher.publish_sync,
            resume: self.publisher.publish_resume,
            opless_filtered: self.filter.forward_opless_commits,
            record_types: self.filter.record_types.clone(),
            tracked: self.repos.mode == ReposMode::Tracked,
            backfill: self.repos.mode == ReposMode::Tracked && self.repos.backfill,
            verified: self.verify.mode == VerifyMode::Drop,
        }
    }
}

fn validate_ws_url(field: &str, url: &str) -> Result<()> {
    if !(url.starts_with("ws://") || url.starts_with("wss://")) {
        return Err(Error::ConfigValidation(format!(
            "{field} ({url:?}) must start with ws:// or wss://"
        )));
    }
    // Phase 8.5 review finding 4.4 + 4.9: userinfo in the relay URL
    // (`wss://user:pass@host/…`) would land in every startup_metrics
    // log and every event's `_relay` field. Reject at config time —
    // ATProto firehose doesn't use URL-based auth in the first place,
    // so a userinfo-bearing URL is always a misconfiguration.
    let after_scheme = url.split_once("://").map(|(_, r)| r).unwrap_or(url);
    let authority = after_scheme
        .split(&['/', '?', '#'][..])
        .next()
        .unwrap_or("");
    if authority.contains('@') {
        return Err(Error::ConfigValidation(format!(
            "{field} contains userinfo (`user@host` or `user:pass@host`); \
             ATProto relays don't use URL-based auth and committing credentials \
             to logs / event payloads is a leak risk. Remove the userinfo portion.",
        )));
    }
    // Phase 8.5 review finding 4.1: the comment previously claimed the
    // validator rejects pre-existing `cursor=` query params; it didn't.
    // Reject them now so the `?cursor=N` appended by ws_reader can't
    // produce a double-cursor URL with undefined relay behaviour.
    let query = url.split_once('?').map(|(_, q)| q).unwrap_or("");
    for param in query.split('&') {
        let name = param.split_once('=').map(|(n, _)| n).unwrap_or(param);
        if name.eq_ignore_ascii_case("cursor") {
            return Err(Error::ConfigValidation(format!(
                "{field} has a pre-existing `cursor=` query parameter — \
                 ws_reader appends its own `?cursor=N` on reconnect and would \
                 produce a double-cursor URL. Remove it from config; cursors \
                 are managed at runtime.",
            )));
        }
    }
    Ok(())
}

/// Strip userinfo from a `ws://` or `wss://` URL, preserving scheme +
/// host + port + path + query. Used everywhere a relay URL might land
/// in a log, a metric, or an event payload. Mirrors
/// [`sanitize_redis_host`] but keeps the path/query intact since the
/// XRPC endpoint and query params are part of the relay's identity
/// (cursor-key hashing, `_relay` event field, and the
/// `connect_url` log on reconnect all need them).
pub fn sanitize_ws_url(url: &str) -> String {
    let Some((scheme, rest)) = url.split_once("://") else {
        return url.to_string();
    };
    let Some(at) = rest.rfind('@') else {
        return url.to_string();
    };
    // Userinfo only counts if the `@` is in the authority section —
    // i.e. before the first `/`, `?`, or `#`. An `@` inside a path
    // is legal and should be preserved.
    let first_path_char = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    if at >= first_path_char {
        return url.to_string();
    }
    format!("{scheme}://{}", &rest[at + 1..])
}

fn validate_redis_url(field: &str, url: &str) -> Result<()> {
    if !(url.starts_with("redis://") || url.starts_with("rediss://")) {
        return Err(Error::ConfigValidation(format!(
            "{field} ({url:?}) must start with redis:// or rediss://"
        )));
    }
    Ok(())
}

/// Strip scheme, userinfo, and path from a `redis://` URL, leaving
/// `host[:port]`. Used for log-safe identification.
fn sanitize_redis_host(url: &str) -> String {
    let after_scheme = url.split_once("://").map(|(_, r)| r).unwrap_or(url);
    let after_userinfo = after_scheme
        .rsplit_once('@')
        .map(|(_, r)| r)
        .unwrap_or(after_scheme);
    let host_port = after_userinfo
        .split_once('/')
        .map(|(h, _)| h)
        .unwrap_or(after_userinfo);
    let host_port = host_port
        .split_once('?')
        .map(|(h, _)| h)
        .unwrap_or(host_port);
    host_port.to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use figment::Jail;

    fn write_config(jail: &mut Jail, body: &str) -> PathBuf {
        let path = jail.directory().join("config.toml");
        std::fs::write(&path, body).unwrap();
        path
    }

    const MINIMAL_CONFIG: &str = r#"
config_version = 1

[relay]
url = "wss://bsky.network"
reconnect_initial_delay_ms = 1000
reconnect_max_delay_ms = 60000
failover_threshold = 5
failover_cooldown_seconds = 600

[redis]
url = "redis://localhost:6379"
stream_key = "firehose:events"
max_stream_len = 500000

[cursor]
save_interval_seconds = 5
on_stale_cursor = "live_tip"
on_protocol_error = "reconnect_from_live_tip"

[publisher]
max_event_size_bytes = 1048576
on_oversize = "skip_with_log"

[logging]
level = "info"
format = "json"
"#;

    #[test]
    fn loads_a_minimal_valid_config() {
        Jail::expect_with(|jail| {
            let path = write_config(jail, MINIMAL_CONFIG);
            let cfg = Config::load(&path).expect("load");
            assert_eq!(cfg.config_version, 1);
            assert_eq!(cfg.relay.url, "wss://bsky.network");
            assert_eq!(cfg.redis.as_ref().unwrap().stream_key, "firehose:events");
            assert_eq!(cfg.cursor.on_stale_cursor, StaleCursorPolicy::LiveTip);
            // Optional key, absent from MINIMAL_CONFIG → default.
            assert_eq!(cfg.cursor.relay_reset_after_seconds, 600);
            assert_eq!(cfg.publisher.on_oversize, OversizePolicy::SkipWithLog);
            assert_eq!(cfg.logging.format, LogFormat::Json);
            Ok(())
        });
    }

    #[test]
    fn missing_file_is_a_clear_error() {
        let path = PathBuf::from("definitely-not-a-real-path-12345.toml");
        let err = Config::load(&path).unwrap_err();
        assert!(matches!(err, Error::ConfigNotFound(_)));
    }

    #[test]
    fn rejects_config_missing_relay_section() {
        // Strip the entire `[relay]` block out of MINIMAL_CONFIG. With
        // no `Default` impl and no `#[serde(default)]` on
        // `Config::relay`, serde must produce a "missing field" error.
        Jail::expect_with(|jail| {
            let body = strip_section(MINIMAL_CONFIG, "[relay]");
            let path = write_config(jail, &body);
            let err = Config::load(&path).unwrap_err();
            match err {
                Error::ConfigLoad { source, .. } => {
                    let msg = source.to_string();
                    assert!(
                        msg.contains("relay"),
                        "expected error message to name `relay`, got: {msg}"
                    );
                }
                other => panic!("expected ConfigLoad, got {other:?}"),
            }
            Ok(())
        });
    }

    #[test]
    fn rejects_config_missing_redis_section() {
        Jail::expect_with(|jail| {
            let body = strip_section(MINIMAL_CONFIG, "[redis]");
            let path = write_config(jail, &body);
            // 0.3.0: `[redis]` is optional in the schema, but still
            // required for the default `output.kind = "redis"`, so
            // this is now a validation error rather than a parse error.
            let err = Config::load(&path).unwrap_err();
            match err {
                Error::ConfigValidation(msg) => {
                    assert!(
                        msg.contains("[redis]") && msg.contains("output.kind"),
                        "expected the message to name [redis] and output.kind, got: {msg}"
                    );
                }
                other => panic!("expected ConfigValidation, got {other:?}"),
            }
            Ok(())
        });
    }

    #[test]
    fn accepts_config_omitting_optional_sections() {
        // [filter], [cursor], [publisher], [logging] are tuning dials
        // with universal defaults — they may be omitted.
        let body = "\
config_version = 1

[relay]
url = \"wss://bsky.network\"
reconnect_initial_delay_ms = 1000
reconnect_max_delay_ms = 60000
failover_threshold = 5
failover_cooldown_seconds = 600

[redis]
url = \"redis://localhost:6379\"
stream_key = \"firehose:events\"
max_stream_len = 500000
";
        Jail::expect_with(|jail| {
            let path = write_config(jail, body);
            let cfg = Config::load(&path).expect("load");
            // Spot-check a couple of defaulted fields.
            assert_eq!(cfg.cursor.save_interval_seconds, 5);
            assert_eq!(cfg.publisher.max_event_size_bytes, 1_048_576);
            assert_eq!(cfg.logging.format, LogFormat::Json);
            assert!(cfg.filter.record_types.is_empty());
            Ok(())
        });
    }

    /// Remove an entire `[section]` block (header + all key/value
    /// lines that follow, up to the next `[` or EOF) from a TOML body.
    fn strip_section(body: &str, header: &str) -> String {
        let mut out = String::new();
        let mut skipping = false;
        for line in body.lines() {
            let trimmed = line.trim_start();
            if skipping {
                if trimmed.starts_with('[') {
                    skipping = false;
                } else {
                    continue;
                }
            }
            if trimmed == header {
                skipping = true;
                continue;
            }
            out.push_str(line);
            out.push('\n');
        }
        out
    }

    #[test]
    fn rejects_unknown_top_level_field() {
        Jail::expect_with(|jail| {
            let body = format!("{MINIMAL_CONFIG}\nbogus_field = 42\n");
            let path = write_config(jail, &body);
            let err = Config::load(&path).unwrap_err();
            assert!(matches!(err, Error::ConfigLoad { .. }));
            Ok(())
        });
    }

    #[test]
    fn rejects_future_config_version() {
        Jail::expect_with(|jail| {
            let body = MINIMAL_CONFIG.replace("config_version = 1", "config_version = 99");
            let path = write_config(jail, &body);
            let err = Config::load(&path).unwrap_err();
            match err {
                Error::ConfigVersionTooNew { found, supported } => {
                    assert_eq!(found, 99);
                    assert_eq!(supported, SUPPORTED_CONFIG_VERSION);
                }
                other => panic!("wrong error: {other:?}"),
            }
            Ok(())
        });
    }

    #[test]
    fn rejects_non_ws_relay_url() {
        Jail::expect_with(|jail| {
            let body = MINIMAL_CONFIG.replace("wss://bsky.network", "http://bsky.network");
            let path = write_config(jail, &body);
            let err = Config::load(&path).unwrap_err();
            assert!(matches!(err, Error::ConfigValidation(_)));
            Ok(())
        });
    }

    #[test]
    fn rejects_non_redis_url() {
        Jail::expect_with(|jail| {
            let body = MINIMAL_CONFIG.replace("redis://localhost:6379", "http://localhost:6379");
            let path = write_config(jail, &body);
            let err = Config::load(&path).unwrap_err();
            assert!(matches!(err, Error::ConfigValidation(_)));
            Ok(())
        });
    }

    #[test]
    fn rejects_max_delay_below_initial() {
        Jail::expect_with(|jail| {
            let body = MINIMAL_CONFIG.replace(
                "reconnect_max_delay_ms = 60000",
                "reconnect_max_delay_ms = 500",
            );
            let path = write_config(jail, &body);
            let err = Config::load(&path).unwrap_err();
            assert!(
                matches!(err, Error::ConfigValidation(s) if s.contains("reconnect_max_delay_ms"))
            );
            Ok(())
        });
    }

    #[test]
    fn rejects_zero_values_that_must_be_positive() {
        for (needle, replacement) in [
            (
                "reconnect_initial_delay_ms = 1000",
                "reconnect_initial_delay_ms = 0",
            ),
            ("failover_threshold = 5", "failover_threshold = 0"),
            ("max_stream_len = 500000", "max_stream_len = 0"),
            ("save_interval_seconds = 5", "save_interval_seconds = 0"),
            ("max_event_size_bytes = 1048576", "max_event_size_bytes = 0"),
        ] {
            Jail::expect_with(|jail| {
                let body = MINIMAL_CONFIG.replace(needle, replacement);
                let path = write_config(jail, &body);
                let err = Config::load(&path).unwrap_err();
                assert!(
                    matches!(err, Error::ConfigValidation(_)),
                    "expected ConfigValidation for {replacement}, got {err:?}",
                );
                Ok(())
            });
        }
    }

    #[test]
    fn env_var_overrides_nested_field() {
        Jail::expect_with(|jail| {
            let path = write_config(jail, MINIMAL_CONFIG);
            jail.set_env("HORIZON_FIREHOSE_REDIS__URL", "redis://override:6380");
            let cfg = Config::load(&path).unwrap();
            assert_eq!(cfg.redis.unwrap().url, "redis://override:6380");
            Ok(())
        });
    }

    #[test]
    fn env_var_overrides_top_level_field() {
        Jail::expect_with(|jail| {
            let path = write_config(jail, MINIMAL_CONFIG);
            jail.set_env("HORIZON_FIREHOSE_CONFIG_VERSION", "1");
            let cfg = Config::load(&path).unwrap();
            assert_eq!(cfg.config_version, 1);
            Ok(())
        });
    }

    #[test]
    fn env_var_can_introduce_invalid_value() {
        Jail::expect_with(|jail| {
            let path = write_config(jail, MINIMAL_CONFIG);
            jail.set_env("HORIZON_FIREHOSE_RELAY__URL", "http://nope");
            let err = Config::load(&path).unwrap_err();
            assert!(matches!(err, Error::ConfigValidation(_)));
            Ok(())
        });
    }

    #[test]
    fn env_var_overrides_with_config_path_env_also_set() {
        // Phase 10.5 finding 5.2: the config-path selector used to live
        // at `HORIZON_FIREHOSE_CONFIG`, which collided with figment's
        // `Env::prefixed("HORIZON_FIREHOSE_").split("__")` — figment
        // would parse it as a top-level field `config` and
        // `deny_unknown_fields` would reject startup. The fix was to
        // move the selector to `HF_CONFIG_PATH` (different namespace).
        // This test pins that: with `HF_CONFIG_PATH` set, startup
        // must succeed.
        Jail::expect_with(|jail| {
            let path = write_config(jail, MINIMAL_CONFIG);
            jail.set_env(CONFIG_PATH_ENV, path.to_str().unwrap());
            let cfg = Config::load(&path).expect("should load when HF_CONFIG_PATH is set");
            assert_eq!(cfg.config_version, 1);
            Ok(())
        });
    }

    #[test]
    fn validates_fallback_relay_urls() {
        Jail::expect_with(|jail| {
            let body = MINIMAL_CONFIG.replace(
                "[relay]\nurl = \"wss://bsky.network\"",
                "[relay]\nurl = \"wss://bsky.network\"\nfallbacks = [\"wss://relay.fyi\", \"http://bad\"]",
            );
            let path = write_config(jail, &body);
            let err = Config::load(&path).unwrap_err();
            assert!(matches!(err, Error::ConfigValidation(s) if s.contains("fallbacks[1]")));
            Ok(())
        });
    }

    #[test]
    fn rejects_invalid_enum_strings() {
        Jail::expect_with(|jail| {
            let body = MINIMAL_CONFIG.replace(
                "on_stale_cursor = \"live_tip\"",
                "on_stale_cursor = \"yolo\"",
            );
            let path = write_config(jail, &body);
            let err = Config::load(&path).unwrap_err();
            assert!(matches!(err, Error::ConfigLoad { .. }));
            Ok(())
        });
    }

    #[test]
    fn rejects_userinfo_in_relay_url() {
        // Phase 8.5 review finding 4.4: userinfo would land in every
        // startup_metrics log and every event's `_relay` field.
        Jail::expect_with(|jail| {
            let body = MINIMAL_CONFIG.replace(
                "url = \"wss://bsky.network\"",
                "url = \"wss://user:pass@bsky.network\"",
            );
            let path = write_config(jail, &body);
            let err = Config::load(&path).unwrap_err();
            match err {
                Error::ConfigValidation(msg) => {
                    assert!(
                        msg.contains("userinfo"),
                        "want userinfo mention; got: {msg}"
                    );
                }
                other => panic!("expected ConfigValidation, got {other:?}"),
            }
            Ok(())
        });
    }

    #[test]
    fn rejects_userinfo_in_relay_fallback_url() {
        Jail::expect_with(|jail| {
            let body = MINIMAL_CONFIG.replace(
                "[relay]\nurl = \"wss://bsky.network\"",
                "[relay]\nurl = \"wss://bsky.network\"\nfallbacks = [\"wss://u@fb\"]",
            );
            let path = write_config(jail, &body);
            let err = Config::load(&path).unwrap_err();
            assert!(matches!(err, Error::ConfigValidation(s) if s.contains("userinfo")));
            Ok(())
        });
    }

    #[test]
    fn rejects_preexisting_cursor_query_param_in_relay_url() {
        // Phase 8.5 review finding 4.1: ws_reader appends `?cursor=N`
        // on reconnect; a pre-existing cursor param would produce a
        // double-cursor URL.
        Jail::expect_with(|jail| {
            let body = MINIMAL_CONFIG.replace(
                "url = \"wss://bsky.network\"",
                "url = \"wss://bsky.network/xrpc/sub?cursor=0\"",
            );
            let path = write_config(jail, &body);
            let err = Config::load(&path).unwrap_err();
            assert!(matches!(err, Error::ConfigValidation(s) if s.contains("cursor=")));
            Ok(())
        });
    }

    #[test]
    fn sanitize_ws_url_strips_userinfo_keeps_path_and_query() {
        assert_eq!(
            sanitize_ws_url("wss://bsky.network/xrpc/com.atproto.sync.subscribeRepos"),
            "wss://bsky.network/xrpc/com.atproto.sync.subscribeRepos"
        );
        assert_eq!(
            sanitize_ws_url("wss://user:pass@host.example/xrpc/sub?x=1"),
            "wss://host.example/xrpc/sub?x=1"
        );
        assert_eq!(sanitize_ws_url("ws://u@host:9443/"), "ws://host:9443/");
        // `@` inside the path must NOT trip the sanitizer — path
        // `@` is legal per RFC 3986.
        assert_eq!(
            sanitize_ws_url("wss://host.example/path/with/@sign"),
            "wss://host.example/path/with/@sign"
        );
    }

    #[test]
    fn redis_url_host_strips_userinfo_and_path() {
        assert_eq!(
            sanitize_redis_host("redis://localhost:6379"),
            "localhost:6379"
        );
        assert_eq!(
            sanitize_redis_host("redis://user:pass@host.example:6380/0"),
            "host.example:6380",
        );
        assert_eq!(
            sanitize_redis_host("rediss://h@host.example:6380"),
            "host.example:6380",
        );
        assert_eq!(sanitize_redis_host("redis://host?timeout=1"), "host",);
    }

    // ─── 0.3.0 sections ───────────────────────────────────────────────

    /// Every key the 0.2.0 `config.example.toml` documents, and none of
    /// the 0.3.0 sections.
    const V02_CONFIG: &str = r#"
config_version = 1

[relay]
url = "wss://bsky.network"
fallbacks = []
reconnect_initial_delay_ms = 1000
reconnect_max_delay_ms = 60000
failover_threshold = 5
failover_cooldown_seconds = 600
tls_extra_ca_file = ""

[redis]
url = "redis://localhost:6379"
stream_key = "firehose:events"
max_stream_len = 500000
cleanup_unknown_cursors = false

[filter]
record_types = []
forward_opless_commits = false

[cursor]
save_interval_seconds = 5
on_stale_cursor = "live_tip"
on_protocol_error = "reconnect_from_live_tip"
relay_reset_after_seconds = 600

[publisher]
max_event_size_bytes = 1048576
on_oversize = "skip_with_log"
publish_sync = false
publish_resume = false

[logging]
level = "info"
format = "json"
"#;

    fn load_body(body: &str) -> Result<Config> {
        let mut out = None;
        Jail::expect_with(|jail| {
            let path = write_config(jail, body);
            out = Some(Config::load(&path));
            Ok(())
        });
        out.unwrap()
    }

    fn validation_message(body: &str) -> String {
        match load_body(body) {
            Err(Error::ConfigValidation(msg)) => msg,
            other => panic!("expected ConfigValidation, got {other:?}"),
        }
    }

    #[test]
    fn a_0_2_0_config_loads_unchanged_with_every_new_option_at_its_default() {
        let cfg = load_body(V02_CONFIG).expect("0.2.0 config must load");
        assert_eq!(cfg.repos, ReposConfig::default());
        assert_eq!(cfg.state, StateConfig::default());
        assert_eq!(cfg.output, OutputConfig::default());
        assert_eq!(cfg.server, ServerConfig::default());
        assert_eq!(cfg.verify, VerifyConfig::default());
        // The defaults are the 0.2.0 behaviour.
        assert_eq!(cfg.repos.mode, ReposMode::All);
        assert_eq!(cfg.output.kind, OutputKind::Redis);
        assert_eq!(cfg.verify.mode, VerifyMode::Off);
        assert!(!cfg.state_required());
        assert!(!cfg.server_enabled());
        assert_eq!(cfg.redis_output().unwrap().stream_key, "firehose:events");
        // And the `_cap` stamp is the 0.2.0 stamp.
        assert_eq!(
            cfg.capabilities().to_json(),
            serde_json::json!({"v": 1, "caps": []})
        );
    }

    #[test]
    fn a_0_2_0_config_with_a_small_event_size_still_loads() {
        // `repos.backfill_entry_bytes` defaults above this limit; the
        // cross-check applies only when backfill can run.
        let body = V02_CONFIG.replace(
            "max_event_size_bytes = 1048576",
            "max_event_size_bytes = 65536",
        );
        load_body(&body).expect("must load");
    }

    #[test]
    fn new_section_defaults_match_the_documented_values() {
        let r = ReposConfig::default();
        assert!(r.dids.is_empty());
        assert!(r.backfill);
        assert_eq!(r.backfill_concurrency, 4);
        assert_eq!(r.backfill_entry_bytes, 524_288);
        assert_eq!(r.max_car_bytes, 268_435_456);
        assert_eq!(r.fetch_timeout_seconds, 300);
        assert_eq!(r.max_buffer_events_per_repo, 100_000);
        assert_eq!(r.backfill_share, 4);
        assert_eq!(r.desynced_retry_hours, 24);
        assert!(!r.allow_private_fetch);
        let s = StateConfig::default();
        assert_eq!(s.dir, "");
        assert_eq!(s.flush_interval_ms, 100);
        let o = OutputConfig::default();
        assert_eq!(o.max_entries, 500_000);
        assert_eq!(o.max_unacked_entries, 5_000_000);
        assert_eq!(o.max_in_flight, 1000);
        assert!(!o.allow_multiple_clients);
        let srv = ServerConfig::default();
        assert_eq!(srv.bind, "127.0.0.1:2480");
        assert_eq!(srv.token, "");
        assert!(!srv.allow_insecure_bind);
        let v = VerifyConfig::default();
        assert_eq!(v.plc_url, "https://plc.directory");
        assert_eq!(v.did_cache_ttl_seconds, 3600);
        assert_eq!(v.did_cache_max_entries, 100_000);
        assert_eq!(v.resolve_timeout_ms, 5000);
        assert_eq!(v.resolve_concurrency, 32);
    }

    #[test]
    fn websocket_output_loads_without_a_redis_section() {
        let body = format!(
            "{}\n[output]\nkind = \"websocket\"\n\n[state]\ndir = \"/tmp/hf-state\"\n",
            strip_section(MINIMAL_CONFIG, "[redis]")
        );
        let cfg = load_body(&body).expect("load");
        assert!(cfg.redis.is_none());
        assert!(cfg.redis_output().is_none());
        assert_eq!(cfg.redis_url_host(), None);
        assert_eq!(cfg.output.kind, OutputKind::Websocket);
        assert!(cfg.state_required());
        assert!(cfg.server_enabled());
    }

    #[test]
    fn websocket_output_ignores_a_leftover_redis_section() {
        // An invalid URL in an unused section is not an error.
        let body = format!(
            "{}\n[output]\nkind = \"websocket\"\n\n[state]\ndir = \"/tmp/hf-state\"\n",
            MINIMAL_CONFIG.replace("redis://localhost:6379", "http://nope")
        );
        let cfg = load_body(&body).expect("load");
        assert!(cfg.redis_output().is_none());
    }

    #[test]
    fn state_dir_is_required_for_websocket_output_and_tracked_mode() {
        let ws = format!("{MINIMAL_CONFIG}\n[output]\nkind = \"websocket\"\n");
        assert!(validation_message(&ws).contains("state.dir"));
        let tracked = format!("{MINIMAL_CONFIG}\n[repos]\nmode = \"tracked\"\n");
        assert!(validation_message(&tracked).contains("state.dir"));
        // Blank is unset.
        let blank =
            format!("{MINIMAL_CONFIG}\n[repos]\nmode = \"tracked\"\n\n[state]\ndir = \"  \"\n");
        assert!(validation_message(&blank).contains("state.dir"));
    }

    #[test]
    fn backfill_entry_bytes_must_be_below_the_event_size_limit_when_backfill_runs() {
        let base = format!("{MINIMAL_CONFIG}\n[state]\ndir = \"/tmp/hf-state\"\n");
        let equal =
            format!("{base}\n[repos]\nmode = \"tracked\"\nbackfill_entry_bytes = 1048576\n");
        let msg = validation_message(&equal);
        assert!(msg.contains("repos.backfill_entry_bytes"), "{msg}");
        assert!(msg.contains("publisher.max_event_size_bytes"), "{msg}");
        // One byte under the limit is accepted.
        let under =
            format!("{base}\n[repos]\nmode = \"tracked\"\nbackfill_entry_bytes = 1048575\n");
        load_body(&under).expect("just under the limit loads");
        // Without backfill the two settings are unrelated.
        let no_backfill = format!(
            "{base}\n[repos]\nmode = \"tracked\"\nbackfill = false\nbackfill_entry_bytes = 1048576\n"
        );
        load_body(&no_backfill).expect("no backfill, no cross-check");
    }

    #[test]
    fn tracked_mode_validates_seed_dids_and_all_mode_ignores_them() {
        let base = format!("{MINIMAL_CONFIG}\n[state]\ndir = \"/tmp/hf-state\"\n");
        let bad = format!(
            "{base}\n[repos]\nmode = \"tracked\"\ndids = [\"did:plc:ewvi7nxzyoun6zhxrhs64oiz\", \"not-a-did\"]\n"
        );
        assert!(validation_message(&bad).contains("repos.dids[1]"));
        let good = format!(
            "{base}\n[repos]\nmode = \"tracked\"\ndids = [\"did:plc:ewvi7nxzyoun6zhxrhs64oiz\"]\n"
        );
        let cfg = load_body(&good).expect("load");
        assert_eq!(cfg.repos.dids.len(), 1);
        assert_eq!(
            cfg.capabilities().caps(),
            vec!["tracked", "backfill"],
            "tracked mode with backfill stamps both caps"
        );
        // In `all` mode the list is not inspected at all.
        let ignored = format!("{MINIMAL_CONFIG}\n[repos]\ndids = [\"not-a-did\"]\n");
        load_body(&ignored).expect("dids are ignored in all mode");
    }

    #[test]
    fn non_loopback_bind_without_a_token_is_refused() {
        let open = format!("{MINIMAL_CONFIG}\n[server]\nbind = \"0.0.0.0:2480\"\n");
        let msg = validation_message(&open);
        assert!(msg.contains("server.token"), "{msg}");
        assert!(msg.contains("allow_insecure_bind"), "{msg}");
        // Each of the three ways out works.
        load_body(&format!(
            "{MINIMAL_CONFIG}\n[server]\nbind = \"0.0.0.0:2480\"\ntoken = \"s3cret\"\n"
        ))
        .expect("token set");
        load_body(&format!(
            "{MINIMAL_CONFIG}\n[server]\nbind = \"0.0.0.0:2480\"\nallow_insecure_bind = true\n"
        ))
        .expect("explicitly insecure");
        load_body(&format!(
            "{MINIMAL_CONFIG}\n[server]\nbind = \"[::1]:2480\"\n"
        ))
        .expect("IPv6 loopback");
        // A non-address is rejected outright.
        let msg = validation_message(&format!(
            "{MINIMAL_CONFIG}\n[server]\nbind = \"localhost\"\n"
        ));
        assert!(msg.contains("server.bind"), "{msg}");
    }

    #[test]
    fn rejects_bad_values_in_the_new_sections() {
        for (section, line, needle) in [
            (
                "[repos]",
                "backfill_concurrency = 0",
                "repos.backfill_concurrency",
            ),
            ("[repos]", "backfill_share = 0", "repos.backfill_share"),
            ("[repos]", "max_car_bytes = 0", "repos.max_car_bytes"),
            (
                "[state]",
                "flush_interval_ms = 0",
                "state.flush_interval_ms",
            ),
            ("[output]", "max_entries = 0", "output.max_entries"),
            ("[output]", "max_in_flight = 0", "output.max_in_flight"),
            (
                "[output]",
                "max_entries = 10\nmax_unacked_entries = 5",
                "output.max_unacked_entries",
            ),
            ("[verify]", "plc_url = \"plc.directory\"", "verify.plc_url"),
            (
                "[verify]",
                "resolve_concurrency = 0",
                "verify.resolve_concurrency",
            ),
            (
                "[verify]",
                "did_cache_max_entries = 0",
                "verify.did_cache_max_entries",
            ),
        ] {
            let msg = validation_message(&format!("{MINIMAL_CONFIG}\n{section}\n{line}\n"));
            assert!(msg.contains(needle), "expected {needle} in: {msg}");
        }
        // Enum strings and unknown keys are parse errors.
        for body in [
            format!("{MINIMAL_CONFIG}\n[repos]\nmode = \"some\"\n"),
            format!("{MINIMAL_CONFIG}\n[output]\nkind = \"kafka\"\n"),
            format!("{MINIMAL_CONFIG}\n[verify]\nmode = \"strict\"\n"),
            format!("{MINIMAL_CONFIG}\n[server]\nport = 1\n"),
        ] {
            assert!(matches!(load_body(&body), Err(Error::ConfigLoad { .. })));
        }
    }

    #[test]
    fn verified_cap_is_stamped_only_in_drop_mode() {
        let warn = load_body(&format!("{MINIMAL_CONFIG}\n[verify]\nmode = \"warn\"\n")).unwrap();
        assert!(warn.capabilities().caps().is_empty());
        let drop = load_body(&format!("{MINIMAL_CONFIG}\n[verify]\nmode = \"drop\"\n")).unwrap();
        assert_eq!(drop.capabilities().caps(), vec!["verified"]);
    }

    #[test]
    fn env_var_can_set_a_new_section() {
        Jail::expect_with(|jail| {
            let path = write_config(jail, MINIMAL_CONFIG);
            jail.set_env("HORIZON_FIREHOSE_OUTPUT__KIND", "websocket");
            jail.set_env("HORIZON_FIREHOSE_STATE__DIR", "/tmp/hf-state");
            let cfg = Config::load(&path).unwrap();
            assert_eq!(cfg.output.kind, OutputKind::Websocket);
            assert_eq!(cfg.state.dir, "/tmp/hf-state");
            Ok(())
        });
    }

    #[test]
    fn example_config_file_loads() {
        // Our shipped config.example.toml must parse and validate.
        // Wrapped in `Jail` so it serialises with the other env-var
        // tests — `Config::load` merges process env vars, and other
        // tests' temporary `HORIZON_FIREHOSE_*` settings would
        // otherwise race in here when tests run in parallel.
        Jail::expect_with(|_jail| {
            let example = Path::new(env!("CARGO_MANIFEST_DIR")).join("config.example.toml");
            let cfg = Config::load(&example).expect("example config loads");
            assert_eq!(cfg.config_version, SUPPORTED_CONFIG_VERSION);
            // The example writes out every key of the 0.3.0 sections
            // with its default, so copying the file changes nothing.
            // A default that moves without the example (or the other
            // way round) fails here.
            assert_eq!(cfg.repos, ReposConfig::default());
            assert_eq!(cfg.state, StateConfig::default());
            assert_eq!(cfg.output, OutputConfig::default());
            assert_eq!(cfg.server, ServerConfig::default());
            assert_eq!(cfg.verify, VerifyConfig::default());
            let text = std::fs::read_to_string(&example).unwrap();
            for key in [
                "allow_private_fetch",
                "did_cache_max_entries",
                "backfill_entry_bytes",
                "max_unacked_entries",
                "allow_insecure_bind",
                "flush_interval_ms",
            ] {
                assert!(
                    text.lines()
                        .any(|line| line.trim_start().starts_with(&format!("{key} ="))),
                    "config.example.toml does not set {key}"
                );
            }
            Ok(())
        });
    }
}
