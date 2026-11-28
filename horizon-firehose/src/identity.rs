//! DID resolution: from a DID to the account's PDS endpoint and its
//! repo signing key.
//!
//! [`Identity`] wraps one `proto_blue_identity::DidResolver` with an
//! in-memory document cache ([`BoundedDidCache`]). Entries older than
//! `verify.did_cache_ttl_seconds` are served while they are refreshed in
//! the background; entries older than 24 h are fetched again before
//! they are used. The cache holds at most `verify.did_cache_max_entries`
//! documents; past that, the one used least recently is dropped.
//! `did:plc` goes to `verify.plc_url`, `did:web` to the host named in
//! the DID.
//!
//! One instance is shared by the verifier stage and the backfill
//! workers, through [`RepoResolver`], which is also what tests replace.
//!
//! On top of the resolver it adds:
//!
//! - **Single-flight.** Concurrent lookups of one DID that is not in
//!   the cache share one request to the directory. The request runs as
//!   its own task, so a caller that goes away does not cancel it for
//!   the others.
//! - **Invalidation.** [`RepoResolver::invalidate`] drops a DID's
//!   cached document (the verifier calls it for every `#identity`
//!   event). A request that was already under way for that DID still
//!   answers whoever was waiting for it, but its result is not cached.
//! - **Bounded forced refresh.** `resolve(did, true)` is what a caller
//!   uses after a signature did not verify: the key may have been
//!   rotated since the document was cached. It joins the request in
//!   progress for that DID if there is one, and starts one otherwise,
//!   but a forced request is started at most once per DID per
//!   [`FORCED_REFRESH_INTERVAL`]. Inside that window the call fetches
//!   nothing and answers with whatever is cached now (which is the
//!   result of the recent forced request). The limit caps directory
//!   load from forged traffic. It never limits how many callers may
//!   retry against the newest key.
//!
//! # Untrusted hosts
//!
//! The directory (`verify.plc_url`) is operator configuration. The host
//! of a `did:web` DID is not: it is fetched through a client restricted
//! by [`crate::fetch_guard`] (https, public addresses only, at most
//! three redirects and each held to the same rules), and a refused
//! host, at the first request or after a redirect, is reported as
//! [`ResolveError::Refused`]. A document is read up to
//! [`MAX_DOCUMENT_BYTES`].

use std::cell::Cell;
use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use futures_util::FutureExt;
use futures_util::future::{BoxFuture, Shared};
use proto_blue_common::DidDocument;
use proto_blue_common::fetch::{
    FetchError, FetchHandler, HttpHeaders, HttpMethod, HttpRequest, HttpResponse,
};
use proto_blue_identity::{CacheResult, DidCache, DidResolver, IdentityError};
use tokio::time::Instant;

use crate::fetch_guard::{self, FetchPolicy, Lookup};

/// Documents older than this are never served from the cache.
const CACHE_MAX_AGE_MS: u64 = 24 * 3600 * 1000;

/// A forced refresh of one DID's document is started at most once in
/// this long.
pub const FORCED_REFRESH_INTERVAL: Duration = Duration::from_secs(60);

/// A DID document larger than this is not read.
pub const MAX_DOCUMENT_BYTES: usize = 1024 * 1024;

/// Above this many entries, the record of recent forced refreshes is
/// pruned of the ones whose window has passed.
const FORCED_PRUNE_AT: usize = 16_384;

/// What a DID document says about an account's repo.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedRepo {
    /// The PDS endpoint (`https://host`), if the document names one.
    pub pds: Option<String>,
    /// The repo signing key as `did:key:z…`, if the document has one.
    pub signing_key: Option<String>,
}

impl ResolvedRepo {
    fn of(doc: &DidDocument) -> Self {
        Self {
            pds: proto_blue_common::get_pds_endpoint(doc),
            signing_key: proto_blue_common::get_signing_did_key(doc),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ResolveError {
    /// The DID does not exist, or was tombstoned.
    #[error("the DID does not resolve")]
    NotFound,
    /// The DID's document lives on a host this process must not fetch
    /// from (a `did:web` host that is not public `https`).
    #[error("the DID's document is on a host that may not be fetched from")]
    Refused,
    /// The lookup failed (timeout, directory error, malformed
    /// document). Worth trying again.
    #[error("DID resolution failed: {0}")]
    Failed(String),
}

/// Resolves a DID to its repo's location and signing key.
pub trait RepoResolver: Send + Sync + 'static {
    /// With `refresh`, the caller has seen a signature fail against the
    /// key it had: the document is fetched again, subject to the limits
    /// described in the module docs.
    fn resolve(
        &self,
        did: &str,
        refresh: bool,
    ) -> impl Future<Output = Result<ResolvedRepo, ResolveError>> + Send;

    /// Forget what is cached for `did`: its document changed.
    fn invalidate(&self, did: &str) -> impl Future<Output = ()> + Send;
}

/// One cached document.
struct CacheEntry {
    doc: DidDocument,
    /// When it was cached (Unix milliseconds).
    updated_at: u64,
    /// Its place in the use order; the key of its `order` entry.
    stamp: u64,
}

#[derive(Default)]
struct CacheState {
    entries: HashMap<String, CacheEntry>,
    /// Use stamp → DID. The first entry is the one used least recently.
    order: BTreeMap<u64, String>,
    next_stamp: u64,
}

impl CacheState {
    fn stamp(&mut self) -> u64 {
        let stamp = self.next_stamp;
        self.next_stamp += 1;
        stamp
    }

    fn remove(&mut self, did: &str) {
        if let Some(entry) = self.entries.remove(did) {
            self.order.remove(&entry.stamp);
        }
    }
}

type Clock = Box<dyn Fn() -> u64 + Send + Sync>;

fn system_now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// The DID-document cache under the resolver: proto-blue's `DidCache`
/// with a limit on how many documents it holds.
///
/// Time works as in proto-blue's own in-memory cache. An entry older
/// than the stale TTL is reported `stale` (the resolver serves it and
/// refreshes it in the background); one older than the max TTL is
/// reported `expired` (the resolver fetches before it answers). Neither
/// removes the entry.
///
/// What is added is the bound. Caching a document for a DID that is not
/// in the cache, when the cache is full, first drops the entry that was
/// used least recently, where "used" means cached or returned by a
/// lookup while not expired. Without the bound, verifying the whole
/// network would keep one document per account ever seen for the life
/// of the process.
pub struct BoundedDidCache {
    stale_ttl_ms: u64,
    max_ttl_ms: u64,
    max_entries: usize,
    state: std::sync::Mutex<CacheState>,
    now_ms: Clock,
}

impl BoundedDidCache {
    /// A cache of at most `max_entries` documents (at least one).
    pub fn new(stale_ttl_ms: u64, max_ttl_ms: u64, max_entries: usize) -> Self {
        Self::with_clock(
            stale_ttl_ms,
            max_ttl_ms,
            max_entries,
            Box::new(system_now_ms),
        )
    }

    /// [`BoundedDidCache::new`] reading the time (Unix milliseconds)
    /// from `now_ms`.
    fn with_clock(stale_ttl_ms: u64, max_ttl_ms: u64, max_entries: usize, now_ms: Clock) -> Self {
        Self {
            stale_ttl_ms,
            max_ttl_ms,
            max_entries: max_entries.max(1),
            state: std::sync::Mutex::new(CacheState::default()),
            now_ms,
        }
    }

    fn state(&self) -> std::sync::MutexGuard<'_, CacheState> {
        // Nothing done under this lock can leave the two maps
        // disagreeing halfway, so a poisoned lock is still usable.
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Documents held now.
    pub fn len(&self) -> usize {
        self.state().entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn insert(&self, did: String, doc: DidDocument) {
        let updated_at = (self.now_ms)();
        let mut state = self.state();
        state.remove(&did);
        while state.entries.len() >= self.max_entries {
            let Some((_, oldest)) = state.order.pop_first() else {
                break;
            };
            state.entries.remove(&oldest);
        }
        let stamp = state.stamp();
        state.order.insert(stamp, did.clone());
        state.entries.insert(
            did,
            CacheEntry {
                doc,
                updated_at,
                stamp,
            },
        );
    }

    fn lookup(&self, did: String) -> Option<CacheResult> {
        let now = (self.now_ms)();
        let mut state = self.state();
        let (updated_at, old_stamp, doc) = {
            let entry = state.entries.get(&did)?;
            (entry.updated_at, entry.stamp, entry.doc.clone())
        };
        let expired = now > updated_at.saturating_add(self.max_ttl_ms);
        let stale = now > updated_at.saturating_add(self.stale_ttl_ms);
        if !expired {
            // A document that was just served is the most recently
            // used one.
            let stamp = state.stamp();
            state.order.remove(&old_stamp);
            state.order.insert(stamp, did.clone());
            if let Some(entry) = state.entries.get_mut(&did) {
                entry.stamp = stamp;
            }
        }
        Some(CacheResult {
            did,
            doc,
            updated_at,
            stale,
            expired,
        })
    }
}

impl DidCache for BoundedDidCache {
    fn cache_did(
        &self,
        did: &str,
        doc: DidDocument,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        let did = did.to_string();
        Box::pin(async move { self.insert(did, doc) })
    }

    fn check_cache(
        &self,
        did: &str,
    ) -> Pin<Box<dyn Future<Output = Option<CacheResult>> + Send + '_>> {
        let did = did.to_string();
        Box::pin(async move { self.lookup(did) })
    }

    fn clear_entry(&self, did: &str) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        let did = did.to_string();
        Box::pin(async move { self.state().remove(&did) })
    }

    fn clear(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(async move {
            let mut state = self.state();
            state.entries.clear();
            state.order.clear();
        })
    }
}

tokio::task_local! {
    /// Set by [`GuardedFetcher`] when it refuses a target, read by the
    /// lookup task that called it. The resolver reports an unreachable
    /// `did:web` host as "not found", which would hide the refusal.
    static REFUSED: Cell<bool>;
}

fn note_refusal() {
    let _ = REFUSED.try_with(|refused| refused.set(true));
}

/// What a `did:web` document URL ends with. A directory URL
/// (`{plc_url}/{did}`) never does: a DID has no `/` in it.
const DID_WEB_SUFFIX: &str = "/.well-known/did.json";

/// The HTTP transport under the resolver: the directory through a plain
/// client, `did:web` hosts through the restricted one.
struct GuardedFetcher {
    directory: reqwest::Client,
    web: reqwest::Client,
    policy: FetchPolicy,
}

impl GuardedFetcher {
    async fn get(&self, req: HttpRequest) -> Result<HttpResponse, FetchError> {
        if req.method != HttpMethod::Get {
            return Err(FetchError::Other(
                "only GET is used for DID resolution".into(),
            ));
        }
        let with_headers = |mut builder: reqwest::RequestBuilder| {
            for (name, value) in &req.headers {
                builder = builder.header(name, value);
            }
            builder
        };
        let request_failed = |err: reqwest::Error| {
            if err.is_timeout() {
                FetchError::Timeout
            } else {
                FetchError::Network(err.to_string())
            }
        };
        let mut response = if req.url.ends_with(DID_WEB_SUFFIX) {
            // A host the DID names: checked, and so is every redirect.
            let url = fetch_guard::check_url(&req.url, self.policy).map_err(|refused| {
                note_refusal();
                FetchError::Network(refused.to_string())
            })?;
            fetch_guard::get(&self.web, url, self.policy, with_headers)
                .await
                .map_err(|err| match err {
                    fetch_guard::GetError::Request(err) => request_failed(err),
                    refused => {
                        note_refusal();
                        FetchError::Network(refused.to_string())
                    }
                })?
        } else {
            with_headers(self.directory.get(&req.url))
                .send()
                .await
                .map_err(request_failed)?
        };
        let status = response.status().as_u16();
        let mut body = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|err| FetchError::Body(err.to_string()))?
        {
            if body.len().saturating_add(chunk.len()) > MAX_DOCUMENT_BYTES {
                return Err(FetchError::Body(format!(
                    "the response is larger than {MAX_DOCUMENT_BYTES} bytes"
                )));
            }
            body.extend_from_slice(&chunk);
        }
        Ok(HttpResponse {
            status,
            headers: HttpHeaders::new(),
            body,
        })
    }
}

// `FetchHandler` is declared with `#[async_trait]`; this is the
// signature that macro produces, written out.
impl FetchHandler for GuardedFetcher {
    fn fetch<'life0, 'async_trait>(
        &'life0 self,
        req: HttpRequest,
    ) -> Pin<Box<dyn Future<Output = Result<HttpResponse, FetchError>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(self.get(req))
    }
}

type Outcome = Result<ResolvedRepo, ResolveError>;
type Flight = Shared<BoxFuture<'static, Outcome>>;

#[derive(Default)]
struct State {
    /// The request in progress for a DID, with its id.
    flights: HashMap<String, (u64, Flight)>,
    next_flight: u64,
    /// When the last forced request for a DID was started.
    forced: HashMap<String, Instant>,
}

struct Inner {
    resolver: DidResolver,
    cache: Arc<BoundedDidCache>,
    state: tokio::sync::Mutex<State>,
    forced_interval: Duration,
}

/// The production resolver.
#[derive(Clone)]
pub struct Identity {
    inner: Arc<Inner>,
}

/// The PLC directory answers a tombstoned DID with 410 Gone, and
/// proto-blue's resolver reports any non-404 failure status as
/// `IdentityError::Other("PLC directory returned status <code>")`.
///
/// **This match is coupled to that wording at the pinned proto-blue
/// revision.** If a later revision rewords the error, a tombstoned DID
/// stops being `NotFound` (the repo would sit in `error` with a backoff
/// instead of `desynced`). The test
/// `a_tombstoned_did_from_the_directory_leaves_the_repo_desynced` in
/// `backfill_test.rs` runs the real resolver against a directory that
/// answers 410, so such a change fails the build instead of passing
/// unnoticed. When it fails after a pin bump, update this match.
fn is_tombstoned(err: &IdentityError) -> bool {
    matches!(err, IdentityError::Other(message) if message.ends_with("status 410"))
}

fn user_agent() -> &'static str {
    concat!("horizon-firehose/", env!("CARGO_PKG_VERSION"))
}

impl Identity {
    /// The resolver for this configuration. `policy` restricts where a
    /// `did:web` document may be fetched from.
    pub fn new(
        cfg: &crate::config::VerifyConfig,
        policy: FetchPolicy,
    ) -> Result<Self, reqwest::Error> {
        Self::with_options(
            cfg,
            policy,
            FORCED_REFRESH_INTERVAL,
            fetch_guard::system_lookup(),
        )
    }

    /// [`Identity::new`] with the forced-refresh interval and the name
    /// lookup of the restricted client given.
    pub fn with_options(
        cfg: &crate::config::VerifyConfig,
        policy: FetchPolicy,
        forced_interval: Duration,
        lookup: Lookup,
    ) -> Result<Self, reqwest::Error> {
        let web = fetch_guard::restrict_with_lookup(
            reqwest::Client::builder()
                .user_agent(user_agent())
                .connect_timeout(Duration::from_millis(cfg.resolve_timeout_ms.max(1))),
            policy,
            lookup,
        )
        .build()?;
        Self::with_web_client(cfg, policy, forced_interval, web)
    }

    /// [`Identity::with_options`] with the restricted client for
    /// `did:web` hosts given. It must have been built for `policy`.
    pub(crate) fn with_web_client(
        cfg: &crate::config::VerifyConfig,
        policy: FetchPolicy,
        forced_interval: Duration,
        web: reqwest::Client,
    ) -> Result<Self, reqwest::Error> {
        let directory = reqwest::Client::builder()
            .user_agent(user_agent())
            .connect_timeout(Duration::from_millis(cfg.resolve_timeout_ms.max(1)))
            .build()?;
        let cache = Arc::new(BoundedDidCache::new(
            cfg.did_cache_ttl_seconds.saturating_mul(1000),
            CACHE_MAX_AGE_MS,
            usize::try_from(cfg.did_cache_max_entries).unwrap_or(usize::MAX),
        ));
        let shared_cache: Arc<dyn DidCache> = cache.clone();
        let resolver = DidResolver::with_fetch_handler(
            Some(cfg.plc_url.trim_end_matches('/')),
            cfg.resolve_timeout_ms,
            Some(shared_cache),
            Arc::new(GuardedFetcher {
                directory,
                web,
                policy,
            }),
        );
        Ok(Self {
            inner: Arc::new(Inner {
                resolver,
                cache,
                state: tokio::sync::Mutex::new(State::default()),
                forced_interval,
            }),
        })
    }

    /// Documents in the cache now (the `did_cache_entries` metric).
    pub fn cached_documents(&self) -> u64 {
        self.inner.cache.len() as u64
    }

    /// The cached document's answer, if there is a usable one. A stale
    /// entry is served and refreshed in the background.
    async fn cached(&self, did: &str) -> Option<ResolvedRepo> {
        let hit = self.inner.cache.check_cache(did).await?;
        if hit.expired {
            return None;
        }
        if hit.stale {
            // The resolver serves the same entry and starts its
            // background refresh (one per DID at a time).
            let _ = self.inner.resolver.resolve(did, false).await;
        }
        Some(ResolvedRepo::of(&hit.doc))
    }

    /// The request to join for a forced refresh of `did`, or `None`
    /// when one was started too recently and nothing is in progress.
    async fn forced_flight(&self, did: &str) -> Option<Flight> {
        let mut state = self.inner.state.lock().await;
        if let Some((_, flight)) = state.flights.get(did) {
            return Some(flight.clone());
        }
        let now = Instant::now();
        let interval = self.inner.forced_interval;
        if state
            .forced
            .get(did)
            .is_some_and(|last| now.duration_since(*last) < interval)
        {
            return None;
        }
        if state.forced.len() >= FORCED_PRUNE_AT {
            state
                .forced
                .retain(|_, last| now.duration_since(*last) < interval);
        }
        state.forced.insert(did.to_string(), now);
        Some(self.start_flight(&mut state, did))
    }

    /// The request in progress for `did`, started now if there is none.
    async fn flight(&self, did: &str) -> Flight {
        let mut state = self.inner.state.lock().await;
        if let Some((_, flight)) = state.flights.get(did) {
            return flight.clone();
        }
        self.start_flight(&mut state, did)
    }

    /// Start a request for `did` as its own task and register it.
    fn start_flight(&self, state: &mut State, did: &str) -> Flight {
        let id = state.next_flight;
        state.next_flight += 1;

        let inner = self.inner.clone();
        let task_did = did.to_string();
        let task = tokio::spawn(REFUSED.scope(Cell::new(false), async move {
            let did = task_did;
            let fetched = inner.resolver.resolve_no_cache(&did).await;
            let refused = REFUSED.with(Cell::get);
            // Still the registered request for this DID? Not if the DID
            // was invalidated meanwhile: then the answer goes to the
            // callers that were waiting, and not into the cache.
            let mut state = inner.state.lock().await;
            let current = state.flights.get(&did).is_some_and(|(fid, _)| *fid == id);
            if current {
                state.flights.remove(&did);
            }
            match fetched {
                Ok(Some(doc)) => {
                    let repo = ResolvedRepo::of(&doc);
                    if current {
                        inner.cache.cache_did(&did, doc).await;
                    }
                    Ok(repo)
                }
                Ok(None) => {
                    if current {
                        inner.cache.clear_entry(&did).await;
                    }
                    if refused {
                        Err(ResolveError::Refused)
                    } else {
                        Err(ResolveError::NotFound)
                    }
                }
                Err(err) if is_tombstoned(&err) => {
                    if current {
                        inner.cache.clear_entry(&did).await;
                    }
                    Err(ResolveError::NotFound)
                }
                Err(err) => Err(ResolveError::Failed(err.to_string())),
            }
        }));

        let inner = self.inner.clone();
        let wait_did = did.to_string();
        let flight: Flight = async move {
            match task.await {
                Ok(outcome) => outcome,
                Err(join) => {
                    // The task died without unregistering itself.
                    let mut state = inner.state.lock().await;
                    if state
                        .flights
                        .get(&wait_did)
                        .is_some_and(|(fid, _)| *fid == id)
                    {
                        state.flights.remove(&wait_did);
                    }
                    Err(ResolveError::Failed(format!(
                        "the resolution task ended early: {join}"
                    )))
                }
            }
        }
        .boxed()
        .shared();
        state.flights.insert(did.to_string(), (id, flight.clone()));
        flight
    }
}

impl RepoResolver for Identity {
    async fn resolve(&self, did: &str, refresh: bool) -> Result<ResolvedRepo, ResolveError> {
        // DIDs reach this from firehose frames too. One that is not a
        // DID cannot resolve, and is never put into a URL.
        if proto_blue_syntax::Did::new(did).is_err() {
            return Err(ResolveError::NotFound);
        }
        if refresh && let Some(flight) = self.forced_flight(did).await {
            return flight.await;
        }
        if let Some(repo) = self.cached(did).await {
            return Ok(repo);
        }
        self.flight(did).await.await
    }

    async fn invalidate(&self, did: &str) {
        let mut state = self.inner.state.lock().await;
        state.flights.remove(did);
        self.inner.cache.clear_entry(did).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn doc(did: &str) -> DidDocument {
        proto_blue_common::parse_did_document(&format!(
            r#"{{"id": "{did}", "verificationMethod": [], "service": []}}"#
        ))
        .unwrap()
    }

    /// A cache whose clock the test moves.
    fn clocked(
        stale_ttl_ms: u64,
        max_ttl_ms: u64,
        max_entries: usize,
    ) -> (BoundedDidCache, Arc<std::sync::atomic::AtomicU64>) {
        let now = Arc::new(std::sync::atomic::AtomicU64::new(1_000_000));
        let clock = now.clone();
        let cache = BoundedDidCache::with_clock(
            stale_ttl_ms,
            max_ttl_ms,
            max_entries,
            Box::new(move || clock.load(std::sync::atomic::Ordering::SeqCst)),
        );
        (cache, now)
    }

    /// Which of `dids` the cache holds, looked at without touching the
    /// use order.
    fn held(cache: &BoundedDidCache, dids: &[&str]) -> Vec<String> {
        let state = cache.state();
        dids.iter()
            .filter(|did| state.entries.contains_key(**did))
            .map(|did| did.to_string())
            .collect()
    }

    #[tokio::test]
    async fn the_cache_stays_at_its_bound_and_drops_the_least_recently_used() {
        let (cache, _) = clocked(3_600_000, 86_400_000, 3);
        assert!(cache.is_empty());
        cache.cache_did("did:plc:a", doc("did:plc:a")).await;
        cache.cache_did("did:plc:b", doc("did:plc:b")).await;
        cache.cache_did("did:plc:c", doc("did:plc:c")).await;
        assert_eq!(cache.len(), 3);

        // `a` is the oldest insert, but it is used now; `b` becomes the
        // least recently used.
        assert_eq!(
            cache.check_cache("did:plc:a").await.unwrap().doc.id,
            "did:plc:a"
        );
        cache.cache_did("did:plc:d", doc("did:plc:d")).await;
        assert_eq!(cache.len(), 3, "the bound holds");
        assert_eq!(
            held(
                &cache,
                &["did:plc:a", "did:plc:b", "did:plc:c", "did:plc:d"]
            ),
            ["did:plc:a", "did:plc:c", "did:plc:d"],
            "the least recently used entry is the one dropped"
        );
        assert!(cache.check_cache("did:plc:b").await.is_none());

        // Far past the bound: the size never exceeds it, and what is
        // left is exactly the newest three.
        for n in 0..500 {
            let did = format!("did:plc:n{n}");
            cache.cache_did(&did, doc(&did)).await;
            assert!(cache.len() <= 3);
        }
        assert_eq!(cache.len(), 3);
        assert_eq!(
            held(
                &cache,
                &[
                    "did:plc:a",
                    "did:plc:d",
                    "did:plc:n496",
                    "did:plc:n497",
                    "did:plc:n498",
                    "did:plc:n499"
                ]
            ),
            ["did:plc:n497", "did:plc:n498", "did:plc:n499"]
        );
        // The use order holds one entry per document, no more.
        assert_eq!(cache.state().order.len(), 3);
    }

    #[tokio::test]
    async fn caching_a_did_again_replaces_it_without_dropping_another() {
        let (cache, now) = clocked(1_000, 10_000, 2);
        cache.cache_did("did:plc:a", doc("did:plc:a")).await;
        cache.cache_did("did:plc:b", doc("did:plc:b")).await;
        now.store(1_000_500, std::sync::atomic::Ordering::SeqCst);
        // A refresh of `a` at the bound: `b` must stay.
        cache.cache_did("did:plc:a", doc("did:plc:a")).await;
        assert_eq!(cache.len(), 2);
        assert_eq!(cache.state().order.len(), 2);
        assert_eq!(
            cache.check_cache("did:plc:a").await.unwrap().updated_at,
            1_000_500,
            "the refreshed document carries the new time"
        );
        assert!(cache.check_cache("did:plc:b").await.is_some());
        // Both were just read, `a` first, so `a` is now the least
        // recently used.
        cache.cache_did("did:plc:c", doc("did:plc:c")).await;
        assert_eq!(
            held(&cache, &["did:plc:a", "did:plc:b", "did:plc:c"]),
            ["did:plc:b", "did:plc:c"]
        );
    }

    #[tokio::test]
    async fn stale_and_expired_follow_the_two_ttls_and_remove_nothing() {
        let (cache, now) = clocked(1_000, 10_000, 8);
        let at = |ms: u64| now.store(1_000_000 + ms, std::sync::atomic::Ordering::SeqCst);
        cache.cache_did("did:plc:a", doc("did:plc:a")).await;

        let fresh = cache.check_cache("did:plc:a").await.unwrap();
        assert_eq!(fresh.did, "did:plc:a");
        assert_eq!(fresh.updated_at, 1_000_000);
        assert!(!fresh.stale && !fresh.expired);

        // Exactly at the stale TTL it is not stale yet; one past, it is.
        at(1_000);
        let hit = cache.check_cache("did:plc:a").await.unwrap();
        assert!(!hit.stale && !hit.expired);
        at(1_001);
        let hit = cache.check_cache("did:plc:a").await.unwrap();
        assert!(hit.stale && !hit.expired);

        // The same at the max TTL.
        at(10_000);
        let hit = cache.check_cache("did:plc:a").await.unwrap();
        assert!(hit.stale && !hit.expired);
        at(10_001);
        let hit = cache.check_cache("did:plc:a").await.unwrap();
        assert!(hit.stale && hit.expired);
        assert_eq!(hit.updated_at, 1_000_000, "a lookup never renews an entry");
        assert_eq!(cache.len(), 1, "an expired entry is reported, not removed");

        // Caching it again starts both clocks over.
        cache.cache_did("did:plc:a", doc("did:plc:a")).await;
        let hit = cache.check_cache("did:plc:a").await.unwrap();
        assert!(!hit.stale && !hit.expired);
    }

    #[tokio::test]
    async fn an_expired_entry_is_not_kept_alive_by_lookups() {
        let (cache, now) = clocked(1_000, 10_000, 2);
        cache.cache_did("did:plc:old", doc("did:plc:old")).await;
        now.store(1_020_000, std::sync::atomic::Ordering::SeqCst);
        cache.cache_did("did:plc:new", doc("did:plc:new")).await;
        // Reading the expired entry does not make it the most recently
        // used one, so it is the one that goes.
        assert!(cache.check_cache("did:plc:old").await.unwrap().expired);
        cache.cache_did("did:plc:newer", doc("did:plc:newer")).await;
        assert_eq!(
            held(&cache, &["did:plc:old", "did:plc:new", "did:plc:newer"]),
            ["did:plc:new", "did:plc:newer"]
        );
    }

    #[tokio::test]
    async fn clearing_removes_entries_and_their_place_in_the_use_order() {
        let (cache, _) = clocked(1_000, 10_000, 2);
        cache.cache_did("did:plc:a", doc("did:plc:a")).await;
        cache.cache_did("did:plc:b", doc("did:plc:b")).await;
        cache.clear_entry("did:plc:a").await;
        cache.clear_entry("did:plc:never").await;
        assert_eq!(cache.len(), 1);
        assert_eq!(cache.state().order.len(), 1);
        // The freed place is usable: nothing is dropped for `c`.
        cache.cache_did("did:plc:c", doc("did:plc:c")).await;
        assert_eq!(
            held(&cache, &["did:plc:a", "did:plc:b", "did:plc:c"]),
            ["did:plc:b", "did:plc:c"]
        );
        cache.clear().await;
        assert!(cache.is_empty());
        assert!(cache.state().order.is_empty());
        assert!(cache.check_cache("did:plc:b").await.is_none());
    }

    #[tokio::test]
    async fn the_system_clock_cache_reports_a_fresh_entry_as_fresh() {
        let cache = BoundedDidCache::new(3_600_000, 86_400_000, 0);
        // A bound of zero is treated as one.
        cache.cache_did("did:plc:a", doc("did:plc:a")).await;
        cache.cache_did("did:plc:b", doc("did:plc:b")).await;
        assert_eq!(cache.len(), 1);
        let hit = cache.check_cache("did:plc:b").await.unwrap();
        assert!(!hit.stale && !hit.expired);
        assert!(hit.updated_at > 1_600_000_000_000);
    }

    #[test]
    fn a_410_from_the_directory_is_a_tombstone_and_other_errors_are_not() {
        assert!(is_tombstoned(&IdentityError::Other(
            "PLC directory returned status 410".into()
        )));
        assert!(!is_tombstoned(&IdentityError::Other(
            "PLC directory returned status 500".into()
        )));
        assert!(!is_tombstoned(&IdentityError::Timeout));
    }
}
