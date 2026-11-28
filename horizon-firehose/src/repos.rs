//! Tracked repos: per-repo state, the tracked set, and the commands
//! that change them.
//!
//! With `repos.mode = "tracked"` the consumer follows only the repos in
//! the state store's `repos` table. This module holds:
//!
//! - [`RepoRow`] and [`RepoState`]: one row per tracked DID.
//! - [`TrackedSet`]: the in-memory set of tracked DIDs the router reads
//!   on the hot path, without a lock.
//! - [`Repos`]: every row in memory plus the code that changes them.
//!   The repo gate ([`crate::gate`]) owns the one instance, so the gate
//!   is the only writer of the `repos` table and of the tracked set.
//! - [`RepoCommand`] and [`RepoAdmin`]: how the admin API asks the gate
//!   for a change, and how it reads rows back from the store. The
//!   backfill workers report on the same channel (`BackfillDone`,
//!   `BackfillFailed`, `JobAbandoned`).
//!
//! Every write of a row goes through one durable store commit
//! ([`Repos::apply`], or `add` / `remove` / `resync`), which can also
//! delete a repo's gate buffer and save the backfill generation
//! counter, so a state change and what belongs to it are on disk
//! together or not at all.
//!
//! # Order of a change
//!
//! - **Add:** the new rows are committed durably, and only then does
//!   the tracked set show the DIDs. A DID is never tracked in memory
//!   without its row on disk.
//! - **Remove:** the tracked set drops the DIDs first, then the rows
//!   are deleted in a durable commit. If that commit fails, the DIDs
//!   are put back, so memory and disk agree again.
//!
//! Durable commits run on a blocking thread
//! ([`Store::run_blocking`]); no write transaction is held across an
//! `.await`.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use arc_swap::ArcSwap;
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;

use crate::store::{RepoChange, Store, StoreError};

/// How long an admin write waits for the gate before it answers
/// `202 {"queued": true}`.
pub const ADMIN_REPLY_TIMEOUT: Duration = Duration::from_secs(5);

/// Capacity of the gate's command channel.
pub const COMMAND_QUEUE: usize = 1024;

/// State of one tracked repo.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RepoState {
    /// Added or reset; backfill queued; live events buffered.
    Pending,
    /// A worker holds a job for the current `gen`; live events
    /// buffered.
    Backfilling,
    /// Backfill done (or disabled); live events flow straight through.
    Active,
    /// Backfill failed; retried at `next_attempt_at`; live events
    /// buffered. The exception is a repo that was too large
    /// ([`RepoRow::is_parked`]): no retry time, live events skipped.
    Error,
    /// Account unavailable; events skipped until it wakes.
    Desynced,
}

impl RepoState {
    pub const ALL: [RepoState; 5] = [
        RepoState::Pending,
        RepoState::Backfilling,
        RepoState::Active,
        RepoState::Error,
        RepoState::Desynced,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            RepoState::Pending => "pending",
            RepoState::Backfilling => "backfilling",
            RepoState::Active => "active",
            RepoState::Error => "error",
            RepoState::Desynced => "desynced",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|state| state.as_str() == s)
    }
}

/// One row of the `repos` table. Stored as JSON.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RepoRow {
    pub state: RepoState,
    /// The backfill attempt this repo is on (`gen` in JSON; the word is
    /// reserved in Rust). 0 until a backfill job is first dispatched.
    #[serde(rename = "gen")]
    pub generation: u64,
    /// When the repo was added (Unix milliseconds).
    pub added_at: i64,
    /// Rev of the last completed backfill.
    pub rev: Option<String>,
    /// Highest commit rev forwarded live. Kept current in memory and
    /// written with each state change, so the stored value can lag.
    pub last_rev: Option<String>,
    /// Why the repo is in `error` or `desynced`.
    pub error: Option<String>,
    /// Failed backfill attempts since the last success.
    pub attempts: u32,
    /// Starts that found the repo mid-backfill after an unclean exit.
    pub crash_attempts: u32,
    /// When the next backfill attempt is due (Unix milliseconds).
    pub next_attempt_at: Option<i64>,
    /// For a repo in `error` with reason `car_too_large`: the
    /// `repos.max_car_bytes` it was fetched under when it turned out
    /// too large. Not written for any other row, and absent from rows
    /// written before this field existed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_car_bytes: Option<u64>,
}

/// `error` reason: the repo is larger than `repos.max_car_bytes`.
pub const REASON_CAR_TOO_LARGE: &str = "car_too_large";

impl RepoRow {
    fn new(state: RepoState, added_at: i64) -> Self {
        Self {
            state,
            generation: 0,
            added_at,
            rev: None,
            last_rev: None,
            error: None,
            attempts: 0,
            crash_attempts: 0,
            next_attempt_at: None,
            max_car_bytes: None,
        }
    }

    /// Whether the repo is set aside as too large: in `error` with
    /// reason `car_too_large`. Fetching it again under the same limit
    /// would download up to that limit only to fail the same way, so a
    /// parked repo has no retry time and its live events are skipped
    /// rather than held back. A resync, or a start with a larger
    /// `repos.max_car_bytes`, puts it back in the queue.
    pub fn is_parked(&self) -> bool {
        self.state == RepoState::Error && self.error.as_deref() == Some(REASON_CAR_TOO_LARGE)
    }

    pub fn encode(&self) -> Result<Vec<u8>, StoreError> {
        serde_json::to_vec(self).map_err(|e| StoreError::Db(format!("encoding a repo row: {e}")))
    }

    pub fn decode(did: &str, bytes: &[u8]) -> Result<Self, StoreError> {
        serde_json::from_slice(bytes)
            .map_err(|e| StoreError::Db(format!("the repo row for {did} is not decodable: {e}")))
    }
}

/// The set of tracked DIDs, shared with the router. Reads take no
/// lock: a reader sees either the set before a change or the set after
/// it. Only [`Repos`] replaces it.
#[derive(Clone, Default)]
pub struct TrackedSet(Arc<ArcSwap<HashSet<String>>>);

impl TrackedSet {
    pub fn contains(&self, did: &str) -> bool {
        self.0.load().contains(did)
    }

    pub fn len(&self) -> usize {
        self.0.load().len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.load().is_empty()
    }

    fn replace(&self, dids: HashSet<String>) {
        self.0.store(Arc::new(dids));
    }

    /// A set with fixed contents, for tests of its readers.
    #[cfg(test)]
    pub fn of(dids: &[&str]) -> Self {
        let set = Self::default();
        set.replace(dids.iter().map(|d| d.to_string()).collect());
        set
    }
}

impl std::fmt::Debug for TrackedSet {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TrackedSet")
            .field("len", &self.len())
            .finish()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AddOutcome {
    pub added: u64,
    /// Already tracked; left exactly as they were.
    pub existing: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RemoveOutcome {
    pub removed: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResyncOutcome {
    /// Tracked repos that were reset.
    pub reset: u64,
    /// DIDs in the request that are not tracked; ignored.
    pub untracked: u64,
}

/// Where the gate sends the result of a command. The error is the
/// state store's message.
pub type Reply<T> = oneshot::Sender<Result<T, String>>;

/// A change to the tracked repos, applied by the gate between pipeline
/// items.
#[derive(Debug)]
pub enum RepoCommand {
    Add {
        dids: Vec<String>,
        reply: Reply<AddOutcome>,
    },
    Remove {
        dids: Vec<String>,
        reply: Reply<RemoveOutcome>,
    },
    Resync {
        dids: Vec<String>,
        reply: Reply<ResyncOutcome>,
    },
    /// A backfill worker published the whole snapshot of `did` at
    /// `rev`. The gate activates the repo if `generation` is still its
    /// current one and it is still `backfilling`; otherwise the report
    /// only frees the job slot.
    BackfillDone {
        did: String,
        generation: u64,
        rev: String,
        /// CID of the commit the snapshot was taken at.
        commit: String,
    },
    /// A backfill attempt failed. If `generation` is current the repo
    /// goes to `error` (retried with backoff) or `desynced`.
    BackfillFailed {
        did: String,
        generation: u64,
        kind: FailureKind,
        /// Short machine-readable reason, stored in the row's `error`.
        reason: String,
    },
    /// The job was cancelled, or the publisher went away under it.
    /// Frees the job slot; no state change.
    JobAbandoned { did: String, generation: u64 },
}

/// Where a failed backfill leaves the repo.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureKind {
    /// Worth retrying soon: `error`, with backoff. With the reason
    /// [`REASON_CAR_TOO_LARGE`] it is `error` without a retry time
    /// instead ([`RepoRow::is_parked`]).
    Error,
    /// The account is unavailable: `desynced`, buffer cleared.
    Desynced,
}

/// Rows to write (with the buffers to clear and the generation counter)
/// in one durable commit. See [`Repos::apply`].
#[derive(Debug, Default)]
pub struct RowChange {
    pub puts: Vec<(String, RepoRow)>,
    /// DIDs whose gate buffer is deleted in the same commit.
    pub clear_buffers: Vec<String>,
}

/// The gate's command channel.
pub fn command_channel() -> (mpsc::Sender<RepoCommand>, mpsc::Receiver<RepoCommand>) {
    mpsc::channel(COMMAND_QUEUE)
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

/// `dids` without repeats, in first-seen order.
fn distinct(dids: Vec<String>) -> Vec<String> {
    let mut seen = HashSet::with_capacity(dids.len());
    dids.into_iter()
        .filter(|did| seen.insert(did.clone()))
        .collect()
}

/// Every tracked repo's row, in memory, and the only code that writes
/// the `repos` table and the tracked set.
#[derive(Debug)]
pub struct Repos {
    store: Arc<Store>,
    rows: HashMap<String, RepoRow>,
    tracked: TrackedSet,
    /// `repos.backfill`.
    backfill: bool,
    /// The next backfill generation to hand out. One counter for the
    /// whole store, so a generation is unique across repos, attempts
    /// and remove-then-add of the same DID. Saved with the row that
    /// uses it.
    next_gen: u64,
    /// The generation counter moved since it was last saved.
    gen_dirty: bool,
    /// DIDs whose in-memory `last_rev` is ahead of the stored row.
    dirty_revs: HashSet<String>,
}

impl Repos {
    /// Load every row from the store. Blocking (a full table read).
    pub fn load(store: Arc<Store>, backfill: bool) -> Result<Self, StoreError> {
        let mut rows = HashMap::new();
        store.repos_scan(None, |did, bytes| {
            rows.insert(did.to_string(), RepoRow::decode(did, bytes)?);
            Ok(true)
        })?;
        let next_gen = store.next_gen()?;
        let repos = Self {
            store,
            rows,
            tracked: TrackedSet::default(),
            backfill,
            next_gen,
            gen_dirty: false,
            dirty_revs: HashSet::new(),
        };
        repos.publish_tracked();
        Ok(repos)
    }

    /// The state store behind the rows.
    pub fn store(&self) -> &Arc<Store> {
        &self.store
    }

    /// `repos.backfill`.
    pub fn backfill(&self) -> bool {
        self.backfill
    }

    /// Every tracked DID with its row.
    pub fn iter(&self) -> impl Iterator<Item = (&String, &RepoRow)> {
        self.rows.iter()
    }

    /// Take the next backfill generation. It reaches the store with the
    /// next [`Repos::apply`]; a generation that is never saved is
    /// simply skipped.
    pub fn allocate_gen(&mut self) -> u64 {
        let generation = self.next_gen;
        self.next_gen += 1;
        self.gen_dirty = true;
        generation
    }

    /// Write `change` in one durable commit, then update the rows in
    /// memory. If the commit fails nothing changes, in memory or on
    /// disk. Each row is written as given: build it from
    /// [`Repos::row`], which holds the current `last_rev`.
    pub async fn apply(&mut self, change: RowChange) -> Result<(), StoreError> {
        self.apply_with(change, false).await
    }

    /// [`Repos::apply`] for restart recovery: the same commit also
    /// empties the backfill risk markers, which recovery has just read.
    /// Rows and markers change together, so a crash during recovery
    /// can neither lose a counted attempt nor count one twice.
    pub async fn apply_recovery(&mut self, change: RowChange) -> Result<(), StoreError> {
        self.apply_with(change, true).await
    }

    async fn apply_with(&mut self, change: RowChange, clear_risk: bool) -> Result<(), StoreError> {
        let mut puts = Vec::with_capacity(change.puts.len());
        for (did, row) in &change.puts {
            puts.push((did.clone(), row.encode()?));
        }
        let save_gen = self.gen_dirty;
        let store_change = RepoChange {
            puts,
            deletes: Vec::new(),
            clear_buffers: change.clear_buffers,
            next_gen: save_gen.then_some(self.next_gen),
            clear_risk,
        };
        self.store
            .run_blocking(move |store| store.repos_apply(&store_change))
            .await?;
        if save_gen {
            self.gen_dirty = false;
        }
        for (did, row) in change.puts {
            self.dirty_revs.remove(&did);
            // A row for a DID that was removed meanwhile is not put
            // back: only `add` tracks a DID.
            if let Some(current) = self.rows.get_mut(&did) {
                *current = row;
            }
        }
        Ok(())
    }

    /// Change a row's state in memory only. For the one case where the
    /// store could not be written and the stored state already means
    /// the same after a restart.
    pub fn set_state_in_memory(&mut self, did: &str, state: RepoState) {
        if let Some(row) = self.rows.get_mut(did) {
            row.state = state;
        }
    }

    /// Whether any forwarded rev is waiting to be saved.
    pub fn has_unsaved_revs(&self) -> bool {
        !self.dirty_revs.is_empty()
    }

    /// Save every `last_rev` that moved since its row was last written.
    pub async fn save_live_revs(&mut self) -> Result<usize, StoreError> {
        let puts: Vec<(String, RepoRow)> = self
            .dirty_revs
            .iter()
            .filter_map(|did| self.rows.get(did).map(|row| (did.clone(), row.clone())))
            .collect();
        let saved = puts.len();
        if saved == 0 {
            self.dirty_revs.clear();
            return Ok(0);
        }
        self.apply(RowChange {
            puts,
            clear_buffers: Vec::new(),
        })
        .await?;
        Ok(saved)
    }

    /// The tracked set this instance keeps current.
    pub fn tracked_set(&self) -> TrackedSet {
        self.tracked.clone()
    }

    pub fn len(&self) -> usize {
        self.rows.len()
    }

    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    pub fn state_of(&self, did: &str) -> Option<RepoState> {
        self.rows.get(did).map(|row| row.state)
    }

    pub fn row(&self, did: &str) -> Option<&RepoRow> {
        self.rows.get(did)
    }

    fn publish_tracked(&self) {
        self.tracked.replace(self.rows.keys().cloned().collect());
    }

    async fn commit(
        &self,
        puts: Vec<(String, Vec<u8>)>,
        deletes: Vec<String>,
        clear_buffers: Vec<String>,
    ) -> Result<(), StoreError> {
        let change = RepoChange {
            puts,
            deletes,
            clear_buffers,
            next_gen: None,
            clear_risk: false,
        };
        self.store
            .run_blocking(move |store| store.repos_apply(&change))
            .await
    }

    /// Track `dids`. New rows start `pending`, or `active` when
    /// backfill is off. A DID that is already tracked is left exactly
    /// as it is. The rows are committed durably before the tracked set
    /// shows them; if the commit fails nothing changes.
    pub async fn add(&mut self, dids: Vec<String>) -> Result<AddOutcome, StoreError> {
        let state = if self.backfill {
            RepoState::Pending
        } else {
            RepoState::Active
        };
        let now = now_ms();
        let mut existing = 0u64;
        let mut new_rows = Vec::new();
        for did in distinct(dids) {
            if self.rows.contains_key(&did) {
                existing += 1;
            } else {
                new_rows.push((did, RepoRow::new(state, now)));
            }
        }
        if !new_rows.is_empty() {
            let mut puts = Vec::with_capacity(new_rows.len());
            for (did, row) in &new_rows {
                puts.push((did.clone(), row.encode()?));
            }
            self.commit(puts, Vec::new(), Vec::new()).await?;
            let added = new_rows.len();
            self.rows.extend(new_rows);
            self.publish_tracked();
            return Ok(AddOutcome {
                added: added as u64,
                existing,
            });
        }
        Ok(AddOutcome { added: 0, existing })
    }

    /// Stop tracking `dids`. The tracked set drops them first, then the
    /// rows and their gate buffers are deleted in one durable commit.
    /// If the commit fails they are tracked again, unchanged.
    pub async fn remove(&mut self, dids: Vec<String>) -> Result<RemoveOutcome, StoreError> {
        let mut removed = Vec::new();
        for did in distinct(dids) {
            if let Some(row) = self.rows.remove(&did) {
                removed.push((did, row));
            }
        }
        if removed.is_empty() {
            return Ok(RemoveOutcome { removed: 0 });
        }
        self.publish_tracked();
        let deletes: Vec<String> = removed.iter().map(|(did, _)| did.clone()).collect();
        match self.commit(Vec::new(), deletes.clone(), deletes).await {
            Ok(()) => {
                for (did, _) in &removed {
                    self.dirty_revs.remove(did);
                }
                Ok(RemoveOutcome {
                    removed: removed.len() as u64,
                })
            }
            Err(err) => {
                self.rows.extend(removed);
                self.publish_tracked();
                Err(err)
            }
        }
    }

    /// Reset each tracked repo in `dids`: state `pending`, gate buffer
    /// deleted, in one durable commit, so the repo is backfilled again.
    /// Untracked DIDs are ignored. The row keeps its `rev`, `gen` and
    /// counters; the next dispatch allocates the new `gen`. Cancelling
    /// a running job is the gate's part.
    pub async fn resync(&mut self, dids: Vec<String>) -> Result<ResyncOutcome, StoreError> {
        let mut untracked = 0u64;
        let mut changed = Vec::new();
        for did in distinct(dids) {
            match self.rows.get(&did) {
                Some(row) => {
                    let mut row = row.clone();
                    row.state = RepoState::Pending;
                    row.error = None;
                    row.next_attempt_at = None;
                    row.max_car_bytes = None;
                    changed.push((did, row));
                }
                None => untracked += 1,
            }
        }
        if !changed.is_empty() {
            let mut puts = Vec::with_capacity(changed.len());
            for (did, row) in &changed {
                puts.push((did.clone(), row.encode()?));
            }
            let clear = changed.iter().map(|(did, _)| did.clone()).collect();
            self.commit(puts, Vec::new(), clear).await?;
        }
        let reset = changed.len() as u64;
        for (did, _) in &changed {
            self.dirty_revs.remove(did);
        }
        self.rows.extend(changed);
        Ok(ResyncOutcome { reset, untracked })
    }

    /// Record that a commit at `rev` was forwarded live for `did`.
    /// Memory only: the value reaches the store with the row's next
    /// write, or with the next [`Repos::save_live_revs`]. Revs are
    /// TIDs, which order as strings.
    pub fn note_live_rev(&mut self, did: &str, rev: &str) {
        if let Some(row) = self.rows.get_mut(did)
            && row.last_rev.as_deref().is_none_or(|last| rev > last)
        {
            row.last_rev = Some(rev.to_string());
            if !self.dirty_revs.contains(did) {
                self.dirty_revs.insert(did.to_string());
            }
        }
    }
}

/// What became of an admin write.
#[derive(Debug, PartialEq, Eq)]
pub enum Submitted<T> {
    /// Applied and committed.
    Applied(T),
    /// In the gate's queue, not applied within the reply timeout. It
    /// still applies.
    Queued,
    /// The queue stayed full for the whole timeout; the command was
    /// not queued and will not apply.
    Busy,
    /// The gate is gone (shutdown).
    Closed,
    /// The gate applied it and the state store refused the commit.
    Failed(String),
}

/// One page of `GET /repos`.
#[derive(Debug)]
pub struct RepoPage {
    pub repos: Vec<(String, RepoRow)>,
    /// Pass as `cursor` for the next page; `None` on the last page.
    pub next_cursor: Option<String>,
}

/// The admin API's handle on the tracked repos: writes go to the gate
/// as commands, reads go straight to the store.
#[derive(Clone)]
pub struct RepoAdmin {
    commands: mpsc::Sender<RepoCommand>,
    store: Arc<Store>,
    backfill: bool,
    reply_timeout: Duration,
}

impl RepoAdmin {
    pub fn new(commands: mpsc::Sender<RepoCommand>, store: Arc<Store>, backfill: bool) -> Self {
        Self {
            commands,
            store,
            backfill,
            reply_timeout: ADMIN_REPLY_TIMEOUT,
        }
    }

    /// Override how long a write waits for the gate.
    pub fn with_reply_timeout(mut self, reply_timeout: Duration) -> Self {
        self.reply_timeout = reply_timeout;
        self
    }

    /// `repos.backfill`.
    pub fn backfill(&self) -> bool {
        self.backfill
    }

    async fn submit<T>(&self, build: impl FnOnce(Reply<T>) -> RepoCommand) -> Submitted<T> {
        let (reply_tx, reply_rx) = oneshot::channel();
        let deadline = Instant::now() + self.reply_timeout;
        match tokio::time::timeout_at(deadline, self.commands.send(build(reply_tx))).await {
            // Dropping the unfinished send takes the command with it.
            Err(_) => return Submitted::Busy,
            Ok(Err(_)) => return Submitted::Closed,
            Ok(Ok(())) => {}
        }
        match tokio::time::timeout_at(deadline, reply_rx).await {
            Err(_) => Submitted::Queued,
            // The gate dropped the reply without answering: it exited.
            Ok(Err(_)) => Submitted::Closed,
            Ok(Ok(Ok(outcome))) => Submitted::Applied(outcome),
            Ok(Ok(Err(message))) => Submitted::Failed(message),
        }
    }

    pub async fn add(&self, dids: Vec<String>) -> Submitted<AddOutcome> {
        self.submit(|reply| RepoCommand::Add { dids, reply }).await
    }

    pub async fn remove(&self, dids: Vec<String>) -> Submitted<RemoveOutcome> {
        self.submit(|reply| RepoCommand::Remove { dids, reply })
            .await
    }

    pub async fn resync(&self, dids: Vec<String>) -> Submitted<ResyncOutcome> {
        self.submit(|reply| RepoCommand::Resync { dids, reply })
            .await
    }

    /// One row, read from the store.
    pub async fn get(&self, did: String) -> Result<Option<RepoRow>, StoreError> {
        self.store
            .run_blocking(move |store| match store.repos_get(&did)? {
                Some(bytes) => Ok(Some(RepoRow::decode(&did, &bytes)?)),
                None => Ok(None),
            })
            .await
    }

    /// Up to `limit` rows in DID order, after `after`, optionally only
    /// those in `state`. Read from the store in one read transaction.
    pub async fn list(
        &self,
        state: Option<RepoState>,
        after: Option<String>,
        limit: usize,
    ) -> Result<RepoPage, StoreError> {
        self.store
            .run_blocking(move |store| {
                let mut repos = Vec::new();
                let mut more = false;
                store.repos_scan(after.as_deref(), |did, bytes| {
                    let row = RepoRow::decode(did, bytes)?;
                    if state.is_some_and(|wanted| row.state != wanted) {
                        return Ok(true);
                    }
                    if repos.len() == limit {
                        // One row past the page: there is a next page.
                        more = true;
                        return Ok(false);
                    }
                    repos.push((did.to_string(), row));
                    Ok(true)
                })?;
                let next_cursor = if more {
                    repos.last().map(|(did, _)| did.clone())
                } else {
                    None
                };
                Ok(RepoPage { repos, next_cursor })
            })
            .await
    }
}

/// Number of rows in each state, read from the store. Blocking (a full
/// table read).
pub fn count_by_state(store: &Store) -> Result<HashMap<RepoState, u64>, StoreError> {
    let mut counts: HashMap<RepoState, u64> = RepoState::ALL.into_iter().map(|s| (s, 0)).collect();
    store.repos_scan(None, |did, bytes| {
        *counts
            .entry(RepoRow::decode(did, bytes)?.state)
            .or_default() += 1;
        Ok(true)
    })?;
    Ok(counts)
}

#[cfg(test)]
mod tests {
    use super::*;

    const A: &str = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa";
    const B: &str = "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb";
    const C: &str = "did:web:example.com";

    fn dids(list: &[&str]) -> Vec<String> {
        list.iter().map(|d| d.to_string()).collect()
    }

    fn open(dir: &tempfile::TempDir, backfill: bool) -> Repos {
        let store = Arc::new(Store::open(dir.path()).unwrap());
        Repos::load(store, backfill).unwrap()
    }

    fn stored(repos: &Repos, did: &str) -> Option<RepoRow> {
        repos
            .store
            .repos_get(did)
            .unwrap()
            .map(|bytes| RepoRow::decode(did, &bytes).unwrap())
    }

    #[test]
    fn row_is_stored_as_json_with_gen_and_reads_back() {
        let row = RepoRow {
            state: RepoState::Error,
            generation: 7,
            added_at: 1_700_000_000_000,
            rev: Some("3kaaa".into()),
            last_rev: Some("3kbbb".into()),
            error: Some("car_too_large".into()),
            attempts: 2,
            crash_attempts: 1,
            next_attempt_at: Some(1_700_000_060_000),
            max_car_bytes: None,
        };
        let bytes = row.encode().unwrap();
        let json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            json,
            serde_json::json!({
                "state": "error",
                "gen": 7,
                "added_at": 1_700_000_000_000i64,
                "rev": "3kaaa",
                "last_rev": "3kbbb",
                "error": "car_too_large",
                "attempts": 2,
                "crash_attempts": 1,
                "next_attempt_at": 1_700_000_060_000i64,
            })
        );
        assert_eq!(RepoRow::decode(A, &bytes).unwrap(), row);
        let err = RepoRow::decode(A, b"not json").unwrap_err().to_string();
        assert!(err.contains(A), "{err}");
    }

    /// A row written by 0.3.0 or 0.3.1 has no `max_car_bytes`. It
    /// loads, with the limit unknown; and a row that has no limit to
    /// record is written exactly as those versions wrote it, so they
    /// can read it back.
    #[test]
    fn a_row_without_the_recorded_limit_loads_and_the_limit_is_written_only_when_set() {
        let old = br#"{"state":"error","gen":7,"added_at":1700000000000,"rev":null,
            "last_rev":"3kbbb","error":"car_too_large","attempts":2,"crash_attempts":0,
            "next_attempt_at":1700000060000}"#;
        let row = RepoRow::decode(A, old).unwrap();
        assert_eq!(row.max_car_bytes, None);
        assert!(row.is_parked());
        assert_eq!(row.next_attempt_at, Some(1_700_000_060_000));
        let again: serde_json::Value = serde_json::from_slice(&row.encode().unwrap()).unwrap();
        assert_eq!(
            again,
            serde_json::from_slice::<serde_json::Value>(old).unwrap(),
            "a row with no recorded limit is written as before"
        );

        let parked = RepoRow {
            next_attempt_at: None,
            max_car_bytes: Some(268_435_456),
            ..row
        };
        let json: serde_json::Value = serde_json::from_slice(&parked.encode().unwrap()).unwrap();
        assert_eq!(json["max_car_bytes"], 268_435_456u64);
        assert_eq!(
            RepoRow::decode(A, &parked.encode().unwrap()).unwrap(),
            parked
        );

        // Only `error` with that reason is parked.
        let other = RepoRow {
            error: Some("http_500".into()),
            ..parked.clone()
        };
        assert!(!other.is_parked());
        let desynced = RepoRow {
            state: RepoState::Desynced,
            ..parked
        };
        assert!(!desynced.is_parked());
    }

    #[test]
    fn state_names_round_trip() {
        for state in RepoState::ALL {
            assert_eq!(RepoState::parse(state.as_str()), Some(state));
            assert_eq!(
                serde_json::to_value(state).unwrap(),
                serde_json::Value::String(state.as_str().into())
            );
        }
        assert_eq!(RepoState::parse("Active"), None);
        assert_eq!(RepoState::parse(""), None);
    }

    #[tokio::test]
    async fn add_starts_pending_with_backfill_and_active_without() {
        let dir = tempfile::tempdir().unwrap();
        let mut repos = open(&dir, true);
        assert_eq!(
            repos.add(dids(&[A])).await.unwrap(),
            AddOutcome {
                added: 1,
                existing: 0
            }
        );
        let row = stored(&repos, A).unwrap();
        assert_eq!(row.state, RepoState::Pending);
        assert_eq!(row.generation, 0);
        assert!(row.added_at > 0);
        assert_eq!(repos.state_of(A), Some(RepoState::Pending));

        let dir = tempfile::tempdir().unwrap();
        let mut repos = open(&dir, false);
        repos.add(dids(&[A])).await.unwrap();
        assert_eq!(stored(&repos, A).unwrap().state, RepoState::Active);
    }

    /// The row is on disk before the DID is tracked: a crash right
    /// after `add` returns still has the row, and a failed commit
    /// leaves the DID untracked everywhere.
    #[tokio::test]
    async fn add_commits_the_row_durably_and_only_then_tracks_the_did() {
        let dir = tempfile::tempdir().unwrap();
        let mut repos = open(&dir, false);
        let tracked = repos.tracked_set();

        repos.store.fail_next_repos_commit();
        assert!(repos.add(dids(&[A, B])).await.is_err());
        assert!(
            !tracked.contains(A),
            "a DID without a row must not be tracked"
        );
        assert!(tracked.is_empty());
        assert_eq!(repos.state_of(A), None);
        assert!(repos.is_empty());
        assert_eq!(repos.store.repos_len().unwrap(), 0);

        // The same request succeeds once the store accepts it.
        repos.add(dids(&[A, B])).await.unwrap();
        assert!(tracked.contains(A) && tracked.contains(B));
        let crashed = tempfile::tempdir().unwrap();
        repos.store.crash_copy_into(crashed.path());
        let after_crash = open(&crashed, false);
        assert_eq!(after_crash.len(), 2);
        assert!(after_crash.tracked_set().contains(A));
        assert!(after_crash.tracked_set().contains(B));
    }

    #[tokio::test]
    async fn adding_a_tracked_did_again_leaves_its_row_untouched() {
        let dir = tempfile::tempdir().unwrap();
        let mut repos = open(&dir, true);
        repos.add(dids(&[A])).await.unwrap();
        // Give the row something a fresh row would not have.
        repos.note_live_rev(A, "3kzzz");
        repos.resync(dids(&[A])).await.unwrap();
        let before = stored(&repos, A).unwrap();
        assert_eq!(before.last_rev.as_deref(), Some("3kzzz"));

        // A repeated DID inside one request counts once.
        let outcome = repos.add(dids(&[A, B, B, A])).await.unwrap();
        assert_eq!(
            outcome,
            AddOutcome {
                added: 1,
                existing: 1
            }
        );
        assert_eq!(stored(&repos, A).unwrap(), before);
        assert_eq!(repos.len(), 2);

        // Nothing new: no commit at all.
        repos.store.fail_next_repos_commit();
        let outcome = repos.add(dids(&[A, B])).await.unwrap();
        assert_eq!(
            outcome,
            AddOutcome {
                added: 0,
                existing: 2
            }
        );
    }

    #[tokio::test]
    async fn remove_untracks_and_deletes_the_row_durably() {
        let dir = tempfile::tempdir().unwrap();
        let mut repos = open(&dir, false);
        let tracked = repos.tracked_set();
        repos.add(dids(&[A, B, C])).await.unwrap();

        let outcome = repos.remove(dids(&[A, A, "did:plc:nottracked"])).await;
        assert_eq!(outcome.unwrap(), RemoveOutcome { removed: 1 });
        assert!(!tracked.contains(A));
        assert!(tracked.contains(B) && tracked.contains(C));
        assert_eq!(repos.state_of(A), None);
        assert_eq!(stored(&repos, A), None);

        let crashed = tempfile::tempdir().unwrap();
        repos.store.crash_copy_into(crashed.path());
        let after_crash = open(&crashed, false);
        assert_eq!(after_crash.state_of(A), None, "the delete was durable");
        assert_eq!(after_crash.len(), 2);
    }

    #[tokio::test]
    async fn a_failed_remove_leaves_the_repo_tracked_with_its_row() {
        let dir = tempfile::tempdir().unwrap();
        let mut repos = open(&dir, false);
        let tracked = repos.tracked_set();
        repos.add(dids(&[A, B])).await.unwrap();
        let before = stored(&repos, A).unwrap();

        repos.store.fail_next_repos_commit();
        assert!(repos.remove(dids(&[A])).await.is_err());
        assert!(tracked.contains(A), "memory must agree with the store");
        assert_eq!(repos.row(A), Some(&before));
        assert_eq!(stored(&repos, A).unwrap(), before);
        assert_eq!(tracked.len(), 2);
    }

    #[tokio::test]
    async fn resync_resets_tracked_repos_to_pending_and_saves_last_rev() {
        let dir = tempfile::tempdir().unwrap();
        let mut repos = open(&dir, false);
        repos.add(dids(&[A, B])).await.unwrap();
        assert_eq!(stored(&repos, A).unwrap().state, RepoState::Active);
        repos.note_live_rev(A, "3kbbb");
        repos.note_live_rev(A, "3kaaa");
        assert_eq!(
            stored(&repos, A).unwrap().last_rev,
            None,
            "a live rev alone is not a store write"
        );

        let outcome = repos.resync(dids(&[A, "did:plc:nottracked"])).await;
        assert_eq!(
            outcome.unwrap(),
            ResyncOutcome {
                reset: 1,
                untracked: 1
            }
        );
        let row = stored(&repos, A).unwrap();
        assert_eq!(row.state, RepoState::Pending);
        assert_eq!(
            row.last_rev.as_deref(),
            Some("3kbbb"),
            "the highest rev, saved with the state change"
        );
        assert_eq!(repos.state_of(A), Some(RepoState::Pending));
        assert_eq!(stored(&repos, B).unwrap().state, RepoState::Active);
        assert!(
            repos.tracked_set().contains(A),
            "a reset repo stays tracked"
        );

        // A failed commit changes neither memory nor the store.
        repos.store.fail_next_repos_commit();
        assert!(repos.resync(dids(&[B])).await.is_err());
        assert_eq!(repos.state_of(B), Some(RepoState::Active));
        assert_eq!(stored(&repos, B).unwrap().state, RepoState::Active);
    }

    #[tokio::test]
    async fn rows_and_the_tracked_set_come_back_after_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        {
            let mut repos = open(&dir, true);
            repos.add(dids(&[A, B])).await.unwrap();
            repos.remove(dids(&[B])).await.unwrap();
        }
        let repos = open(&dir, true);
        assert_eq!(repos.len(), 1);
        assert_eq!(repos.state_of(A), Some(RepoState::Pending));
        let tracked = repos.tracked_set();
        assert!(tracked.contains(A));
        assert!(!tracked.contains(B));
    }

    #[tokio::test]
    async fn count_by_state_lists_every_state() {
        let dir = tempfile::tempdir().unwrap();
        let mut repos = open(&dir, false);
        repos.add(dids(&[A, B, C])).await.unwrap();
        repos.resync(dids(&[C])).await.unwrap();
        let counts = count_by_state(&repos.store).unwrap();
        assert_eq!(counts.len(), RepoState::ALL.len());
        assert_eq!(counts[&RepoState::Active], 2);
        assert_eq!(counts[&RepoState::Pending], 1);
        assert_eq!(counts[&RepoState::Error], 0);
    }

    fn admin_on(repos: &Repos, tx: mpsc::Sender<RepoCommand>) -> RepoAdmin {
        RepoAdmin::new(tx, repos.store.clone(), false)
            .with_reply_timeout(Duration::from_millis(100))
    }

    #[tokio::test]
    async fn list_pages_in_did_order_and_filters_by_state() {
        let dir = tempfile::tempdir().unwrap();
        let mut repos = open(&dir, false);
        let all: Vec<String> = (0..7).map(|n| format!("did:plc:repo{n}")).collect();
        repos.add(all.clone()).await.unwrap();
        repos
            .resync(vec![all[1].clone(), all[4].clone(), all[6].clone()])
            .await
            .unwrap();
        let (tx, _rx) = command_channel();
        let admin = admin_on(&repos, tx);

        let names = |page: &RepoPage| -> Vec<String> {
            page.repos.iter().map(|(did, _)| did.clone()).collect()
        };
        let first = admin.list(None, None, 3).await.unwrap();
        assert_eq!(names(&first), all[0..3]);
        assert_eq!(first.next_cursor.as_deref(), Some(all[2].as_str()));
        let second = admin.list(None, first.next_cursor, 3).await.unwrap();
        assert_eq!(names(&second), all[3..6]);
        let third = admin.list(None, second.next_cursor, 3).await.unwrap();
        assert_eq!(names(&third), all[6..7]);
        assert_eq!(third.next_cursor, None, "the last page has no cursor");

        // A page that ends exactly at the last row is the last page.
        let exact = admin.list(None, None, 7).await.unwrap();
        assert_eq!(exact.repos.len(), 7);
        assert_eq!(exact.next_cursor, None);

        // The filter applies before the limit.
        let pending = admin.list(Some(RepoState::Pending), None, 2).await.unwrap();
        assert_eq!(names(&pending), vec![all[1].clone(), all[4].clone()]);
        assert_eq!(pending.next_cursor.as_deref(), Some(all[4].as_str()));
        let rest = admin
            .list(Some(RepoState::Pending), pending.next_cursor, 2)
            .await
            .unwrap();
        assert_eq!(names(&rest), vec![all[6].clone()]);
        assert_eq!(rest.next_cursor, None);
        let none = admin.list(Some(RepoState::Error), None, 2).await.unwrap();
        assert!(none.repos.is_empty());

        assert!(admin.get(all[0].clone()).await.unwrap().is_some());
        assert!(admin.get("did:plc:nope".into()).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn a_write_nobody_applies_in_time_is_reported_as_queued_and_stays_queued() {
        let dir = tempfile::tempdir().unwrap();
        let repos = open(&dir, false);
        let (tx, mut rx) = mpsc::channel(1);
        let admin = admin_on(&repos, tx);

        assert_eq!(admin.add(dids(&[A])).await, Submitted::Queued);
        // Still in the queue for whoever reads it later.
        match rx.try_recv() {
            Ok(RepoCommand::Add { dids: queued, .. }) => assert_eq!(queued, dids(&[A])),
            other => panic!("expected the queued add, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_write_that_cannot_be_queued_is_busy_and_never_applies() {
        let dir = tempfile::tempdir().unwrap();
        let repos = open(&dir, false);
        let (tx, mut rx) = mpsc::channel(1);
        let admin = admin_on(&repos, tx);

        assert_eq!(admin.add(dids(&[A])).await, Submitted::Queued);
        // The queue (capacity 1) is full now.
        assert_eq!(admin.remove(dids(&[B])).await, Submitted::Busy);
        assert!(matches!(rx.try_recv(), Ok(RepoCommand::Add { .. })));
        assert!(
            rx.try_recv().is_err(),
            "a write reported as not queued must not be in the queue"
        );
    }

    #[tokio::test]
    async fn a_write_after_the_gate_is_gone_is_closed() {
        let dir = tempfile::tempdir().unwrap();
        let repos = open(&dir, false);
        let (tx, rx) = command_channel();
        let admin = admin_on(&repos, tx);
        drop(rx);
        assert_eq!(admin.add(dids(&[A])).await, Submitted::Closed);
    }
}
