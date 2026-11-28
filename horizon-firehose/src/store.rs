//! The embedded state store: one redb file in `[state] dir`.
//!
//! Tables in this file:
//!
//! - `outbox`: `id → entry`, the WebSocket output's durable outbox.
//! - `cursors`: `cursor_key(relay) → seq`, relay cursors in WebSocket
//!   mode (the same key string Redis mode uses).
//! - `repos`: `DID → row`, per-repo state in tracked mode. The row is
//!   opaque bytes here; [`crate::repos`] owns its encoding and is the
//!   only writer.
//! - `gate_buffer`: `(DID, ord) → entry`, the live events the repo gate
//!   holds back while a repo is being backfilled. `ord` is a gate-wide
//!   counter, so one repo's entries read back in arrival order. The
//!   value is opaque bytes; [`crate::gate`] owns its encoding and is
//!   the only writer.
//! - `backfill_risk`: `(DID, generation) → entered_at`, one entry per
//!   backfill job that is inside its risky section right now (parsing
//!   and verifying a fetched repo). Written by the backfill workers,
//!   read and emptied by the gate at startup; see
//!   [`Store::risk_enter`].
//! - `meta`: small named counters and flags (`next_id`, `ack`,
//!   `clean_shutdown`, `flushes`, `next_gen`, `gate_ord`).
//!
//! # Durability model (group commit)
//!
//! Hot-path writes ([`Store::append`], [`Store::save_ack`]) are
//! **non-durable** commits: no fsync, so they cost microseconds. A
//! non-durable commit becomes persistent with the next durable commit,
//! and after a crash the file holds the state of the last durable
//! commit. Durable commits come from:
//!
//! - the flusher thread ([`spawn_flusher`]), every
//!   `state.flush_interval_ms`, when something is pending;
//! - [`Store::flush`], on demand (the cursor persister calls it before
//!   it saves cursors anywhere else);
//! - the cursor writes ([`Store::set_cursor_forward`],
//!   [`Store::rebase_cursor`], [`Store::delete_cursor`]),
//!   [`Store::repos_apply`], [`Store::risk_enter`],
//!   [`Store::risk_exit`] and [`Store::mark_clean_shutdown`], which
//!   are durable themselves.
//!
//! [`Store::gate_append`] is a hot-path write too, and non-durable in
//! the same way.
//!
//! After every durable commit the store publishes `durable_id`: the
//! highest outbox id appended before that commit began. The stream
//! server delivers nothing above it, so a client never sees an entry a
//! crash could take back.
//!
//! # Store rule
//!
//! Every method here is synchronous and may block (on the single
//! writer lock, or on an fsync). Async code calls them through
//! [`Store::run_blocking`], so no write transaction is ever held
//! across an `.await` and an fsync never parks a runtime worker.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

// `ReadableDatabase` provides `begin_read`; the two table traits
// provide `get` / `first` / `range` / `len`.
use redb::{Database, DatabaseError, Durability, TableDefinition, WriteTransaction};
#[allow(unused_imports)]
use redb::{ReadableDatabase, ReadableTable, ReadableTableMetadata};
use thiserror::Error;
use tokio::sync::watch;
use tracing::{debug, warn};

/// File name of the store inside `[state] dir`.
pub const STORE_FILE_NAME: &str = "horizon-firehose.redb";

const OUTBOX: TableDefinition<u64, &[u8]> = TableDefinition::new("outbox");
const CURSORS: TableDefinition<&str, u64> = TableDefinition::new("cursors");
const REPOS: TableDefinition<&str, &[u8]> = TableDefinition::new("repos");
const META: TableDefinition<&str, u64> = TableDefinition::new("meta");
/// Key: the DID's bytes, a zero byte, then `ord` as 8 big-endian bytes
/// ([`gate_key`]). Byte order is therefore (DID, ord) order, and one
/// repo's entries are one contiguous key range.
const GATE_BUFFER: TableDefinition<&[u8], &[u8]> = TableDefinition::new("gate_buffer");
/// Key: the DID's bytes, a zero byte, then the generation as 8
/// big-endian bytes (the same layout as a `gate_buffer` key). Value:
/// when the entry was written, in milliseconds since the epoch.
const BACKFILL_RISK: TableDefinition<&[u8], u64> = TableDefinition::new("backfill_risk");

/// Next outbox id. Ids start at 1 and never repeat, even if retention
/// empties the table.
const META_NEXT_ID: &str = "next_id";
/// The acking client's saved position.
const META_ACK: &str = "ack";
/// Present (1) only between a graceful shutdown and the next start.
const META_CLEAN_SHUTDOWN: &str = "clean_shutdown";
/// Durable-commit counter. Written by every flush so the transaction
/// is never empty.
const META_FLUSHES: &str = "flushes";
/// Next backfill generation. Generations start at 1 and never repeat.
const META_NEXT_GEN: &str = "next_gen";
/// Next `ord` of the gate buffer.
const META_GATE_ORD: &str = "gate_ord";

/// The `gate_buffer` key of entry `ord` of `did`.
fn gate_key(did: &str, ord: u64) -> Vec<u8> {
    let mut key = Vec::with_capacity(did.len() + 9);
    key.extend_from_slice(did.as_bytes());
    key.push(0);
    key.extend_from_slice(&ord.to_be_bytes());
    key
}

/// `(did, ord)` back out of a `gate_buffer` key.
fn split_gate_key(key: &[u8]) -> Result<(&str, u64), StoreError> {
    let corrupt = || StoreError::Db("a gate buffer key is not decodable".into());
    if key.len() < 9 {
        return Err(corrupt());
    }
    let (head, ord) = key.split_at(key.len() - 8);
    let did = std::str::from_utf8(&head[..head.len() - 1]).map_err(|_| corrupt())?;
    let ord = u64::from_be_bytes(ord.try_into().map_err(|_| corrupt())?);
    Ok((did, ord))
}

/// One durable change to the tracked repos: rows written, rows deleted,
/// gate buffers cleared and the generation counter moved, all in one
/// commit.
#[derive(Debug, Default, Clone)]
pub struct RepoChange {
    /// Rows to write, `(DID, encoded row)`.
    pub puts: Vec<(String, Vec<u8>)>,
    /// Rows to delete.
    pub deletes: Vec<String>,
    /// DIDs whose whole gate buffer is deleted.
    pub clear_buffers: Vec<String>,
    /// New value of the generation counter (the next generation to hand
    /// out), when the change allocated any.
    pub next_gen: Option<u64>,
    /// Empty the `backfill_risk` table in the same commit (restart
    /// recovery, once it has read the table).
    pub clear_risk: bool,
}

/// Version byte of the outbox value encoding.
const ENTRY_V1: u8 = 1;

#[derive(Debug, Error)]
pub enum StoreError {
    #[error(
        "state store {path} is locked by another process. Only one horizon-firehose \
         process may use a state directory; stop the other process first."
    )]
    Locked { path: PathBuf },

    #[error("state store {path} does not exist")]
    Missing { path: PathBuf },

    #[error("state store {path}: {message}")]
    Open { path: PathBuf, message: String },

    #[error("state store: {0}")]
    Db(String),

    #[error("state store: outbox entry {id} is not decodable")]
    CorruptEntry { id: u64 },

    #[error("state store task failed: {0}")]
    Task(String),
}

macro_rules! store_error_from {
    ($($t:ty),* $(,)?) => {
        $(impl From<$t> for StoreError {
            fn from(e: $t) -> Self {
                StoreError::Db(e.to_string())
            }
        })*
    };
}

store_error_from!(
    redb::TransactionError,
    redb::TableError,
    redb::StorageError,
    redb::CommitError,
    redb::SetDurabilityError,
);

/// One outbox entry as stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutboxEntry {
    pub id: u64,
    /// Stream `type` (`commit`, `identity`, `resume`, `backfill`, …).
    pub event_type: String,
    /// The entry's JSON, exactly as the publisher serialised it.
    pub data: Vec<u8>,
    /// Stream-level `seq`; `None` for entries that have none.
    pub seq: Option<u64>,
    /// When the entry was appended (Unix milliseconds).
    pub appended_at_ms: i64,
}

fn encode_entry(event_type: &str, data: &[u8], seq: Option<u64>, appended_at_ms: i64) -> Vec<u8> {
    let type_len = u16::try_from(event_type.len()).unwrap_or(u16::MAX);
    let type_bytes = &event_type.as_bytes()[..usize::from(type_len)];
    let mut out = Vec::with_capacity(20 + type_bytes.len() + data.len());
    out.push(ENTRY_V1);
    out.extend_from_slice(&appended_at_ms.to_le_bytes());
    out.push(u8::from(seq.is_some()));
    out.extend_from_slice(&seq.unwrap_or(0).to_le_bytes());
    out.extend_from_slice(&type_len.to_le_bytes());
    out.extend_from_slice(type_bytes);
    out.extend_from_slice(data);
    out
}

fn decode_entry(id: u64, bytes: &[u8]) -> Result<OutboxEntry, StoreError> {
    let corrupt = || StoreError::CorruptEntry { id };
    const HEADER: usize = 1 + 8 + 1 + 8 + 2;
    if bytes.len() < HEADER || bytes[0] != ENTRY_V1 {
        return Err(corrupt());
    }
    let appended_at_ms = i64::from_le_bytes(bytes[1..9].try_into().map_err(|_| corrupt())?);
    let has_seq = bytes[9] != 0;
    let seq = u64::from_le_bytes(bytes[10..18].try_into().map_err(|_| corrupt())?);
    let type_len = usize::from(u16::from_le_bytes(
        bytes[18..20].try_into().map_err(|_| corrupt())?,
    ));
    let rest = &bytes[HEADER..];
    if rest.len() < type_len {
        return Err(corrupt());
    }
    let event_type = std::str::from_utf8(&rest[..type_len])
        .map_err(|_| corrupt())?
        .to_string();
    Ok(OutboxEntry {
        id,
        event_type,
        data: rest[type_len..].to_vec(),
        seq: has_seq.then_some(seq),
        appended_at_ms,
    })
}

/// Outbox retention, applied by the flusher inside its durable commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Retention {
    /// `output.max_entries`.
    pub max_entries: u64,
    /// `output.max_unacked_entries`.
    pub max_unacked_entries: u64,
}

/// Test-only fault and ordering hooks.
#[cfg(test)]
#[derive(Default)]
struct TestHooks {
    /// The next flush fails before it touches the database.
    fail_next_flush: AtomicBool,
    /// The next [`Store::repos_commit`] fails before it touches the
    /// database.
    fail_next_repos_commit: AtomicBool,
    /// Runs at the start of every flush, before its transaction.
    on_flush: std::sync::Mutex<Option<Box<dyn Fn() + Send + Sync>>>,
}

pub struct Store {
    db: Database,
    path: PathBuf,
    /// Highest outbox id whose append has committed (durably or not).
    /// 0 when none has.
    last_appended: AtomicU64,
    /// A non-durable commit is waiting for a durable one.
    dirty: AtomicBool,
    /// Durable watermark; see the module docs.
    durable_tx: watch::Sender<u64>,
    /// The previous process ended with [`Store::mark_clean_shutdown`].
    clean_shutdown: bool,
    #[cfg(test)]
    hooks: TestHooks,
}

impl std::fmt::Debug for Store {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Store")
            .field("path", &self.path)
            .field("last_appended", &self.last_appended.load(Ordering::Relaxed))
            .field("durable_id", &*self.durable_tx.borrow())
            .finish()
    }
}

impl Store {
    /// Open (creating if needed) the store in `dir` for a running
    /// process. Reads and clears the clean-shutdown marker.
    pub fn open(dir: &Path) -> Result<Self, StoreError> {
        std::fs::create_dir_all(dir).map_err(|e| StoreError::Open {
            path: dir.to_path_buf(),
            message: format!("cannot create the state directory: {e}"),
        })?;
        Self::open_file(&dir.join(STORE_FILE_NAME), true, true)
    }

    /// Open an existing store for an offline tool: never creates the
    /// file and leaves the clean-shutdown marker alone.
    fn open_existing(dir: &Path) -> Result<Self, StoreError> {
        let path = dir.join(STORE_FILE_NAME);
        if !path.exists() {
            return Err(StoreError::Missing { path });
        }
        Self::open_file(&path, false, false)
    }

    fn open_file(path: &Path, create: bool, consume_clean_flag: bool) -> Result<Self, StoreError> {
        let opened = if create {
            Database::create(path)
        } else {
            Database::open(path)
        };
        let db = match opened {
            Ok(db) => db,
            Err(DatabaseError::DatabaseAlreadyOpen) => {
                return Err(StoreError::Locked {
                    path: path.to_path_buf(),
                });
            }
            Err(e) => {
                return Err(StoreError::Open {
                    path: path.to_path_buf(),
                    message: e.to_string(),
                });
            }
        };

        // One durable transaction: make sure every table exists, read
        // the id counter, and take the clean-shutdown marker.
        let txn = db.begin_write()?;
        let (next_id, clean_shutdown) = {
            txn.open_table(OUTBOX)?;
            txn.open_table(CURSORS)?;
            txn.open_table(REPOS)?;
            txn.open_table(GATE_BUFFER)?;
            txn.open_table(BACKFILL_RISK)?;
            let mut meta = txn.open_table(META)?;
            let next_id = meta.get(META_NEXT_ID)?.map(|g| g.value()).unwrap_or(1);
            let clean = meta.get(META_CLEAN_SHUTDOWN)?.map(|g| g.value()) == Some(1);
            if consume_clean_flag {
                meta.remove(META_CLEAN_SHUTDOWN)?;
            }
            (next_id, clean)
        };
        txn.commit()?;

        // Everything in the file at open is durable: the commit above
        // was.
        let last = next_id.saturating_sub(1);
        let (durable_tx, _) = watch::channel(last);
        Ok(Self {
            db,
            path: path.to_path_buf(),
            last_appended: AtomicU64::new(last),
            dirty: AtomicBool::new(false),
            durable_tx,
            clean_shutdown,
            #[cfg(test)]
            hooks: TestHooks::default(),
        })
    }

    /// Run `f` against the store on a blocking thread.
    pub async fn run_blocking<T, F>(self: &Arc<Self>, f: F) -> Result<T, StoreError>
    where
        T: Send + 'static,
        F: FnOnce(&Store) -> Result<T, StoreError> + Send + 'static,
    {
        let store = Arc::clone(self);
        match tokio::task::spawn_blocking(move || f(&store)).await {
            Ok(result) => result,
            Err(join) => Err(StoreError::Task(join.to_string())),
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Whether the previous process shut down gracefully. `false` on a
    /// brand-new store too (nothing ran before it).
    pub fn was_clean_shutdown(&self) -> bool {
        self.clean_shutdown
    }

    /// Highest outbox id appended so far (0 if none).
    pub fn last_appended_id(&self) -> u64 {
        self.last_appended.load(Ordering::Acquire)
    }

    /// Current durable watermark.
    pub fn durable_id(&self) -> u64 {
        *self.durable_tx.borrow()
    }

    /// Watch the durable watermark.
    pub fn subscribe_durable(&self) -> watch::Receiver<u64> {
        self.durable_tx.subscribe()
    }

    /// A non-durable commit is waiting for a durable one.
    pub fn is_dirty(&self) -> bool {
        self.dirty.load(Ordering::Acquire)
    }

    fn begin_non_durable(&self) -> Result<WriteTransaction, StoreError> {
        let mut txn = self.db.begin_write()?;
        txn.set_durability(Durability::None)?;
        Ok(txn)
    }

    // ─── Outbox ────────────────────────────────────────────────────

    /// Append one entry in a non-durable commit and return its id.
    /// With `cursor = (cursor key, seq)`, the same commit moves that
    /// cursor forward to `seq` (never backwards).
    pub fn append(
        &self,
        event_type: &str,
        data: &[u8],
        seq: Option<u64>,
        cursor: Option<(&str, u64)>,
    ) -> Result<u64, StoreError> {
        let value = encode_entry(event_type, data, seq, chrono::Utc::now().timestamp_millis());
        let txn = self.begin_non_durable()?;
        let id = {
            let mut meta = txn.open_table(META)?;
            let id = meta.get(META_NEXT_ID)?.map(|g| g.value()).unwrap_or(1);
            meta.insert(META_NEXT_ID, id + 1)?;
            let mut outbox = txn.open_table(OUTBOX)?;
            outbox.insert(id, value.as_slice())?;
            if let Some((key, seq)) = cursor {
                let mut cursors = txn.open_table(CURSORS)?;
                let stored = cursors.get(key)?.map(|g| g.value());
                if stored.is_none_or(|c| seq > c) {
                    cursors.insert(key, seq)?;
                }
            }
            id
        };
        txn.commit()?;
        self.last_appended.fetch_max(id, Ordering::AcqRel);
        self.dirty.store(true, Ordering::Release);
        Ok(id)
    }

    /// Entries with `after < id <= upto`, oldest first, at most
    /// `limit`.
    pub fn read_after(
        &self,
        after: u64,
        upto: u64,
        limit: usize,
    ) -> Result<Vec<OutboxEntry>, StoreError> {
        let Some(start) = after.checked_add(1) else {
            return Ok(Vec::new());
        };
        if start > upto || limit == 0 {
            return Ok(Vec::new());
        }
        let txn = self.db.begin_read()?;
        let outbox = txn.open_table(OUTBOX)?;
        let mut out = Vec::new();
        for item in outbox.range(start..=upto)? {
            let (key, value) = item?;
            out.push(decode_entry(key.value(), value.value())?);
            if out.len() >= limit {
                break;
            }
        }
        Ok(out)
    }

    /// Id of the oldest retained entry.
    pub fn oldest_id(&self) -> Result<Option<u64>, StoreError> {
        let txn = self.db.begin_read()?;
        let outbox = txn.open_table(OUTBOX)?;
        Ok(outbox.first()?.map(|(key, _)| key.value()))
    }

    /// `appended_at` of the oldest retained entry (Unix milliseconds).
    pub fn oldest_appended_at_ms(&self) -> Result<Option<i64>, StoreError> {
        let txn = self.db.begin_read()?;
        let outbox = txn.open_table(OUTBOX)?;
        match outbox.first()? {
            Some((key, value)) => Ok(Some(
                decode_entry(key.value(), value.value())?.appended_at_ms,
            )),
            None => Ok(None),
        }
    }

    /// Number of retained entries.
    pub fn depth(&self) -> Result<u64, StoreError> {
        let txn = self.db.begin_read()?;
        Ok(txn.open_table(OUTBOX)?.len()?)
    }

    // ─── Flushing ──────────────────────────────────────────────────

    /// Make every earlier commit durable, apply `retention` to the
    /// outbox in the same transaction, then publish the durable
    /// watermark. Returns the watermark.
    pub fn flush(&self, retention: Option<&Retention>) -> Result<u64, StoreError> {
        #[cfg(test)]
        {
            if let Some(hook) = self.hooks.on_flush.lock().unwrap().as_ref() {
                hook();
            }
            if self.hooks.fail_next_flush.swap(false, Ordering::AcqRel) {
                return Err(StoreError::Db("injected flush failure".into()));
            }
        }
        self.durable_commit(|txn| {
            let mut meta = txn.open_table(META)?;
            let flushes = meta.get(META_FLUSHES)?.map(|g| g.value()).unwrap_or(0);
            meta.insert(META_FLUSHES, flushes.wrapping_add(1))?;
            if let Some(retention) = retention {
                let ack = meta.get(META_ACK)?.map(|g| g.value());
                drop(meta);
                trim_outbox(txn, retention, ack)?;
            }
            Ok(())
        })?;
        Ok(self.durable_id())
    }

    /// Run `body` in a durable transaction. Because a durable commit
    /// also persists every earlier non-durable one, it advances the
    /// durable watermark to the highest id appended before it began.
    fn durable_commit<T>(
        &self,
        body: impl FnOnce(&WriteTransaction) -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        // Both are read before the transaction begins. An append whose
        // id is at or below `high` returned before this point, so its
        // commit precedes ours in the single-writer order. Clearing
        // `dirty` first means an append that lands after this line
        // sets it again and is picked up by the next flush.
        let was_dirty = self.dirty.swap(false, Ordering::AcqRel);
        let high = self.last_appended.load(Ordering::Acquire);
        let result: Result<T, StoreError> = (|| {
            let txn = self.db.begin_write()?;
            let out = body(&txn)?;
            txn.commit()?;
            Ok(out)
        })();
        match result {
            Ok(out) => {
                self.durable_tx.send_if_modified(|current| {
                    if high > *current {
                        *current = high;
                        true
                    } else {
                        false
                    }
                });
                Ok(out)
            }
            Err(e) => {
                if was_dirty {
                    self.dirty.store(true, Ordering::Release);
                }
                Err(e)
            }
        }
    }

    // ─── Cursors ───────────────────────────────────────────────────

    pub fn get_cursor(&self, key: &str) -> Result<Option<u64>, StoreError> {
        let txn = self.db.begin_read()?;
        let cursors = txn.open_table(CURSORS)?;
        Ok(cursors.get(key)?.map(|g| g.value()))
    }

    /// Durable, forward-only: stores `max(stored, seq)`.
    pub fn set_cursor_forward(&self, key: &str, seq: u64) -> Result<(), StoreError> {
        self.durable_commit(|txn| {
            let mut cursors = txn.open_table(CURSORS)?;
            let stored = cursors.get(key)?.map(|g| g.value());
            if stored.is_none_or(|c| seq > c) {
                cursors.insert(key, seq)?;
            }
            Ok(())
        })
    }

    /// Durable overwrite, the one cursor write that may go backwards.
    pub fn rebase_cursor(&self, key: &str, seq: u64) -> Result<(), StoreError> {
        self.durable_commit(|txn| {
            let mut cursors = txn.open_table(CURSORS)?;
            cursors.insert(key, seq)?;
            Ok(())
        })
    }

    /// Durably delete a cursor; returns the value it had.
    pub fn delete_cursor(&self, key: &str) -> Result<Option<u64>, StoreError> {
        self.durable_commit(|txn| {
            let mut cursors = txn.open_table(CURSORS)?;
            Ok(cursors.remove(key)?.map(|g| g.value()))
        })
    }

    // ─── Repos ─────────────────────────────────────────────────────

    /// One repo row, as stored.
    pub fn repos_get(&self, did: &str) -> Result<Option<Vec<u8>>, StoreError> {
        let txn = self.db.begin_read()?;
        let repos = txn.open_table(REPOS)?;
        Ok(repos.get(did)?.map(|g| g.value().to_vec()))
    }

    /// Number of repo rows.
    pub fn repos_len(&self) -> Result<u64, StoreError> {
        let txn = self.db.begin_read()?;
        Ok(txn.open_table(REPOS)?.len()?)
    }

    /// Visit repo rows in DID order, starting after `after` (from the
    /// first row when `None`), inside one read transaction. `visit`
    /// returns `false` to stop.
    pub fn repos_scan(
        &self,
        after: Option<&str>,
        mut visit: impl FnMut(&str, &[u8]) -> Result<bool, StoreError>,
    ) -> Result<(), StoreError> {
        use std::ops::Bound;
        let txn = self.db.begin_read()?;
        let repos = txn.open_table(REPOS)?;
        let lower = match after {
            Some(did) => Bound::Excluded(did),
            None => Bound::Unbounded,
        };
        for item in repos.range::<&str>((lower, Bound::Unbounded))? {
            let (key, value) = item?;
            if !visit(key.value(), value.value())? {
                break;
            }
        }
        Ok(())
    }

    /// Write `puts` and remove `deletes` in one durable commit: either
    /// every change is on disk when this returns, or none is.
    pub fn repos_commit(
        &self,
        puts: &[(String, Vec<u8>)],
        deletes: &[String],
    ) -> Result<(), StoreError> {
        self.repos_apply(&RepoChange {
            puts: puts.to_vec(),
            deletes: deletes.to_vec(),
            ..RepoChange::default()
        })
    }

    /// Apply `change` in one durable commit: either all of it is on
    /// disk when this returns, or none is. Because the commit is
    /// durable it also persists every earlier gate buffer append.
    pub fn repos_apply(&self, change: &RepoChange) -> Result<(), StoreError> {
        #[cfg(test)]
        if self
            .hooks
            .fail_next_repos_commit
            .swap(false, Ordering::AcqRel)
        {
            return Err(StoreError::Db("injected repos commit failure".into()));
        }
        self.durable_commit(|txn| {
            {
                let mut repos = txn.open_table(REPOS)?;
                for (did, row) in &change.puts {
                    repos.insert(did.as_str(), row.as_slice())?;
                }
                for did in &change.deletes {
                    repos.remove(did.as_str())?;
                }
            }
            if !change.clear_buffers.is_empty() {
                let mut buffer = txn.open_table(GATE_BUFFER)?;
                for did in &change.clear_buffers {
                    let (first, last) = (gate_key(did, 0), gate_key(did, u64::MAX));
                    let mut keys = Vec::new();
                    for item in buffer.range::<&[u8]>(first.as_slice()..=last.as_slice())? {
                        keys.push(item?.0.value().to_vec());
                    }
                    for key in keys {
                        buffer.remove(key.as_slice())?;
                    }
                }
            }
            if let Some(next_gen) = change.next_gen {
                let mut meta = txn.open_table(META)?;
                meta.insert(META_NEXT_GEN, next_gen)?;
            }
            if change.clear_risk {
                let mut risk = txn.open_table(BACKFILL_RISK)?;
                let mut keys = Vec::new();
                for item in risk.iter()? {
                    keys.push(item?.0.value().to_vec());
                }
                for key in keys {
                    risk.remove(key.as_slice())?;
                }
            }
            Ok(())
        })
    }

    /// The next backfill generation to hand out (1 on a new store).
    pub fn next_gen(&self) -> Result<u64, StoreError> {
        let txn = self.db.begin_read()?;
        let meta = txn.open_table(META)?;
        Ok(meta.get(META_NEXT_GEN)?.map(|g| g.value()).unwrap_or(1))
    }

    // ─── Gate buffer ───────────────────────────────────────────────

    /// Append one held-back event for `did` in a non-durable commit and
    /// return its `ord`. It becomes persistent with the next durable
    /// commit.
    pub fn gate_append(&self, did: &str, value: &[u8]) -> Result<u64, StoreError> {
        let txn = self.begin_non_durable()?;
        let ord = {
            let mut meta = txn.open_table(META)?;
            let ord = meta.get(META_GATE_ORD)?.map(|g| g.value()).unwrap_or(1);
            meta.insert(META_GATE_ORD, ord + 1)?;
            let mut buffer = txn.open_table(GATE_BUFFER)?;
            buffer.insert(gate_key(did, ord).as_slice(), value)?;
            ord
        };
        txn.commit()?;
        self.dirty.store(true, Ordering::Release);
        Ok(ord)
    }

    /// The held-back events of `did`, as `(ord, value)` in `ord` order.
    pub fn gate_read(&self, did: &str) -> Result<Vec<(u64, Vec<u8>)>, StoreError> {
        let txn = self.db.begin_read()?;
        let buffer = txn.open_table(GATE_BUFFER)?;
        let (first, last) = (gate_key(did, 0), gate_key(did, u64::MAX));
        let mut out = Vec::new();
        for item in buffer.range::<&[u8]>(first.as_slice()..=last.as_slice())? {
            let (key, value) = item?;
            out.push((split_gate_key(key.value())?.1, value.value().to_vec()));
        }
        Ok(out)
    }

    /// Visit every held-back event as `(did, ord, value)`, in (DID,
    /// ord) order, inside one read transaction.
    pub fn gate_scan(
        &self,
        mut visit: impl FnMut(&str, u64, &[u8]) -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        let txn = self.db.begin_read()?;
        let buffer = txn.open_table(GATE_BUFFER)?;
        for item in buffer.iter()? {
            let (key, value) = item?;
            let (did, ord) = split_gate_key(key.value())?;
            visit(did, ord, value.value())?;
        }
        Ok(())
    }

    /// Number of held-back events, over all repos.
    pub fn gate_len(&self) -> Result<u64, StoreError> {
        let txn = self.db.begin_read()?;
        Ok(txn.open_table(GATE_BUFFER)?.len()?)
    }

    // ─── Backfill risk markers ─────────────────────────────────────

    /// Durably record that the backfill job `generation` of `did` is
    /// entering its risky section: parsing a fetched repo, walking its
    /// tree and verifying it. That is the part of a backfill where
    /// hostile input could take the whole process down, and the
    /// crash-loop guard counts an unclean exit against a repo only if
    /// its entry is here at the next start. Durable on return, so the
    /// entry is on disk before the first byte of the repo is parsed.
    pub fn risk_enter(&self, did: &str, generation: u64) -> Result<(), StoreError> {
        let now = u64::try_from(chrono::Utc::now().timestamp_millis()).unwrap_or(0);
        self.durable_commit(|txn| {
            let mut risk = txn.open_table(BACKFILL_RISK)?;
            risk.insert(gate_key(did, generation).as_slice(), now)?;
            Ok(())
        })
    }

    /// Durably remove the entry [`Store::risk_enter`] wrote: the job
    /// left its risky section, whatever the result.
    pub fn risk_exit(&self, did: &str, generation: u64) -> Result<(), StoreError> {
        self.durable_commit(|txn| {
            let mut risk = txn.open_table(BACKFILL_RISK)?;
            risk.remove(gate_key(did, generation).as_slice())?;
            Ok(())
        })
    }

    /// Every `(DID, generation)` that is marked as inside its risky
    /// section, in (DID, generation) order.
    pub fn risk_entries(&self) -> Result<Vec<(String, u64)>, StoreError> {
        let txn = self.db.begin_read()?;
        let risk = txn.open_table(BACKFILL_RISK)?;
        let mut out = Vec::new();
        for item in risk.iter()? {
            let (key, _) = item?;
            let (did, generation) = split_gate_key(key.value())?;
            out.push((did.to_string(), generation));
        }
        Ok(out)
    }

    // ─── Meta ──────────────────────────────────────────────────────

    /// The saved ack position, if a client ever acked.
    pub fn load_ack(&self) -> Result<Option<u64>, StoreError> {
        let txn = self.db.begin_read()?;
        let meta = txn.open_table(META)?;
        Ok(meta.get(META_ACK)?.map(|g| g.value()))
    }

    /// Save the ack position (non-durable, forward-only). Retention
    /// reads this value, so the outbox is never trimmed past a
    /// position that was not saved.
    pub fn save_ack(&self, position: u64) -> Result<(), StoreError> {
        let txn = self.begin_non_durable()?;
        {
            let mut meta = txn.open_table(META)?;
            let stored = meta.get(META_ACK)?.map(|g| g.value());
            if stored.is_none_or(|a| position > a) {
                meta.insert(META_ACK, position)?;
            }
        }
        txn.commit()?;
        self.dirty.store(true, Ordering::Release);
        Ok(())
    }

    /// Durably record a graceful shutdown. The last write of a clean
    /// exit; the next [`Store::open`] reads and clears it.
    pub fn mark_clean_shutdown(&self) -> Result<(), StoreError> {
        self.durable_commit(|txn| {
            let mut meta = txn.open_table(META)?;
            meta.insert(META_CLEAN_SHUTDOWN, 1)?;
            Ok(())
        })
    }

    // ─── Test support ──────────────────────────────────────────────

    /// Make the next [`Store::flush`] fail.
    #[cfg(test)]
    pub fn fail_next_flush(&self) {
        self.hooks.fail_next_flush.store(true, Ordering::Release);
    }

    /// Make the next [`Store::repos_commit`] fail.
    #[cfg(test)]
    pub fn fail_next_repos_commit(&self) {
        self.hooks
            .fail_next_repos_commit
            .store(true, Ordering::Release);
    }

    /// Run `hook` at the start of every [`Store::flush`].
    #[cfg(test)]
    pub fn set_on_flush(&self, hook: impl Fn() + Send + Sync + 'static) {
        *self.hooks.on_flush.lock().unwrap() = Some(Box::new(hook));
    }

    /// Simulate a crash: copy the file as it is on disk right now,
    /// without closing the database, into `dir`. Opening the copy runs
    /// the same recovery a killed process would get. (Dropping the
    /// handle instead would be a clean close, which persists
    /// non-durable commits.)
    #[cfg(test)]
    pub fn crash_copy_into(&self, dir: &Path) {
        std::fs::create_dir_all(dir).unwrap();
        std::fs::copy(&self.path, dir.join(STORE_FILE_NAME)).unwrap();
    }
}

/// Retention (inside the flusher's durable transaction). Trims the
/// oldest entries beyond `max_entries`, but never past the saved ack
/// position while one exists, until the outbox exceeds
/// `max_unacked_entries`; then it trims down to that ceiling
/// regardless, and the stream server reports the hole to the client as
/// a `gap`.
fn trim_outbox(
    txn: &WriteTransaction,
    retention: &Retention,
    ack: Option<u64>,
) -> Result<u64, StoreError> {
    let mut outbox = txn.open_table(OUTBOX)?;
    let len = outbox.len()?;
    if len <= retention.max_entries {
        return Ok(0);
    }
    let Some(first) = outbox.first()?.map(|(key, _)| key.value()) else {
        return Ok(0);
    };
    // Ids are contiguous, so "keep the newest N" is "remove ids below
    // first + (len - N)".
    let mut cut = first + (len - retention.max_entries);
    if let Some(ack) = ack {
        // Entries above the ack position are unacked: keep them …
        let ack_cut = ack.saturating_add(1);
        if cut > ack_cut {
            // … unless that would hold more than the ceiling.
            let ceiling_cut = if len > retention.max_unacked_entries {
                first + (len - retention.max_unacked_entries)
            } else {
                first
            };
            cut = ack_cut.max(ceiling_cut);
        }
    }
    let mut removed = 0u64;
    loop {
        let Some(id) = outbox.first()?.map(|(key, _)| key.value()) else {
            break;
        };
        if id >= cut {
            break;
        }
        outbox.pop_first()?;
        removed += 1;
    }
    Ok(removed)
}

// ─── Flusher ───────────────────────────────────────────────────────

#[derive(Debug, Default, Clone, Copy)]
pub struct FlusherStats {
    pub flushes: u64,
    pub failures: u64,
}

/// Handle to the flusher thread.
pub struct FlusherHandle {
    stop_tx: std::sync::mpsc::Sender<()>,
    thread: std::thread::JoinHandle<FlusherStats>,
}

impl FlusherHandle {
    /// Stop the flusher and wait for it. It does not flush on the way
    /// out; the caller's own final durable commit does that.
    pub async fn shutdown(self) -> FlusherStats {
        let _ = self.stop_tx.send(());
        let thread = self.thread;
        tokio::task::spawn_blocking(move || thread.join().unwrap_or_default())
            .await
            .unwrap_or_default()
    }
}

/// Start the flusher on its own thread: every `interval`, if a
/// non-durable commit is pending, make a durable commit (applying
/// `retention` to the outbox) and publish the durable watermark.
pub fn spawn_flusher(
    store: Arc<Store>,
    interval: Duration,
    retention: Option<Retention>,
) -> std::io::Result<FlusherHandle> {
    let (stop_tx, stop_rx) = std::sync::mpsc::channel::<()>();
    let thread = std::thread::Builder::new()
        .name("state-flusher".into())
        .spawn(move || {
            let mut stats = FlusherStats::default();
            let mut last_warn: Option<std::time::Instant> = None;
            // Anything but a timeout ends the loop: a stop request, or
            // the handle was dropped.
            while let Err(std::sync::mpsc::RecvTimeoutError::Timeout) =
                stop_rx.recv_timeout(interval)
            {
                if !store.is_dirty() {
                    continue;
                }
                match store.flush(retention.as_ref()) {
                    Ok(_) => stats.flushes += 1,
                    Err(err) => {
                        stats.failures += 1;
                        // At most one WARN per 30 s; the next tick
                        // retries either way.
                        let now = std::time::Instant::now();
                        if last_warn.is_none_or(|t| now.duration_since(t).as_secs() >= 30) {
                            warn!(
                                target: "horizon_firehose::metrics",
                                event_type = "state_flush_failed",
                                error = %err,
                                "state store flush failed; retrying on the next tick"
                            );
                            last_warn = Some(now);
                        }
                    }
                }
            }
            debug!(?stats, "state flusher stopped");
            stats
        })?;
    Ok(FlusherHandle { stop_tx, thread })
}

// ─── Offline tool ──────────────────────────────────────────────────

/// `horizon-firehose state reset-cursor`: delete the stored cursor of
/// one relay from the store in `dir`, so the next start resumes that
/// relay from its live tip. The process that owns the store must be
/// stopped (the file is locked otherwise). Returns the deleted value,
/// or `None` if there was no cursor for the relay.
pub fn reset_cursor(dir: &Path, relay_url: &str) -> Result<Option<u64>, StoreError> {
    let store = Store::open_existing(dir)?;
    store.delete_cursor(&crate::cursor::cursor_key(relay_url))
}

/// How many repos the store in `dir` tracks, counting the `seeds`
/// (`repos.dids`) that are not in it yet: the number a start with this
/// configuration ends up tracking. For `startup_metrics`, which is
/// logged before the store is opened for the run. Never creates the
/// file and leaves the clean-shutdown marker alone; fails while another
/// process has the store.
pub fn count_tracked_with(dir: &Path, seeds: &[String]) -> Result<u64, StoreError> {
    let seeds: std::collections::BTreeSet<&str> = seeds.iter().map(String::as_str).collect();
    let store = match Store::open_existing(dir) {
        Ok(store) => store,
        Err(StoreError::Missing { .. }) => return Ok(seeds.len() as u64),
        Err(err) => return Err(err),
    };
    let mut count = store.repos_len()?;
    for did in seeds {
        if store.repos_get(did)?.is_none() {
            count += 1;
        }
    }
    Ok(count)
}

#[cfg(test)]
mod tests {
    use super::*;

    const KEY: &str = "firehose:cursor:test";

    #[test]
    fn tracked_repos_are_counted_with_the_seeds_before_the_run_opens_the_store() {
        let dir = tempfile::tempdir().unwrap();
        let seeds = |list: &[&str]| -> Vec<String> { list.iter().map(|s| s.to_string()).collect() };
        // No store yet: only the seeds, each once.
        assert_eq!(
            count_tracked_with(dir.path(), &seeds(&["did:plc:a", "did:plc:b", "did:plc:a"]))
                .unwrap(),
            2
        );
        assert!(
            !dir.path().join(STORE_FILE_NAME).exists(),
            "counting must not create the store"
        );

        {
            let s = open(&dir);
            s.repos_commit(
                &[
                    ("did:plc:a".to_string(), b"{}".to_vec()),
                    ("did:plc:c".to_string(), b"{}".to_vec()),
                ],
                &[],
            )
            .unwrap();
            // While the store is in use the count is refused, not
            // guessed.
            assert!(matches!(
                count_tracked_with(dir.path(), &[]),
                Err(StoreError::Locked { .. })
            ));
            s.mark_clean_shutdown().unwrap();
        }
        // Stored rows, plus the one seed that is not stored.
        assert_eq!(count_tracked_with(dir.path(), &[]).unwrap(), 2);
        assert_eq!(
            count_tracked_with(dir.path(), &seeds(&["did:plc:a", "did:plc:b"])).unwrap(),
            3
        );
        // Counting added no row and did not take the clean-shutdown
        // marker from the start that follows.
        let s = open(&dir);
        assert!(s.was_clean_shutdown());
        assert_eq!(s.repos_len().unwrap(), 2);
    }

    fn open(dir: &tempfile::TempDir) -> Store {
        Store::open(dir.path()).expect("open store")
    }

    fn ids(entries: &[OutboxEntry]) -> Vec<u64> {
        entries.iter().map(|e| e.id).collect()
    }

    #[test]
    fn entry_encoding_round_trips_with_and_without_seq() {
        for seq in [None, Some(0), Some(u64::MAX)] {
            let bytes = encode_entry("commit", br#"{"a":1}"#, seq, 1_700_000_000_123);
            let e = decode_entry(9, &bytes).unwrap();
            assert_eq!(e.id, 9);
            assert_eq!(e.event_type, "commit");
            assert_eq!(e.data, br#"{"a":1}"#);
            assert_eq!(e.seq, seq);
            assert_eq!(e.appended_at_ms, 1_700_000_000_123);
        }
        assert!(matches!(
            decode_entry(3, b"short"),
            Err(StoreError::CorruptEntry { id: 3 })
        ));
    }

    #[test]
    fn append_assigns_increasing_ids_and_reads_back_in_order() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(&dir);
        assert_eq!(s.last_appended_id(), 0);
        assert_eq!(s.oldest_id().unwrap(), None);
        let a = s.append("commit", b"{\"n\":1}", Some(10), None).unwrap();
        let b = s.append("resume", b"{\"n\":2}", None, None).unwrap();
        let c = s.append("commit", b"{\"n\":3}", Some(11), None).unwrap();
        assert_eq!((a, b, c), (1, 2, 3));
        assert_eq!(s.depth().unwrap(), 3);
        assert_eq!(s.oldest_id().unwrap(), Some(1));
        assert!(s.oldest_appended_at_ms().unwrap().unwrap() > 0);

        let all = s.read_after(0, 3, 100).unwrap();
        assert_eq!(ids(&all), vec![1, 2, 3]);
        assert_eq!(all[1].event_type, "resume");
        assert_eq!(all[1].seq, None);
        assert_eq!(all[2].seq, Some(11));
        assert_eq!(all[2].data, b"{\"n\":3}");
        // Bounds: exclusive below, inclusive above, limited.
        assert_eq!(ids(&s.read_after(1, 3, 100).unwrap()), vec![2, 3]);
        assert_eq!(ids(&s.read_after(0, 2, 100).unwrap()), vec![1, 2]);
        assert_eq!(ids(&s.read_after(0, 3, 2).unwrap()), vec![1, 2]);
        assert!(s.read_after(3, 3, 100).unwrap().is_empty());
        assert!(s.read_after(5, 3, 100).unwrap().is_empty());
        assert!(s.read_after(u64::MAX, u64::MAX, 100).unwrap().is_empty());
    }

    #[test]
    fn durable_id_moves_only_on_a_durable_commit() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(&dir);
        let mut rx = s.subscribe_durable();
        s.append("commit", b"{}", Some(1), None).unwrap();
        s.append("commit", b"{}", Some(2), None).unwrap();
        assert_eq!(s.durable_id(), 0, "non-durable appends are not durable");
        assert!(s.is_dirty());
        assert!(!rx.has_changed().unwrap());

        assert_eq!(s.flush(None).unwrap(), 2);
        assert_eq!(s.durable_id(), 2);
        assert!(!s.is_dirty());
        assert!(rx.has_changed().unwrap());
        assert_eq!(*rx.borrow_and_update(), 2);

        // A cursor write is a durable commit too, so it covers appends.
        s.append("commit", b"{}", Some(3), None).unwrap();
        s.set_cursor_forward(KEY, 3).unwrap();
        assert_eq!(s.durable_id(), 3);
    }

    #[test]
    fn append_moves_the_cursor_forward_only_in_the_same_commit() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(&dir);
        s.append("commit", b"{}", Some(50), Some((KEY, 50)))
            .unwrap();
        assert_eq!(s.get_cursor(KEY).unwrap(), Some(50));
        // A lower value can never rewind it.
        s.append("commit", b"{}", Some(40), Some((KEY, 40)))
            .unwrap();
        assert_eq!(s.get_cursor(KEY).unwrap(), Some(50));
        s.append("commit", b"{}", Some(51), Some((KEY, 51)))
            .unwrap();
        assert_eq!(s.get_cursor(KEY).unwrap(), Some(51));
        // No cursor argument, no cursor change.
        s.append("resume", b"{}", None, None).unwrap();
        assert_eq!(s.get_cursor(KEY).unwrap(), Some(51));
        // The persister's write is forward-only as well.
        s.set_cursor_forward(KEY, 7).unwrap();
        assert_eq!(s.get_cursor(KEY).unwrap(), Some(51));
        s.set_cursor_forward(KEY, 60).unwrap();
        assert_eq!(s.get_cursor(KEY).unwrap(), Some(60));
        // Only rebase goes backwards.
        s.rebase_cursor(KEY, 9).unwrap();
        assert_eq!(s.get_cursor(KEY).unwrap(), Some(9));
    }

    /// The property the whole design leans on: after a crash the file
    /// holds exactly the last durable commit. Entries and the cursor
    /// moves appended after it are gone together, and so is the id
    /// counter, so the lost ids are handed out again.
    #[test]
    fn crash_loses_exactly_the_non_durable_suffix_with_its_cursor_and_ids() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(&dir);
        s.append("commit", b"{\"n\":1}", Some(101), Some((KEY, 101)))
            .unwrap();
        s.append("commit", b"{\"n\":2}", Some(102), Some((KEY, 102)))
            .unwrap();
        s.flush(None).unwrap();
        s.append("commit", b"{\"n\":3}", Some(103), Some((KEY, 103)))
            .unwrap();
        s.append("commit", b"{\"n\":4}", Some(104), Some((KEY, 104)))
            .unwrap();
        // The live handle sees all four.
        assert_eq!(s.depth().unwrap(), 4);
        assert_eq!(s.get_cursor(KEY).unwrap(), Some(104));
        assert_eq!(s.durable_id(), 2);

        let crashed = tempfile::tempdir().unwrap();
        s.crash_copy_into(crashed.path());
        let r = Store::open(crashed.path()).expect("recover");
        assert!(!r.was_clean_shutdown());
        assert_eq!(ids(&r.read_after(0, u64::MAX, 100).unwrap()), vec![1, 2]);
        assert_eq!(
            r.get_cursor(KEY).unwrap(),
            Some(102),
            "the cursor must not cover entries the crash took"
        );
        assert_eq!(r.last_appended_id(), 2);
        assert_eq!(r.durable_id(), 2);
        // The replayed frames get the same ids the lost entries had.
        let id = r
            .append("commit", b"{\"n\":3}", Some(103), Some((KEY, 103)))
            .unwrap();
        assert_eq!(id, 3);
    }

    #[test]
    fn rebase_survives_a_crash_right_after_it() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(&dir);
        s.append("commit", b"{}", Some(1000), Some((KEY, 1000)))
            .unwrap();
        s.flush(None).unwrap();
        s.rebase_cursor(KEY, 9).unwrap();
        let crashed = tempfile::tempdir().unwrap();
        s.crash_copy_into(crashed.path());
        let r = Store::open(crashed.path()).unwrap();
        assert_eq!(r.get_cursor(KEY).unwrap(), Some(9));
    }

    /// The counterpart of the crash test, and the reason that test
    /// copies the file instead of dropping the handle: closing the
    /// database normally persists non-durable commits.
    #[test]
    fn clean_close_keeps_non_durable_commits_and_ids_continue() {
        let dir = tempfile::tempdir().unwrap();
        {
            let s = open(&dir);
            s.append("commit", b"{}", Some(1), Some((KEY, 1))).unwrap();
            s.append("commit", b"{}", Some(2), Some((KEY, 2))).unwrap();
            assert_eq!(s.durable_id(), 0, "nothing here was a durable commit");
        }
        let s = open(&dir);
        assert!(!s.was_clean_shutdown(), "closed, but never marked clean");
        assert_eq!(s.depth().unwrap(), 2);
        assert_eq!(s.durable_id(), 2);
        assert_eq!(s.get_cursor(KEY).unwrap(), Some(2));
        assert_eq!(s.append("commit", b"{}", Some(3), None).unwrap(), 3);
    }

    #[test]
    fn clean_shutdown_marker_is_consumed_by_the_next_open() {
        let dir = tempfile::tempdir().unwrap();
        {
            let s = open(&dir);
            assert!(!s.was_clean_shutdown(), "a new store had no predecessor");
            s.mark_clean_shutdown().unwrap();
        }
        {
            let s = open(&dir);
            assert!(s.was_clean_shutdown());
            // No mark this time: this run "crashes" (drops) instead.
        }
        let s = open(&dir);
        assert!(
            !s.was_clean_shutdown(),
            "the marker must not outlive the start that read it"
        );
    }

    #[test]
    fn a_second_open_of_the_same_directory_is_refused_as_locked() {
        let dir = tempfile::tempdir().unwrap();
        let first = open(&dir);
        match Store::open(dir.path()) {
            Err(StoreError::Locked { path }) => {
                assert!(path.ends_with(STORE_FILE_NAME));
            }
            other => panic!("expected Locked, got {other:?}"),
        }
        drop(first);
        Store::open(dir.path()).expect("free again after the first handle closes");
    }

    #[test]
    fn ids_never_repeat_after_retention_empties_old_entries() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(&dir);
        let keep_one = Retention {
            max_entries: 1,
            max_unacked_entries: 1,
        };
        for n in 1..=5u64 {
            assert_eq!(s.append("commit", b"{}", Some(n), None).unwrap(), n);
        }
        s.flush(Some(&keep_one)).unwrap();
        assert_eq!(ids(&s.read_after(0, u64::MAX, 100).unwrap()), vec![5]);
        assert_eq!(s.append("commit", b"{}", Some(6), None).unwrap(), 6);
        drop(s);
        let s = open(&dir);
        assert_eq!(s.append("commit", b"{}", Some(7), None).unwrap(), 7);
    }

    #[test]
    fn retention_without_an_ack_position_keeps_the_newest_max_entries() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(&dir);
        let r = Retention {
            max_entries: 3,
            max_unacked_entries: 100,
        };
        for n in 1..=10u64 {
            s.append("commit", b"{}", Some(n), None).unwrap();
        }
        s.flush(Some(&r)).unwrap();
        assert_eq!(
            ids(&s.read_after(0, u64::MAX, 100).unwrap()),
            vec![8, 9, 10]
        );
        // Under the limit nothing is trimmed.
        s.flush(Some(&r)).unwrap();
        assert_eq!(s.depth().unwrap(), 3);
    }

    #[test]
    fn retention_never_trims_past_the_ack_position_below_the_ceiling() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(&dir);
        let r = Retention {
            max_entries: 3,
            max_unacked_entries: 8,
        };
        for n in 1..=7u64 {
            s.append("commit", b"{}", Some(n), None).unwrap();
        }
        // The client has acked through 2: entries 3.. are unacked.
        s.save_ack(2).unwrap();
        s.flush(Some(&r)).unwrap();
        assert_eq!(
            ids(&s.read_after(0, u64::MAX, 100).unwrap()),
            vec![3, 4, 5, 6, 7],
            "acked entries go, unacked entries stay although over max_entries"
        );
        // The ack moves on: now the plain limit applies again.
        s.save_ack(7).unwrap();
        s.flush(Some(&r)).unwrap();
        assert_eq!(ids(&s.read_after(0, u64::MAX, 100).unwrap()), vec![5, 6, 7]);
    }

    #[test]
    fn retention_trims_past_the_ack_position_only_above_max_unacked() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(&dir);
        let r = Retention {
            max_entries: 3,
            max_unacked_entries: 8,
        };
        s.append("commit", b"{}", Some(1), None).unwrap();
        s.save_ack(1).unwrap();
        for n in 2..=12u64 {
            s.append("commit", b"{}", Some(n), None).unwrap();
        }
        s.flush(Some(&r)).unwrap();
        // 12 entries, ceiling 8: the oldest four go, including three
        // the client never acked.
        assert_eq!(
            ids(&s.read_after(0, u64::MAX, 100).unwrap()),
            (5..=12).collect::<Vec<_>>()
        );
        assert_eq!(s.load_ack().unwrap(), Some(1));
    }

    #[test]
    fn ack_position_is_forward_only_and_persists() {
        let dir = tempfile::tempdir().unwrap();
        {
            let s = open(&dir);
            assert_eq!(s.load_ack().unwrap(), None);
            s.save_ack(5).unwrap();
            s.save_ack(3).unwrap();
            assert_eq!(s.load_ack().unwrap(), Some(5));
            s.flush(None).unwrap();
        }
        let s = open(&dir);
        assert_eq!(s.load_ack().unwrap(), Some(5));
    }

    #[test]
    fn failed_flush_leaves_the_store_dirty_and_the_watermark_unmoved() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(&dir);
        s.append("commit", b"{}", Some(1), None).unwrap();
        s.fail_next_flush();
        assert!(s.flush(None).is_err());
        assert_eq!(s.durable_id(), 0);
        assert!(s.is_dirty());
        assert_eq!(s.flush(None).unwrap(), 1);
    }

    #[tokio::test]
    async fn flusher_makes_pending_appends_durable_and_applies_retention() {
        let dir = tempfile::tempdir().unwrap();
        let s = Arc::new(open(&dir));
        let mut rx = s.subscribe_durable();
        let flusher = spawn_flusher(
            s.clone(),
            Duration::from_millis(10),
            Some(Retention {
                max_entries: 2,
                max_unacked_entries: 2,
            }),
        )
        .unwrap();
        for n in 1..=4u64 {
            s.run_blocking(move |s| s.append("commit", b"{}", Some(n), None))
                .await
                .unwrap();
        }
        tokio::time::timeout(Duration::from_secs(5), rx.wait_for(|d| *d == 4))
            .await
            .expect("the flusher must publish the watermark")
            .unwrap();
        assert_eq!(s.depth().unwrap(), 2);
        let stats = flusher.shutdown().await;
        assert!(stats.flushes >= 1);
        assert_eq!(stats.failures, 0);
    }

    #[tokio::test]
    async fn flusher_does_not_commit_when_nothing_is_pending() {
        let dir = tempfile::tempdir().unwrap();
        let s = Arc::new(open(&dir));
        let flusher = spawn_flusher(s.clone(), Duration::from_millis(5), None).unwrap();
        tokio::time::sleep(Duration::from_millis(60)).await;
        let stats = flusher.shutdown().await;
        assert_eq!(stats.flushes, 0, "an idle store must not fsync every tick");
    }

    fn repo_dids(s: &Store, after: Option<&str>) -> Vec<String> {
        let mut out = Vec::new();
        s.repos_scan(after, |did, _| {
            out.push(did.to_string());
            Ok(true)
        })
        .unwrap();
        out
    }

    #[test]
    fn repos_commit_puts_and_deletes_together_and_scans_in_did_order() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(&dir);
        assert_eq!(s.repos_len().unwrap(), 0);
        s.repos_commit(
            &[
                ("did:plc:ccc".into(), b"c1".to_vec()),
                ("did:plc:aaa".into(), b"a1".to_vec()),
                ("did:plc:bbb".into(), b"b1".to_vec()),
            ],
            &[],
        )
        .unwrap();
        assert_eq!(
            repo_dids(&s, None),
            vec!["did:plc:aaa", "did:plc:bbb", "did:plc:ccc"]
        );
        // `after` is exclusive, and need not name an existing row.
        assert_eq!(
            repo_dids(&s, Some("did:plc:aaa")),
            vec!["did:plc:bbb", "did:plc:ccc"]
        );
        assert_eq!(
            repo_dids(&s, Some("did:plc:b")),
            vec!["did:plc:bbb", "did:plc:ccc"]
        );
        assert!(repo_dids(&s, Some("did:plc:ccc")).is_empty());

        // One commit replaces a row, adds one and deletes one.
        s.repos_commit(
            &[
                ("did:plc:aaa".into(), b"a2".to_vec()),
                ("did:plc:ddd".into(), b"d1".to_vec()),
            ],
            &["did:plc:bbb".into(), "did:plc:never".into()],
        )
        .unwrap();
        assert_eq!(s.repos_get("did:plc:aaa").unwrap().unwrap(), b"a2");
        assert_eq!(s.repos_get("did:plc:bbb").unwrap(), None);
        assert_eq!(s.repos_len().unwrap(), 3);

        // The visitor can stop the scan.
        let mut seen = 0;
        s.repos_scan(None, |_, _| {
            seen += 1;
            Ok(seen < 2)
        })
        .unwrap();
        assert_eq!(seen, 2);
    }

    /// A repo change is on disk when `repos_commit` returns: a crash
    /// right after it loses nothing, and the durable commit also covers
    /// the outbox appends before it.
    #[test]
    fn repos_commit_is_durable_and_survives_a_crash() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(&dir);
        s.append("commit", b"{}", Some(1), None).unwrap();
        s.repos_commit(&[("did:plc:aaa".into(), b"row".to_vec())], &[])
            .unwrap();
        assert_eq!(s.durable_id(), 1);
        // A later non-durable write does not survive; the row does.
        s.append("commit", b"{}", Some(2), None).unwrap();

        let crashed = tempfile::tempdir().unwrap();
        s.crash_copy_into(crashed.path());
        let r = Store::open(crashed.path()).unwrap();
        assert_eq!(r.repos_get("did:plc:aaa").unwrap().unwrap(), b"row");
        assert_eq!(r.depth().unwrap(), 1);

        // And a delete is as durable as a put.
        s.repos_commit(&[], &["did:plc:aaa".into()]).unwrap();
        let crashed = tempfile::tempdir().unwrap();
        s.crash_copy_into(crashed.path());
        let r = Store::open(crashed.path()).unwrap();
        assert_eq!(r.repos_get("did:plc:aaa").unwrap(), None);
    }

    #[test]
    fn failed_repos_commit_changes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(&dir);
        s.repos_commit(&[("did:plc:aaa".into(), b"old".to_vec())], &[])
            .unwrap();
        s.fail_next_repos_commit();
        assert!(
            s.repos_commit(
                &[("did:plc:bbb".into(), b"new".to_vec())],
                &["did:plc:aaa".into()],
            )
            .is_err()
        );
        assert_eq!(repo_dids(&s, None), vec!["did:plc:aaa"]);
        assert_eq!(s.repos_get("did:plc:aaa").unwrap().unwrap(), b"old");
    }

    fn buffered(s: &Store, did: &str) -> Vec<(u64, Vec<u8>)> {
        s.gate_read(did).unwrap()
    }

    #[test]
    fn gate_buffer_reads_back_per_repo_in_arrival_order() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(&dir);
        // One DID is a prefix of the other: their ranges must not mix.
        let (a, ab) = ("did:plc:a", "did:plc:ab");
        let o1 = s.gate_append(a, b"a1").unwrap();
        let o2 = s.gate_append(ab, b"ab1").unwrap();
        let o3 = s.gate_append(a, b"a2").unwrap();
        assert!(o1 < o2 && o2 < o3, "ord is one counter over all repos");
        assert!(s.is_dirty(), "an append waits for a durable commit");

        assert_eq!(
            buffered(&s, a),
            vec![(o1, b"a1".to_vec()), (o3, b"a2".to_vec())]
        );
        assert_eq!(buffered(&s, ab), vec![(o2, b"ab1".to_vec())]);
        assert!(buffered(&s, "did:plc:").is_empty());
        assert_eq!(s.gate_len().unwrap(), 3);

        let mut seen = Vec::new();
        s.gate_scan(|did, ord, value| {
            seen.push((did.to_string(), ord, value.to_vec()));
            Ok(())
        })
        .unwrap();
        assert_eq!(
            seen,
            vec![
                (a.to_string(), o1, b"a1".to_vec()),
                (a.to_string(), o3, b"a2".to_vec()),
                (ab.to_string(), o2, b"ab1".to_vec()),
            ]
        );
    }

    /// The durability the gate relies on: an append is lost by a crash
    /// until a durable commit follows it, and `ord` never repeats for
    /// an entry that survived.
    #[test]
    fn gate_append_is_durable_only_after_a_durable_commit() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(&dir);
        let did = "did:plc:aaa";
        let first = s.gate_append(did, b"one").unwrap();
        s.flush(None).unwrap();
        s.gate_append(did, b"two").unwrap();

        let crashed = tempfile::tempdir().unwrap();
        s.crash_copy_into(crashed.path());
        let r = Store::open(crashed.path()).unwrap();
        assert_eq!(buffered(&r, did), vec![(first, b"one".to_vec())]);
        let again = r.gate_append(did, b"two again").unwrap();
        assert!(again > first);
    }

    #[test]
    fn repos_apply_writes_rows_clears_buffers_and_moves_the_generation_together() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(&dir);
        let (a, b) = ("did:plc:aaa", "did:plc:bbb");
        assert_eq!(s.next_gen().unwrap(), 1);
        s.gate_append(a, b"a1").unwrap();
        s.gate_append(a, b"a2").unwrap();
        let kept = s.gate_append(b, b"b1").unwrap();

        let change = RepoChange {
            puts: vec![(a.into(), b"row".to_vec())],
            deletes: vec![],
            clear_buffers: vec![a.into()],
            next_gen: Some(8),
            clear_risk: false,
        };
        // A failed commit leaves all four parts as they were.
        s.fail_next_repos_commit();
        assert!(s.repos_apply(&change).is_err());
        assert_eq!(buffered(&s, a).len(), 2);
        assert_eq!(s.repos_get(a).unwrap(), None);
        assert_eq!(s.next_gen().unwrap(), 1);

        s.repos_apply(&change).unwrap();
        // All of it is durable: a crash right after keeps it, together
        // with the other repo's earlier (non-durable) append.
        let crashed = tempfile::tempdir().unwrap();
        s.crash_copy_into(crashed.path());
        let r = Store::open(crashed.path()).unwrap();
        assert!(buffered(&r, a).is_empty());
        assert_eq!(buffered(&r, b), vec![(kept, b"b1".to_vec())]);
        assert_eq!(r.repos_get(a).unwrap().unwrap(), b"row");
        assert_eq!(r.next_gen().unwrap(), 8);
    }

    /// The marker a backfill worker writes before it parses a repo is
    /// on disk when `risk_enter` returns (a crash right after keeps
    /// it), is per (DID, generation), and is gone durably after
    /// `risk_exit`.
    #[test]
    fn risk_markers_are_durable_per_job_and_removed_durably() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(&dir);
        let (a, b) = ("did:plc:aaaa", "did:plc:aaaab");
        assert!(s.risk_entries().unwrap().is_empty());

        s.risk_enter(a, 3).unwrap();
        s.risk_enter(b, 4).unwrap();
        s.risk_enter(a, 9).unwrap();
        let crash = tempfile::tempdir().unwrap();
        s.crash_copy_into(crash.path());
        assert_eq!(
            Store::open(crash.path()).unwrap().risk_entries().unwrap(),
            vec![(a.to_string(), 3), (a.to_string(), 9), (b.to_string(), 4)],
            "every marker survives a crash right after it was written"
        );

        // Leaving one job's section removes that job's marker only.
        s.risk_exit(a, 3).unwrap();
        s.risk_exit(a, 77).unwrap(); // never entered: nothing to remove
        let crash = tempfile::tempdir().unwrap();
        s.crash_copy_into(crash.path());
        assert_eq!(
            Store::open(crash.path()).unwrap().risk_entries().unwrap(),
            vec![(a.to_string(), 9), (b.to_string(), 4)]
        );

        // Restart recovery empties the table together with its row
        // changes, or not at all.
        let change = RepoChange {
            puts: vec![(a.into(), b"row".to_vec())],
            clear_risk: true,
            ..RepoChange::default()
        };
        s.fail_next_repos_commit();
        assert!(s.repos_apply(&change).is_err());
        assert_eq!(s.risk_entries().unwrap().len(), 2);
        s.repos_apply(&change).unwrap();
        let crash = tempfile::tempdir().unwrap();
        s.crash_copy_into(crash.path());
        let reopened = Store::open(crash.path()).unwrap();
        assert!(reopened.risk_entries().unwrap().is_empty());
        assert_eq!(reopened.repos_get(a).unwrap(), Some(b"row".to_vec()));
    }

    #[test]
    fn reset_cursor_deletes_one_relay_cursor_from_a_closed_store() {
        let relay_a = "wss://relay-a.test/xrpc/com.atproto.sync.subscribeRepos";
        let relay_b = "wss://relay-b.test/xrpc/com.atproto.sync.subscribeRepos";
        let key_a = crate::cursor::cursor_key(relay_a);
        let key_b = crate::cursor::cursor_key(relay_b);
        let dir = tempfile::tempdir().unwrap();
        {
            let s = open(&dir);
            s.set_cursor_forward(&key_a, 111).unwrap();
            s.set_cursor_forward(&key_b, 222).unwrap();
            s.append("commit", b"{}", Some(1), None).unwrap();
            s.mark_clean_shutdown().unwrap();
        }
        assert_eq!(reset_cursor(dir.path(), relay_a).unwrap(), Some(111));
        // Deleting again finds nothing.
        assert_eq!(reset_cursor(dir.path(), relay_a).unwrap(), None);

        let s = open(&dir);
        assert_eq!(s.get_cursor(&key_a).unwrap(), None);
        assert_eq!(
            s.get_cursor(&key_b).unwrap(),
            Some(222),
            "other relays are untouched"
        );
        assert_eq!(s.depth().unwrap(), 1, "the outbox is untouched");
        assert!(
            s.was_clean_shutdown(),
            "the tool must not consume the clean-shutdown marker"
        );
    }

    #[test]
    fn reset_cursor_refuses_a_store_that_is_in_use_or_missing() {
        let relay = "wss://relay-a.test/xrpc/com.atproto.sync.subscribeRepos";
        let key = crate::cursor::cursor_key(relay);
        let dir = tempfile::tempdir().unwrap();
        let s = open(&dir);
        s.set_cursor_forward(&key, 5).unwrap();
        assert!(matches!(
            reset_cursor(dir.path(), relay),
            Err(StoreError::Locked { .. })
        ));
        assert_eq!(s.get_cursor(&key).unwrap(), Some(5), "nothing was deleted");
        drop(s);

        let empty = tempfile::tempdir().unwrap();
        assert!(matches!(
            reset_cursor(empty.path(), relay),
            Err(StoreError::Missing { .. })
        ));
        assert!(
            !empty.path().join(STORE_FILE_NAME).exists(),
            "the tool must not create a store"
        );
    }
}
