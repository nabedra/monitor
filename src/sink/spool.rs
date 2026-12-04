//! The durable buffer of batches waiting to be written.
//!
//! Each batch's rows live in their own `<id>.rows` file. The metadata lives in
//! `index.json`, a snapshot, plus `journal`, an append-only log of the changes made
//! since that snapshot. Every change is one checksummed journal line that is synced
//! before the change is acknowledged, so a change costs one small append instead of a
//! rewrite of the whole index. The journal is folded into a new snapshot once it is
//! as large as the snapshot. A table spec is stored once and entries refer to it by a
//! small id; a spec that no entry refers to any more is dropped with its last entry.
//!
//! The spool is shared by the thread that samples (it queues batches) and the thread that
//! writes (it reads, prepares and settles them) behind one mutex, which is never held
//! across a network request. The entry a write is in flight for is pinned: eviction
//! passes over it, so its settlement always finds it.

use crate::Result;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    fs::{self, File, OpenOptions},
    io::{BufRead, BufReader, BufWriter, ErrorKind, Read, Write},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};
use uuid::Uuid;

use super::{DropNote, Stats, TableSpec as Table, digest};

/// Why rows were evicted to make room for a new batch.
const FULL: &str = "the buffer was full (buffer.max_disk), so the oldest buffered rows were \
                    dropped to make room for new ones";
/// Why rows were evicted after the disk limit was lowered.
const LOWERED: &str = "buffer.max_disk was lowered, so the oldest buffered rows were dropped";
/// Why a new batch was dropped although older rows are buffered.
const FULL_IN_FLIGHT: &str = "the buffer was full (buffer.max_disk) and only the batch being \
                              written could have made room, so new rows were dropped";

/// The spool's counters, readable without its lock: `status` never waits for a disk write.
#[derive(Default)]
pub(super) struct Counters {
    sent: AtomicU64,
    dropped: AtomicU64,
    buffered_rows: AtomicU64,
    buffered_bytes: AtomicU64,
    poisoned: AtomicBool,
    /// The most recent drop not yet taken by [`Counters::take_drop`].
    last_drop: Mutex<Option<DropNote>>,
}

impl Counters {
    pub fn stats(&self) -> Stats {
        Stats {
            rows_sent: self.sent.load(Ordering::Acquire),
            rows_dropped: self.dropped.load(Ordering::Acquire),
            buffered_rows: self.buffered_rows.load(Ordering::Acquire),
            buffered_bytes: self.buffered_bytes.load(Ordering::Acquire),
        }
    }

    pub fn poisoned(&self) -> bool {
        self.poisoned.load(Ordering::Acquire)
    }

    pub fn take_drop(&self) -> Option<DropNote> {
        self.last_drop
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
    }
}

const VERSION: u32 = 2;
const INDEX: &str = "index.json";
const INDEX_TEMP: &str = "index.tmp";
const JOURNAL: &str = "journal";
const ROWS_TEMP: &str = "rows.tmp";
/// Charged per entry on top of its rows file (rounded up to whole filesystem blocks)
/// for what it takes elsewhere on disk: its line in the snapshot, its share of the
/// journal (at most as large as the snapshot), the new snapshot written next to the old
/// one while compacting, its directory entry, and a prepared request envelope.
const ENTRY_RESERVE: u64 = 768;
/// Charged per stored table spec on top of its encoded size.
const SPEC_RESERVE: u64 = 64;
/// The journal is folded into the snapshot once it is larger than the snapshot and
/// larger than this. A large buffer compacts when its journal reaches the size of its
/// snapshot; this floor only spaces out the snapshots of a small queue. It is part of
/// the fixed overhead, so it is kept small: at 32 KiB the overhead was 64 KiB and a
/// buffer below about 70 KiB could hold no rows at all, dropping every new batch.
const MIN_COMPACTION: u64 = 4 * 1024;
/// Charged once while anything is buffered, with [`MIN_COMPACTION`] for the journal
/// below its compaction size: filesystem blocks for the partly used last block of the
/// snapshot, the journal and the temporary files, for a table spec's copies in the
/// journal and the new snapshot while compacting, and for the directory itself.
const FIXED_BLOCKS: u64 = 8;
/// The allocation unit assumed when the filesystem does not report one.
const DEFAULT_BLOCK: u64 = 4096;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct Prepared {
    pub target: String,
    pub table_id: Uuid,
    pub request_id: Uuid,
    pub prefix: String,
    pub suffix: String,
}

impl Prepared {
    pub fn new(target: &str, table_id: Uuid) -> Self {
        let request_id = Uuid::new_v4();
        Self {
            target: target.to_owned(),
            table_id,
            request_id,
            prefix: format!(
                r#"{{"request_id":"{request_id}","operation":"table.insert_many","payload":{{"table_id":"{table_id}","rows":"#
            ),
            suffix: "}}".to_owned(),
        }
    }

    /// The same write under a new request ID.
    pub fn next_request(&self) -> Self {
        Self::new(&self.target, self.table_id)
    }
}

pub(super) enum Settlement {
    Sent,
    /// Dropped, for this reason.
    Rejected(String),
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct Entry {
    pub id: Uuid,
    /// The id of this entry's table spec in [`Index::specs`].
    spec: u64,
    rows: u64,
    bytes: u64,
    checksum: String,
    cost: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prepared: Option<Box<Prepared>>,
    #[serde(default, skip_serializing_if = "is_zero")]
    consumed: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    chunk_rows: Option<u64>,
}

fn is_zero(value: &u64) -> bool {
    *value == 0
}

impl Entry {
    pub fn remaining(&self) -> u64 {
        self.rows - self.consumed
    }

    pub fn active_rows(&self) -> u64 {
        self.remaining().min(self.chunk_rows.unwrap_or(self.rows))
    }
}

/// One durable change to the index. Live changes and journal replay both go through
/// [`Index::apply`], so a replayed journal rebuilds exactly the acknowledged state.
/// Externally tagged and never flattened: serde_json's `arbitrary_precision` cannot
/// read numbers through serde's buffered (internally tagged or flattened) content.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Op {
    /// Queue an entry. `spec` is present when the entry's spec is not stored yet.
    Push {
        entry: Entry,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        spec: Option<Table>,
    },
    /// Drop these entries and count their rows as dropped. They are the oldest, except
    /// that an entry with a write in flight is passed over.
    Evict {
        ids: Vec<Uuid>,
    },
    Prepare {
        id: Uuid,
        prepared: Box<Prepared>,
    },
    /// The entry's active rows were sent or rejected. `next` is the request for the
    /// entry's next chunk, if rows remain.
    Settle {
        id: Uuid,
        rows: u64,
        sent: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        next: Option<Box<Prepared>>,
    },
    Split {
        id: Uuid,
        chunk_rows: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        prepared: Option<Box<Prepared>>,
    },
    Dropped {
        rows: u64,
    },
}

#[derive(Serialize)]
struct RecordRef<'a> {
    seq: u64,
    op: &'a Op,
}

#[derive(Deserialize)]
struct Record {
    seq: u64,
    op: Op,
}

#[derive(Default, Serialize, Deserialize)]
struct Index {
    /// Absent in a spool written before table specs were stored once.
    #[serde(default)]
    version: u32,
    /// The last journal record folded into this snapshot.
    #[serde(default)]
    seq: u64,
    sent: u64,
    dropped: u64,
    #[serde(default)]
    specs: BTreeMap<u64, Table>,
    queue: VecDeque<Entry>,
    #[serde(skip)]
    derived: Derived,
}

/// Bookkeeping rebuilt from the snapshot and journal when the spool is opened.
#[derive(Default)]
struct Derived {
    /// Entries per spec id.
    refs: HashMap<u64, usize>,
    /// The disk charge of each stored spec.
    spec_cost: HashMap<u64, u64>,
    /// Every entry's charge plus every stored spec's charge.
    used: u64,
    /// Rows still buffered.
    buffered: u64,
}

impl Index {
    fn rebuild(&mut self) -> Result<()> {
        let mut derived = Derived::default();
        for entry in &self.queue {
            *derived.refs.entry(entry.spec).or_default() += 1;
            derived.used += entry.cost;
            derived.buffered += entry.remaining();
        }
        // A spec nothing refers to is garbage; it is dropped at the next snapshot.
        self.specs.retain(|id, _| derived.refs.contains_key(id));
        for (id, spec) in &self.specs {
            let cost = spec_charge(spec)?;
            derived.spec_cost.insert(*id, cost);
            derived.used += cost;
        }
        if derived.refs.keys().any(|id| !self.specs.contains_key(id)) {
            return Err("monitor spool entry refers to a missing table".into());
        }
        self.derived = derived;
        Ok(())
    }

    fn position(&self, id: Uuid) -> std::result::Result<usize, &'static str> {
        self.queue
            .iter()
            .position(|entry| entry.id == id)
            .ok_or("monitor spool entry is missing")
    }

    /// Release an entry that left the queue, and its spec if no entry refers to it.
    fn release(&mut self, entry: &Entry) {
        self.derived.used -= entry.cost;
        self.derived.buffered -= entry.remaining();
        let refs = self
            .derived
            .refs
            .get_mut(&entry.spec)
            .expect("a queued entry's spec is counted");
        *refs -= 1;
        if *refs == 0 {
            self.derived.refs.remove(&entry.spec);
            self.specs.remove(&entry.spec);
            self.derived.used -= self
                .derived
                .spec_cost
                .remove(&entry.spec)
                .expect("a stored spec is charged");
        }
    }

    /// Apply one change. Checks everything before changing anything, so a refused
    /// change leaves the index as it was.
    fn apply(&mut self, op: &Op) -> std::result::Result<(), String> {
        match op {
            Op::Push { entry, spec } => {
                let cost = match spec {
                    Some(spec) if !self.specs.contains_key(&entry.spec) => {
                        Some(spec_charge(spec).map_err(|error| error.to_string())?)
                    }
                    None if self.specs.contains_key(&entry.spec) => None,
                    _ => return Err("monitor spool entry refers to an unexpected table".into()),
                };
                if let (Some(spec), Some(cost)) = (spec, cost) {
                    self.specs.insert(entry.spec, spec.clone());
                    self.derived.spec_cost.insert(entry.spec, cost);
                    self.derived.used += cost;
                }
                *self.derived.refs.entry(entry.spec).or_default() += 1;
                self.derived.used += entry.cost;
                self.derived.buffered += entry.remaining();
                self.queue.push_back(entry.clone());
            }
            Op::Evict { ids } => {
                let mismatch = || "monitor spool eviction does not match the queue".to_owned();
                let prefix = ids.len() <= self.queue.len()
                    && ids
                        .iter()
                        .zip(&self.queue)
                        .all(|(id, entry)| *id == entry.id);
                if prefix {
                    for _ in ids {
                        let entry = self.queue.pop_front().expect("checked above");
                        self.dropped = self.dropped.saturating_add(entry.remaining());
                        self.release(&entry);
                    }
                    return Ok(());
                }
                // One entry with a write in flight was passed over.
                let mut positions = Vec::with_capacity(ids.len());
                for id in ids {
                    positions.push(self.position(*id).map_err(|_| mismatch())?);
                }
                positions.sort_unstable();
                positions.dedup();
                if positions.len() != ids.len() {
                    return Err(mismatch());
                }
                while let Some(index) = positions.pop() {
                    let entry = self.queue.remove(index).expect("checked above");
                    self.dropped = self.dropped.saturating_add(entry.remaining());
                    self.release(&entry);
                }
            }
            Op::Prepare { id, prepared } => {
                let index = self.position(*id)?;
                self.queue[index].prepared = Some(prepared.clone());
            }
            Op::Settle {
                id,
                rows,
                sent,
                next,
            } => {
                let index = self.position(*id)?;
                let entry = &mut self.queue[index];
                if *rows != entry.active_rows() {
                    return Err("monitor spool settlement does not match its entry".into());
                }
                let counter = if *sent {
                    &mut self.sent
                } else {
                    &mut self.dropped
                };
                *counter = counter.saturating_add(*rows);
                if *rows < entry.remaining() {
                    entry.consumed += rows;
                    entry.prepared.clone_from(next);
                    self.derived.buffered -= rows;
                } else {
                    let entry = self.queue.remove(index).expect("found above");
                    self.release(&entry);
                }
            }
            Op::Split {
                id,
                chunk_rows,
                prepared,
            } => {
                let index = self.position(*id)?;
                let entry = &mut self.queue[index];
                if !(1..=entry.rows).contains(chunk_rows) {
                    return Err("monitor spool split does not match its entry".into());
                }
                entry.chunk_rows = Some(*chunk_rows);
                entry.prepared.clone_from(prepared);
            }
            Op::Dropped { rows } => self.dropped = self.dropped.saturating_add(*rows),
        }
        Ok(())
    }

    /// The oldest entries to drop so that the queue and its specs fit `budget`, with
    /// room for `keep` if given, passing over `pinned`. A spec is freed when its last
    /// entry goes. Also says whether that is enough: it may not be when `pinned` would
    /// have had to go.
    fn plan_eviction(
        &self,
        budget: u64,
        keep: Option<(&Table, u64)>,
        pinned: Option<Uuid>,
    ) -> (Vec<Uuid>, bool) {
        let mut used = self.derived.used;
        let mut refs = self.derived.refs.clone();
        let kept = keep.and_then(|(table, _)| self.find_spec(table));
        let mut kept_stored = kept.is_some();
        let needed = |used: u64, kept_stored: bool| {
            used + match keep {
                Some((_, cost)) if !kept_stored => cost,
                _ => 0,
            }
        };
        let mut evicted = Vec::new();
        for entry in &self.queue {
            if needed(used, kept_stored) <= budget {
                break;
            }
            if pinned == Some(entry.id) {
                continue;
            }
            used -= entry.cost;
            let count = refs.get_mut(&entry.spec).expect("counted");
            *count -= 1;
            if *count == 0 {
                used -= self.derived.spec_cost[&entry.spec];
                if kept == Some(entry.spec) {
                    kept_stored = false;
                }
            }
            evicted.push(entry.id);
        }
        let fits = needed(used, kept_stored) <= budget;
        (evicted, fits)
    }

    fn find_spec(&self, table: &Table) -> Option<u64> {
        self.specs
            .iter()
            .find_map(|(id, spec)| (spec == table).then_some(*id))
    }
}

/// The append-only change log after the snapshot.
struct Journal {
    file: File,
    bytes: u64,
}

pub(super) struct Spool {
    dir: PathBuf,
    _lock: File,
    max_disk: u64,
    /// The filesystem's allocation unit: a rows file takes whole blocks.
    block: u64,
    index: Index,
    journal: Journal,
    /// Bytes of the last snapshot written or read.
    snapshot_bytes: u64,
    /// Journal size that triggers the next snapshot.
    compact_at: u64,
    poisoned: bool,
    /// Held for every write to the spool's files: see [`Spool::disk_lock`].
    disk: Arc<Mutex<()>>,
    counters: Arc<Counters>,
    /// The entry a write is in flight for. Eviction passes over it.
    pinned: Option<Uuid>,
    /// The pinned entry was to be cleared, for this reason: it goes when it is unpinned.
    discard_pinned: Option<String>,
}

impl Spool {
    pub fn open(state_dir: &Path, max_disk: u64) -> Result<Self> {
        fs::create_dir_all(state_dir)?;
        let dir = state_dir.join("spool");
        let mut builder = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        match builder.create(&dir) {
            Ok(()) => sync_dir(state_dir)?,
            Err(error) if error.kind() == ErrorKind::AlreadyExists => (),
            Err(error) => return Err(error.into()),
        }
        let lock = writer(&dir.join("lock"), false)?;
        lock.try_lock()
            .map_err(|error| format!("could not lock monitor spool: {error}"))?;

        let (mut index, snapshot_bytes) = read_snapshot(&dir)?;
        let journal = replay(&dir, &mut index)?;
        let mut live = HashSet::with_capacity(index.queue.len());
        for entry in &index.queue {
            if entry.bytes > super::MAX_ROWS_BYTES as u64
                || !(1..=super::client::MAX_ROWS as u64).contains(&entry.rows)
                || entry.consumed >= entry.rows
                || entry
                    .chunk_rows
                    .is_some_and(|rows| !(1..=entry.rows).contains(&rows))
                || entry.cost < entry.bytes
                || !live.insert(entry.id)
                || fs::metadata(rows_path(&dir, entry.id))?.len() != entry.bytes
            {
                return Err("invalid or damaged monitor spool entry".into());
            }
        }
        index.version = VERSION;
        for file in fs::read_dir(&dir)? {
            let file = file?;
            let name = file.file_name();
            let Some(name) = name.to_str() else { continue };
            let orphaned_rows = name
                .strip_suffix(".rows")
                .and_then(|id| Uuid::parse_str(id).ok())
                .is_some_and(|id| !live.contains(&id));
            if orphaned_rows || matches!(name, INDEX_TEMP | ROWS_TEMP) {
                fs::remove_file(file.path())?;
            }
        }
        sync_dir(&dir)?;
        let mut spool = Self {
            block: block_size(&dir),
            dir,
            _lock: lock,
            max_disk,
            index,
            compact_at: compaction_threshold(snapshot_bytes),
            journal,
            snapshot_bytes,
            poisoned: false,
            disk: Arc::default(),
            counters: Arc::default(),
            pinned: None,
            discard_pinned: None,
        };
        spool.publish();
        spool.set_max_disk(max_disk)?;
        Ok(spool)
    }

    /// The counters, shared with readers that must not wait for the spool's lock.
    pub fn counters(&self) -> Arc<Counters> {
        self.counters.clone()
    }

    fn publish(&self) {
        let counters = &self.counters;
        counters.sent.store(self.index.sent, Ordering::Release);
        counters
            .dropped
            .store(self.index.dropped, Ordering::Release);
        counters
            .buffered_rows
            .store(self.index.derived.buffered, Ordering::Release);
        counters
            .buffered_bytes
            .store(self.used(), Ordering::Release);
        counters.poisoned.store(self.poisoned, Ordering::Release);
    }

    fn poison(&mut self) {
        self.poisoned = true;
        self.counters.poisoned.store(true, Ordering::Release);
    }

    /// The lock around this spool was poisoned by a panic: what it guards is suspect.
    pub fn mark_suspect(&mut self) {
        self.poison();
    }

    /// Remember why `rows` rows were just counted as dropped.
    fn note_drop(&self, rows: u64, reason: &str) {
        if rows == 0 {
            return;
        }
        let note = DropNote {
            reason: reason.to_owned(),
            rows,
            at_ms: super::wall_ms(),
        };
        *self
            .counters
            .last_drop
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(note);
    }

    /// A write is about to be sent for this entry: keep it until [`Spool::unpin`].
    pub fn pin(&mut self, id: Uuid) {
        debug_assert!(self.pinned.is_none());
        self.pinned = Some(id);
    }

    /// The write for the pinned entry is over. Whatever was kept only because it was in
    /// flight goes now: the entry itself if it was cleared meanwhile, and the oldest
    /// entries if the buffer is over its limit.
    pub fn unpin(&mut self) -> Result<()> {
        let Some(id) = self.pinned.take() else {
            return Ok(());
        };
        let discard = self.discard_pinned.take();
        self.check()?;
        if let Some(reason) = discard
            && self.index.position(id).is_ok()
        {
            self.drop_entries(vec![id], &reason)?;
        }
        self.evict(self.max_disk.saturating_sub(self.fixed()), LOWERED)
    }

    /// A lock held for the whole of every change to the spool's files (a journal record,
    /// with any snapshot it triggers, or a rows file written or removed). Whoever holds it
    /// may end the process without leaving a partly written file. Every change between
    /// two of these writes is crash-safe anyway: an orphaned rows file is removed when
    /// the spool is opened again.
    pub fn disk_lock(&self) -> Arc<Mutex<()>> {
        self.disk.clone()
    }

    /// The disk this spool is charged for: every entry and spec, plus the fixed
    /// overhead of its own files while anything is buffered.
    fn used(&self) -> u64 {
        if self.index.queue.is_empty() {
            return 0;
        }
        self.index.derived.used + self.fixed()
    }

    fn fixed(&self) -> u64 {
        MIN_COMPACTION + FIXED_BLOCKS * self.block
    }

    fn entry_charge(&self, bytes: u64) -> u64 {
        bytes.div_ceil(self.block) * self.block + ENTRY_RESERVE
    }

    pub fn is_empty(&self) -> bool {
        self.index.queue.is_empty()
    }

    /// Queued entries, oldest first, with their table.
    pub fn entries(&self) -> impl Iterator<Item = (&Entry, &Table)> {
        self.index
            .queue
            .iter()
            .map(|entry| (entry, &self.index.specs[&entry.spec]))
    }

    /// The names of the tables that have queued entries. A name can repeat when the
    /// queue holds entries for several versions of one table.
    pub fn tables(&self) -> impl Iterator<Item = &str> {
        self.index.specs.values().map(|spec| spec.name.as_str())
    }

    pub fn requires_reopen(&self) -> bool {
        self.poisoned
    }

    pub fn read(&self, entry: &Entry) -> Result<Vec<u8>> {
        let file = File::open(rows_path(&self.dir, entry.id))?;
        let mut bytes = Vec::with_capacity(entry.bytes as usize);
        file.take(entry.bytes + 1).read_to_end(&mut bytes)?;
        if bytes.len() as u64 != entry.bytes || digest(&bytes) != entry.checksum {
            return Err("monitor spool row data failed its integrity check".into());
        }
        if entry.active_rows() == entry.rows {
            return Ok(bytes);
        }
        // RawValue preserves the exact bytes of each row for prepared retries.
        let rows: Vec<&serde_json::value::RawValue> = serde_json::from_slice(&bytes)?;
        if rows.len() as u64 != entry.rows {
            return Err("monitor spool row data has an unexpected row count".into());
        }
        let start = entry.consumed as usize;
        let end = start + entry.active_rows() as usize;
        Ok(serde_json::to_vec(&rows[start..end])?)
    }

    /// The largest rows file one entry of `table` may have and still fit the budget.
    pub fn row_bytes_limit(&self, table: &Table) -> Result<usize> {
        let overhead = self.fixed() + ENTRY_RESERVE + spec_charge(table)?;
        let room = self.max_disk.saturating_sub(overhead) / self.block * self.block;
        Ok(room.min(super::MAX_ROWS_BYTES as u64) as usize)
    }

    /// Queue a batch, evicting the oldest entries to make room. Returns false, with the
    /// rows counted as dropped for `too_large`, when the batch alone does not fit the
    /// budget, or when only the entry in flight could make room for it.
    pub fn push(
        &mut self,
        table: &Table,
        bytes: &[u8],
        rows: u64,
        too_large: &str,
    ) -> Result<bool> {
        self.check()?;
        let cost = self.entry_charge(bytes.len() as u64);
        let spec_cost = spec_charge(table)?;
        let fixed = self.fixed();
        if fixed + cost + spec_cost > self.max_disk {
            self.count_dropped(rows, too_large)?;
            return Ok(false);
        }
        // Account for evictions before reusing their disk space. The new batch is
        // admitted only when its journal record is durable.
        let (evicted, fits) = self.index.plan_eviction(
            self.max_disk - fixed - cost,
            Some((table, spec_cost)),
            self.pinned,
        );
        if !fits {
            self.count_dropped(rows, FULL_IN_FLIGHT)?;
            return Ok(false);
        }
        self.drop_entries(evicted, FULL)?;
        let (spec, stored) = match self.index.find_spec(table) {
            Some(id) => (id, None),
            None => (
                self.index.specs.keys().next_back().map_or(0, |id| id + 1),
                Some(table.clone()),
            ),
        };
        let entry = Entry {
            id: Uuid::new_v4(),
            spec,
            rows,
            bytes: bytes.len() as u64,
            checksum: digest(bytes),
            cost,
            prepared: None,
            consumed: 0,
            chunk_rows: None,
        };
        self.write_rows(entry.id, bytes)?;
        self.record(Op::Push {
            entry,
            spec: stored,
        })?;
        Ok(true)
    }

    pub fn prepare(&mut self, id: Uuid, prepared: Prepared) -> Result<()> {
        self.check()?;
        let entry = &self.index.queue[self.index.position(id)?];
        let mut bound = entry.clone();
        bound.prepared = Some(Box::new(prepared.clone()));
        // The entry's charge includes room for its prepared request. Binding never
        // consumes another quota.
        if serde_json::to_vec(&bound)?.len() as u64 + entry.bytes > entry.cost {
            return Err("prepared request exceeds its spool reservation".into());
        }
        self.record(Op::Prepare {
            id,
            prepared: Box::new(prepared),
        })
    }

    pub fn finish(&mut self, id: Uuid, settlement: Settlement) -> Result<()> {
        self.check()?;
        let entry = &self.index.queue[self.index.position(id)?];
        let rows = entry.active_rows();
        let last = rows == entry.remaining();
        let next = if last {
            None
        } else {
            entry
                .prepared
                .as_ref()
                .map(|prepared| Box::new(prepared.next_request()))
        };
        self.record(Op::Settle {
            id,
            rows,
            sent: matches!(settlement, Settlement::Sent),
            next,
        })?;
        if let Settlement::Rejected(reason) = &settlement {
            self.note_drop(rows, reason);
        }
        if last {
            self.remove_rows([id])?;
        }
        Ok(())
    }

    pub fn split(&mut self, id: Uuid) -> Result<()> {
        self.check()?;
        let entry = &self.index.queue[self.index.position(id)?];
        debug_assert!(entry.active_rows() > 1);
        // Keep the original file and disk charge until the last chunk settles.
        // A definitive rejection lets the smaller chunk get a fresh request ID.
        let op = Op::Split {
            id,
            chunk_rows: entry.active_rows().div_ceil(2),
            prepared: entry
                .prepared
                .as_ref()
                .map(|prepared| Box::new(prepared.next_request())),
        };
        self.record(op)
    }

    pub fn count_dropped(&mut self, rows: u64, reason: &str) -> Result<()> {
        self.check()?;
        if rows != 0 {
            self.record(Op::Dropped { rows })?;
            self.note_drop(rows, reason);
        }
        Ok(())
    }

    pub fn set_max_disk(&mut self, max_disk: u64) -> Result<()> {
        self.check()?;
        // Whatever stays buffered also pays the fixed overhead.
        self.evict(max_disk.saturating_sub(self.fixed()), LOWERED)?;
        self.max_disk = max_disk;
        Ok(())
    }

    /// Drop every buffered row, counting them as dropped for `reason`. An entry with a
    /// write in flight goes once that write is over, unless it was delivered.
    pub fn clear(&mut self, reason: &str) -> Result<()> {
        self.check()?;
        if self.pinned.is_some() {
            self.discard_pinned = Some(reason.to_owned());
        }
        self.evict(0, reason)
    }

    /// Drop every buffered row of the table named `table`, whatever its spec, counting
    /// them as dropped for `reason`. The entry in flight goes too: only its writer calls
    /// this, between attempts. Returns the number of rows dropped.
    pub fn drop_table(&mut self, table: &str, reason: &str) -> Result<u64> {
        self.check()?;
        let ids: Vec<Uuid> = self
            .entries()
            .filter(|(_, spec)| spec.name == table)
            .map(|(entry, _)| entry.id)
            .collect();
        let before = self.index.dropped;
        self.drop_entries(ids, reason)?;
        Ok(self.index.dropped.saturating_sub(before))
    }

    fn evict(&mut self, budget: u64, reason: &str) -> Result<()> {
        let (evicted, _) = self.index.plan_eviction(budget, None, self.pinned);
        self.drop_entries(evicted, reason)
    }

    fn drop_entries(&mut self, ids: Vec<Uuid>, reason: &str) -> Result<()> {
        if ids.is_empty() {
            return Ok(());
        }
        let before = self.index.dropped;
        self.record(Op::Evict { ids: ids.clone() })?;
        self.note_drop(self.index.dropped.saturating_sub(before), reason);
        self.remove_rows(ids)
    }

    fn check(&self) -> Result<()> {
        if self.poisoned {
            return Err("monitor spool encountered a disk failure and must be reopened".into());
        }
        Ok(())
    }

    fn write_rows(&mut self, id: Uuid, bytes: &[u8]) -> Result<()> {
        let disk = self.disk.clone();
        let _writing = lock(&disk);
        let result = atomic_write(&self.dir, ROWS_TEMP, &rows_path(&self.dir, id), |file| {
            file.write_all(bytes)
        });
        if result.is_err() {
            self.poison();
        }
        Ok(result?)
    }

    /// Apply a change and make it durable before acknowledging it. If the journal
    /// cannot be written, the spool must be reopened, which rebuilds the state from
    /// what is on disk.
    fn record(&mut self, op: Op) -> Result<()> {
        let disk = self.disk.clone();
        let _writing = lock(&disk);
        self.index.apply(&op)?;
        let seq = self.index.seq + 1;
        // The counters show only durable changes: after a failed append the index in
        // memory is ahead of the disk, and the spool must be reopened.
        if let Err(error) = append(&mut self.journal, seq, &op) {
            self.poison();
            return Err(error);
        }
        self.publish();
        self.index.seq = seq;
        if self.journal.bytes >= self.compact_at {
            self.compact();
        }
        Ok(())
    }

    /// Fold the journal into a new snapshot. The journal is emptied only after the
    /// snapshot is durable, and a snapshot records the last record it includes, so a
    /// crash at any point leaves a consistent snapshot and journal. A failure here
    /// loses nothing: the journal keeps growing and the snapshot is tried again later.
    fn compact(&mut self) {
        let written = atomic_write(&self.dir, INDEX_TEMP, &self.dir.join(INDEX), |file| {
            let mut buffered = BufWriter::new(file);
            serde_json::to_writer(&mut buffered, &self.index).map_err(std::io::Error::other)?;
            buffered.flush()
        });
        if written.is_err() {
            self.compact_at = self.journal.bytes.saturating_mul(2);
            return;
        }
        self.snapshot_bytes = fs::metadata(self.dir.join(INDEX)).map_or(0, |m| m.len());
        if self
            .journal
            .file
            .set_len(0)
            .and_then(|()| self.journal.file.sync_all())
            .is_ok()
        {
            self.journal.bytes = 0;
        } else {
            self.journal.bytes = self.journal.file.metadata().map_or(0, |m| m.len());
        }
        self.compact_at = compaction_threshold(self.snapshot_bytes).max(self.journal.bytes * 2);
    }

    fn remove_rows(&mut self, ids: impl IntoIterator<Item = Uuid>) -> Result<()> {
        let disk = self.disk.clone();
        let _writing = lock(&disk);
        for id in ids {
            if let Err(error) = fs::remove_file(rows_path(&self.dir, id)) {
                self.poison();
                return Err(error.into());
            }
        }
        let result = sync_dir(&self.dir);
        if result.is_err() {
            self.poison();
        }
        Ok(result?)
    }
}

/// Take the disk lock. A panic while it was held leaves nothing to repair in it.
fn lock(disk: &Mutex<()>) -> MutexGuard<'_, ()> {
    disk.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The filesystem's allocation unit for files in `dir`.
fn block_size(dir: &Path) -> u64 {
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        if let Ok(path) = std::ffi::CString::new(dir.as_os_str().as_bytes()) {
            let mut stats = std::mem::MaybeUninit::<libc::statvfs>::uninit();
            // SAFETY: `path` is a valid C string and `stats` is written by statvfs.
            if unsafe { libc::statvfs(path.as_ptr(), stats.as_mut_ptr()) } == 0 {
                let stats = unsafe { stats.assume_init() };
                let block = if stats.f_frsize > 0 {
                    stats.f_frsize
                } else {
                    stats.f_bsize
                };
                if (512..=1 << 20).contains(&block) {
                    #[allow(clippy::unnecessary_cast)] // c_ulong is u32 on 32-bit targets
                    return block as u64;
                }
            }
        }
    }
    #[cfg(not(unix))]
    let _ = dir;
    DEFAULT_BLOCK
}

fn compaction_threshold(snapshot_bytes: u64) -> u64 {
    snapshot_bytes.max(MIN_COMPACTION)
}

fn spec_charge(table: &Table) -> Result<u64> {
    Ok(serde_json::to_vec(table)?.len() as u64 + SPEC_RESERVE)
}

/// Read `index.json`. A spool written by an earlier build is reported, never deleted.
fn read_snapshot(dir: &Path) -> Result<(Index, u64)> {
    let path = dir.join(INDEX);
    let file = match File::open(&path) {
        Ok(file) => file,
        Err(error) if error.kind() == ErrorKind::NotFound => {
            return Ok((
                Index {
                    version: VERSION,
                    ..Index::default()
                },
                0,
            ));
        }
        Err(error) => return Err(error.into()),
    };
    let bytes = file.metadata()?.len();
    let parsed: std::result::Result<Index, _> = serde_json::from_reader(BufReader::new(file));
    let mut index = match parsed {
        Ok(index) if index.version == VERSION => index,
        // An earlier build's empty spool holds nothing but its counters.
        Ok(index) if index.version == 0 && index.queue.is_empty() => index,
        Ok(index) if index.version > VERSION => {
            return Err(format!(
                "the monitor buffer at {} was written by a newer nabedra-monitor (format {}); \
                 run that version, or stop the monitor and delete {} to discard its unsent rows",
                dir.display(),
                index.version,
                dir.display()
            )
            .into());
        }
        Ok(_) => return Err(older_format(dir, None)),
        Err(error) => {
            #[derive(Deserialize)]
            struct Probe {
                version: Option<u64>,
                queue: Option<Vec<ProbeEntry>>,
            }
            #[derive(Deserialize)]
            struct ProbeEntry {
                #[serde(default)]
                rows: u64,
                #[serde(default)]
                consumed: u64,
            }
            let probe: Option<Probe> = File::open(&path)
                .ok()
                .and_then(|file| serde_json::from_reader(BufReader::new(file)).ok());
            return Err(match probe {
                Some(Probe {
                    version: None,
                    queue: Some(queue),
                }) => older_format(
                    dir,
                    Some(
                        queue
                            .iter()
                            .map(|entry| entry.rows.saturating_sub(entry.consumed))
                            .sum(),
                    ),
                ),
                _ => format!(
                    "the monitor buffer index {} is damaged ({error}); stop the monitor and \
                     delete {} to discard its unsent rows",
                    path.display(),
                    dir.display()
                )
                .into(),
            });
        }
    };
    index.rebuild()?;
    Ok((index, bytes))
}

fn older_format(dir: &Path, rows: Option<u64>) -> crate::Error {
    let rows = rows.map_or_else(String::new, |rows| format!(" It holds {rows} unsent rows."));
    format!(
        "the monitor buffer at {dir} was written by an earlier nabedra-monitor build and \
         this version cannot read it.{rows} Nothing was deleted. To discard it, stop the \
         monitor and delete {dir}, or run `nabedra-monitor uninstall --purge` and then \
         `nabedra-monitor init` again.",
        dir = dir.display()
    )
    .into()
}

/// Replay the journal over the snapshot. A torn last record was never acknowledged and
/// is cut off; damage anywhere else is an error.
fn replay(dir: &Path, index: &mut Index) -> Result<Journal> {
    let path = dir.join(JOURNAL);
    let mut options = OpenOptions::new();
    options.read(true).append(true).create(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(&path)?;
    let damaged = || "the monitor buffer journal is damaged";
    let mut reader = BufReader::new(&mut file);
    let mut line = Vec::new();
    let mut good = 0u64;
    let mut torn = false;
    loop {
        line.clear();
        let read = reader.read_until(b'\n', &mut line)?;
        if read == 0 {
            break;
        }
        if torn {
            return Err(damaged().into());
        }
        let record = line
            .strip_suffix(b"\n")
            .and_then(|line| line.split_at_checked(64))
            .and_then(|(check, rest)| {
                let json = rest.strip_prefix(b" ")?;
                (digest(json).as_bytes() == check).then_some(json)
            })
            .and_then(|json| serde_json::from_slice::<Record>(json).ok());
        let Some(record) = record else {
            torn = true;
            continue;
        };
        if record.seq > index.seq {
            if record.seq != index.seq + 1 {
                return Err(damaged().into());
            }
            index
                .apply(&record.op)
                .map_err(|error| format!("{}: {error}", damaged()))?;
            index.seq = record.seq;
        }
        good += read as u64;
    }
    drop(reader);
    let length = file.metadata()?.len();
    if length != good {
        file.set_len(good)?;
        file.sync_all()?;
    }
    Ok(Journal { file, bytes: good })
}

fn append(journal: &mut Journal, seq: u64, op: &Op) -> Result<()> {
    let json = serde_json::to_vec(&RecordRef { seq, op })?;
    let mut line = Vec::with_capacity(json.len() + 66);
    line.extend_from_slice(digest(&json).as_bytes());
    line.push(b' ');
    line.extend_from_slice(&json);
    line.push(b'\n');
    journal.file.write_all(&line)?;
    journal.file.sync_data()?;
    journal.bytes += line.len() as u64;
    Ok(())
}

fn rows_path(dir: &Path, id: Uuid) -> PathBuf {
    dir.join(format!("{id}.rows"))
}

fn atomic_write(
    dir: &Path,
    temporary: &str,
    path: &Path,
    write: impl FnOnce(&mut File) -> std::io::Result<()>,
) -> std::io::Result<()> {
    let temporary = dir.join(temporary);
    let mut file = writer(&temporary, true)?;
    write(&mut file)?;
    file.sync_all()?;
    drop(file);
    fs::rename(temporary, path)?;
    sync_dir(dir)
}

fn writer(path: &Path, truncate: bool) -> std::io::Result<File> {
    let mut options = OpenOptions::new();
    options
        .write(true)
        .read(true)
        .create(true)
        .truncate(truncate);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(path)
}

fn sync_dir(dir: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    File::open(dir)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
}
