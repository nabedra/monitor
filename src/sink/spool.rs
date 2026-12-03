use crate::Result;
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashSet, VecDeque},
    fs::{self, File, OpenOptions},
    io::{ErrorKind, Read, Write},
    path::{Path, PathBuf},
};
use uuid::Uuid;

use super::{Stats, digest};

const INDEX: &str = "index.json";
const INDEX_TEMP: &str = "index.tmp";
const ROWS_TEMP: &str = "rows.tmp";

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct Table {
    pub logical: String,
    pub shard: String,
    pub start_ms: i64,
    pub end_ms: i64,
    pub schema: std::collections::BTreeMap<String, String>,
    pub registry: String,
    pub schema_hash: String,
}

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

    fn next_request(&self) -> Self {
        Self::new(&self.target, self.table_id)
    }
}

#[derive(Clone, Copy)]
pub(super) enum Settlement {
    Sent,
    Rejected,
    RemovedShard,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct Entry {
    pub id: Uuid,
    pub table: Table,
    rows: u64,
    bytes: u64,
    checksum: String,
    cost: u64,
    pub prepared: Option<Prepared>,
    #[serde(default)]
    consumed: u64,
    #[serde(default)]
    chunk_rows: Option<u64>,
}

impl Entry {
    pub fn remaining(&self) -> u64 {
        self.rows - self.consumed
    }

    pub fn active_rows(&self) -> u64 {
        self.remaining().min(self.chunk_rows.unwrap_or(self.rows))
    }
}

#[derive(Clone, Default, Serialize, Deserialize)]
struct Index {
    sent: u64,
    dropped: u64,
    queue: VecDeque<Entry>,
}

pub(super) struct Spool {
    dir: PathBuf,
    _lock: File,
    max_disk: u64,
    index: Index,
    poisoned: bool,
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

        let index: Index = match File::open(dir.join(INDEX)) {
            Ok(index) => serde_json::from_reader(std::io::BufReader::new(index))?,
            Err(error) if error.kind() == ErrorKind::NotFound => Index::default(),
            Err(error) => return Err(error.into()),
        };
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
            dir,
            _lock: lock,
            max_disk,
            index,
            poisoned: false,
        };
        spool.set_max_disk(max_disk)?;
        Ok(spool)
    }

    pub fn stats(&self) -> Stats {
        Stats {
            rows_sent: self.index.sent,
            rows_dropped: self.index.dropped,
            buffered_rows: self.index.queue.iter().map(Entry::remaining).sum(),
            buffered_bytes: self.index.queue.iter().map(|e| e.cost).sum(),
        }
    }

    pub fn entries(&self) -> impl Iterator<Item = &Entry> {
        self.index.queue.iter()
    }

    pub fn first(&self) -> Result<Option<&Entry>> {
        self.check()?;
        Ok(self.index.queue.front())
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

    pub fn row_bytes_limit(&self, table: &Table) -> Result<usize> {
        let overhead = charge(table, 0)?;
        Ok(self
            .max_disk
            .saturating_sub(overhead)
            .min(super::MAX_ROWS_BYTES as u64) as usize)
    }

    pub fn push(&mut self, table: &Table, bytes: &[u8], rows: u64) -> Result<()> {
        self.check()?;
        let mut entry = new_entry(table, bytes, rows);
        entry.cost = charge(table, entry.bytes)?;
        if entry.cost > self.max_disk {
            return self.count_dropped(rows);
        }
        let mut next = self.index.clone();
        let evicted = evict(&mut next, self.max_disk - entry.cost);
        next.queue.push_back(entry.clone());
        // Account for evictions before reusing their disk space. The new batch
        // is admitted only when its index entry is durable.
        if !evicted.is_empty() {
            let mut trimmed = next.clone();
            trimmed.queue.pop_back();
            self.commit(trimmed)?;
            self.remove_rows(evicted)?;
        }
        self.write_rows(entry.id, bytes)?;
        self.commit(next)
    }

    pub fn prepare(&mut self, prepared: Prepared) -> Result<()> {
        self.check()?;
        let mut next = self.index.clone();
        let entry = next.queue.front_mut().ok_or("monitor spool is empty")?;
        entry.prepared = Some(prepared);
        // The unbound charge includes room for the eventual UUID, destination
        // identity and envelope framing. Binding never consumes another quota.
        if serde_json::to_vec(entry)?.len() as u64 + entry.bytes > entry.cost {
            return Err("prepared request exceeds its spool reservation".into());
        }
        self.commit(next)
    }

    pub fn finish(&mut self, settlement: Settlement) -> Result<()> {
        self.check()?;
        let mut next = self.index.clone();
        let entry = next.queue.front_mut().ok_or("monitor spool is empty")?;
        let rows = if matches!(settlement, Settlement::RemovedShard) {
            entry.remaining()
        } else {
            entry.active_rows()
        };
        match settlement {
            Settlement::Sent => next.sent = next.sent.saturating_add(rows),
            Settlement::Rejected | Settlement::RemovedShard => {
                next.dropped = next.dropped.saturating_add(rows);
            }
        }
        if rows < entry.remaining() {
            entry.consumed += rows;
            entry.prepared = entry.prepared.as_ref().map(Prepared::next_request);
            return self.commit(next);
        }
        let id = entry.id;
        next.queue.pop_front();
        self.commit(next)?;
        self.remove_rows([id])
    }

    pub fn split(&mut self) -> Result<()> {
        self.check()?;
        let mut next = self.index.clone();
        let entry = next.queue.front_mut().ok_or("monitor spool is empty")?;
        debug_assert!(entry.active_rows() > 1);
        // Keep the original file and disk charge until the last chunk settles.
        // A definitive rejection lets the smaller chunk get a fresh request ID.
        entry.chunk_rows = Some(entry.active_rows().div_ceil(2));
        entry.prepared = entry.prepared.as_ref().map(Prepared::next_request);
        self.commit(next)
    }

    pub fn count_dropped(&mut self, rows: u64) -> Result<()> {
        self.check()?;
        if rows != 0 {
            let mut next = self.index.clone();
            next.dropped = next.dropped.saturating_add(rows);
            self.commit(next)?;
        }
        Ok(())
    }

    pub fn set_max_disk(&mut self, max_disk: u64) -> Result<()> {
        self.check()?;
        let mut next = self.index.clone();
        let evicted = evict(&mut next, max_disk);
        if !evicted.is_empty() {
            self.commit(next)?;
            self.remove_rows(evicted)?;
        }
        self.max_disk = max_disk;
        Ok(())
    }

    pub fn clear(&mut self) -> Result<()> {
        self.check()?;
        let mut next = self.index.clone();
        let removed = evict(&mut next, 0);
        if !removed.is_empty() {
            self.commit(next)?;
            self.remove_rows(removed)?;
        }
        Ok(())
    }

    fn check(&self) -> Result<()> {
        if self.poisoned {
            return Err("monitor spool encountered a disk failure and must be reopened".into());
        }
        Ok(())
    }

    fn write_rows(&mut self, id: Uuid, bytes: &[u8]) -> Result<()> {
        let result = atomic_write(&self.dir, ROWS_TEMP, &rows_path(&self.dir, id), bytes);
        self.poisoned |= result.is_err();
        Ok(result?)
    }

    fn commit(&mut self, index: Index) -> Result<()> {
        let bytes = serde_json::to_vec(&index)?;
        let result = atomic_write(&self.dir, INDEX_TEMP, &self.dir.join(INDEX), &bytes);
        self.poisoned |= result.is_err();
        result?;
        self.index = index;
        Ok(())
    }

    fn remove_rows(&mut self, ids: impl IntoIterator<Item = Uuid>) -> Result<()> {
        for id in ids {
            if let Err(error) = fs::remove_file(rows_path(&self.dir, id)) {
                self.poisoned = true;
                return Err(error.into());
            }
        }
        let result = sync_dir(&self.dir);
        self.poisoned |= result.is_err();
        Ok(result?)
    }
}

fn evict(index: &mut Index, max_disk: u64) -> Vec<Uuid> {
    let mut used: u64 = index.queue.iter().map(|entry| entry.cost).sum();
    let mut removed = Vec::new();
    while used > max_disk {
        let entry = index.queue.pop_front().expect("nonempty spool");
        used -= entry.cost;
        index.dropped = index.dropped.saturating_add(entry.remaining());
        removed.push(entry.id);
    }
    removed
}

fn new_entry(table: &Table, bytes: &[u8], rows: u64) -> Entry {
    Entry {
        id: Uuid::new_v4(),
        table: table.clone(),
        rows,
        bytes: bytes.len() as u64,
        checksum: digest(bytes),
        cost: 0,
        prepared: None,
        consumed: 0,
        chunk_rows: None,
    }
}

fn charge(table: &Table, rows_bytes: u64) -> Result<u64> {
    // Reserve the fixed metadata, including a future prepared envelope.
    Ok(rows_bytes + serde_json::to_vec(table)?.len() as u64 + 768)
}

fn rows_path(dir: &Path, id: Uuid) -> PathBuf {
    dir.join(format!("{id}.rows"))
}

fn atomic_write(dir: &Path, temporary: &str, path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let temporary = dir.join(temporary);
    let mut file = writer(&temporary, true)?;
    file.write_all(bytes)?;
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
