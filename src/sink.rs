mod client;
mod spool;
mod table;

pub use client::Client;
pub use table::{Conflict, Interrupted, TableCheck};

use crate::Result;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    fmt::Write,
    path::Path,
    sync::{Arc, Mutex, MutexGuard},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use uuid::Uuid;

use client::{MAX_BODY, MAX_ROWS};
use spool::{Counters, Prepared, Settlement, Spool};

// The request identity and table UUID always fit this reserved framing space.
const MAX_ROWS_BYTES: usize = MAX_BODY - 256;

/// A table as this monitor needs it. Ensuring a table creates it with these columns or
/// adds the missing ones. Every column outside `required` is nullable.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableSpec {
    pub name: String,
    /// The primary key column. Always a utf8 column in `schema`.
    pub key: String,
    /// Column name to `utf8`, `int64`, `float64` or `bool`.
    pub schema: BTreeMap<String, String>,
    /// Columns present in every row: the id, ts, host and category columns.
    pub required: BTreeSet<String>,
}

impl TableSpec {
    pub fn nullable(&self) -> BTreeSet<String> {
        self.schema
            .keys()
            .filter(|column| !self.required.contains(*column))
            .cloned()
            .collect()
    }
}

/// A failure that retrying cannot fix: the target gave a definite answer that needs an
/// operator. Everything else a write can fail with (no connection, DNS, TLS, timeouts,
/// unverifiable replies, 429, 5xx, a 413 for the server's capacity, schema races) is
/// worth retrying and never counts toward the daemon's stop.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Permanent {
    /// HTTP 401 `unauthorized`, or 403.
    TokenRejected,
    /// A table cannot hold the rows: a [`Conflict`] from creating or reconciling it.
    TableRefused,
}

impl Permanent {
    /// Classify an error returned by [`Sink::flush_step`] or [`Client`]. `None` means
    /// retrying may help.
    pub fn of(error: &crate::Error) -> Option<Self> {
        if error.downcast_ref::<Conflict>().is_some() {
            return Some(Self::TableRefused);
        }
        error
            .downcast_ref::<client::Error>()
            .is_some_and(client::Error::token_rejected)
            .then_some(Self::TokenRejected)
    }
}

/// [`Sink::flush_step`] dropped a batch, counted in `rows_dropped`: the server refused it
/// for good (for its content, its size, a key conflict) or kept refusing it for longer
/// than the give-up period. Other batches are not held back by it.
#[derive(Debug)]
pub struct Dropped {
    pub rows: u64,
    message: String,
}

impl std::fmt::Display for Dropped {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for Dropped {}

/// [`Sink::flush_step`] met the table's columns changing under the write twice in a row:
/// the server refused the rows because the table no longer matched them (a column
/// dropped, the table dropped, the schema changed after admission), even after the
/// table was prepared again. The rows stay buffered and the table waits with its own
/// backoff, as a refused table does, while other tables' rows are delivered. Not a
/// reason to stop the daemon. The text is the server's reply.
#[derive(Debug)]
pub struct SchemaRace(String);

impl std::fmt::Display for SchemaRace {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for SchemaRace {}

/// Rows for one table from one tick.
#[derive(Debug)]
pub struct Batch {
    pub table: TableSpec,
    pub rows: Vec<Map<String, Value>>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub struct Stats {
    pub rows_sent: u64,
    pub rows_dropped: u64,
    pub buffered_rows: u64,
    pub buffered_bytes: u64,
}

/// Why rows were last counted as dropped. The reason names the cause and may repeat the
/// server's own (bounded, printable) message; it never holds row data or credentials.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DropNote {
    pub reason: String,
    pub rows: u64,
    /// Unix milliseconds.
    pub at_ms: i64,
}

/// Rows of an enqueue that are neither buffered nor counted as dropped, because the
/// buffer's disk failed. The buffer must be reopened.
#[derive(Debug)]
pub struct Unstored {
    pub error: crate::Error,
    /// Rows of the batch that are neither in the buffer nor counted in `rows_dropped`.
    pub lost: u64,
}

impl std::fmt::Display for Unstored {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.error.fmt(f)
    }
}

impl std::error::Error for Unstored {}

const REOPEN: &str = "monitor spool encountered a disk failure and must be reopened";

/// Lock the spool. A panic while it was held leaves its state suspect, so a poisoned lock
/// marks the spool as needing a reopen, which every later change then reports.
fn lock(spool: &Mutex<Spool>) -> MutexGuard<'_, Spool> {
    spool.lock().unwrap_or_else(|poisoned| {
        let mut spool = poisoned.into_inner();
        spool.mark_suspect();
        spool
    })
}

fn wall_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .try_into()
        .unwrap_or(i64::MAX)
}

/// A handle on a [`Sink`]'s disk buffer for another thread: it queues batches and reads
/// the counters while the sink's own thread writes. Queuing never waits for the network,
/// only for the buffer's disk, and the counters never wait at all.
#[derive(Clone)]
pub struct Buffer {
    spool: Arc<Mutex<Spool>>,
    counters: Arc<Counters>,
}

impl Buffer {
    /// Queue a batch durably, as [`Sink::enqueue`] does. On success every row is either in
    /// the buffer or counted as dropped. An error that is not [`Unstored::lost`] rows is
    /// about rows counted as dropped.
    pub fn enqueue(&self, batch: Batch) -> std::result::Result<(), Unstored> {
        enqueue(&self.spool, batch)
    }

    /// The counters as of the last change to the buffer. Never waits for the buffer.
    pub fn stats(&self) -> Stats {
        self.counters.stats()
    }

    /// The most recent drop since the last call, with its reason.
    pub fn take_drop(&self) -> Option<DropNote> {
        self.counters.take_drop()
    }

    pub fn requires_reopen(&self) -> bool {
        self.counters.poisoned()
    }

    /// Drop every buffered row, counting them as dropped for `reason`.
    pub fn clear(&self, reason: &str) -> Result<()> {
        lock(&self.spool).clear(reason)
    }

    pub fn set_max_disk(&self, max_disk: u64) -> Result<()> {
        lock(&self.spool).set_max_disk(max_disk)
    }

    /// See [`Sink::disk_lock`].
    pub fn disk_lock(&self) -> Arc<Mutex<()>> {
        lock(&self.spool).disk_lock()
    }
}

/// Queue a batch, split at the request row and byte limits. Rows are encoded before the
/// spool is locked, so the lock is held only for the disk writes.
fn enqueue(spool: &Mutex<Spool>, batch: Batch) -> std::result::Result<(), Unstored> {
    if batch.rows.is_empty() {
        return Ok(());
    }
    let table = batch.table;
    let total = batch.rows.len() as u64;
    let unstored = |error: crate::Error, lost: u64| Unstored { error, lost };
    let mut encoded = Vec::with_capacity(batch.rows.len());
    for row in batch.rows {
        encoded.push(serde_json::to_vec(&row).map_err(|error| unstored(error.into(), total))?);
    }
    let too_large = format!(
        "rows of table \"{}\" do not fit in the buffer (buffer.max_disk) or in one request",
        table.name
    );
    let mut spool = lock(spool);
    let limit = spool
        .row_bytes_limit(&table)
        .map_err(|error| unstored(error, total))?;
    // Rows buffered or counted as dropped so far.
    let mut settled = 0u64;
    let mut oversized = 0;
    let mut refused = 0;
    let mut bytes = vec![b'['];
    let mut count = 0;
    let mut push = |spool: &mut Spool, bytes: &mut Vec<u8>, count: &mut usize| {
        bytes.push(b']');
        let rows = *count as u64;
        let stored = spool.push(&table, bytes, rows, &too_large);
        bytes.truncate(1);
        *count = 0;
        match stored {
            Ok(true) => Ok(rows),
            Ok(false) => {
                refused += rows;
                Ok(rows)
            }
            Err(error) => Err(error),
        }
    };
    for row in encoded {
        if row.len() + 2 > limit {
            oversized += 1;
            continue;
        }
        if count == MAX_ROWS || bytes.len() + row.len() + 2 > limit {
            settled += push(&mut spool, &mut bytes, &mut count)
                .map_err(|error| unstored(error, total - settled))?;
        }
        if count != 0 {
            bytes.push(b',');
        }
        bytes.extend_from_slice(&row);
        count += 1;
    }
    if count != 0 {
        push(&mut spool, &mut bytes, &mut count)
            .map_err(|error| unstored(error, total - settled))?;
    }
    // Every row but the oversized ones is buffered or counted.
    spool
        .count_dropped(oversized, &too_large)
        .map_err(|error| unstored(error, oversized))?;
    drop(spool);
    let dropped = oversized + refused;
    if dropped != 0 {
        return Err(unstored(
            format!(
                "{dropped} rows of table \"{}\" were dropped: they do not fit in the buffer \
                 (buffer.max_disk) or in one request",
                table.name
            )
            .into(),
            0,
        ));
    }
    Ok(())
}

/// While a write is in flight its entry is pinned; dropping this unpins it on every path.
struct Pinned(Arc<Mutex<Spool>>);

impl Drop for Pinned {
    fn drop(&mut self) {
        // A failure here marks the spool for a reopen, which the next change reports.
        let _ = lock(&self.0).unpin();
    }
}

pub struct Sink {
    spool: Arc<Mutex<Spool>>,
    counters: Arc<Counters>,
    /// Table IDs resolved by an ensure, per target identity and table spec.
    tables: HashMap<String, Uuid>,
    /// Tables whose ensure was refused with a [`Conflict`], by table name. Their rows
    /// wait with their own backoff while other tables' rows are delivered.
    deferred: HashMap<String, Deferral>,
    /// Entries whose writes Nabedra keeps refusing with a 413 that may not be about
    /// their size, with when the refusals began. In memory only: a restart starts over,
    /// which keeps rows rather than drops them.
    refused: HashMap<Uuid, Instant>,
    /// The tables the current config writes to, once the owner has said. Rows of a
    /// refused table outside this set are dropped after the give-up period. `None` keeps
    /// every refused table's rows.
    configured: Option<HashSet<String>>,
}

/// What a 413 `limit_exceeded` reply to a write means for its batch.
#[derive(Debug, PartialEq, Eq)]
enum Limit {
    /// The request is too large: send half the rows.
    Split,
    /// One row the server can never take: drop it and count it.
    Reject,
    /// Keep the rows and try again after the backoff, under a new request ID. A
    /// `capacity` refusal says the server is busy and is retried for as long as it lasts.
    Retry { capacity: bool },
}

/// Messages of Nabedra 0.5.1's 413 replies that depend on the server's load, not on the
/// request: its worker scheduler could not grant memory (`resources/src/scheduling.rs`)
/// or storage (`resources/src/memory.rs`).
const CAPACITY: &[&str] = &[
    "worker resource limit exceeded",
    "worker storage capacity unavailable",
];
/// Messages of 413 replies that are about the size of this request alone
/// (`protocol/src/protocol.rs`, `src/api.rs`).
const REQUEST_SIZE: &[&str] = &["request body exceeds 8 MiB", "batch exceeds 10000 rows"];
/// A single row at least this large refused with a 413 other than for capacity is taken
/// as too large for the server. Smaller rows are well inside Nabedra's limits (8 MiB per
/// request), so a 413 for them is about the server's state and is retried.
const LARGE_ROW: usize = 1024 * 1024;
/// A single small row refused with a 413 that is neither about capacity nor clearly
/// about its size, or a batch whose table's columns keep changing under every write, is
/// dropped after this long, so it cannot hold up its table forever.
const GIVE_UP: Duration = Duration::from_secs(30 * 60);

fn limit_reply(message: &str, rows: u64, bytes: usize) -> Limit {
    if CAPACITY.contains(&message) {
        Limit::Retry { capacity: true }
    } else if rows > 1 {
        Limit::Split
    } else if REQUEST_SIZE.contains(&message) || bytes >= LARGE_ROW {
        Limit::Reject
    } else {
        Limit::Retry { capacity: false }
    }
}

/// [`GIVE_UP`], which tests of debug builds may shorten with
/// `NABEDRA_MONITOR_TEST_GIVE_UP_MS`. Release builds never read the variable.
fn give_up() -> Duration {
    #[cfg(debug_assertions)]
    if let Some(millis) = std::env::var("NABEDRA_MONITOR_TEST_GIVE_UP_MS")
        .ok()
        .and_then(|value| value.parse().ok())
    {
        return Duration::from_millis(millis);
    }
    GIVE_UP
}

/// A period as an error message says it.
fn period(duration: Duration) -> String {
    let millis = duration.as_millis();
    if millis >= 60_000 && millis.is_multiple_of(60_000) {
        format!("{} minutes", millis / 60_000)
    } else if millis >= 1_000 && millis.is_multiple_of(1_000) {
        format!("{} seconds", millis / 1_000)
    } else {
        format!("{millis} ms")
    }
}

/// Messages of Nabedra 0.5.1's 400 `validation_error` replies to a write that say the
/// table's columns do not match the row (`protocol/src/protocol.rs`, `validate_row` and
/// `validate_for_table`): a column the row has was dropped, a column the table requires
/// was added, or the table was replaced. Another client changing the table causes them,
/// and preparing the table again fixes them. Any other 400 is about the rows themselves,
/// such as a value of the wrong type, which preparing the table again cannot fix.
const SCHEMA_MISMATCH: &[&str] = &[
    "unknown row column",
    "complete row must contain every required column",
    "complete row must contain every schema column",
    "descriptor does not match table_id",
];

/// The server refused the rows for their own content: dropping them is the only way on.
fn content_refusal(error: &client::Error) -> bool {
    error.rejected(400, "validation_error") && !SCHEMA_MISMATCH.contains(&error.message())
}

struct Deferral {
    /// The target identity that refused the table.
    target: String,
    until: Instant,
    backoff: Duration,
    error: String,
    noted: Instant,
    /// When this target began refusing the table, for as long as it has kept refusing it.
    since: Instant,
    /// A schema race rather than a refused ensure: it ends with a delivered write, not
    /// with a successful ensure.
    race: bool,
}

const FIRST_BACKOFF: Duration = Duration::from_secs(1);
const MAX_BACKOFF: Duration = Duration::from_secs(240);

impl Sink {
    pub fn open(state_dir: &Path, max_disk: u64) -> Result<Self> {
        let spool = Spool::open(state_dir, max_disk)?;
        Ok(Self {
            counters: spool.counters(),
            spool: Arc::new(Mutex::new(spool)),
            tables: HashMap::new(),
            deferred: HashMap::new(),
            refused: HashMap::new(),
            configured: None,
        })
    }

    /// Say which tables the current config writes to. A table the target refuses that is
    /// not among them can never be fixed by fixing the config: once it has been refused
    /// for the give-up period, its buffered rows are dropped and counted. Rows of a
    /// refused table that is among them are kept for as long as it is refused.
    pub fn set_configured_tables(&mut self, tables: impl IntoIterator<Item = String>) {
        self.configured = Some(tables.into_iter().collect());
    }

    /// Whether the config no longer writes to `table`.
    fn unconfigured(&self, table: &str) -> bool {
        self.configured
            .as_ref()
            .is_some_and(|tables| !tables.contains(table))
    }

    /// A handle on this sink's disk buffer for another thread.
    pub fn buffer(&self) -> Buffer {
        Buffer {
            spool: self.spool.clone(),
            counters: self.counters.clone(),
        }
    }

    /// When the next write should be tried for `client`: now if any buffered rows
    /// belong to a table that is not waiting out a refusal, otherwise when the first
    /// refused table may be tried again. `None` when nothing is buffered.
    pub fn ready_at(&self, client: &Client) -> Option<Instant> {
        let spool = lock(&self.spool);
        if spool.is_empty() {
            return None;
        }
        let now = Instant::now();
        let mut ready = now;
        for name in spool.tables() {
            match self.deferred.get(name) {
                Some(deferral) if deferral.target == client.identity && deferral.until > now => {
                    if ready == now || deferral.until < ready {
                        ready = deferral.until;
                    }
                }
                _ => return Some(now),
            }
        }
        Some(ready)
    }

    /// The most recent refusal of a table that still has buffered rows, if any.
    pub fn blocked(&self) -> Option<&str> {
        let live: HashSet<String> = lock(&self.spool).tables().map(str::to_owned).collect();
        self.deferred
            .iter()
            .filter(|(name, _)| live.contains(name.as_str()))
            .max_by_key(|(_, deferral)| deferral.noted)
            .map(|(_, deferral)| deferral.error.as_str())
    }

    pub fn stats(&self) -> Stats {
        self.counters.stats()
    }

    /// A disk failure left spool progress uncertain. Reopen before sending more data.
    pub fn requires_reopen(&self) -> bool {
        self.counters.poisoned()
    }

    /// Held for the whole of every write to the buffer's files. Holding it, the process
    /// may exit at once without leaving a partly written buffer file.
    pub fn disk_lock(&self) -> Arc<Mutex<()>> {
        lock(&self.spool).disk_lock()
    }

    pub fn set_max_disk(&mut self, max_disk: u64) -> Result<()> {
        lock(&self.spool).set_max_disk(max_disk)
    }

    pub fn clear(&mut self) -> Result<()> {
        lock(&self.spool).clear("the buffer was cleared")
    }

    /// Queue a batch durably, split at the request row and byte limits. Making room
    /// evicts the oldest buffered rows. Rows the buffer cannot take at all (a row larger
    /// than the buffer or a request, or a batch larger than the buffer) are counted as
    /// dropped and reported as an error, after every other row has been queued.
    pub fn enqueue(&mut self, batch: Batch) -> Result<()> {
        enqueue(&self.spool, batch).map_err(|unstored| unstored.error)
    }

    pub fn flush(&mut self, client: &mut Client) -> Result<()> {
        for _ in 0..16 {
            if !self.flush_step(client)? {
                break;
            }
        }
        Ok(())
    }

    /// Try one queued write: the oldest batch of the first table that is not waiting
    /// out a refusal, or the oldest batch when every table is. Batches of one table are
    /// always written in order. An uncertain reply leaves its prepared request intact.
    /// Returns false when the queue is empty.
    ///
    /// The spool is locked only for its own reads and writes, never while a request is
    /// in flight, so batches can be queued meanwhile. The entry being written is pinned
    /// until this returns: eviction passes over it, so it is still there to settle.
    pub fn flush_step(&mut self, client: &mut Client) -> Result<bool> {
        let now = Instant::now();
        let (entry, table, rows) = {
            let mut spool = lock(&self.spool);
            if spool.requires_reopen() {
                return Err(REOPEN.into());
            }
            if !self.deferred.is_empty() {
                let live: HashSet<&str> = spool.tables().collect();
                self.deferred.retain(|name, deferral| {
                    live.contains(name.as_str()) && deferral.target == client.identity
                });
            }
            let deferred = &self.deferred;
            let waiting = |table: &TableSpec| {
                deferred
                    .get(&table.name)
                    .is_some_and(|deferral| deferral.until > now)
            };
            let chosen = spool
                .entries()
                .find(|(_, table)| !waiting(table))
                .or_else(|| spool.entries().next())
                .map(|(entry, table)| (entry.clone(), table.clone()));
            let Some((entry, table)) = chosen else {
                return Ok(false);
            };
            if !self.refused.is_empty() {
                let live: HashSet<Uuid> = spool.entries().map(|(entry, _)| entry.id).collect();
                self.refused.retain(|id, _| live.contains(id));
            }
            let rows = spool.read(&entry)?;
            spool.pin(entry.id);
            (entry, table, rows)
        };
        let _pinned = Pinned(self.spool.clone());
        let count = entry.active_rows();
        let bound = entry
            .prepared
            .clone()
            .filter(|prepared| prepared.target == client.identity);
        let mut prepared = match bound {
            Some(prepared) => *prepared,
            None => self.bind(client, entry.id, &table)?,
        };
        let mut ensured_again = false;
        loop {
            let mut body =
                Vec::with_capacity(prepared.prefix.len() + rows.len() + prepared.suffix.len());
            body.extend(prepared.prefix.as_bytes());
            body.extend(&rows);
            body.extend(prepared.suffix.as_bytes());
            match client.send::<Value>(prepared.request_id, &body) {
                Ok((result, _)) if insert_count(&result) == Some(count) => break,
                Ok(_) => return Err("Nabedra did not confirm the entire batch".into()),
                Err(error) if error.duplicate_key() => {
                    if verify_rows(client, prepared.table_id, &table, &rows, count)? {
                        break;
                    }
                    return Err(self.reject(
                        entry.id,
                        count,
                        format!("batch of {count} rows conflicts with stored rows ({error})"),
                    ));
                }
                Err(error) if error.rejected(413, "limit_exceeded") => {
                    match limit_reply(error.message(), count, rows.len()) {
                        Limit::Split => {
                            self.refused.remove(&entry.id);
                            lock(&self.spool).split(entry.id)?;
                            return Ok(true);
                        }
                        Limit::Reject => {
                            return Err(self.reject(
                                entry.id,
                                count,
                                format!("batch of {count} rows rejected by Nabedra ({error})"),
                            ));
                        }
                        Limit::Retry { capacity } => {
                            let now = Instant::now();
                            let since = *self.refused.entry(entry.id).or_insert(now);
                            let give_up = give_up();
                            if !capacity && now.duration_since(since) >= give_up {
                                return Err(self.reject(
                                    entry.id,
                                    count,
                                    format!(
                                        "batch of {count} rows dropped: Nabedra refused it for \
                                         {} ({error})",
                                        period(give_up)
                                    ),
                                ));
                            }
                            // Nabedra stores the refusal as this request ID's decision, so
                            // the next attempt must use a new ID.
                            lock(&self.spool).prepare(entry.id, prepared.next_request())?;
                            let rows = if count == 1 { "row" } else { "rows" };
                            return Err(format!(
                                "Nabedra could not take {count} {rows} now; they stay buffered \
                                 and are retried ({error})"
                            )
                            .into());
                        }
                    }
                }
                // Refused for a value of the wrong type, say, even against the table as
                // it is now: no attempt can succeed.
                Err(error) if ensured_again && content_refusal(&error) => {
                    return Err(self.reject(
                        entry.id,
                        count,
                        format!("batch of {count} rows rejected by Nabedra ({error})"),
                    ));
                }
                // A definite refusal of this request ID: above all 409 `conflict` "operation
                // schema changed after admission" (another client changed the table's
                // columns between the server admitting the request and applying it), a 404
                // for a table dropped underneath, or a 400 for rows that no longer match the
                // table's columns. Nothing was applied, but the server stored the refusal
                // as this ID's decision and replays it for the same ID forever, so the ID
                // is spent. Ensure the table again (creating it, or adding back any column
                // dropped meanwhile) and send the same rows once under a new ID. A 400 is
                // tried once more too, since a column dropped and added back with another
                // type reads as a wrong value until the table is described again.
                Err(error) if !ensured_again && error.refused_for_good() => {
                    ensured_again = true;
                    self.tables.remove(&cache_key(client, &table));
                    prepared = self.bind(client, entry.id, &table)?;
                }
                // Refused again against the table as just ensured: the columns are still
                // changing. Keep the rows, and let this table wait with its own backoff
                // while other tables' rows go, unless the race has lasted past the
                // give-up period.
                Err(error) if error.refused_for_good() => {
                    return Err(self.race(client, &entry, &table, &prepared, count, &error)?);
                }
                Err(error) => return Err(error.into()),
            }
        }
        self.refused.remove(&entry.id);
        lock(&self.spool).finish(entry.id, Settlement::Sent)?;
        if self
            .deferred
            .get(&table.name)
            .is_some_and(|deferral| deferral.race)
        {
            self.deferred.remove(&table.name);
        }
        Ok(true)
    }

    /// Drop the active rows of `entry` for good, counted in `rows_dropped` with `message`
    /// as the reason, and return the error that reports it.
    fn reject(&mut self, entry: Uuid, rows: u64, message: String) -> crate::Error {
        self.refused.remove(&entry);
        if let Err(error) = lock(&self.spool).finish(entry, Settlement::Rejected(message.clone())) {
            return error;
        }
        Dropped { rows, message }.into()
    }

    /// The table's columns kept changing under a write. Returns the error to report: a
    /// [`SchemaRace`] that keeps the rows, or [`Dropped`] once the race has lasted for the
    /// give-up period.
    fn race(
        &mut self,
        client: &Client,
        entry: &spool::Entry,
        table: &TableSpec,
        prepared: &Prepared,
        count: u64,
        error: &client::Error,
    ) -> Result<crate::Error> {
        let now = Instant::now();
        let since = *self.refused.entry(entry.id).or_insert(now);
        let give_up = give_up();
        if now.duration_since(since) >= give_up {
            // Nothing writes to this table any more: its other rows cannot fare better.
            if self.unconfigured(&table.name) {
                return Ok(self.drop_table(&table.name, give_up, &error.to_string()));
            }
            return Ok(self.reject(
                entry.id,
                count,
                format!(
                    "batch of {count} rows dropped: table \"{}\" did not match the rows for {} \
                     although it was prepared again each time ({error})",
                    table.name,
                    period(give_up)
                ),
            ));
        }
        // The refused ID is spent: the next attempt uses a new one.
        lock(&self.spool).prepare(entry.id, prepared.next_request())?;
        let race: crate::Error = SchemaRace(error.to_string()).into();
        self.defer(client, &table.name, &race, true);
        Ok(race)
    }

    /// Resolve the table (from the cache or by ensuring it) and persist a new request.
    /// A refused ensure defers the table so that other tables' rows go first.
    fn bind(&mut self, client: &Client, entry: Uuid, table: &TableSpec) -> Result<Prepared> {
        let key = cache_key(client, table);
        let table_id = match self.tables.get(&key) {
            Some(id) => *id,
            None => match client.ensure_table(table) {
                Ok(id) => {
                    if self
                        .deferred
                        .get(&table.name)
                        .is_some_and(|deferral| !deferral.race)
                    {
                        self.deferred.remove(&table.name);
                    }
                    self.tables.insert(key, id);
                    id
                }
                Err(error) => {
                    if error.downcast_ref::<Conflict>().is_none() {
                        return Err(error);
                    }
                    if !self.unconfigured(&table.name) {
                        self.defer(client, &table.name, &error, false);
                        return Err(error);
                    }
                    // No category writes to this table any more, so no change to the
                    // config can make the target accept these rows.
                    let give_up = give_up();
                    let refusal = error.to_string();
                    let error: crate::Error = Conflict(format!(
                        "{refusal}. No category in the configuration writes to table \"{}\" \
                         any more: its buffered rows are dropped once it has been refused for {}",
                        table.name,
                        period(give_up)
                    ))
                    .into();
                    self.defer(client, &table.name, &error, false);
                    let since = self.deferred[&table.name].since;
                    if since.elapsed() >= give_up {
                        return Err(self.drop_table(&table.name, give_up, &refusal));
                    }
                    return Err(error);
                }
            },
        };
        let prepared = Prepared::new(client.destination_id(), table_id);
        lock(&self.spool).prepare(entry, prepared.clone())?;
        Ok(prepared)
    }

    /// Drop every buffered row of `table`, which the target has refused for `give_up` and
    /// which the config no longer writes to. Returns the error that reports it.
    fn drop_table(&mut self, table: &str, give_up: Duration, refusal: &str) -> crate::Error {
        self.deferred.remove(table);
        let reason = format!(
            "rows for table \"{table}\" were dropped: the table is no longer configured (no \
             category writes to it) and the target refused it for {} ({refusal})",
            period(give_up)
        );
        let dropped = lock(&self.spool).drop_table(table, &reason);
        match dropped {
            Ok(rows) => Dropped {
                rows,
                message: format!("{rows} {reason}"),
            }
            .into(),
            Err(error) => error,
        }
    }

    fn defer(&mut self, client: &Client, table: &str, error: &crate::Error, race: bool) {
        let now = Instant::now();
        let previous = self
            .deferred
            .get(table)
            .filter(|deferral| deferral.target == client.identity && deferral.race == race);
        let since = previous.map_or(now, |deferral| deferral.since);
        let backoff = self
            .deferred
            .get(table)
            .filter(|deferral| deferral.target == client.identity)
            .map_or(FIRST_BACKOFF, |deferral| {
                (deferral.backoff * 2).min(MAX_BACKOFF)
            });
        let jitter = Duration::from_millis(
            Uuid::new_v4().as_u128() as u64 % (backoff.as_millis() as u64 / 4).max(1),
        );
        self.deferred.insert(
            table.to_owned(),
            Deferral {
                target: client.identity.clone(),
                until: now + backoff + jitter,
                backoff,
                error: error.to_string(),
                noted: now,
                since,
                race,
            },
        );
    }
}

fn cache_key(client: &Client, table: &TableSpec) -> String {
    let encoded = serde_json::to_vec(&(client.destination_id(), table)).unwrap_or_default();
    digest(&encoded)
}

fn insert_count(value: &Value) -> Option<u64> {
    value.as_u64().or_else(|| {
        let text = value.as_str()?;
        if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) {
            return None;
        }
        text.parse().ok()
    })
}

/// After a duplicate-key reply, accept the batch only if every row is stored with
/// exactly these values and every other column of the stored row is null.
fn verify_rows(
    client: &Client,
    table_id: Uuid,
    table: &TableSpec,
    bytes: &[u8],
    count: u64,
) -> Result<bool> {
    let rows: Vec<Map<String, Value>> = serde_json::from_slice(bytes)?;
    let expected: BTreeMap<_, _> = rows
        .iter()
        .filter_map(|row| {
            row.get(&table.key)
                .and_then(Value::as_str)
                .map(|key| (key, row))
        })
        .collect();
    if expected.len() as u64 != count {
        return Ok(false);
    }
    let keys: Vec<_> = expected
        .keys()
        .map(|key| json!({"op":"eq","column":table.key,"value":key}))
        .collect();
    let confirmed: Vec<Map<String, Value>> = client.operation(
        "query.collect",
        json!({
            "table_id": table_id,
            "query": {
                "select": null,
                "filter": {"op":"or","args":keys},
                "group_by": null,
                "aggregates": null,
                "order_by": null,
                "limit": expected.len(),
            },
        }),
    )?;
    let mut keys = HashSet::new();
    Ok(confirmed.len() == expected.len()
        && confirmed.iter().all(|row| {
            let Some(key) = row.get(&table.key).and_then(Value::as_str) else {
                return false;
            };
            let Some(wanted) = expected.get(key) else {
                return false;
            };
            keys.insert(key)
                && row
                    .iter()
                    .all(|(column, stored)| stored.is_null() || wanted.contains_key(column))
                && wanted.iter().all(|(column, value)| {
                    let Some(stored) = row.get(column) else {
                        return false;
                    };
                    if table.schema.get(column).is_some_and(|ty| ty == "float64") {
                        value
                            .as_f64()
                            .zip(stored.as_f64())
                            .is_some_and(|(a, b)| a == b)
                    } else {
                        value == stored
                    }
                })
        }))
}

fn digest(bytes: &[u8]) -> String {
    let mut hexadecimal = String::with_capacity(64);
    for byte in Sha256::digest(bytes) {
        write!(&mut hexadecimal, "{byte:02x}").expect("writing to a string cannot fail");
    }
    hexadecimal
}

#[cfg(test)]
mod tests {
    use super::{LARGE_ROW, Limit, limit_reply};

    #[test]
    fn a_413_is_split_dropped_or_retried_by_what_it_says() {
        let busy = "worker resource limit exceeded";
        assert_eq!(
            limit_reply(busy, 50, 10_000),
            Limit::Retry { capacity: true }
        );
        assert_eq!(limit_reply(busy, 1, 100), Limit::Retry { capacity: true });
        assert_eq!(
            limit_reply(busy, 1, LARGE_ROW * 2),
            Limit::Retry { capacity: true }
        );
        assert_eq!(
            limit_reply("mutation memory limit", 50, 10_000),
            Limit::Split
        );
        assert_eq!(
            limit_reply("batch exceeds 10000 rows", 2, 100),
            Limit::Split
        );
        assert_eq!(
            limit_reply("request body exceeds 8 MiB", 1, 100),
            Limit::Reject
        );
        assert_eq!(
            limit_reply("mutation memory limit", 1, LARGE_ROW),
            Limit::Reject
        );
        assert_eq!(
            limit_reply("mutation memory limit", 1, 3_000),
            Limit::Retry { capacity: false }
        );
        assert_eq!(
            limit_reply("something new", 1, 100),
            Limit::Retry { capacity: false }
        );
    }
}
