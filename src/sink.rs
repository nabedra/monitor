mod client;
mod registry;
mod spool;

pub use client::Client;

use crate::Result;
use serde::Serialize;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashSet},
    fmt::Write,
    path::Path,
};
use uuid::Uuid;

use client::{MAX_BODY, MAX_ROWS};
use spool::{Prepared, Settlement, Spool, Table};

// The request identity and table UUID always fit this reserved framing space.
const MAX_ROWS_BYTES: usize = MAX_BODY - 256;

#[derive(Debug)]
pub struct Batch {
    pub logical: String,
    pub shard: String,
    pub start_ms: i64,
    pub end_ms: i64,
    pub schema: BTreeMap<String, String>,
    pub rows: Vec<Map<String, Value>>,
    pub registry: String,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub struct Stats {
    pub rows_sent: u64,
    pub rows_dropped: u64,
    pub buffered_rows: u64,
    pub buffered_bytes: u64,
}

pub struct Sink {
    spool: Spool,
}

impl Sink {
    pub fn open(state_dir: &Path, max_disk: u64) -> Result<Self> {
        Ok(Self {
            spool: Spool::open(state_dir, max_disk)?,
        })
    }

    pub fn stats(&self) -> Stats {
        self.spool.stats()
    }

    /// A disk failure left spool progress uncertain. Reopen before sending more data.
    pub fn requires_reopen(&self) -> bool {
        self.spool.requires_reopen()
    }

    pub fn set_max_disk(&mut self, max_disk: u64) -> Result<()> {
        self.spool.set_max_disk(max_disk)
    }

    pub fn clear(&mut self) -> Result<()> {
        self.spool.clear()
    }

    pub fn enqueue(&mut self, batch: Batch) -> Result<()> {
        if batch.rows.is_empty() {
            return Ok(());
        }
        let schema_hash = digest(&serde_json::to_vec(&batch.schema)?)[..6].to_owned();
        let table = Table {
            logical: batch.logical,
            shard: batch.shard,
            start_ms: batch.start_ms,
            end_ms: batch.end_ms,
            schema: batch.schema,
            registry: batch.registry,
            schema_hash,
        };
        let mut bytes = vec![b'['];
        let mut count = 0;
        let mut dropped = 0;
        let limit = self.spool.row_bytes_limit(&table)?;
        for row in batch.rows {
            let row = serde_json::to_vec(&row)?;
            if row.len() + 2 > limit {
                dropped += 1;
                continue;
            }
            if count == MAX_ROWS || bytes.len() + row.len() + 2 > limit {
                bytes.push(b']');
                self.spool.push(&table, &bytes, count as u64)?;
                bytes.truncate(1);
                count = 0;
            }
            if count != 0 {
                bytes.push(b',');
            }
            bytes.extend_from_slice(&row);
            count += 1;
        }
        if count != 0 {
            bytes.push(b']');
            self.spool.push(&table, &bytes, count as u64)?;
        }
        self.spool.count_dropped(dropped)
    }

    pub fn flush(&mut self, client: &mut Client) -> Result<()> {
        for _ in 0..16 {
            if !self.flush_step(client)? {
                break;
            }
        }
        Ok(())
    }

    /// Try one queued write. An uncertain reply leaves its prepared request intact.
    pub fn flush_step(&mut self, client: &mut Client) -> Result<bool> {
        let Some(entry) = self.spool.first()?.cloned() else {
            return Ok(false);
        };
        let rows = self.spool.read(&entry)?;
        let count = entry.active_rows();
        let remaining = entry.remaining();
        let bound = entry
            .prepared
            .filter(|prepared| prepared.target == client.identity);
        let prepared = match bound {
            Some(prepared) => prepared,
            None => {
                let table = registry::ensure_table(client, &entry.table)?;
                registry::register(client, &entry.table, &table)?;
                let prepared = Prepared::new(client.destination_id(), table.id);
                self.spool.prepare(prepared.clone())?;
                prepared
            }
        };
        let mut body =
            Vec::with_capacity(prepared.prefix.len() + rows.len() + prepared.suffix.len());
        body.extend(prepared.prefix.as_bytes());
        body.extend(&rows);
        body.extend(prepared.suffix.as_bytes());
        match client.send::<Value>(prepared.request_id, &body) {
            Ok((result, _)) if insert_count(&result) == Some(count) => (),
            Ok(_) => return Err("Nabedra did not confirm the entire batch".into()),
            Err(error) if error.duplicate_key() => {
                if !verify_rows(client, prepared.table_id, &entry.table, &rows, count)? {
                    self.spool.finish(Settlement::Rejected)?;
                    return Err(format!(
                        "batch of {count} rows conflicts with stored rows ({error})"
                    )
                    .into());
                }
            }
            Err(error) if error.rejected(413, "limit_exceeded") && count > 1 => {
                self.spool.split()?;
                return Ok(true);
            }
            Err(error) if error.rejected(404, "not_found") => {
                if registry::generation_exists(client, &entry.table, prepared.table_id)? {
                    return Err(error.into());
                }
                self.spool.finish(Settlement::RemovedShard)?;
                return Err(
                    format!("batch of {remaining} rows targets a removed shard ({error})").into(),
                );
            }
            Err(error)
                if error.rejected(400, "validation_error")
                    || error.rejected(413, "limit_exceeded") =>
            {
                self.spool.finish(Settlement::Rejected)?;
                return Err(format!("batch of {count} rows rejected by Nabedra ({error})").into());
            }
            Err(error) => return Err(error.into()),
        }
        self.spool.finish(Settlement::Sent)?;
        Ok(true)
    }

    pub fn retain(&mut self, client: &mut Client, prefix: &str, before_ms: i64) -> Result<()> {
        let name = format!("{prefix}tables");
        let Some(registry) = client.describe(&name)? else {
            return Ok(());
        };
        if !registry::matches(&registry, &name, &registry::schema()) {
            return Err(format!("monitor registry {name} has a different schema").into());
        }
        // Keep local backlog eligible for delivery while it is still queued.
        // The UUID protects a newly created shard if the old name was reused.
        let pending: HashSet<_> = self
            .spool
            .entries()
            .filter(|entry| entry.table.registry == name)
            .map(|entry| {
                (
                    entry.table.logical.as_str(),
                    entry.table.start_ms,
                    entry.table.end_ms,
                )
            })
            .collect();
        for row in registry::expired(client, registry.id, before_ms)? {
            if row.id == registry.id
                || row.id.is_nil()
                || row.end_ts >= before_ms
                || row.start_ts >= row.end_ts
                || !row.logical_table.starts_with(prefix)
                || !row
                    .name
                    .strip_prefix(&row.logical_table)
                    .is_some_and(|tail| tail.starts_with('_'))
                || pending.contains(&(row.logical_table.as_str(), row.start_ts, row.end_ts))
            {
                continue;
            }
            client.drop_table(row.id)?;
            client.delete(registry.id, &row.id.to_string())?;
        }
        Ok(())
    }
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

fn verify_rows(
    client: &Client,
    table_id: Uuid,
    table: &Table,
    bytes: &[u8],
    count: u64,
) -> Result<bool> {
    let rows: Vec<Map<String, Value>> = serde_json::from_slice(bytes)?;
    let expected: BTreeMap<_, _> = rows
        .iter()
        .filter_map(|row| row.get("id").and_then(Value::as_str).map(|key| (key, row)))
        .collect();
    if expected.len() as u64 != count {
        return Ok(false);
    }
    let keys: Vec<_> = expected
        .keys()
        .map(|key| json!({"op":"eq","column":"id","value":key}))
        .collect();
    let confirmed: Vec<Map<String, Value>> = registry::collect(
        client,
        table_id,
        json!({"op":"or","args":keys}),
        expected.len(),
    )?;
    let mut keys = HashSet::new();
    Ok(confirmed.len() == expected.len()
        && confirmed.iter().all(|row| {
            let Some(key) = row.get("id").and_then(Value::as_str) else {
                return false;
            };
            let Some(wanted) = expected.get(key) else {
                return false;
            };
            keys.insert(key)
                && wanted.len() == row.len()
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
