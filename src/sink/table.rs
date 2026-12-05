//! Create a table or reconcile an existing one with the columns this monitor needs.

use crate::Result;
use serde::Serialize;
use serde_json::Value;
use std::{
    collections::BTreeMap,
    thread,
    time::{Duration, Instant},
};
use uuid::Uuid;

use super::TableSpec;
use super::client::{Client, Descriptor, Error};
use crate::model::MAX_COLUMNS;

/// The target's table cannot hold this monitor's rows without a change by an operator,
/// or the target refused to create the table or a column. Retrying will not help.
#[derive(Debug)]
pub struct Conflict(pub String);

impl std::fmt::Display for Conflict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Conflict {}

/// A table ensure gave up because the monitor is stopping. Not a failure: the rows stay
/// buffered for the next start.
#[derive(Debug)]
pub struct Interrupted;

impl std::fmt::Display for Interrupted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("stopping before the table was ready")
    }
}

impl std::error::Error for Interrupted {}

/// How often a pause looks for a stop request.
const POLL: Duration = Duration::from_millis(20);

/// What an ensure would do, without changing anything.
#[derive(Clone, Debug, Serialize)]
pub struct TableCheck {
    pub table: String,
    pub exists: bool,
    /// Columns an ensure would add to an existing table.
    pub add: Vec<String>,
    /// Free column slots once the table has every needed column.
    pub free: usize,
    /// Why an ensure would fail, if it would.
    pub conflict: Option<String>,
}

/// Rounds of describe-and-reconcile before giving up. Every round tries every missing
/// column, so a round is repeated only for the columns another host's concurrent change
/// made fail, and a fleet that starts together against one fresh table converges in a
/// few rounds.
const ATTEMPTS: u32 = 24;
/// After a round that raced another host, the next one waits a random time within
/// `round * PAUSE_STEP`, capped at `MAX_PAUSE`, so the hosts spread out instead of
/// colliding again. All pauses of one ensure add up to at most 6.2 s.
const PAUSE_STEP: Duration = Duration::from_millis(25);
const MAX_PAUSE: Duration = Duration::from_millis(400);

impl Client {
    /// Make sure the table exists with every column in `spec` and return its ID.
    ///
    /// A missing table is created with the needed columns, `spec.key` as the key, and every
    /// column outside `spec.required` nullable. An existing table is reconciled: missing
    /// columns are added one by one. A definite mismatch returns a [`Conflict`]. Races with
    /// other hosts creating the table or changing its columns are resolved by describing
    /// the table again after a short random pause.
    ///
    /// Once a stop is requested ([`Client::interrupt_on`]) no further request or pause is
    /// started and [`Interrupted`] is returned. Nothing is lost: the rows stay buffered.
    pub fn ensure_table(&self, spec: &TableSpec) -> Result<Uuid> {
        let mut raced = false;
        for round in 0..ATTEMPTS {
            self.check_interrupted()?;
            if std::mem::take(&mut raced) {
                let limit = (PAUSE_STEP * round).min(MAX_PAUSE).as_millis() as u64;
                self.pause(Duration::from_millis(
                    Uuid::new_v4().as_u128() as u64 % limit.max(1),
                ))?;
            }
            let Some(descriptor) = self.describe(&spec.name)? else {
                match self.create(spec) {
                    Ok(descriptor) => {
                        check_identity(&descriptor, spec)?;
                        if missing(&descriptor, spec)?.is_empty() {
                            return Ok(descriptor.id);
                        }
                        continue;
                    }
                    // Another host created the table first.
                    Err(error) if error.rejected(409, "conflict") => {
                        raced = true;
                        continue;
                    }
                    Err(error) if definitive(&error) => {
                        return Err(Conflict(format!(
                            "table \"{}\": the target refused to create it ({error})",
                            spec.name
                        ))
                        .into());
                    }
                    Err(error) => return Err(error.into()),
                }
            };
            check_identity(&descriptor, spec)?;
            let missing = missing(&descriptor, spec)?;
            if missing.is_empty() {
                return Ok(descriptor.id);
            }
            for (column, ty) in missing {
                self.check_interrupted()?;
                match self.add_column(descriptor.id, column, ty) {
                    Ok(()) => (),
                    // Another host added this column, or changed the schema while this
                    // request waited (409 "operation schema changed after admission").
                    // Nothing was applied; carry on with the other columns and check
                    // this one when the table is described again.
                    Err(error)
                        if error.message_is(400, "validation_error", "column already exists")
                            || error.rejected(409, "conflict") =>
                    {
                        raced = true;
                    }
                    // The table was dropped: describe it again.
                    Err(error) if error.rejected(404, "not_found") => {
                        raced = true;
                        break;
                    }
                    Err(error) if definitive(&error) => {
                        return Err(Conflict(format!(
                            "table \"{}\": the target refused to add column \"{column}\" ({error})",
                            spec.name
                        ))
                        .into());
                    }
                    Err(error) => return Err(error.into()),
                }
            }
        }
        Err(format!(
            "table \"{}\" kept changing while the monitor reconciled it",
            spec.name
        )
        .into())
    }

    /// Describe the table and report what [`Client::ensure_table`] would do.
    pub fn inspect_table(&self, spec: &TableSpec) -> Result<TableCheck> {
        let Some(descriptor) = self.describe(&spec.name)? else {
            return Ok(TableCheck {
                table: spec.name.clone(),
                exists: false,
                add: Vec::new(),
                free: MAX_COLUMNS.saturating_sub(spec.schema.len()),
                conflict: None,
            });
        };
        let (add, conflict) =
            match check_identity(&descriptor, spec).and_then(|()| missing(&descriptor, spec)) {
                Ok(missing) => (
                    missing
                        .into_iter()
                        .map(|(column, _)| column.to_owned())
                        .collect::<Vec<_>>(),
                    None,
                ),
                Err(error) => (Vec::new(), Some(error.to_string())),
            };
        Ok(TableCheck {
            table: spec.name.clone(),
            exists: true,
            free: MAX_COLUMNS.saturating_sub(descriptor.schema.len() + add.len()),
            add,
            conflict,
        })
    }
}

impl Client {
    fn check_interrupted(&self) -> Result<()> {
        if self.interrupted() {
            return Err(Interrupted.into());
        }
        Ok(())
    }

    /// Sleep for `pause`, or less if a stop is requested meanwhile.
    fn pause(&self, pause: Duration) -> Result<()> {
        let until = Instant::now() + pause;
        loop {
            self.check_interrupted()?;
            let left = until.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Ok(());
            }
            thread::sleep(left.min(POLL));
        }
    }
}

fn definitive(error: &Error) -> bool {
    error.rejected(400, "validation_error")
        || (error.rejected(413, "limit_exceeded") && !super::CAPACITY.contains(&error.message()))
}

fn check_identity(descriptor: &Descriptor, spec: &TableSpec) -> Result<()> {
    if descriptor.name != spec.name || descriptor.id.is_nil() {
        return Err(format!("target returned a different table for \"{}\"", spec.name).into());
    }
    Ok(())
}

/// Reconcile an existing table. Returns the needed columns it lacks, or a [`Conflict`].
fn missing<'a>(descriptor: &Descriptor, spec: &'a TableSpec) -> Result<Vec<(&'a str, &'a str)>> {
    let name = &spec.name;
    let conflict = |message: String| Err(Conflict(format!("table \"{name}\": {message}")).into());
    let key_type = descriptor
        .schema
        .get(&descriptor.key)
        .map_or("missing", String::as_str);
    if descriptor.key != spec.key || key_type != "utf8" {
        return conflict(format!(
            "its primary key is the {key_type} column \"{}\", but the monitor needs the utf8 column \"{}\"",
            descriptor.key, spec.key
        ));
    }
    for (column, ty) in &spec.schema {
        if let Some(existing) = descriptor.schema.get(column)
            && existing != ty
        {
            return conflict(format!(
                "column \"{column}\" is {existing}, but the monitor writes {ty}"
            ));
        }
    }
    if let Some(column) = descriptor.schema.keys().find(|column| {
        !descriptor.nullable_columns.contains(*column) && !spec.required.contains(*column)
    }) {
        return conflict(format!(
            "column \"{column}\" is not nullable, so rows that do not carry it would be rejected"
        ));
    }
    let missing: Vec<_> = spec
        .schema
        .iter()
        .filter(|(column, _)| !descriptor.schema.contains_key(*column))
        .map(|(column, ty)| (column.as_str(), ty.as_str()))
        .collect();
    let free = MAX_COLUMNS.saturating_sub(descriptor.schema.len());
    if missing.len() > free {
        return conflict(no_room(missing.len(), free));
    }
    Ok(missing)
}

/// "the monitor needs 2 more columns but only 1 of 128 is free", in good grammar for
/// any count, including no free column at all.
fn no_room(needed: usize, free: usize) -> String {
    let columns = if needed == 1 { "column" } else { "columns" };
    let free = match free {
        0 => format!("none of the {MAX_COLUMNS} columns are free"),
        1 => format!("only 1 of {MAX_COLUMNS} is free"),
        free => format!("only {free} of {MAX_COLUMNS} are free"),
    };
    format!("the monitor needs {needed} more {columns} but {free}")
}

#[derive(Serialize)]
struct Create<'a> {
    name: &'a str,
    schema: &'a BTreeMap<String, String>,
    key: &'a str,
    format: &'static str,
    nullable_columns: Vec<String>,
}

#[derive(Serialize)]
struct AddColumn<'a> {
    table_id: Uuid,
    column: &'a str,
    #[serde(rename = "type")]
    ty: &'a str,
}

impl Client {
    fn create(&self, spec: &TableSpec) -> std::result::Result<Descriptor, Error> {
        self.operation(
            "table.create",
            Create {
                name: &spec.name,
                schema: &spec.schema,
                key: &spec.key,
                format: "parquet",
                nullable_columns: spec.nullable().into_iter().collect(),
            },
        )
    }

    fn add_column(&self, table_id: Uuid, column: &str, ty: &str) -> std::result::Result<(), Error> {
        self.operation::<Value>(
            "table.add_column",
            AddColumn {
                table_id,
                column,
                ty,
            },
        )
        .map(drop)
    }
}
