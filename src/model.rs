//! Table plans: which columns each table needs and how a category's sample becomes a row.

use crate::collect;
use crate::config::{CATEGORIES, Category, Config, FIXED_COLUMNS, label_columns, valid_name};
use crate::sink::TableSpec;
use serde::Serialize;
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

pub type Row = Map<String, Value>;

/// The Nabedra OLAP limit on columns per table.
pub const MAX_COLUMNS: usize = 128;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum ColumnType {
    Utf8,
    Int64,
    Float64,
    Bool,
}

impl ColumnType {
    pub const fn name(self) -> &'static str {
        match self {
            Self::Utf8 => "utf8",
            Self::Int64 => "int64",
            Self::Float64 => "float64",
            Self::Bool => "bool",
        }
    }

    fn coerce(self, value: &Value) -> Option<Value> {
        match self {
            Self::Utf8 => value.as_str().map(Value::from),
            Self::Int64 => value.as_i64().map(Value::from),
            Self::Float64 => value.as_f64().filter(|n| n.is_finite()).map(Value::from),
            Self::Bool => value.as_bool().map(Value::Bool),
        }
    }
}

/// One metric of a category, named without the category prefix.
#[derive(Clone, Debug)]
pub struct FieldSpec {
    pub name: String,
    pub ty: ColumnType,
    pub unit: &'static str,
    /// Identity metrics, such as a disk's device, are kept even when `only` omits them.
    pub identity: bool,
}

#[derive(Clone, Debug)]
pub struct Column {
    /// The name written to the table, after `rename`.
    pub name: String,
    /// The default name, such as `cpu_user_pct`.
    pub default: String,
    pub ty: ColumnType,
    pub unit: &'static str,
    pub source: Source,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Source {
    Id,
    Timestamp,
    Host,
    Category,
    Name,
    Label,
    Metric {
        category: &'static str,
        field: String,
    },
}

impl Source {
    /// id, ts, host and category are present in every row, so they are not nullable.
    pub fn required(&self) -> bool {
        matches!(
            self,
            Self::Id | Self::Timestamp | Self::Host | Self::Category
        )
    }
}

/// One physical table and every column this config needs in it.
#[derive(Clone, Debug)]
pub struct TablePlan {
    pub name: String,
    pub columns: Vec<Column>,
    pub categories: Vec<&'static str>,
}

/// Values shared by every row of one tick.
pub struct Stamp<'a> {
    pub ts: i64,
    pub host: &'a str,
    pub name: Option<&'a str>,
    pub labels: &'a BTreeMap<String, String>,
}

impl TablePlan {
    /// What the sink needs to create or reconcile this table.
    pub fn spec(&self) -> TableSpec {
        TableSpec {
            name: self.name.clone(),
            key: self.column(&Source::Id).name.clone(),
            schema: self
                .columns
                .iter()
                .map(|column| (column.name.clone(), column.ty.name().to_owned()))
                .collect(),
            required: self
                .columns
                .iter()
                .filter(|column| column.source.required())
                .map(|column| column.name.clone())
                .collect(),
        }
    }

    pub fn column(&self, source: &Source) -> &Column {
        self.columns
            .iter()
            .find(|column| &column.source == source)
            .expect("every table has the fixed columns")
    }

    /// Build one row from a category's sample. The row carries the fixed columns, the
    /// labels this host has, and only this category's columns. A metric the sample lacks,
    /// because it could not be read or is not known yet, is left out of the row, so it is
    /// stored as null; so is a value of the wrong type.
    pub fn row(&self, category: &str, stamp: &Stamp, ordinal: u128, values: &Row) -> Row {
        let hash = Sha256::digest(stamp.host.as_bytes());
        let hash = u32::from_be_bytes(hash[..4].try_into().expect("four bytes"));
        let ts = stamp.ts;
        let mut row = Row::new();
        for column in &self.columns {
            let value = match &column.source {
                Source::Id => Some(Value::from(format!("{ts:013}-{hash:08x}-{ordinal}"))),
                Source::Timestamp => Some(Value::from(ts)),
                Source::Host => Some(Value::from(stamp.host)),
                Source::Category => Some(Value::from(category)),
                Source::Name => stamp.name.map(Value::from),
                Source::Label => stamp
                    .labels
                    .get(&column.default)
                    .map(|value| Value::from(value.as_str())),
                Source::Metric {
                    category: owner,
                    field,
                } if *owner == category => {
                    values.get(field).and_then(|value| column.ty.coerce(value))
                }
                Source::Metric { .. } => None,
            };
            if let Some(value) = value {
                row.insert(column.name.clone(), value);
            }
        }
        row
    }
}

/// The fixed columns with their type and unit, in table order. `name` is written only
/// when the config sets it.
pub const FIXED: &[(&str, ColumnType, &str)] = &[
    ("id", ColumnType::Utf8, ""),
    ("ts", ColumnType::Int64, "unix_ms"),
    ("host", ColumnType::Utf8, ""),
    ("category", ColumnType::Utf8, ""),
    ("name", ColumnType::Utf8, ""),
];

/// The default column name of a category metric.
pub fn column_name(category: &str, field: &str) -> String {
    format!("{category}_{field}")
}

/// Every default column name `rename` may refer to with this config: fixed columns,
/// label columns, and each category's metrics whether or not the category is on.
pub fn known_columns(config: &Config, categories: &[Category]) -> BTreeSet<String> {
    let mut known: BTreeSet<String> = FIXED_COLUMNS.iter().map(|name| (*name).into()).collect();
    known.extend(label_columns(config));
    for name in CATEGORIES {
        known.extend(
            collect::catalogue(name)
                .iter()
                .map(|field| column_name(name, &field.name)),
        );
    }
    for name in CATEGORIES {
        known.extend(
            collect::optional(name)
                .iter()
                .map(|(field, _)| column_name(name, &field.name)),
        );
    }
    // A category that is off keeps its settings, so its columns can be renamed too: a
    // disabled exec may lack its command, but its declared columns are known.
    for category in categories {
        if let Ok(fields) = collect::fields(category.name, &category.options) {
            known.extend(
                fields
                    .iter()
                    .map(|field| column_name(category.name, &field.name)),
            );
        }
        if category.name == "exec"
            && let Some(columns) = category.options.get("columns").and_then(Value::as_object)
        {
            known.extend(columns.keys().map(|name| column_name("exec", name)));
        }
    }
    known
}

/// Group the enabled categories by table and resolve every column name.
/// Errors name the config key to change and never contain a config value.
pub fn plan(config: &Config, categories: &[Category]) -> Result<Vec<TablePlan>, String> {
    let fixed_column = |name: &str, ty, unit, source| Column {
        name: name.to_owned(),
        default: name.to_owned(),
        ty,
        unit,
        source,
    };
    let mut fixed = Vec::new();
    for (name, ty, unit) in FIXED {
        let source = match *name {
            "id" => Source::Id,
            "ts" => Source::Timestamp,
            "host" => Source::Host,
            "category" => Source::Category,
            _ if config.name.is_none() => continue,
            _ => Source::Name,
        };
        fixed.push(fixed_column(name, *ty, unit, source));
    }
    for label in label_columns(config) {
        fixed.push(fixed_column(&label, ColumnType::Utf8, "", Source::Label));
    }

    let mut tables: Vec<TablePlan> = Vec::new();
    for category in categories.iter().filter(|category| category.enabled) {
        let name = category.name;
        let fields = collect::fields(name, &category.options)
            .map_err(|error| format!("\"collect.{name}\": {error}"))?;
        if let Some(only) = &category.only {
            for (index, column) in only.iter().enumerate() {
                if !fields
                    .iter()
                    .any(|field| &column_name(name, &field.name) == column)
                {
                    return Err(format!(
                        "\"collect.{name}.only[{index}]\" must name a {name} column. Run \"nabedra-monitor metrics {name}\" to list them"
                    ));
                }
            }
        }
        let index = match tables.iter().position(|table| table.name == category.table) {
            Some(index) => index,
            None => {
                tables.push(TablePlan {
                    name: category.table.clone(),
                    columns: fixed.clone(),
                    categories: Vec::new(),
                });
                tables.len() - 1
            }
        };
        let table = &mut tables[index];
        table.categories.push(name);
        for field in fields {
            let default = column_name(name, &field.name);
            if !field.identity
                && category
                    .only
                    .as_ref()
                    .is_some_and(|only| !only.contains(&default))
            {
                continue;
            }
            table.columns.push(Column {
                name: default.clone(),
                default,
                ty: field.ty,
                unit: field.unit,
                source: Source::Metric {
                    category: name,
                    field: field.name,
                },
            });
        }
    }

    for table in &mut tables {
        let mut seen = BTreeMap::new();
        for column in &mut table.columns {
            if let Some(renamed) = config.rename.get(&column.default) {
                column.name.clone_from(renamed);
            } else if !valid_name(&column.default) {
                return Err(format!(
                    "column \"{}\" is not a valid column name. Shorten it or set \"rename.{}\"",
                    column.default, column.default
                ));
            }
            if let Some(other) = seen.insert(column.name.clone(), column.default.clone()) {
                let describe = |default: &str| {
                    if config.rename.contains_key(default) {
                        format!("\"rename.{default}\"")
                    } else {
                        format!("column \"{default}\"")
                    }
                };
                return Err(format!(
                    "{} and {} would give two columns in one table the same name",
                    describe(&column.default),
                    describe(&other)
                ));
            }
        }
        if table.columns.len() > MAX_COLUMNS {
            let key = if table.name == config.table() {
                "target.table".to_owned()
            } else {
                let owner = categories
                    .iter()
                    .find(|category| category.enabled && category.table == table.name)
                    .map_or("", |category| category.name);
                format!("collect.{owner}.table")
            };
            return Err(format!(
                "\"{key}\": the enabled categories need {} columns in one table, more than the limit of {MAX_COLUMNS}. Give some categories their own \"table\" or narrow them with \"only\"",
                table.columns.len()
            ));
        }
    }
    Ok(tables)
}
