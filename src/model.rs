use crate::config::{CollectorConfig, Settings, Shard, Stat, valid_name};
use crate::{Result, collect};
use chrono::{DateTime, Datelike, Days, Utc, Weekday};
use serde::Serialize;
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

pub type Row = Map<String, Value>;

const CLOUD_LABELS: &[&str] = &["instance_id", "cloud_region", "cloud_zone", "instance_type"];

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

    pub fn fill(self) -> Value {
        match self {
            Self::Utf8 => Value::String(String::new()),
            Self::Int64 => Value::from(0),
            Self::Float64 => Value::from(0.0),
            Self::Bool => Value::Bool(false),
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

    fn numeric(self) -> bool {
        matches!(self, Self::Int64 | Self::Float64)
    }
}

#[derive(Clone, Debug)]
pub struct FieldSpec {
    pub name: String,
    pub ty: ColumnType,
    pub unit: &'static str,
    pub default_on: bool,
}

#[derive(Clone, Debug)]
pub struct Column {
    pub name: String,
    pub ty: ColumnType,
    pub unit: &'static str,
    pub source: Source,
    pub stat: Option<Stat>,
}

#[derive(Clone, Debug)]
pub enum Source {
    Id,
    Timestamp,
    Host,
    Label,
    Bucket(i64),
    Field { collector: String, field: String },
}

#[derive(Clone, Debug)]
pub struct TablePlan {
    pub logical: String,
    pub columns: Vec<Column>,
    pub collectors: Vec<String>,
    pub interval: Duration,
    pub grouped_host: bool,
    pub aggregate: bool,
}

#[derive(Debug)]
pub struct Window {
    pub name: String,
    pub start_ms: i64,
    pub end_ms: i64,
}

pub fn fields(name: &str, options: &Map<String, Value>) -> Result<Vec<FieldSpec>> {
    if name != "agent" {
        return Ok(collect::fields(name, options)?);
    }
    if !options.is_empty() {
        return Err("agent has no collector-specific options".into());
    }
    use ColumnType::{Float64, Int64};
    Ok([
        ("rows_sent", Int64, "rows"),
        ("rows_dropped", Int64, "rows"),
        ("buffered_b", Int64, "bytes"),
        ("send_ms", Int64, "ms"),
        ("errors", Int64, "count"),
        ("rss_b", Int64, "bytes"),
        ("cpu_pct", Float64, "pct"),
    ]
    .into_iter()
    .map(|(name, ty, unit)| FieldSpec {
        name: name.into(),
        ty,
        unit,
        default_on: true,
    })
    .collect())
}

pub fn build(settings: &Settings, labels: &BTreeMap<String, String>) -> Result<Vec<TablePlan>> {
    let mut groups: BTreeMap<String, Vec<&CollectorConfig>> = BTreeMap::new();
    for collector in settings
        .collectors
        .iter()
        .filter(|collector| collector.enabled)
    {
        let table = collector.table.as_deref().unwrap_or_else(|| {
            if default_host_table(collector) {
                "host"
            } else {
                &collector.name
            }
        });
        let logical = format!("{}{}", settings.raw.tables.prefix, table);
        if !valid_name(&logical) || logical.len() > 40 || table == "tables" {
            return Err(format!("invalid or reserved logical table: {logical}").into());
        }
        groups.entry(logical).or_default().push(collector);
    }
    groups
        .into_iter()
        .map(|(logical, collectors)| {
            let first = collectors[0];
            let grouped_host = collectors.len() > 1;
            let aggregate = collectors
                .iter()
                .any(|collector| !collector.stats.is_empty());
            if grouped_host && collectors.iter().any(|collector| !host_row(collector)) {
                return Err(format!(
                    "collector writing multiple rows cannot share table {logical}"
                )
                .into());
            }
            let default_group = logical.strip_prefix(&settings.raw.tables.prefix) == Some("host")
                && collectors
                    .iter()
                    .all(|collector| default_host_table(collector));
            if grouped_host
                && !default_group
                && collectors
                    .iter()
                    .any(|collector| collector.interval != first.interval)
            {
                return Err(
                    format!("collectors sharing {logical} must use the same interval").into(),
                );
            }
            if grouped_host
                && collectors
                    .iter()
                    .any(|collector| collector.stats.is_empty() == aggregate)
            {
                return Err(
                    format!("collectors sharing {logical} must agree on aggregation").into(),
                );
            }
            let mut columns = vec![
                Column {
                    name: "id".into(),
                    ty: ColumnType::Utf8,
                    unit: "",
                    source: Source::Id,
                    stat: None,
                },
                Column {
                    name: "ts".into(),
                    ty: ColumnType::Int64,
                    unit: "ms",
                    source: Source::Timestamp,
                    stat: None,
                },
                Column {
                    name: "host".into(),
                    ty: ColumnType::Utf8,
                    unit: "",
                    source: Source::Host,
                    stat: None,
                },
            ];
            columns.extend(labels.keys().map(|name| Column {
                name: name.clone(),
                ty: ColumnType::Utf8,
                unit: "",
                source: Source::Label,
                stat: None,
            }));
            columns.extend(settings.buckets.iter().map(|(name, ms)| Column {
                name: format!("ts_{name}"),
                ty: ColumnType::Int64,
                unit: "ms",
                source: Source::Bucket(*ms),
                stat: None,
            }));
            for collector in &collectors {
                columns.extend(collector_columns(
                    collector,
                    logical.strip_prefix(&settings.raw.tables.prefix) == Some("host"),
                )?);
            }
            let mut seen = BTreeSet::new();
            if settings.raw.cloud_labels {
                seen.extend(
                    CLOUD_LABELS
                        .iter()
                        .copied()
                        .filter(|name| !labels.contains_key(*name)),
                );
            }
            for column in &columns {
                if !valid_name(&column.name)
                    || column.name == "__entity"
                    || !seen.insert(&column.name)
                {
                    return Err(format!(
                        "invalid or duplicate column {} in {logical}",
                        column.name
                    )
                    .into());
                }
            }
            if seen.len() > 128 {
                return Err(format!("table {logical} has more than 128 columns").into());
            }
            let interval = collectors
                .iter()
                .map(|collector| collector.interval)
                .min()
                .expect("group is nonempty");
            Ok(TablePlan {
                logical,
                columns,
                collectors: collectors
                    .iter()
                    .map(|collector| collector.name.clone())
                    .collect(),
                interval,
                grouped_host,
                aggregate,
            })
        })
        .collect()
}

fn default_host_table(collector: &CollectorConfig) -> bool {
    matches!(
        collector.name.as_str(),
        "cpu" | "memory" | "pressure" | "system"
    ) && host_row(collector)
}

pub fn host_row(collector: &CollectorConfig) -> bool {
    match collector.name.as_str() {
        "cpu" => collector.options.get("per_core").and_then(Value::as_bool) != Some(true),
        "memory" | "pressure" | "system" | "tcp" | "agent" => true,
        "cgroup" => collector.options.get("children").and_then(Value::as_bool) != Some(true),
        _ => false,
    }
}

pub fn collector_columns(collector: &CollectorConfig, host_table: bool) -> Result<Vec<Column>> {
    let catalog = fields(&collector.name, &collector.options)?;
    let names = catalog
        .iter()
        .map(|field| field.name.as_str())
        .collect::<BTreeSet<_>>();
    if names.len() != catalog.len() || names.contains("__entity") {
        return Err(format!(
            "collector {} has duplicate or reserved fields",
            collector.name
        )
        .into());
    }
    let everything = collector
        .fields
        .as_ref()
        .is_some_and(|fields| fields == &["*"]);
    if let Some(fields) = &collector.fields
        && !everything
    {
        let mut requested = BTreeSet::new();
        for name in fields {
            if !names.contains(name.as_str()) || !requested.insert(name) {
                return Err(format!("unknown or duplicate field {}.{name}", collector.name).into());
            }
        }
    }
    for (field, column) in &collector.rename {
        if !names.contains(field.as_str()) || !valid_name(column) {
            return Err(format!("invalid rename for {}.{field}", collector.name).into());
        }
    }
    let mut result = Vec::new();
    for field in catalog {
        let enabled = everything
            || collector
                .fields
                .as_ref()
                .map_or(field.default_on, |fields| fields.contains(&field.name));
        if !enabled {
            continue;
        }
        let name = collector
            .rename
            .get(&field.name)
            .cloned()
            .unwrap_or_else(|| {
                if host_table && collector.name == "cpu" {
                    format!("cpu_{}", field.name)
                } else if host_table && collector.name == "memory" {
                    format!("mem_{}", field.name)
                } else {
                    field.name.clone()
                }
            });
        let source = Source::Field {
            collector: collector.name.clone(),
            field: field.name,
        };
        if field.ty.numeric() && !collector.stats.is_empty() && field.unit != "id" {
            for stat in &collector.stats {
                result.push(Column {
                    name: format!("{name}_{}", stat.name()),
                    ty: if *stat == Stat::Avg {
                        ColumnType::Float64
                    } else {
                        field.ty
                    },
                    unit: field.unit,
                    source: source.clone(),
                    stat: Some(*stat),
                });
            }
        } else {
            result.push(Column {
                name,
                ty: field.ty,
                unit: field.unit,
                source,
                stat: None,
            });
        }
    }
    Ok(result)
}

impl TablePlan {
    pub fn schema(&self) -> BTreeMap<String, String> {
        self.columns
            .iter()
            .map(|column| (column.name.clone(), column.ty.name().into()))
            .collect()
    }

    pub fn collect_values(&self, values: &BTreeMap<String, Row>) -> Row {
        self.columns
            .iter()
            .filter_map(|column| {
                let Source::Field { collector, field } = &column.source else {
                    return None;
                };
                let value = column.ty.coerce(values.get(collector)?.get(field)?)?;
                Some((column.name.clone(), value))
            })
            .collect()
    }

    pub fn finish_row(
        &self,
        host: &str,
        labels: &BTreeMap<String, String>,
        ts: i64,
        ordinal: u128,
        mut values: Row,
    ) -> Row {
        let hash = Sha256::digest(host.as_bytes());
        let hash = u32::from_be_bytes(hash[..4].try_into().expect("four bytes"));
        self.columns
            .iter()
            .map(|column| {
                let value = match column.source {
                    Source::Id => Value::from(format!("{ts:013}-{hash:08x}-{ordinal}")),
                    Source::Timestamp => Value::from(ts),
                    Source::Host => Value::from(host),
                    Source::Label => {
                        Value::from(labels.get(&column.name).map_or("", String::as_str))
                    }
                    Source::Bucket(ms) => Value::from(ts.div_euclid(ms) * ms),
                    Source::Field { .. } => values
                        .remove(&column.name)
                        .unwrap_or_else(|| column.ty.fill()),
                };
                (column.name.clone(), value)
            })
            .collect()
    }

    pub fn window(&self, shard: Shard, timestamp_ms: i64) -> Result<Window> {
        let timestamp = DateTime::<Utc>::from_timestamp_millis(timestamp_ms)
            .ok_or("timestamp is outside the sharding range")?;
        let date = timestamp.date_naive();
        let (start, end, format) = match shard {
            Shard::Hour => {
                let start = timestamp_ms.div_euclid(3_600_000) * 3_600_000;
                return Ok(Window {
                    name: format!("{}_{}", self.logical, timestamp.format("%Y%m%d%H")),
                    start_ms: start,
                    end_ms: start + 3_600_000,
                });
            }
            Shard::Day => (date, date.succ_opt(), "%Y%m%d"),
            Shard::Week => {
                let start = date.week(Weekday::Mon).first_day();
                (start, start.checked_add_days(Days::new(7)), "w%G%V")
            }
            Shard::Month => {
                let start = date.with_day(1).ok_or("invalid shard month")?;
                (
                    start,
                    start.checked_add_months(chrono::Months::new(1)),
                    "m%Y%m",
                )
            }
        };
        let start_ms = start
            .and_hms_opt(0, 0, 0)
            .ok_or("invalid shard start")?
            .and_utc()
            .timestamp_millis();
        let end_ms = end
            .and_then(|date| date.and_hms_opt(0, 0, 0))
            .ok_or("invalid shard end")?
            .and_utc()
            .timestamp_millis();
        Ok(Window {
            name: format!("{}_{}", self.logical, start.format(format)),
            start_ms,
            end_ms,
        })
    }
}

#[derive(Default)]
pub struct Aggregates {
    cells: BTreeMap<String, Cell>,
}

enum Cell {
    Latest(Value),
    Int {
        min: i64,
        max: i64,
        sum: i128,
    },
    Float {
        min: f64,
        max: f64,
        sum: f64,
        count: u64,
    },
}

impl Aggregates {
    pub fn update(&mut self, plan: &TablePlan, sample: &Row) {
        for column in &plan.columns {
            let Some(value) = sample.get(&column.name) else {
                continue;
            };
            let entry = self.cells.entry(column.name.clone());
            match (column.stat, column.ty) {
                (Some(_), ColumnType::Int64) => {
                    let Some(n) = value.as_i64() else { continue };
                    if let Cell::Int { min, max, sum } = entry.or_insert(Cell::Int {
                        min: n,
                        max: n,
                        sum: 0,
                    }) {
                        *min = (*min).min(n);
                        *max = (*max).max(n);
                        *sum = sum.saturating_add(i128::from(n));
                    }
                }
                (Some(_), ColumnType::Float64) => {
                    let Some(n) = value.as_f64() else { continue };
                    if let Cell::Float {
                        min,
                        max,
                        sum,
                        count,
                    } = entry.or_insert(Cell::Float {
                        min: n,
                        max: n,
                        sum: 0.0,
                        count: 0,
                    }) {
                        *min = min.min(n);
                        *max = max.max(n);
                        *sum += n;
                        *count += 1;
                    }
                }
                _ => {
                    entry
                        .and_modify(|cell| *cell = Cell::Latest(value.clone()))
                        .or_insert_with(|| Cell::Latest(value.clone()));
                }
            }
        }
    }

    pub fn finish(self, plan: &TablePlan) -> Row {
        let mut cells = self.cells;
        plan.columns
            .iter()
            .filter_map(|column| {
                let cell = cells.remove(&column.name)?;
                let value = match (cell, column.stat) {
                    (Cell::Latest(value), _) => value,
                    (Cell::Int { min, .. }, Some(Stat::Min)) => Value::from(min),
                    (Cell::Int { max, .. }, Some(Stat::Max)) => Value::from(max),
                    (Cell::Int { sum, .. }, Some(Stat::Sum)) => {
                        Value::from(sum.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64)
                    }
                    (Cell::Float { min, .. }, Some(Stat::Min)) => Value::from(min),
                    (Cell::Float { max, .. }, Some(Stat::Max)) => Value::from(max),
                    (Cell::Float { sum, .. }, Some(Stat::Sum)) => Value::from(sum),
                    (Cell::Float { sum, count, .. }, Some(Stat::Avg)) => {
                        Value::from(sum / count as f64)
                    }
                    _ => column.ty.fill(),
                };
                (!value.is_null()).then(|| (column.name.clone(), value))
            })
            .collect()
    }
}
