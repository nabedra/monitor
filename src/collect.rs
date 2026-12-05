//! Linux samplers return typed metrics per category before table mapping, labels and timestamps.

mod cgroup;
mod devices;
mod host;
mod probe;
mod process;

use crate::model::{ColumnType, FieldSpec};
use serde_json::{Map, Value};
use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

type Row = Map<String, Value>;
type Sample = Result<Vec<Row>, String>;

const UTF8: ColumnType = ColumnType::Utf8;
const INT: ColumnType = ColumnType::Int64;
const FLOAT: ColumnType = ColumnType::Float64;
const BOOL: ColumnType = ColumnType::Bool;

enum Source {
    Cpu(bool),
    Memory,
    Pressure,
    System,
    Disk(Filter),
    Fs(Filter),
    Net(Filter),
    Tcp,
    Cgroup(bool),
    Process(process::Options),
    Check(probe::CheckOptions),
    Exec(probe::ExecOptions),
}

impl Source {
    fn parse(name: &str, config: &Row) -> Result<Self, String> {
        let (source, keys) = match name {
            "cpu" => (Self::Cpu(enabled(config, "per_core")?), &["per_core"][..]),
            "memory" => (Self::Memory, &[][..]),
            "pressure" => (Self::Pressure, &[][..]),
            "system" => (Self::System, &[][..]),
            "disk" => (
                Self::Disk(Filter::parse(config)?),
                &["include", "exclude"][..],
            ),
            "fs" => (
                Self::Fs(Filter::parse(config)?),
                &["include", "exclude"][..],
            ),
            "net" => (
                Self::Net(Filter::parse(config)?),
                &["include", "exclude"][..],
            ),
            "tcp" => (Self::Tcp, &[][..]),
            "cgroup" => (
                Self::Cgroup(enabled(config, "children")?),
                &["children"][..],
            ),
            "process" => (
                Self::Process(process::Options::parse(config)?),
                &["top", "by", "match"][..],
            ),
            "check" => (
                Self::Check(probe::CheckOptions::parse(config)?),
                &["targets", "timeout"][..],
            ),
            "exec" => (
                Self::Exec(probe::ExecOptions::parse(config)?),
                &["command", "columns", "timeout", "format"][..],
            ),
            _ => return Err(format!("unknown category \"{name}\"")),
        };
        for key in config.keys() {
            if !keys.contains(&key.as_str()) {
                return Err(format!("unknown key \"{key}\" in \"collect.{name}\""));
            }
        }
        Ok(source)
    }
}

const AGENT: &[(&str, ColumnType, &str)] = &[
    ("rows_sent", INT, "rows"),
    ("rows_dropped", INT, "rows"),
    ("buffered_b", INT, "bytes"),
    ("send_ms", INT, "ms"),
    ("errors", INT, "count"),
    ("rss_b", INT, "bytes"),
    ("cpu_pct", FLOAT, "pct"),
];

/// The metric that tells rows of one category apart within a tick.
fn identity(category: &str) -> Option<&'static str> {
    match category {
        "cpu" => Some("core"),
        "disk" => Some("device"),
        "fs" => Some("mount"),
        "net" => Some("interface"),
        "cgroup" => Some("path"),
        "process" => Some("pid"),
        "check" => Some("name"),
        _ => None,
    }
}

/// The metrics a category writes with default options, without the category prefix.
/// `exec` has none until a config declares its columns.
pub fn catalogue(category: &str) -> Vec<FieldSpec> {
    let catalog = match category {
        "cpu" => host::CPU,
        "memory" => host::MEMORY,
        "pressure" => host::PRESSURE,
        "system" => host::SYSTEM,
        "disk" => devices::DISK,
        "fs" => devices::FS,
        "net" => devices::NET,
        "tcp" => devices::TCP,
        "cgroup" => cgroup::FIELDS,
        "process" => process::FIELDS,
        "check" => probe::CHECK,
        "agent" => AGENT,
        _ => &[],
    };
    let identity = identity(category);
    catalog
        .iter()
        .map(|(name, ty, unit)| FieldSpec {
            name: (*name).to_owned(),
            ty: *ty,
            unit,
            identity: identity == Some(*name),
        })
        .collect()
}

/// Metrics that a category writes only with an option, with the option's name.
pub fn optional(category: &str) -> Vec<(FieldSpec, &'static str)> {
    match category {
        "cpu" => vec![(core(), "per_core")],
        _ => Vec::new(),
    }
}

/// Metrics that `per_core` writes only on the whole-host row of a category: empty on the
/// per-core rows.
pub fn host_only(category: &str) -> &'static [&'static str] {
    match category {
        "cpu" => host::HOST_ONLY,
        _ => &[],
    }
}

fn core() -> FieldSpec {
    FieldSpec {
        name: "core".to_owned(),
        ty: UTF8,
        unit: "",
        identity: true,
    }
}

/// The metrics a category writes with these options, without the category prefix.
pub fn fields(category: &str, config: &Row) -> Result<Vec<FieldSpec>, String> {
    if category == "agent" {
        if let Some(key) = config.keys().next() {
            return Err(format!("unknown key \"{key}\" in \"collect.agent\""));
        }
        return Ok(catalogue(category));
    }
    Ok(match Source::parse(category, config)? {
        Source::Exec(options) => options.fields(),
        Source::Cpu(true) => {
            let mut fields = catalogue(category);
            fields.insert(0, core());
            fields
        }
        _ => catalogue(category),
    })
}

pub struct Collector {
    source: Source,
    root: PathBuf,
    rates: Rates,
    probe: probe::Probe,
}

impl Collector {
    pub fn new(name: &str, config: &Row, root: &Path) -> Result<Self, String> {
        let source = Source::parse(name, config)?;
        Ok(Self {
            source,
            root: root.to_path_buf(),
            rates: Rates::default(),
            probe: probe::Probe::default(),
        })
    }

    pub fn sample(&mut self, now: Instant) -> Sample {
        self.rates.begin(now);
        let root = &self.root;
        let rates = &mut self.rates;
        let mut rows = match &self.source {
            Source::Cpu(per_core) => host::cpu(root, rates, *per_core),
            Source::Memory => host::memory(root, rates),
            Source::Pressure => host::pressure(root),
            Source::System => host::system(root),
            Source::Disk(filter) => devices::disk(root, rates, filter),
            Source::Fs(filter) => devices::filesystems(root, filter),
            Source::Net(filter) => devices::net(root, rates, filter),
            Source::Tcp => devices::tcp(root, rates),
            Source::Cgroup(children) => cgroup::sample(root, rates, *children),
            Source::Process(options) => process::sample(root, rates, options),
            Source::Check(options) => self.probe.check(options),
            Source::Exec(options) => probe::exec(options),
        }?;
        rates.finish();
        // A metric that could not be read is left out of the row, so it reads back as null.
        for row in &mut rows {
            row.retain(|_, value| !value.is_null());
        }
        Ok(rows)
    }
}

fn enabled(config: &Row, key: &str) -> Result<bool, String> {
    config
        .get(key)
        .map(|value| {
            value
                .as_bool()
                .ok_or_else(|| format!("{key} must be a boolean"))
        })
        .unwrap_or(Ok(false))
}

fn string_list(config: &Row, key: &str) -> Result<Option<Vec<String>>, String> {
    config
        .get(key)
        .map(|value| {
            let values = value
                .as_array()
                .ok_or_else(|| format!("{key} must be an array of strings"))?;
            values
                .iter()
                .map(|value| {
                    value
                        .as_str()
                        .filter(|value| !value.is_empty() && !value.contains('\0'))
                        .map(str::to_owned)
                        .ok_or_else(|| format!("{key} must contain nonempty strings"))
                })
                .collect()
        })
        .transpose()
}

fn positive_duration(config: &Row, key: &str, default: Duration) -> Result<Duration, String> {
    let Some(value) = config.get(key) else {
        return Ok(default);
    };
    let duration = value
        .as_str()
        .and_then(|value| {
            if let Some(milliseconds) = value.strip_suffix("ms") {
                milliseconds.parse().ok().map(Duration::from_millis)
            } else {
                value
                    .strip_suffix('s')?
                    .parse()
                    .ok()
                    .map(Duration::from_secs)
            }
        })
        .filter(|duration| !duration.is_zero() && *duration <= Duration::from_secs(60));
    duration.ok_or_else(|| format!("{key} must be between 1ms and 60s"))
}

#[derive(Default)]
struct Filter {
    include: Option<Vec<String>>,
    exclude: Vec<String>,
}

impl Filter {
    fn parse(config: &Row) -> Result<Self, String> {
        Ok(Self {
            include: string_list(config, "include")?,
            exclude: string_list(config, "exclude")?.unwrap_or_default(),
        })
    }

    fn matches(&self, name: &str) -> bool {
        self.include
            .as_ref()
            .is_none_or(|patterns| patterns.iter().any(|pattern| glob(pattern, name)))
            && !self.exclude.iter().any(|pattern| glob(pattern, name))
    }
}

fn glob(pattern: &str, name: &str) -> bool {
    // Keep only the most recent star so matching requires constant extra space.
    let pattern = pattern.as_bytes();
    let name = name.as_bytes();
    let mut matched = 0;
    let mut token = 0;
    let mut star = None;
    while matched < name.len() {
        match pattern.get(token) {
            Some(b'*') => {
                token += 1;
                star = Some((token, matched));
            }
            Some(byte) if *byte == b'?' || *byte == name[matched] => {
                token += 1;
                matched += 1;
            }
            _ => {
                let Some((resume, length)) = star else {
                    return false;
                };
                matched = length + 1;
                token = resume;
                star = Some((resume, matched));
            }
        }
    }
    pattern[token..].iter().all(|byte| *byte == b'*')
}

#[derive(Default)]
struct Rates {
    previous_time: Option<Instant>,
    time: Option<Instant>,
    seconds: f64,
    previous: HashMap<String, Vec<Option<u64>>>,
    current: HashMap<String, Vec<Option<u64>>>,
}

impl Rates {
    fn begin(&mut self, now: Instant) {
        self.time = Some(now);
        self.seconds = self
            .previous_time
            .and_then(|previous| now.checked_duration_since(previous))
            .map_or(0.0, |duration| duration.as_secs_f64());
        self.current.clear();
    }

    /// How much each counter grew since the previous sample of `key`. A counter has no
    /// delta (`None`) when it cannot be read now or could not be read then, when `key` was
    /// not sampled last time (the first sample, a device or process that just appeared),
    /// or when it went backwards because the counter was reset.
    fn delta<const N: usize>(&mut self, key: &str, values: [Option<u64>; N]) -> [Option<u64>; N] {
        let mut delta = [None; N];
        if self.seconds > 0.0
            && let Some(previous) = self.previous.get(key)
        {
            for ((delta, value), previous) in delta.iter_mut().zip(values).zip(previous) {
                if let (Some(value), Some(previous)) = (value, previous) {
                    *delta = value.checked_sub(*previous);
                }
            }
        }
        self.current.insert(key.to_owned(), values.into());
        delta
    }

    /// A delta per second, unknown when the delta is.
    fn per_sec(&self, delta: Option<u64>) -> Option<f64> {
        delta.map(|delta| divide(delta as f64, self.seconds))
    }

    fn finish(&mut self) {
        std::mem::swap(&mut self.previous, &mut self.current);
        self.previous_time = self.time;
    }
}

fn text(root: &Path, file: &str) -> String {
    fs::read_to_string(root.join(file)).unwrap_or_default()
}

/// A file's contents, or `None` when it cannot be read.
fn read(root: &Path, file: &str) -> Option<String> {
    fs::read_to_string(root.join(file)).ok()
}

fn required(root: &Path, file: &str) -> Result<String, String> {
    fs::read_to_string(root.join(file)).map_err(|error| format!("cannot read {file}: {error}"))
}

fn network_proc(root: &Path) -> PathBuf {
    let host_net = root.join("proc/1/net");
    if root != Path::new("/") && host_net.is_dir() {
        host_net
    } else {
        root.join("proc/net")
    }
}

fn words(line: &str) -> impl Iterator<Item = &str> {
    line.split_ascii_whitespace()
}

fn number(value: Option<&str>) -> Option<u64> {
    value?.parse().ok()
}

fn keyed<'a>(input: &'a str, key: &str) -> Option<&'a str> {
    input.lines().find_map(|line| {
        let mut fields = words(line);
        (fields.next()?.trim_end_matches(':') == key)
            .then(|| fields.next())
            .flatten()
    })
}

fn integer(value: u64) -> Value {
    (value.min(i64::MAX as u64) as i64).into()
}

fn divide(numerator: f64, denominator: f64) -> f64 {
    if denominator > 0.0 {
        numerator / denominator
    } else {
        0.0
    }
}

fn pct(numerator: f64, denominator: f64) -> f64 {
    (100.0 * divide(numerator, denominator)).clamp(0.0, 100.0)
}

/// A percentage of a known, nonzero whole. Unknown when either part is unknown or the
/// whole is zero, since then there is nothing to take a share of.
fn share(numerator: Option<f64>, denominator: Option<f64>) -> Option<f64> {
    let (numerator, denominator) = (numerator?, denominator?);
    (denominator > 0.0).then(|| pct(numerator, denominator))
}

/// A metric that may be unknown. An unknown one is left out of the row.
fn known<T: Into<Value>>(value: Option<T>) -> Value {
    value.map_or(Value::Null, Into::into)
}

/// An integer metric that may be unknown.
fn count(value: Option<u64>) -> Value {
    value.map_or(Value::Null, integer)
}

fn row(entries: impl IntoIterator<Item = (&'static str, Value)>) -> Row {
    entries
        .into_iter()
        .map(|(key, value)| (key.to_owned(), value))
        .collect()
}

fn entity(row: &mut Row, identity: &str) {
    row.insert("__entity".to_owned(), identity.into());
}
