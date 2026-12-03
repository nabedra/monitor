use crate::Result;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::time::Duration;
use url::{Host, Url};
use uuid::Uuid;

pub const MAX_CONFIG_BYTES: u64 = 256 * 1024;
pub const MANAGED_CONFIG: &str = "/etc/nabedra-monitor/config.json";
pub const MANAGED_TOKEN: &str = "/etc/nabedra-monitor/token";
pub const STATE_DIR: &str = "/var/lib/nabedra-monitor";
pub const COLLECTORS: &[&str] = &[
    "cpu", "memory", "pressure", "system", "disk", "fs", "net", "tcp", "cgroup", "process",
    "check", "exec", "agent",
];

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default = "version")]
    pub version: u8,
    pub target: TargetSpec,
    #[serde(default)]
    pub preset: Preset,
    #[serde(default = "default_host")]
    pub host: String,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
    #[serde(default = "yes")]
    pub cloud_labels: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interval: Option<String>,
    #[serde(default = "default_flush")]
    pub flush: String,
    #[serde(default)]
    pub aggregate: Option<AggregateSetting>,
    #[serde(default)]
    pub tables: Tables,
    #[serde(default)]
    pub collectors: BTreeMap<String, Value>,
    #[serde(default)]
    pub buffer: Buffer,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TargetSpec {
    pub url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub database: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_file: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ca_file: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credential_id: Option<Uuid>,
}

#[derive(Clone, PartialEq, Eq)]
pub struct TargetConfig {
    pub url: String,
    pub database: Option<String>,
    pub token: String,
    pub ca_file: Option<PathBuf>,
}

#[derive(Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, clap::ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum Preset {
    Minimal,
    #[default]
    Standard,
    Full,
}

impl Preset {
    fn seconds(self) -> u64 {
        match self {
            Self::Minimal => 60,
            Self::Standard => 30,
            Self::Full => 10,
        }
    }

    fn enables(self, name: &str) -> bool {
        match name {
            "cpu" | "memory" | "pressure" | "system" | "fs" => true,
            "disk" | "net" | "agent" => self != Self::Minimal,
            "tcp" | "cgroup" | "process" => self == Self::Full,
            _ => false,
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Tables {
    #[serde(default = "default_prefix")]
    pub prefix: String,
    #[serde(default)]
    pub shard: Shard,
    #[serde(default = "default_retention")]
    pub retention: String,
    #[serde(default)]
    pub buckets: Vec<String>,
}

impl Default for Tables {
    fn default() -> Self {
        Self {
            prefix: default_prefix(),
            shard: Shard::Day,
            retention: default_retention(),
            buckets: Vec::new(),
        }
    }
}

#[derive(Clone, Copy, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Shard {
    Hour,
    #[default]
    Day,
    Week,
    Month,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Buffer {
    #[serde(default = "default_buffer")]
    pub max_disk: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub epoch: Option<Uuid>,
}

impl Default for Buffer {
    fn default() -> Self {
        Self {
            max_disk: default_buffer(),
            epoch: None,
        }
    }
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(untagged)]
pub enum AggregateSetting {
    Disabled(bool),
    Stats(Aggregate),
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Aggregate {
    pub stats: Vec<Stat>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Stat {
    Min,
    Max,
    Avg,
    Sum,
}

impl Stat {
    pub const fn name(self) -> &'static str {
        match self {
            Self::Min => "min",
            Self::Max => "max",
            Self::Avg => "avg",
            Self::Sum => "sum",
        }
    }
}

#[derive(Clone)]
pub struct CollectorConfig {
    pub name: String,
    pub enabled: bool,
    pub interval: Duration,
    pub fields: Option<Vec<String>>,
    pub rename: BTreeMap<String, String>,
    pub table: Option<String>,
    pub stats: Vec<Stat>,
    pub options: Map<String, Value>,
}

#[derive(Clone)]
pub struct Settings {
    pub raw: Config,
    pub target: TargetConfig,
    pub collectors: Vec<CollectorConfig>,
    pub flush: Duration,
    pub retention: Duration,
    pub buckets: Vec<(String, i64)>,
    pub max_disk: u64,
}

fn yes() -> bool {
    true
}
fn version() -> u8 {
    1
}
fn default_host() -> String {
    "auto".into()
}
fn default_flush() -> String {
    "60s".into()
}
fn default_prefix() -> String {
    "mon_".into()
}
fn default_retention() -> String {
    "14d".into()
}
fn default_buffer() -> String {
    "64MiB".into()
}

impl Config {
    pub fn new(target: TargetSpec, preset: Preset) -> Self {
        Self {
            version: version(),
            target,
            preset,
            host: default_host(),
            labels: BTreeMap::new(),
            cloud_labels: true,
            interval: None,
            flush: default_flush(),
            aggregate: None,
            tables: Tables::default(),
            collectors: BTreeMap::new(),
            buffer: Buffer::default(),
        }
    }

    pub fn settings(self, source: &Path) -> Result<Settings> {
        if self.version != 1 {
            return Err("unsupported config version".into());
        }
        if self.host.trim().is_empty() || self.host.len() > 255 {
            return Err("host must contain 1 to 255 bytes".into());
        }
        if !self.tables.prefix.is_empty() && !valid_name(&self.tables.prefix) {
            return Err("invalid table prefix".into());
        }
        if self.tables.prefix.len() > 32 {
            return Err("table prefix must be at most 32 bytes".into());
        }
        for (name, value) in &self.labels {
            if !valid_name(name) || ["id", "ts", "host", "__entity"].contains(&name.as_str()) {
                return Err(format!("invalid label name: {name}").into());
            }
            if value.len() > 1_024 {
                return Err(format!("label {name} exceeds 1024 bytes").into());
            }
        }
        for name in self.collectors.keys() {
            if !COLLECTORS.contains(&name.as_str()) {
                return Err(format!("unknown collector: {name}").into());
            }
        }
        let flush = duration(&self.flush, false)?;
        let retention = duration(&self.tables.retention, true)?;
        let max_disk = size(&self.buffer.max_disk)?;
        let default_interval = self
            .interval
            .as_deref()
            .map(|value| duration(value, false))
            .transpose()?
            .unwrap_or(Duration::from_secs(self.preset.seconds()));
        let default_stats = stats(self.aggregate.as_ref())?;
        let mut buckets = Vec::new();
        for bucket in &self.tables.buckets {
            let span = duration(bucket, false)?;
            if buckets.iter().any(|(name, _)| name == bucket) {
                return Err(format!("duplicate bucket: {bucket}").into());
            }
            buckets.push((bucket.clone(), i64::try_from(span.as_millis())?));
        }
        let mut collectors = Vec::new();
        for name in COLLECTORS {
            let (enabled, mut options) = match self.collectors.get(*name) {
                None => (self.preset.enables(name), Map::new()),
                Some(Value::Bool(false)) => (false, Map::new()),
                Some(Value::Object(options)) => (true, options.clone()),
                _ => return Err(format!("collector {name} must be false or an object").into()),
            };
            let default = match *name {
                "system" => Duration::from_secs(300),
                "agent" => flush,
                _ => default_interval,
            };
            let interval = take::<String>(&mut options, "interval")?
                .map(|value| duration(&value, false))
                .transpose()?
                .unwrap_or(default);
            let fields = match options.remove("fields") {
                None => None,
                Some(Value::String(value)) if value == "*" => Some(vec!["*".into()]),
                Some(value @ Value::Array(_)) => Some(serde_json::from_value(value)?),
                _ => return Err(format!("collector {name} fields must be a list or \"*\"").into()),
            };
            let rename = take(&mut options, "rename")?.unwrap_or_default();
            let table = take::<String>(&mut options, "table")?;
            if let Some(table) = &table
                && !valid_name(table)
            {
                return Err(format!("invalid table name: {table}").into());
            }
            let aggregate: Option<AggregateSetting> = take(&mut options, "aggregate")?;
            let stats = if let Some(aggregate) = &aggregate {
                stats(Some(aggregate))?
            } else {
                default_stats.clone()
            };
            if *name == "cpu" && self.preset == Preset::Full {
                options.entry("per_core").or_insert(Value::Bool(true));
            }
            collectors.push(CollectorConfig {
                name: (*name).into(),
                enabled,
                interval,
                fields,
                rename,
                table,
                stats,
                options,
            });
        }
        let target = self.target.resolve(source)?;
        Ok(Settings {
            raw: self,
            target,
            collectors,
            flush,
            retention,
            buckets,
            max_disk,
        })
    }

    pub fn collector_options(&mut self, name: &str) -> Result<&mut Map<String, Value>> {
        if !COLLECTORS.contains(&name) {
            return Err(format!("unknown collector: {name}").into());
        }
        let value = self
            .collectors
            .entry(name.into())
            .or_insert_with(|| Value::Object(Map::new()));
        if !value.is_object() {
            *value = Value::Object(Map::new());
        }
        Ok(value.as_object_mut().expect("collector is an object"))
    }
}

impl TargetSpec {
    pub fn relocate(&mut self, source: &Path) -> Result<()> {
        if self.credential_id.is_none() {
            self.token_file = self
                .token_file
                .as_deref()
                .map(|path| resolve_path(source, path))
                .transpose()?;
        }
        self.ca_file = self
            .ca_file
            .as_deref()
            .map(|path| resolve_path(source, path))
            .transpose()?;
        Ok(())
    }

    pub fn resolve(&self, source: &Path) -> Result<TargetConfig> {
        let parsed = Url::parse(&substitute(&self.url)?).map_err(|_| "invalid target URL")?;
        let loopback = match parsed.host() {
            Some(Host::Domain(domain)) => domain.eq_ignore_ascii_case("localhost"),
            Some(Host::Ipv4(address)) => address.is_loopback(),
            Some(Host::Ipv6(address)) => address.is_loopback(),
            None => false,
        };
        if !(parsed.scheme() == "https" || parsed.scheme() == "http" && loopback) {
            return Err("target must use HTTPS except on loopback".into());
        }
        if parsed.host().is_none()
            || !parsed.username().is_empty()
            || parsed.password().is_some()
            || parsed.query().is_some()
            || parsed.fragment().is_some()
            || parsed.path() != "/"
        {
            return Err(
                "target must be an origin URL without credentials, path, query or fragment".into(),
            );
        }
        let database = self.database.as_deref().map(substitute).transpose()?;
        if database.as_ref().is_some_and(|db| {
            db.is_empty() || db.len() > 128 || !db.bytes().all(|byte| (0x21..=0x7e).contains(&byte))
        }) {
            return Err("database must be a nonempty HTTP header value".into());
        }
        let token = match (&self.token, &self.token_file, self.credential_id) {
            (Some(value), None, None) => substitute(value)?,
            (None, Some(path), Some(id)) if path == Path::new(MANAGED_TOKEN) => managed_token(id)?,
            (None, Some(path), None) => {
                let path = resolve_path(source, path)?;
                read_utf8(&path, 8_192).map_err(|_| "could not read target token file")?
            }
            _ => return Err("set exactly one of target.token or target.token_file".into()),
        };
        let token = token.trim().to_owned();
        if token.is_empty()
            || token.len() > 4_096
            || !token.bytes().all(|byte| (0x21..=0x7e).contains(&byte))
        {
            return Err("target token must be a nonempty Bearer token".into());
        }
        let ca_file = self
            .ca_file
            .as_deref()
            .map(|path| resolve_path(source, path))
            .transpose()?;
        if let Some(path) = &ca_file
            && !fs::metadata(path).is_ok_and(|meta| meta.is_file())
        {
            return Err("target CA file is not readable".into());
        }
        Ok(TargetConfig {
            url: parsed.as_str().trim_end_matches('/').into(),
            database,
            token,
            ca_file,
        })
    }

    pub fn redacted(&self) -> Self {
        let mut target = self.clone();
        if target.token.is_some() {
            target.token = Some("<redacted>".into());
        }
        target
    }
}

pub type CredentialBundle = BTreeMap<Uuid, String>;

fn managed_token(id: Uuid) -> Result<String> {
    let path = PathBuf::from(MANAGED_TOKEN);
    let mut candidates = vec![path];
    if let Some(dir) = std::env::var_os("STATE_DIRECTORY") {
        candidates.push(PathBuf::from(dir).join("credentials.json"));
    }
    if let Some(dir) = std::env::var_os("CREDENTIALS_DIRECTORY") {
        candidates.push(PathBuf::from(dir).join("token"));
    }
    for path in candidates {
        if let Ok(bytes) = read_utf8(&path, 16_384)
            && let Ok(mut bundle) = serde_json::from_str::<CredentialBundle>(&bytes)
            && let Some(token) = bundle.remove(&id)
        {
            return Ok(token);
        }
    }
    Err("could not load the managed target credential".into())
}

pub fn load(path: &Path) -> Result<Config> {
    let bytes = read_utf8(path, MAX_CONFIG_BYTES)?;
    serde_json::from_str(&bytes).map_err(|error| {
        // Serde errors can include the supplied value. Config values can contain a token.
        format!(
            "invalid config JSON at line {}, column {}",
            error.line(),
            error.column()
        )
        .into()
    })
}

pub fn read_utf8(path: &Path, limit: u64) -> Result<String> {
    use std::io::Read;
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(path)?;
    if !file.metadata()?.is_file() {
        return Err("expected a regular file".into());
    }
    let mut output = String::new();
    file.take(limit + 1).read_to_string(&mut output)?;
    if output.len() as u64 > limit {
        return Err("file exceeds size limit".into());
    }
    Ok(output)
}

pub fn atomic_write(path: &Path, bytes: &[u8], mode: u32) -> io::Result<()> {
    atomic_write_owned(path, bytes, mode, None)
}

pub fn atomic_write_owned(
    path: &Path,
    bytes: &[u8],
    mode: u32,
    owner: Option<(u32, u32)>,
) -> io::Result<()> {
    use std::os::fd::AsRawFd;
    let directory = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let temporary = directory.join(format!(".nabedra-{}.tmp", Uuid::new_v4()));
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(mode)
        .open(&temporary)?;
    let result = (|| {
        if let Some((uid, gid)) = owner
            && unsafe { libc::fchown(file.as_raw_fd(), uid, gid) } == -1
        {
            return Err(io::Error::last_os_error());
        }
        file.write_all(bytes)?;
        file.sync_all()?;
        fs::rename(&temporary, path)?;
        File::open(directory)?.sync_all()
    })();
    if result.is_err() {
        let _ = fs::remove_file(temporary);
    }
    result
}

pub fn encode(config: &Config) -> Result<Vec<u8>> {
    let mut bytes = serde_json::to_vec_pretty(config)?;
    bytes.push(b'\n');
    if bytes.len() as u64 > MAX_CONFIG_BYTES {
        bytes = serde_json::to_vec(config)?;
    }
    if bytes.len() as u64 > MAX_CONFIG_BYTES {
        return Err("serialized config exceeds size limit".into());
    }
    Ok(bytes)
}

pub fn write(path: &Path, config: &Config, mode: u32) -> Result<()> {
    atomic_write(path, &encode(config)?, mode)?;
    Ok(())
}

pub fn lock(path: &Path) -> Result<File> {
    let path = path.with_extension("nabedra-lock");
    let lock = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(path)?;
    lock.lock()?;
    Ok(lock)
}

pub fn valid_name(name: &str) -> bool {
    let mut bytes = name.bytes();
    name.len() <= 64
        && bytes
            .next()
            .is_some_and(|byte| byte.is_ascii_alphabetic() || byte == b'_')
        && bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

pub fn duration(value: &str, zero: bool) -> Result<Duration> {
    if zero && value == "0" {
        return Ok(Duration::ZERO);
    }
    let unit_start = value
        .find(|c: char| !c.is_ascii_digit())
        .ok_or("duration needs a unit (s, m, h, d)")?;
    let (number, unit) = value.split_at(unit_start);
    let factor = match unit {
        "s" => 1,
        "m" => 60,
        "h" => 3_600,
        "d" => 86_400,
        _ => return Err("duration needs a unit (s, m, h, d)".into()),
    };
    let seconds = number
        .parse::<u64>()?
        .checked_mul(factor)
        .ok_or("duration overflow")?;
    if !(1..=31_536_000).contains(&seconds) {
        return Err("duration must be between 1 second and 365 days".into());
    }
    Ok(Duration::from_secs(seconds))
}

fn size(value: &str) -> Result<u64> {
    let unit_start = value
        .find(|c: char| !c.is_ascii_digit())
        .ok_or("size needs a unit (B, KiB, MiB, GiB)")?;
    let (number, unit) = value.split_at(unit_start);
    let factor = match unit {
        "B" => 1,
        "KiB" => 1024,
        "MiB" => 1024 * 1024,
        "GiB" => 1024 * 1024 * 1024,
        _ => return Err("size needs a unit (B, KiB, MiB, GiB)".into()),
    };
    let bytes = number
        .parse::<u64>()?
        .checked_mul(factor)
        .ok_or("size overflow")?;
    if bytes == 0 {
        return Err("buffer.max_disk must be positive".into());
    }
    Ok(bytes)
}

fn take<T: serde::de::DeserializeOwned>(
    options: &mut Map<String, Value>,
    key: &str,
) -> Result<Option<T>> {
    options
        .remove(key)
        .map(|value| {
            serde_json::from_value(value)
                .map_err(|_| format!("invalid collector {key} value").into())
        })
        .transpose()
}

fn stats(setting: Option<&AggregateSetting>) -> Result<Vec<Stat>> {
    match setting {
        None | Some(AggregateSetting::Disabled(false)) => Ok(Vec::new()),
        Some(AggregateSetting::Disabled(true)) => Err("aggregate requires a list of stats".into()),
        Some(AggregateSetting::Stats(aggregate)) => {
            let mut stats = aggregate.stats.clone();
            stats.sort_unstable();
            let count = stats.len();
            stats.dedup();
            if count == 0 || count != stats.len() {
                return Err("aggregate.stats must be nonempty and contain unique stats".into());
            }
            Ok(stats)
        }
    }
}

fn resolve_path(source: &Path, value: &Path) -> Result<PathBuf> {
    let text = value.to_str().ok_or("target file path is not UTF-8")?;
    let path = PathBuf::from(substitute(text)?);
    let path = if path.is_absolute() {
        path
    } else {
        source.parent().unwrap_or_else(|| Path::new(".")).join(path)
    };
    Ok(path.canonicalize()?)
}

fn substitute(text: &str) -> Result<String> {
    let mut expanded = String::new();
    let mut remaining = text;
    while let Some((before, after)) = remaining.split_once("${") {
        let (key, tail) = after
            .split_once('}')
            .ok_or("unfinished environment reference")?;
        if !valid_name(key) {
            return Err("invalid environment variable name".into());
        }
        expanded.push_str(before);
        expanded.push_str(
            &std::env::var(key).map_err(|_| format!("missing environment variable {key}"))?,
        );
        remaining = tail;
    }
    expanded.push_str(remaining);
    Ok(expanded)
}
