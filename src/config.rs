use crate::model::{self, TablePlan};
use crate::{Result, collect};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::time::Duration;
use url::{Host, Url};
use uuid::Uuid;

pub const MAX_CONFIG_BYTES: u64 = 256 * 1024;
pub const MANAGED_CONFIG: &str = "/etc/nabedra-monitor/monitor.json";
pub const MANAGED_TOKEN: &str = "/etc/nabedra-monitor/token";
pub const STATE_DIR: &str = "/var/lib/nabedra-monitor";
pub const DEFAULT_TABLE: &str = "monitor";
pub const DEFAULT_EVERY: &str = "1m";
/// The smallest `buffer.max_disk`. The buffer's own files take a fixed 36 KiB with 4 KiB
/// filesystem blocks; 1 MiB leaves room for about 200 small batches, or about 25 ticks
/// of the full preset.
pub const MIN_BUFFER: u64 = 1024 * 1024;
pub const CATEGORIES: &[&str] = &[
    "cpu", "memory", "pressure", "system", "disk", "fs", "net", "tcp", "cgroup", "process",
    "check", "exec", "agent",
];
/// Columns every row carries. `name` is present only when the config sets it.
pub const FIXED_COLUMNS: &[&str] = &["id", "ts", "host", "category", "name"];
pub const CLOUD_LABELS: &[&str] = &["instance_id", "cloud_region", "cloud_zone", "instance_type"];
const NAME_RULE: &str = "a column name matching [A-Za-z_][A-Za-z0-9_]{0,63}";

/// The config file as written. Absent keys stay absent when a command rewrites the file.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<u8>,
    pub target: TargetSpec,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preset: Option<Preset>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub every: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub collect: BTreeMap<String, Value>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub rename: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub labels: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cloud_labels: Option<bool>,
    #[serde(default, skip_serializing_if = "Buffer::is_empty")]
    pub buffer: Buffer,
}

#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TargetSpec {
    pub url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_file: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub table: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub database: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ca_file: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credential_id: Option<Uuid>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TargetConfig {
    pub url: String,
    pub database: Option<String>,
    pub token: String,
    pub ca_file: Option<PathBuf>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize, clap::ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum Preset {
    Minimal,
    #[default]
    Standard,
    Full,
}

impl Preset {
    /// Whether the preset turns a category on. `check` and `exec` are never in a preset.
    pub fn enables(self, category: &str) -> bool {
        match category {
            "cpu" | "memory" | "pressure" | "system" | "fs" => true,
            "disk" | "net" | "agent" => self != Self::Minimal,
            "tcp" | "cgroup" | "process" => self == Self::Full,
            _ => false,
        }
    }
}

#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Buffer {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_disk: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub epoch: Option<Uuid>,
}

impl Buffer {
    fn is_empty(&self) -> bool {
        self.max_disk.is_none() && self.epoch.is_none()
    }
}

/// One category after defaults: whether it runs, how often, and where its rows go.
#[derive(Clone, Debug)]
pub struct Category {
    pub name: &'static str,
    pub enabled: bool,
    pub every: Duration,
    pub table: String,
    /// Default column names to keep. Identity columns are always kept.
    pub only: Option<Vec<String>>,
    /// Category-specific options (`per_core`, `include`, `top`, ...).
    pub options: Map<String, Value>,
}

/// A validated config with defaults applied. Target credentials are resolved separately
/// with [`Config::target_config`], so inspection commands work without a token.
#[derive(Clone)]
pub struct Settings {
    pub raw: Config,
    pub every: Duration,
    pub categories: Vec<Category>,
    pub tables: Vec<TablePlan>,
    pub max_disk: u64,
}

impl Settings {
    pub fn category(&self, name: &str) -> Option<&Category> {
        self.categories
            .iter()
            .find(|category| category.name == name)
    }
}

impl Config {
    pub fn new(target: TargetSpec) -> Self {
        Self {
            version: None,
            target,
            name: None,
            preset: None,
            every: None,
            collect: BTreeMap::new(),
            rename: BTreeMap::new(),
            host: None,
            labels: BTreeMap::new(),
            cloud_labels: None,
            buffer: Buffer::default(),
        }
    }

    pub fn host(&self) -> &str {
        self.host.as_deref().unwrap_or("auto")
    }

    pub fn cloud_labels(&self) -> bool {
        self.cloud_labels.unwrap_or(true)
    }

    pub fn table(&self) -> &str {
        self.target.table.as_deref().unwrap_or(DEFAULT_TABLE)
    }

    /// Validate everything except the target credentials and apply defaults.
    /// Errors start with the config file name and never contain a config value.
    pub fn settings(self, source: &Path) -> Result<Settings> {
        let file = file_label(source);
        let fail = |message: String| format!("{file}: {message}");
        check_shape(&serde_json::to_value(&self)?).map_err(fail)?;
        self.layout().map_err(|message| fail(message).into())
    }

    fn layout(self) -> std::result::Result<Settings, String> {
        if let Some(host) = &self.host
            && (host.trim().is_empty() || host.len() > 255)
        {
            return Err("\"host\" must contain 1 to 255 bytes".into());
        }
        if let Some(name) = &self.name
            && (name.trim().is_empty() || name.len() > 255 || name.chars().any(char::is_control))
        {
            return Err("\"name\" must contain 1 to 255 bytes without control characters".into());
        }
        if !valid_name(self.table()) {
            return Err(format!("\"target.table\" must be {}", table_rule()));
        }
        for (name, value) in &self.labels {
            if !valid_name(name) {
                return Err(format!("\"labels.{name}\" must be {NAME_RULE}"));
            }
            if FIXED_COLUMNS.contains(&name.as_str()) {
                return Err(format!("\"labels.{name}\" uses a reserved column name"));
            }
            if value.len() > 1_024 {
                return Err(format!("\"labels.{name}\" must be at most 1024 bytes"));
            }
        }
        for (column, renamed) in &self.rename {
            if !valid_name(renamed) {
                return Err(format!("\"rename.{column}\" must be {NAME_RULE}"));
            }
        }
        let every = duration(self.every.as_deref().unwrap_or(DEFAULT_EVERY))
            .map_err(|_| duration_error("every"))?;
        let max_disk = self
            .buffer
            .max_disk
            .as_deref()
            .map_or(Ok(64 * 1024 * 1024), size)
            .map_err(|_| "\"buffer.max_disk\" must be a positive size such as \"64MiB\"")?;
        if max_disk < MIN_BUFFER {
            return Err(
                "\"buffer.max_disk\" must be at least \"1MiB\": the buffer's own files take \
                 about 36 KiB of it, and the rest must hold a useful number of batches"
                    .into(),
            );
        }
        let preset = self.preset.unwrap_or_default();
        let mut categories = Vec::new();
        for name in CATEGORIES {
            let (enabled, mut options) = match self.collect.get(*name) {
                None => (preset.enables(name), Map::new()),
                Some(Value::Bool(enabled)) => (*enabled, Map::new()),
                // An object turns the category on unless it says "enabled": false, which
                // keeps its settings for a later "enable".
                Some(Value::Object(options)) => {
                    let mut options = options.clone();
                    let enabled = options
                        .remove("enabled")
                        .is_none_or(|enabled| enabled != Value::Bool(false));
                    (enabled, options)
                }
                Some(_) => {
                    return Err(format!(
                        "\"collect.{name}\" must be true, false or an object"
                    ));
                }
            };
            let every = match options.remove("every") {
                Some(Value::String(value)) => duration(&value)
                    .map_err(|_| duration_error(&format!("collect.{name}.every")))?,
                _ => every,
            };
            let table = match options.remove("table") {
                Some(Value::String(table)) if valid_name(&table) => table,
                Some(_) => {
                    return Err(format!("\"collect.{name}.table\" must be {}", table_rule()));
                }
                None => self.table().to_owned(),
            };
            let only = match options.remove("only") {
                Some(value) => Some(
                    serde_json::from_value::<Vec<String>>(value)
                        .ok()
                        .filter(|only| !only.is_empty())
                        .ok_or_else(|| {
                            format!("\"collect.{name}.only\" must be a nonempty array of columns")
                        })?,
                ),
                None => None,
            };
            if *name == "cpu" && preset == Preset::Full {
                options.entry("per_core").or_insert(Value::Bool(true));
            }
            // A category that is off is checked for shape only (above), so a disabled
            // check or exec may be incomplete.
            if enabled {
                collect::fields(name, &options).map_err(|error| {
                    if error.starts_with("unknown key") {
                        error
                    } else {
                        format!("\"collect.{name}\": {error}")
                    }
                })?;
            }
            categories.push(Category {
                name,
                enabled,
                every,
                table,
                only,
                options,
            });
        }
        let known = model::known_columns(&self, &categories);
        if let Some(column) = self.rename.keys().find(|column| !known.contains(*column)) {
            return Err(format!(
                "\"rename.{column}\" does not name a column. Run \"nabedra-monitor metrics\" to list them"
            ));
        }
        let tables = model::plan(&self, &categories)?;
        Ok(Settings {
            raw: self,
            every,
            categories,
            tables,
            max_disk,
        })
    }

    /// Resolve the target URL, token and CA file. Errors never contain the token.
    /// When only the token is unavailable, the error is a [`TokenUnavailable`].
    pub fn target_config(&self, source: &Path) -> Result<TargetConfig> {
        self.target
            .resolve(source)
            .map_err(|error| labelled(source, error))
    }

    /// Check the target URL, database and CA file without reading the token. The
    /// returned target has an empty token: use it only for checks that send nothing.
    pub fn target_endpoint(&self, source: &Path) -> Result<TargetConfig> {
        self.target
            .endpoint(source)
            .map_err(|error| labelled(source, error))
    }
}

/// Prefix an error with the config file name, keeping a [`TokenUnavailable`] recognisable.
fn labelled(source: &Path, error: crate::Error) -> crate::Error {
    let file = file_label(source);
    match error.downcast::<TokenUnavailable>() {
        Ok(unavailable) => Box::new(TokenUnavailable(format!("{file}: {}", unavailable.0))),
        Err(error) => format!("{file}: {error}").into(),
    }
}

/// The token could not be read: an environment variable is unset, or the token file
/// or the managed credential cannot be read. The rest of the target was valid.
/// The message names the key and never contains a token.
#[derive(Debug)]
pub struct TokenUnavailable(pub String);

impl std::fmt::Display for TokenUnavailable {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for TokenUnavailable {}

fn unavailable(message: String) -> crate::Error {
    Box::new(TokenUnavailable(message))
}

fn table_rule() -> String {
    "a table name matching [A-Za-z_][A-Za-z0-9_]{0,63}".into()
}

fn duration_error(key: &str) -> String {
    format!("\"{key}\" must be a duration from 1s to 365d such as \"30s\"")
}

impl TargetSpec {
    pub fn relocate(&mut self, source: &Path) -> Result<()> {
        if self.credential_id.is_none() {
            self.token_file = self
                .token_file
                .as_deref()
                .map(|path| resolve_path(source, path, "target.token_file"))
                .transpose()?;
        }
        self.ca_file = self
            .ca_file
            .as_deref()
            .map(|path| resolve_path(source, path, "target.ca_file"))
            .transpose()?;
        Ok(())
    }

    pub fn resolve(&self, source: &Path) -> Result<TargetConfig> {
        let mut target = self.endpoint(source)?;
        target.token = self.token(source)?;
        Ok(target)
    }

    /// The target without its token. See [`Config::target_endpoint`].
    fn endpoint(&self, source: &Path) -> Result<TargetConfig> {
        let url = expand(&self.url).map_err(|error| format!("\"target.url\": {error}"))?;
        let parsed = Url::parse(&url).map_err(|_| "\"target.url\" is invalid")?;
        let loopback = match parsed.host() {
            Some(Host::Domain(domain)) => domain.eq_ignore_ascii_case("localhost"),
            Some(Host::Ipv4(address)) => address.is_loopback(),
            Some(Host::Ipv6(address)) => address.is_loopback(),
            None => false,
        };
        if !(parsed.scheme() == "https" || parsed.scheme() == "http" && loopback) {
            return Err("\"target.url\" must use HTTPS except on loopback".into());
        }
        if parsed.host().is_none()
            || !parsed.username().is_empty()
            || parsed.password().is_some()
            || parsed.query().is_some()
            || parsed.fragment().is_some()
            || parsed.path() != "/"
        {
            return Err(
                "\"target.url\" must be an origin URL without credentials, path, query or fragment"
                    .into(),
            );
        }
        let database = self
            .database
            .as_deref()
            .map(expand)
            .transpose()
            .map_err(|error| format!("\"target.database\": {error}"))?;
        if database.as_ref().is_some_and(|db| {
            db.is_empty() || db.len() > 128 || !db.bytes().all(|byte| (0x21..=0x7e).contains(&byte))
        }) {
            return Err("\"target.database\" must be a nonempty HTTP header value".into());
        }
        match (&self.token, &self.token_file, self.credential_id) {
            (Some(_), None, None) | (None, Some(_), None) => (),
            (None, Some(path), Some(_)) if path == Path::new(MANAGED_TOKEN) => (),
            _ => {
                return Err("set exactly one of \"target.token\" or \"target.token_file\"".into());
            }
        }
        let ca_file = self
            .ca_file
            .as_deref()
            .map(|path| resolve_path(source, path, "target.ca_file"))
            .transpose()?;
        if let Some(path) = &ca_file
            && !fs::metadata(path).is_ok_and(|meta| meta.is_file())
        {
            return Err("\"target.ca_file\" is not readable".into());
        }
        Ok(TargetConfig {
            url: parsed.as_str().trim_end_matches('/').into(),
            database,
            token: String::new(),
            ca_file,
        })
    }

    /// Read the token. A token that cannot be read is a [`TokenUnavailable`]; a token
    /// that is read but malformed is an ordinary error. Errors never contain the token.
    fn token(&self, source: &Path) -> Result<String> {
        let token = match (&self.token, &self.token_file, self.credential_id) {
            (Some(value), None, None) => expand(value).map_err(|error| match error {
                Expand::Missing(_) => unavailable(format!("\"target.token\": {error}")),
                Expand::Malformed(_) => format!("\"target.token\": {error}").into(),
            })?,
            (None, Some(path), Some(id)) if path == Path::new(MANAGED_TOKEN) => {
                managed_token(id).map_err(|error| unavailable(error.to_string()))?
            }
            (None, Some(path), None) => {
                let path = resolve_path(source, path, "target.token_file")
                    .map_err(|error| unavailable(error.to_string()))?;
                read_utf8(&path, 8_192).map_err(|_| {
                    unavailable("\"target.token_file\" could not be read".to_owned())
                })?
            }
            _ => {
                return Err("set exactly one of \"target.token\" or \"target.token_file\"".into());
            }
        };
        let token = token.trim().to_owned();
        if token.is_empty()
            || token.len() > 4_096
            || !token.bytes().all(|byte| (0x21..=0x7e).contains(&byte))
        {
            return Err("\"target.token\" must be a nonempty Bearer token".into());
        }
        Ok(token)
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

/// The name used at the start of config errors.
pub fn file_label(path: &Path) -> String {
    path.file_name().map_or_else(
        || "config".into(),
        |name| name.to_string_lossy().into_owned(),
    )
}

/// Read and check a config file. See [`parse`].
pub fn load(path: &Path) -> Result<Config> {
    let text = read_utf8(path, MAX_CONFIG_BYTES)?;
    parse(&file_label(path), &text)
}

/// Parse config JSON and check its shape: known keys and JSON types.
/// `file` names the source in errors. Errors never contain a config value.
pub fn parse(file: &str, text: &str) -> Result<Config> {
    // Serde errors can include the supplied value. Config values can contain a token.
    let value: Value = serde_json::from_str(text).map_err(|error| {
        format!(
            "{file}: invalid JSON at line {}, column {}",
            error.line(),
            error.column()
        )
    })?;
    check_shape(&value).map_err(|message| format!("{file}: {message}"))?;
    serde_json::from_value(value).map_err(|_| format!("{file}: invalid config").into())
}

#[derive(Clone, Copy)]
enum Kind {
    Text,
    Duration,
    Flag,
    Whole,
    Texts,
    TextOrTexts,
    List,
    Object,
    Size,
    Uuid,
}

impl Kind {
    fn accepts(self, value: &Value) -> bool {
        let texts = |value: &Value| {
            value
                .as_array()
                .is_some_and(|items| items.iter().all(Value::is_string))
        };
        match self {
            Self::Text | Self::Duration | Self::Size => value.is_string(),
            Self::Flag => value.is_boolean(),
            Self::Whole => value.is_u64(),
            Self::Texts => texts(value),
            Self::TextOrTexts => value.is_string() || texts(value),
            Self::List => value.is_array(),
            Self::Object => value.is_object(),
            Self::Uuid => value
                .as_str()
                .is_some_and(|text| Uuid::parse_str(text).is_ok()),
        }
    }

    fn expected(self) -> &'static str {
        match self {
            Self::Text => "a string",
            Self::Duration => "a duration such as \"30s\"",
            Self::Flag => "true or false",
            Self::Whole => "a whole number",
            Self::Texts => "an array of strings",
            Self::TextOrTexts => "a string or an array of strings",
            Self::List => "an array",
            Self::Object => "an object",
            Self::Size => "a size such as \"64MiB\"",
            Self::Uuid => "a UUID",
        }
    }
}

const TOP: &[(&str, Kind)] = &[
    ("version", Kind::Whole),
    ("target", Kind::Object),
    ("name", Kind::Text),
    ("preset", Kind::Text),
    ("every", Kind::Duration),
    ("collect", Kind::Object),
    ("rename", Kind::Object),
    ("host", Kind::Text),
    ("labels", Kind::Object),
    ("cloud_labels", Kind::Flag),
    ("buffer", Kind::Object),
];
const TARGET: &[(&str, Kind)] = &[
    ("url", Kind::Text),
    ("token", Kind::Text),
    ("token_file", Kind::Text),
    ("table", Kind::Text),
    ("database", Kind::Text),
    ("ca_file", Kind::Text),
    ("credential_id", Kind::Uuid),
];
const BUFFER: &[(&str, Kind)] = &[("max_disk", Kind::Size), ("epoch", Kind::Uuid)];
const CATEGORY: &[(&str, Kind)] = &[
    ("enabled", Kind::Flag),
    ("every", Kind::Duration),
    ("table", Kind::Text),
    ("only", Kind::Texts),
];

fn category_options(name: &str) -> &'static [(&'static str, Kind)] {
    match name {
        "cpu" => &[("per_core", Kind::Flag)],
        "disk" | "fs" | "net" => &[("include", Kind::Texts), ("exclude", Kind::Texts)],
        "cgroup" => &[("children", Kind::Flag)],
        "process" => &[
            ("top", Kind::Whole),
            ("by", Kind::Text),
            ("match", Kind::TextOrTexts),
        ],
        "check" => &[("targets", Kind::List), ("timeout", Kind::Text)],
        "exec" => &[
            ("command", Kind::Texts),
            ("columns", Kind::Object),
            ("timeout", Kind::Text),
            ("format", Kind::Text),
        ],
        _ => &[],
    }
}

/// Check known keys and JSON types before typed deserialization.
fn check_shape(value: &Value) -> std::result::Result<(), String> {
    let root = value
        .as_object()
        .ok_or("the config must be a JSON object")?;
    check_object(root, "", &[TOP])?;
    if root
        .get("version")
        .is_some_and(|version| version.as_u64() != Some(1))
    {
        return Err("\"version\" must be 1".into());
    }
    let target = root
        .get("target")
        .and_then(Value::as_object)
        .ok_or("\"target\" is required")?;
    check_object(target, "target", &[TARGET])?;
    if !target.contains_key("url") {
        return Err("\"target.url\" is required".into());
    }
    if target.contains_key("token") == target.contains_key("token_file") {
        return Err("set exactly one of \"target.token\" or \"target.token_file\"".into());
    }
    if root
        .get("preset")
        .and_then(Value::as_str)
        .is_some_and(|preset| !["minimal", "standard", "full"].contains(&preset))
    {
        return Err("\"preset\" must be \"minimal\", \"standard\" or \"full\"".into());
    }
    if let Some(collect) = root.get("collect").and_then(Value::as_object) {
        for (name, value) in collect {
            if !CATEGORIES.contains(&name.as_str()) {
                return Err(format!("unknown category \"{name}\" in \"collect\""));
            }
            match value {
                Value::Bool(_) => (),
                Value::Object(options) => check_object(
                    options,
                    &format!("collect.{name}"),
                    &[CATEGORY, category_options(name)],
                )?,
                _ => {
                    return Err(format!(
                        "\"collect.{name}\" must be true, false or an object"
                    ));
                }
            }
        }
    }
    for (key, item) in [("rename", Kind::Text), ("labels", Kind::Text)] {
        if let Some(map) = root.get(key).and_then(Value::as_object) {
            for (name, value) in map {
                if !item.accepts(value) {
                    return Err(format!("\"{key}.{name}\" must be {}", item.expected()));
                }
            }
        }
    }
    if let Some(buffer) = root.get("buffer").and_then(Value::as_object) {
        check_object(buffer, "buffer", &[BUFFER])?;
    }
    Ok(())
}

fn check_object(
    object: &Map<String, Value>,
    path: &str,
    allowed: &[&[(&str, Kind)]],
) -> std::result::Result<(), String> {
    for (key, value) in object {
        let Some(kind) = allowed
            .iter()
            .flat_map(|keys| keys.iter())
            .find_map(|(name, kind)| (name == key).then_some(*kind))
        else {
            return Err(if path.is_empty() {
                format!("unknown key \"{key}\" (top level)")
            } else {
                format!("unknown key \"{key}\" in \"{path}\"")
            });
        };
        if !kind.accepts(value) {
            let full = if path.is_empty() {
                key.clone()
            } else {
                format!("{path}.{key}")
            };
            return Err(format!("\"{full}\" must be {}", kind.expected()));
        }
    }
    Ok(())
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

/// Parse `<number><unit>` with unit `s`, `m`, `h` or `d`, from 1 second to 365 days.
pub fn duration(value: &str) -> Result<Duration> {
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

/// Format a duration in the largest whole unit, the inverse of [`duration`].
pub fn format_duration(value: Duration) -> String {
    let seconds = value.as_secs();
    for (factor, unit) in [(86_400, "d"), (3_600, "h"), (60, "m")] {
        if seconds >= factor && seconds.is_multiple_of(factor) {
            return format!("{}{unit}", seconds / factor);
        }
    }
    format!("{seconds}s")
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
        return Err("size must be positive".into());
    }
    Ok(bytes)
}

/// Resolve a target file path next to the config file. Errors name `key` and never
/// contain the path, which may hold a secret.
fn resolve_path(source: &Path, value: &Path, key: &str) -> Result<PathBuf> {
    let text = value
        .to_str()
        .ok_or_else(|| format!("\"{key}\" is not UTF-8"))?;
    let path = PathBuf::from(expand(text).map_err(|error| format!("\"{key}\": {error}"))?);
    let path = if path.is_absolute() {
        path
    } else {
        source.parent().unwrap_or_else(|| Path::new(".")).join(path)
    };
    path.canonicalize().map_err(|error| {
        // The io error's text names the kind of failure, never the path.
        let reason = match error.kind() {
            io::ErrorKind::NotFound => "no such file".to_owned(),
            io::ErrorKind::PermissionDenied => "permission denied".to_owned(),
            _ => error.kind().to_string(),
        };
        format!("\"{key}\" could not be read ({reason})").into()
    })
}

/// Why `${NAME}` references could not be expanded. Never contains a value.
enum Expand {
    Malformed(&'static str),
    Missing(String),
}

impl std::fmt::Display for Expand {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Malformed(message) => formatter.write_str(message),
            Self::Missing(key) => write!(formatter, "missing environment variable {key}"),
        }
    }
}

fn expand(text: &str) -> std::result::Result<String, Expand> {
    let mut expanded = String::new();
    let mut remaining = text;
    while let Some((before, after)) = remaining.split_once("${") {
        let (key, tail) = after
            .split_once('}')
            .ok_or(Expand::Malformed("unfinished environment reference"))?;
        if !valid_name(key) {
            return Err(Expand::Malformed("invalid environment variable name"));
        }
        expanded.push_str(before);
        expanded.push_str(&std::env::var(key).map_err(|_| Expand::Missing(key.to_owned()))?);
        remaining = tail;
    }
    expanded.push_str(remaining);
    Ok(expanded)
}

/// The label columns the tables need on any host: configured labels and, unless
/// `cloud_labels` is false, the cloud labels a host may detect.
pub fn label_columns(config: &Config) -> BTreeSet<String> {
    let mut labels: BTreeSet<String> = config.labels.keys().cloned().collect();
    if config.cloud_labels() {
        labels.extend(CLOUD_LABELS.iter().map(|name| (*name).to_owned()));
    }
    labels
}
