mod daemon;
mod service;

use clap::{Args, Parser, Subcommand};
use daemon::Compiled;
use nabedra_monitor::Error;
use nabedra_monitor::collect;
use nabedra_monitor::config::{
    self, CATEGORIES, Config, MANAGED_CONFIG, Preset, Settings, TargetSpec, TokenUnavailable,
};
use nabedra_monitor::model::{self, Source};
use nabedra_monitor::sink::{Client, Conflict, TableSpec};
use serde::Serialize;
use serde_json::{Map, Value, json};
use std::fs;
use std::io::{self, IsTerminal, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode};
use uuid::Uuid;

#[derive(Parser)]
#[command(version, about)]
struct Cli {
    /// Config file to use instead of the installed one.
    #[arg(long, global = true)]
    config: Option<PathBuf>,
    #[command(subcommand)]
    command: Operation,
}

#[derive(Subcommand)]
enum Operation {
    /// Check the target, prepare the table, and install and start the systemd service.
    Init(Init),
    /// Start the systemd service and enable it at boot.
    Start,
    /// Stop the systemd service and disable it at boot.
    Stop,
    /// Show the monitor's last published status.
    Status {
        /// Print the status as JSON.
        #[arg(long)]
        json: bool,
    },
    /// Remove the installed systemd service.
    #[command(visible_aliases = ["delete", "remove"])]
    Uninstall {
        /// Also remove the configuration, the token and the state, including unsent rows.
        #[arg(long)]
        purge: bool,
    },
    /// Show the target, or change its URL, token, table, database or CA file.
    Target(TargetArgs),
    /// List each category's columns, with their type and unit.
    Metrics {
        /// List only this category's columns, such as cpu.
        category: Option<String>,
        /// Print the list as JSON.
        #[arg(long)]
        json: bool,
    },
    /// Turn a category on, with the settings it had when it was turned off.
    Enable {
        /// The category to turn on, such as process.
        category: String,
        /// How often to sample and send this category, such as 10s.
        #[arg(long)]
        every: Option<String>,
        /// Write this category to its own table.
        #[arg(long)]
        table: Option<String>,
        /// Number of processes to report (process only).
        #[arg(long, value_parser = clap::value_parser!(u64).range(1..=1024))]
        top: Option<u64>,
    },
    /// Turn a category off. Its settings are kept for a later enable.
    Disable {
        /// The category to turn off, such as net.
        category: String,
    },
    /// Set how often to sample and send: "every 30s" for all categories, or
    /// "every cpu 10s" for one.
    Every {
        /// A duration such as 30s for every category, or a category followed by DURATION.
        #[arg(value_name = "CATEGORY|DURATION")]
        first: String,
        /// The category's interval, such as 10s, when the first argument is a category.
        #[arg(value_name = "DURATION")]
        second: Option<String>,
    },
    /// Write a column under another name. Renaming it back to its default name undoes it.
    Rename {
        /// The column's default name, such as cpu_user_pct, or its current name.
        column: String,
        /// The name to write it under.
        new_name: String,
    },
    /// Show, edit, validate or apply the configuration.
    Config {
        #[command(subcommand)]
        command: ConfigCommand,
    },
    /// Sample every enabled category once and print the rows.
    Test {
        /// Also write the rows to the target.
        #[arg(long)]
        send: bool,
    },
    /// Check procfs, the target, authorization and the tables.
    Doctor,
    /// Run in the foreground for systemd or containers. Requires --config.
    Run,
}

#[derive(Args)]
struct Init {
    /// Config file to install. Cannot be combined with the other options.
    #[arg(conflicts_with_all = ["url", "token", "table", "name", "preset", "database", "ca_file"])]
    file: Option<PathBuf>,
    /// Origin URL of the database or gateway, such as https://example.db.nabedra.com.
    /// Asked for on a terminal when absent.
    #[arg(long)]
    url: Option<String>,
    /// Data token. Without it, NABEDRA_TOKEN is read, else the token is asked for on a
    /// terminal. NABEDRA_TOKEN keeps it out of the process list and shell history; sudo
    /// passes it on only with --preserve-env=NABEDRA_TOKEN.
    #[arg(long)]
    token: Option<String>,
    /// Table for every category (default "monitor").
    #[arg(long)]
    table: Option<String>,
    /// Identifier for this monitor, written to the "name" column.
    #[arg(long)]
    name: Option<String>,
    /// Which categories are on (default standard).
    #[arg(long, value_enum)]
    preset: Option<Preset>,
    /// Database name for a gateway that authorizes named databases.
    #[arg(long)]
    database: Option<String>,
    /// PEM bundle for a private CA.
    #[arg(long)]
    ca_file: Option<PathBuf>,
}

#[derive(Args)]
struct TargetArgs {
    /// New origin URL of the database or gateway.
    #[arg(long)]
    url: Option<String>,
    /// New data token. Without it, the stored token is kept as it is.
    #[arg(long)]
    token: Option<String>,
    /// New table for every category without a table of its own.
    #[arg(long)]
    table: Option<String>,
    /// Database name. An empty value removes it.
    #[arg(long)]
    database: Option<String>,
    /// PEM bundle for a private CA. An empty value removes it.
    #[arg(long)]
    ca_file: Option<PathBuf>,
    /// Discard rows still queued for the previous target.
    #[arg(long)]
    drop_buffer: bool,
}

#[derive(Subcommand)]
enum ConfigCommand {
    /// Print the configuration with the token redacted.
    Show,
    /// Edit the configuration in $VISUAL or $EDITOR and apply it.
    Edit,
    /// Check a config file without applying it.
    Validate {
        /// The config file to check.
        file: PathBuf,
    },
    /// Replace the configuration with a file.
    Apply {
        /// The config file to apply.
        file: PathBuf,
    },
}

struct Failure {
    code: u8,
    error: Error,
}

type CliResult<T> = std::result::Result<T, Failure>;

impl From<Error> for Failure {
    fn from(error: Error) -> Self {
        Self { code: 1, error }
    }
}

fn invalid(error: impl Into<Error>) -> Failure {
    Failure {
        code: 2,
        error: error.into(),
    }
}

fn main() -> ExitCode {
    match dispatch(Cli::parse()) {
        Ok(()) => ExitCode::SUCCESS,
        Err(failure) => {
            eprintln!("nabedra-monitor: {}", failure.error);
            ExitCode::from(failure.code)
        }
    }
}

fn dispatch(cli: Cli) -> CliResult<()> {
    let path = cli
        .config
        .as_deref()
        .unwrap_or_else(|| Path::new(MANAGED_CONFIG));
    match cli.command {
        Operation::Init(arguments) => init(arguments),
        Operation::Status { json } => status(path, json),
        Operation::Stop => Ok(service::stop()?),
        Operation::Start => Ok(service::start()?),
        Operation::Uninstall { purge } => Ok(service::uninstall(purge)?),
        Operation::Target(arguments) => target(path, arguments),
        Operation::Metrics { category, json } => metrics(path, category, json),
        Operation::Enable {
            category,
            every,
            table,
            top,
        } => enable(path, &category, every, table, top),
        Operation::Disable { category } => {
            let name = category_name(&category)?;
            change(path, |raw, _| {
                disable_category(raw, name);
                Ok(())
            })
        }
        Operation::Every { first, second } => every(path, first, second),
        Operation::Rename { column, new_name } => rename(path, &column, new_name),
        Operation::Config { command } => config_command(path, command),
        Operation::Test { send } => {
            let raw = config::load(path).map_err(invalid)?;
            let compiled = Compiled::from_local_host(raw, path).map_err(invalid)?;
            let target = compiled.target.clone();
            let batches = daemon::sample_once(compiled)?;
            let result: Vec<Value> = batches
                .iter()
                .map(|batch| json!({"table": batch.table.name, "rows": batch.rows}))
                .collect();
            print_json(&result)?;
            if send {
                daemon::send_once(&target, batches)?;
            }
            Ok(())
        }
        Operation::Doctor => doctor(path),
        Operation::Run => {
            if cli.config.is_none() {
                return Err(invalid("run requires --config FILE"));
            }
            load(path)?;
            Ok(daemon::run(path, &daemon::state_dir())?)
        }
    }
}

fn init(arguments: Init) -> CliResult<()> {
    // Check the file or the options before anything that needs root, systemd, the token
    // or the network, so a mistake is reported where it was made.
    let options = Path::new("monitor.json");
    let terminal = io::stdin().is_terminal();
    let token = given_token(arguments.token.clone());
    if let Some(file) = &arguments.file {
        check_offline(&config::load(file).map_err(invalid)?, file)?;
    } else {
        if arguments.url.is_none() && !terminal {
            return Err(invalid("provide a config file or --url"));
        }
        if token.is_none() && !terminal {
            return Err(invalid("provide --token or set NABEDRA_TOKEN"));
        }
        // Neither placeholder is used beyond this check: a missing URL and the token are
        // asked for, and checked, once root and systemd are confirmed.
        let url = arguments
            .url
            .clone()
            .unwrap_or_else(|| "https://localhost".into());
        check_offline(&flag_config(&arguments, url, "unchecked".into()), options)?;
    }

    service::assert_available()?;
    if service::installed() {
        return Err(error(
            "nabedra-monitor is already installed. Use config apply or uninstall first",
        ));
    }
    let compiled = if let Some(file) = &arguments.file {
        load(file)?
    } else {
        if service::preserved_config() {
            return Err(error(format!(
                "{MANAGED_CONFIG} was kept by a previous uninstall. Reuse it with \"nabedra-monitor init {MANAGED_CONFIG}\", or remove it with \"nabedra-monitor uninstall --purge\" and run init again"
            )));
        }
        let url = match &arguments.url {
            Some(url) => url.clone(),
            None => prompt("Database URL")?,
        };
        let token = match token {
            Some(token) => token,
            None => rpassword::prompt_password("Data token: ").map_err(error)?,
        };
        compile(flag_config(&arguments, url, token), options)?
    };
    Ok(service::init(compiled)?)
}

/// The config that `init` options describe.
fn flag_config(arguments: &Init, url: String, token: String) -> Config {
    let mut raw = Config::new(TargetSpec {
        url,
        token: Some(token),
        table: arguments.table.clone(),
        database: arguments.database.clone(),
        ca_file: arguments.ca_file.clone(),
        ..TargetSpec::default()
    });
    raw.name.clone_from(&arguments.name);
    raw.preset = arguments.preset;
    raw
}

/// `--token`, else a nonempty NABEDRA_TOKEN. Only `init` reads the environment.
fn given_token(flag: Option<String>) -> Option<String> {
    flag.or_else(|| {
        std::env::var("NABEDRA_TOKEN")
            .ok()
            .filter(|token| !token.is_empty())
    })
}

fn prompt(label: &str) -> CliResult<String> {
    print!("{label}: ");
    io::stdout().flush().map_err(error)?;
    let mut line = String::new();
    if io::stdin().read_line(&mut line).map_err(error)? == 0 {
        return Err(invalid("interactive input ended"));
    }
    Ok(line.trim().into())
}

fn load(path: &Path) -> CliResult<Compiled> {
    compile(config::load(path).map_err(invalid)?, path)
}

fn compile(config: Config, path: &Path) -> CliResult<Compiled> {
    let compiled = Compiled::new(config, path).map_err(invalid)?;
    Client::new(&compiled.target).map_err(invalid)?;
    Ok(compiled)
}

/// Validate a config without resolving the target token.
fn layout(path: &Path) -> CliResult<Settings> {
    config::load(path)
        .and_then(|raw| raw.settings(path))
        .map_err(invalid)
}

/// Validate everything that does not need the token, the network or the system:
/// the settings, the target URL and database, and the CA file.
fn check_offline(raw: &Config, path: &Path) -> CliResult<Settings> {
    let settings = raw.clone().settings(path).map_err(invalid)?;
    // The endpoint has no token. The client is only built to check the CA file and
    // is dropped without sending anything.
    Client::new(&raw.target_endpoint(path).map_err(invalid)?).map_err(invalid)?;
    Ok(settings)
}

/// A config checked for a local edit.
enum Checked {
    /// The token was read, so the target can be contacted.
    Ready(Compiled),
    /// Everything except the token is valid. `reason` names the key, never a value.
    NoToken { settings: Settings, reason: String },
}

fn check_local(raw: Config, path: &Path) -> CliResult<Checked> {
    let settings = check_offline(&raw, path)?;
    match compile(raw, path) {
        Ok(compiled) => Ok(Checked::Ready(compiled)),
        Err(failure) => match failure.error.downcast::<TokenUnavailable>() {
            Ok(reason) => Ok(Checked::NoToken {
                settings,
                reason: reason.to_string(),
            }),
            Err(error) => Err(Failure {
                code: failure.code,
                error,
            }),
        },
    }
}

/// Why the daemon stopped itself, read from the `halted` key of its state file.
///
/// The daemon (`daemon::State::halted`) writes the reason just before it exits with
/// `daemon::HALT_EXIT` on an error that retrying cannot fix, and clears it at its next
/// start. The key is read from the raw JSON so that this does not depend on the field.
fn halted_reason(directory: &Path) -> Option<String> {
    let bytes = fs::read(directory.join("state.json")).ok()?;
    let state: Value = serde_json::from_slice(&bytes).ok()?;
    state
        .get("halted")?
        .as_str()
        .filter(|reason| !reason.trim().is_empty())
        .map(str::to_owned)
}

fn status(path: &Path, as_json: bool) -> CliResult<()> {
    let managed = path == Path::new(MANAGED_CONFIG) && service::installed();
    let directory = if managed {
        PathBuf::from(config::STATE_DIR)
    } else {
        daemon::state_dir()
    };
    let running = daemon::running(&directory)?;
    let state = daemon::read_state(&directory)?;
    let mut view = serde_json::to_value(state).map_err(error)?;
    let object = view.as_object_mut().expect("state object");
    object.remove("buffer_epoch");
    object.remove("sampler_dropped");
    object.insert("running".into(), Value::Bool(running));
    // A running daemon has cleared the reason at its start, so one seen while it runs
    // is from the previous run and is not shown.
    object.remove("halted");
    let halted = if running {
        None
    } else {
        halted_reason(&directory)
    };
    if let Some(reason) = &halted {
        object.insert("halted".into(), json!(reason));
    }
    if object
        .get("target")
        .and_then(Value::as_str)
        .is_none_or(str::is_empty)
        && let Ok(config) = load(path)
    {
        object.insert("target".into(), json!(config.target.url));
        object.insert("database".into(), json!(config.target.database));
    }
    if as_json {
        print_json(&view)?;
    } else {
        println!("Running       {}", if running { "yes" } else { "no" });
        if let Some(reason) = &halted {
            println!("Stopped       {reason}");
            println!(
                "Next          Fix the cause, then {}. Buffered rows are kept",
                if managed {
                    "run \"nabedra-monitor start\""
                } else {
                    "start \"nabedra-monitor run\" again"
                }
            );
        }
        println!("Target        {}", object["target"].as_str().unwrap_or(""));
        println!(
            "Database      {}",
            object["database"].as_str().unwrap_or("(default)")
        );
        println!(
            "Last write    {}",
            object["last_write_ms"].as_i64().map_or_else(
                || "none".into(),
                |ms| chrono::DateTime::from_timestamp_millis(ms)
                    .map_or_else(|| ms.to_string(), |date| date.to_rfc3339()),
            )
        );
        println!("Rows sent     {}", object["rows_sent"]);
        println!("Rows dropped  {}", object["rows_dropped"]);
        // The reason stays after later writes succeed, until rows are dropped again.
        if let Some(drop) = object.get("last_drop").and_then(Value::as_object) {
            let when = drop.get("at_ms").and_then(Value::as_i64).map_or_else(
                || "unknown time".into(),
                |ms| {
                    chrono::DateTime::from_timestamp_millis(ms)
                        .map_or_else(|| ms.to_string(), |date| date.to_rfc3339())
                },
            );
            println!(
                "Last drop     {} rows at {when}: {}",
                drop.get("rows").and_then(Value::as_u64).unwrap_or_default(),
                drop.get("reason").and_then(Value::as_str).unwrap_or("")
            );
        }
        println!("Buffered rows {}", object["buffered_rows"]);
        println!("Errors        {}", object["errors"]);
        if let Some(error) = object["last_error"].as_str() {
            println!("Last error    {error}");
        }
    }
    Ok(())
}

fn target(path: &Path, arguments: TargetArgs) -> CliResult<()> {
    let TargetArgs {
        url,
        token,
        table,
        database,
        ca_file,
        drop_buffer,
    } = arguments;
    if url.is_none()
        && token.is_none()
        && table.is_none()
        && database.is_none()
        && ca_file.is_none()
        && !drop_buffer
    {
        let settings = layout(path)?;
        let raw = &settings.raw;
        return print_json(
            &json!({"url": raw.target.url, "database": raw.target.database, "table": raw.table()}),
        );
    }
    let _lock = config_lock(path)?;
    let mut raw = config::load(path).map_err(invalid)?;
    if let Some(url) = url {
        raw.target.url = url;
    }
    if let Some(table) = table {
        raw.target.table = Some(table);
    }
    if let Some(database) = database {
        raw.target.database = (!database.is_empty()).then_some(database);
    }
    if let Some(ca_file) = ca_file {
        raw.target.ca_file = if ca_file.as_os_str().is_empty() {
            None
        } else {
            Some(ca_file.canonicalize().map_err(|failure| {
                invalid(format!("--ca-file could not be read ({})", failure.kind()))
            })?)
        };
    }
    // Only --token changes the token. The stored token, token file or managed credential
    // is otherwise kept as it is, so a monitor started elsewhere can still load the file.
    if let Some(token) = token {
        raw.target.token = Some(token);
        raw.target.token_file = None;
        raw.target.credential_id = None;
    }
    if drop_buffer {
        raw.buffer.epoch = Some(Uuid::new_v4());
    }
    let compiled = compile(raw, path)?;
    // Nothing is saved unless the new target accepts writes and every table is ready.
    let unchanged = |failure: Error| error(format!("{failure}. The configuration was not changed"));
    let mut client = Client::new(&compiled.target)?;
    client.probe_write().map_err(unchanged)?;
    for spec in compiled.specs() {
        client.ensure_table(&spec).map_err(unchanged)?;
    }
    save(path, compiled)
}

#[derive(Serialize)]
struct MetricRow {
    /// "fixed" for the columns of every row, "label" for label columns and "metric"
    /// for a category's columns.
    group: &'static str,
    /// The category of a metric column, null for fixed and label columns.
    category: Option<&'static str>,
    column: String,
    #[serde(rename = "type")]
    ty: &'static str,
    unit: &'static str,
    /// When the column is written only under a condition, such as "only with per_core".
    #[serde(skip_serializing_if = "Option::is_none")]
    note: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    on: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    every: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    table: Option<String>,
    /// The column name written after `rename`, or null when `only` leaves it out.
    #[serde(skip_serializing_if = "Option::is_none")]
    written_as: Option<Value>,
}

fn metrics(path: &Path, category: Option<String>, as_json: bool) -> CliResult<()> {
    let only = category.as_deref().map(category_name).transpose()?;
    // A missing config shows the catalogue. An unreadable or invalid one does too, with
    // a warning on stderr, so stdout stays the catalogue (and valid JSON with --json).
    let settings = match config::load(path).and_then(|raw| raw.settings(path)) {
        Ok(settings) => Some(settings),
        Err(failure)
            if failure
                .downcast_ref::<io::Error>()
                .is_some_and(|error| error.kind() == io::ErrorKind::NotFound) =>
        {
            None
        }
        Err(failure) => {
            eprintln!(
                "nabedra-monitor: warning: ignoring the configuration ({failure}). Showing the catalogue only"
            );
            None
        }
    };
    let renamed = |column: &str| -> Option<Value> {
        settings.as_ref().map(|settings| {
            json!(
                settings
                    .raw
                    .rename
                    .get(column)
                    .map_or(column, String::as_str)
            )
        })
    };
    let mut rows = Vec::new();
    if only.is_none() {
        for (name, ty, unit) in model::FIXED {
            let conditional = *name == "name";
            let written_as = if conditional
                && settings
                    .as_ref()
                    .is_some_and(|settings| settings.raw.name.is_none())
            {
                Some(Value::Null)
            } else {
                renamed(name)
            };
            rows.push(MetricRow {
                group: "fixed",
                category: None,
                column: (*name).to_owned(),
                ty: ty.name(),
                unit,
                note: conditional.then(|| "only when \"name\" is set".to_owned()),
                on: None,
                every: None,
                table: None,
                written_as,
            });
        }
        if let Some(settings) = &settings {
            for label in config::label_columns(&settings.raw) {
                rows.push(MetricRow {
                    group: "label",
                    category: None,
                    note: (!settings.raw.labels.contains_key(&label))
                        .then(|| "only when the host reports it".to_owned()),
                    written_as: renamed(&label),
                    column: label,
                    ty: model::ColumnType::Utf8.name(),
                    unit: "",
                    on: None,
                    every: None,
                    table: None,
                });
            }
        }
    }
    for name in CATEGORIES
        .iter()
        .copied()
        .filter(|name| only.is_none_or(|only| only == *name))
    {
        let configured = settings
            .as_ref()
            .and_then(|settings| settings.category(name).map(|category| (settings, category)));
        // A category that is off keeps its settings: list the columns they would write.
        let mut fields: Vec<_> = match configured {
            Some((_, category)) if category.enabled => {
                collect::fields(name, &category.options).map_err(invalid)?
            }
            Some((_, category)) => collect::fields(name, &category.options)
                .unwrap_or_else(|_| collect::catalogue(name)),
            None => collect::catalogue(name),
        }
        .into_iter()
        .map(|field| (field, None))
        .collect();
        // Metrics written only with an option are listed either way, with a note.
        for (field, option) in collect::optional(name) {
            let note = Some(format!("only with {option}"));
            if let Some(listed) = fields
                .iter_mut()
                .find(|(listed, _)| listed.name == field.name)
            {
                listed.1 = note;
            } else if field.identity {
                fields.insert(0, (field, note));
            } else {
                fields.push((field, note));
            }
        }
        let host_only = collect::host_only(name);
        for (field, note) in &mut fields {
            if note.is_none() && host_only.contains(&field.name.as_str()) {
                *note = Some("empty on the per-core rows".to_owned());
            }
        }
        // exec has columns only once a config declares them: list the category anyway,
        // with where its columns come from.
        if fields.is_empty() && name == "exec" {
            rows.push(MetricRow {
                group: "metric",
                category: Some(name),
                column: "exec_<name>".to_owned(),
                ty: "-",
                unit: "",
                note: Some(
                    "its columns come from \"collect.exec.columns\" in the config".to_owned(),
                ),
                on: configured.map(|(_, category)| category.enabled),
                every: configured.map(|(_, category)| config::format_duration(category.every)),
                table: configured.map(|(_, category)| category.table.clone()),
                written_as: configured.map(|_| Value::Null),
            });
        }
        for (field, note) in fields {
            let column = model::column_name(name, &field.name);
            let mut row = MetricRow {
                group: "metric",
                category: Some(name),
                column: column.clone(),
                ty: field.ty.name(),
                unit: field.unit,
                note,
                on: None,
                every: None,
                table: None,
                written_as: None,
            };
            if let Some((settings, category)) = configured {
                let written = if category.enabled {
                    settings
                        .tables
                        .iter()
                        .flat_map(|plan| &plan.columns)
                        .find(|written| {
                            written.default == column
                                && matches!(&written.source, Source::Metric { category, .. } if *category == name)
                        })
                        .map_or(Value::Null, |written| json!(written.name))
                } else {
                    json!(settings.raw.rename.get(&column).unwrap_or(&column))
                };
                row.on = Some(category.enabled);
                row.every = Some(config::format_duration(category.every));
                row.table = Some(category.table.clone());
                row.written_as = Some(written);
            }
            rows.push(row);
        }
    }
    if as_json {
        return print_json(&rows);
    }
    let mut output = io::stdout().lock();
    let mut line = |text: String| writeln!(output, "{}", text.trim_end()).map_err(error);
    let mut header = format!(
        "{:<9} {:<26} {:<8} {:<12}",
        "CATEGORY", "COLUMN", "TYPE", "UNIT"
    );
    if settings.is_some() {
        header = format!(
            "{header} {:<4} {:<6} {:<20} {:<26}",
            "ON", "EVERY", "TABLE", "WRITTEN AS"
        );
    }
    line(format!("{header} NOTE"))?;
    for row in rows {
        let category = row.category.unwrap_or(match row.group {
            "fixed" => "(fixed)",
            _ => "(label)",
        });
        let mut text = format!(
            "{:<9} {:<26} {:<8} {:<12}",
            category, row.column, row.ty, row.unit
        );
        if settings.is_some() {
            text = format!(
                "{text} {:<4} {:<6} {:<20} {:<26}",
                row.on.map_or("-", |on| if on { "yes" } else { "no" }),
                row.every.as_deref().unwrap_or("-"),
                row.table.as_deref().unwrap_or("-"),
                row.written_as
                    .as_ref()
                    .and_then(Value::as_str)
                    .unwrap_or("-")
            );
        }
        if let Some(note) = &row.note {
            text = format!("{text} {note}");
        }
        line(text)?;
    }
    Ok(())
}

/// The options object of a category, turning `true`, `false` or an absent entry into `{}`.
fn category_object<'a>(raw: &'a mut Config, name: &str) -> &'a mut Map<String, Value> {
    let value = raw
        .collect
        .entry(name.into())
        .or_insert_with(|| Value::Object(Map::new()));
    if !value.is_object() {
        *value = Value::Object(Map::new());
    }
    value.as_object_mut().expect("category is an object")
}

/// Turn a category off. An entry with settings keeps them, with `"enabled": false`, so
/// that `enable` restores them; any other entry becomes `false`.
fn disable_category(raw: &mut Config, name: &str) {
    match raw.collect.get_mut(name) {
        Some(Value::Object(options)) if options.keys().any(|key| key != "enabled") => {
            options.insert("enabled".into(), Value::Bool(false));
        }
        _ => {
            raw.collect.insert(name.into(), Value::Bool(false));
        }
    }
}

/// Turn a category on, keeping its settings: remove `"enabled": false` from its entry,
/// or write `true` when there is nothing else in it.
fn enable_category(raw: &mut Config, name: &str) {
    if let Some(Value::Object(options)) = raw.collect.get_mut(name) {
        options.remove("enabled");
        if !options.is_empty() {
            return;
        }
    }
    raw.collect.insert(name.into(), Value::Bool(true));
}

fn enable(
    path: &Path,
    category: &str,
    every: Option<String>,
    table: Option<String>,
    top: Option<u64>,
) -> CliResult<()> {
    let name = category_name(category)?;
    if top.is_some() && name != "process" {
        return Err(invalid("--top applies only to process"));
    }
    change(path, |raw, _| {
        enable_category(raw, name);
        if every.is_none() && table.is_none() && top.is_none() {
            return Ok(());
        }
        let options = category_object(raw, name);
        if let Some(every) = every {
            options.insert("every".into(), json!(every));
        }
        if let Some(table) = table {
            options.insert("table".into(), json!(table));
        }
        if let Some(top) = top {
            options.insert("top".into(), json!(top));
        }
        Ok(())
    })
}

fn every(path: &Path, first: String, second: Option<String>) -> CliResult<()> {
    change(path, |raw, before| {
        let Some(every) = second else {
            raw.every = Some(first);
            return Ok(());
        };
        let name = category_name(&first)?;
        if !before
            .category(name)
            .is_some_and(|category| category.enabled)
        {
            return Err(invalid(format!(
                "category {name} is off. Turn it on with \"nabedra-monitor enable {name} --every DURATION\""
            )));
        }
        category_object(raw, name).insert("every".into(), json!(every));
        Ok(())
    })
}

fn rename(path: &Path, column: &str, new_name: String) -> CliResult<()> {
    change(path, |raw, before| {
        let known = model::known_columns(raw, &before.categories);
        let default = if known.contains(column) {
            column.to_owned()
        } else if let Some((default, _)) = raw.rename.iter().find(|(_, name)| *name == column) {
            default.clone()
        } else {
            return Err(invalid(format!(
                "\"{column}\" is not a column. Run \"nabedra-monitor metrics\" to list them"
            )));
        };
        if new_name == default {
            raw.rename.remove(&default);
        } else {
            raw.rename.insert(default, new_name);
        }
        Ok(())
    })
}

fn config_command(path: &Path, command: ConfigCommand) -> CliResult<()> {
    match command {
        ConfigCommand::Show => {
            let mut raw = config::load(path).map_err(invalid)?;
            raw.target = raw.target.redacted();
            print_json(&raw)
        }
        ConfigCommand::Validate { file } => {
            let raw = config::load(&file).map_err(invalid)?;
            // Report every other problem first, then require the token: a config that
            // cannot produce a token cannot connect. The token error names the key only.
            check_offline(&raw, &file)?;
            compile(raw, &file)?;
            println!("Configuration is valid");
            Ok(())
        }
        ConfigCommand::Apply { file } => {
            let _lock = config_lock(path)?;
            apply_file(path, &file)
        }
        ConfigCommand::Edit => {
            let _lock = config_lock(path)?;
            let parent = path.parent().unwrap_or_else(|| Path::new("."));
            let temporary = parent.join(format!(".nabedra-edit-{}.json", Uuid::new_v4()));
            let bytes = config::read_utf8(path, config::MAX_CONFIG_BYTES)?;
            config::atomic_write(&temporary, bytes.as_bytes(), 0o600).map_err(error)?;
            let result = (|| {
                let editor = std::env::var_os("VISUAL")
                    .or_else(|| std::env::var_os("EDITOR"))
                    .unwrap_or_else(|| "vi".into());
                let status = Command::new(editor)
                    .arg(&temporary)
                    .status()
                    .map_err(error)?;
                if !status.success() {
                    return Err(error(format!("editor exited with {status}")));
                }
                apply_file(path, &temporary)
            })();
            let _ = fs::remove_file(temporary);
            result
        }
    }
}

fn apply_file(path: &Path, file: &Path) -> CliResult<()> {
    let raw = config::load(file).map_err(invalid)?;
    let mut compiled = compile(raw, file)?;
    if path != Path::new(MANAGED_CONFIG) {
        compiled
            .settings
            .raw
            .target
            .relocate(file)
            .map_err(invalid)?;
    }
    let current = load(path).ok();
    if path == Path::new(MANAGED_CONFIG)
        && service::installed()
        && current
            .as_ref()
            .is_some_and(|current| current.target != compiled.target)
    {
        Client::new(&compiled.target)?.probe_write()?;
    }
    let before = current.map(|current| current.specs()).unwrap_or_default();
    prepare_tables(&before, &compiled)?;
    save(path, compiled)
}

/// Apply an edit to the config at `path`. The edit sees the current settings.
fn change(
    path: &Path,
    edit: impl FnOnce(&mut Config, &Settings) -> CliResult<()>,
) -> CliResult<()> {
    let _lock = config_lock(path)?;
    let mut raw = config::load(path).map_err(invalid)?;
    let before = raw.clone().settings(path).map_err(invalid)?;
    edit(&mut raw, &before)?;
    let before: Vec<TableSpec> = before.tables.iter().map(|plan| plan.spec()).collect();
    match check_local(raw, path)? {
        Checked::Ready(compiled) => {
            prepare_tables(&before, &compiled)?;
            save(path, compiled)
        }
        Checked::NoToken { settings, reason } => {
            if settings
                .tables
                .iter()
                .any(|plan| !before.contains(&plan.spec()))
            {
                eprintln!(
                    "warning: skipped the table check because the token is not available ({reason}). The monitor prepares the table when it next writes and reports problems in status"
                );
            }
            if path == Path::new(MANAGED_CONFIG) {
                service::apply_settings(&settings)?;
            } else {
                config::write(path, &settings.raw, 0o600)?;
            }
            println!("Updated {}", path.display());
            Ok(())
        }
    }
}

/// Ensure tables whose name or columns changed. A definite conflict refuses the change.
/// An unreachable target only warns: the running monitor reconciles the table itself.
fn prepare_tables(before: &[TableSpec], compiled: &Compiled) -> CliResult<()> {
    let changed: Vec<_> = compiled
        .specs()
        .into_iter()
        .filter(|spec| !before.contains(spec))
        .collect();
    if changed.is_empty() {
        return Ok(());
    }
    let client = Client::new(&compiled.target)?;
    for spec in changed {
        match client.ensure_table(&spec) {
            Ok(_) => println!("Table {} is ready", spec.name),
            Err(failure) if failure.downcast_ref::<Conflict>().is_some() => {
                return Err(error(format!(
                    "{failure}. The configuration was not changed"
                )));
            }
            Err(failure) => {
                eprintln!(
                    "warning: could not prepare table {} ({failure}). The monitor prepares it when it next writes and reports problems in status",
                    spec.name
                );
                break;
            }
        }
    }
    Ok(())
}

fn config_lock(path: &Path) -> CliResult<fs::File> {
    if path == Path::new(MANAGED_CONFIG) {
        Ok(service::config_lock()?)
    } else {
        Ok(config::lock(path)?)
    }
}

fn save(path: &Path, compiled: Compiled) -> CliResult<()> {
    if path == Path::new(MANAGED_CONFIG) {
        service::apply(compiled)?;
    } else {
        config::write(path, &compiled.settings.raw, 0o600)?;
    }
    println!("Updated {}", path.display());
    Ok(())
}

fn category_name(value: &str) -> CliResult<&'static str> {
    CATEGORIES
        .iter()
        .copied()
        .find(|name| *name == value)
        .ok_or_else(|| {
            invalid(format!(
                "unknown category \"{value}\". Categories: {}",
                CATEGORIES.join(", ")
            ))
        })
}

/// Estimated rows per day for each table, observing local files for categories with
/// one row per entity. It does not run checks or commands.
fn estimates(compiled: &Compiled) -> Vec<(String, u64)> {
    let root = daemon::source_root();
    compiled
        .settings
        .tables
        .iter()
        .map(|plan| {
            let rows = plan
                .categories
                .iter()
                .filter_map(|name| compiled.settings.category(name))
                .map(|category| {
                    let option = |key| category.options.get(key).and_then(Value::as_bool);
                    let entities = match category.name {
                        "memory" | "pressure" | "system" | "tcp" | "agent" | "exec" => 1,
                        "cpu" if option("per_core") != Some(true) => 1,
                        "cgroup" if option("children") != Some(true) => 1,
                        "check" => category
                            .options
                            .get("targets")
                            .and_then(Value::as_array)
                            .map_or(0, |targets| targets.len() as u64),
                        name => collect::Collector::new(name, &category.options, &root)
                            .and_then(|mut sampler| sampler.sample(std::time::Instant::now()))
                            .map_or(0, |rows| rows.len() as u64),
                    };
                    86_400 / category.every.as_secs().max(1) * entities
                })
                .sum();
            (plan.name.clone(), rows)
        })
        .collect()
}

fn doctor(path: &Path) -> CliResult<()> {
    let compiled = load(path)?;
    let root = daemon::source_root();
    config::read_utf8(&root.join("proc/stat"), 8 * 1024 * 1024)?;
    config::read_utf8(&root.join("proc/meminfo"), 64 * 1024)?;
    println!("Config is valid. Linux procfs is readable.");
    let mut client = Client::new(&compiled.target)?;
    let mut probe = client.probe_write()?;
    println!("Target is ready. Authentication and table creation work.");
    // Nabedra Database 0.5.1 reports no version. Say something only when a server does.
    match probe.get("server_version").and_then(Value::as_str) {
        Some(version) if version.trim_start_matches('v') == "0.5.1" => {
            println!("Server version {version}");
        }
        Some(version) => {
            println!("Server version {version} is outside the 0.5.1 compatibility target");
        }
        None => {
            if let Some(probe) = probe.as_object_mut() {
                probe.remove("server_version");
            }
        }
    }
    print_json(&probe)?;
    let estimates = estimates(&compiled);
    let mut conflicts = Vec::new();
    println!(
        "{:<24} {:<16} {:>8} {:>10} {:>14}",
        "TABLE", "STATE", "ADDS", "FREE", "EST. ROWS/DAY"
    );
    for (spec, (_, rows)) in compiled.specs().iter().zip(estimates) {
        let check = client.inspect_table(spec)?;
        let state = match (&check.conflict, check.exists) {
            (Some(_), _) => "conflict",
            (None, true) => "exists",
            (None, false) => "will be created",
        };
        println!(
            "{:<24} {:<16} {:>8} {:>10} {:>14}",
            spec.name,
            state,
            check.add.len(),
            check.free,
            rows
        );
        if !check.add.is_empty() {
            println!("  columns to add: {}", check.add.join(", "));
        }
        if let Some(conflict) = check.conflict {
            conflicts.push(conflict);
        }
    }
    if !conflicts.is_empty() {
        return Err(error(conflicts.join("\n")));
    }
    Ok(())
}

fn print_json(value: &impl serde::Serialize) -> CliResult<()> {
    let mut output = io::stdout().lock();
    serde_json::to_writer_pretty(&mut output, value).map_err(error)?;
    writeln!(output).map_err(error)?;
    Ok(())
}

fn error(value: impl Into<Error>) -> Failure {
    Failure::from(value.into())
}
