mod daemon;
mod service;

use clap::{Args, Parser, Subcommand};
use daemon::Compiled;
use nabedra_monitor::Error;
use nabedra_monitor::config::{self, Config, MANAGED_CONFIG, Preset, TargetSpec};
use nabedra_monitor::model::{self, Source};
use nabedra_monitor::sink::Client;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::fs;
use std::io::{self, IsTerminal, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode};
use uuid::Uuid;

#[derive(Parser)]
#[command(version, about)]
struct Cli {
    /// Config to use for foreground and inspection commands.
    #[arg(long, global = true)]
    config: Option<PathBuf>,
    #[command(subcommand)]
    command: Operation,
}

#[derive(Subcommand)]
enum Operation {
    /// Install and start the systemd service.
    #[command(visible_alias = "init")]
    Install(Install),
    /// Read the agent's last published status.
    Status {
        #[arg(long)]
        json: bool,
    },
    /// Stop the systemd service and disable it at boot.
    Stop,
    /// Start the systemd service and enable it at boot.
    Start,
    /// Remove the installed systemd service.
    #[command(visible_aliases = ["delete", "remove"])]
    Uninstall {
        #[arg(long)]
        purge: bool,
    },
    /// Inspect or change the current target.
    Target {
        #[command(subcommand)]
        command: Option<TargetCommand>,
    },
    /// Inspect or change which collectors run.
    Collect {
        #[command(subcommand)]
        command: Option<CollectCommand>,
    },
    /// Update sampling intervals or the flush cadence.
    Cadence {
        collector: Option<String>,
        #[arg(long, conflicts_with = "flush")]
        interval: Option<String>,
        #[arg(long, conflicts_with = "collector")]
        flush: Option<String>,
    },
    /// Inspect or configure a collector's table columns.
    Columns {
        collector: String,
        #[arg(long, value_delimiter = ',')]
        only: Vec<String>,
        #[arg(long, value_name = "FIELD=COLUMN")]
        rename: Vec<String>,
        #[arg(long)]
        table: Option<String>,
    },
    /// Inspect, validate, edit or replace the configuration.
    Config {
        #[command(subcommand)]
        command: ConfigCommand,
    },
    /// Sample once and print rows.
    Test {
        /// Write the sampled rows through the OLAP sink.
        #[arg(long)]
        send: bool,
    },
    /// Check the local collectors, readiness, authorization and batch limits.
    Doctor,
    /// List registered shards on the current target.
    Tables,
    /// Run in the foreground for systemd or containers.
    Run,
}

#[derive(Args)]
struct Install {
    #[arg(conflicts_with_all = ["url", "database", "token_file", "ca_file", "preset"])]
    file: Option<PathBuf>,
    #[arg(long, requires = "token_file")]
    url: Option<String>,
    #[arg(long)]
    database: Option<String>,
    #[arg(long)]
    token_file: Option<PathBuf>,
    #[arg(long)]
    ca_file: Option<PathBuf>,
    #[arg(long, value_enum)]
    preset: Option<Preset>,
}

#[derive(Subcommand)]
enum TargetCommand {
    /// Verify a new target and update the configuration.
    Set {
        #[arg(long)]
        url: String,
        #[arg(long)]
        database: Option<String>,
        #[arg(long)]
        token_file: PathBuf,
        #[arg(long)]
        ca_file: Option<PathBuf>,
        #[arg(long)]
        drop_buffer: bool,
    },
}

#[derive(Subcommand)]
enum CollectCommand {
    /// Enable a collector.
    Enable {
        collector: String,
        #[arg(long, value_parser = clap::value_parser!(u64).range(1..=1000))]
        top: Option<u64>,
    },
    /// Disable a collector.
    Disable { collector: String },
}

#[derive(Subcommand)]
enum ConfigCommand {
    Show,
    Edit,
    Validate { file: PathBuf },
    Apply { file: PathBuf },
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
        Operation::Install(arguments) => install(arguments),
        Operation::Status { json } => status(path, json),
        Operation::Stop => Ok(service::stop()?),
        Operation::Start => Ok(service::start()?),
        Operation::Uninstall { purge } => Ok(service::uninstall(purge)?),
        Operation::Target { command } => target(path, command),
        Operation::Collect { command } => collect(path, command),
        Operation::Cadence {
            collector,
            interval,
            flush,
        } => cadence(path, collector, interval, flush),
        Operation::Columns {
            collector,
            only,
            rename,
            table,
        } => columns(path, collector, only, rename, table),
        Operation::Config { command } => config_command(path, command),
        Operation::Test { send } => {
            let raw = config::load(path).map_err(invalid)?;
            let compiled = Compiled::from_local_host(raw, path).map_err(invalid)?;
            let target = compiled.settings.target.clone();
            let batches = daemon::sample_once(compiled)?;
            let result: Vec<Value> = batches
                .iter()
                .map(|batch| json!({"table": batch.shard, "rows": batch.rows}))
                .collect();
            print_json(&result)?;
            if send {
                daemon::send_once(&target, batches)?;
            }
            Ok(())
        }
        Operation::Doctor => doctor(path),
        Operation::Tables => {
            let compiled = load(path)?;
            let entries = Client::new(&compiled.settings.target)?
                .tables(&compiled.settings.raw.tables.prefix)?;
            print_json(&entries)
        }
        Operation::Run => {
            if cli.config.is_none() {
                return Err(invalid("run requires --config FILE"));
            }
            load(path)?;
            Ok(daemon::run(path, &daemon::state_dir())?)
        }
    }
}

fn install(arguments: Install) -> CliResult<()> {
    service::assert_available()?;
    if service::installed() {
        return Err(error(
            "nabedra-monitor is already installed. Use config apply or uninstall first",
        ));
    }
    let compiled = if let Some(file) = arguments.file {
        load(&file)?
    } else {
        let preset = arguments.preset.unwrap_or_default();
        let scripted = arguments.url.is_some();
        let url = match arguments.url {
            Some(url) => url,
            None if io::stdin().is_terminal() => prompt("Database URL")?,
            None => {
                return Err(invalid(
                    "provide an install config file or --url and --token-file",
                ));
            }
        };
        let database = if scripted || arguments.database.is_some() {
            arguments.database
        } else {
            nonempty(prompt("Database name (blank for default)")?)
        };
        let token = if arguments.token_file.is_none() {
            Some(rpassword::prompt_password("Data token: ").map_err(error)?)
        } else {
            None
        };
        let target = TargetSpec {
            url,
            database,
            token,
            token_file: arguments.token_file,
            ca_file: arguments.ca_file,
            credential_id: None,
        };
        let mut raw = Config::new(target, preset);
        if !scripted {
            let selected = prompt(
                "Collectors (comma-separated names, blank for preset) [host,disk,fs,net,process,cgroup,check,exec]",
            )?;
            if !selected.is_empty() {
                let mut enabled = Vec::new();
                for name in selected.split(',').map(str::trim) {
                    if name == "host" {
                        enabled.extend(["cpu", "memory", "pressure", "system"]);
                    } else {
                        let name = collector_name(name)?;
                        if ["check", "exec"].contains(&name) {
                            return Err(invalid(
                                "check and exec require options in an install config file",
                            ));
                        }
                        enabled.push(name);
                    }
                }
                for name in config::COLLECTORS {
                    let value = if enabled.contains(name) || *name == "agent" {
                        json!({})
                    } else {
                        Value::Bool(false)
                    };
                    raw.collectors.insert((*name).into(), value);
                }
            }
            raw.interval = nonempty(prompt("Sample interval with unit (blank for preset)")?);
            println!("Labels (key=value, blank to finish)");
            loop {
                let label = prompt("Label")?;
                if label.is_empty() {
                    break;
                }
                let (name, value) = label
                    .split_once('=')
                    .ok_or_else(|| invalid("label must be key=value"))?;
                if raw.labels.insert(name.into(), value.into()).is_some() {
                    return Err(invalid(format!("duplicate label: {name}")));
                }
            }
        }
        compile(raw, Path::new("config.json"))?
    };
    Ok(service::install(compiled)?)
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

fn nonempty(value: String) -> Option<String> {
    (!value.is_empty()).then_some(value)
}

fn load(path: &Path) -> CliResult<Compiled> {
    compile(config::load(path).map_err(invalid)?, path)
}

fn compile(config: Config, path: &Path) -> CliResult<Compiled> {
    let compiled = Compiled::new(config, path).map_err(invalid)?;
    Client::new(&compiled.settings.target).map_err(invalid)?;
    Ok(compiled)
}

fn status(path: &Path, as_json: bool) -> CliResult<()> {
    let directory = if path == Path::new(MANAGED_CONFIG) && service::installed() {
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
    if object
        .get("target")
        .and_then(Value::as_str)
        .is_none_or(str::is_empty)
        && let Ok(config) = load(path)
    {
        object.insert("target".into(), json!(config.settings.target.url));
        object.insert("database".into(), json!(config.settings.target.database));
    }
    if as_json {
        print_json(&view)?;
    } else {
        println!("Running       {}", if running { "yes" } else { "no" });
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
        println!("Buffered rows {}", object["buffered_rows"]);
        println!("Errors        {}", object["errors"]);
        if let Some(error) = object["last_error"].as_str() {
            println!("Last error    {error}");
        }
    }
    Ok(())
}

fn target(path: &Path, command: Option<TargetCommand>) -> CliResult<()> {
    let Some(TargetCommand::Set {
        url,
        database,
        token_file,
        ca_file,
        drop_buffer,
    }) = command
    else {
        let compiled = load(path)?;
        return print_json(
            &json!({"url": compiled.settings.target.url, "database": compiled.settings.target.database}),
        );
    };
    let _lock = config_lock(path)?;
    let mut raw = config::load(path).map_err(invalid)?;
    raw.target = TargetSpec {
        url,
        database,
        token: None,
        token_file: Some(token_file.canonicalize().map_err(invalid)?),
        ca_file: ca_file
            .map(|path| path.canonicalize())
            .transpose()
            .map_err(invalid)?,
        credential_id: None,
    };
    if drop_buffer {
        raw.buffer.epoch = Some(Uuid::new_v4());
    }
    let compiled = compile(raw, path)?;
    Client::new(&compiled.settings.target)?.probe_write()?;
    save(path, compiled)
}

fn collect(path: &Path, command: Option<CollectCommand>) -> CliResult<()> {
    let Some(command) = command else {
        let compiled = load(path)?;
        let rows = estimates(&compiled);
        println!(
            "{:<10} {:<8} {:>10} {:<26} {:>14}",
            "Collector", "Enabled", "Interval", "Table", "Est. rows/day"
        );
        for selection in &compiled.settings.collectors {
            let table = compiled
                .plans
                .iter()
                .find(|table| table.collectors.contains(&selection.name));
            let (table, count) = table.map_or(("-", 0), |table| {
                (table.logical.as_str(), rows[&table.logical])
            });
            println!(
                "{:<10} {:<8} {:>9}s {:<26} {:>14}",
                selection.name,
                if selection.enabled { "yes" } else { "no" },
                selection.interval.as_secs(),
                table,
                count
            );
        }
        return Ok(());
    };
    change(path, |raw| {
        match command {
            CollectCommand::Enable { collector, top } => {
                let name = collector_name(&collector)?;
                if top.is_some() && name != "process" {
                    return Err(invalid("--top applies to process"));
                }
                let source = raw.collector_options(name).map_err(invalid)?;
                if let Some(top) = top {
                    source.insert("top".into(), json!(top));
                }
            }
            CollectCommand::Disable { collector } => {
                let name = collector_name(&collector)?;
                raw.collectors.insert(name.into(), Value::Bool(false));
            }
        }
        Ok(())
    })
}

fn cadence(
    path: &Path,
    collector: Option<String>,
    interval: Option<String>,
    flush: Option<String>,
) -> CliResult<()> {
    if interval.is_none() && flush.is_none() {
        return Err(invalid("provide --interval or --flush"));
    }
    change(path, |raw| {
        if let Some(flush) = flush {
            raw.flush = flush;
        }
        if let Some(interval) = interval {
            if let Some(collector) = collector {
                let name = collector_name(&collector)?;
                let settings = raw.clone().settings(path).map_err(invalid)?;
                if !settings
                    .collectors
                    .iter()
                    .any(|source| source.name == name && source.enabled)
                {
                    return Err(invalid(format!("collector {name} is disabled")));
                }
                raw.collector_options(name)
                    .map_err(invalid)?
                    .insert("interval".into(), json!(interval));
            } else {
                let settings = raw.clone().settings(path).map_err(invalid)?;
                raw.interval = Some(interval.clone());
                for source in settings.collectors.iter().filter(|source| source.enabled) {
                    raw.collector_options(&source.name)
                        .map_err(invalid)?
                        .insert("interval".into(), json!(interval));
                }
            }
        }
        Ok(())
    })
}

fn columns(
    path: &Path,
    collector: String,
    only: Vec<String>,
    rename: Vec<String>,
    table: Option<String>,
) -> CliResult<()> {
    let name = collector_name(&collector)?;
    if !only.is_empty() || !rename.is_empty() || table.is_some() {
        change(path, |raw| {
            let selection = raw.collector_options(name).map_err(invalid)?;
            if !only.is_empty() {
                selection.insert("fields".into(), json!(only));
            }
            if let Some(table) = table {
                selection.insert("table".into(), json!(table));
            }
            if !rename.is_empty() {
                let map = selection
                    .entry("rename")
                    .or_insert_with(|| json!({}))
                    .as_object_mut()
                    .ok_or_else(|| invalid("rename must be an object"))?;
                for pair in rename {
                    let (field, column) = pair
                        .split_once('=')
                        .ok_or_else(|| invalid("rename must be FIELD=COLUMN"))?;
                    map.insert(field.into(), json!(column));
                }
            }
            Ok(())
        })?;
    }

    let compiled = load(path)?;
    let collector = compiled
        .settings
        .collectors
        .iter()
        .find(|source| source.name == name)
        .expect("known collector");
    if !collector.enabled {
        println!("{name} is disabled");
        if ["check", "exec"].contains(&name) {
            return Ok(());
        }
    }
    let plan = compiled
        .plans
        .iter()
        .find(|plan| plan.collectors.contains(&collector.name));
    if let Some(plan) = plan {
        println!("{}", plan.logical);
    }
    let configured: &[model::Column] = plan.map_or(&[], |plan| &plan.columns);
    println!(
        "{:<24} {:<28} {:<8} {:<8} {:<8} Fill",
        "Field", "Column", "Type", "Unit", "Enabled"
    );
    for field in model::fields(name, &collector.options).map_err(invalid)? {
        let active = configured
            .iter()
            .filter(|column| {
                matches!(&column.source, Source::Field { collector, field: source }
                if collector == name && source == &field.name)
            })
            .collect::<Vec<_>>();
        if active.is_empty() {
            println!(
                "{:<24} {:<28} {:<8} {:<8} {:<8} {}",
                field.name,
                "-",
                field.ty.name(),
                field.unit,
                "no",
                field.ty.fill()
            );
        }
        for column in active {
            println!(
                "{:<24} {:<28} {:<8} {:<8} {:<8} {}",
                field.name,
                column.name,
                column.ty.name(),
                column.unit,
                "yes",
                column.ty.fill()
            );
        }
    }
    Ok(())
}

fn config_command(path: &Path, command: ConfigCommand) -> CliResult<()> {
    match command {
        ConfigCommand::Show => {
            let mut raw = config::load(path).map_err(invalid)?;
            raw.target = raw.target.redacted();
            print_json(&raw)
        }
        ConfigCommand::Validate { file } => {
            load(&file)?;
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
    if path == Path::new(MANAGED_CONFIG)
        && service::installed()
        && load(path).is_ok_and(|current| current.settings.target != compiled.settings.target)
    {
        Client::new(&compiled.settings.target)?.probe_write()?;
    }
    save(path, compiled)
}

fn change(path: &Path, edit: impl FnOnce(&mut Config) -> CliResult<()>) -> CliResult<()> {
    let _lock = config_lock(path)?;
    let mut raw = config::load(path).map_err(invalid)?;
    edit(&mut raw)?;
    save(path, compile(raw, path)?)
}

fn config_lock(path: &Path) -> CliResult<Option<fs::File>> {
    if path == Path::new(MANAGED_CONFIG) {
        Ok(Some(service::config_lock()?))
    } else {
        Ok(None)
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

fn collector_name(value: &str) -> CliResult<&'static str> {
    let value = if value == "network" { "net" } else { value };
    config::COLLECTORS
        .iter()
        .copied()
        .find(|name| *name == value)
        .ok_or_else(|| invalid(format!("unknown collector: {value}")))
}

fn estimates(compiled: &Compiled) -> BTreeMap<String, u64> {
    // Estimate multi-row sources by observing the local files, without probing or running commands.
    let mut rows = BTreeMap::new();
    let root = daemon::source_root();
    for plan in &compiled.plans {
        let source = &plan.collectors[0];
        let selection = compiled
            .settings
            .collectors
            .iter()
            .find(|collector| &collector.name == source)
            .expect("validated collector");
        let entities = if plan.grouped_host || model::host_row(selection) {
            1
        } else if source == "exec" {
            1
        } else if source == "check" {
            selection
                .options
                .get("targets")
                .and_then(Value::as_array)
                .map_or(0, |targets| targets.len() as u64)
        } else {
            nabedra_monitor::collect::Collector::new(source, &selection.options, &root)
                .and_then(|mut source| source.sample(std::time::Instant::now()))
                .map_or(0, |samples| samples.len() as u64)
        };
        let interval = if plan.aggregate {
            plan.interval.max(compiled.settings.flush)
        } else {
            plan.interval
        };
        rows.insert(plan.logical.clone(), 86_400 / interval.as_secs() * entities);
    }
    rows
}

fn doctor(path: &Path) -> CliResult<()> {
    let compiled = load(path)?;
    let root = daemon::source_root();
    config::read_utf8(&root.join("proc/stat"), 8 * 1024 * 1024)?;
    config::read_utf8(&root.join("proc/meminfo"), 64 * 1024)?;
    println!("Config is valid. Linux procfs is readable.");
    let probe = Client::new(&compiled.settings.target)?.probe_write()?;
    println!("Target is ready. Authentication and table writes work.");
    if let Some(version) = probe.get("server_version").and_then(Value::as_str) {
        if version.trim_start_matches('v') == "0.4.0" {
            println!("Server version {version}");
        } else {
            println!("Server version {version} is outside the tested 0.4.0 compatibility target");
        }
    } else {
        println!("Server did not report a version");
    }
    print_json(&probe)?;
    println!("{:<30} {:>14}", "Logical table", "Est. rows/day");
    for (table, rows) in estimates(&compiled) {
        println!("{table:<30} {rows:>14}");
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
