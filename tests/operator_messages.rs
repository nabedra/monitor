//! What the monitor says to the operator: `--help` for every flag and argument, the
//! `metrics` listing, an error printed once, the advice after a rejected token, and the
//! message for a state directory that cannot be used.

#[path = "fixtures/fake_server.rs"]
mod fake_server;

use fake_server::{DATABASE, Server};
use nabedra_monitor::sink::{Batch, Sink, TableSpec};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::thread;
use std::time::{Duration, Instant, SystemTime};
use uuid::Uuid;

const PLANTED: &str = "planted-token-b07e4a92d1";
const SERVER_TOKEN: &str = "the-servers-own-token-4c8f";

struct Dir(PathBuf);

impl Dir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("nabedra-messages-{}", Uuid::new_v4()));
        fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        // A test may have made a directory unwritable.
        fn open_up(path: &Path) {
            let Ok(entries) = fs::read_dir(path) else {
                return;
            };
            let _ = fs::set_permissions(path, fs::Permissions::from_mode(0o755));
            for entry in entries.flatten() {
                if entry.path().is_dir() && !entry.path().is_symlink() {
                    open_up(&entry.path());
                }
            }
        }
        let _ = fs::set_permissions(&self.0, fs::Permissions::from_mode(0o755));
        open_up(&self.0);
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn binary() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_nabedra-monitor"));
    command.env_remove("NABEDRA_TOKEN");
    command
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

fn fixtures_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures")
}

// ---------------------------------------------------------------------------------------
// --help: every flag and every argument has a description
// ---------------------------------------------------------------------------------------

struct Entry {
    /// The flag or argument as printed, such as `--url <URL>` or `[CATEGORY]`.
    spec: String,
    /// What is said about it, without bracketed annotations such as `[default: x]`.
    description: String,
}

fn without_annotations(text: &str) -> String {
    let mut output = String::new();
    let mut depth = 0;
    for character in text.chars() {
        match character {
            '[' => depth += 1,
            ']' if depth > 0 => depth -= 1,
            _ if depth == 0 => output.push(character),
            _ => {}
        }
    }
    output.trim().to_owned()
}

/// The entries of the Options, Arguments and Commands sections of clap's help, whether
/// the description follows on the same line or on the lines below.
fn entries(help: &str) -> BTreeMap<&'static str, Vec<Entry>> {
    let mut sections: BTreeMap<&'static str, Vec<Entry>> = BTreeMap::new();
    let mut section: Option<&'static str> = None;
    for line in help.lines() {
        if line.trim().is_empty() {
            continue;
        }
        if !line.starts_with(' ') {
            section = match line.trim_end() {
                "Options:" => Some("options"),
                "Arguments:" => Some("arguments"),
                "Commands:" => Some("commands"),
                _ => None,
            };
            continue;
        }
        let Some(section) = section else { continue };
        if line.trim().is_empty() {
            continue;
        }
        let indent = line.len() - line.trim_start().len();
        let trimmed = line.trim();
        let starts_entry = indent <= 6
            && match section {
                "options" => trimmed.starts_with('-'),
                "arguments" => trimmed.starts_with('<') || trimmed.starts_with('['),
                _ => true,
            };
        let list = sections.entry(section).or_default();
        if starts_entry {
            let (spec, rest) = trimmed
                .split_once("  ")
                .map_or((trimmed, ""), |(spec, rest)| (spec, rest));
            list.push(Entry {
                spec: spec.trim().to_owned(),
                description: rest.trim().to_owned(),
            });
        } else if let Some(last) = list.last_mut() {
            last.description.push(' ');
            last.description.push_str(trimmed);
        }
    }
    sections
}

fn help_of(path: &[&str]) -> String {
    let output = binary().args(path).arg("--help").output().unwrap();
    assert!(
        output.status.success(),
        "{path:?} --help failed: {}",
        text(&output.stderr)
    );
    text(&output.stdout)
}

/// Every command, depth first, with its help.
fn walk(path: &mut Vec<String>, found: &mut Vec<(Vec<String>, String)>) {
    let arguments: Vec<&str> = path.iter().map(String::as_str).collect();
    let help = help_of(&arguments);
    let commands: Vec<String> = entries(&help)
        .get("commands")
        .map(|commands| {
            commands
                .iter()
                .map(|entry| entry.spec.split_whitespace().next().unwrap().to_owned())
                .filter(|name| name != "help")
                .collect()
        })
        .unwrap_or_default();
    found.push((path.clone(), help));
    for command in commands {
        path.push(command);
        walk(path, found);
        path.pop();
    }
}

#[test]
fn every_flag_and_argument_of_every_command_has_a_description() {
    let mut found = Vec::new();
    walk(&mut Vec::new(), &mut found);
    let names: BTreeSet<String> = found.iter().map(|(path, _)| path.join(" ")).collect();
    for expected in [
        "",
        "init",
        "start",
        "stop",
        "status",
        "uninstall",
        "target",
        "metrics",
        "enable",
        "disable",
        "every",
        "rename",
        "config",
        "config show",
        "config edit",
        "config validate",
        "config apply",
        "test",
        "doctor",
        "run",
    ] {
        assert!(
            names.contains(expected),
            "the walk missed `{expected}`: {names:?}"
        );
    }
    let mut missing = Vec::new();
    let mut seen = BTreeSet::new();
    for (path, help) in &found {
        let command = path.join(" ");
        for (section, list) in entries(help) {
            for entry in list {
                seen.insert(format!("{command}|{}", entry.spec));
                if without_annotations(&entry.description).is_empty() {
                    missing.push(format!("`{command}` {section}: {}", entry.spec));
                }
            }
        }
    }
    // The walk must really have read the sections, or the check above proves nothing.
    for (command, spec) in [
        ("", "--config"),
        ("status", "--json"),
        ("uninstall", "--purge"),
        ("target", "--url"),
        ("target", "--drop-buffer"),
        ("init", "--url"),
        ("init", "--preset"),
        ("init", "--ca-file"),
        ("metrics", "[CATEGORY]"),
        ("metrics", "--json"),
        ("enable", "<CATEGORY>"),
        ("disable", "<CATEGORY>"),
        ("every", "-h, --help"),
        ("every", "<CATEGORY|DURATION>"),
        ("rename", "<COLUMN>"),
        ("rename", "<NEW_NAME>"),
        ("config validate", "<FILE>"),
        ("config apply", "<FILE>"),
        ("test", "--send"),
    ] {
        assert!(
            seen.iter().any(|entry| {
                entry
                    .split_once('|')
                    .is_some_and(|(c, s)| c == command && s.starts_with(spec))
            }),
            "the walk did not find {spec} of `{command}`; found {seen:?}"
        );
    }
    assert!(
        missing.is_empty(),
        "these have no description in --help:\n{}",
        missing.join("\n")
    );
}

#[test]
fn the_help_check_sees_a_missing_description() {
    // The parser itself: both layouts of clap, and annotations that are not a description.
    let inline =
        "Usage: x\n\nOptions:\n      --a <A>  Does a\n      --b <B>\n  -h, --help  Print help\n";
    let found = &entries(inline)["options"];
    assert_eq!(found.len(), 3);
    assert_eq!(found[0].description, "Does a");
    assert_eq!(found[1].description, "");
    let long = "Options:\n      --a <A>\n          Does a\n          more\n      --b <B>\n          [default: x]\n";
    let found = &entries(long)["options"];
    assert_eq!(found.len(), 2);
    assert_eq!(without_annotations(&found[0].description), "Does a more");
    assert_eq!(without_annotations(&found[1].description), "");
    let arguments = "Arguments:\n  <FILE>  A file\n  [NAME]\n";
    let found = &entries(arguments)["arguments"];
    assert_eq!(found.len(), 2);
    assert_eq!(found[1].description, "");
}

// ---------------------------------------------------------------------------------------
// metrics
// ---------------------------------------------------------------------------------------

struct Fixture {
    dir: Dir,
    path: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let dir = Dir::new();
        let path = dir.path().join("config.json");
        Self { dir, path }
    }

    fn set(&self, value: &Value) {
        fs::write(&self.path, serde_json::to_vec(value).unwrap()).unwrap();
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut command = binary();
        command
            .arg("--config")
            .arg(&self.path)
            .args(args)
            .env("NABEDRA_MONITOR_STATE", self.dir.path().join("state"))
            .env("NABEDRA_MONITOR_ROOT", fixtures_root());
        command
    }

    fn run(&self, args: &[&str]) -> Output {
        let output = self.command(args).output().unwrap();
        for bytes in [&output.stdout, &output.stderr] {
            assert!(!text(bytes).contains(PLANTED), "{args:?} printed the token");
        }
        output
    }

    fn succeed(&self, args: &[&str]) -> String {
        let output = self.run(args);
        assert!(
            output.status.success(),
            "{args:?} failed: {}",
            text(&output.stderr)
        );
        text(&output.stdout)
    }
}

fn offline(patch: Value) -> Value {
    let mut config = json!({
        "target": {"url": "http://127.0.0.1:9", "token": PLANTED},
        "preset": "minimal", "host": "messages-host", "cloud_labels": false,
    });
    config
        .as_object_mut()
        .unwrap()
        .extend(patch.as_object().unwrap().clone());
    config
}

/// Where each header word starts.
fn header_starts(header: &str) -> Vec<(String, usize)> {
    let mut starts = Vec::new();
    let mut at = 0;
    for word in header.split_whitespace() {
        let start = header[at..].find(word).unwrap() + at;
        starts.push((word.to_owned(), start));
        at = start + word.len();
    }
    starts
}

/// The note is not in the UNIT column of the plain listing, and the UNIT column of every row
/// holds that row's unit and nothing else.
fn assert_units_and_notes_apart(plain: &str, json: &[Value]) {
    let mut lines = plain.lines();
    let header = lines.next().unwrap();
    let starts = header_starts(header);
    let unit = starts.iter().position(|(word, _)| word == "UNIT").unwrap();
    let (from, to) = (
        starts[unit].1,
        starts.get(unit + 1).map_or(usize::MAX, |next| next.1),
    );
    let lines: Vec<&str> = lines.collect();
    let mut with_notes = 0;
    for row in json {
        let column = row["column"].as_str().unwrap();
        let category = row["category"]
            .as_str()
            .unwrap_or(match row["group"].as_str() {
                Some("fixed") => "(fixed)",
                _ => "(label)",
            });
        let line = lines
            .iter()
            .find(|line| {
                let mut words = line.split_whitespace();
                words.next() == Some(category) && words.next() == Some(column)
            })
            .unwrap_or_else(|| panic!("{category} {column} is not in\n{plain}"));
        let cell = line
            .get(from.min(line.len())..to.min(line.len()))
            .unwrap_or("")
            .trim();
        assert_eq!(
            cell,
            row["unit"].as_str().unwrap(),
            "the UNIT column of {column} holds more than the unit:\n{line}"
        );
        if let Some(note) = row["note"].as_str() {
            with_notes += 1;
            assert!(
                line.contains(note),
                "the note of {column} is missing:\n{line}"
            );
            assert!(!cell.contains(note) && !cell.contains("only"), "{line}");
        }
    }
    assert!(with_notes >= 1, "no row has a note, so nothing was checked");
}

fn assert_units_are_units(json: &[Value]) {
    for row in json {
        let unit = row["unit"].as_str().unwrap();
        assert!(
            unit.chars().all(|c| c.is_ascii_lowercase() || c == '_'),
            "unit of {} is not a unit: {unit:?}",
            row["column"]
        );
        if let Some(note) = row["note"].as_str() {
            assert!(!note.is_empty());
            assert_ne!(unit, note);
            assert!(!unit.contains("only"), "{unit}");
        }
    }
}

#[test]
fn notes_are_not_in_the_unit_column_of_metrics() {
    let fixture = Fixture::new();
    // No config: the catalogue alone.
    let json: Vec<Value> = serde_json::from_str(&fixture.succeed(&["metrics", "--json"])).unwrap();
    assert_units_are_units(&json);
    let core = json.iter().find(|row| row["column"] == "cpu_core").unwrap();
    assert_eq!(core["unit"], "", "{core}");
    assert_eq!(core["note"], "only with per_core");
    let plain = fixture.succeed(&["metrics"]);
    assert_units_and_notes_apart(&plain, &json);
    let line = plain
        .lines()
        .find(|line| line.split_whitespace().nth(1) == Some("cpu_core"))
        .unwrap();
    assert!(
        line.contains("only with per_core"),
        "the note is kept: {line}"
    );

    // With a config.
    fixture.set(&offline(json!({
        "name": "api", "labels": {"env": "prod"},
        "collect": {"cpu": {"per_core": true}, "disk": true},
    })));
    let json: Vec<Value> = serde_json::from_str(&fixture.succeed(&["metrics", "--json"])).unwrap();
    assert_units_are_units(&json);
    assert!(json.iter().filter(|row| row["note"].is_string()).count() >= 2);
    assert_units_and_notes_apart(&fixture.succeed(&["metrics"]), &json);
    // One category: the same.
    let cpu: Vec<Value> =
        serde_json::from_str(&fixture.succeed(&["metrics", "cpu", "--json"])).unwrap();
    assert_units_and_notes_apart(&fixture.succeed(&["metrics", "cpu"]), &cpu);
}

#[test]
fn metrics_lists_exec_without_a_config_and_says_its_columns_come_from_the_config() {
    let fixture = Fixture::new();
    let plain = fixture.succeed(&["metrics"]);
    let lines: Vec<&str> = plain
        .lines()
        .filter(|line| line.split_whitespace().next() == Some("exec"))
        .collect();
    assert!(
        !lines.is_empty(),
        "exec is not in the plain listing:\n{plain}"
    );
    assert!(
        lines
            .iter()
            .any(|line| line.to_ascii_lowercase().contains("config")),
        "no note says the columns come from the config: {lines:?}"
    );
    // The other categories that exist only with a config are listed too, as before.
    for category in ["check", "cgroup", "process"] {
        assert!(
            plain
                .lines()
                .any(|line| line.split_whitespace().next() == Some(category)),
            "{category}"
        );
    }
    let json: Vec<Value> = serde_json::from_str(&fixture.succeed(&["metrics", "--json"])).unwrap();
    let exec: Vec<_> = json
        .iter()
        .filter(|row| row["category"] == "exec")
        .collect();
    assert!(!exec.is_empty());
    assert!(
        exec.iter().any(|row| row["note"]
            .as_str()
            .is_some_and(|note| note.to_ascii_lowercase().contains("config"))),
        "{exec:?}"
    );
    for row in &exec {
        assert_eq!(row["unit"], "", "{row}");
    }
    let one = fixture.succeed(&["metrics", "exec"]);
    assert!(one.to_ascii_lowercase().contains("config"), "{one}");
    assert!(
        one.lines().skip(1).all(|line| line.starts_with("exec")),
        "{one}"
    );

    // With a config that declares columns, those are the columns.
    fixture.set(&offline(json!({"collect": {
        "exec": {"command": ["/bin/true"], "columns": {"depth": "int64"}}
    }})));
    let json: Vec<Value> =
        serde_json::from_str(&fixture.succeed(&["metrics", "exec", "--json"])).unwrap();
    let depth = json
        .iter()
        .find(|row| row["column"] == "exec_depth")
        .unwrap();
    assert_eq!(depth["type"], "int64");
    assert_eq!(depth["on"], true);
}

// ---------------------------------------------------------------------------------------
// test prints an error once
// ---------------------------------------------------------------------------------------

#[test]
fn test_prints_a_categorys_error_once() {
    let fixture = Fixture::new();
    fixture.set(&offline(json!({"collect": {
        "cpu": false, "memory": false, "pressure": false, "system": false, "fs": false,
        "exec": {
            "command": ["/bin/sh", "-c", "head -c 70000 /dev/zero"],
            "columns": {"depth": "int64"}
        }
    }})));
    let output = fixture.run(&["test"]);
    assert!(!output.status.success());
    let stderr = text(&output.stderr);
    let message = "exec output exceeds 65536 bytes";
    assert_eq!(
        stderr.matches(message).count(),
        1,
        "the error is printed more than once:\n{stderr}"
    );
    assert!(stderr.contains("exec"), "{stderr}");
}

// ---------------------------------------------------------------------------------------
// The stop for a rejected token
// ---------------------------------------------------------------------------------------

fn table_spec() -> TableSpec {
    TableSpec {
        name: "monitor".to_owned(),
        key: "id".to_owned(),
        schema: [("id", "utf8"), ("count", "int64")]
            .iter()
            .map(|(name, ty)| ((*name).to_owned(), (*ty).to_owned()))
            .collect(),
        required: ["id", "count"].map(String::from).into(),
    }
}

struct Run {
    child: Child,
    dir: Dir,
    config: PathBuf,
}

impl Drop for Run {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Run {
    fn start(config: &Value, extra_env: &[(&str, &str)]) -> Self {
        let dir = Dir::new();
        {
            let mut queue = Sink::open(dir.path(), 64 * 1024 * 1024).unwrap();
            queue
                .enqueue(Batch {
                    table: table_spec(),
                    rows: vec![json!({"id": "a1", "count": 1}).as_object().unwrap().clone()],
                })
                .unwrap();
        }
        let path = dir.path().join("config.json");
        fs::write(&path, serde_json::to_vec(config).unwrap()).unwrap();
        let log = fs::File::create(dir.path().join("stderr.log")).unwrap();
        let mut command = binary();
        command
            .arg("--config")
            .arg(&path)
            .arg("run")
            .env("NABEDRA_MONITOR_STATE", dir.path())
            .env("NABEDRA_MONITOR_ROOT", dir.path())
            .env("NABEDRA_MONITOR_TEST_HALT_AFTER_MS", "1500")
            .stdout(Stdio::null())
            .stderr(log);
        for (name, value) in extra_env {
            command.env(name, value);
        }
        let child = spawn_past_the_lock_race(&mut command, &dir.path().join("stderr.log"));
        Self {
            child,
            dir,
            config: path,
        }
    }

    fn wait_for_the_stop(&mut self) -> String {
        let deadline = Instant::now() + Duration::from_secs(30);
        let status = loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                break status;
            }
            assert!(Instant::now() < deadline, "the daemon did not stop");
            thread::sleep(Duration::from_millis(20));
        };
        assert_eq!(status.code(), Some(78), "{status:?}");
        fs::read_to_string(self.dir.path().join("stderr.log")).unwrap()
    }

    /// Everything the operator can read after the stop: the log, `status` in both forms and
    /// the state file.
    fn everything(&self, log: String) -> String {
        let mut all = log;
        for args in [&["status"][..], &["status", "--json"][..]] {
            let output = binary()
                .arg("--config")
                .arg(&self.config)
                .args(args)
                .env("NABEDRA_MONITOR_STATE", self.dir.path())
                .output()
                .unwrap();
            all.push('\n');
            all.push_str(&text(&output.stdout));
            all.push_str(&text(&output.stderr));
        }
        all.push('\n');
        all.push_str(&fs::read_to_string(self.dir.path().join("state.json")).unwrap_or_default());
        all
    }
}

fn rejecting_server() -> Server {
    let server = Server::start();
    server.lock().token = SERVER_TOKEN.into();
    server
}

fn target(server: &Server, token: Value) -> Value {
    let mut target = json!({"url": server.url(), "database": DATABASE});
    let (key, value) = match token {
        Value::Object(pair) => pair.into_iter().next().unwrap(),
        _ => unreachable!(),
    };
    target[key] = value;
    json!({
        "target": target, "preset": "minimal", "host": "stops", "cloud_labels": false,
        "collect": {"cpu": false, "memory": false, "pressure": false, "system": false, "fs": false}
    })
}

fn assert_never_prints_a_token(all: &str) {
    assert!(
        !all.contains(PLANTED),
        "the configured token is printed:\n{all}"
    );
    assert!(
        !all.contains(SERVER_TOKEN),
        "the server's token is printed:\n{all}"
    );
}

#[test]
fn the_advice_after_a_rejected_literal_token_still_says_how_to_set_one() {
    let server = rejecting_server();
    let mut run = Run::start(&target(&server, json!({"token": PLANTED})), &[]);
    let log = run.wait_for_the_stop();
    assert!(log.contains("stopped"), "{log}");
    assert!(log.to_ascii_lowercase().contains("token"), "{log}");
    assert!(log.contains("401"), "{log}");
    assert_never_prints_a_token(&run.everything(log));
}

#[test]
fn the_advice_after_a_rejected_environment_token_names_the_variable_not_target_token() {
    let server = rejecting_server();
    let variable = "NABEDRA_MONITOR_POLISH_TOKEN";
    let config = target(&server, json!({"token": format!("${{{variable}}}")}));
    let mut run = Run::start(&config, &[(variable, PLANTED)]);
    let log = run.wait_for_the_stop();
    let all = run.everything(log.clone());
    assert!(log.contains("stopped"), "{log}");
    assert!(log.to_ascii_lowercase().contains("token"), "{log}");
    // `target --token` would write a literal token over the variable the operator chose.
    assert!(!all.contains("target --token"), "{all}");
    assert!(!all.contains("--token"), "{all}");
    assert!(
        log.contains(variable) || log.contains("target.token") || log.contains("environment"),
        "the advice does not point at how the token is configured: {log}"
    );
    assert_never_prints_a_token(&all);
}

#[test]
fn the_advice_after_a_rejected_token_file_names_the_file_not_target_token() {
    let server = rejecting_server();
    let holder = Dir::new();
    let file = holder.path().join("token");
    fs::write(&file, format!("{PLANTED}\n")).unwrap();
    fs::set_permissions(&file, fs::Permissions::from_mode(0o600)).unwrap();
    let config = target(&server, json!({"token_file": file}));
    let mut run = Run::start(&config, &[]);
    let log = run.wait_for_the_stop();
    let all = run.everything(log.clone());
    assert!(log.contains("stopped"), "{log}");
    assert!(log.to_ascii_lowercase().contains("token"), "{log}");
    assert!(!all.contains("target --token"), "{all}");
    assert!(!all.contains("--token"), "{all}");
    assert!(
        log.contains("token_file") || log.contains(file.to_str().unwrap()),
        "the advice does not point at the token file: {log}"
    );
    assert_never_prints_a_token(&all);
}

// ---------------------------------------------------------------------------------------
// A state directory that cannot be used
// ---------------------------------------------------------------------------------------

fn running_as_root() -> bool {
    unsafe { libc::geteuid() == 0 }
}

/// Run the monitor in the foreground with this state directory and return its exit code
/// and stderr. The monitor must exit by itself.
fn run_with_state(state: &Path, scratch: &Dir) -> (Option<i32>, String) {
    let config = scratch.path().join("config.json");
    fs::write(
        &config,
        serde_json::to_vec(&offline(json!({
            "collect": {"cpu": false, "memory": false, "pressure": false, "system": false, "fs": false}
        })))
        .unwrap(),
    )
    .unwrap();
    let log = scratch.path().join("stderr.log");
    let mut child = binary()
        .arg("--config")
        .arg(&config)
        .arg("run")
        .env("NABEDRA_MONITOR_STATE", state)
        .env("NABEDRA_MONITOR_ROOT", fixtures_root())
        .env_remove("STATE_DIRECTORY")
        .stdout(Stdio::null())
        .stderr(fs::File::create(&log).unwrap())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if Instant::now() > deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!(
                "`run` kept running with an unusable state directory {}",
                state.display()
            );
        }
        thread::sleep(Duration::from_millis(20));
    };
    (status.code(), fs::read_to_string(log).unwrap())
}

#[test]
fn run_names_the_state_directory_it_cannot_create_or_write() {
    if running_as_root() {
        eprintln!(
            "SKIPPED run_names_the_state_directory_it_cannot_create_or_write: running as root, \
             where permissions do not stop a write. Run it as an ordinary user."
        );
        return;
    }
    let scratch = Dir::new();

    // The parent is read-only: the directory cannot be created.
    let parent = scratch.path().join("readonly-parent");
    fs::create_dir(&parent).unwrap();
    fs::set_permissions(&parent, fs::Permissions::from_mode(0o555)).unwrap();
    let cannot_create = parent.join("state");

    // The directory exists and cannot be written to.
    let unwritable = scratch.path().join("unwritable-state");
    fs::create_dir(&unwritable).unwrap();
    fs::set_permissions(&unwritable, fs::Permissions::from_mode(0o555)).unwrap();

    // The path is a file.
    let file = scratch.path().join("state-is-a-file");
    fs::write(&file, "not a directory").unwrap();

    // The parent is itself a file.
    let under_file = file.join("state");

    for (case, state) in [
        ("cannot create", cannot_create),
        ("cannot write", unwritable),
        ("is a file", file),
        ("under a file", under_file),
    ] {
        let (code, stderr) = run_with_state(&state, &scratch);
        assert!(
            matches!(code, Some(code) if code != 0),
            "{case}: `run` must fail, exit code {code:?}: {stderr}"
        );
        assert!(
            stderr.contains(state.to_str().unwrap()),
            "{case}: the message does not name the directory {}:\n{stderr}",
            state.display()
        );
        assert!(!stderr.contains("panicked"), "{case}: {stderr}");
        assert!(!stderr.contains(PLANTED), "{case}: {stderr}");
    }
    // Nothing was created where it was not allowed.
    assert!(!parent.join("state").exists());
}

/// Spawn the daemon. The spool is locked with `flock`, which a forked child holds on to until
/// it execs: when another test thread of this process spawns a process while this test has
/// just closed the spool it prepared, the lock can still be held for a moment and the daemon
/// stops at once with "could not lock monitor spool". Nothing is wrong with the daemon then,
/// so start it again. Any other early exit is returned as it is.
fn spawn_past_the_lock_race(command: &mut Command, log: &Path) -> Child {
    let state = log.parent().unwrap().join("state.json");
    let mut child;
    let mut attempts = 0;
    loop {
        let started = SystemTime::now();
        child = command.spawn().unwrap();
        attempts += 1;
        let deadline = Instant::now() + Duration::from_millis(600);
        let status = loop {
            if let Some(status) = child.try_wait().unwrap() {
                break Some(status);
            }
            // Past the lock, the daemon publishes its state file at once.
            let published = fs::metadata(&state)
                .and_then(|state| state.modified())
                .is_ok_and(|modified| modified >= started);
            if published || Instant::now() >= deadline {
                break None;
            }
            thread::sleep(Duration::from_millis(5));
        };
        let Some(status) = status else { return child };
        let said = fs::read_to_string(log).unwrap_or_default();
        if status.success() || !said.contains("could not lock monitor spool") || attempts >= 40 {
            return child;
        }
    }
}
