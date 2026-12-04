//! `disable` keeps a category's settings: the per-category object accepts a boolean
//! `enabled`, `disable` writes it and `enable` takes it out again.
//!
//! The config library first, then the binary against config files and the fake Nabedra
//! Database (`tests/fixtures/fake_server.rs`).

#[path = "fixtures/fake_server.rs"]
mod fake_server;

use fake_server::{DATABASE, Server};
use nabedra_monitor::config::{self, Settings};
use serde_json::{Map, Value, json};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use uuid::Uuid;

const PLANTED: &str = "planted-token-8e5d21f7c0";
const SECRET: &str = "SECRET-VALUE-9f3a";

// ---------------------------------------------------------------------------------------
// Library
// ---------------------------------------------------------------------------------------

fn config_with(collect: Value) -> Value {
    json!({
        "target": {"url": "http://127.0.0.1:9", "token": "t"},
        "collect": collect,
    })
}

fn settings(value: &Value) -> Result<Settings, String> {
    config::parse("monitor.json", &value.to_string())
        .map_err(|error| error.to_string())?
        .settings(Path::new("monitor.json"))
        .map_err(|error| error.to_string())
}

fn ok(collect: Value) -> Settings {
    let value = config_with(collect);
    settings(&value).unwrap_or_else(|error| panic!("expected a valid config: {error}\n{value}"))
}

fn reject(collect: Value) -> String {
    let value = config_with(collect);
    match settings(&value) {
        Ok(_) => panic!("expected an error for {value}"),
        Err(error) => error,
    }
}

fn on(settings: &Settings, category: &str) -> bool {
    settings.category(category).unwrap().enabled
}

fn columns(settings: &Settings, table: &str) -> Vec<String> {
    settings
        .tables
        .iter()
        .find(|plan| plan.name == table)
        .map(|plan| {
            plan.columns
                .iter()
                .map(|column| column.name.clone())
                .collect()
        })
        .unwrap_or_default()
}

fn targets() -> Value {
    json!([{"name": "api", "tcp": "127.0.0.1:9"}])
}

#[test]
fn enabled_false_turns_a_category_off_and_keeps_its_options() {
    let settings = ok(json!({
        "cpu": {"enabled": false, "per_core": true, "every": "10s"},
        "memory": {"enabled": false},
        "process": {"enabled": false, "top": 5, "table": "monitor_processes"},
        "check": {"enabled": false, "targets": targets()},
    }));
    for category in ["cpu", "memory", "process", "check"] {
        assert!(!on(&settings, category), "{category}");
    }
    // Others are as the preset says.
    assert!(on(&settings, "system") && on(&settings, "disk"));
    // A disabled category's columns are not required in the table, and a table that only
    // it wrote is not planned.
    let monitor = columns(&settings, "monitor");
    for column in [
        "cpu_user_pct",
        "cpu_core",
        "memory_used_pct",
        "check_up",
        "process_pid",
    ] {
        assert!(!monitor.contains(&column.to_owned()), "{column}");
    }
    assert!(monitor.contains(&"system_uptime_s".to_owned()));
    assert!(
        settings
            .tables
            .iter()
            .all(|plan| plan.name != "monitor_processes"),
        "a disabled category's own table is not planned"
    );
    for plan in &settings.tables {
        for category in ["cpu", "memory", "process", "check"] {
            assert!(!plan.categories.contains(&category), "{}", plan.name);
        }
    }
}

#[test]
fn enabled_true_and_a_missing_enabled_mean_on() {
    let settings = ok(json!({
        "cpu": {"enabled": true, "per_core": true},
        "memory": {"enabled": true},
        "tcp": {"enabled": true},
        "pressure": {},
        "system": {"every": "30s"},
        "disk": {"enabled": false},
        // An object turns a category on that the preset leaves off, as before.
        "cgroup": {"children": true},
    }));
    for category in ["cpu", "memory", "tcp", "pressure", "system", "cgroup"] {
        assert!(on(&settings, category), "{category}");
    }
    assert!(!on(&settings, "disk"));
    let cpu = columns(&settings, "monitor");
    assert!(
        cpu.contains(&"cpu_core".to_owned()),
        "per_core still applies"
    );
    assert!(cpu.contains(&"tcp_established".to_owned()));
    assert!(!cpu.contains(&"disk_device".to_owned()));
}

#[test]
fn a_disabled_category_still_has_its_columns_for_rename() {
    assert!(!on(&ok(json!({"cpu": {"enabled": false}})), "cpu"));
    let value = json!({
        "target": {"url": "http://127.0.0.1:9", "token": "t"},
        "collect": {"cpu": {"enabled": false}},
        "rename": {"cpu_user_pct": "cpu_usage"},
    });
    settings(&value).expect("rename of a column of a disabled category stays valid");
}

#[test]
fn a_non_boolean_enabled_is_rejected_and_the_error_names_the_key_path() {
    for bad in [
        json!("yes"),
        json!(SECRET),
        json!(1),
        json!(0),
        json!(null),
        json!([true]),
        json!({"on": true}),
    ] {
        for (category, options) in [
            ("cpu", json!({"enabled": bad})),
            ("check", json!({"enabled": bad, "targets": targets()})),
        ] {
            let error = reject(json!({category: options}));
            assert!(
                error.contains(&format!("collect.{category}.enabled")),
                "{bad}: {error}"
            );
            assert!(error.starts_with("monitor.json: "), "{error}");
            assert!(!error.contains(SECRET), "the value is echoed: {error}");
        }
    }
    // The key is checked on a disabled-by-preset category too.
    let error = reject(json!({"tcp": {"enabled": "no"}}));
    assert!(error.contains("collect.tcp.enabled"), "{error}");
}

#[test]
fn a_disabled_check_or_exec_with_incomplete_options_is_valid_but_an_enabled_one_is_not() {
    for collect in [
        json!({"check": {"enabled": false}}),
        json!({"check": {"enabled": false, "targets": []}}),
        json!({"check": {"enabled": false, "targets": [{"name": "half"}]}}),
        json!({"exec": {"enabled": false}}),
        json!({"exec": {"enabled": false, "command": ["/bin/true"]}}),
        json!({"exec": {"enabled": false, "columns": {"depth": "int64"}}}),
        json!({"check": false, "exec": false}),
    ] {
        ok(collect);
    }
    for collect in [
        json!({"check": {"enabled": true}}),
        json!({"check": {}}),
        json!({"check": true}),
        json!({"check": {"enabled": true, "targets": []}}),
        json!({"exec": {"enabled": true}}),
        json!({"exec": {}}),
        json!({"exec": {"enabled": true, "command": ["/bin/true"]}}),
    ] {
        let category = collect.as_object().unwrap().keys().next().unwrap().clone();
        let error = reject(collect.clone());
        assert!(error.contains(&category), "{collect}: {error}");
    }
}

// ---------------------------------------------------------------------------------------
// The binary
// ---------------------------------------------------------------------------------------

struct Fixture {
    dir: PathBuf,
    path: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!("nabedra-enabled-{}", Uuid::new_v4()));
        fs::create_dir(&dir).unwrap();
        let path = dir.join("config.json");
        Self { dir, path }
    }

    fn set(&self, value: &Value) {
        fs::write(&self.path, serde_json::to_vec(value).unwrap()).unwrap();
    }

    fn json(&self) -> Value {
        serde_json::from_slice(&fs::read(&self.path).unwrap()).unwrap()
    }

    fn collect(&self, category: &str) -> Value {
        self.json()["collect"]
            .get(category)
            .cloned()
            .unwrap_or(Value::Null)
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_nabedra-monitor"));
        command
            .arg("--config")
            .arg(&self.path)
            .args(args)
            .env("NABEDRA_MONITOR_STATE", self.dir.join("state"))
            .env(
                "NABEDRA_MONITOR_ROOT",
                Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures"),
            )
            .env_remove("NABEDRA_TOKEN");
        command
    }

    fn run(&self, args: &[&str]) -> Output {
        let output = self.command(args).output().unwrap();
        for bytes in [&output.stdout, &output.stderr] {
            assert!(
                !String::from_utf8_lossy(bytes).contains(PLANTED),
                "{args:?} printed the token"
            );
        }
        output
    }

    fn succeed(&self, args: &[&str]) -> Output {
        let output = self.run(args);
        assert!(
            output.status.success(),
            "{args:?} failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        output
    }

    fn refuse(&self, args: &[&str], code: i32) -> String {
        let saved = fs::read(&self.path).unwrap();
        let output = self.run(args);
        let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
        assert_eq!(output.status.code(), Some(code), "{args:?}: {stderr}");
        assert_eq!(
            fs::read(&self.path).unwrap(),
            saved,
            "{args:?} changed the file"
        );
        stderr
    }

    fn rows(&self) -> Vec<Map<String, Value>> {
        let output = self.succeed(&["test"]);
        let tables: Vec<Value> = serde_json::from_slice(&output.stdout).unwrap();
        tables
            .iter()
            .flat_map(|table| table["rows"].as_array().unwrap().clone())
            .map(|row| row.as_object().unwrap().clone())
            .collect()
    }

    fn categories(&self) -> Vec<String> {
        let mut categories: Vec<_> = self
            .rows()
            .iter()
            .map(|row| row["category"].as_str().unwrap().to_owned())
            .collect();
        categories.dedup();
        categories
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

fn offline(collect: Value) -> Value {
    json!({
        "target": {"url": "http://127.0.0.1:9", "token": PLANTED},
        "preset": "minimal", "host": "enabled-host", "cloud_labels": false,
        "collect": collect,
    })
}

fn metrics(fixture: &Fixture) -> Vec<Value> {
    serde_json::from_slice(&fixture.succeed(&["metrics", "--json"]).stdout).unwrap()
}

fn is_on(rows: &[Value], category: &str) -> bool {
    let flags: Vec<_> = rows
        .iter()
        .filter(|row| row["category"] == category)
        .map(|row| row["on"].as_bool().unwrap())
        .collect();
    assert!(!flags.is_empty(), "{category} is not listed");
    assert!(flags.iter().all(|flag| *flag == flags[0]), "{category}");
    flags[0]
}

#[test]
fn disable_keeps_the_options_and_enable_brings_them_back() {
    let fixture = Fixture::new();
    let check = json!({"targets": targets(), "timeout": "2s"});
    let cpu = json!({"every": "10s", "per_core": true});
    fixture.set(&offline(
        json!({"check": check, "cpu": cpu, "memory": true}),
    ));
    let before = fixture.categories();
    for category in ["check", "cpu", "memory", "system", "pressure"] {
        assert!(
            before.contains(&category.to_owned()),
            "{category}: {before:?}"
        );
    }

    // An object keeps its options and gains `enabled: false`; no options: plain false.
    fixture.succeed(&["disable", "check"]);
    let disabled = fixture.collect("check");
    assert_eq!(disabled["enabled"], false, "{disabled}");
    assert_eq!(disabled["targets"], check["targets"], "{disabled}");
    assert_eq!(disabled["timeout"], "2s", "{disabled}");
    assert_eq!(disabled.as_object().unwrap().len(), 3, "{disabled}");
    fixture.succeed(&["disable", "cpu"]);
    assert_eq!(
        fixture.collect("cpu"),
        json!({"enabled": false, "every": "10s", "per_core": true})
    );
    fixture.succeed(&["disable", "memory"]);
    assert_eq!(fixture.collect("memory"), json!(false));
    // A category the preset turns on and the file does not mention.
    fixture.succeed(&["disable", "system"]);
    assert_eq!(fixture.collect("system"), json!(false));
    // Again: nothing changes.
    let before = fixture.json();
    fixture.succeed(&["disable", "check"]);
    fixture.succeed(&["disable", "memory"]);
    assert_eq!(fixture.json(), before);
    assert_eq!(fixture.json()["preset"], "minimal");
    assert_eq!(fixture.json()["host"], "enabled-host");

    // The monitor shows them as off, and writes no row for them.
    let rows = metrics(&fixture);
    for category in ["check", "cpu", "memory", "system"] {
        assert!(!is_on(&rows, category), "{category}");
    }
    assert!(is_on(&rows, "pressure"));
    let plain = String::from_utf8_lossy(&fixture.succeed(&["metrics", "cpu"]).stdout).into_owned();
    let line = plain
        .lines()
        .find(|line| line.split_whitespace().nth(1) == Some("cpu_user_pct"))
        .unwrap();
    assert!(line.split_whitespace().any(|word| word == "no"), "{line}");
    let categories = fixture.categories();
    for category in ["check", "cpu", "memory", "system"] {
        assert!(
            !categories.contains(&category.to_owned()),
            "{category}: {categories:?}"
        );
    }
    assert!(categories.contains(&"pressure".to_owned()));

    // Enable: the options are as they were, `enabled` is gone, and it collects again.
    fixture.succeed(&["enable", "check"]);
    assert_eq!(fixture.collect("check"), check);
    fixture.succeed(&["enable", "cpu"]);
    assert_eq!(fixture.collect("cpu"), cpu);
    fixture.succeed(&["enable", "memory"]);
    assert_eq!(fixture.collect("memory"), json!(true));
    fixture.succeed(&["enable", "system"]);
    assert_eq!(fixture.collect("system"), json!(true));
    let rows = fixture.rows();
    let checks: Vec<_> = rows
        .iter()
        .filter(|row| row["category"] == "check")
        .collect();
    assert_eq!(checks.len(), 1);
    assert_eq!(checks[0]["check_name"], "api");
    let cores = rows
        .iter()
        .filter(|row| row["category"] == "cpu" && row.contains_key("cpu_core"))
        .count();
    assert_eq!(cores, 2, "per_core came back");
    let rows = metrics(&fixture);
    for category in ["check", "cpu", "memory", "system"] {
        assert!(is_on(&rows, category), "{category}");
    }
}

#[test]
fn enable_with_options_on_a_disabled_category_keeps_the_rest_and_removes_the_flag() {
    let fixture = Fixture::new();
    fixture.set(&offline(json!({
        "check": {"enabled": false, "targets": targets()},
        "process": {"enabled": false, "top": 5, "table": "monitor_processes"},
    })));
    fixture.succeed(&["enable", "check", "--every", "30s"]);
    assert_eq!(
        fixture.collect("check"),
        json!({"targets": targets(), "every": "30s"})
    );
    fixture.succeed(&["enable", "process", "--top", "7"]);
    assert_eq!(
        fixture.collect("process"),
        json!({"top": 7, "table": "monitor_processes"})
    );
    // And a category with its own table keeps it through a disable.
    fixture.succeed(&["disable", "process"]);
    assert_eq!(
        fixture.collect("process"),
        json!({"enabled": false, "top": 7, "table": "monitor_processes"})
    );
}

#[test]
fn disabling_a_category_that_has_no_options_writes_false_and_enable_writes_true() {
    let fixture = Fixture::new();
    // `tcp` is off under minimal; it has no options.
    fixture.set(&offline(
        json!({"tcp": {"enabled": false}, "memory": {"enabled": true}}),
    ));
    fixture.succeed(&["enable", "tcp"]);
    let tcp = fixture.collect("tcp");
    assert!(
        tcp == json!(true) || tcp == json!({}),
        "enable removes the flag, got {tcp}"
    );
    fixture.succeed(&["disable", "tcp"]);
    let tcp = fixture.collect("tcp");
    assert!(
        tcp == json!(false) || tcp == json!({"enabled": false}),
        "{tcp}"
    );
    fixture.succeed(&["disable", "fs"]);
    assert_eq!(fixture.collect("fs"), json!(false));
    fixture.succeed(&["enable", "fs"]);
    assert_eq!(fixture.collect("fs"), json!(true));
}

#[test]
fn a_disabled_categorys_columns_are_not_required_in_the_table() {
    let fixture = Fixture::new();
    let server = Server::start();
    server.lock().token = PLANTED.into();
    let mut config = offline(json!({
        "check": {"enabled": false, "targets": targets()},
        "memory": {"enabled": false},
        "cpu": true,
    }));
    config["target"] = json!({"url": server.url(), "database": DATABASE, "token": PLANTED});
    fixture.set(&config);
    fixture.succeed(&["test", "--send"]);
    {
        let state = server.lock();
        let table = state.by_name("monitor");
        assert!(table.schema.contains_key("cpu_user_pct"));
        for column in ["check_up", "check_name", "memory_used_pct"] {
            assert!(!table.schema.contains_key(column), "{column}");
        }
    }
    assert!(
        server
            .rows("monitor")
            .iter()
            .all(|row| row["category"] == "cpu"
                || row["category"] == "pressure"
                || row["category"] == "system"
                || row["category"] == "fs"),
        "a disabled category wrote rows"
    );
    // Enabling it asks the table for the columns, as nullable ones, and the options
    // that were kept collect.
    let output = fixture.succeed(&["enable", "check"]);
    assert!(
        String::from_utf8_lossy(&output.stdout).contains("Table monitor is ready"),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
    let state = server.lock();
    let table = state.by_name("monitor");
    assert_eq!(table.schema["check_up"], "bool");
    assert!(table.nullable.contains("check_up"));
}

#[test]
fn config_validate_checks_enabled_and_incomplete_options_by_whether_the_category_is_on() {
    let fixture = Fixture::new();
    fixture.set(&offline(json!({})));
    let write = |name: &str, collect: Value| {
        let path = fixture.dir.join(name);
        fs::write(&path, serde_json::to_vec(&offline(collect)).unwrap()).unwrap();
        path
    };
    let valid = write(
        "valid.json",
        json!({"check": {"enabled": false}, "exec": {"enabled": false, "command": []}}),
    );
    let output = fixture.succeed(&["config", "validate", valid.to_str().unwrap()]);
    assert!(String::from_utf8_lossy(&output.stdout).contains("valid"));
    let on = write("on.json", json!({"check": {"enabled": true}}));
    let stderr = fixture.refuse(&["config", "validate", on.to_str().unwrap()], 2);
    assert!(stderr.contains("check"), "{stderr}");
    let exec = write("exec.json", json!({"exec": {}}));
    let stderr = fixture.refuse(&["config", "validate", exec.to_str().unwrap()], 2);
    assert!(stderr.contains("exec"), "{stderr}");
    let bad = write("bad.json", json!({"cpu": {"enabled": SECRET}}));
    let stderr = fixture.refuse(&["config", "validate", bad.to_str().unwrap()], 2);
    assert!(stderr.contains("collect.cpu.enabled"), "{stderr}");
    assert!(!stderr.contains(SECRET), "{stderr}");
    // `config apply` takes a disabled category with incomplete options as it is.
    fixture.succeed(&["config", "apply", valid.to_str().unwrap()]);
    assert_eq!(fixture.collect("check"), json!({"enabled": false}));
    // Enabling a category whose kept options are incomplete is refused, and nothing changes.
    let stderr = fixture.refuse(&["enable", "check"], 2);
    assert!(stderr.contains("check"), "{stderr}");
}
