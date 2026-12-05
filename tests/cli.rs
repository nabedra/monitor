//! The configuration file and the command line.
//!
//! The first half checks the config library: defaults, every removed key, error wording,
//! `collect`, `rename`, `only` and the column limit. The second half runs the binary
//! against config files and, where a command talks to the target, a fake Nabedra
//! Database 0.5.1 server (`tests/fixtures/fake_server.rs`).

#[path = "fixtures/fake_server.rs"]
mod fake_server;

use fake_server::{DATABASE, Server, State};
use nabedra_monitor::config::{self, Config, Settings};
use serde_json::{Map, Value, json};
use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::time::Duration;
use uuid::Uuid;

const SECRET: &str = "SECRET-VALUE-9f3a";

/// The refusal for a table with too few free columns, by its facts and not its exact
/// words: it names the table, the number of columns needed and the number free, and it
/// is grammatical for one column and for several.
fn assert_no_room(text: &str, table: &str, needed: usize, free: usize) {
    assert!(text.contains(table), "no table name: {text}");
    assert!(
        text.contains(&format!("{needed} more column")),
        "the number needed ({needed}) is missing: {text}"
    );
    if needed == 1 {
        assert!(!text.contains("1 more columns"), "bad plural: {text}");
    } else {
        assert!(
            text.contains(&format!("{needed} more columns")),
            "bad plural: {text}"
        );
    }
    let says_free = text.contains(&format!("{free} of 128"))
        || text.contains(&format!("{free} free"))
        || text.contains(&format!("{free} column"))
        || (free == 0
            && ["no free", "none", "no room", "no column", "no more"]
                .iter()
                .any(|zero| text.contains(zero)));
    assert!(says_free, "the number free ({free}) is missing: {text}");
    if free == 1 {
        assert!(!text.contains("1 of 128 are"), "bad grammar: {text}");
    }
}

// ---------------------------------------------------------------------------------------
// Config library helpers
// ---------------------------------------------------------------------------------------

fn minimal() -> Value {
    json!({"target": {"url": "http://127.0.0.1:9", "token": "t"}})
}

/// `minimal()` with these top-level keys set.
fn with(patch: Value) -> Value {
    let mut config = minimal();
    config
        .as_object_mut()
        .unwrap()
        .extend(patch.as_object().unwrap().clone());
    config
}

fn parse(value: &Value) -> Result<Config, String> {
    config::parse("monitor.json", &value.to_string()).map_err(|error| error.to_string())
}

fn settings(value: &Value) -> Result<Settings, String> {
    parse(value)?
        .settings(Path::new("monitor.json"))
        .map_err(|error| error.to_string())
}

fn ok(value: &Value) -> Settings {
    match settings(value) {
        Ok(settings) => settings,
        Err(error) => panic!("expected a valid config, got: {error}\n{value}"),
    }
}

fn reject(value: &Value) -> String {
    match settings(value) {
        Ok(_) => panic!("expected an error for {value}"),
        Err(error) => error,
    }
}

fn enabled(settings: &Settings) -> Vec<&'static str> {
    settings
        .categories
        .iter()
        .filter(|category| category.enabled)
        .map(|category| category.name)
        .collect()
}

fn table_columns(settings: &Settings, table: &str) -> Vec<String> {
    settings
        .tables
        .iter()
        .find(|plan| plan.name == table)
        .unwrap_or_else(|| panic!("no table {table}"))
        .columns
        .iter()
        .map(|column| column.name.clone())
        .collect()
}

fn secs(seconds: u64) -> Duration {
    Duration::from_secs(seconds)
}

// ---------------------------------------------------------------------------------------
// Config: defaults and presets
// ---------------------------------------------------------------------------------------

#[test]
fn the_minimal_file_needs_only_a_url_and_a_token_and_has_documented_defaults() {
    let settings = ok(&minimal());
    assert_eq!(settings.every, secs(60));
    assert_eq!(settings.raw.table(), "monitor");
    assert_eq!(settings.raw.target.table, None);
    assert_eq!(settings.raw.name, None);
    // Preset standard.
    assert_eq!(
        enabled(&settings),
        [
            "cpu", "memory", "pressure", "system", "disk", "fs", "net", "agent"
        ]
    );
    for category in settings
        .categories
        .iter()
        .filter(|category| category.enabled)
    {
        assert_eq!(category.every, secs(60), "{}", category.name);
        assert_eq!(category.table, "monitor", "{}", category.name);
        assert!(category.only.is_none());
    }
    // system and agent follow the default clock: they have no interval of their own.
    assert_eq!(settings.category("system").unwrap().every, settings.every);
    assert_eq!(settings.category("agent").unwrap().every, settings.every);
    assert_eq!(settings.tables.len(), 1);
    assert_eq!(settings.tables[0].name, "monitor");
    let target = settings
        .raw
        .target_config(Path::new("monitor.json"))
        .unwrap();
    assert_eq!(target.url, "http://127.0.0.1:9");
    assert_eq!(target.token, "t");
    assert_eq!(target.database, None);
    // `version` may be given, and only as 1.
    ok(&with(json!({"version": 1})));
    assert!(reject(&with(json!({"version": 2}))).contains(r#""version" must be 1"#));
}

#[test]
fn the_top_level_every_is_the_default_clock_for_every_category() {
    let settings = ok(&with(
        json!({"every": "30s", "collect": {"cpu": {"every": "5s"}}}),
    ));
    assert_eq!(settings.every, secs(30));
    for category in settings
        .categories
        .iter()
        .filter(|category| category.enabled)
    {
        let want = if category.name == "cpu" {
            secs(5)
        } else {
            secs(30)
        };
        assert_eq!(category.every, want, "{}", category.name);
    }
    for (text, valid) in [
        ("1s", true),
        ("90s", true),
        ("2h", true),
        ("365d", true),
        ("0s", false),
        ("366d", false),
        ("1.5s", false),
        ("10", false),
        ("1M", false),
        ("-5s", false),
        ("", false),
    ] {
        let result = settings_for_every(text);
        assert_eq!(result.is_ok(), valid, "every {text:?}: {result:?}");
        if let Err(error) = result {
            assert!(error.contains(r#""every""#), "{error}");
        }
    }
}

fn settings_for_every(text: &str) -> Result<(), String> {
    settings(&with(json!({"every": text}))).map(drop)
}

#[test]
fn presets_choose_which_categories_are_on_and_nothing_else() {
    let names = |preset: &str| enabled(&ok(&with(json!({"preset": preset}))));
    assert_eq!(
        names("minimal"),
        ["cpu", "memory", "pressure", "system", "fs"]
    );
    assert_eq!(
        names("standard"),
        [
            "cpu", "memory", "pressure", "system", "disk", "fs", "net", "agent"
        ]
    );
    assert_eq!(
        names("full"),
        [
            "cpu", "memory", "pressure", "system", "disk", "fs", "net", "tcp", "cgroup", "process",
            "agent"
        ]
    );
    // check and exec are never in a preset, and no preset changes an interval.
    for preset in ["minimal", "standard", "full"] {
        let settings = ok(&with(json!({"preset": preset, "every": "45s"})));
        assert!(settings.category("check").is_some_and(|c| !c.enabled));
        assert!(settings.category("exec").is_some_and(|c| !c.enabled));
        assert!(
            settings
                .categories
                .iter()
                .all(|category| category.every == secs(45))
        );
    }
    assert!(reject(&with(json!({"preset": "everything"}))).contains(r#""preset" must be"#));
    // full turns per-core cpu on unless the config says otherwise.
    let per_core = |value: Value| {
        ok(&value)
            .category("cpu")
            .unwrap()
            .options
            .get("per_core")
            .cloned()
    };
    assert_eq!(per_core(with(json!({"preset": "full"}))), Some(json!(true)));
    assert_eq!(
        per_core(with(
            json!({"preset": "full", "collect": {"cpu": {"per_core": false}}})
        )),
        Some(json!(false))
    );
    assert_eq!(per_core(with(json!({"preset": "standard"}))), None);
}

// ---------------------------------------------------------------------------------------
// Config: removed keys and error wording
// ---------------------------------------------------------------------------------------

#[test]
fn every_removed_key_is_rejected_and_named() {
    for key in [
        "interval",
        "flush",
        "aggregate",
        "tables",
        "collectors",
        "fields",
        "keep",
        "retention",
        "cadence",
        "shard",
        "columns",
    ] {
        let error = reject(&with(json!({ key: "1m" })));
        assert_eq!(
            error,
            format!(r#"monitor.json: unknown key "{key}" (top level)"#)
        );
    }
    for key in [
        "aggregate",
        "fields",
        "rename",
        "interval",
        "flush",
        "keep",
        "retention",
        "stats",
    ] {
        let error = reject(&with(json!({"collect": {"cpu": {key: "x"}}})));
        assert_eq!(
            error,
            format!(r#"monitor.json: unknown key "{key}" in "collect.cpu""#)
        );
    }
    for key in ["prefix", "shard", "retention", "buckets", "set"] {
        let mut config = minimal();
        config["target"][key] = json!("x");
        assert_eq!(
            reject(&config),
            format!(r#"monitor.json: unknown key "{key}" in "target""#)
        );
    }
    // The same through the file loader the daemon and the commands use.
    assert!(
        config::parse(
            "monitor.json",
            r#"{"target":{"url":"http://127.0.0.1:9","token":"t"},"flush":"1s"}"#
        )
        .err()
        .unwrap()
        .to_string()
        .contains(r#"unknown key "flush""#)
    );
    assert_eq!(
        reject(&with(json!({"collect": {"gpu": true}}))),
        r#"monitor.json: unknown category "gpu" in "collect""#
    );
    assert_eq!(
        reject(&json!({"target": {"token": "t"}})),
        r#"monitor.json: "target.url" is required"#
    );
    assert_eq!(reject(&json!({})), r#"monitor.json: "target" is required"#);
    assert!(
        reject(&json!({"target": {"url": "http://127.0.0.1:9", "token": "t", "token_file": "f"}}))
            .contains(r#"set exactly one of "target.token" or "target.token_file""#)
    );
}

#[test]
fn errors_name_the_key_and_never_echo_a_value() {
    // Every invalid value below is the same recognisable secret.
    let cases: Vec<(Value, &str)> = vec![
        (with(json!({"every": SECRET})), r#""every""#),
        (with(json!({"every": {"a": SECRET}})), r#""every" must be"#),
        (
            with(json!({"version": SECRET})),
            r#""version" must be a whole number"#,
        ),
        (with(json!({"preset": SECRET})), r#""preset""#),
        (with(json!({"name": format!("{SECRET}\n")})), r#""name""#),
        (
            with(json!({"host": [SECRET]})),
            r#""host" must be a string"#,
        ),
        (
            with(json!({"cloud_labels": SECRET})),
            r#""cloud_labels" must be true or false"#,
        ),
        (
            with(json!({"collect": {"cpu": SECRET}})),
            r#""collect.cpu" must be true, false or an object"#,
        ),
        (
            with(json!({"collect": {"cpu": {"every": SECRET}}})),
            r#""collect.cpu.every""#,
        ),
        (
            with(json!({"collect": {"cpu": {"table": SECRET}}})),
            r#""collect.cpu.table""#,
        ),
        (
            with(json!({"collect": {"cpu": {"only": [SECRET]}}})),
            r#""collect.cpu.only[0]""#,
        ),
        (
            with(json!({"collect": {"cpu": {"only": SECRET}}})),
            r#""collect.cpu.only""#,
        ),
        (
            with(json!({"collect": {"disk": {"include": [1, SECRET]}}})),
            r#""collect.disk.include""#,
        ),
        (
            with(json!({"collect": {"process": {"top": SECRET}}})),
            r#""collect.process.top""#,
        ),
        (
            with(json!({"rename": {"cpu_user_pct": SECRET}})),
            r#""rename.cpu_user_pct""#,
        ),
        (
            with(json!({"rename": {"cpu_user_pct": {"x": SECRET}}})),
            r#""rename.cpu_user_pct" must be a string"#,
        ),
        (
            with(json!({"labels": {"team": {"x": SECRET}}})),
            r#""labels.team""#,
        ),
        (
            with(json!({"labels": {"team": SECRET.repeat(100)}})),
            r#""labels.team""#,
        ),
        (
            with(json!({"buffer": {"max_disk": SECRET}})),
            r#""buffer.max_disk""#,
        ),
        (
            with(json!({"buffer": {"epoch": SECRET}})),
            r#""buffer.epoch" must be a UUID"#,
        ),
        (
            with(json!({"target": {"url": "http://127.0.0.1:9", "token": [SECRET]}})),
            r#""target.token" must be a string"#,
        ),
        (
            with(json!({"target": {"url": "http://127.0.0.1:9", "token": "t", "table": SECRET}})),
            r#""target.table""#,
        ),
        (
            with(
                json!({"target": {"url": "http://127.0.0.1:9", "token": "t", "credential_id": SECRET}}),
            ),
            r#""target.credential_id""#,
        ),
        (
            with(json!({"target": {"url": "http://127.0.0.1:9", "token": "t", "zzz": SECRET}})),
            r#"unknown key "zzz" in "target""#,
        ),
    ];
    for (config, key) in cases {
        let error = reject(&config);
        assert!(error.contains(key), "expected {key} in {error:?}");
        assert!(!error.contains(SECRET), "the error echoed a value: {error}");
        assert!(error.starts_with("monitor.json: "), "{error}");
    }
    // Syntax errors give a position, never text.
    let error = config::parse(
        "monitor.json",
        &format!(r#"{{"target": {{"token": "{SECRET}" "x"}}}}"#),
    )
    .err()
    .unwrap()
    .to_string();
    assert!(
        error.starts_with("monitor.json: invalid JSON at line 1, column "),
        "{error}"
    );
    assert!(!error.contains(SECRET));
    // Target resolution errors keep credentials out too.
    for target in [
        json!({"url": format!("http://user:{SECRET}@127.0.0.1:9"), "token": "t"}),
        json!({"url": "http://127.0.0.1:9", "token": format!("{SECRET} {SECRET}")}),
        json!({"url": format!("http://example.com/{SECRET}"), "token": "t"}),
        json!({"url": format!("https://example.com/{SECRET}"), "token": "t"}),
    ] {
        let config = parse(&json!({"target": target})).unwrap();
        let error = config
            .target_config(Path::new("monitor.json"))
            .err()
            .unwrap()
            .to_string();
        assert!(error.starts_with("monitor.json: "), "{error}");
        assert!(error.contains("\"target."), "{error}");
        assert!(!error.contains(SECRET), "{error}");
    }
}

#[test]
fn buffer_max_disk_below_one_mebibyte_is_refused_naming_the_key_and_nothing_else() {
    for below in ["1B", "1KiB", "128KiB", "512KiB", "1023KiB", "1048575B"] {
        let config = with(json!({
            "target": {"url": "http://127.0.0.1:9", "token": SECRET},
            "buffer": {"max_disk": below},
        }));
        let error = reject(&config);
        assert!(error.starts_with("monitor.json: "), "{below}: {error}");
        assert!(error.contains(r#""buffer.max_disk""#), "{below}: {error}");
        assert!(error.contains("1MiB"), "{below}: {error}");
        assert!(!error.contains(SECRET), "{below}: {error}");
        assert!(
            !error.contains(below),
            "{below}: the value was echoed: {error}"
        );
    }
    for fine in ["1MiB", "1024KiB", "1048576B", "2MiB", "64MiB", "1GiB"] {
        let settings = ok(&with(json!({"buffer": {"max_disk": fine}})));
        assert!(settings.max_disk >= 1024 * 1024, "{fine}");
    }
    assert_eq!(
        ok(&with(json!({"buffer": {"max_disk": "1MiB"}}))).max_disk,
        1024 * 1024
    );
    // Not setting it keeps the default, which is well above the floor.
    assert_eq!(ok(&minimal()).max_disk, 64 * 1024 * 1024);
    // The same refusal reaches the command line, without the token.
    let fixture = Fixture::new();
    fixture.set(&with(json!({
        "target": {"url": "http://127.0.0.1:9", "token": SECRET},
        "buffer": {"max_disk": "512KiB"},
    })));
    let output = fixture.run(&["run"]);
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
    assert!(stderr.contains(r#""buffer.max_disk""#), "{stderr}");
    assert!(!stderr.contains(SECRET), "{stderr}");
}

// ---------------------------------------------------------------------------------------
// Config: collect
// ---------------------------------------------------------------------------------------

#[test]
fn collect_accepts_true_false_and_object_forms() {
    let settings = ok(&with(json!({
        "preset": "minimal",
        "collect": {
            "cpu": {"every": "10s"}, "memory": false, "disk": true, "tcp": true,
            "process": {"table": "monitor_processes", "top": 10}, "net": {}
        }
    })));
    assert_eq!(
        enabled(&settings),
        [
            "cpu", "pressure", "system", "disk", "fs", "net", "tcp", "process"
        ]
    );
    assert!(!settings.category("memory").unwrap().enabled);
    // `true` and `{}` both mean on with defaults.
    let (disk, net) = (
        settings.category("disk").unwrap(),
        settings.category("net").unwrap(),
    );
    assert_eq!(
        (disk.every, &disk.table, &disk.only),
        (net.every, &net.table, &net.only)
    );
    assert!(disk.options.is_empty() && net.options.is_empty());
    let process = settings.category("process").unwrap();
    assert_eq!(process.options["top"], 10);
    assert_eq!(process.table, "monitor_processes");
    // A category given as an object is on even when the preset leaves it off.
    assert!(
        ok(&with(json!({"preset": "minimal", "collect": {"disk": {}}})))
            .category("disk")
            .unwrap()
            .enabled
    );
    // false wins over the preset.
    assert!(
        !ok(&with(
            json!({"preset": "full", "collect": {"cgroup": false}})
        ))
        .category("cgroup")
        .unwrap()
        .enabled
    );
    for bad in [
        json!("yes"),
        json!(null),
        json!(1),
        json!([]),
        json!("true"),
    ] {
        assert_eq!(
            reject(&with(json!({"collect": {"cpu": bad}}))),
            r#"monitor.json: "collect.cpu" must be true, false or an object"#
        );
    }
}

#[test]
fn a_category_may_have_its_own_interval_and_table() {
    let settings = ok(&with(json!({
        "collect": {"cpu": {"every": "10s", "table": "monitor_cpu"}}
    })));
    assert_eq!(settings.category("cpu").unwrap().every, secs(10));
    assert_eq!(settings.category("memory").unwrap().every, secs(60));
    let names: Vec<_> = settings
        .tables
        .iter()
        .map(|plan| plan.name.as_str())
        .collect();
    assert_eq!(names, ["monitor_cpu", "monitor"]);
    let cpu = &settings.tables[0];
    assert_eq!(cpu.categories, ["cpu"]);
    assert!(table_columns(&settings, "monitor_cpu").contains(&"cpu_used_pct".to_owned()));
    assert!(
        !table_columns(&settings, "monitor_cpu")
            .iter()
            .any(|c| c.starts_with("memory_"))
    );
    assert!(
        !table_columns(&settings, "monitor")
            .iter()
            .any(|c| c.starts_with("cpu_"))
    );
    // The fixed columns are in every table.
    for table in ["monitor", "monitor_cpu"] {
        let columns = table_columns(&settings, table);
        for fixed in ["id", "ts", "host", "category"] {
            assert!(columns.contains(&fixed.to_owned()), "{table} lacks {fixed}");
        }
    }
    // A custom default table moves every category without its own.
    let moved = ok(&with(
        json!({"target": {"url": "http://127.0.0.1:9", "token": "t", "table": "metrics_host"}}),
    ));
    assert_eq!(moved.tables.len(), 1);
    assert_eq!(moved.tables[0].name, "metrics_host");
    for (value, key) in [
        (json!("bad-name"), "collect.cpu.table"),
        (json!("1table"), "collect.cpu.table"),
        (json!("a.b"), "collect.cpu.table"),
        (json!(""), "collect.cpu.table"),
        (json!("t".repeat(65)), "collect.cpu.table"),
    ] {
        let error = reject(&with(json!({"collect": {"cpu": {"table": value}}})));
        assert!(
            error.contains(&format!(r#""{key}" must be a table name matching"#)),
            "{error}"
        );
    }
    for bad in ["bad-name", "", "9x"] {
        let mut config = minimal();
        config["target"]["table"] = json!(bad);
        assert!(reject(&config).contains(r#""target.table" must be a table name matching"#));
    }
    for bad in ["10", "0s", "366d", "ten seconds"] {
        let error = reject(&with(json!({"collect": {"cpu": {"every": bad}}})));
        assert!(
            error.contains(r#""collect.cpu.every" must be a duration"#),
            "{error}"
        );
    }
}

// ---------------------------------------------------------------------------------------
// Config: rename, only, name, column limit
// ---------------------------------------------------------------------------------------

fn written(settings: &Settings, table: &str, default: &str) -> Option<String> {
    settings
        .tables
        .iter()
        .find(|plan| plan.name == table)?
        .columns
        .iter()
        .find(|column| column.default == default)
        .map(|column| column.name.clone())
}

#[test]
fn rename_applies_to_fixed_and_metric_columns() {
    let settings = ok(&with(json!({
        "name": "api", "labels": {"team": "core"}, "cloud_labels": false,
        "rename": {"cpu_user_pct": "cpu_usage", "ts": "at", "id": "row_id", "host": "node",
                   "name": "monitor_name", "team": "squad", "memory_used_pct": "mem_pct"}
    })));
    let table = &settings.tables[0];
    assert_eq!(
        written(&settings, "monitor", "cpu_user_pct").unwrap(),
        "cpu_usage"
    );
    assert_eq!(
        written(&settings, "monitor", "memory_used_pct").unwrap(),
        "mem_pct"
    );
    assert_eq!(written(&settings, "monitor", "team").unwrap(), "squad");
    let spec = table.spec();
    assert_eq!(spec.key, "row_id");
    assert!(spec.schema.contains_key("cpu_usage") && !spec.schema.contains_key("cpu_user_pct"));
    assert_eq!(spec.schema["at"], "int64");
    assert_eq!(
        spec.required,
        ["row_id", "at", "node", "category"]
            .map(String::from)
            .into_iter()
            .collect::<BTreeSet<_>>()
    );
    // Every other column keeps its default name.
    assert!(spec.schema.contains_key("cpu_idle_pct"));
    // A rename may refer to a column of a category that is off, and to a label column.
    ok(&with(
        json!({"collect": {"disk": false}, "rename": {"disk_device": "dev"}}),
    ));
    ok(&with(json!({"rename": {"instance_id": "node_id"}})));
    // Renaming to its own name, or swapping two names, collides with nothing.
    ok(&with(json!({"rename": {"cpu_user_pct": "cpu_user_pct"}})));
    let swapped = ok(&with(
        json!({"rename": {"cpu_user_pct": "memory_used_pct", "memory_used_pct": "cpu_user_pct"}}),
    ));
    assert_eq!(
        written(&swapped, "monitor", "cpu_user_pct").unwrap(),
        "memory_used_pct"
    );
    // exec columns can be renamed once declared.
    ok(&with(json!({
        "collect": {"exec": {"command": ["/bin/true"], "columns": {"depth": "int64"}}},
        "rename": {"exec_depth": "queue_depth"}
    })));
}

#[test]
fn rename_is_validated_at_config_time() {
    let error = reject(&with(json!({"rename": {"nope": "x"}})));
    assert_eq!(
        error,
        r#"monitor.json: "rename.nope" does not name a column. Run "nabedra-monitor metrics" to list them"#
    );
    // Keys are default names, not the names renamed to.
    assert!(
        reject(&with(json!({"rename": {"cpu_usage": "x"}})))
            .contains(r#""rename.cpu_usage" does not name a column"#)
    );
    // exec columns do not exist until declared.
    assert!(
        reject(&with(json!({"rename": {"exec_depth": "x"}}))).contains(r#""rename.exec_depth""#)
    );
    for bad in [
        "cpu-usage",
        "",
        "9lives",
        "a b",
        "a.b",
        "é",
        &"x".repeat(65),
    ] {
        let error = reject(&with(json!({"rename": {"cpu_user_pct": bad}})));
        assert!(
            error.contains(r#""rename.cpu_user_pct" must be a column name matching [A-Za-z_][A-Za-z0-9_]{0,63}"#),
            "{bad:?}: {error}"
        );
    }
    ok(&with(json!({"rename": {"cpu_user_pct": "_ok"}})));
    ok(&with(json!({"rename": {"cpu_user_pct": "x".repeat(64)}})));
    // Collisions inside one table, with a default name, a fixed name, or another rename.
    for rename in [
        json!({"cpu_user_pct": "memory_used_pct"}),
        json!({"cpu_user_pct": "host"}),
        json!({"cpu_user_pct": "id"}),
        json!({"cpu_user_pct": "same", "memory_used_pct": "same"}),
        json!({"ts": "host"}),
    ] {
        let error = reject(&with(json!({ "rename": rename })));
        assert!(
            error.contains("would give two columns in one table the same name"),
            "{error}"
        );
        assert!(error.contains("rename."), "{error}");
    }
    // The same name in two different tables is fine.
    ok(&with(json!({
        "collect": {"memory": {"table": "monitor_memory"}},
        "rename": {"cpu_user_pct": "memory_used_pct"}
    })));
}

#[test]
fn only_keeps_the_listed_columns_and_always_the_identity() {
    let settings = ok(&with(json!({
        "collect": {"disk": {"only": ["disk_read_bps"]}, "memory": {"only": ["memory_used_pct"]}},
        "rename": {"disk_read_bps": "disk_in"}
    })));
    let columns = table_columns(&settings, "monitor");
    assert!(columns.contains(&"disk_in".to_owned()));
    assert!(
        columns.contains(&"disk_device".to_owned()),
        "identity columns are always kept"
    );
    assert!(!columns.contains(&"disk_write_bps".to_owned()));
    assert!(columns.contains(&"memory_used_pct".to_owned()));
    assert!(!columns.contains(&"memory_used_b".to_owned()));
    assert!(
        columns.contains(&"cpu_user_pct".to_owned()),
        "other categories are untouched"
    );
    for (only, message) in [
        (
            json!(["memory_nope"]),
            r#""collect.memory.only[0]" must name a memory column. Run "nabedra-monitor metrics memory" to list them"#,
        ),
        (
            json!(["used_pct"]),
            r#""collect.memory.only[0]" must name a memory column"#,
        ),
        (
            json!(["memory_used_pct", "cpu_user_pct"]),
            r#""collect.memory.only[1]" must name a memory column"#,
        ),
        (
            json!([]),
            r#""collect.memory.only" must be a nonempty array of columns"#,
        ),
        (
            json!("memory_used_pct"),
            r#""collect.memory.only" must be an array of strings"#,
        ),
    ] {
        let error = reject(&with(json!({"collect": {"memory": {"only": only}}})));
        assert!(error.contains(message), "{error}");
    }
}

#[test]
fn name_is_optional_and_checked() {
    let without = ok(&minimal());
    assert!(!table_columns(&without, "monitor").contains(&"name".to_owned()));
    let with_name = ok(&with(json!({"name": "api-eu-1"})));
    let spec = with_name.tables[0].spec();
    assert_eq!(spec.schema["name"], "utf8");
    assert!(!spec.required.contains("name"), "name is nullable");
    assert!(
        ok(&with(json!({"name": "x".repeat(255)})))
            .raw
            .name
            .is_some()
    );
    for bad in [
        json!(""),
        json!("   "),
        json!("x".repeat(256)),
        json!("a\nb"),
        json!(5),
        json!(["a"]),
    ] {
        let error = reject(&with(json!({"name": bad})));
        assert!(error.contains(r#""name" must"#), "{error}");
    }
}

#[test]
fn the_128_column_limit_is_checked_per_table_over_the_needed_columns() {
    // agent has 7 columns and every table has 4 fixed ones: labels fill the rest.
    let agent_only = |labels: usize, extra: Value| {
        let mut config = with(json!({
            "preset": "minimal", "cloud_labels": false,
            "collect": {"cpu": false, "memory": false, "pressure": false, "system": false, "fs": false, "agent": true},
            "labels": (0..labels).map(|i| (format!("label{i:03}"), json!("x"))).collect::<Map<_, _>>(),
        }));
        config
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        config
    };
    let fits = ok(&agent_only(117, json!({})));
    assert_eq!(fits.tables[0].columns.len(), 128);
    let error = reject(&agent_only(118, json!({})));
    assert!(error.contains(r#""target.table""#), "{error}");
    assert!(
        error.contains("need 129 columns in one table, more than the limit of 128"),
        "{error}"
    );
    // The name column counts.
    ok(&agent_only(116, json!({"name": "n"})));
    assert!(reject(&agent_only(117, json!({"name": "n"}))).contains("need 129 columns"));
    // The error names the key of the category that owns the table.
    let mut owned = agent_only(118, json!({}));
    owned["collect"]["agent"] = json!({"table": "agent_table"});
    assert!(reject(&owned).contains(r#""collect.agent.table""#));

    // Giving categories their own tables is the way out when one table is too wide.
    let full = |labels: usize, split: bool| {
        let mut collect = Map::new();
        if split {
            for category in ["disk", "net", "tcp", "cgroup", "process"] {
                collect.insert(
                    category.into(),
                    json!({"table": format!("monitor_{category}")}),
                );
            }
        }
        with(json!({
            "preset": "full", "cloud_labels": false, "collect": collect,
            "labels": (0..labels).map(|i| (format!("label{i:03}"), json!("x"))).collect::<Map<_, _>>(),
        }))
    };
    let first_failure = (0..=117).find(|labels| settings(&full(*labels, false)).is_err());
    let labels = first_failure.expect("the full preset must outgrow one table");
    assert!(
        labels > 0,
        "the full preset needs more than 128 columns before any label"
    );
    assert!(settings(&full(labels - 1, false)).is_ok());
    let split = ok(&full(labels, true));
    assert!(split.tables.len() > 1);
    assert!(split.tables.iter().all(|plan| plan.columns.len() <= 128));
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
        let dir = std::env::temp_dir().join(format!("nabedra-cli-{}", Uuid::new_v4()));
        fs::create_dir(&dir).unwrap();
        let path = dir.join("config.json");
        Self { dir, path }
    }

    fn set(&self, value: &Value) {
        fs::write(&self.path, serde_json::to_vec(value).unwrap()).unwrap();
    }

    fn bytes(&self) -> Vec<u8> {
        fs::read(&self.path).unwrap()
    }

    fn json(&self) -> Value {
        serde_json::from_slice(&self.bytes()).unwrap()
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
            .env("POD_UID", "pod-fixture")
            .env("MONITOR_CLI_TEST_TOKEN", fake_server::TOKEN)
            .env_remove("NABEDRA_TOKEN");
        command
    }

    fn run(&self, args: &[&str]) -> Output {
        self.command(args).output().unwrap()
    }

    fn succeed(&self, args: &[&str]) -> Output {
        success(self.run(args))
    }

    /// Run a command that must fail with this exit code and leave the file untouched.
    fn refuse(&self, args: &[&str], code: i32) -> String {
        let saved = self.bytes();
        let output = self.run(args);
        let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
        assert_eq!(output.status.code(), Some(code), "{args:?}: {stderr}");
        assert_eq!(self.bytes(), saved, "{args:?} changed the file");
        stderr
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

fn success(output: Output) -> Output {
    assert!(
        output.status.success(),
        "command failed ({:?}): {}",
        output.status.code(),
        String::from_utf8_lossy(&output.stderr)
    );
    output
}

fn stdout(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned()
}

/// A config for the fake server: minimal preset, so cpu, memory, pressure, system and fs.
fn base(server: &Server) -> Value {
    json!({
        "target": {"url": server.url(), "database": DATABASE, "token": "${MONITOR_CLI_TEST_TOKEN}"},
        "preset": "minimal", "host": "cli-fixture", "cloud_labels": false
    })
}

/// A config whose target accepts no connections.
fn offline() -> Value {
    json!({
        "target": {"url": "http://127.0.0.1:9", "token": "${MONITOR_CLI_TEST_TOKEN}"},
        "preset": "minimal", "host": "cli-fixture", "cloud_labels": false
    })
}

/// A server that already holds the tables this config plans, as after a first run.
fn prepared(config: &Value) -> Server {
    let server = Server::start();
    for plan in &ok(config).tables {
        server.client().ensure_table(&plan.spec()).unwrap();
    }
    server
}

// ---- metrics --------------------------------------------------------------------------

#[test]
fn metrics_lists_the_catalogue_without_a_config_or_a_token() {
    let fixture = Fixture::new();
    let output = fixture
        .command(&["metrics"])
        .env_remove("MONITOR_CLI_TEST_TOKEN")
        .output()
        .unwrap();
    let text = stdout(&success(output));
    let header = text.lines().next().unwrap();
    assert_eq!(
        header.split_whitespace().collect::<Vec<_>>(),
        ["CATEGORY", "COLUMN", "TYPE", "UNIT", "NOTE"]
    );
    for column in [
        "cpu_user_pct",
        "cpu_used_pct",
        "memory_used_pct",
        "fs_used_pct",
        "disk_device",
        "net_interface",
        "process_pid",
        "check_name",
        "agent_rows_sent",
        "cgroup_path",
    ] {
        assert!(
            text.lines()
                .any(|line| line.split_whitespace().nth(1) == Some(column)),
            "{column}\n{text}"
        );
    }
    assert!(
        !text
            .lines()
            .any(|line| line.split_whitespace().nth(1) == Some("cgroup"))
    );
    assert!(!fixture.path.exists(), "metrics must not create a config");

    let json: Vec<Value> = serde_json::from_slice(
        &success(
            fixture
                .command(&["metrics", "--json"])
                .env_remove("MONITOR_CLI_TEST_TOKEN")
                .output()
                .unwrap(),
        )
        .stdout,
    )
    .unwrap();
    let find = |column: &str| json.iter().find(|row| row["column"] == column).unwrap();
    assert_eq!(find("cpu_used_pct")["type"], "float64");
    assert_eq!(find("cpu_used_pct")["unit"], "pct");
    assert_eq!(find("cpu_used_pct")["category"], "cpu");
    assert_eq!(find("cgroup_path")["type"], "utf8");
    assert!(
        json.iter()
            .all(|row| row.get("on").is_none() && row.get("every").is_none())
    );
    // exec writes only what a config declares: it is listed, with a note that says so.
    assert!(
        json.iter().any(|row| row["category"] == "exec"
            && row["note"]
                .as_str()
                .is_some_and(|note| note.to_ascii_lowercase().contains("config"))),
        "exec is not listed with a note about the config"
    );

    let cpu: Vec<Value> =
        serde_json::from_slice(&fixture.succeed(&["metrics", "cpu", "--json"]).stdout).unwrap();
    assert!(!cpu.is_empty() && cpu.iter().all(|row| row["category"] == "cpu"));
    // A category listing leaves out the fixed and label columns.
    assert!(
        cpu.iter().all(|row| row["group"] == "metric"
            && !["id", "ts", "host"].contains(&row["column"].as_str().unwrap())),
        "{cpu:?}"
    );
    // cpu_core is always listed, with the option that writes it.
    let core = cpu.iter().find(|row| row["column"] == "cpu_core").unwrap();
    assert_eq!(core["note"], "only with per_core");
    assert_eq!(core["type"], "utf8");
    assert_eq!(
        json.iter()
            .filter(|row| row["column"] == "cpu_core")
            .count(),
        1
    );
    // The fixed columns are their own group, ahead of the categories.
    let fixed: Vec<&str> = json
        .iter()
        .filter(|row| row["group"] == "fixed")
        .map(|row| row["column"].as_str().unwrap())
        .collect();
    assert_eq!(fixed, ["id", "ts", "host", "category", "name"]);
    assert!(
        json.iter()
            .filter(|row| row["group"] == "fixed")
            .all(|row| row["category"].is_null())
    );
    assert!(
        json.iter().all(|row| row["group"] != "label"),
        "no config, no labels"
    );
    assert!(
        text.lines()
            .any(|line| line.split_whitespace().nth(1) == Some("cpu_core")
                && line.contains("only with per_core")),
        "{text}"
    );
    for column in ["id", "ts", "host", "category", "name"] {
        assert!(
            text.lines().any(|line| line.starts_with("(fixed)")
                && line.split_whitespace().nth(1) == Some(column)),
            "{column}\n{text}"
        );
    }
    let text = stdout(&fixture.succeed(&["metrics", "cpu"]));
    assert!(
        !text.contains("(fixed)") && !text.contains("(label)"),
        "{text}"
    );
    let output = fixture.run(&["metrics", "gpu"]);
    assert_eq!(output.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains(r#"unknown category "gpu""#), "{stderr}");
}

#[test]
fn metrics_shows_the_configuration_when_there_is_one() {
    let fixture = Fixture::new();
    let mut config = offline();
    config["rename"] = json!({"cpu_user_pct": "cpu_usage"});
    config["collect"] = json!({
        "cpu": {"every": "10s", "table": "monitor_cpu"}, "disk": true, "fs": false,
        "exec": {"command": ["/bin/true"], "columns": {"depth": "int64"}}
    });
    fixture.set(&config);
    // No token variable is set: inspecting the config must not need it.
    let output = fixture
        .command(&["metrics", "--json"])
        .env_remove("MONITOR_CLI_TEST_TOKEN")
        .output()
        .unwrap();
    let rows: Vec<Value> = serde_json::from_slice(&success(output).stdout).unwrap();
    let find = |column: &str| rows.iter().find(|row| row["column"] == column).unwrap();
    let user = find("cpu_user_pct");
    assert_eq!(user["on"], true);
    assert_eq!(user["every"], "10s");
    assert_eq!(user["table"], "monitor_cpu");
    assert_eq!(user["written_as"], "cpu_usage");
    let memory = find("memory_used_pct");
    assert_eq!(
        (&memory["every"], &memory["table"], &memory["written_as"]),
        (&json!("1m"), &json!("monitor"), &json!("memory_used_pct"))
    );
    assert_eq!(find("fs_used_pct")["on"], false);
    assert_eq!(find("tcp_established")["on"], false);
    assert_eq!(find("disk_device")["on"], true);
    assert_eq!(find("exec_depth")["type"], "int64");
    let text = stdout(&fixture.succeed(&["metrics", "cpu"]));
    assert!(text.lines().next().unwrap().contains("WRITTEN AS"));
    assert!(text.contains("cpu_usage"));
    assert!(
        !text.contains("(fixed)") && !text.contains("(label)"),
        "{text}"
    );
    let core = rows.iter().find(|row| row["column"] == "cpu_core").unwrap();
    assert_eq!(core["note"], "only with per_core");
}

#[test]
fn metrics_lists_fixed_and_label_columns_with_their_renames() {
    let fixture = Fixture::new();
    let mut config = offline();
    config["name"] = json!("api-eu-1");
    config["labels"] = json!({"team": "core"});
    config["rename"] = json!({"ts": "at", "team": "squad"});
    fixture.set(&config);
    let output = fixture
        .command(&["metrics", "--json"])
        .env_remove("MONITOR_CLI_TEST_TOKEN")
        .output()
        .unwrap();
    assert!(
        output.stderr.is_empty(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let rows: Vec<Value> = serde_json::from_slice(&success(output).stdout).unwrap();
    let of =
        |group: &str| -> Vec<&Value> { rows.iter().filter(|row| row["group"] == group).collect() };
    let fixed: Vec<_> = of("fixed")
        .iter()
        .map(|row| row["column"].as_str().unwrap())
        .collect();
    assert_eq!(fixed, ["id", "ts", "host", "category", "name"]);
    let find = |column: &str| rows.iter().find(|row| row["column"] == column).unwrap();
    assert_eq!(find("ts")["written_as"], "at");
    assert_eq!(find("id")["written_as"], "id");
    assert_eq!(find("name")["written_as"], "name");
    let labels = of("label");
    assert_eq!(labels.len(), 1, "{labels:?}");
    assert_eq!(labels[0]["column"], "team");
    assert_eq!(labels[0]["written_as"], "squad");
    assert_eq!(labels[0]["type"], "utf8");

    let text = stdout(&fixture.succeed(&["metrics"]));
    assert!(
        text.lines().any(|line| line.starts_with("(label)")
            && line.contains("team")
            && line.contains("squad")),
        "{text}"
    );
    assert!(
        text.lines()
            .any(|line| line.starts_with("(fixed)") && line.contains("ts") && line.contains("at")),
        "{text}"
    );
    let rows: Vec<Value> =
        serde_json::from_slice(&fixture.succeed(&["metrics", "memory", "--json"]).stdout).unwrap();
    assert!(!rows.is_empty() && rows.iter().all(|row| row["group"] == "metric"));
}

#[test]
fn metrics_with_an_invalid_config_shows_the_catalogue_and_one_warning() {
    for broken in [
        format!(r#"{{"flush": "{SECRET}"}}"#),
        format!(r#"{{"target": {{"url": "http://127.0.0.1:9", "token": "{SECRET}" "x"}}}}"#),
        format!(
            r#"{{"target": {{"url": "http://127.0.0.1:9", "token": "{SECRET}"}}, "every": "banana"}}"#
        ),
    ] {
        let fixture = Fixture::new();
        fs::write(&fixture.path, &broken).unwrap();
        let saved = fixture.bytes();

        let output = fixture.run(&["metrics", "--json"]);
        assert_eq!(output.status.code(), Some(0), "{broken}");
        let rows: Vec<Value> = serde_json::from_slice(&output.stdout).unwrap_or_else(|failure| {
            panic!("stdout is not JSON ({failure}): {}", stdout(&output))
        });
        assert!(rows.iter().any(|row| row["column"] == "cpu_user_pct"));
        assert!(
            rows.iter().all(|row| row.get("on").is_none()),
            "the catalogue only"
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(stderr.lines().count(), 1, "{stderr}");
        assert!(stderr.contains("warning:"), "{stderr}");
        assert!(!stderr.contains(SECRET) && !stdout(&output).contains(SECRET));

        let output = fixture.run(&["metrics"]);
        assert_eq!(output.status.code(), Some(0));
        let text = stdout(&output);
        assert_eq!(
            text.lines()
                .next()
                .unwrap()
                .split_whitespace()
                .collect::<Vec<_>>(),
            ["CATEGORY", "COLUMN", "TYPE", "UNIT", "NOTE"]
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(stderr.lines().count(), 1, "{stderr}");
        assert!(stderr.contains("warning:") && !stderr.contains(SECRET));
        assert!(!text.contains(SECRET));

        let output = fixture.run(&["metrics", "cpu", "--json"]);
        assert_eq!(output.status.code(), Some(0));
        let rows: Vec<Value> = serde_json::from_slice(&output.stdout).unwrap();
        assert!(rows.iter().all(|row| row["category"] == "cpu"));
        assert_eq!(fixture.bytes(), saved, "metrics changed the file");
    }
}

// ---- enable / disable / every / rename ------------------------------------------------

#[test]
fn enable_and_disable_write_the_collect_block_and_prepare_the_table() {
    let fixture = Fixture::new();
    let server = prepared(&offline());
    let config = base(&server);
    fixture.set(&config);

    let output = fixture.succeed(&["enable", "tcp"]);
    assert_eq!(fixture.json()["collect"]["tcp"], true);
    assert!(
        stdout(&output).contains("Table monitor is ready"),
        "{}",
        stdout(&output)
    );
    // The server table gained the tcp columns, as nullable ones.
    {
        let state = server.lock();
        let table = state.by_name("monitor");
        assert_eq!(table.schema["tcp_established"], "int64");
        assert!(table.nullable.contains("tcp_established"));
    }

    fixture.succeed(&[
        "enable",
        "process",
        "--top",
        "5",
        "--every",
        "30s",
        "--table",
        "monitor_processes",
    ]);
    assert_eq!(
        fixture.json()["collect"]["process"],
        json!({"every": "30s", "table": "monitor_processes", "top": 5})
    );
    assert!(server.lock().has_table("monitor_processes"));
    // Enabling an enabled category with options keeps them.
    fixture.succeed(&["enable", "process"]);
    assert_eq!(fixture.json()["collect"]["process"]["top"], 5);

    fixture.succeed(&["disable", "tcp"]);
    fixture.succeed(&["disable", "memory"]);
    let saved = fixture.json();
    assert_eq!(saved["collect"]["tcp"], false);
    assert_eq!(saved["collect"]["memory"], false);
    assert_eq!(saved["preset"], "minimal", "other keys stay as they were");
    assert_eq!(saved["host"], "cli-fixture");

    let stderr = fixture.refuse(&["enable", "cpu", "--top", "3"], 2);
    assert!(stderr.contains("--top applies only to process"), "{stderr}");
    let stderr = fixture.refuse(&["enable", "gpu"], 2);
    assert!(stderr.contains(r#"unknown category "gpu""#));
    fixture.refuse(&["disable", "gpu"], 2);
    fixture.refuse(&["enable", "cpu", "--every", "soon"], 2);
    fixture.refuse(&["enable", "cpu", "--table", "bad-name"], 2);
    fixture.refuse(&["enable", "process", "--top", "0"], 2);
}

#[test]
fn every_sets_the_default_clock_and_never_rewrites_category_blocks() {
    let fixture = Fixture::new();
    let mut config = offline();
    config["collect"] =
        json!({"cpu": {"every": "10s", "per_core": true}, "disk": false, "tcp": true});
    fixture.set(&config);

    fixture.succeed(&["every", "30s"]);
    let saved = fixture.json();
    assert_eq!(saved["every"], "30s");
    assert_eq!(
        saved["collect"], config["collect"],
        "default clock changed the category blocks"
    );

    fixture.succeed(&["every", "cpu", "5s"]);
    let saved = fixture.json();
    assert_eq!(saved["every"], "30s");
    assert_eq!(
        saved["collect"]["cpu"],
        json!({"every": "5s", "per_core": true})
    );
    assert_eq!(saved["collect"]["disk"], false);
    assert_eq!(saved["collect"]["tcp"], true);

    // A category the preset turns on has no block yet: it gets one.
    fixture.succeed(&["every", "memory", "2m"]);
    assert_eq!(fixture.json()["collect"]["memory"], json!({"every": "2m"}));

    fixture.succeed(&["every", "1h"]);
    assert_eq!(fixture.json()["every"], "1h");
    assert_eq!(fixture.json()["collect"]["cpu"]["every"], "5s");

    let stderr = fixture.refuse(&["every", "disk", "5s"], 2);
    assert!(stderr.contains("category disk is off"), "{stderr}");
    fixture.refuse(&["every", "gpu", "5s"], 2);
    fixture.refuse(&["every", "cpu", "0s"], 2);
    fixture.refuse(&["every", "cpu", "abc"], 2);
    fixture.refuse(&["every", "banana"], 2);
    fixture.refuse(&["every", "366d"], 2);
    fixture.refuse(&["every", "cpu", "5s", "6s"], 2);
}

#[test]
fn rename_and_renaming_back() {
    let fixture = Fixture::new();
    let server = prepared(&offline());
    fixture.set(&base(&server));

    fixture.succeed(&["rename", "cpu_user_pct", "cpu_usage"]);
    assert_eq!(
        fixture.json()["rename"],
        json!({"cpu_user_pct": "cpu_usage"})
    );
    {
        let state = server.lock();
        assert_eq!(state.by_name("monitor").schema["cpu_usage"], "float64");
    }
    // The current name works as well as the default one.
    fixture.succeed(&["rename", "cpu_usage", "cpu_load"]);
    assert_eq!(
        fixture.json()["rename"],
        json!({"cpu_user_pct": "cpu_load"})
    );
    // Renaming back to the default removes the entry, whichever name is given.
    fixture.succeed(&["rename", "cpu_load", "cpu_user_pct"]);
    fixture.succeed(&["rename", "cpu_user_pct", "cpu_user_pct"]);
    assert!(fixture.json().get("rename").is_none(), "{}", fixture.json());

    let stderr = fixture.refuse(&["rename", "nope", "x"], 2);
    assert!(stderr.contains(r#""nope" is not a column"#), "{stderr}");
    let stderr = fixture.refuse(&["rename", "cpu_user_pct", "bad-name"], 2);
    assert!(
        stderr.contains(r#""rename.cpu_user_pct" must be a column name"#),
        "{stderr}"
    );
    let stderr = fixture.refuse(&["rename", "cpu_user_pct", "memory_used_pct"], 2);
    assert!(stderr.contains("same name"), "{stderr}");
    fixture.refuse(&["rename", "cpu_user_pct", "host"], 2);
    // A required column cannot be renamed on a live table: the old column would stay and
    // every row would lack it.
    let stderr = fixture.refuse(&["rename", "ts", "at"], 1);
    assert!(
        stderr.contains(r#"column "ts" is not nullable"#),
        "{stderr}"
    );
    assert!(
        stderr.contains("The configuration was not changed"),
        "{stderr}"
    );
}

#[test]
fn a_change_the_table_cannot_take_is_refused_and_leaves_the_file_and_table_alone() {
    type Setup = fn(&mut State);
    let cases: [(&str, Setup, &[&str], &str); 5] = [
        (
            "type mismatch",
            |s| s.add_column("monitor", "tcp_established", "utf8", true),
            &["enable", "tcp"],
            r#"column "tcp_established" is utf8, but the monitor writes int64"#,
        ),
        (
            "required column",
            |s| s.add_column("monitor", "legacy", "int64", false),
            &["enable", "tcp"],
            r#"column "legacy" is not nullable"#,
        ),
        (
            "no room",
            |s| {
                for index in 0..(128 - s.by_name("monitor").schema.len()) {
                    s.add_column("monitor", &format!("filler{index:03}"), "utf8", true);
                }
            },
            &["rename", "cpu_user_pct", "cpu_usage"],
            "NO ROOM",
        ),
        (
            "wrong key",
            |s| {
                s.drop_table("monitor");
                s.add_table("monitor", "ts", &[("id", "utf8"), ("ts", "int64")], &["id"]);
            },
            &["enable", "tcp"],
            r#"its primary key is the int64 column "ts", but the monitor needs the utf8 column "id""#,
        ),
        (
            "moved to a table that conflicts",
            |s| {
                s.add_table(
                    "elsewhere",
                    "id",
                    &[("id", "utf8"), ("cpu_user_pct", "bool")],
                    &["cpu_user_pct"],
                );
            },
            &["enable", "cpu", "--table", "elsewhere"],
            r#"column "cpu_user_pct" is bool, but the monitor writes float64"#,
        ),
    ];
    for (case, setup, args, message) in cases {
        let fixture = Fixture::new();
        let server = prepared(&offline());
        fixture.set(&base(&server));
        setup(&mut server.lock());
        let snapshot: Vec<_> = {
            let state = server.lock();
            let mut tables: Vec<_> = state
                .tables
                .values()
                .map(|t| (t.name.clone(), t.descriptor()))
                .collect();
            tables.sort_by(|a, b| a.0.cmp(&b.0));
            tables
        };
        let skip = server.requests();
        let stderr = fixture.refuse(args, 1);
        if message == "NO ROOM" {
            assert_no_room(&stderr, "monitor", 1, 0);
        } else {
            assert!(stderr.contains(message), "{case}: {stderr}");
        }
        assert!(
            stderr.contains("The configuration was not changed"),
            "{case}: {stderr}"
        );
        let state = server.lock();
        assert_eq!(state.count("table.add_column"), 0, "{case}");
        let mut after: Vec<_> = state
            .tables
            .values()
            .map(|t| (t.name.clone(), t.descriptor()))
            .collect();
        after.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(
            after, snapshot,
            "{case}: the refused change altered a table"
        );
        assert!(
            state.requests.len() > skip,
            "{case}: the table was never checked"
        );
    }
}

#[test]
fn a_change_that_adds_no_column_does_not_touch_the_table() {
    let fixture = Fixture::new();
    let server = prepared(&offline());
    let mut config = base(&server);
    config["target"]["url"] = json!(server.url());
    fixture.set(&config);
    // The table has a column of the wrong type, but `every` writes the same columns.
    server
        .lock()
        .add_column("monitor", "tcp_established", "utf8", true);
    let skip = server.requests();
    fixture.succeed(&["every", "30s"]);
    fixture.succeed(&["every", "cpu", "10s"]);
    assert_eq!(server.requests(), skip);
}

#[test]
fn an_unreachable_target_warns_and_applies_the_change() {
    let fixture = Fixture::new();
    fixture.set(&offline());
    let output = fixture.succeed(&["enable", "tcp"]);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("warning: could not prepare table monitor"),
        "{stderr}"
    );
    assert!(stderr.contains("reports problems in status"), "{stderr}");
    assert_eq!(fixture.json()["collect"]["tcp"], true);
    fixture.succeed(&["rename", "cpu_user_pct", "cpu_usage"]);
    assert_eq!(fixture.json()["rename"]["cpu_user_pct"], "cpu_usage");
}

// ---- target ---------------------------------------------------------------------------

#[test]
fn target_without_flags_prints_the_url_database_and_table() {
    let fixture = Fixture::new();
    let mut config = offline();
    fixture.set(&config);
    let shown: Value = serde_json::from_slice(&fixture.succeed(&["target"]).stdout).unwrap();
    assert_eq!(
        shown,
        json!({"url": "http://127.0.0.1:9", "database": null, "table": "monitor"})
    );
    config["target"]["database"] = json!("analytics");
    config["target"]["table"] = json!("hosts");
    fixture.set(&config);
    let saved = fixture.bytes();
    // No token is needed to look.
    let output = fixture
        .command(&["target"])
        .env_remove("MONITOR_CLI_TEST_TOKEN")
        .output()
        .unwrap();
    let shown: Value = serde_json::from_slice(&success(output).stdout).unwrap();
    assert_eq!(
        shown,
        json!({"url": "http://127.0.0.1:9", "database": "analytics", "table": "hosts"})
    );
    assert_eq!(fixture.bytes(), saved);
    assert!(!stdout(&fixture.succeed(&["target"])).contains("integration"));
}

#[test]
fn target_changes_only_what_is_given_and_checks_the_new_target_first() {
    let fixture = Fixture::new();
    let server = Server::start();
    fixture.set(&base(&server));

    fixture.succeed(&["target", "--table", "hosts"]);
    let saved = fixture.json();
    assert_eq!(saved["target"]["table"], "hosts");
    assert_eq!(saved["target"]["url"], server.url());
    assert_eq!(
        saved["target"]["token"], "${MONITOR_CLI_TEST_TOKEN}",
        "the stored token is kept"
    );
    assert_eq!(saved["target"]["database"], DATABASE);
    {
        let state = server.lock();
        assert!(state.has_table("hosts"));
        assert_eq!(state.names.len(), 1, "the write probe left a table behind");
        assert!(state.count("table.drop") >= 1);
    }

    // NABEDRA_TOKEN does not change the stored token: only --token does.
    fixture
        .command(&["target", "--table", "hosts2"])
        .env("NABEDRA_TOKEN", fake_server::TOKEN)
        .output()
        .map(success)
        .unwrap();
    assert_eq!(fixture.json()["target"]["table"], "hosts2");
    assert_eq!(
        fixture.json()["target"]["token"],
        "${MONITOR_CLI_TEST_TOKEN}"
    );

    // --token replaces the credential; it is redacted when shown.
    fixture.succeed(&["target", "--token", fake_server::TOKEN]);
    assert_eq!(fixture.json()["target"]["token"], fake_server::TOKEN);
    let shown = stdout(&fixture.succeed(&["config", "show"]));
    assert!(shown.contains("<redacted>"), "{shown}");
    let shown: Value = serde_json::from_str(&shown).unwrap();
    assert_eq!(shown["target"]["token"], "<redacted>");

    fixture.succeed(&["target", "--drop-buffer"]);
    assert!(Uuid::parse_str(fixture.json()["buffer"]["epoch"].as_str().unwrap()).is_ok());

    // A target that does not accept the write probe changes nothing.
    fixture.refuse(&["target", "--url", "http://127.0.0.1:9"], 1);
    fixture.refuse(&["target", "--database", "another"], 1);
    fixture.refuse(&["target", "--token", "wrong"], 1);
    fixture.refuse(&["target", "--table", "bad-name"], 2);
    fixture.refuse(&["target", "--ca-file", "/nonexistent/ca.pem"], 2);
}

/// A token no other value in these tests contains. The fake server is told to accept it.
const PLANTED: &str = "planted-token-3b7e91c4d2";

/// A fake server that accepts only the planted token.
fn guarded_server() -> Server {
    let server = Server::start();
    server.lock().token = PLANTED.into();
    server
}

/// Nothing the command printed holds a planted secret.
fn assert_private(output: &Output, secrets: &[&str]) {
    let (out, err) = (stdout(output), String::from_utf8_lossy(&output.stderr));
    for secret in secrets {
        assert!(!out.contains(secret), "stdout shows a secret: {out}");
        assert!(!err.contains(secret), "stderr shows a secret: {err}");
    }
}

#[test]
fn target_keeps_a_stored_token_when_only_the_environment_has_one() {
    use std::os::unix::fs::PermissionsExt;
    const ENVIRONMENT: &str = "environment-token-5d0a77e1";
    let server = guarded_server();
    let token_file = {
        let dir = std::env::temp_dir().join(format!("nabedra-cli-token-{}", Uuid::new_v4()));
        fs::create_dir(&dir).unwrap();
        let path = dir.join("token");
        fs::write(&path, format!("{PLANTED}\n")).unwrap();
        path
    };
    let url = server.url();
    let stored: [(&str, Value); 3] = [
        ("a literal token", json!({"token": PLANTED})),
        (
            "a token file",
            json!({"token_file": token_file.to_str().unwrap()}),
        ),
        (
            "another reference",
            json!({"token": "${MONITOR_OTHER_TOKEN}"}),
        ),
    ];
    for (case, credential) in stored {
        let fixture = Fixture::new();
        let mut config = json!({
            "target": {"url": url, "database": DATABASE},
            "preset": "minimal", "host": "cli-fixture", "cloud_labels": false
        });
        config["target"]
            .as_object_mut()
            .unwrap()
            .extend(credential.as_object().unwrap().clone());
        fixture.set(&config);
        let output = fixture
            .command(&["target", "--table", "hosts"])
            .env("NABEDRA_TOKEN", ENVIRONMENT)
            .env("MONITOR_OTHER_TOKEN", PLANTED)
            .output()
            .unwrap();
        let output = success(output);
        assert_private(&output, &[PLANTED, ENVIRONMENT]);
        let mut saved = fixture.json();
        assert_eq!(saved["target"]["table"], "hosts", "{case}");
        saved["target"].as_object_mut().unwrap().remove("table");
        assert_eq!(saved["target"], config["target"], "{case}");
        assert!(
            !String::from_utf8_lossy(&fixture.bytes()).contains(ENVIRONMENT),
            "{case}: the environment token was stored"
        );
        assert!(server.lock().has_table("hosts"), "{case}");
    }
    let _ = fs::remove_dir_all(token_file.parent().unwrap());

    // --token on a plain file writes the value, private to the owner, and wins over the
    // environment.
    let fixture = Fixture::new();
    let mut config = base(&server);
    config["target"]["token"] = json!("${MONITOR_OTHER_TOKEN}");
    config["target"]["credential_id"] = json!(Uuid::new_v4().to_string());
    fixture.set(&config);
    let output = fixture
        .command(&["target", "--token", PLANTED])
        .env("NABEDRA_TOKEN", ENVIRONMENT)
        .output()
        .unwrap();
    let output = success(output);
    assert_private(&output, &[PLANTED, ENVIRONMENT]);
    let saved = fixture.json();
    assert_eq!(saved["target"]["token"], PLANTED);
    assert!(saved["target"].get("token_file").is_none());
    assert!(saved["target"].get("credential_id").is_none());
    assert_eq!(
        fs::metadata(&fixture.path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    let shown = fixture.succeed(&["config", "show"]);
    assert_private(&shown, &[PLANTED]);

    // A wrong --token is refused without echoing it, and the file stays as it was.
    let saved = fixture.bytes();
    let output = fixture.run(&["target", "--token", ENVIRONMENT]);
    assert_eq!(output.status.code(), Some(1));
    assert_private(&output, &[PLANTED, ENVIRONMENT]);
    assert_eq!(fixture.bytes(), saved);
}

#[test]
fn target_fails_without_changing_anything_when_the_stored_token_is_unavailable() {
    let fixture = Fixture::new();
    let server = guarded_server();
    let mut config = base(&server);
    config["target"]["token"] = json!("${MONITOR_UNSET_TOKEN_VARIABLE}");
    fixture.set(&config);
    let output = fixture.run(&["target", "--table", "hosts"]);
    assert!(!output.status.success());
    assert_private(&output, &[PLANTED]);
    assert_eq!(fixture.json(), config);
    assert_eq!(server.requests(), 0);
}

#[test]
fn no_command_has_a_token_file_flag_and_the_removed_commands_are_gone() {
    let fixture = Fixture::new();
    fixture.set(&offline());
    for args in [
        vec![
            "init",
            "--url",
            "http://127.0.0.1:9",
            "--token-file",
            "token",
        ],
        vec!["target", "--token-file", "token"],
        vec![
            "init",
            "--token",
            "t",
            "--url",
            "http://127.0.0.1:9",
            "--shard",
            "day",
        ],
    ] {
        let stderr = fixture.refuse(&args, 2);
        assert!(stderr.contains("unexpected argument"), "{args:?}: {stderr}");
    }
    for removed in [
        vec!["install", "--url", "http://127.0.0.1:9"],
        vec!["collect", "cpu"],
        vec!["cadence", "--flush", "2s"],
        vec!["columns", "cpu", "--rename", "user_pct=u"],
        vec!["tables"],
        vec!["target", "set", "http://127.0.0.1:9"],
    ] {
        let stderr = fixture.refuse(&removed, 2);
        assert!(
            stderr.contains("unrecognized subcommand") || stderr.contains("unexpected argument"),
            "{removed:?}: {stderr}"
        );
    }
}

#[test]
fn help_and_messages_use_category_metric_and_column() {
    let fixture = Fixture::new();
    fixture.set(&offline());
    let mut text = String::new();
    for args in [
        vec!["--help"],
        vec!["init", "--help"],
        vec!["start", "--help"],
        vec!["stop", "--help"],
        vec!["status", "--help"],
        vec!["uninstall", "--help"],
        vec!["target", "--help"],
        vec!["metrics", "--help"],
        vec!["enable", "--help"],
        vec!["disable", "--help"],
        vec!["every", "--help"],
        vec!["rename", "--help"],
        vec!["config", "--help"],
        vec!["config", "show", "--help"],
        vec!["config", "edit", "--help"],
        vec!["config", "validate", "--help"],
        vec!["config", "apply", "--help"],
        vec!["test", "--help"],
        vec!["doctor", "--help"],
        vec!["run", "--help"],
    ] {
        let output = fixture.succeed(&args);
        text.push_str(&stdout(&output));
    }
    let stderr = fixture.refuse(&["enable", "gpu"], 2);
    text.push_str(&stderr);
    text.push_str(&stdout(&fixture.succeed(&["metrics", "cpu"])));
    let words: BTreeSet<String> = text
        .split(|c: char| !c.is_ascii_alphanumeric())
        .map(str::to_ascii_lowercase)
        .collect();
    for banned in [
        "collector",
        "collectors",
        "source",
        "sources",
        "field",
        "fields",
        "shard",
        "shards",
        "flush",
        "aggregate",
        "cadence",
        "retention",
    ] {
        assert!(!words.contains(banned), "help or output says \"{banned}\"");
    }
    assert!(!words.contains("token-file") && !text.contains("--token-file"));
    assert!(text.contains("category"));
}

// ---- config ---------------------------------------------------------------------------

#[test]
fn config_validate_checks_a_file_without_applying_it() {
    let fixture = Fixture::new();
    fixture.set(&offline());
    let saved = fixture.bytes();
    let other = fixture.dir.join("other.json");
    let mut config = offline();
    config["collect"] = json!({"cpu": {"every": "5s"}});
    fs::write(&other, serde_json::to_vec(&config).unwrap()).unwrap();
    let output = fixture.succeed(&["config", "validate", other.to_str().unwrap()]);
    assert!(stdout(&output).contains("Configuration is valid"));
    assert_eq!(fixture.bytes(), saved);

    // A broken file is rejected with the key path, never with a value.
    for (patch, key) in [
        (json!({"flush": "1s"}), r#"unknown key "flush" (top level)"#),
        (json!({"every": SECRET}), r#""every""#),
        (
            json!({"collect": {"cpu": {"aggregate": SECRET}}}),
            r#"unknown key "aggregate" in "collect.cpu""#,
        ),
        (
            json!({"rename": {"cpu_user_pct": SECRET}}),
            r#""rename.cpu_user_pct""#,
        ),
        (
            json!({"collect": {"cpu": {"every": SECRET}}}),
            r#""collect.cpu.every""#,
        ),
    ] {
        let mut broken = offline();
        broken
            .as_object_mut()
            .unwrap()
            .extend(patch.as_object().unwrap().clone());
        fs::write(&other, serde_json::to_vec(&broken).unwrap()).unwrap();
        let output = fixture.run(&["config", "validate", other.to_str().unwrap()]);
        assert_eq!(output.status.code(), Some(2));
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains("config.json") || stderr.contains("other.json"));
        assert!(stderr.contains(key), "{key}: {stderr}");
        assert!(
            !stderr.contains(SECRET) && !stdout(&output).contains(SECRET),
            "{stderr}"
        );
    }
    fs::write(
        &other,
        format!(r#"{{"target": {{"token": "{SECRET}" "x"}}}}"#),
    )
    .unwrap();
    let output = fixture.run(&["config", "validate", other.to_str().unwrap()]);
    assert_eq!(output.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("invalid JSON at line 1, column"),
        "{stderr}"
    );
    assert!(!stderr.contains(SECRET));
    assert_eq!(fixture.bytes(), saved);
}

#[test]
fn config_show_redacts_the_token() {
    let fixture = Fixture::new();
    let mut config = offline();
    config["target"]["token"] = json!("redacted-inline-token");
    config["every"] = json!("30s");
    fixture.set(&config);
    let shown = stdout(&fixture.succeed(&["config", "show"]));
    assert!(!shown.contains("redacted-inline-token"));
    let shown: Value = serde_json::from_str(&shown).unwrap();
    assert_eq!(shown["target"]["token"], "<redacted>");
    assert_eq!(shown["every"], "30s");
    assert_eq!(shown["preset"], "minimal");
}

#[test]
fn applying_a_config_resolves_relative_credentials_and_keeps_token_values_private() {
    let fixture = Fixture::new();
    fixture.set(&offline());
    let mut replacement = offline();
    replacement["target"] = json!({"url": "http://127.0.0.1:9", "token_file": "token"});
    let nested = fixture.dir.join("nested");
    fs::create_dir(&nested).unwrap();
    fs::write(nested.join("token"), "private-test-token\n").unwrap();
    let replacement_path = nested.join("next.json");
    fs::write(&replacement_path, serde_json::to_vec(&replacement).unwrap()).unwrap();

    fixture.succeed(&["config", "apply", replacement_path.to_str().unwrap()]);
    fs::remove_file(replacement_path).unwrap();
    let shown = fixture.succeed(&["config", "show"]);
    let show: Value = serde_json::from_slice(&shown.stdout).unwrap();
    assert_eq!(
        show["target"]["token_file"],
        nested
            .join("token")
            .canonicalize()
            .unwrap()
            .to_str()
            .unwrap()
    );
    assert!(!stdout(&shown).contains("private-test-token"));
    fixture.succeed(&["config", "validate", fixture.path.to_str().unwrap()]);
}

#[test]
fn applying_a_config_prepares_its_tables_or_is_refused_without_a_change() {
    let fixture = Fixture::new();
    let server = Server::start();
    fixture.set(&base(&server));
    let mut next = base(&server);
    next["collect"] = json!({"cpu": {"table": "monitor_cpu", "every": "10s"}});
    let file = fixture.dir.join("next.json");
    fs::write(&file, serde_json::to_vec(&next).unwrap()).unwrap();

    let output = fixture.succeed(&["config", "apply", file.to_str().unwrap()]);
    assert!(
        stdout(&output).contains("Table monitor_cpu is ready"),
        "{}",
        stdout(&output)
    );
    assert_eq!(fixture.json()["collect"]["cpu"]["table"], "monitor_cpu");
    assert!(server.lock().has_table("monitor_cpu"));

    // A file that cannot be validated, or whose table conflicts, changes nothing.
    let mut broken = next.clone();
    broken["interval"] = json!("1m");
    fs::write(&file, serde_json::to_vec(&broken).unwrap()).unwrap();
    let stderr = fixture.refuse(&["config", "apply", file.to_str().unwrap()], 2);
    assert!(stderr.contains(r#"unknown key "interval""#), "{stderr}");

    server.lock().add_table(
        "elsewhere",
        "id",
        &[("id", "utf8"), ("memory_used_pct", "bool")],
        &["memory_used_pct"],
    );
    let mut conflicting = next.clone();
    conflicting["collect"]["memory"] = json!({"table": "elsewhere"});
    fs::write(&file, serde_json::to_vec(&conflicting).unwrap()).unwrap();
    let stderr = fixture.refuse(&["config", "apply", file.to_str().unwrap()], 1);
    assert!(
        stderr.contains(r#"column "memory_used_pct" is bool"#),
        "{stderr}"
    );
    assert!(stderr.contains("The configuration was not changed"));
}

// ---- size limit -----------------------------------------------------------------------

fn fs_only_with_excludes(count: usize, filler: usize) -> Value {
    let mut config = offline();
    config["collect"] = json!({
        "cpu": false, "memory": false, "pressure": false, "system": false,
        "fs": {"exclude": (0..count).map(|i| format!("p{i:05}{}", "x".repeat(filler))).collect::<Vec<_>>()}
    });
    config
}

#[test]
fn an_edit_keeps_a_large_config_readable_and_refuses_one_that_would_exceed_the_limit() {
    let fixture = Fixture::new();
    let max = config::MAX_CONFIG_BYTES as usize;
    let mut config = fs_only_with_excludes((max - 1_000) / 103, 94);
    assert!(serde_json::to_vec(&config).unwrap().len() <= max);
    assert!(
        serde_json::to_vec_pretty(&config).unwrap().len() > max,
        "the test needs a file that only fits compact"
    );
    fixture.set(&config);
    fixture.succeed(&["config", "validate", fixture.path.to_str().unwrap()]);
    fixture.succeed(&["every", "2s"]);
    let saved = fixture.json();
    assert_eq!(saved["every"], "2s");
    assert_eq!(saved["collect"], config["collect"]);
    assert!(fixture.bytes().len() <= max);
    fixture.succeed(&["config", "validate", fixture.path.to_str().unwrap()]);

    // A file of exactly the limit loads, but an edit that adds a key cannot be saved.
    let exclude = config["collect"]["fs"]["exclude"].as_array_mut().unwrap();
    exclude.push(json!(""));
    let deficit = max - serde_json::to_vec(&config).unwrap().len();
    *config["collect"]["fs"]["exclude"]
        .as_array_mut()
        .unwrap()
        .last_mut()
        .unwrap() = json!("x".repeat(deficit));
    fixture.set(&config);
    let original = fixture.bytes();
    assert_eq!(original.len(), max);
    fixture.succeed(&["config", "validate", fixture.path.to_str().unwrap()]);
    let stderr = fixture.refuse(&["every", "2s"], 1);
    assert!(
        stderr.contains("serialized config exceeds size limit"),
        "{stderr}"
    );
    let stderr = fixture.refuse(&["enable", "tcp"], 1);
    assert!(
        stderr.contains("serialized config exceeds size limit") || stderr.contains("warning"),
        "{stderr}"
    );
    assert_eq!(fixture.bytes(), original);

    // One byte over the limit is not read at all.
    let mut longer = original.clone();
    longer.push(b'\n');
    fs::write(&fixture.path, &longer).unwrap();
    let stderr = fixture.refuse(&["config", "validate", fixture.path.to_str().unwrap()], 2);
    assert!(stderr.contains("file exceeds size limit"), "{stderr}");
    fixture.refuse(&["every", "1m"], 2);
}

// ---- test, doctor ---------------------------------------------------------------------

fn sample_config(patch: Value) -> Value {
    let mut config = offline();
    config["collect"] = json!({"memory": false, "pressure": false, "system": false, "fs": false});
    config
        .as_object_mut()
        .unwrap()
        .extend(patch.as_object().unwrap().clone());
    config
}

fn batches(output: &Output) -> Vec<Value> {
    serde_json::from_slice(&output.stdout).unwrap()
}

#[test]
fn test_prints_one_row_per_category_with_only_that_categorys_columns() {
    let fixture = Fixture::new();
    let mut config = offline();
    config["collect"] = json!({"pressure": false, "fs": false});
    fixture.set(&config);
    let tables = batches(&fixture.succeed(&["test"]));
    assert_eq!(tables.len(), 1);
    assert_eq!(tables[0]["table"], "monitor");
    let rows = tables[0]["rows"].as_array().unwrap();
    let categories: Vec<_> = rows
        .iter()
        .map(|row| row["category"].as_str().unwrap())
        .collect();
    assert_eq!(categories, ["cpu", "memory", "system"]);
    let ts = rows[0]["ts"].as_i64().unwrap();
    for row in rows {
        let category = row["category"].as_str().unwrap();
        assert_eq!(row["ts"].as_i64(), Some(ts), "rows of one tick share a ts");
        assert_eq!(row["host"], "cli-fixture");
        assert!(
            row.get("name").is_none(),
            "name is omitted when not configured"
        );
        for (column, value) in row.as_object().unwrap() {
            assert!(!value.is_null(), "{column} is null");
            assert!(
                ["id", "ts", "host", "category"].contains(&column.as_str())
                    || column.starts_with(&format!("{category}_")),
                "{category} row carries {column}"
            );
        }
    }
    assert!(rows[0]["cpu_used_pct"].is_f64());
    assert!(rows[0]["cpu_user_pct"].is_f64());
    assert!(rows[1]["memory_used_pct"].is_f64());
    let ids: BTreeSet<_> = rows.iter().map(|row| row["id"].as_str().unwrap()).collect();
    assert_eq!(ids.len(), 3);
    for id in ids {
        let parts: Vec<_> = id.splitn(3, '-').collect();
        assert_eq!(parts[0], format!("{ts:013}"));
        assert_eq!(parts[1].len(), 8);
        assert!(parts[2].parse::<u128>().is_ok());
    }
}

#[test]
fn test_applies_name_labels_and_renames_and_splits_tables() {
    let fixture = Fixture::new();
    let mut config = sample_config(json!({
        "name": "api-eu-1", "labels": {"team": "core"},
        "rename": {"cpu_user_pct": "cpu_usage", "ts": "at", "name": "monitor_name"},
    }));
    config["collect"]["memory"] = json!({"table": "monitor_memory"});
    fixture.set(&config);
    let tables = batches(&fixture.succeed(&["test"]));
    let find = |name: &str| tables.iter().find(|table| table["table"] == name).unwrap();
    let cpu = &find("monitor")["rows"][0];
    assert_eq!(cpu["monitor_name"], "api-eu-1");
    assert_eq!(cpu["team"], "core");
    assert!(cpu["cpu_usage"].is_f64() && cpu.get("cpu_user_pct").is_none());
    assert!(cpu["at"].is_i64() && cpu.get("ts").is_none());
    let memory = &find("monitor_memory")["rows"][0];
    assert_eq!(memory["category"], "memory");
    assert_eq!(memory["team"], "core");
    assert!(memory.get("cpu_usage").is_none());
    assert_eq!(tables.len(), 2);
}

#[test]
fn doctor_reports_each_table_and_the_tested_version() {
    let fixture = Fixture::new();
    let server = Server::start();
    fixture.set(&base(&server));
    let doctor = |fixture: &Fixture| fixture.run(&["doctor"]);

    let output = success(doctor(&fixture));
    let text = stdout(&output);
    // The database 0.5.1 reports no version, so doctor says nothing about one.
    assert!(!text.to_ascii_lowercase().contains("version"), "{text}");
    assert!(!text.contains("server_version"), "{text}");
    assert!(!text.contains("did not report"), "{text}");
    let line = text
        .lines()
        .find(|line| line.trim_start().starts_with("monitor "))
        .unwrap();
    assert!(line.contains("will be created"), "{text}");
    let estimate: u64 = line.split_whitespace().last().unwrap().parse().unwrap();
    assert!(
        estimate >= 5 * 1440 && estimate.is_multiple_of(1440),
        "{estimate}"
    );
    assert!(
        server.lock().names.is_empty(),
        "doctor must not create the table"
    );

    // An existing table: columns that would be added, and free slots.
    server.lock().add_table(
        "monitor",
        "id",
        &[
            ("id", "utf8"),
            ("ts", "int64"),
            ("host", "utf8"),
            ("category", "utf8"),
            ("cpu_user_pct", "float64"),
        ],
        &["cpu_user_pct"],
    );
    let text = stdout(&success(doctor(&fixture)));
    assert!(text.contains("exists"), "{text}");
    assert!(
        text.contains("columns to add:") && text.contains("memory_used_pct"),
        "{text}"
    );
    assert!(!text.contains("cpu_user_pct,") && !text.contains(", cpu_user_pct"));
    assert_eq!(server.count("table.add_column"), 0);

    // A table that cannot hold the rows fails the check with the reason.
    server
        .lock()
        .add_column("monitor", "cpu_idle_pct", "utf8", true);
    let output = doctor(&fixture);
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains(r#"column "cpu_idle_pct" is utf8"#));
    assert!(stdout(&output).contains("conflict"));
    server
        .lock()
        .by_name_mut("monitor")
        .schema
        .insert("cpu_idle_pct".into(), "float64".into());

    for (version, message) in [
        ("0.5.1", "Server version 0.5.1"),
        ("0.4.0", "outside the 0.5.1 compatibility target"),
    ] {
        server.lock().version_header = Some(version.into());
        let text = stdout(&success(doctor(&fixture)));
        assert!(text.contains(message), "{version}: {text}");
        assert!(text.contains("\"server_version\""), "{version}: {text}");
        assert_eq!(text.contains("outside"), version != "0.5.1", "{text}");
    }
}

#[test]
fn a_target_file_that_cannot_be_read_is_reported_by_key() {
    let config = parse(&json!({"target": {"url": "http://127.0.0.1:9", "token_file": format!("{SECRET}.missing")}})).unwrap();
    let error = config
        .target_config(Path::new("monitor.json"))
        .err()
        .unwrap()
        .to_string();
    assert!(
        error.contains("target.token_file"),
        "the error names no key: {error}"
    );
    assert!(!error.contains(SECRET), "{error}");
}

#[test]
fn config_edit_applies_what_the_editor_leaves_or_keeps_the_file() {
    use std::os::unix::fs::PermissionsExt;
    let fixture = Fixture::new();
    fixture.set(&offline());
    let editor = fixture.dir.join("editor.sh");
    let edit = |script: &str| {
        fs::write(&editor, format!("#!/bin/sh\n{script}\n")).unwrap();
        fs::set_permissions(&editor, fs::Permissions::from_mode(0o755)).unwrap();
        fixture
            .command(&["config", "edit"])
            .env("VISUAL", &editor)
            .output()
            .unwrap()
    };
    let leftovers = || {
        fs::read_dir(&fixture.dir)
            .unwrap()
            .filter_map(|entry| entry.ok()?.file_name().into_string().ok())
            .filter(|name| name.starts_with(".nabedra-"))
            .count()
    };

    success(edit(
        r#"sed -i 's/"preset":"minimal"/"preset":"standard"/' "$1""#,
    ));
    assert_eq!(fixture.json()["preset"], "standard");
    assert_eq!(leftovers(), 0);

    let saved = fixture.bytes();
    let output = edit(r#"echo '{"flush":"1s"}' > "$1""#);
    assert_eq!(output.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&output.stderr).contains(r#"unknown key "flush""#));
    assert_eq!(fixture.bytes(), saved);
    let output = edit("exit 3");
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(fixture.bytes(), saved);
    assert_eq!(
        leftovers(),
        0,
        "the editor's temporary copy was left behind"
    );
}

// ---- edits without the token ----------------------------------------------------------

/// A config whose token is `${NABEDRA_TOKEN}`, which the fixture leaves unset, aimed at a
/// server that holds the tables this config plans.
fn tokenless(server: &Server) -> Value {
    let mut config = base(server);
    config["target"]["token"] = json!("${NABEDRA_TOKEN}");
    config
}

#[test]
fn edits_apply_without_the_token_and_send_nothing() {
    let fixture = Fixture::new();
    let server = guarded_server();
    let config = tokenless(&server);
    fixture.set(&config);

    // A change of the clock alters no column and no table: no warning.
    let output = fixture.succeed(&["every", "30s"]);
    assert!(
        output.stderr.is_empty(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(fixture.json()["every"], "30s");
    let output = fixture.succeed(&["every", "cpu", "10s"]);
    assert!(
        output.stderr.is_empty(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(fixture.json()["collect"]["cpu"]["every"], "10s");

    // A change of columns or tables warns once and still applies.
    for (args, check) in [
        (
            vec!["enable", "tcp"],
            (|saved: &Value| assert_eq!(saved["collect"]["tcp"], true)) as fn(&Value),
        ),
        (vec!["enable", "cpu", "--table", "monitor_cpu"], |saved| {
            assert_eq!(saved["collect"]["cpu"]["table"], "monitor_cpu");
        }),
        (vec!["rename", "cpu_user_pct", "cpu_usage"], |saved| {
            assert_eq!(saved["rename"]["cpu_user_pct"], "cpu_usage");
        }),
        (vec!["disable", "memory"], |saved| {
            assert_eq!(saved["collect"]["memory"], false);
        }),
    ] {
        let output = fixture.succeed(&args);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(stderr.lines().count(), 1, "{args:?}: {stderr}");
        assert!(stderr.starts_with("warning:"), "{args:?}: {stderr}");
        assert_private(&output, &[PLANTED]);
        check(&fixture.json());
    }
    assert_eq!(
        fixture.json()["target"]["token"],
        "${NABEDRA_TOKEN}",
        "the token reference is untouched"
    );
    assert_eq!(
        server.requests(),
        0,
        "an edit without a token sent a request"
    );

    // config validate is the one command that needs the token even to say "valid": a
    // file that cannot produce a token cannot connect. It names the key, never a value.
    let output = fixture.run(&["config", "validate", fixture.path.to_str().unwrap()]);
    assert_eq!(output.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("target.token"), "{stderr}");
    assert!(!stdout(&output).contains("Configuration is valid"));
    assert_private(&output, &[PLANTED]);
    assert_eq!(server.requests(), 0);

    // Real errors still fail, and the file stays as it was.
    fixture.refuse(&["every", "banana"], 2);
    fixture.refuse(&["every", "cpu", "abc"], 2);
    fixture.refuse(&["enable", "cpu", "--table", "bad-name"], 2);
    fixture.refuse(&["enable", "gpu"], 2);
    fixture.refuse(&["rename", "nope", "x"], 2);
    let mut broken = fixture.json();
    broken["target"]["url"] = json!("not a url");
    let other = fixture.dir.join("other.json");
    fs::write(&other, serde_json::to_vec(&broken).unwrap()).unwrap();
    let output = fixture.run(&["config", "validate", other.to_str().unwrap()]);
    assert_eq!(output.status.code(), Some(2));
    // Another config error wins over the missing token.
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("target.url"), "{stderr}");
    assert!(!stderr.contains("target.token"), "{stderr}");
    assert_eq!(server.requests(), 0);

    // With the token available a good file passes, and nothing is sent.
    let output = fixture
        .command(&["config", "validate", fixture.path.to_str().unwrap()])
        .env("NABEDRA_TOKEN", PLANTED)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(0));
    assert!(stdout(&output).contains("Configuration is valid"));
    assert_private(&output, &[PLANTED]);
    assert_eq!(server.requests(), 0);
}

#[test]
fn test_and_doctor_still_need_the_token() {
    let fixture = Fixture::new();
    let server = guarded_server();
    fixture.set(&tokenless(&server));
    for args in [vec!["test"], vec!["test", "--send"], vec!["doctor"]] {
        let output = fixture.run(&args);
        assert!(!output.status.success(), "{args:?} worked without a token");
        assert_private(&output, &[PLANTED]);
    }
    assert_eq!(server.requests(), 0);
}

#[test]
fn a_malformed_token_is_a_real_error_for_edits() {
    let fixture = Fixture::new();
    let server = guarded_server();
    fixture.set(&tokenless(&server));
    let saved = fixture.bytes();
    for args in [
        vec!["enable", "tcp"],
        vec!["every", "30s"],
        vec!["rename", "cpu_user_pct", "cpu_usage"],
        vec!["disable", "memory"],
    ] {
        let output = fixture
            .command(&args)
            .env("NABEDRA_TOKEN", format!("{PLANTED} with a space"))
            .output()
            .unwrap();
        assert!(
            !output.status.success(),
            "{args:?} accepted a malformed token"
        );
        assert_private(&output, &[PLANTED]);
        assert_eq!(fixture.bytes(), saved, "{args:?} changed the file");
    }
    let output = fixture
        .command(&["config", "validate", fixture.path.to_str().unwrap()])
        .env("NABEDRA_TOKEN", format!("{PLANTED} with a space"))
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert_private(&output, &[PLANTED]);
    assert_eq!(server.requests(), 0);
}

#[test]
fn with_the_token_a_definite_conflict_still_refuses_the_change() {
    let fixture = Fixture::new();
    let server = prepared(&offline());
    let config = tokenless(&server);
    server.lock().token = PLANTED.into();
    server
        .lock()
        .add_column("monitor", "tcp_established", "utf8", true);
    fixture.set(&config);
    let skip = server.requests();
    let saved = fixture.bytes();
    let output = fixture
        .command(&["enable", "tcp"])
        .env("NABEDRA_TOKEN", PLANTED)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains(r#"column "tcp_established" is utf8, but the monitor writes int64"#),
        "{stderr}"
    );
    assert!(
        stderr.contains("The configuration was not changed"),
        "{stderr}"
    );
    assert_private(&output, &[PLANTED]);
    assert_eq!(fixture.bytes(), saved);
    assert!(server.requests() > skip, "the table was never checked");
}

// ---- target files and unset variables -------------------------------------------------

#[test]
fn unreadable_target_files_and_unset_variables_are_reported_by_key() {
    let fixture = Fixture::new();
    let missing = format!("/nonexistent/{SECRET}/file");
    let cases: [(&str, Value, &str); 6] = [
        (
            "unset token variable",
            json!({"url": "http://127.0.0.1:9", "token": "${MONITOR_UNSET_TOKEN_VARIABLE}"}),
            "target.token",
        ),
        (
            "missing token file",
            json!({"url": "http://127.0.0.1:9", "token_file": missing}),
            "target.token_file",
        ),
        (
            "missing ca file",
            json!({"url": "http://127.0.0.1:9", "token": "t", "ca_file": missing}),
            "target.ca_file",
        ),
        (
            "unset ca_file variable",
            json!({"url": "http://127.0.0.1:9", "token": "t", "ca_file": "${MONITOR_UNSET_CA_VARIABLE}"}),
            "target.ca_file",
        ),
        (
            "unset url variable",
            json!({"url": "${MONITOR_UNSET_URL_VARIABLE}", "token": "t"}),
            "target.url",
        ),
        (
            "unset database variable",
            json!({"url": "http://127.0.0.1:9", "token": "t", "database": "${MONITOR_UNSET_DATABASE_VARIABLE}"}),
            "target.database",
        ),
    ];
    for (case, target, key) in cases {
        let file = fixture.dir.join("case.json");
        fs::write(
            &file,
            serde_json::to_vec(&json!({"target": target})).unwrap(),
        )
        .unwrap();
        let output = fixture
            .command(&["config", "validate", file.to_str().unwrap()])
            .env("MONITOR_SET_SECRET", SECRET)
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        // A token that cannot be read fails validate like any other unreadable key.
        assert_eq!(output.status.code(), Some(2), "{case}: {stderr}");
        assert!(stderr.contains(key), "{case} names no key: {stderr}");
        assert_private(&output, &[SECRET, "/nonexistent"]);
    }
    // A variable that IS set to a path that cannot be read: neither the path nor the
    // variable's value is shown.
    let file = fixture.dir.join("case.json");
    fs::write(
        &file,
        serde_json::to_vec(&json!({"target": {
            "url": "http://127.0.0.1:9", "token": "t", "ca_file": "${MONITOR_SET_CA}"}}))
        .unwrap(),
    )
    .unwrap();
    let output = fixture
        .command(&["config", "validate", file.to_str().unwrap()])
        .env("MONITOR_SET_CA", &missing)
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("target.ca_file"));
    assert_private(&output, &[SECRET, "/nonexistent"]);
}

// ---- doctor ---------------------------------------------------------------------------

#[test]
fn doctor_never_prints_the_token() {
    let fixture = Fixture::new();
    let server = guarded_server();
    let mut config = base(&server);
    config["target"]["token"] = json!(PLANTED);
    fixture.set(&config);
    let output = success(fixture.run(&["doctor"]));
    assert_private(&output, &[PLANTED]);
    server.lock().version_header = Some("0.4.0".into());
    let output = success(fixture.run(&["doctor"]));
    assert_private(&output, &[PLANTED]);
    // And a refused token is not echoed either.
    config["target"]["token"] = json!(format!("{PLANTED}-wrong"));
    fixture.set(&config);
    let output = fixture.run(&["doctor"]);
    assert!(!output.status.success());
    assert_private(&output, &[PLANTED]);
    let output = fixture.run(&["test", "--send"]);
    assert!(!output.status.success());
    assert_private(&output, &[PLANTED]);
}

// ---- init validates first -------------------------------------------------------------

/// `init` can only be told apart from the privilege check when the tests do not run as
/// root. As root a real init could change the machine, so these tests do not run.
fn running_as_root() -> bool {
    let id = Command::new("id").arg("-u").output().unwrap();
    let root = String::from_utf8_lossy(&id.stdout).trim() == "0";
    if root {
        eprintln!(
            "SKIPPED: the test process is root, so init would not stop at the privilege check"
        );
    }
    root
}

#[test]
fn init_checks_the_file_or_options_before_it_asks_for_root() {
    if running_as_root() {
        return;
    }
    let fixture = Fixture::new();
    let not_root = |output: &Output| {
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            !stderr.contains("requires root") && !stderr.contains("systemd is required"),
            "a mistake was reported as a privilege problem: {stderr}"
        );
    };
    let reaches_privilege_check = |output: &Output| {
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(1), "{stderr}");
        assert!(
            stderr.contains("requires root") || stderr.contains("systemd is required"),
            "{stderr}"
        );
    };

    // A bad file: the config error, exit 2.
    for (name, text, message) in [
        (
            "flush.json",
            r#"{"flush": "1s"}"#.to_owned(),
            r#"unknown key "flush""#,
        ),
        (
            "every.json",
            format!(
                r#"{{"target": {{"url": "http://127.0.0.1:9", "token": "{SECRET}"}}, "every": "{SECRET}"}}"#
            ),
            r#""every""#,
        ),
        (
            "syntax.json",
            format!(r#"{{"target": {{"token": "{SECRET}" "x"}}}}"#),
            "invalid JSON",
        ),
    ] {
        let file = fixture.dir.join(name);
        fs::write(&file, text).unwrap();
        let output = fixture.run(&["init", file.to_str().unwrap()]);
        assert_eq!(output.status.code(), Some(2), "{name}");
        not_root(&output);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains(message), "{name}: {stderr}");
        assert_private(&output, &[SECRET]);
    }
    let missing = fixture.run(&["init", fixture.dir.join("missing.json").to_str().unwrap()]);
    assert_eq!(missing.status.code(), Some(2));
    not_root(&missing);

    // A file whose CA file cannot be read is also a config error.
    let file = fixture.dir.join("ca.json");
    fs::write(
        &file,
        r#"{"target": {"url": "http://127.0.0.1:9", "token": "t", "ca_file": "/nonexistent/ca.pem"}}"#,
    )
    .unwrap();
    let output = fixture.run(&["init", file.to_str().unwrap()]);
    assert_eq!(output.status.code(), Some(2));
    not_root(&output);
    assert!(String::from_utf8_lossy(&output.stderr).contains("target.ca_file"));

    // Bad options.
    for args in [
        vec!["--url", "http://127.0.0.1:9", "--table", "bad-name"],
        vec!["--url", "http://127.0.0.1:9", "--name", ""],
        vec!["--url", "not a url"],
        vec![
            "--url",
            "http://127.0.0.1:9",
            "--ca-file",
            "/nonexistent/ca.pem",
        ],
        vec!["--url", "http://127.0.0.1:9", "--database", "bad name"],
    ] {
        let mut command = fixture.command(&["init"]);
        let output = command
            .args(&args)
            .args(["--token", SECRET])
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(2), "{args:?}");
        not_root(&output);
        assert_private(&output, &[SECRET]);
    }
    // Nothing to initialise from, and no terminal to ask on.
    let output = fixture
        .command(&["init"])
        .stdin(std::process::Stdio::null())
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    not_root(&output);

    // A valid file or valid options reach the privilege check, and still never print
    // the token.
    let file = fixture.dir.join("valid.json");
    fs::write(
        &file,
        format!(r#"{{"target": {{"url": "http://127.0.0.1:9", "token": "{SECRET}"}}}}"#),
    )
    .unwrap();
    let output = fixture.run(&["init", file.to_str().unwrap()]);
    reaches_privilege_check(&output);
    assert_private(&output, &[SECRET]);
    let output = fixture
        .command(&[
            "init",
            "--url",
            "http://127.0.0.1:9",
            "--table",
            "hosts",
            "--name",
            "api",
        ])
        .args(["--token", SECRET])
        .output()
        .unwrap();
    reaches_privilege_check(&output);
    assert_private(&output, &[SECRET]);
    let output = fixture
        .command(&["init", "--url", "http://127.0.0.1:9"])
        .env("NABEDRA_TOKEN", SECRET)
        .output()
        .unwrap();
    reaches_privilege_check(&output);
    assert_private(&output, &[SECRET]);
}

// ---- status after the daemon stopped itself ---------------------------------------------

fn write_state(fixture: &Fixture, halted: Option<&Value>) {
    let directory = fixture.dir.join("state");
    fs::create_dir_all(&directory).unwrap();
    let mut state = json!({
        "target": "http://127.0.0.1:9", "last_write_ms": null, "rows_sent": 4,
        "rows_dropped": 0, "buffered_rows": 9, "buffered_bytes": 100, "errors": 3,
        "last_error": "write: Nabedra rejected the token (HTTP 401 unauthorized)",
        "send_ms": 0, "updated_ms": 0
    });
    if let Some(halted) = halted {
        state["halted"] = halted.clone();
    }
    fs::write(directory.join("state.json"), state.to_string()).unwrap();
}

fn status(fixture: &Fixture, json_output: bool) -> (String, Value) {
    let mut args = vec!["status"];
    if json_output {
        args.push("--json");
    }
    let output = fixture.succeed(&args);
    assert_private(&output, &[PLANTED]);
    let text = stdout(&output);
    let parsed = if json_output {
        serde_json::from_str(&text).unwrap()
    } else {
        Value::Null
    };
    (text, parsed)
}

#[test]
fn status_says_why_a_stopped_daemon_stopped_and_what_to_do() {
    let fixture = Fixture::new();
    let mut config = offline();
    config["target"]["token"] = json!(PLANTED);
    fixture.set(&config);
    let reason = "Nabedra rejected the token (HTTP 401 unauthorized) for 10 minutes";
    write_state(&fixture, Some(&json!(reason)));

    let (text, _) = status(&fixture, false);
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines[0], "Running       no", "{text}");
    assert_eq!(lines[1], format!("Stopped       {reason}"), "{text}");
    assert!(lines[2].starts_with("Next          "), "{text}");
    assert!(lines[2].contains("Buffered rows are kept"), "{text}");
    assert!(text.contains("Buffered rows 9"), "{text}");
    let (_, parsed) = status(&fixture, true);
    assert_eq!(parsed["halted"], reason);
    assert_eq!(parsed["running"], false);
    assert_eq!(parsed["buffered_rows"], 9);

    // A daemon that was never stopped has no such lines and no such key.
    write_state(&fixture, None);
    let (text, _) = status(&fixture, false);
    assert!(
        !text.contains("Stopped") && !text.contains("Next"),
        "{text}"
    );
    let (_, parsed) = status(&fixture, true);
    assert!(parsed.get("halted").is_none(), "{parsed}");
}

#[test]
fn status_ignores_a_blank_reason_and_one_left_over_while_the_daemon_runs() {
    use std::os::fd::AsRawFd;
    let fixture = Fixture::new();
    fixture.set(&offline());
    for blank in [json!(""), json!("   "), json!(null)] {
        write_state(&fixture, Some(&blank));
        let (text, _) = status(&fixture, false);
        assert!(
            !text.contains("Stopped") && !text.contains("Next"),
            "{blank}: {text}"
        );
        let (_, parsed) = status(&fixture, true);
        assert!(parsed.get("halted").is_none(), "{blank}: {parsed}");
    }

    // The daemon holds its lock: the reason in the file is from its previous run.
    write_state(&fixture, Some(&json!("an earlier reason")));
    let lock = fs::File::create(fixture.dir.join("state/lock")).unwrap();
    assert_eq!(
        unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) },
        0
    );
    let (text, _) = status(&fixture, false);
    assert!(text.contains("Running       yes"), "{text}");
    assert!(
        !text.contains("Stopped") && !text.contains("earlier reason"),
        "{text}"
    );
    let (_, parsed) = status(&fixture, true);
    assert_eq!(parsed["running"], true);
    assert!(parsed.get("halted").is_none(), "{parsed}");
    drop(lock);
    // The lock is released with the last copy of the open file. While another test of this
    // process spawns a child, the child briefly holds a copy of every open file until it
    // calls `exec`, so the release may be a moment late.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let (text, _) = status(&fixture, false);
        if text.contains("Stopped       an earlier reason") {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the lock was never seen released: {text}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn status_tolerates_a_halted_value_of_the_wrong_type() {
    let fixture = Fixture::new();
    let mut config = offline();
    config["target"]["token"] = json!(PLANTED);
    fixture.set(&config);
    for wrong in [
        json!(7),
        json!(-1.5),
        json!(true),
        json!({"reason": "the token was rejected"}),
        json!(["the token was rejected"]),
        json!([]),
        json!({}),
    ] {
        write_state(&fixture, Some(&wrong));
        // `status` (which asserts success and that the planted token is not printed)
        // behaves as if no reason were recorded, as for a blank one.
        let (text, _) = status(&fixture, false);
        assert!(
            !text.contains("Stopped") && !text.contains("Next"),
            "{wrong}: {text}"
        );
        assert!(text.contains("Buffered rows 9"), "{wrong}: {text}");
        let (_, parsed) = status(&fixture, true);
        assert!(parsed.get("halted").is_none(), "{wrong}: {parsed}");
        assert_eq!(parsed["buffered_rows"], 9, "{wrong}");
        assert_eq!(parsed["rows_sent"], 4, "{wrong}");
    }
    // A damaged state file keeps working too: the reason is simply absent.
    let directory = fixture.dir.join("state");
    let mut state: Value =
        serde_json::from_slice(&fs::read(directory.join("state.json")).unwrap()).unwrap();
    state["halted"] = json!({"nested": [1, 2, {"x": null}]});
    fs::write(directory.join("state.json"), state.to_string()).unwrap();
    let (_, parsed) = status(&fixture, true);
    assert!(parsed.get("halted").is_none(), "{parsed}");
}
