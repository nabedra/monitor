use serde_json::{Value, json};
use std::fs;
use std::path::PathBuf;
use std::process::{Command, Output};
use uuid::Uuid;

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

    fn command(&self, args: &[&str]) -> Output {
        Command::new(env!("CARGO_BIN_EXE_nabedra-monitor"))
            .arg("--config")
            .arg(&self.path)
            .args(args)
            .env("NABEDRA_MONITOR_STATE", self.dir.join("state"))
            .env("NABEDRA_MONITOR_ROOT", "/")
            .env("POD_UID", "pod-fixture")
            .env("MONITOR_CLI_TEST_TOKEN", "integration-test-token")
            .output()
            .unwrap()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

fn base() -> Value {
    json!({
        "target":{"url":"http://127.0.0.1:9","token":"${MONITOR_CLI_TEST_TOKEN}"},
        "preset":"minimal",
        "host":"cli-fixture",
        "cloud_labels":false,
        "collectors": {
            "cpu":{"fields":["user_pct"],"rename":{"user_pct":"cpu_user"}},
            "memory":{"fields":["used_b"]},
            "pressure":false,"system":false,"fs":false
        }
    })
}

fn check(output: Output) -> Output {
    assert!(
        output.status.success(),
        "command failed ({:?}): {}",
        output.status.code(),
        String::from_utf8_lossy(&output.stderr)
    );
    output
}

#[test]
fn config_edits_publish_a_valid_shared_table_or_preserve_the_old_config() {
    let fixture = Fixture::new();
    let mut config = base();
    config["aggregate"] = json!({"stats":["avg","max"]});
    config["tables"] = json!({"prefix":"example_", "shard":"month", "buckets":["1m"]});
    fixture.set(&config);

    let output = check(fixture.command(&["test"]));
    let samples: Vec<Value> = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(samples.len(), 1);
    let shard = samples[0]["table"].as_str().unwrap();
    assert!(shard.starts_with("example_host_m"));
    assert_eq!(shard.len(), "example_host_m".len() + 6);
    let rows = samples[0]["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    assert_eq!(row["host"], "cli-fixture");
    let timestamp = row["ts"].as_i64().unwrap();
    assert_eq!(row["ts_1m"], timestamp.div_euclid(60_000) * 60_000);
    assert!(row["cpu_user_avg"].is_number());
    assert!(row["mem_used_b_max"].is_i64());

    let saved = fs::read(&fixture.path).unwrap();
    let collision = fixture.command(&["columns", "memory", "--rename", "used_b=cpu_user"]);
    assert_eq!(collision.status.code(), Some(2));
    assert!(
        String::from_utf8_lossy(&collision.stderr).contains("duplicate column cpu_user_"),
        "{}",
        String::from_utf8_lossy(&collision.stderr)
    );
    assert_eq!(fs::read(&fixture.path).unwrap(), saved);

    check(fixture.command(&["columns", "memory", "--rename", "used_b=memory_bytes"]));
    let output = check(fixture.command(&["test"]));
    let samples: Vec<Value> = serde_json::from_slice(&output.stdout).unwrap();
    assert!(samples[0]["rows"][0]["memory_bytes_max"].is_i64());
    assert!(samples[0]["rows"][0].get("mem_used_b_max").is_none());
}

#[test]
fn applying_a_config_resolves_relative_credentials_and_keeps_token_values_private() {
    let fixture = Fixture::new();
    fixture.set(&base());
    let mut replacement = base();
    replacement["target"] = json!({"url":"http://127.0.0.1:9","token_file":"token"});
    let nested = fixture.dir.join("nested");
    fs::create_dir(&nested).unwrap();
    fs::write(nested.join("token"), "private-test-token\n").unwrap();
    let replacement_path = nested.join("next.json");
    fs::write(&replacement_path, serde_json::to_vec(&replacement).unwrap()).unwrap();

    check(fixture.command(&["config", "apply", replacement_path.to_str().unwrap()]));
    fs::remove_file(replacement_path).unwrap();
    let shown = check(fixture.command(&["config", "show"]));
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
    assert!(!String::from_utf8_lossy(&shown.stdout).contains("private-test-token"));
    check(fixture.command(&["config", "validate", fixture.path.to_str().unwrap()]));

    let mut with_literal = base();
    with_literal["target"]["token"] = json!("redacted-inline-token");
    fixture.set(&with_literal);
    let shown = check(fixture.command(&["config", "show"]));
    assert!(!String::from_utf8_lossy(&shown.stdout).contains("redacted-inline-token"));
}

#[test]
fn a_cadence_edit_keeps_a_large_config_readable() {
    let fixture = Fixture::new();
    let mut config = base();
    for setting in config["collectors"].as_object_mut().unwrap().values_mut() {
        *setting = json!(false);
    }
    config["labels"] = Value::Object(
        (0..1_620)
            .map(|index| (format!("label{index:04}"), json!("x".repeat(145))))
            .collect(),
    );
    let max = nabedra_monitor::config::MAX_CONFIG_BYTES as usize;
    assert!(serde_json::to_vec(&config).unwrap().len() <= max);
    assert!(serde_json::to_vec_pretty(&config).unwrap().len() > max);
    fixture.set(&config);
    check(fixture.command(&["config", "validate", fixture.path.to_str().unwrap()]));
    check(fixture.command(&["cadence", "--flush", "2s"]));
    check(fixture.command(&["config", "validate", fixture.path.to_str().unwrap()]));
    let saved: Value = serde_json::from_slice(&fs::read(&fixture.path).unwrap()).unwrap();
    assert_eq!(saved["flush"], "2s");
    assert_eq!(saved["labels"], config["labels"]);

    let mut remaining = max - serde_json::to_vec(&config).unwrap().len();
    for label in config["labels"].as_object_mut().unwrap().values_mut() {
        let current = label.as_str().unwrap().len();
        let extra = (1_024 - current).min(remaining);
        *label = json!("x".repeat(current + extra));
        remaining -= extra;
        if remaining == 0 {
            break;
        }
    }
    fixture.set(&config);
    let original = fs::read(&fixture.path).unwrap();
    assert_eq!(original.len(), max);
    check(fixture.command(&["config", "validate", fixture.path.to_str().unwrap()]));
    let oversized = fixture.command(&["cadence", "--flush", "2s"]);
    assert!(!oversized.status.success());
    assert!(
        String::from_utf8_lossy(&oversized.stderr).contains("serialized config exceeds size limit")
    );
    assert_eq!(fs::read(&fixture.path).unwrap(), original);
}

#[test]
fn config_validation_reserves_generated_labels_and_allows_explicit_label_overrides() {
    let fixture = Fixture::new();
    let mut config = base();
    config["cloud_labels"] = json!(true);
    config["collectors"]["memory"]["rename"] = json!({"used_b":"instance_id"});
    fixture.set(&config);
    let validate = || fixture.command(&["config", "validate", fixture.path.to_str().unwrap()]);
    let invalid = validate();
    assert_eq!(invalid.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&invalid.stderr).contains("instance_id"));

    config["cloud_labels"] = json!(false);
    fixture.set(&config);
    check(validate());

    config["cloud_labels"] = json!(true);
    config["collectors"]["memory"]
        .as_object_mut()
        .unwrap()
        .remove("rename");
    config["labels"] = json!({"instance_id":"explicit-instance"});
    fixture.set(&config);
    check(validate());
    let sample = check(fixture.command(&["test"]));
    let sample: Value = serde_json::from_slice(&sample.stdout).unwrap();
    assert_eq!(sample[0]["rows"][0]["instance_id"], "explicit-instance");

    config["labels"] = Value::Object(
        (0..120)
            .map(|id| (format!("label{id}"), json!("test")))
            .collect(),
    );
    fixture.set(&config);
    let wide = validate();
    assert_eq!(wide.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&wide.stderr).contains("more than 128 columns"));
    config["cloud_labels"] = json!(false);
    fixture.set(&config);
    check(validate());
}
