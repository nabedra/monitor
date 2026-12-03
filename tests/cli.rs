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
    assert!(shard.starts_with("example_host_"));
    assert_eq!(shard.len(), "example_host_".len() + 6);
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
