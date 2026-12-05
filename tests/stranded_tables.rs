//! Rows stranded on a table that is no longer configured are given up after the give-up
//! period, with a reason that says so; rows for a table that is still configured are kept.
//! A refused `target --table` says that nothing was changed.
//!
//! Against the fake Nabedra Database (`tests/fixtures/fake_server.rs`) through the real
//! daemon. The give-up period is shortened with `NABEDRA_MONITOR_TEST_GIVE_UP_MS`, which
//! only debug builds read.

#[path = "fixtures/fake_server.rs"]
mod fake_server;

use fake_server::{DATABASE, Refusal, Server};
use nabedra_monitor::sink::{Batch, Sink, TableSpec};
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::thread;
use std::time::{Duration, Instant, SystemTime};
use uuid::Uuid;

const MONITOR: &str = "monitor";
const STRAY: &str = "stray";
const PLANTED: &str = "planted-token-61c0a9d3f2";
const GIVE_UP_ENV: &str = "NABEDRA_MONITOR_TEST_GIVE_UP_MS";
const SCHEMA_UNKNOWN: &str = "unknown row column";
const DISK: u64 = 64 * 1024 * 1024;

// ---------------------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------------------

fn spec(table: &str) -> TableSpec {
    let columns = |names: &[(&str, &str)]| -> BTreeMap<String, String> {
        names
            .iter()
            .map(|(name, ty)| ((*name).to_owned(), (*ty).to_owned()))
            .collect()
    };
    TableSpec {
        name: table.to_owned(),
        key: "id".to_owned(),
        schema: columns(&[("id", "utf8"), ("count", "int64"), ("note", "utf8")]),
        required: ["id", "count"].map(String::from).into(),
    }
}

fn batch(table: &str, keys: &[&str]) -> Batch {
    Batch {
        table: spec(table),
        rows: keys
            .iter()
            .map(|key| {
                json!({"id": key, "count": i64::MIN})
                    .as_object()
                    .unwrap()
                    .clone()
            })
            .collect(),
    }
}

struct Temp(PathBuf);

impl Temp {
    fn with_proc() -> Self {
        let path = std::env::temp_dir().join(format!("nabedra-stranded-{}", Uuid::new_v4()));
        fs::create_dir(&path).unwrap();
        copy_tree(
            &Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/proc"),
            &path.join("proc"),
        );
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn copy_tree(from: &Path, to: &Path) {
    fs::create_dir_all(to).unwrap();
    for entry in fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let destination = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_tree(&entry.path(), &destination);
        } else {
            fs::copy(entry.path(), destination).unwrap();
        }
    }
}

fn prefill(root: &Temp, batches: Vec<Batch>) {
    let deadline = Instant::now() + Duration::from_secs(3);
    let mut queue = loop {
        match Sink::open(root.path(), DISK) {
            Ok(sink) => break sink,
            Err(error)
                if error.to_string().contains("could not lock") && Instant::now() < deadline =>
            {
                thread::sleep(Duration::from_millis(5));
            }
            Err(error) => panic!("could not open the spool: {error}"),
        }
    };
    for batch in batches {
        queue.enqueue(batch).unwrap();
    }
}

/// A config that samples the cpu every second into `table`, nothing else.
fn cpu_config(server: &Server, table: &str) -> Value {
    json!({
        "target": {"url": server.url(), "database": DATABASE, "token": PLANTED},
        "preset": "minimal", "host": "stranded", "cloud_labels": false, "every": "1h",
        "collect": {
            "cpu": {"every": "1s", "table": table},
            "memory": false, "pressure": false, "system": false, "fs": false
        }
    })
}

struct Daemon {
    child: Child,
    root: Temp,
    config: PathBuf,
}

impl Daemon {
    fn start(server_config: &Value, give_up_ms: u64, prefilled: Vec<Batch>) -> Self {
        let root = Temp::with_proc();
        if !prefilled.is_empty() {
            prefill(&root, prefilled);
        }
        let config = root.path().join("config.json");
        fs::write(&config, serde_json::to_vec(server_config).unwrap()).unwrap();
        let log = fs::File::create(root.path().join("stderr.log")).unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_nabedra-monitor"));
        command
            .arg("--config")
            .arg(&config)
            .arg("run")
            .env("NABEDRA_MONITOR_STATE", root.path())
            .env("NABEDRA_MONITOR_ROOT", root.path())
            .env(GIVE_UP_ENV, give_up_ms.to_string())
            .env_remove("NABEDRA_TOKEN")
            .stdout(Stdio::null())
            .stderr(log);
        let child = spawn_past_the_lock_race(&mut command, &root.path().join("stderr.log"));
        Self {
            child,
            root,
            config,
        }
    }

    fn status(&self) -> Option<Value> {
        serde_json::from_slice(&fs::read(self.root.path().join("state.json")).ok()?).ok()
    }

    /// Point the daemon at another config and tell it to reload.
    fn reconfigure(&self, config: &Value) {
        let temporary = self.root.path().join("config.next");
        fs::write(&temporary, serde_json::to_vec(config).unwrap()).unwrap();
        fs::rename(temporary, &self.config).unwrap();
        assert_eq!(
            unsafe { libc::kill(self.child.id() as i32, libc::SIGHUP) },
            0
        );
    }

    fn alive(&mut self) -> bool {
        self.child.try_wait().unwrap().is_none()
    }

    fn terminate(&mut self) {
        let _ = unsafe { libc::kill(self.child.id() as i32, libc::SIGTERM) };
        let deadline = Instant::now() + Duration::from_secs(10);
        while self.alive() {
            assert!(Instant::now() < deadline, "the daemon did not stop");
            thread::sleep(Duration::from_millis(20));
        }
    }

    fn status_text(&self) -> String {
        let output = Command::new(env!("CARGO_BIN_EXE_nabedra-monitor"))
            .arg("--config")
            .arg(&self.config)
            .arg("status")
            .env("NABEDRA_MONITOR_STATE", self.root.path())
            .output()
            .unwrap();
        String::from_utf8_lossy(&output.stdout).into_owned()
    }

    /// Nothing the daemon wrote, or said, contains the token.
    fn assert_private(&self) {
        let log = fs::read_to_string(self.root.path().join("stderr.log")).unwrap_or_default();
        assert!(!log.contains(PLANTED), "the token is in the log");
        assert!(!log.contains("panicked"), "{log}");
        let state = fs::read_to_string(self.root.path().join("state.json")).unwrap_or_default();
        assert!(!state.contains(PLANTED), "the token is in the state file");
        assert!(!self.status_text().contains(PLANTED));
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        if self.child.try_wait().ok().flatten().is_none() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

fn wait_for<T>(failure: &str, mut observe: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if let Some(value) = observe() {
            return value;
        }
        assert!(Instant::now() < deadline, "{failure}");
        thread::sleep(Duration::from_millis(10));
    }
}

/// The number of `table.insert_many` requests the server has seen for this table.
fn writes_to(server: &Server, table: &str) -> usize {
    let state = server.lock();
    let Some(id) = state.by_name_opt(table).map(|table| table.id.clone()) else {
        return 0;
    };
    state
        .operations("table.insert_many")
        .into_iter()
        .filter(|request| {
            serde_json::from_slice::<Value>(&request.body)
                .is_ok_and(|body| body["payload"]["table_id"] == id.as_str())
        })
        .count()
}

/// The rows stored in a table, none while the table does not exist yet.
fn rows_in(server: &Server, table: &str) -> Vec<Map<String, Value>> {
    if server.lock().has_table(table) {
        server.rows(table)
    } else {
        Vec::new()
    }
}

fn tracked_stray_rows(server: &Server) -> Vec<Map<String, Value>> {
    rows_in(server, STRAY)
}

fn reason_of(state: &Value) -> String {
    state["last_drop"]["reason"]
        .as_str()
        .unwrap_or_else(|| panic!("no drop reason in {state}"))
        .to_owned()
}

fn assert_no_longer_configured(reason: &str, table: &str) {
    let lower = reason.to_ascii_lowercase();
    assert!(
        reason.contains(table),
        "the reason does not name the table: {reason}"
    );
    assert!(
        lower.contains("no longer configured"),
        "the reason does not say the table is no longer configured: {reason}"
    );
    assert!(!reason.contains(PLANTED));
}

// ---------------------------------------------------------------------------------------
// Rows on a table nothing writes to any more
// ---------------------------------------------------------------------------------------

#[test]
fn rows_refused_on_a_table_no_category_writes_to_are_dropped_after_the_give_up_period() {
    let server = Server::start();
    server.lock().token = PLANTED.into();
    // Two rows from an earlier config are in the buffer for `stray`, which the server
    // refuses. The config now writes to `monitor` only.
    {
        let mut state = server.lock();
        state.add_table(
            STRAY,
            "id",
            &[("id", "utf8"), ("count", "int64"), ("note", "utf8")],
            &["note"],
        );
        state.standing_refusals.push(Refusal::table(
            STRAY,
            400,
            "validation_error",
            SCHEMA_UNKNOWN,
        ));
    }
    let give_up = 2_500;
    let started = Instant::now();
    let mut daemon = Daemon::start(
        &cpu_config(&server, MONITOR),
        give_up,
        vec![batch(STRAY, &["s1", "s2"])],
    );
    wait_for("the stranded rows were never tried", || {
        (writes_to(&server, STRAY) >= 1).then_some(())
    });
    // Inside the period they are kept, as for any refused table.
    thread::sleep(Duration::from_millis(1_000));
    let state = daemon.status().unwrap();
    assert_eq!(state["rows_dropped"], 0, "dropped early: {state}");

    // Meanwhile the table that is configured delivers.
    wait_for("the configured table never delivered", || {
        (!rows_in(&server, MONITOR).is_empty()).then_some(())
    });
    let state = wait_for("the stranded rows were never given up", || {
        let state = daemon.status()?;
        (state["rows_dropped"].as_u64()? >= 2).then_some(state)
    });
    assert!(
        started.elapsed() >= Duration::from_millis(give_up),
        "given up after {:?}, before the period",
        started.elapsed()
    );
    assert_eq!(state["rows_dropped"], 2, "only the stranded rows: {state}");
    assert_eq!(state["last_drop"]["rows"], 2, "{state}");
    assert_no_longer_configured(&reason_of(&state), STRAY);
    // `status` shows the same reason.
    let text = daemon.status_text();
    let line = text
        .lines()
        .find(|line| line.contains("Last drop"))
        .unwrap_or_else(|| panic!("no Last drop line in {text}"));
    assert!(
        line.contains(STRAY) && line.contains("no longer configured"),
        "{line}"
    );
    assert!(
        tracked_stray_rows(&server).is_empty(),
        "the refused rows were stored"
    );
    // The new table keeps delivering after the drop.
    let count = rows_in(&server, MONITOR).len();
    wait_for("delivery stopped after the drop", || {
        (rows_in(&server, MONITOR).len() > count).then_some(())
    });
    assert!(daemon.alive());
    daemon.terminate();
    daemon.assert_private();
}

/// A server table whose `cpu_user_pct` has another type than the monitor writes, so that
/// the table is refused as such, before any row is sent.
fn conflicting_stray(server: &Server) {
    server.lock().add_table(
        STRAY,
        "id",
        &[("id", "utf8"), ("cpu_user_pct", "bool")],
        &["cpu_user_pct"],
    );
}

#[test]
fn rows_for_a_table_the_target_refuses_but_the_config_still_writes_to_are_kept_past_the_give_up_period()
 {
    let server = Server::start();
    server.lock().token = PLANTED.into();
    conflicting_stray(&server);
    let give_up = 1_000;
    let mut daemon = Daemon::start(&cpu_config(&server, STRAY), give_up, Vec::new());
    wait_for("nothing was buffered", || {
        (daemon.status()?["buffered_rows"].as_u64()? >= 2).then_some(())
    });
    // Six give-up periods later: still there, still retried, nothing dropped.
    thread::sleep(Duration::from_millis(6 * give_up));
    let state = daemon.status().unwrap();
    assert_eq!(state["rows_dropped"], 0, "{state}");
    assert!(state["buffered_rows"].as_u64().unwrap() >= 2, "{state}");
    assert!(state.get("last_drop").is_none_or(Value::is_null), "{state}");
    assert!(
        server.lock().count("table.describe") >= 2,
        "the table was not looked at again"
    );
    assert!(daemon.alive());
    // The operator fixes the table and the kept rows arrive.
    server
        .lock()
        .by_name_mut(STRAY)
        .schema
        .insert("cpu_user_pct".into(), "float64".into());
    wait_for("the kept rows were never delivered", || {
        (rows_in(&server, STRAY).len() >= 3).then_some(())
    });
    let state = daemon.status().unwrap();
    assert_eq!(state["rows_dropped"], 0, "{state}");
    assert!(
        rows_in(&server, STRAY)
            .iter()
            .all(|row| row["category"] == "cpu")
    );
    daemon.terminate();
    daemon.assert_private();
}

#[test]
fn rows_for_a_table_the_target_refuses_and_no_category_writes_to_are_dropped_after_the_give_up_period()
 {
    let server = Server::start();
    server.lock().token = PLANTED.into();
    // The refused table is one the buffer holds rows for: `count` is int64 in them.
    server.lock().add_table(
        STRAY,
        "id",
        &[("id", "utf8"), ("count", "utf8")],
        &["count"],
    );
    let give_up = 2_500;
    let started = Instant::now();
    let mut daemon = Daemon::start(
        &cpu_config(&server, MONITOR),
        give_up,
        vec![batch(STRAY, &["s1", "s2"])],
    );
    wait_for("the configured table never delivered", || {
        (!rows_in(&server, MONITOR).is_empty()).then_some(())
    });
    assert_eq!(daemon.status().unwrap()["rows_dropped"], 0, "dropped early");
    let state = wait_for("the stranded rows were never given up", || {
        let state = daemon.status()?;
        (state["rows_dropped"].as_u64()? >= 2).then_some(state)
    });
    assert!(
        started.elapsed() >= Duration::from_millis(give_up),
        "given up after {:?}, before the period",
        started.elapsed()
    );
    assert_eq!(state["rows_dropped"], 2, "{state}");
    assert_no_longer_configured(&reason_of(&state), STRAY);
    assert!(rows_in(&server, STRAY).is_empty());
    assert!(daemon.alive());
    daemon.terminate();
    daemon.assert_private();
}

#[test]
fn a_config_change_that_leaves_a_refused_table_unused_drops_its_rows_after_the_period() {
    let server = Server::start();
    server.lock().token = PLANTED.into();
    server.lock().standing_refusals.push(Refusal::table(
        STRAY,
        400,
        "validation_error",
        SCHEMA_UNKNOWN,
    ));
    let give_up = 2_500;
    let started = Instant::now();
    let mut daemon = Daemon::start(&cpu_config(&server, STRAY), give_up, Vec::new());
    wait_for("nothing was buffered for the refused table", || {
        let state = daemon.status()?;
        (state["buffered_rows"].as_u64()? >= 1 && writes_to(&server, STRAY) >= 1).then_some(())
    });
    // The operator moves the cpu to another table while the first is still refused.
    daemon.reconfigure(&cpu_config(&server, MONITOR));
    // The new table delivers while the old rows wait out the period.
    wait_for("the new table never delivered", || {
        (!rows_in(&server, MONITOR).is_empty()).then_some(())
    });
    assert_eq!(
        daemon.status().unwrap()["rows_dropped"],
        0,
        "dropped before the period"
    );
    let state = wait_for("the stranded rows were never given up", || {
        let state = daemon.status()?;
        (state["rows_dropped"].as_u64()? >= 1 && state["last_drop"].is_object()).then_some(state)
    });
    assert!(
        started.elapsed() >= Duration::from_millis(give_up),
        "given up after {:?}, before the period",
        started.elapsed()
    );
    assert_no_longer_configured(&reason_of(&state), STRAY);
    assert!(tracked_stray_rows(&server).is_empty());
    // Everything that was buffered for the old table is gone, and the daemon runs on.
    wait_for("rows of the old table are still buffered", || {
        let state = daemon.status()?;
        let dropped = state["rows_dropped"].as_u64()?;
        (dropped >= 1 && state["last_drop"]["rows"].as_u64()? >= 1).then_some(())
    });
    assert!(daemon.alive());
    daemon.terminate();
    daemon.assert_private();
}

// ---------------------------------------------------------------------------------------
// A refusal from `target --table`
// ---------------------------------------------------------------------------------------

struct Cli {
    dir: PathBuf,
    path: PathBuf,
}

impl Cli {
    fn new(config: &Value) -> Self {
        let dir = std::env::temp_dir().join(format!("nabedra-stranded-cli-{}", Uuid::new_v4()));
        fs::create_dir(&dir).unwrap();
        let path = dir.join("config.json");
        fs::write(&path, serde_json::to_vec(config).unwrap()).unwrap();
        Self { dir, path }
    }

    fn run(&self, args: &[&str]) -> Output {
        Command::new(env!("CARGO_BIN_EXE_nabedra-monitor"))
            .arg("--config")
            .arg(&self.path)
            .args(args)
            .env("NABEDRA_MONITOR_STATE", self.dir.join("state"))
            .env(
                "NABEDRA_MONITOR_ROOT",
                Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures"),
            )
            .env_remove("NABEDRA_TOKEN")
            .output()
            .unwrap()
    }
}

impl Drop for Cli {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

#[test]
fn a_table_the_target_command_cannot_use_is_refused_and_the_message_says_nothing_changed() {
    let server = Server::start();
    server.lock().token = PLANTED.into();
    let config = json!({
        "target": {"url": server.url(), "database": DATABASE, "token": PLANTED},
        "preset": "minimal", "host": "stranded", "cloud_labels": false,
    });
    let cli = Cli::new(&config);
    // `other` has a column the monitor writes with another type.
    server.lock().add_table(
        "other",
        "id",
        &[("id", "utf8"), ("cpu_user_pct", "bool")],
        &["cpu_user_pct"],
    );
    let before = fs::read(&cli.path).unwrap();
    let tables_before: Vec<_> = {
        let state = server.lock();
        let mut tables: Vec<_> = state
            .tables
            .values()
            .filter(|table| table.name == "other")
            .map(|table| (table.name.clone(), table.descriptor()))
            .collect();
        tables.sort_by(|a, b| a.0.cmp(&b.0));
        tables
    };

    let output = cli.run(&["target", "--table", "other"]);
    let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    assert_eq!(output.status.code(), Some(1), "{stderr}");
    assert!(
        stderr.contains(r#"column "cpu_user_pct" is bool, but the monitor writes float64"#),
        "{stderr}"
    );
    assert!(
        stderr
            .trim_end()
            .ends_with("The configuration was not changed"),
        "the refusal must end by saying nothing changed: {stderr}"
    );
    assert_eq!(stderr.matches("was not changed").count(), 1, "{stderr}");
    assert!(!stdout.contains("Updated"), "{stdout}");
    for text in [&stderr, &stdout] {
        assert!(!text.contains(PLANTED), "the token is in the output");
    }
    assert_eq!(fs::read(&cli.path).unwrap(), before, "the file changed");
    let state = server.lock();
    assert_eq!(state.count("table.add_column"), 0);
    let mut tables_after: Vec<_> = state
        .tables
        .values()
        .filter(|table| table.name == "other")
        .map(|table| (table.name.clone(), table.descriptor()))
        .collect();
    tables_after.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(
        tables_after, tables_before,
        "the refused change altered a table"
    );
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
