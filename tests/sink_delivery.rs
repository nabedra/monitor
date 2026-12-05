//! Delivery through the sink, the client and the daemon against a fake Nabedra Database
//! 0.5.1 server (`tests/fixtures/fake_server.rs`): table creation and reconciliation,
//! the table id cache, replay, splitting, spool behaviour and the sampling clock.

#[path = "fixtures/fake_server.rs"]
mod fake_server;

use fake_server::{
    CAPACITY_MESSAGE, CAPACITY_STORAGE_MESSAGE, DATABASE, Fault, Server, State, TOKEN,
};
use nabedra_monitor::{
    config::{self, TargetConfig},
    sink::{Batch, Client, Conflict, Permanent, Sink, TableSpec},
};
use serde_json::{Map, Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    process::{Child, Command, Output, Stdio},
    sync::{Arc, Barrier},
    thread,
    time::{Duration, Instant},
};
use uuid::Uuid;

const DISK: u64 = 64 * 1024 * 1024;
/// The smallest `buffer.max_disk` the config accepts.
const MIN_BUFFER: u64 = config::MIN_BUFFER;
const TABLE: &str = "monitor";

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
// Helpers
// ---------------------------------------------------------------------------------------

fn columns(columns: &[(&str, &str)]) -> BTreeMap<String, String> {
    columns
        .iter()
        .map(|(name, ty)| ((*name).to_owned(), (*ty).to_owned()))
        .collect()
}

/// `id` (key) and `count` are in every row; `note` is nullable.
fn spec(table: &str) -> TableSpec {
    TableSpec {
        name: table.to_owned(),
        key: "id".to_owned(),
        schema: columns(&[("id", "utf8"), ("count", "int64"), ("note", "utf8")]),
        required: ["id", "count"].map(String::from).into(),
    }
}

fn spec_with(table: &str, extra: &[(&str, &str)]) -> TableSpec {
    let mut spec = spec(table);
    spec.schema.extend(columns(extra));
    spec
}

fn row(key: &str) -> Map<String, Value> {
    json!({"id": key, "count": i64::MIN})
        .as_object()
        .unwrap()
        .clone()
}

fn batch_in(spec: TableSpec, keys: &[&str]) -> Batch {
    Batch {
        table: spec,
        rows: keys.iter().map(|key| row(key)).collect(),
    }
}

fn batch(keys: &[&str]) -> Batch {
    batch_in(spec(TABLE), keys)
}

/// The tables a config plans, through the real model.
fn planned(value: Value) -> Vec<TableSpec> {
    let config = config::parse("monitor.json", &value.to_string()).unwrap();
    config
        .settings(Path::new("monitor.json"))
        .unwrap()
        .tables
        .iter()
        .map(|plan| plan.spec())
        .collect()
}

/// Open a spool. While another test forks a child, the child briefly holds a copy of every
/// open file, including a spool lock that was just released here, until it calls `exec`.
/// A lock failure is therefore retried for a moment.
fn open(path: &Path, budget: u64) -> Sink {
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        match Sink::open(path, budget) {
            Ok(sink) => return sink,
            Err(error)
                if error.to_string().contains("could not lock") && Instant::now() < deadline =>
            {
                thread::sleep(Duration::from_millis(5));
            }
            Err(error) => panic!("could not open the spool: {error}"),
        }
    }
}

struct Temp(PathBuf);

impl Temp {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("nabedra-monitor-test-{}", Uuid::new_v4()));
        fs::create_dir(&path).unwrap();
        Self(path)
    }

    /// A temporary directory that also holds a copy of the procfs fixture.
    fn with_proc() -> Self {
        let root = Self::new();
        copy_tree(
            &Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/proc"),
            &root.path().join("proc"),
        );
        root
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

struct SenderProcess(Child);

impl Drop for SenderProcess {
    fn drop(&mut self) {
        if self.0.try_wait().ok().flatten().is_none() {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

fn wait_for<T>(failure: &str, mut observe: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if let Some(value) = observe() {
            return value;
        }
        assert!(Instant::now() < deadline, "{failure}");
        thread::sleep(Duration::from_millis(10));
    }
}

fn daemon_config(server: &Server, host: &str) -> Value {
    json!({
        "target": {"url": server.url(), "database": DATABASE, "token": server.lock().token.clone()},
        "preset": "minimal", "host": host, "cloud_labels": false,
        "collect": {"cpu": false, "memory": false, "pressure": false, "system": false, "fs": false}
    })
}

fn monitor_command(root: &Temp, config: &Value) -> Command {
    let path = root.path().join("config.json");
    fs::write(&path, serde_json::to_vec(config).unwrap()).unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_nabedra-monitor"));
    command
        .arg("--config")
        .arg(path)
        .env("NABEDRA_MONITOR_STATE", root.path())
        .env("NABEDRA_MONITOR_ROOT", root.path())
        .env_remove("NABEDRA_TOKEN");
    command
}

fn start_daemon(root: &Temp, config: &Value) -> SenderProcess {
    start_daemon_with(root, config, |_| ())
}

/// Start the daemon after `setup` has adjusted its command (environment, limits).
fn start_daemon_with(
    root: &Temp,
    config: &Value,
    setup: impl FnOnce(&mut Command),
) -> SenderProcess {
    let log_path = root.path().join(format!("stderr-{}.log", Uuid::new_v4()));
    let log = fs::File::create(&log_path).unwrap();
    let mut command = monitor_command(root, config);
    command.arg("run").stdout(Stdio::null()).stderr(log);
    setup(&mut command);
    SenderProcess(spawn_past_the_lock_race(&mut command, &log_path))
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
        let started = std::time::SystemTime::now();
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

fn stop_daemon(process: &mut SenderProcess) -> std::process::ExitStatus {
    assert_eq!(
        unsafe { libc::kill(process.0.id() as i32, libc::SIGTERM) },
        0
    );
    wait_for("the daemon did not stop", || process.0.try_wait().unwrap())
}

fn read_status(root: &Temp) -> Option<Value> {
    serde_json::from_slice(&fs::read(root.path().join("state.json")).ok()?).ok()
}

/// Everything the daemons of this root wrote to stderr.
fn stderr_logs(root: &Temp) -> String {
    let mut text = String::new();
    for entry in fs::read_dir(root.path()).unwrap() {
        let path = entry.unwrap().path();
        if path
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| name.starts_with("stderr-"))
        {
            text.push_str(&String::from_utf8_lossy(&fs::read(path).unwrap()));
        }
    }
    text
}

/// Rows a manual `test --send` run left in its own spool for this target.
fn manual_buffered(root: &Temp, server: &Server) -> u64 {
    let directory = root
        .path()
        .join("manual")
        .join(server.client().destination_id());
    let sink = open(&directory, DISK);
    let rows = sink.stats().buffered_rows;
    drop(sink);
    let leftovers = fs::read_dir(directory.join("spool"))
        .unwrap()
        .filter(|entry| {
            let name = entry.as_ref().unwrap().file_name();
            name.to_string_lossy().ends_with(".rows")
        })
        .count();
    assert_eq!(leftovers, 0, "row files were left behind");
    rows
}

/// Assert that `secret` is in no file under `root` except those named in `except`
/// (the config), and in none of `outputs`.
fn assert_secret_absent(root: &Path, secret: &str, except: &[&str], outputs: &[&str]) {
    fn walk(directory: &Path, secret: &str, except: &[&str]) {
        for entry in fs::read_dir(directory).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                walk(&path, secret, except);
                continue;
            }
            let name = path.file_name().unwrap().to_string_lossy().into_owned();
            if except.contains(&name.as_str()) {
                continue;
            }
            let bytes = fs::read(&path).unwrap();
            assert!(
                !bytes
                    .windows(secret.len())
                    .any(|window| window == secret.as_bytes()),
                "the token is in {}",
                path.display()
            );
        }
    }
    walk(root, secret, except);
    for output in outputs {
        assert!(!output.contains(secret), "the token is in: {output}");
    }
}

/// The table id and rows of one `table.insert_many` request body.
fn write_rows(body: &[u8]) -> (String, Vec<Map<String, Value>>) {
    let envelope: Value = serde_json::from_slice(body).unwrap();
    assert_eq!(envelope["operation"], "table.insert_many");
    let rows = envelope["payload"]["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row.as_object().unwrap().clone())
        .collect();
    (
        envelope["payload"]["table_id"].as_str().unwrap().to_owned(),
        rows,
    )
}

fn request_id(body: &[u8]) -> String {
    let envelope: Value = serde_json::from_slice(body).unwrap();
    envelope["request_id"].as_str().unwrap().to_owned()
}

/// The operations the server saw after the first `skip` requests, with their statuses.
fn since(server: &Server, skip: usize) -> Vec<(String, u16)> {
    server.lock().requests[skip..]
        .iter()
        .map(|request| (request.operation.clone(), request.status))
        .collect()
}

fn ops(sequence: &[(&str, u16)]) -> Vec<(String, u16)> {
    sequence
        .iter()
        .map(|(operation, status)| ((*operation).to_owned(), *status))
        .collect()
}

fn conflict_message(error: &nabedra_monitor::Error) -> &str {
    assert!(
        error.downcast_ref::<Conflict>().is_some(),
        "expected a table conflict, got: {error}"
    );
    // The message is the Display of the Conflict.
    error.to_string().leak()
}

// ---------------------------------------------------------------------------------------
// Replay, rejection and restart
// ---------------------------------------------------------------------------------------

#[test]
fn a_killed_sender_replays_a_committed_batch() {
    const CHILD_ROOT: &str = "MONITOR_TEST_CHILD_ROOT";
    const CHILD_URL: &str = "MONITOR_TEST_CHILD_URL";
    if let Some(root) = std::env::var_os(CHILD_ROOT) {
        let root = PathBuf::from(root);
        let mut queue = open(&root, DISK);
        queue.enqueue(batch(&["survives"])).unwrap();
        let mut client = Client::new(&TargetConfig {
            url: std::env::var(CHILD_URL).unwrap(),
            database: Some(DATABASE.into()),
            token: TOKEN.into(),
            ca_file: None,
        })
        .unwrap();
        assert!(queue.flush_step(&mut client).is_err());
        fs::write(root.join("reply_lost"), []).unwrap();
        loop {
            thread::park();
        }
    }

    let server = Server::start();
    server.lock().fault = Some(Fault::Disconnect);
    let root = Temp::new();
    let mut child = SenderProcess(
        Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "a_killed_sender_replays_a_committed_batch"])
            .env(CHILD_ROOT, root.path())
            .env(CHILD_URL, server.url())
            .stdout(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    while !root.path().join("reply_lost").exists() {
        assert!(
            child.0.try_wait().unwrap().is_none(),
            "sender exited before the fault"
        );
        assert!(
            Instant::now() < deadline,
            "sender did not observe the fault"
        );
        thread::sleep(Duration::from_millis(10));
    }
    child.0.kill().unwrap();
    assert!(!child.0.wait().unwrap().success());

    let mut resumed = open(root.path(), DISK);
    assert_eq!(resumed.stats().buffered_rows, 1);
    resumed.flush(&mut server.client()).unwrap();
    assert_eq!(resumed.stats().rows_sent, 1);
    let state = server.lock();
    let writes = state.writes();
    assert_eq!(writes.len(), 2);
    assert_eq!(
        writes[0], writes[1],
        "replay must reuse the request id and body"
    );
    assert_eq!(state.by_name(TABLE).rows.len(), 1);
    // The restart replays the persisted request: it does not ensure the table again.
    assert_eq!(state.count("table.describe"), 1);
    assert_eq!(state.count("table.create"), 1);
}

#[test]
fn restart_replays_the_same_body_after_an_untrustworthy_reply() {
    for fault in [
        Fault::Disconnect,
        Fault::Unknown,
        Fault::Partial,
        Fault::WrongIdentity,
    ] {
        let server = Server::start();
        server.lock().fault = Some(fault);
        let root = Temp::new();
        let mut client = server.client();
        {
            let mut queue = open(root.path(), DISK);
            queue.enqueue(batch(&["one", "two"])).unwrap();
            assert!(queue.flush_step(&mut client).is_err(), "{fault:?}");
            assert_eq!(queue.stats().buffered_rows, 2);
            assert_eq!(queue.stats().rows_sent, 0);
            assert_eq!(queue.stats().rows_dropped, 0);
        }

        let mut resumed = open(root.path(), DISK);
        assert!(resumed.flush_step(&mut server.client()).unwrap());
        assert_eq!(resumed.stats().buffered_rows, 0);
        drop(resumed);
        let final_queue = open(root.path(), DISK);
        assert_eq!(final_queue.stats().rows_sent, 2);
        assert_eq!(final_queue.stats().rows_dropped, 0);
        let state = server.lock();
        let writes = state.writes();
        assert_eq!(writes.len(), 2, "{fault:?}");
        assert_eq!(writes[0], writes[1], "{fault:?}");
        assert_eq!(state.by_name(TABLE).rows.len(), 2, "{fault:?}");
    }
}

#[test]
fn a_recovered_terminal_rejection_releases_the_next_batch() {
    let server = Server::start();
    server.lock().fault = Some(Fault::Disconnect);
    let root = Temp::new();
    let mut invalid = batch(&["invalid"]);
    // The count column is int64: the table rejects this row every time.
    invalid.rows[0].insert("count".into(), json!("not a number"));
    {
        let mut queue = open(root.path(), DISK);
        queue.enqueue(invalid).unwrap();
        queue.enqueue(batch(&["independent"])).unwrap();
        assert!(queue.flush_step(&mut server.client()).is_err());
        assert_eq!(queue.stats().buffered_rows, 2);
        assert_eq!(queue.stats().rows_dropped, 0);
    }
    let mut resumed = open(root.path(), DISK);
    let mut client = server.client();
    let error = resumed.flush_step(&mut client).unwrap_err();
    assert!(error.to_string().contains("validation_error, not_applied"));
    assert_eq!(resumed.stats().rows_dropped, 1);
    assert!(resumed.flush_step(&mut client).unwrap());
    assert_eq!(resumed.stats().rows_sent, 1);
    assert_eq!(resumed.stats().buffered_rows, 0);
    let state = server.lock();
    let writes = state.writes();
    // Lost reply, replay of the recorded rejection, one fresh request after the table was
    // ensured again, then the independent batch.
    assert_eq!(writes.len(), 4);
    assert_eq!(writes[0], writes[1]);
    assert_ne!(request_id(&writes[1]), request_id(&writes[2]));
    assert_eq!(write_rows(&writes[1]).1, write_rows(&writes[2]).1);
    assert_eq!(
        state.by_name(TABLE).rows.keys().collect::<Vec<_>>(),
        ["independent"]
    );
}

// ---------------------------------------------------------------------------------------
// Splitting at limits
// ---------------------------------------------------------------------------------------

#[test]
fn a_definitive_row_limit_splits_the_batch_until_it_fits() {
    let server = Server::start();
    server.lock().row_limit = Some(2);
    let root = Temp::new();
    let mut client = server.client();
    let mut queue = open(root.path(), DISK);
    queue.enqueue(batch(&["a", "b", "c", "d", "e"])).unwrap();
    queue.flush(&mut client).unwrap();
    assert_eq!(queue.stats().rows_sent, 5);
    assert_eq!(queue.stats().rows_dropped, 0);
    assert_eq!(queue.stats().buffered_rows, 0);
    let state = server.lock();
    assert_eq!(
        state.by_name(TABLE).rows.keys().collect::<Vec<_>>(),
        ["a", "b", "c", "d", "e"]
    );
    let accepted: Vec<usize> = state
        .operations("table.insert_many")
        .iter()
        .filter(|request| request.status == 200)
        .map(|request| write_rows(&request.body).1.len())
        .collect();
    assert!(accepted.iter().all(|rows| *rows <= 2), "{accepted:?}");
    assert_eq!(accepted.iter().sum::<usize>(), 5);
    assert!(
        state
            .operations("table.insert_many")
            .iter()
            .any(|request| request.status == 413),
        "the first request was over the limit"
    );
}

#[test]
fn a_row_of_a_megabyte_the_server_refuses_for_its_size_is_dropped_and_the_others_still_arrive() {
    let server = Server::start();
    // Small batches pass; the batch of five is over the limit, and so is the huge row alone.
    server.lock().byte_limit = Some(400_000);
    let root = Temp::new();
    let mut client = planted_client(&server);
    let mut queue = open(root.path(), DISK);
    let mut huge = batch(&["huge"]);
    huge.rows[0].insert("note".into(), json!("x".repeat(1_100_000)));
    let mut rows = batch(&["a", "b", "c"]).rows;
    rows.extend(huge.rows);
    rows.extend(batch(&["e"]).rows);
    queue
        .enqueue(Batch {
            table: spec(TABLE),
            rows,
        })
        .unwrap();
    let mut errors = Vec::new();
    for _ in 0..24 {
        match queue.flush_step(&mut client) {
            Ok(true) => (),
            Ok(false) => break,
            Err(error) => errors.push(error),
        }
    }
    assert_eq!(errors.len(), 1, "{errors:?}");
    let text = errors[0].to_string();
    assert!(text.contains("limit_exceeded, not_applied"), "{text}");
    assert!(text.contains("mutation memory limit"), "{text}");
    assert_eq!(Permanent::of(&errors[0]), None);
    assert_eq!(queue.stats().rows_dropped, 1);
    assert_eq!(queue.stats().rows_sent, 4);
    assert_eq!(queue.stats().buffered_rows, 0);
    assert_eq!(
        server.lock().by_name(TABLE).rows.keys().collect::<Vec<_>>(),
        ["a", "b", "c", "e"]
    );
    // The batch was split on the way (a 413 for several rows), and the huge row, alone,
    // was refused once and not tried again.
    let writes = writes_since(&server, 0);
    assert_eq!(writes[0].1, 413);
    assert_eq!(writes[0].2.len(), 5);
    let alone: Vec<_> = writes
        .iter()
        .filter(|(_, status, keys)| *status == 413 && keys.len() == 1)
        .collect();
    assert_eq!(alone.len(), 1, "{writes:?}");
    assert_eq!(alone[0].2, ["huge"]);
    assert_secret_absent(root.path(), PLANTED, &[], &[&text]);
}

#[test]
fn requests_stay_within_the_public_row_and_byte_limits() {
    let server = Server::start();
    let root = Temp::new();
    let mut queue = open(root.path(), DISK);
    let keys: Vec<_> = (0..10_001).map(|key| format!("n{key}")).collect();
    let keys: Vec<_> = keys.iter().map(String::as_str).collect();
    queue.enqueue(batch(&keys)).unwrap();
    let wide = spec_with("wide", &[("message", "utf8")]);
    let mut large = batch_in(wide, &["wide_1", "wide_2"]);
    for row in &mut large.rows {
        row.insert("message".to_owned(), json!("x".repeat(4 * 1024 * 1024)));
    }
    queue.enqueue(large).unwrap();
    let mut client = server.client();
    queue.flush(&mut client).unwrap();
    assert_eq!(queue.stats().rows_sent, 10_003);
    let state = server.lock();
    let writes = state.operations("table.insert_many");
    // The real server enforces 10,000 rows and 8 MiB: no request may have been refused.
    assert!(writes.iter().all(|request| request.status == 200));
    let sizes: Vec<_> = writes
        .iter()
        .map(|request| {
            assert!(request.body.len() <= 8 * 1024 * 1024);
            write_rows(&request.body).1.len()
        })
        .collect();
    assert_eq!(sizes, [10_000, 1, 1, 1]);
}

// ---------------------------------------------------------------------------------------
// Ensuring the table
// ---------------------------------------------------------------------------------------

#[test]
fn creating_a_missing_table_sends_the_key_and_every_nullable_column() {
    let server = Server::start();
    let specs = planned(json!({
        "target": {"url": "http://127.0.0.1:9", "token": "t"},
        "name": "api-eu-1", "labels": {"team": "core"}, "cloud_labels": false,
        "preset": "minimal", "rename": {"id": "row_id", "ts": "at"}
    }));
    assert_eq!(specs.len(), 1);
    let spec = &specs[0];
    let id = server.client().ensure_table(spec).unwrap();

    let state = server.lock();
    let sequence: Vec<_> = state
        .requests
        .iter()
        .map(|r| r.operation.as_str())
        .collect();
    assert_eq!(sequence, ["table.describe", "table.create"]);
    let create: Value = serde_json::from_slice(&state.operations("table.create")[0].body).unwrap();
    let payload = &create["payload"];
    assert_eq!(payload["name"], TABLE);
    assert_eq!(payload["key"], "row_id");
    assert_eq!(payload["format"], "parquet");
    let schema = payload["schema"].as_object().unwrap();
    assert_eq!(schema["row_id"], "utf8");
    assert_eq!(schema["at"], "int64");
    assert_eq!(schema["name"], "utf8");
    assert_eq!(schema["team"], "utf8");
    assert_eq!(schema["cpu_used_pct"], "float64");
    assert!(!schema.contains_key("cgroup_path"));
    let expected: BTreeSet<_> = schema
        .keys()
        .filter(|column| !["row_id", "at", "host", "category"].contains(&column.as_str()))
        .cloned()
        .collect();
    let sent: BTreeSet<_> = payload["nullable_columns"]
        .as_array()
        .unwrap()
        .iter()
        .map(|column| column.as_str().unwrap().to_owned())
        .collect();
    assert_eq!(sent, expected);
    assert!(sent.contains("name") && sent.contains("cpu_user_pct") && sent.contains("team"));
    let table = state.by_name(TABLE);
    assert_eq!(table.id, id.to_string());
    assert_eq!(table.nullable, expected);
}

#[test]
fn reconciling_adds_only_the_missing_columns_one_by_one_as_nullable() {
    let server = Server::start();
    let id = server.lock().add_table(
        TABLE,
        "id",
        &[
            ("id", "utf8"),
            ("count", "int64"),
            ("a", "utf8"),
            ("other", "utf8"),
        ],
        &["a", "other"],
    );
    let spec = spec_with(TABLE, &[("a", "utf8"), ("b", "float64"), ("c", "bool")]);
    let client = server.client();
    assert_eq!(client.ensure_table(&spec).unwrap().to_string(), id);
    {
        let state = server.lock();
        assert_eq!(state.count("table.create"), 0);
        let adds: Vec<Value> = state
            .operations("table.add_column")
            .iter()
            .map(|request| {
                serde_json::from_slice::<Value>(&request.body).unwrap()["payload"].clone()
            })
            .collect();
        assert_eq!(
            adds,
            [
                json!({"table_id": id, "column": "b", "type": "float64"}),
                json!({"table_id": id, "column": "c", "type": "bool"}),
                json!({"table_id": id, "column": "note", "type": "utf8"}),
            ]
        );
        let table = state.by_name(TABLE);
        assert_eq!(table.schema["b"], "float64");
        assert!(
            ["b", "c", "note", "a", "other"]
                .iter()
                .all(|c| table.nullable.contains(*c))
        );
        assert!(!table.nullable.contains("id") && !table.nullable.contains("count"));
    }
    let before = server.requests();
    client.ensure_table(&spec).unwrap();
    assert_eq!(since(&server, before), ops(&[("table.describe", 200)]));
}

#[test]
fn a_table_that_cannot_hold_the_rows_is_refused_without_changing_it() {
    type Setup = fn(&mut State);
    let cases: [(&str, Setup, &str); 5] = [
        (
            "key is another type",
            |s| {
                s.add_table(
                    TABLE,
                    "ts",
                    &[("id", "utf8"), ("ts", "int64"), ("count", "int64")],
                    &["id", "count"],
                );
            },
            r#"its primary key is the int64 column "ts", but the monitor needs the utf8 column "id""#,
        ),
        (
            "key is another column",
            |s| {
                s.add_table(
                    TABLE,
                    "uid",
                    &[("uid", "utf8"), ("id", "utf8"), ("count", "int64")],
                    &["id", "count"],
                );
            },
            r#"its primary key is the utf8 column "uid", but the monitor needs the utf8 column "id""#,
        ),
        (
            "type mismatch",
            |s| {
                s.add_table(TABLE, "id", &[("id", "utf8"), ("count", "utf8")], &[]);
            },
            r#"column "count" is utf8, but the monitor writes int64"#,
        ),
        (
            "foreign column that is not nullable",
            |s| {
                s.add_table(
                    TABLE,
                    "id",
                    &[("id", "utf8"), ("count", "int64"), ("legacy", "int64")],
                    &[],
                );
            },
            r#"column "legacy" is not nullable, so rows that do not carry it would be rejected"#,
        ),
        (
            "no room",
            |s| {
                let mut schema: Vec<(String, &str)> =
                    vec![("id".into(), "utf8"), ("count".into(), "int64")];
                schema.extend((0..125).map(|index| (format!("c{index:03}"), "utf8")));
                let schema: Vec<(&str, &str)> =
                    schema.iter().map(|(c, t)| (c.as_str(), *t)).collect();
                let nullable: Vec<&str> = schema.iter().skip(2).map(|(c, _)| *c).collect();
                s.add_table(TABLE, "id", &schema, &nullable);
            },
            "NO ROOM",
        ),
    ];
    // Two missing columns are needed: `note` and `extra`.
    let needs = spec_with(TABLE, &[("extra", "utf8")]);
    for (case, setup, message) in cases {
        let server = Server::start();
        setup(&mut server.lock());
        let before = server.lock().by_name(TABLE).descriptor();
        let error = server.client().ensure_table(&needs).unwrap_err();
        let text = conflict_message(&error);
        assert!(text.starts_with(r#"table "monitor": "#), "{case}: {text}");
        if message == "NO ROOM" {
            assert_no_room(text, TABLE, 2, 1);
        } else {
            assert!(text.contains(message), "{case}: {text}");
        }
        let state = server.lock();
        assert_eq!(state.count("table.create"), 0, "{case}");
        assert_eq!(state.count("table.add_column"), 0, "{case}");
        assert_eq!(state.by_name(TABLE).descriptor(), before, "{case}");
    }
}

#[test]
fn a_table_with_exactly_enough_free_columns_is_extended() {
    let server = Server::start();
    {
        let mut schema: Vec<(String, &str)> =
            vec![("id".into(), "utf8"), ("count".into(), "int64")];
        schema.extend((0..124).map(|index| (format!("c{index:03}"), "utf8")));
        let schema: Vec<(&str, &str)> = schema.iter().map(|(c, t)| (c.as_str(), *t)).collect();
        let nullable: Vec<&str> = schema.iter().skip(2).map(|(c, _)| *c).collect();
        server.lock().add_table(TABLE, "id", &schema, &nullable);
    }
    server
        .client()
        .ensure_table(&spec_with(TABLE, &[("extra", "utf8")]))
        .unwrap();
    assert_eq!(server.lock().by_name(TABLE).schema.len(), 128);
}

#[test]
fn inspecting_a_table_reports_the_plan_without_changing_anything() {
    let server = Server::start();
    let client = server.client();
    let wanted = spec_with(TABLE, &[("extra", "utf8")]);

    let missing = client.inspect_table(&wanted).unwrap();
    assert!(!missing.exists && missing.add.is_empty() && missing.conflict.is_none());
    assert_eq!(missing.free, 128 - wanted.schema.len());

    server.lock().add_table(
        TABLE,
        "id",
        &[("id", "utf8"), ("count", "int64"), ("note", "utf8")],
        &["note"],
    );
    let present = client.inspect_table(&wanted).unwrap();
    assert!(present.exists && present.conflict.is_none());
    assert_eq!(present.add, ["extra"]);
    assert_eq!(present.free, 128 - 4);

    server
        .lock()
        .by_name_mut(TABLE)
        .schema
        .insert("count".into(), "utf8".into());
    let conflicting = client.inspect_table(&wanted).unwrap();
    assert!(conflicting.exists);
    assert!(
        conflicting
            .conflict
            .as_deref()
            .unwrap()
            .contains(r#"column "count" is utf8, but the monitor writes int64"#)
    );
    let state = server.lock();
    assert_eq!(state.count("table.create"), 0);
    assert_eq!(state.count("table.add_column"), 0);
    assert_eq!(state.requests.len(), 3);
}

#[test]
fn losing_a_create_race_describes_again_and_reconciles_the_winners_table() {
    let server = Server::start();
    server.lock().hooks.push((
        "table.create".into(),
        Box::new(|state| {
            // Another host creates the table with fewer columns first.
            state.add_table(TABLE, "id", &[("id", "utf8"), ("count", "int64")], &[]);
        }),
    ));
    let id = server.client().ensure_table(&spec(TABLE)).unwrap();
    let state = server.lock();
    let sequence: Vec<_> = state
        .requests
        .iter()
        .map(|r| (r.operation.as_str(), r.status))
        .collect();
    assert_eq!(
        sequence,
        [
            ("table.describe", 404),
            ("table.create", 409),
            ("table.describe", 200),
            ("table.add_column", 200),
            ("table.describe", 200),
        ]
    );
    assert_eq!(state.names[TABLE], id.to_string());
    assert!(state.by_name(TABLE).nullable.contains("note"));
}

#[test]
fn losing_a_create_race_to_an_incompatible_table_is_a_conflict() {
    let server = Server::start();
    server.lock().hooks.push((
        "table.create".into(),
        Box::new(|state| {
            state.add_table(TABLE, "id", &[("id", "utf8"), ("count", "utf8")], &[]);
        }),
    ));
    let error = server.client().ensure_table(&spec(TABLE)).unwrap_err();
    assert!(conflict_message(&error).contains(r#"column "count" is utf8"#));
    assert_eq!(server.count("table.add_column"), 0);
}

#[test]
fn losing_an_add_column_race_describes_again_and_continues() {
    let server = Server::start();
    server
        .lock()
        .add_table(TABLE, "id", &[("id", "utf8"), ("count", "int64")], &[]);
    server.lock().hooks.push((
        "table.add_column".into(),
        Box::new(|state| {
            // Another host adds `extra`, the first column this host would add.
            state.add_column(TABLE, "extra", "utf8", true);
        }),
    ));
    server
        .client()
        .ensure_table(&spec_with(TABLE, &[("extra", "utf8")]))
        .unwrap();
    let state = server.lock();
    let sequence: Vec<_> = state
        .requests
        .iter()
        .map(|r| (r.operation.as_str(), r.status))
        .collect();
    assert_eq!(
        sequence,
        [
            ("table.describe", 200),
            ("table.add_column", 400),
            ("table.add_column", 200),
            ("table.describe", 200),
        ]
    );
    assert!(state.by_name(TABLE).schema.contains_key("extra"));
    assert!(state.by_name(TABLE).schema.contains_key("note"));
}

#[test]
fn the_table_id_is_cached_so_a_later_push_sends_one_request() {
    let server = Server::start();
    let root = Temp::new();
    let mut client = server.client();
    let mut queue = open(root.path(), DISK);

    queue.enqueue(batch(&["one"])).unwrap();
    queue.flush(&mut client).unwrap();
    assert_eq!(
        since(&server, 0),
        ops(&[
            ("table.describe", 404),
            ("table.create", 200),
            ("table.insert_many", 200)
        ])
    );

    let before = server.requests();
    queue.enqueue(batch(&["two"])).unwrap();
    queue.flush(&mut client).unwrap();
    assert_eq!(since(&server, before), ops(&[("table.insert_many", 200)]));

    // The same table with another set of needed columns is ensured again.
    let before = server.requests();
    queue
        .enqueue(batch_in(spec_with(TABLE, &[("extra", "utf8")]), &["three"]))
        .unwrap();
    queue.flush(&mut client).unwrap();
    assert_eq!(
        since(&server, before),
        ops(&[
            ("table.describe", 200),
            ("table.add_column", 200),
            ("table.describe", 200),
            ("table.insert_many", 200)
        ])
    );

    // A restarted sender has an empty cache and checks the table once.
    drop(queue);
    let again = Temp::new();
    let mut restarted = open(again.path(), DISK);
    let before = server.requests();
    restarted.enqueue(batch(&["four"])).unwrap();
    restarted.flush(&mut client).unwrap();
    assert_eq!(
        since(&server, before),
        ops(&[("table.describe", 200), ("table.insert_many", 200)])
    );
    assert_eq!(server.lock().by_name(TABLE).rows.len(), 4);
}

#[test]
fn a_write_to_a_dropped_table_ensures_it_again_once_and_delivers() {
    let server = Server::start();
    let root = Temp::new();
    let mut client = server.client();
    let mut queue = open(root.path(), DISK);
    queue.enqueue(batch(&["before"])).unwrap();
    queue.flush(&mut client).unwrap();
    server.lock().drop_table(TABLE);

    let skip = server.requests();
    queue.enqueue(batch(&["after"])).unwrap();
    queue.flush(&mut client).unwrap();
    assert_eq!(
        since(&server, skip),
        ops(&[
            ("table.insert_many", 404),
            ("table.describe", 404),
            ("table.create", 200),
            ("table.insert_many", 200),
        ])
    );
    assert_eq!(queue.stats().rows_sent, 2);
    assert_eq!(queue.stats().rows_dropped, 0);
    let state = server.lock();
    assert_eq!(
        state.by_name(TABLE).rows.keys().collect::<Vec<_>>(),
        ["after"]
    );
    let writes = state.writes();
    assert_ne!(request_id(&writes[1]), request_id(&writes[2]));
}

#[test]
fn a_validation_error_on_a_write_ensures_the_table_again_once_and_delivers() {
    let server = Server::start();
    let root = Temp::new();
    let mut client = server.client();
    let mut queue = open(root.path(), DISK);
    queue.enqueue(batch(&["before"])).unwrap();
    queue.flush(&mut client).unwrap();
    {
        // The schema changed underneath: `note` is gone.
        let mut state = server.lock();
        let table = state.by_name_mut(TABLE);
        table.schema.remove("note");
        table.nullable.remove("note");
        table.column_ids.remove("note");
    }
    let mut noted = batch(&["after"]);
    noted.rows[0].insert("note".into(), json!("hello"));
    let skip = server.requests();
    queue.enqueue(noted).unwrap();
    queue.flush(&mut client).unwrap();
    assert_eq!(
        since(&server, skip),
        ops(&[
            ("table.insert_many", 400),
            ("table.describe", 200),
            ("table.add_column", 200),
            ("table.describe", 200),
            ("table.insert_many", 200),
        ])
    );
    assert_eq!(queue.stats().rows_sent, 2);
    assert_eq!(server.lock().by_name(TABLE).rows["after"]["note"], "hello");
}

#[test]
fn a_second_rejection_after_ensuring_again_settles_the_batch_as_rejected() {
    let server = Server::start();
    let root = Temp::new();
    let mut client = server.client();
    let mut queue = open(root.path(), DISK);
    let mut bad = batch(&["bad"]);
    bad.rows[0].insert("count".into(), json!("text"));
    queue.enqueue(bad).unwrap();
    let skip = server.requests();
    let error = queue.flush_step(&mut client).unwrap_err();
    assert!(error.to_string().contains("rejected by Nabedra"), "{error}");
    assert_eq!(queue.stats().rows_dropped, 1);
    assert_eq!(queue.stats().buffered_rows, 0);
    // describe + create to bind, the rejected write, one describe, the rejected retry.
    assert_eq!(
        since(&server, skip),
        ops(&[
            ("table.describe", 404),
            ("table.create", 200),
            ("table.insert_many", 400),
            ("table.describe", 200),
            ("table.insert_many", 400),
        ])
    );
}

#[test]
fn a_reconcile_conflict_while_writing_keeps_the_rows_and_does_not_loop() {
    let server = Server::start();
    let root = Temp::new();
    let mut client = server.client();
    let mut queue = open(root.path(), DISK);
    queue.enqueue(batch(&["before"])).unwrap();
    queue.flush(&mut client).unwrap();
    {
        let mut state = server.lock();
        state.drop_table(TABLE);
        state.add_table(TABLE, "id", &[("id", "utf8"), ("count", "utf8")], &[]);
    }
    let skip = server.requests();
    queue.enqueue(batch(&["after"])).unwrap();
    let error = queue.flush_step(&mut client).unwrap_err();
    assert!(
        error.to_string().contains(r#"column "count" is utf8"#),
        "{error}"
    );
    assert_eq!(queue.stats().buffered_rows, 1);
    assert_eq!(queue.stats().rows_dropped, 0);
    assert_eq!(
        since(&server, skip),
        ops(&[("table.insert_many", 404), ("table.describe", 200)])
    );

    // An operator fixes the table: the next attempt delivers.
    server
        .lock()
        .by_name_mut(TABLE)
        .schema
        .insert("count".into(), "int64".into());
    queue.flush(&mut client).unwrap();
    assert_eq!(queue.stats().buffered_rows, 0);
    assert_eq!(queue.stats().rows_sent, 2);
    assert!(server.lock().by_name(TABLE).rows.contains_key("after"));
}

#[test]
fn a_rejected_token_keeps_the_rows_and_reports_an_error() {
    let server = Server::start();
    let root = Temp::new();
    let mut client = Client::new(&TargetConfig {
        token: "wrong".into(),
        ..server.target()
    })
    .unwrap();
    assert!(client.probe().is_err());
    let mut queue = open(root.path(), DISK);
    queue.enqueue(batch(&["kept"])).unwrap();
    let error = queue.flush_step(&mut client).unwrap_err();
    assert!(error.to_string().contains("401"), "{error}");
    assert_eq!(queue.stats().buffered_rows, 1);
    assert_eq!(queue.stats().rows_dropped, 0);
    assert_eq!(server.count("table.insert_many"), 0);
    assert!(server.lock().names.is_empty());
}

#[test]
fn readiness_with_an_empty_body_and_no_version_header_is_accepted() {
    let server = Server::start();
    let mut client = server.client();
    let probe = client.probe().unwrap();
    assert_eq!(probe["ready"], true);
    assert_eq!(probe["authenticated"], true);
    assert_eq!(probe["server_version"], Value::Null);
    assert_eq!(probe["max_batch_rows"], 10_000);
    assert_eq!(probe["max_request_bytes"], 8 * 1024 * 1024);
}

#[test]
fn the_write_probe_creates_and_drops_a_scratch_table() {
    let server = Server::start();
    let mut client = server.client();
    assert_eq!(client.probe_write().unwrap()["can_create_tables"], true);
    let state = server.lock();
    assert_eq!(state.count("table.create"), 1);
    assert_eq!(state.count("table.drop"), 1);
    assert!(state.names.is_empty(), "the scratch table was left behind");
}

// ---------------------------------------------------------------------------------------
// Duplicate keys, destination changes, budget
// ---------------------------------------------------------------------------------------

#[test]
fn a_duplicate_without_a_receipt_requires_every_row_and_value() {
    let server = Server::start();
    let root = Temp::new();
    let mut client = server.client();
    let mut queue = open(root.path(), DISK);
    for (keys, mismatch, sent, dropped) in [
        (["same_1", "same_2"], None, 2, 0),
        (["missing_1", "missing_2"], Some("missing"), 3, 2),
        (["changed_1", "changed_2"], Some("changed"), 4, 4),
        (["extra_1", "extra_2"], Some("extra"), 5, 6),
    ] {
        queue.enqueue(batch(&keys)).unwrap();
        server.lock().fault = Some(Fault::Disconnect);
        assert!(queue.flush_step(&mut client).is_err());
        {
            let mut state = server.lock();
            // The server lost its record of the request, so the replay is a plain duplicate.
            state.decisions.clear();
            let table = state.by_name_mut(TABLE);
            match mismatch {
                None => (),
                Some("missing") => {
                    table.rows.remove(keys[1]);
                }
                Some("changed") => {
                    table.rows.get_mut(keys[1]).unwrap()["count"] = json!(9);
                }
                Some(_) => {
                    table
                        .rows
                        .get_mut(keys[1])
                        .unwrap()
                        .insert("note".into(), json!("stale"));
                }
            }
        }
        if mismatch.is_none() {
            assert!(queue.flush_step(&mut client).unwrap());
        } else {
            let independent = batch_in(spec("independent"), &[keys[0]]);
            queue.enqueue(independent).unwrap();
            let before = queue.stats().rows_sent;
            let error = queue.flush_step(&mut client).unwrap_err();
            assert!(
                error.to_string().contains("conflicts with stored rows"),
                "{error}"
            );
            assert_eq!(queue.stats().rows_sent, before);
            assert_eq!(queue.stats().buffered_rows, 1);
            assert!(queue.flush_step(&mut client).unwrap());
        }
        assert_eq!(queue.stats().rows_sent, sent);
        assert_eq!(queue.stats().rows_dropped, dropped);
    }
    assert!(server.count("query.collect") >= 4);
}

#[test]
fn the_same_key_twice_in_one_batch_is_rejected_not_retried() {
    let server = Server::start();
    let root = Temp::new();
    let mut client = server.client();
    let mut queue = open(root.path(), DISK);
    queue.enqueue(batch(&["twin", "twin"])).unwrap();
    let error = queue.flush_step(&mut client).unwrap_err();
    assert!(
        error.to_string().contains("conflicts with stored rows"),
        "{error}"
    );
    assert_eq!(queue.stats().rows_dropped, 2);
    assert_eq!(queue.stats().buffered_rows, 0);
    assert!(server.rows(TABLE).is_empty());
}

#[test]
fn a_destination_change_rebinds_the_waiting_rows_to_the_new_target() {
    let source = Server::start();
    let destination = Server::start();
    source.lock().fault = Some(Fault::Disconnect);
    let root = Temp::new();
    let mut queue = open(root.path(), DISK);
    queue.enqueue(batch(&["sample"])).unwrap();
    assert!(queue.flush_step(&mut source.client()).is_err());
    assert!(queue.flush_step(&mut destination.client()).unwrap());
    assert_eq!(source.rows(TABLE), destination.rows(TABLE));
    assert_ne!(source.writes()[0], destination.writes()[0]);
    // The destination had no such table: it was created there.
    assert_eq!(destination.count("table.create"), 1);
    assert_eq!(queue.stats().rows_sent, 1);
}

#[test]
fn queue_budget_evicts_oldest_and_keeps_counters_through_restart() {
    let server = Server::start();
    let root = Temp::new();
    {
        let mut queue = open(root.path(), DISK);
        assert!(Sink::open(root.path(), DISK).is_err());
        // The smallest buffer a config allows holds one batch of 600 KiB, not two.
        let large = |key: &str| {
            let mut large = batch(&[key]);
            large.rows[0].insert("note".into(), json!("x".repeat(600 * 1024)));
            large
        };
        queue.set_max_disk(MIN_BUFFER).unwrap();
        queue.enqueue(large("old")).unwrap();
        assert_eq!(queue.stats().buffered_rows, 1);
        assert_eq!(queue.stats().rows_dropped, 0);
        queue.enqueue(large("new")).unwrap();
        assert_eq!(queue.stats().buffered_rows, 1);
        assert_eq!(queue.stats().rows_dropped, 1);
        assert!(queue.stats().buffered_bytes <= MIN_BUFFER);
    }
    let mut queue = open(root.path(), DISK);
    queue.flush(&mut server.client()).unwrap();
    assert_eq!(queue.stats().rows_dropped, 1);
    assert_eq!(queue.stats().rows_sent, 1);
    let state = server.lock();
    assert!(state.by_name(TABLE).rows.contains_key("new"));
    assert!(!state.by_name(TABLE).rows.contains_key("old"));
}

// ---------------------------------------------------------------------------------------
// The daemon and the binary
// ---------------------------------------------------------------------------------------

#[test]
fn a_daemon_exits_on_an_index_write_failure_and_recovers_the_acknowledged_batch() {
    let server = Server::start();
    let root = Temp::new();
    let mut queue = open(root.path(), DISK);
    queue.enqueue(batch(&["committed"])).unwrap();
    drop(queue);
    let (arrived, release) = server.stall_next_write();
    let config = daemon_config(&server, "fixture");
    // A write that exceeds RLIMIT_FSIZE fails with EFBIG once the process ignores
    // SIGXFSZ, which its default action would turn into a kill. The limit is lowered to
    // the journal's size while the reply is held back, after the request was prepared
    // (journaled) and before the settlement can be appended.
    let mut daemon = start_daemon_with(&root, &config, |command| {
        use std::os::unix::process::CommandExt;
        unsafe {
            command.pre_exec(|| {
                libc::signal(libc::SIGXFSZ, libc::SIG_IGN);
                Ok(())
            });
        }
    });
    arrived.recv_timeout(Duration::from_secs(20)).unwrap();
    let journal = fs::metadata(root.path().join("spool/journal"))
        .unwrap()
        .len();
    assert!(journal > 0);
    let limit = libc::rlimit {
        rlim_cur: journal,
        rlim_max: journal,
    };
    let set = unsafe {
        libc::prlimit(
            daemon.0.id() as libc::pid_t,
            libc::RLIMIT_FSIZE,
            &limit,
            std::ptr::null_mut(),
        )
    };
    assert_eq!(set, 0, "{}", std::io::Error::last_os_error());
    release.send(()).unwrap();
    let status = wait_for("daemon did not exit after the sink failed", || {
        daemon.0.try_wait().unwrap()
    });
    // A failed write is an error, not a halt: the service restarts it.
    assert_eq!(status.code(), Some(1), "{status:?}");
    assert!(read_status(&root).is_none_or(|state| state.get("halted").is_none()));
    let log = stderr_logs(&root);
    assert!(log.contains("spool write"), "{log}");

    let mut restarted = start_daemon(&root, &config);
    wait_for("the restarted daemon did not confirm the batch", || {
        let status = read_status(&root)?;
        (status["rows_sent"] == 1 && status["buffered_rows"] == 0).then_some(())
    });
    assert!(stop_daemon(&mut restarted).success());
    let queue = open(root.path(), DISK);
    assert_eq!(queue.stats().rows_sent, 1);
    assert_eq!(queue.stats().rows_dropped, 0);
    let writes = server.writes();
    assert_eq!(writes.len(), 2);
    assert_eq!(writes[0], writes[1]);
    assert_eq!(server.rows(TABLE).len(), 1);
}

#[test]
fn a_manual_sample_cannot_send_another_targets_backlog() {
    let source = Server::start();
    let destination = Server::start();
    source.lock().fault = Some(Fault::Disconnect);
    let root = Temp::new();
    let send_sample = |server: &Server, host| {
        let mut config = daemon_config(server, host);
        config["collect"]["agent"] = json!(true);
        monitor_command(&root, &config)
            .args(["test", "--send"])
            .output()
            .unwrap()
    };
    assert!(!send_sample(&source, "source").status.success());
    let result = send_sample(&destination, "destination");
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    assert_eq!(destination.writes().len(), 1);
    let result = send_sample(&source, "source");
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    // The failed run left nothing to replay: the second run to the source is a fresh
    // sample, not the first one again.
    let writes = source.writes();
    assert_eq!(writes.len(), 2);
    assert_ne!(request_id(&writes[0]), request_id(&writes[1]));
    assert_ne!(writes[0], writes[1]);
    assert_eq!(manual_buffered(&root, &source), 0);
    assert_eq!(manual_buffered(&root, &destination), 0);
}

/// Daemon config for the clock tests: cpu every second, memory every two.
fn clock_config(server: &Server, memory_table: Option<&str>) -> Value {
    let mut config = daemon_config(server, "clock-host");
    config["name"] = json!("clock-test");
    config["every"] = json!("1h");
    config["collect"]["cpu"] = json!({"every": "1s"});
    config["collect"]["memory"] = json!({"every": "2s"});
    if let Some(table) = memory_table {
        config["collect"]["memory"]["table"] = json!(table);
    }
    config
}

fn run_clock(server: &Server, config: &Value, wanted_cpu_rows: usize) -> Temp {
    let root = Temp::with_proc();
    let mut daemon = start_daemon(&root, config);
    wait_for("the daemon did not deliver enough ticks", || {
        let state = server.state.lock().unwrap();
        let cpu = state
            .writes()
            .iter()
            .flat_map(|body| write_rows(body).1)
            .filter(|row| row["category"] == "cpu")
            .count();
        (cpu >= wanted_cpu_rows).then_some(())
    });
    assert!(stop_daemon(&mut daemon).success());
    root
}

#[test]
fn categories_run_at_their_own_rate_on_one_clock_and_share_a_request_per_tick() {
    let server = Server::start();
    run_clock(&server, &clock_config(&server, None), 4);

    let state = server.lock();
    let writes = state.writes();
    let mut ticks = Vec::new();
    let mut ids = BTreeSet::new();
    let mut request_ids = BTreeSet::new();
    for body in &writes {
        assert!(request_ids.insert(request_id(body)));
        let (_, rows) = write_rows(body);
        // Rows of one tick share one ts, and one tick is one request.
        let ts = rows[0]["ts"].as_i64().unwrap();
        assert!(rows.iter().all(|row| row["ts"].as_i64() == Some(ts)));
        let categories: Vec<_> = rows
            .iter()
            .map(|row| row["category"].as_str().unwrap())
            .collect();
        assert!(
            categories == ["cpu"] || categories == ["cpu", "memory"],
            "{categories:?}"
        );
        for row in &rows {
            let category = row["category"].as_str().unwrap();
            assert_eq!(row["host"], "clock-host");
            assert_eq!(row["name"], "clock-test");
            assert!(ids.insert(row["id"].as_str().unwrap().to_owned()));
            for (column, value) in row {
                assert!(!value.is_null(), "{column} was sent as null");
                assert!(
                    ["id", "ts", "host", "category", "name"].contains(&column.as_str())
                        || column.starts_with(&format!("{category}_")),
                    "{category} row carries {column}"
                );
            }
        }
        ticks.push((ts, categories.len()));
    }
    assert!(
        ticks.windows(2).all(|pair| pair[0].0 < pair[1].0),
        "ticks must be ordered"
    );
    assert_eq!(
        ticks
            .iter()
            .map(|tick| tick.0)
            .collect::<BTreeSet<_>>()
            .len(),
        writes.len()
    );
    assert_eq!(ticks[0].1, 2, "all categories start on the same tick");
    let cpu = ticks.len();
    let memory = ticks.iter().filter(|tick| tick.1 == 2).count();
    assert!(cpu >= 4);
    assert!(memory >= 2 && memory < cpu, "memory {memory} cpu {cpu}");
    assert!(memory * 2 <= cpu + 2, "memory {memory} cpu {cpu}");
    // One table, one create: nothing but the first push ensured anything.
    assert_eq!(state.count("table.create"), 1);
    assert_eq!(state.count("table.describe"), 1);
}

#[test]
fn a_category_with_its_own_table_is_sent_in_its_own_request_on_the_same_tick() {
    let server = Server::start();
    run_clock(&server, &clock_config(&server, Some("monitor_memory")), 4);

    let state = server.lock();
    assert_eq!(state.count("table.create"), 2);
    let default_id = state.by_name(TABLE).id.clone();
    let memory_id = state.by_name("monitor_memory").id.clone();
    let mut by_table: BTreeMap<String, Vec<(i64, Vec<String>)>> = BTreeMap::new();
    for body in state.writes() {
        let (table, rows) = write_rows(&body);
        assert_eq!(rows.len(), 1, "one category, one entity, one row");
        by_table.entry(table).or_default().push((
            rows[0]["ts"].as_i64().unwrap(),
            vec![rows[0]["category"].as_str().unwrap().to_owned()],
        ));
    }
    assert_eq!(by_table.len(), 2);
    let cpu: Vec<i64> = by_table[&default_id].iter().map(|tick| tick.0).collect();
    let memory: Vec<i64> = by_table[&memory_id].iter().map(|tick| tick.0).collect();
    assert!(by_table[&default_id].iter().all(|tick| tick.1 == ["cpu"]));
    assert!(by_table[&memory_id].iter().all(|tick| tick.1 == ["memory"]));
    assert!(memory.len() >= 2 && memory.len() < cpu.len());
    // Memory ticks are cpu ticks: both tables got their request from the same tick.
    assert!(memory.iter().all(|ts| cpu.contains(ts)));
    // Memory columns live only in the memory table and cpu columns only in the other.
    let table = |name: &str| {
        state
            .by_name(name)
            .schema
            .keys()
            .cloned()
            .collect::<Vec<_>>()
    };
    assert!(table(TABLE).iter().any(|c| c == "cpu_used_pct"));
    assert!(!table(TABLE).iter().any(|c| c.starts_with("memory_")));
    assert!(
        table("monitor_memory")
            .iter()
            .any(|c| c == "memory_used_pct")
    );
    assert!(
        !table("monitor_memory")
            .iter()
            .any(|c| c.starts_with("cpu_"))
    );
}

#[test]
fn the_first_row_carries_rates_measured_from_the_priming_sample() {
    let server = Server::start();
    let root = Temp::with_proc();
    let mut config = daemon_config(&server, "rates-host");
    config["every"] = json!("1s");
    config["collect"]["cpu"] = json!(true);
    let mut daemon = start_daemon(&root, &config);
    // The daemon publishes its state before it primes, and its first tick is a second away.
    wait_for("the daemon did not start", || read_status(&root));
    thread::sleep(Duration::from_millis(400));
    fs::write(
        root.path().join("proc/stat"),
        "cpu 120 0 60 920 20 10 5 0 0 0\ncpu0 60 0 30 460 10 5 3 0\ncpu1 60 0 30 460 10 5 2 0\nintr 40\nctxt 160\nbtime 1760000000\nprocesses 28\nprocs_running 2\nprocs_blocked 1\n",
    )
    .unwrap();
    wait_for("no row was delivered", || {
        (server.count("table.insert_many") >= 2).then_some(())
    });
    assert!(stop_daemon(&mut daemon).success());
    let writes = server.writes();
    let first = &write_rows(&writes[0]).1[0];
    let second = &write_rows(&writes[1]).1[0];
    assert!(first["cpu_user_pct"].as_f64().unwrap() > 0.0, "{first:?}");
    assert!(first["cpu_used_pct"].as_f64().unwrap() > 0.0);
    assert!(first["cpu_ctx_switches_s"].as_f64().unwrap() > 0.0);
    // The counters did not move after that, so the next row is flat.
    assert_eq!(second["cpu_user_pct"].as_f64().unwrap(), 0.0);
}

#[test]
fn a_table_conflict_surfaces_in_status_and_is_retried_with_backoff() {
    let server = Server::start();
    server.lock().add_table(
        TABLE,
        "id",
        &[
            ("id", "utf8"),
            ("ts", "int64"),
            ("host", "utf8"),
            ("category", "utf8"),
            ("cpu_user_pct", "utf8"),
        ],
        &["cpu_user_pct"],
    );
    let root = Temp::with_proc();
    let mut config = daemon_config(&server, "conflict-host");
    config["every"] = json!("1s");
    config["collect"]["cpu"] = json!(true);
    let mut daemon = start_daemon(&root, &config);
    let status = wait_for("the conflict never reached status", || {
        let status = read_status(&root)?;
        status["last_error"].is_string().then_some(status)
    });
    let message = status["last_error"].as_str().unwrap();
    assert!(
        message.contains("cpu_user_pct") && message.contains("utf8"),
        "{message}"
    );
    thread::sleep(Duration::from_millis(3_000));
    assert!(stop_daemon(&mut daemon).success());
    let status = read_status(&root).unwrap();
    assert_eq!(status["rows_sent"], 0);
    assert_eq!(status["rows_dropped"], 0);
    assert!(status["buffered_rows"].as_u64().unwrap() >= 1);
    assert!(status["errors"].as_u64().unwrap() >= 1);
    let state = server.lock();
    assert_eq!(state.count("table.insert_many"), 0);
    assert_eq!(state.count("table.add_column"), 0);
    // Not a tight loop: with the existing backoff there are a handful of attempts.
    let attempts = state.count("table.describe");
    assert!((1..=6).contains(&attempts), "{attempts} reconcile attempts");
}

#[test]
fn a_config_change_is_picked_up_while_running() {
    let server = Server::start();
    let root = Temp::with_proc();
    let mut config = daemon_config(&server, "reload-host");
    config["collect"]["cpu"] = json!({"every": "1s"});
    let mut daemon = start_daemon(&root, &config);
    wait_for("no first write", || {
        (server.count("table.insert_many") >= 1).then_some(())
    });
    assert!(
        !server
            .lock()
            .by_name(TABLE)
            .schema
            .contains_key("memory_used_pct")
    );

    config["collect"]["memory"] = json!({"every": "1s"});
    fs::write(
        root.path().join("config.json"),
        serde_json::to_vec(&config).unwrap(),
    )
    .unwrap();
    wait_for("the reloaded config never produced a memory row", || {
        server
            .writes()
            .iter()
            .flat_map(|body| write_rows(body).1)
            .any(|row| row["category"] == "memory")
            .then_some(())
    });
    assert!(stop_daemon(&mut daemon).success());
    let state = server.lock();
    // The new columns were added to the existing table, as nullable ones.
    let table = state.by_name(TABLE);
    assert_eq!(table.schema["memory_used_pct"], "float64");
    assert!(table.nullable.contains("memory_used_pct"));
    assert_eq!(state.count("table.create"), 1);
    assert!(state.count("table.add_column") >= 1);
    // Rows written before the change are still there.
    assert!(table.rows.values().any(|row| row["category"] == "cpu"));
}

#[test]
fn shutdown_delivers_what_is_pending() {
    let server = Server::start();
    let root = Temp::new();
    let mut queue = open(root.path(), DISK);
    for key in ["a", "b", "c"] {
        queue.enqueue(batch(&[key])).unwrap();
    }
    drop(queue);
    let (arrived, release) = server.stall_next_write();
    let mut daemon = start_daemon(&root, &daemon_config(&server, "shutdown-host"));
    arrived.recv_timeout(Duration::from_secs(20)).unwrap();
    assert_eq!(
        unsafe { libc::kill(daemon.0.id() as i32, libc::SIGTERM) },
        0
    );
    release.send(()).unwrap();
    let status = wait_for("the daemon did not stop", || daemon.0.try_wait().unwrap());
    assert!(status.success());
    assert_eq!(
        server.lock().by_name(TABLE).rows.keys().collect::<Vec<_>>(),
        ["a", "b", "c"]
    );
    let queue = open(root.path(), DISK);
    assert_eq!(queue.stats().rows_sent, 3);
    assert_eq!(queue.stats().buffered_rows, 0);
}

// ---------------------------------------------------------------------------------------
// The fake itself: it must answer like Nabedra Database 0.5.1 where the monitor depends
// on it, or every test above proves nothing.
// ---------------------------------------------------------------------------------------

fn agent() -> ureq::Agent {
    ureq::Agent::new_with_config(
        ureq::Agent::config_builder()
            .http_status_as_error(false)
            .proxy(None)
            .build(),
    )
}

fn post(server: &Server, token: &str, body: &[u8]) -> (u16, Value) {
    let mut response = agent()
        .post(format!("{}/v1/operations", server.url()))
        .header("authorization", format!("Bearer {token}"))
        .header("x-nabedra-database", DATABASE)
        .header("content-type", "application/json")
        .send(body)
        .unwrap();
    let status = response.status().as_u16();
    let bytes = response
        .body_mut()
        .with_config()
        .limit(32 * 1024 * 1024)
        .read_to_vec()
        .unwrap();
    (status, serde_json::from_slice(&bytes).unwrap())
}

fn op(server: &Server, operation: &str, payload: Value) -> (u16, Value) {
    let body = json!({"request_id": Uuid::new_v4(), "operation": operation, "payload": payload});
    post(server, TOKEN, &serde_json::to_vec(&body).unwrap())
}

fn rejected(reply: &(u16, Value), status: u16, code: &str, message: &str) {
    assert_eq!(reply.0, status, "{reply:?}");
    assert_eq!(
        reply.1["error"],
        json!({"code": code, "message": message, "outcome": "not_applied"}),
        "{reply:?}"
    );
}

fn create_payload(name: &str, schema: Value, key: &str, nullable: Value) -> Value {
    json!({"name": name, "schema": schema, "key": key, "format": "parquet",
           "nullable_columns": nullable})
}

#[test]
fn fake_creates_tables_like_the_real_server() {
    let server = Server::start();
    let schema = json!({"id": "utf8", "a": "int64", "b": "utf8"});
    for (payload, message) in [
        (
            create_payload("t", schema.clone(), "id", json!(["id"])),
            "primary key cannot be nullable",
        ),
        (
            create_payload("t", schema.clone(), "id", json!(["zzz"])),
            "nullable_columns must name schema columns",
        ),
        (
            create_payload("bad-name", schema.clone(), "id", json!([])),
            "identifier must match [A-Za-z_][A-Za-z0-9_]{0,63}",
        ),
    ] {
        rejected(
            &op(&server, "table.create", payload),
            400,
            "validation_error",
            message,
        );
    }
    let float_key = json!({"id": "utf8", "f": "float64"});
    rejected(
        &op(
            &server,
            "table.create",
            create_payload("t", float_key, "f", json!([])),
        ),
        400,
        "validation_error",
        "primary key must name a utf8 or int64 column",
    );
    let too_many: Map<String, Value> = (0..129)
        .map(|index| (format!("c{index}"), json!("utf8")))
        .collect();
    rejected(
        &op(
            &server,
            "table.create",
            create_payload("t", Value::Object(too_many), "c0", json!([])),
        ),
        400,
        "validation_error",
        "schema requires 1 to 128 columns",
    );
    let created = op(
        &server,
        "table.create",
        create_payload("t", schema.clone(), "id", json!(["b"])),
    );
    assert_eq!(created.0, 200);
    let descriptor = &created.1["data"];
    assert_eq!(descriptor["nullable_columns"], json!(["b"]));
    assert_eq!(descriptor["column_ids"].as_object().unwrap().len(), 3);
    assert_eq!(descriptor["format"], "parquet");
    rejected(
        &op(
            &server,
            "table.create",
            create_payload("t", schema.clone(), "id", json!([])),
        ),
        409,
        "conflict",
        "table name already exists",
    );
    // An empty nullable set is omitted from the descriptor, as in the real server.
    let plain = op(
        &server,
        "table.create",
        create_payload("u", schema, "id", json!([])),
    );
    assert!(plain.1["data"].get("nullable_columns").is_none());
}

#[test]
fn fake_adds_columns_like_the_real_server() {
    let server = Server::start();
    let id = server
        .lock()
        .add_table("t", "id", &[("id", "utf8"), ("a", "utf8")], &[]);
    let added = op(
        &server,
        "table.add_column",
        json!({"table_id": id, "column": "b", "type": "bool"}),
    );
    assert_eq!(added.0, 200);
    assert_eq!(added.1["data"]["nullable_columns"], json!(["b"]));
    rejected(
        &op(
            &server,
            "table.add_column",
            json!({"table_id": id, "column": "b", "type": "bool"}),
        ),
        400,
        "validation_error",
        "column already exists",
    );
    rejected(
        &op(
            &server,
            "table.add_column",
            json!({"table_id": Uuid::new_v4(), "column": "z", "type": "bool"}),
        ),
        404,
        "not_found",
        "table not found",
    );
    let full: Vec<(String, &str)> = (0..128)
        .map(|index| (format!("c{index:03}"), "utf8"))
        .collect();
    let full: Vec<(&str, &str)> = full.iter().map(|(c, t)| (c.as_str(), *t)).collect();
    let full_id = server.lock().add_table("full", "c000", &full, &[]);
    rejected(
        &op(
            &server,
            "table.add_column",
            json!({"table_id": full_id, "column": "z", "type": "bool"}),
        ),
        400,
        "validation_error",
        "schema requires 1 to 128 columns",
    );
}

#[test]
fn fake_validates_rows_like_the_real_server() {
    let server = Server::start();
    let id = server.lock().add_table(
        "t",
        "id",
        &[
            ("id", "utf8"),
            ("n", "int64"),
            ("f", "float64"),
            ("note", "utf8"),
        ],
        &["f", "note"],
    );
    let write = |rows: Value| {
        op(
            &server,
            "table.insert_many",
            json!({"table_id": id, "rows": rows}),
        )
    };
    let invalid = "scalar must match exact column type and be finite";
    rejected(
        &write(json!([{"id": "a"}])),
        400,
        "validation_error",
        "complete row must contain every required column",
    );
    rejected(
        &write(json!([{"id": "a", "n": 1, "nope": 1}])),
        400,
        "validation_error",
        "unknown row column",
    );
    rejected(
        &write(json!([{"id": "a", "n": "1"}])),
        400,
        "validation_error",
        invalid,
    );
    rejected(
        &write(json!([{"id": "a", "n": 1.5}])),
        400,
        "validation_error",
        invalid,
    );
    rejected(
        &write(json!([{"id": "a", "n": null}])),
        400,
        "validation_error",
        invalid,
    );
    rejected(
        &write(json!([{"id": "a", "n": 1, "f": 1}])),
        400,
        "validation_error",
        invalid,
    );
    rejected(
        &write(json!([{"id": "a", "n": 1, "note": 5}])),
        400,
        "validation_error",
        invalid,
    );
    assert_eq!(
        write(json!([{"id": "a", "n": 1, "f": null, "note": null}])).1["data"],
        1
    );
    assert_eq!(write(json!([{"id": "b", "n": 2, "f": 2.5}])).1["data"], 1);
    // A table without nullable columns needs every column in every row.
    let strict = server
        .lock()
        .add_table("s", "id", &[("id", "utf8"), ("n", "int64")], &[]);
    rejected(
        &op(
            &server,
            "table.insert_many",
            json!({"table_id": strict, "rows": [{"id": "a"}]}),
        ),
        400,
        "validation_error",
        "complete row must contain every schema column",
    );
}

#[test]
fn fake_reports_duplicates_and_limits_like_the_real_server() {
    let server = Server::start();
    let id = server.lock().add_table("t", "id", &[("id", "utf8")], &[]);
    let write = |rows: Value| {
        op(
            &server,
            "table.insert_many",
            json!({"table_id": id, "rows": rows}),
        )
    };
    rejected(
        &write(json!([{"id": "a"}, {"id": "a"}])),
        409,
        "conflict",
        "duplicate primary key",
    );
    assert!(server.rows("t").is_empty());
    assert_eq!(write(json!([{"id": "a"}])).0, 200);
    rejected(
        &write(json!([{"id": "b"}, {"id": "a"}])),
        409,
        "conflict",
        "duplicate primary key",
    );
    assert_eq!(server.rows("t").len(), 1);

    let rows: Vec<Value> = (0..10_001)
        .map(|index| json!({"id": format!("n{index}")}))
        .collect();
    rejected(
        &write(Value::Array(rows)),
        413,
        "limit_exceeded",
        "batch exceeds 10000 rows",
    );
    let big = json!({"request_id": Uuid::new_v4(), "operation": "table.insert_many",
        "payload": {"table_id": id, "rows": [{"id": "x".repeat(8 * 1024 * 1024)}]}});
    let reply = post(&server, TOKEN, &serde_json::to_vec(&big).unwrap());
    assert_eq!(reply.0, 413);
    assert_eq!(reply.1["request_id"], Value::Null);
    assert_eq!(reply.1["error"]["message"], "request body exceeds 8 MiB");
}

#[test]
fn fake_replays_decisions_and_rejects_a_changed_body_like_the_real_server() {
    let server = Server::start();
    let id = server.lock().add_table("t", "id", &[("id", "utf8")], &[]);
    let request = Uuid::new_v4();
    let body = |key: &str| {
        serde_json::to_vec(
            &json!({"request_id": request, "operation": "table.insert_many",
            "payload": {"table_id": id, "rows": [{"id": key}]}}),
        )
        .unwrap()
    };
    let first = post(&server, TOKEN, &body("a"));
    assert_eq!(first.0, 200);
    // The replay returns the recorded decision, not a duplicate-key error.
    assert_eq!(post(&server, TOKEN, &body("a")), first);
    let changed = post(&server, TOKEN, &body("b"));
    assert_eq!(changed.0, 409);
    assert_eq!(changed.1["error"]["code"], "conflict");
    assert_eq!(
        changed.1["error"]["message"],
        "request identity has a different body"
    );
    assert_eq!(server.rows("t").len(), 1);
}

#[test]
fn fake_answers_a_bad_token_with_401_and_readiness_with_an_empty_body() {
    let server = Server::start();
    let body = serde_json::to_vec(&json!({
        "request_id": Uuid::new_v4(), "operation": "table.describe", "payload": {"name": "t"}
    }))
    .unwrap();
    let (status, reply) = post(&server, "wrong", &body);
    assert_eq!(status, 401);
    assert_eq!(
        reply,
        json!({"request_id": null, "error": {
            "code": "unauthorized", "message": "unauthorized", "outcome": "not_applied"}})
    );
    let mut ready = agent()
        .get(format!("{}/health/ready", server.url()))
        .call()
        .unwrap();
    assert_eq!(ready.status().as_u16(), 200);
    assert!(ready.headers().get("x-nabedra-version").is_none());
    assert_eq!(ready.body_mut().read_to_string().unwrap(), "");
}

// ---------------------------------------------------------------------------------------
// More helpers for the spool, refused tables and the stop rule
// ---------------------------------------------------------------------------------------

const PLANTED: &str = "planted-token-8c41e7a2d5";

/// A table spec with 128 columns, about 8 KB when encoded, so that storing it more than
/// once is visible in the size of the buffer.
fn wide(name: &str) -> TableSpec {
    let mut schema = BTreeMap::from([("id".to_owned(), "utf8".to_owned())]);
    for index in 0..127 {
        schema.insert(format!("c{index:03}_{}", "x".repeat(50)), "utf8".to_owned());
    }
    TableSpec {
        name: name.to_owned(),
        key: "id".to_owned(),
        schema,
        required: BTreeSet::from(["id".to_owned()]),
    }
}

/// A spec with only the key column.
fn tiny(name: &str) -> TableSpec {
    TableSpec {
        name: name.to_owned(),
        key: "id".to_owned(),
        schema: columns(&[("id", "utf8")]),
        required: BTreeSet::from(["id".to_owned()]),
    }
}

/// Rows with only the `id` column, for [`wide`] and [`tiny`] tables.
fn id_batch(spec: TableSpec, keys: &[&str]) -> Batch {
    Batch {
        table: spec,
        rows: keys
            .iter()
            .map(|key| json!({"id": key}).as_object().unwrap().clone())
            .collect(),
    }
}

fn open_error(path: &Path, budget: u64) -> String {
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        match Sink::open(path, budget) {
            Ok(_) => panic!("the spool opened"),
            Err(error)
                if error.to_string().contains("could not lock") && Instant::now() < deadline =>
            {
                thread::sleep(Duration::from_millis(5));
            }
            Err(error) => return error.to_string(),
        }
    }
}

/// Flush the way the daemon does: only while the sink says a write is due. Returns the
/// errors, one per failed step.
fn drain(queue: &mut Sink, client: &mut Client) -> Vec<nabedra_monitor::Error> {
    let mut errors = Vec::new();
    for _ in 0..200 {
        if queue.ready_at(client).is_none_or(|at| at > Instant::now()) {
            break;
        }
        match queue.flush_step(client) {
            Ok(true) => (),
            Ok(false) => break,
            Err(error) => errors.push(error),
        }
    }
    errors
}

/// The `id` of every row accepted into `table`, in the order the server accepted them.
fn written_keys(server: &Server, table: &str) -> Vec<String> {
    let state = server.lock();
    let id = state.by_name(table).id.clone();
    let mut keys = Vec::new();
    for request in state.operations("table.insert_many") {
        if request.status != 200 {
            continue;
        }
        let (target, rows) = write_rows(&request.body);
        if target == id {
            keys.extend(
                rows.iter()
                    .map(|row| row["id"].as_str().unwrap().to_owned()),
            );
        }
    }
    keys
}

/// Every file in a directory, with its contents, except the lock file.
fn files(directory: &Path) -> BTreeMap<String, Vec<u8>> {
    fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.is_file() && path.file_name().unwrap() != "lock")
        .map(|path| {
            (
                path.file_name().unwrap().to_string_lossy().into_owned(),
                fs::read(&path).unwrap(),
            )
        })
        .collect()
}

fn row_files(directory: &Path) -> usize {
    files(directory)
        .keys()
        .filter(|name| name.ends_with(".rows"))
        .count()
}

/// Disk space the files of a directory occupy: allocated blocks, not logical sizes.
fn allocated(directory: &Path) -> u64 {
    fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap().metadata().unwrap())
        .filter(std::fs::Metadata::is_file)
        .map(|metadata| metadata.blocks() * 512)
        .sum()
}

fn occurrences(haystack: &[u8], needle: &[u8]) -> usize {
    haystack
        .windows(needle.len())
        .filter(|window| *window == needle)
        .count()
}

// ---------------------------------------------------------------------------------------
// The spool: table specs stored once, the journal, compaction, older formats
// ---------------------------------------------------------------------------------------

#[test]
fn a_table_spec_is_stored_once_and_freed_with_its_last_entry() {
    let server = Server::start();
    let wide_a = wide("wide_a");
    let spec_size = serde_json::to_vec(&wide_a).unwrap().len() as u64;
    let column = format!("c001_{}", "x".repeat(50));

    // 100 entries of one wide table: its spec is in the journal once, and charged once.
    let root = Temp::new();
    let mut queue = open(root.path(), DISK);
    for index in 0..100 {
        let key = format!("k{index:03}");
        queue.enqueue(id_batch(wide_a.clone(), &[&key])).unwrap();
    }
    // The snapshot and the journal together hold the spec once, whichever of them it is in.
    let metadata: Vec<u8> = ["index.json", "journal"]
        .iter()
        .flat_map(|name| fs::read(root.path().join("spool").join(name)).unwrap_or_default())
        .collect();
    assert_eq!(occurrences(&metadata, column.as_bytes()), 1);
    assert!(metadata.len() as u64 > spec_size);
    assert!(
        (metadata.len() as u64) < 3 * spec_size + 100 * 1024,
        "the index is {} bytes for 100 entries",
        metadata.len()
    );
    let small_root = Temp::new();
    let mut small = open(small_root.path(), DISK);
    for index in 0..100 {
        let key = format!("k{index:03}");
        small.enqueue(id_batch(tiny("wide_a"), &[&key])).unwrap();
    }
    let extra = queue.stats().buffered_bytes - small.stats().buffered_bytes;
    assert!(
        extra > spec_size / 2 && extra < 2 * spec_size,
        "100 entries of a {spec_size} byte spec are charged {extra} bytes more than the same rows of a tiny spec"
    );
    drop((queue, small));

    // Delivery frees the spec with the last entry that refers to it.
    let root = Temp::new();
    let mut queue = open(root.path(), DISK);
    let baseline_root = Temp::new();
    let mut baseline = open(baseline_root.path(), DISK);
    baseline.enqueue(id_batch(tiny("small"), &["s1"])).unwrap();
    let only_small = baseline.stats().buffered_bytes;
    queue.enqueue(id_batch(wide_a.clone(), &["a1"])).unwrap();
    queue.enqueue(id_batch(wide_a, &["a2"])).unwrap();
    queue.enqueue(id_batch(tiny("small"), &["s1"])).unwrap();
    let mut client = server.client();
    assert!(queue.flush_step(&mut client).unwrap());
    assert!(
        queue.stats().buffered_bytes > only_small + spec_size / 2,
        "the spec went with the first of its two entries"
    );
    assert!(queue.flush_step(&mut client).unwrap());
    assert_eq!(
        queue.stats().buffered_bytes,
        only_small,
        "the spec stayed after its last entry"
    );
    assert!(queue.flush_step(&mut client).unwrap());
    assert_eq!(queue.stats().buffered_bytes, 0);
    assert_eq!(queue.stats().buffered_rows, 0);
    assert_eq!(queue.stats().rows_sent, 3);
    drop(queue);
    assert_eq!(row_files(&root.path().join("spool")), 0);

    // The same holds for a spool that was restarted before delivery.
    let again = open(root.path(), DISK).stats();
    assert_eq!((again.buffered_bytes, again.rows_sent), (0, 3));
}

/// A spool with three one-row entries and no snapshot: its journal and where each line ends.
fn spool_with_three() -> (Temp, Vec<u8>, Vec<usize>) {
    let root = Temp::new();
    let journal = root.path().join("spool/journal");
    let mut seen = Vec::new();
    {
        let mut queue = open(root.path(), DISK);
        for key in ["a", "b", "c"] {
            queue.enqueue(batch(&[key])).unwrap();
            let now = fs::read(&journal).unwrap();
            assert!(
                now.len() > seen.len() && now.starts_with(&seen),
                "the journal is append-only"
            );
            seen = now;
        }
    }
    assert!(!root.path().join("spool/index.json").exists());
    let ends: Vec<usize> = seen
        .iter()
        .enumerate()
        .filter(|(_, byte)| **byte == b'\n')
        .map(|(index, _)| index + 1)
        .collect();
    assert_eq!(ends.len(), 3);
    (root, seen, ends)
}

#[test]
fn the_journal_is_checksummed_and_a_torn_last_line_is_cut_on_open() {
    let (_root, journal, _) = spool_with_three();
    for line in journal
        .split(|byte| *byte == b'\n')
        .filter(|l| !l.is_empty())
    {
        assert!(line[..64].iter().all(u8::is_ascii_hexdigit), "no checksum");
        assert_eq!(line[64], b' ');
        serde_json::from_slice::<Value>(&line[65..]).unwrap();
    }

    // Each case damages the end of the journal of a fresh spool and says what must be left:
    // the damaged journal, how much of the original journal stays, and how many entries.
    type Damage = fn(&[u8], &[usize]) -> (Vec<u8>, usize, u64);
    let cases: [(&str, Damage); 4] = [
        ("last line cut short", |journal, ends| {
            (journal[..ends[2] - 10].to_vec(), ends[1], 2)
        }),
        ("bytes after the last line", |journal, ends| {
            let mut damaged = journal.to_vec();
            damaged.extend_from_slice(b"0123456789abcdef no newline");
            (damaged, ends[2], 3)
        }),
        ("a complete line with a wrong checksum", |journal, ends| {
            let mut damaged = journal.to_vec();
            damaged.extend_from_slice(
                format!(
                    "{} {{\"seq\":4}}
",
                    "0".repeat(64)
                )
                .as_bytes(),
            );
            (damaged, ends[2], 3)
        }),
        ("a complete last line that was damaged", |journal, ends| {
            let mut damaged = journal.to_vec();
            damaged[ends[1] + 90] ^= 1;
            (damaged, ends[1], 2)
        }),
    ];
    for (case, damage) in cases {
        let (root, original, ends) = spool_with_three();
        let (damaged, kept, entries) = damage(&original, &ends);
        let path = root.path().join("spool/journal");
        fs::write(&path, &damaged).unwrap();
        let queue = open(root.path(), DISK);
        assert_eq!(queue.stats().buffered_rows, entries, "{case}");
        drop(queue);
        assert_eq!(fs::read(&path).unwrap(), original[..kept], "{case}");
        assert_eq!(
            row_files(&root.path().join("spool")),
            entries as usize,
            "{case}: the row file of the cut entry stays"
        );
        // The cut is stable: opening again changes nothing.
        let queue = open(root.path(), DISK);
        assert_eq!(queue.stats().buffered_rows, entries, "{case}");
    }
}

#[test]
fn a_damaged_journal_line_in_the_middle_is_refused_and_nothing_is_deleted() {
    let (root, journal, ends) = spool_with_three();
    let path = root.path().join("spool/journal");
    let mut first = journal.clone();
    first[80] ^= 1;
    let mut second = journal.clone();
    second[ends[0] + 90] ^= 1;
    let mut dropped_line = journal[..ends[0]].to_vec();
    dropped_line.extend_from_slice(&journal[ends[1]..]);
    for (case, damaged) in [
        ("first line", first),
        ("middle line", second),
        ("a line is missing", dropped_line),
    ] {
        fs::write(&path, &damaged).unwrap();
        let before = files(&root.path().join("spool"));
        let message = open_error(root.path(), DISK);
        assert!(message.contains("journal is damaged"), "{case}: {message}");
        assert_eq!(
            files(&root.path().join("spool")),
            before,
            "{case}: the refused spool was changed"
        );
        assert_eq!(row_files(&root.path().join("spool")), 3, "{case}");
    }
    // Undoing the damage makes it readable again: nothing was lost.
    fs::write(&path, &journal).unwrap();
    assert_eq!(open(root.path(), DISK).stats().buffered_rows, 3);
}

#[test]
fn compaction_keeps_the_state_and_a_restart_replays_the_prepared_request() {
    let server = Server::start();
    server.lock().fault = Some(Fault::Disconnect);
    let root = Temp::new();
    let directory = root.path().join("spool");
    let before = {
        let mut queue = open(root.path(), DISK);
        // 170 distinct wide specs make the journal grow past the 1 MiB compaction point.
        for index in 0..170 {
            let key = format!("k{index:03}");
            queue
                .enqueue(id_batch(wide(&format!("wide_{index:03}")), &[&key]))
                .unwrap();
        }
        assert!(
            directory.join("index.json").exists(),
            "the journal was never folded into a snapshot"
        );
        let journal = fs::metadata(directory.join("journal")).unwrap().len();
        assert!(journal < 1024 * 1024, "the journal is {journal} bytes");
        // The first write is prepared and its reply is lost.
        assert!(queue.flush_step(&mut server.client()).is_err());
        queue.stats()
    };
    assert_eq!(before.buffered_rows, 170);

    let mut queue = open(root.path(), DISK);
    assert_eq!(queue.stats(), before);
    let mut client = server.client();
    while queue.flush_step(&mut client).unwrap() {}
    let stats = queue.stats();
    assert_eq!((stats.rows_sent, stats.buffered_rows), (170, 0));
    assert_eq!((stats.buffered_bytes, stats.rows_dropped), (0, 0));
    let writes = server.writes();
    assert_eq!(writes.len(), 171);
    assert_eq!(writes[0], writes[1], "the restart changed the request");
    drop(queue);
    assert_eq!(open(root.path(), DISK).stats(), stats);
    assert_eq!(row_files(&directory), 0);
    let state = server.lock();
    assert_eq!(state.names.len(), 170);
    assert_eq!(state.by_name("wide_169").rows.len(), 1);
}

fn old_entry(id: Uuid, rows: u64, consumed: u64) -> Value {
    json!({
        "id": id,
        "table": {"name": "monitor", "key": "id", "schema": {"id": "utf8"}, "required": ["id"]},
        "rows": rows, "consumed": consumed, "bytes": 12, "checksum": "00", "cost": 900
    })
}

#[test]
fn a_spool_from_an_older_build_is_refused_with_what_to_do_and_nothing_is_deleted() {
    let root = Temp::new();
    let directory = root.path().join("spool");
    fs::create_dir_all(&directory).unwrap();
    let (first, second) = (Uuid::new_v4(), Uuid::new_v4());
    for id in [first, second] {
        fs::write(directory.join(format!("{id}.rows")), b"[{\"id\":\"x\"}]").unwrap();
    }
    let old = json!({
        "sent": 7, "dropped": 3,
        "queue": [old_entry(first, 5, 1), old_entry(second, 2, 0)]
    });
    fs::write(directory.join("index.json"), old.to_string()).unwrap();
    let before = files(&directory);
    let message = open_error(root.path(), DISK);
    assert!(message.contains("earlier nabedra-monitor"), "{message}");
    assert!(message.contains("6 unsent rows"), "{message}");
    assert!(message.contains("Nothing was deleted"), "{message}");
    assert!(
        message.contains("delete") && message.contains("uninstall --purge"),
        "no instruction: {message}"
    );
    assert_eq!(files(&directory), before, "the old spool was modified");

    // The daemon says the same and starts nothing.
    let mut config = json!({
        "target": {"url": "http://127.0.0.1:9", "token": PLANTED},
        "preset": "minimal", "host": "old", "cloud_labels": false
    });
    config["collect"] =
        json!({"cpu": false, "memory": false, "pressure": false, "system": false, "fs": false});
    let output = monitor_command(&root, &config).arg("run").output().unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
    assert!(stderr.contains("6 unsent rows"), "{stderr}");
    assert_eq!(files(&directory), before);
    assert_secret_absent(root.path(), PLANTED, &["config.json"], &[&stderr]);

    // A spool from a newer build, and a damaged index, are refused as what they are.
    fs::write(
        directory.join("index.json"),
        json!({"version": 99, "sent": 0, "dropped": 0, "queue": []}).to_string(),
    )
    .unwrap();
    assert!(open_error(root.path(), DISK).contains("newer nabedra-monitor"));
    fs::write(directory.join("index.json"), b"{ this is not json").unwrap();
    let message = open_error(root.path(), DISK);
    assert!(
        message.contains("damaged") && message.contains("delete"),
        "{message}"
    );
    assert_eq!(row_files(&directory), 2);
}

#[test]
fn an_old_spool_with_an_empty_queue_is_adopted_with_its_counters() {
    let server = Server::start();
    let root = Temp::new();
    let directory = root.path().join("spool");
    fs::create_dir_all(&directory).unwrap();
    fs::write(
        directory.join("index.json"),
        json!({"sent": 7, "dropped": 3, "queue": []}).to_string(),
    )
    .unwrap();
    {
        let mut queue = open(root.path(), DISK);
        let stats = queue.stats();
        assert_eq!((stats.rows_sent, stats.rows_dropped), (7, 3));
        queue.enqueue(batch(&["fresh"])).unwrap();
    }
    let mut queue = open(root.path(), DISK);
    let stats = queue.stats();
    assert_eq!(
        (stats.rows_sent, stats.rows_dropped, stats.buffered_rows),
        (7, 3, 1)
    );
    queue.flush(&mut server.client()).unwrap();
    assert_eq!(queue.stats().rows_sent, 8);
    drop(queue);
    let stats = open(root.path(), DISK).stats();
    assert_eq!(
        (stats.rows_sent, stats.rows_dropped, stats.buffered_bytes),
        (8, 3, 0)
    );
}

// ---------------------------------------------------------------------------------------
// Budget: in terms that hold however small files are charged
// ---------------------------------------------------------------------------------------

#[test]
fn the_budget_evicts_the_oldest_rows_first_counts_them_and_survives_a_restart() {
    let server = Server::start();
    let root = Temp::new();
    let limit = MIN_BUFFER;
    let stats = {
        let mut queue = open(root.path(), limit);
        for index in 0..600 {
            queue.enqueue(batch(&[&format!("k{index:03}")])).unwrap();
            assert!(queue.stats().buffered_bytes <= limit);
        }
        queue.stats()
    };
    assert!(stats.rows_dropped > 0 && stats.buffered_rows > 0);
    assert_eq!(stats.rows_dropped + stats.buffered_rows, 600);
    let mut queue = open(root.path(), limit);
    assert_eq!(queue.stats(), stats);
    queue.flush(&mut server.client()).unwrap();
    while queue.flush_step(&mut server.client()).unwrap() {}
    let kept = stats.buffered_rows as usize;
    let expected: Vec<String> = (600 - kept..600)
        .map(|index| format!("k{index:03}"))
        .collect();
    assert_eq!(
        written_keys(&server, TABLE),
        expected,
        "not the newest rows, in order"
    );
    let done = queue.stats();
    assert_eq!(done.rows_dropped, stats.rows_dropped);
    assert_eq!((done.rows_sent, done.buffered_bytes), (kept as u64, 0));
}

#[test]
fn the_budget_bounds_the_real_disk_use_of_the_spool_directory() {
    let root = Temp::new();
    // Open above the smallest buffer a config allows, so that it can be lowered to it.
    let limit = 2 * MIN_BUFFER;
    let mut queue = open(root.path(), limit);
    let directory = root.path().join("spool");
    let mut worst = 0;
    for index in 0..600 {
        queue.enqueue(batch(&[&format!("k{index:03}")])).unwrap();
        worst = worst.max(allocated(&directory));
    }
    assert!(
        queue.stats().rows_dropped > 0,
        "the test never reached the budget"
    );
    assert!(
        worst <= limit,
        "the spool directory occupied {worst} bytes with buffer.max_disk at {limit}"
    );
    // Lowering the budget evicts down to it, by the same measure.
    queue.set_max_disk(MIN_BUFFER).unwrap();
    assert!(
        allocated(&directory) <= MIN_BUFFER,
        "{}",
        allocated(&directory)
    );
    assert!(queue.stats().buffered_bytes <= MIN_BUFFER);
}

// ---------------------------------------------------------------------------------------
// A refused table does not delay the others
// ---------------------------------------------------------------------------------------

type Setup = fn(&mut State);

/// Tables that cannot hold `refused_spec()`, which needs two columns it lacks.
fn refusals() -> [(&'static str, Setup, &'static str); 4] {
    [
        (
            "wrong key",
            |s| {
                s.add_table(
                    "refused",
                    "ts",
                    &[("id", "utf8"), ("ts", "int64"), ("count", "int64")],
                    &["id", "count"],
                );
            },
            r#"its primary key is the int64 column "ts""#,
        ),
        (
            "type mismatch",
            |s| {
                s.add_table("refused", "id", &[("id", "utf8"), ("count", "utf8")], &[]);
            },
            r#"column "count" is utf8, but the monitor writes int64"#,
        ),
        (
            "required foreign column",
            |s| {
                s.add_table(
                    "refused",
                    "id",
                    &[("id", "utf8"), ("count", "int64"), ("legacy", "int64")],
                    &[],
                );
            },
            r#"column "legacy" is not nullable"#,
        ),
        (
            "no room",
            |s| {
                let mut schema: Vec<(String, &str)> =
                    vec![("id".into(), "utf8"), ("count".into(), "int64")];
                schema.extend((0..125).map(|index| (format!("c{index:03}"), "utf8")));
                let schema: Vec<(&str, &str)> =
                    schema.iter().map(|(c, t)| (c.as_str(), *t)).collect();
                let nullable: Vec<&str> = schema.iter().skip(2).map(|(c, _)| *c).collect();
                s.add_table("refused", "id", &schema, &nullable);
            },
            "NO ROOM",
        ),
    ]
}

fn refused_spec() -> TableSpec {
    spec_with("refused", &[("extra", "utf8")])
}

#[test]
fn a_refused_table_does_not_delay_other_tables_and_its_rows_arrive_in_order_once_fixed() {
    for (case, setup, message) in refusals() {
        let server = Server::start();
        setup(&mut server.lock());
        let root = Temp::new();
        let mut client = server.client();
        let mut queue = open(root.path(), DISK);
        for (spec, key) in [
            (refused_spec(), "r1"),
            (spec("healthy"), "h1"),
            (refused_spec(), "r2"),
            (spec("healthy"), "h2"),
            (refused_spec(), "r3"),
            (spec("healthy"), "h3"),
        ] {
            queue.enqueue(batch_in(spec, &[key])).unwrap();
        }

        let errors = drain(&mut queue, &mut client);
        assert_eq!(errors.len(), 1, "{case}: {errors:?}");
        let reason = errors[0].to_string();
        if message == "NO ROOM" {
            assert_no_room(&reason, "refused", 2, 1);
        } else {
            assert!(reason.contains(message), "{case}: {reason}");
        }
        assert_eq!(
            Permanent::of(&errors[0]),
            Some(Permanent::TableRefused),
            "{case}"
        );
        assert_eq!(
            written_keys(&server, "healthy"),
            ["h1", "h2", "h3"],
            "{case}"
        );
        let stats = queue.stats();
        assert_eq!(
            (stats.rows_sent, stats.buffered_rows, stats.rows_dropped),
            (3, 3, 0),
            "{case}"
        );
        // The refusal stays visible, and the table is not tried again right away.
        let blocked = queue.blocked().expect("the refusal is visible");
        assert!(blocked.contains("refused"), "{case}: {blocked}");
        if message == "NO ROOM" {
            assert_no_room(blocked, "refused", 2, 1);
        } else {
            assert!(blocked.contains(message), "{case}: {blocked}");
        }
        let at = queue.ready_at(&client).expect("rows are waiting");
        assert!(
            at > Instant::now(),
            "{case}: the refused table is due at once"
        );
        assert_eq!(server.count("table.insert_many"), 3, "{case}");

        // New rows for the healthy table still go out while the other waits.
        queue.enqueue(batch_in(spec("healthy"), &["h4"])).unwrap();
        assert!(queue.ready_at(&client).unwrap() <= Instant::now(), "{case}");
        assert!(drain(&mut queue, &mut client).is_empty(), "{case}");
        assert_eq!(
            written_keys(&server, "healthy"),
            ["h1", "h2", "h3", "h4"],
            "{case}"
        );
        assert_eq!(queue.stats().buffered_rows, 3, "{case}");

        // The operator fixes the table: its rows arrive in order, and the refusal clears.
        server.lock().drop_table("refused");
        wait_for("the refused table never became due", || {
            (queue.ready_at(&client)? <= Instant::now()).then_some(())
        });
        let errors = drain(&mut queue, &mut client);
        assert!(errors.is_empty(), "{case}: {errors:?}");
        assert_eq!(
            written_keys(&server, "refused"),
            ["r1", "r2", "r3"],
            "{case}"
        );
        assert_eq!(queue.stats().buffered_rows, 0, "{case}");
        assert!(queue.blocked().is_none(), "{case}");
        assert_eq!(queue.ready_at(&client), None, "{case}");
    }
}

#[test]
fn a_refused_table_is_retried_with_its_own_backoff_not_in_a_loop() {
    let server = Server::start();
    server
        .lock()
        .add_table("refused", "id", &[("id", "utf8"), ("count", "utf8")], &[]);
    let root = Temp::new();
    let mut client = server.client();
    let mut queue = open(root.path(), DISK);
    queue.enqueue(batch_in(refused_spec(), &["r1"])).unwrap();
    let start = Instant::now();
    let mut attempts = 0;
    while start.elapsed() < Duration::from_millis(2_200) {
        attempts += drain(&mut queue, &mut client).len();
        thread::sleep(Duration::from_millis(5));
    }
    // About one attempt now and one after the first backoff of a second.
    assert!((1..=3).contains(&attempts), "{attempts} attempts in 2.2 s");
    assert_eq!(server.count("table.describe"), attempts);
    assert_eq!(queue.stats().buffered_rows, 1);
}

// ---------------------------------------------------------------------------------------
// Replies that carry no request id
// ---------------------------------------------------------------------------------------

fn wrong_token_client(server: &Server) -> Client {
    Client::new(&TargetConfig {
        token: PLANTED.into(),
        ..server.target()
    })
    .unwrap()
}

#[test]
fn a_401_reads_as_a_rejected_token_and_the_rows_are_sent_once_it_is_accepted() {
    let server = Server::start();
    let root = Temp::new();
    let mut queue = open(root.path(), DISK);
    for key in ["a", "b", "c"] {
        queue.enqueue(batch(&[key])).unwrap();
    }
    let mut wrong = wrong_token_client(&server);
    for _ in 0..2 {
        let error = queue.flush_step(&mut wrong).unwrap_err();
        let text = error.to_string();
        assert!(text.contains("token"), "{text}");
        assert!(
            text.contains("401") && text.contains("unauthorized"),
            "{text}"
        );
        assert!(!text.contains(PLANTED), "{text}");
        assert_eq!(Permanent::of(&error), Some(Permanent::TokenRejected));
    }
    let stats = queue.stats();
    assert_eq!(
        (stats.buffered_rows, stats.rows_dropped, stats.rows_sent),
        (3, 0, 0)
    );
    assert_eq!(server.count("table.insert_many"), 0);
    assert!(queue.blocked().is_none(), "a token is not a table refusal");

    // The same sink, with the token accepted: everything arrives, in order.
    queue.flush(&mut server.client()).unwrap();
    assert_eq!(queue.stats().rows_sent, 3);
    assert_eq!(written_keys(&server, TABLE), ["a", "b", "c"]);

    // A 401 in the middle of a prepared write also keeps the batch and its request.
    queue.enqueue(batch(&["d"])).unwrap();
    server.lock().token = "rotated".into();
    let mut stale = server.client();
    let error = queue.flush_step(&mut stale).unwrap_err();
    assert_eq!(Permanent::of(&error), Some(Permanent::TokenRejected));
    server.lock().token = TOKEN.into();
    queue.flush(&mut stale).unwrap();
    assert_eq!(written_keys(&server, TABLE), ["a", "b", "c", "d"]);
    assert_eq!(queue.stats().rows_dropped, 0);
}

#[test]
fn only_a_rejected_token_or_a_refused_table_is_permanent() {
    let server = Server::start();
    let root = Temp::new();
    let mut queue = open(root.path(), DISK);
    let mut client = server.client();
    // Bind and cache the table, so the next requests are writes of a prepared batch.
    queue.enqueue(batch(&["first"])).unwrap();
    queue.flush(&mut client).unwrap();

    let mut retry = |status: u16, code: &'static str| retried(&mut queue, &server, status, code);
    // Retried forever: overload, outages, and a reply nobody can attribute.
    assert_eq!(retry(429, "rate_limited"), None);
    assert_eq!(retry(503, "unavailable"), None);
    assert_eq!(retry(500, "internal"), None);
    assert_eq!(retry(502, "bad_gateway"), None);
    // Stopped when it persists: the token.
    assert_eq!(retry(401, "unauthorized"), Some(Permanent::TokenRejected));
    assert_eq!(retry(403, "forbidden"), Some(Permanent::TokenRejected));

    // The refused requests carried the batch's own request id, so the retries repeat it.
    let state = server.lock();
    let refused = state.operations("<refused>");
    assert_eq!(refused.len(), 6);
    for request in refused {
        let id = request_id(&request.body);
        let written = state
            .operations("table.insert_many")
            .iter()
            .any(|write| request_id(&write.body) == id);
        assert!(written, "the retry used another request id");
    }
    drop(state);

    // Unverifiable replies, schema races and connection failures are retried, too.
    for fault in [
        Fault::Unknown,
        Fault::Partial,
        Fault::WrongIdentity,
        Fault::Disconnect,
    ] {
        server.lock().fault = Some(fault);
        queue.enqueue(batch(&[&format!("{fault:?}")])).unwrap();
        let error = queue.flush_step(&mut client).unwrap_err();
        assert_eq!(Permanent::of(&error), None, "{fault:?}: {error}");
        queue.flush(&mut client).unwrap();
    }
    let refused_port = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = refused_port.local_addr().unwrap();
    drop(refused_port);
    let mut unreachable = Client::new(&TargetConfig {
        url: format!("http://{address}"),
        ..server.target()
    })
    .unwrap();
    queue.enqueue(batch(&["unreachable"])).unwrap();
    let error = queue.flush_step(&mut unreachable).unwrap_err();
    assert_eq!(Permanent::of(&error), None, "{error}");
    assert!(unreachable.probe().is_err());
    queue.flush(&mut client).unwrap();
    assert_eq!(queue.stats().buffered_rows, 0);
}

#[test]
fn a_413_for_the_body_size_has_no_request_id_and_splits_or_drops() {
    // A multi-row batch is split until it fits.
    let server = Server::start();
    server.lock().body_limit = Some(420);
    let root = Temp::new();
    let mut client = server.client();
    let mut queue = open(root.path(), DISK);
    let keys: Vec<String> = (0..12).map(|index| format!("k{index:02}")).collect();
    let refs: Vec<&str> = keys.iter().map(String::as_str).collect();
    queue.enqueue(batch(&refs)).unwrap();
    queue.flush(&mut client).unwrap();
    while queue.flush_step(&mut client).unwrap() {}
    assert_eq!(queue.stats().rows_sent, 12);
    assert_eq!(queue.stats().rows_dropped, 0);
    assert_eq!(written_keys(&server, TABLE), keys);
    {
        let state = server.lock();
        let oversized = state.operations("<oversized>");
        assert!(!oversized.is_empty(), "the body limit was never hit");
        assert!(oversized.iter().all(|request| request.status == 413));
        assert!(
            state
                .operations("table.insert_many")
                .iter()
                .all(|request| request.body.len() <= 420)
        );
    }

    // A single row that cannot fit is dropped and counted, and the others still arrive.
    let server = Server::start();
    server.lock().body_limit = Some(1_500);
    let root = Temp::new();
    let mut client = server.client();
    let mut queue = open(root.path(), DISK);
    let huge = format!("oversize-{}", "x".repeat(3_000));
    queue.enqueue(batch(&["a", "b", &huge, "d"])).unwrap();
    let mut errors = Vec::new();
    for _ in 0..24 {
        match queue.flush_step(&mut client) {
            Ok(true) => (),
            Ok(false) => break,
            Err(error) => errors.push(error),
        }
    }
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(
        errors[0].to_string().contains("limit_exceeded"),
        "{}",
        errors[0]
    );
    assert_eq!(
        Permanent::of(&errors[0]),
        None,
        "a dropped row does not stop the daemon"
    );
    assert_eq!(queue.stats().rows_dropped, 1);
    assert_eq!(queue.stats().rows_sent, 3);
    assert_eq!(written_keys(&server, TABLE), ["a", "b", "d"]);
}

// ---------------------------------------------------------------------------------------
// Concurrent add_column
// ---------------------------------------------------------------------------------------

#[test]
fn a_schema_change_during_add_column_describes_again_and_continues() {
    let server = Server::start();
    server
        .lock()
        .add_table(TABLE, "id", &[("id", "utf8"), ("count", "int64")], &[]);
    server.lock().schema_changed = 1;
    server
        .client()
        .ensure_table(&spec_with(TABLE, &[("extra", "utf8")]))
        .unwrap();
    let state = server.lock();
    let sequence: Vec<_> = state
        .requests
        .iter()
        .map(|r| (r.operation.as_str(), r.status))
        .collect();
    // The 409 applied nothing: the other column is still added in the same round, and the
    // one that lost is added after a single describe at the end of the round.
    assert_eq!(
        sequence,
        [
            ("table.describe", 200),
            ("table.add_column", 409),
            ("table.add_column", 200),
            ("table.describe", 200),
            ("table.add_column", 200),
            ("table.describe", 200),
        ]
    );
    let reply: Value =
        serde_json::from_slice(&state.operations("table.add_column")[0].body).unwrap();
    assert_eq!(reply["payload"]["column"], "extra");
    let table = state.by_name(TABLE);
    assert!(table.schema.contains_key("extra") && table.schema.contains_key("note"));
}

#[test]
fn the_409_for_a_concurrent_add_column_is_the_real_servers_conflict() {
    let server = Server::start();
    let id = server.lock().add_table("t", "id", &[("id", "utf8")], &[]);
    server.lock().schema_changed = 1;
    rejected(
        &op(
            &server,
            "table.add_column",
            json!({"table_id": id, "column": "b", "type": "bool"}),
        ),
        409,
        "conflict",
        "operation schema changed after admission",
    );
    assert!(!server.lock().by_name("t").schema.contains_key("b"));
}

#[test]
fn several_clients_ensuring_one_fresh_table_at_once_all_succeed() {
    for round in 0..3 {
        let server = Server::start();
        server.lock().admission_pause = Some(Duration::from_millis(4));
        let extras: Vec<(String, &str)> = (0..12)
            .map(|index| (format!("extra{index:02}"), "utf8"))
            .collect();
        let extras: Vec<(&str, &str)> = extras.iter().map(|(c, t)| (c.as_str(), *t)).collect();
        let wanted = spec_with(TABLE, &extras);
        let barrier = Arc::new(Barrier::new(6));
        let handles: Vec<_> = (0..6)
            .map(|_| {
                let (client, wanted, barrier) = (server.client(), wanted.clone(), barrier.clone());
                thread::spawn(move || {
                    barrier.wait();
                    client.ensure_table(&wanted).map(|id| id.to_string())
                })
            })
            .collect();
        let ids: Vec<String> = handles
            .into_iter()
            .map(|handle| {
                handle
                    .join()
                    .unwrap()
                    .unwrap_or_else(|error| panic!("round {round}: {error}"))
            })
            .collect();
        let state = server.lock();
        assert!(ids.iter().all(|id| *id == state.names[TABLE]), "{ids:?}");
        let created = state.operations("table.create");
        assert_eq!(
            created
                .iter()
                .filter(|request| request.status == 200)
                .count(),
            1
        );
        assert_eq!(state.names.len(), 1);
        let table = state.by_name(TABLE);
        assert!(
            wanted
                .schema
                .keys()
                .all(|column| table.schema.contains_key(column))
        );
        assert!(
            state.requests.iter().any(|request| request.status == 409),
            "round {round}: the clients never raced"
        );
    }
}

#[test]
fn several_daemons_starting_together_against_one_fresh_table_count_no_error() {
    let server = Server::start();
    server.lock().admission_pause = Some(Duration::from_millis(4));
    let extras: Vec<(String, &str)> = (0..12)
        .map(|index| (format!("extra{index:02}"), "utf8"))
        .collect();
    let extras: Vec<(&str, &str)> = extras.iter().map(|(c, t)| (c.as_str(), *t)).collect();
    let roots: Vec<Temp> = (0..4).map(|_| Temp::new()).collect();
    for (index, root) in roots.iter().enumerate() {
        let mut queue = open(root.path(), DISK);
        let key = format!("host{index}");
        queue
            .enqueue(batch_in(spec_with(TABLE, &extras), &[&key]))
            .unwrap();
    }
    let mut daemons: Vec<_> = roots
        .iter()
        .enumerate()
        .map(|(index, root)| start_daemon(root, &daemon_config(&server, &format!("host{index}"))))
        .collect();
    for root in &roots {
        wait_for("a daemon did not deliver", || {
            let status = read_status(root)?;
            (status["rows_sent"] == 1 && status["buffered_rows"] == 0).then_some(())
        });
    }
    for (daemon, root) in daemons.iter_mut().zip(&roots) {
        assert!(stop_daemon(daemon).success());
        let status = read_status(root).unwrap();
        assert_eq!(status["errors"], 0, "{status}");
        assert_eq!(status["last_error"], Value::Null);
        assert!(stderr_logs(root).is_empty(), "{}", stderr_logs(root));
    }
    let state = server.lock();
    assert_eq!(state.by_name(TABLE).rows.len(), 4);
    assert!(state.by_name(TABLE).schema.contains_key("extra11"));
}

// ---------------------------------------------------------------------------------------
// test --send leaves no backlog
// ---------------------------------------------------------------------------------------

fn manual_config(server: &Server, host: &str) -> Value {
    let mut config = daemon_config(server, host);
    config["collect"]["agent"] = json!(true);
    config
}

fn send_sample(root: &Temp, server: &Server, host: &str) -> Output {
    monitor_command(root, &manual_config(server, host))
        .args(["test", "--send"])
        .output()
        .unwrap()
}

#[test]
fn a_manual_send_after_a_refused_table_succeeds_against_a_healthy_one_and_creates_it() {
    let refusing = Server::start();
    refusing.lock().token = PLANTED.into();
    refusing.lock().add_table(
        TABLE,
        "ts",
        &[
            ("id", "utf8"),
            ("ts", "int64"),
            ("host", "utf8"),
            ("category", "utf8"),
        ],
        &[],
    );
    let healthy = Server::start();
    healthy.lock().token = PLANTED.into();
    let root = Temp::new();

    let failed = send_sample(&root, &refusing, "refused");
    assert!(!failed.status.success());
    let stderr = String::from_utf8_lossy(&failed.stderr).into_owned();
    assert!(stderr.contains("primary key"), "{stderr}");
    assert!(
        stderr.contains("discarded"),
        "what was not delivered is not reported: {stderr}"
    );
    assert_eq!(manual_buffered(&root, &refusing), 0);
    assert_eq!(refusing.count("table.insert_many"), 0);

    let result = send_sample(&root, &healthy, "healthy");
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    assert_eq!(healthy.count("table.create"), 1);
    assert_eq!(healthy.rows(TABLE).len(), 1);
    assert_eq!(manual_buffered(&root, &healthy), 0);

    // The refused target, once fixed, also works: nothing of the failed run is in the way.
    refusing.lock().drop_table(TABLE);
    let result = send_sample(&root, &refusing, "refused");
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    assert_eq!(refusing.rows(TABLE).len(), 1);
    let outputs = [
        String::from_utf8_lossy(&failed.stdout).into_owned(),
        stderr,
        String::from_utf8_lossy(&result.stdout).into_owned(),
        String::from_utf8_lossy(&result.stderr).into_owned(),
    ];
    let outputs: Vec<&str> = outputs.iter().map(String::as_str).collect();
    assert_secret_absent(root.path(), PLANTED, &["config.json"], &outputs);
}

#[test]
fn a_manual_send_never_sends_what_an_interrupted_run_left_behind() {
    let server = Server::start();
    let root = Temp::new();
    let directory = root
        .path()
        .join("manual")
        .join(server.client().destination_id());
    {
        let mut leftover = open(&directory, DISK);
        leftover.enqueue(batch(&["leftover"])).unwrap();
        assert_eq!(leftover.stats().buffered_rows, 1);
    }
    let result = send_sample(&root, &server, "fresh");
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    assert_eq!(server.writes().len(), 1);
    let rows: Vec<_> = server.rows(TABLE);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["host"], "fresh");
    assert!(rows.iter().all(|row| row["id"] != "leftover"));
    assert_eq!(manual_buffered(&root, &server), 0);
}

#[test]
fn a_manual_send_with_a_lost_reply_buffers_nothing_and_reports_the_discard() {
    let server = Server::start();
    server.lock().token = PLANTED.into();
    server.lock().fault = Some(Fault::Disconnect);
    let root = Temp::new();
    let result = send_sample(&root, &server, "lost");
    assert!(!result.status.success());
    let stderr = String::from_utf8_lossy(&result.stderr).into_owned();
    assert!(
        stderr.contains("not confirmed") && stderr.contains("discarded"),
        "{stderr}"
    );
    assert_eq!(manual_buffered(&root, &server), 0);
    // The next run is a new sample, not a replay.
    let result = send_sample(&root, &server, "lost");
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let writes = server.writes();
    assert_eq!(writes.len(), 2);
    assert_ne!(request_id(&writes[0]), request_id(&writes[1]));
    assert_secret_absent(root.path(), PLANTED, &["config.json"], &[&stderr]);
}

/// Make the target refuse the next write with this reply, which has no request id. Returns
/// how the daemon would class the failure. The batch must stay buffered, undecided and
/// not counted as dropped, and go out once the target answers.
fn retried(
    queue: &mut Sink,
    server: &Server,
    status: u16,
    code: &'static str,
) -> Option<Permanent> {
    server
        .lock()
        .refusals
        .push_back((status, code, "refused".into()));
    let before = queue.stats();
    queue.enqueue(batch(&[&format!("k{status}")])).unwrap();
    let mut client = server.client();
    let error = queue.flush_step(&mut client).unwrap_err();
    assert_eq!(queue.stats().buffered_rows, 1, "{status}");
    assert_eq!(queue.stats().rows_dropped, before.rows_dropped, "{status}");
    queue.flush(&mut client).unwrap();
    assert_eq!(queue.stats().rows_sent, before.rows_sent + 1, "{status}");
    assert_eq!(queue.stats().buffered_rows, 0, "{status}");
    Permanent::of(&error)
}

// ---------------------------------------------------------------------------------------
// The stop rule
// ---------------------------------------------------------------------------------------

const HALT_ENV: &str = "NABEDRA_MONITOR_TEST_HALT_AFTER_MS";

/// Start a daemon that stops after `millis` ms of a permanent error.
fn start_halting(root: &Temp, config: &Value, millis: u64) -> SenderProcess {
    start_daemon_with(root, config, |command| {
        command.env(HALT_ENV, millis.to_string());
    })
}

/// A config that plans nothing, so that only what the test put in the spool is sent.
fn quiet(server: &Server, host: &str) -> Value {
    daemon_config(server, host)
}

fn prefill(root: &Temp, batches: &[(TableSpec, &str)]) {
    let mut queue = open(root.path(), DISK);
    for (spec, key) in batches {
        queue.enqueue(batch_in(spec.clone(), &[key])).unwrap();
    }
}

fn wait_for_exit(daemon: &mut SenderProcess) -> std::process::ExitStatus {
    wait_for("the daemon did not stop", || daemon.0.try_wait().unwrap())
}

/// Assert that the daemon is still running after `period`, polling so that an early exit
/// is reported when it happens.
fn stays_running(daemon: &mut SenderProcess, period: Duration) {
    let until = Instant::now() + period;
    while Instant::now() < until {
        assert!(
            daemon.0.try_wait().unwrap().is_none(),
            "the daemon stopped by itself"
        );
        thread::sleep(Duration::from_millis(50));
    }
}

fn status_output(root: &Temp, config: &Value, json: bool) -> (String, String) {
    let mut command = monitor_command(root, config);
    command.arg("status");
    if json {
        command.arg("--json");
    }
    let output = command.output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    (
        String::from_utf8_lossy(&output.stdout).into_owned(),
        String::from_utf8_lossy(&output.stderr).into_owned(),
    )
}

fn halted(root: &Temp) -> Option<String> {
    read_status(root)?["halted"].as_str().map(str::to_owned)
}

#[test]
fn a_persistent_401_stops_the_daemon_keeps_every_row_and_a_restart_delivers_them() {
    let server = Server::start();
    // The server wants another token than the config holds, until the test fixes it.
    server.lock().token = "the-servers-token".into();
    let mut config = quiet(&server, "halt-401");
    config["target"]["token"] = json!(PLANTED);
    let root = Temp::new();
    let other = spec("other");
    prefill(
        &root,
        &[
            (spec(TABLE), "a1"),
            (other.clone(), "b1"),
            (spec(TABLE), "a2"),
        ],
    );
    let mut daemon = start_halting(&root, &config, 2_000);
    let status = wait_for_exit(&mut daemon);
    assert_eq!(status.code(), Some(78), "{status:?}");

    let state = read_status(&root).unwrap();
    let reason = state["halted"].as_str().expect("halted is recorded");
    assert!(!reason.starts_with("stopped:"), "{reason}");
    assert!(
        reason.contains("token") && reason.contains("401"),
        "{reason}"
    );
    assert_eq!(state["buffered_rows"], 3);
    assert_eq!(state["rows_dropped"], 0);
    assert!(state["errors"].as_u64().unwrap() >= 2, "{state}");
    // Every row is on disk, exactly as it was, and nothing reached the server.
    let sink = open(root.path(), DISK);
    let stats = sink.stats();
    assert_eq!(
        (stats.buffered_rows, stats.rows_dropped, stats.rows_sent),
        (3, 0, 0)
    );
    drop(sink);
    assert_eq!(row_files(&root.path().join("spool")), 3);
    assert_eq!(server.count("table.insert_many"), 0);
    let log = stderr_logs(&root);
    assert!(log.contains("stopped") || log.contains(reason), "{log}");
    assert!(
        log.contains("token"),
        "the stop message does not say what to do: {log}"
    );

    // `status` says why it stopped and what to do, as text and as JSON.
    let (text, _) = status_output(&root, &config, false);
    assert!(text.contains("Running       no"), "{text}");
    let stopped = text
        .lines()
        .find(|line| line.starts_with("Stopped"))
        .expect("a Stopped line");
    assert!(stopped.contains(reason), "{text}");
    assert!(text.lines().any(|line| line.starts_with("Next")), "{text}");
    let (json, _) = status_output(&root, &config, true);
    let parsed: Value = serde_json::from_str(&json).unwrap();
    assert_eq!(parsed["halted"], reason);
    assert_eq!(parsed["running"], false);
    assert_secret_absent(
        root.path(),
        PLANTED,
        &["config.json"],
        &[&text, &json, &log],
    );

    // The operator fixes the token and starts it again: every row is delivered in order
    // and the reason is cleared.
    server.lock().token = PLANTED.into();
    let mut restarted = start_daemon(&root, &config);
    wait_for("the restart did not deliver the buffered rows", || {
        let status = read_status(&root)?;
        (status["rows_sent"] == 3 && status["buffered_rows"] == 0).then_some(())
    });
    assert!(halted(&root).is_none());
    assert_eq!(written_keys(&server, TABLE), ["a1", "a2"]);
    assert_eq!(written_keys(&server, "other"), ["b1"]);
    assert!(stop_daemon(&mut restarted).success());
    let (text, _) = status_output(&root, &config, false);
    assert!(
        !text.contains("Stopped") && !text.contains("Next"),
        "{text}"
    );
    let (json, _) = status_output(&root, &config, true);
    assert!(
        serde_json::from_str::<Value>(&json)
            .unwrap()
            .get("halted")
            .is_none()
    );
    assert_secret_absent(
        root.path(),
        PLANTED,
        &["config.json"],
        &[&text, &json, &stderr_logs(&root)],
    );
}

#[test]
fn the_halted_reason_is_cleared_as_soon_as_the_daemon_starts_again() {
    let server = Server::start();
    let config = quiet(&server, "cleared");
    let root = Temp::new();
    fs::write(
        root.path().join("state.json"),
        json!({
            "target": server.url(), "last_write_ms": null, "rows_sent": 0, "rows_dropped": 0,
            "buffered_rows": 0, "buffered_bytes": 0, "errors": 1, "last_error": null,
            "send_ms": 0, "updated_ms": 0, "halted": "an old reason"
        })
        .to_string(),
    )
    .unwrap();
    let mut daemon = start_daemon(&root, &config);
    wait_for("the daemon did not start", || {
        let state = read_status(&root)?;
        state.get("halted").is_none().then_some(())
    });
    assert!(stop_daemon(&mut daemon).success());
    assert!(halted(&root).is_none());
}

#[test]
fn a_persistent_table_refusal_with_no_healthy_table_stops_the_daemon() {
    let server = Server::start();
    server.lock().token = PLANTED.into();
    server
        .lock()
        .add_table(TABLE, "id", &[("id", "utf8"), ("count", "utf8")], &[]);
    let config = quiet(&server, "halt-table");
    let root = Temp::new();
    prefill(&root, &[(spec(TABLE), "r1"), (spec(TABLE), "r2")]);
    let mut daemon = start_halting(&root, &config, 2_000);
    let status = wait_for_exit(&mut daemon);
    assert_eq!(status.code(), Some(78), "{status:?}");
    let state = read_status(&root).unwrap();
    let reason = state["halted"].as_str().expect("halted is recorded");
    assert!(!reason.starts_with("stopped:"), "{reason}");
    assert!(
        reason.contains(TABLE) && reason.contains("count") && reason.contains("utf8"),
        "the reason names neither the table nor the column: {reason}"
    );
    assert_eq!(state["buffered_rows"], 2);
    assert_eq!(state["rows_dropped"], 0);
    assert_eq!(row_files(&root.path().join("spool")), 2);
    let (text, _) = status_output(&root, &config, false);
    assert!(
        text.lines()
            .any(|line| line.starts_with("Stopped") && line.contains("count")),
        "{text}"
    );
    assert_secret_absent(
        root.path(),
        PLANTED,
        &["config.json"],
        &[&text, &stderr_logs(&root)],
    );

    // The table is fixed and the daemon started again.
    server.lock().drop_table(TABLE);
    let mut restarted = start_daemon(&root, &config);
    wait_for("the rows were not delivered after the fix", || {
        let status = read_status(&root)?;
        (status["rows_sent"] == 2 && status["buffered_rows"] == 0).then_some(())
    });
    assert!(halted(&root).is_none());
    assert_eq!(written_keys(&server, TABLE), ["r1", "r2"]);
    assert!(stop_daemon(&mut restarted).success());
}

#[test]
fn a_refused_table_does_not_stop_the_daemon_while_another_table_delivers() {
    let server = Server::start();
    server.lock().token = PLANTED.into();
    // The memory table exists with a column of the wrong type; the cpu table is fine.
    server.lock().add_table(
        TABLE,
        "id",
        &[
            ("id", "utf8"),
            ("ts", "int64"),
            ("host", "utf8"),
            ("category", "utf8"),
            ("memory_used_pct", "utf8"),
        ],
        &["memory_used_pct"],
    );
    let root = Temp::with_proc();
    let mut config = quiet(&server, "halt-mixed");
    config["every"] = json!("1s");
    config["collect"]["cpu"] = json!({"every": "1s", "table": "monitor_cpu"});
    config["collect"]["memory"] = json!({"every": "1s"});
    let mut daemon = start_halting(&root, &config, 2_000);
    wait_for("the cpu table never received a row", || {
        (server.lock().has_table("monitor_cpu") && !server.rows("monitor_cpu").is_empty())
            .then_some(())
    });
    // Three times the limit passes with one table refused and the other delivering.
    stays_running(&mut daemon, Duration::from_millis(6_500));
    let state = read_status(&root).unwrap();
    assert!(state.get("halted").is_none(), "{state}");
    let error = state["last_error"]
        .as_str()
        .expect("the refusal stays visible");
    assert!(error.contains("memory_used_pct"), "{error}");
    assert!(state["buffered_rows"].as_u64().unwrap() >= 3, "{state}");
    assert!(
        server.rows("monitor_cpu").len() >= 5,
        "{}",
        server.rows("monitor_cpu").len()
    );
    assert_eq!(state["rows_dropped"], 0);
    let (text, _) = status_output(&root, &config, false);
    assert!(
        text.contains("Running       yes") && !text.contains("Stopped"),
        "{text}"
    );

    // Fixing the table releases its rows, oldest first.
    server.lock().drop_table(TABLE);
    wait_for("the refused table's rows were not delivered", || {
        (server.lock().has_table(TABLE) && !server.rows(TABLE).is_empty()).then_some(())
    });
    wait_for("the buffer did not empty", || {
        (read_status(&root)?["buffered_rows"].as_u64()? == 0).then_some(())
    });
    assert!(stop_daemon(&mut daemon).success());
    let state = server.lock();
    let stamps: Vec<i64> = state
        .operations("table.insert_many")
        .iter()
        .filter(|request| request.status == 200)
        .flat_map(|request| write_rows(&request.body).1)
        .filter(|row| row["category"] == "memory")
        .map(|row| row["ts"].as_i64().unwrap())
        .collect();
    assert!(stamps.len() >= 3);
    assert!(
        stamps.windows(2).all(|pair| pair[0] < pair[1]),
        "out of order: {stamps:?}"
    );
    drop(state);
    assert_secret_absent(
        root.path(),
        PLANTED,
        &["config.json"],
        &[&stderr_logs(&root)],
    );
}

#[test]
fn a_brief_401_that_clears_before_the_limit_does_not_stop_the_daemon() {
    let server = Server::start();
    server.lock().token = PLANTED.into();
    let root = Temp::with_proc();
    let mut config = quiet(&server, "brief-401");
    config["collect"]["cpu"] = json!({"every": "1s"});
    // The token is wrong until the daemon has been refused twice.
    server.lock().token = "rotated-away".into();
    let mut daemon = start_halting(&root, &config, 3_000);
    wait_for("the daemon was never refused twice", || {
        (server.lock().operations("<unauthorized>").len() >= 2).then_some(())
    });
    server.lock().token = PLANTED.into();
    wait_for(
        "the rows were not delivered once the token was accepted",
        || (server.count("table.insert_many") >= 2).then_some(()),
    );
    // Well past the limit counted from the first refusal.
    stays_running(&mut daemon, Duration::from_millis(4_000));
    let state = read_status(&root).unwrap();
    assert!(state.get("halted").is_none(), "{state}");
    assert!(state["errors"].as_u64().unwrap() >= 2);
    assert_eq!(state["rows_dropped"], 0);
    assert!(stop_daemon(&mut daemon).success());
    assert_secret_absent(
        root.path(),
        PLANTED,
        &["config.json"],
        &[&stderr_logs(&root)],
    );
}

#[test]
fn a_refused_connection_never_stops_the_daemon_and_keeps_the_rows() {
    let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = closed.local_addr().unwrap().port();
    drop(closed);
    let server = Server::start();
    server.lock().token = PLANTED.into();
    let mut config = quiet(&server, "no-connection");
    config["target"]["url"] = json!(format!("http://127.0.0.1:{port}"));
    let root = Temp::new();
    prefill(&root, &[(spec(TABLE), "a"), (spec("other"), "b")]);
    let mut daemon = start_halting(&root, &config, 1_000);
    wait_for("the daemon never failed to connect", || {
        (read_status(&root)?["errors"].as_u64()? >= 2).then_some(())
    });
    stays_running(&mut daemon, Duration::from_millis(5_000));
    let state = read_status(&root).unwrap();
    assert!(state.get("halted").is_none(), "{state}");
    assert_eq!(state["buffered_rows"], 2);
    assert_eq!(state["rows_dropped"], 0);
    daemon.0.kill().unwrap();
    daemon.0.wait().unwrap();
    let sink = open(root.path(), DISK);
    assert_eq!(sink.stats().buffered_rows, 2);
    drop(sink);
    assert_eq!(row_files(&root.path().join("spool")), 2);
    assert_eq!(server.requests(), 0);
    assert_secret_absent(
        root.path(),
        PLANTED,
        &["config.json"],
        &[&stderr_logs(&root)],
    );
}

#[test]
fn an_overloaded_target_is_retried_forever_with_or_without_a_request_id() {
    for (status, code) in [
        (429, "rate_limited"),
        (503, "unavailable"),
        (500, "internal"),
    ] {
        let server = Server::start();
        server.lock().token = PLANTED.into();
        // Far more refusals than a daemon could use up in the time of the test.
        for _ in 0..1_000 {
            server
                .lock()
                .refusals
                .push_back((status, code, "refused".into()));
        }
        let config = quiet(&server, "overloaded");
        let root = Temp::new();
        prefill(&root, &[(spec(TABLE), "a")]);
        let mut daemon = start_halting(&root, &config, 1_000);
        wait_for("the daemon was never refused", || {
            (server.lock().operations("<refused>").len() >= 2).then_some(())
        });
        stays_running(&mut daemon, Duration::from_millis(3_500));
        let state = read_status(&root).unwrap();
        assert!(state.get("halted").is_none(), "{status}: {state}");
        assert_eq!(state["buffered_rows"], 1, "{status}");
        assert_eq!(state["rows_dropped"], 0, "{status}");
        daemon.0.kill().unwrap();
        daemon.0.wait().unwrap();
        assert_secret_absent(
            root.path(),
            PLANTED,
            &["config.json"],
            &[&stderr_logs(&root)],
        );
    }
}

#[test]
fn a_rejected_batch_is_dropped_and_counted_and_never_stops_the_daemon() {
    let server = Server::start();
    server.lock().token = PLANTED.into();
    let config = quiet(&server, "rejects");
    let root = Temp::new();
    {
        let mut queue = open(root.path(), DISK);
        for key in ["bad1", "bad2", "bad3"] {
            let mut bad = batch(&[key]);
            bad.rows[0].insert("count".into(), json!("not a number"));
            queue.enqueue(bad).unwrap();
        }
        queue.enqueue(batch(&["good"])).unwrap();
    }
    let mut daemon = start_halting(&root, &config, 1_000);
    wait_for("the good batch was not delivered", || {
        let state = read_status(&root)?;
        (state["rows_sent"] == 1 && state["buffered_rows"] == 0).then_some(())
    });
    stays_running(&mut daemon, Duration::from_millis(2_500));
    let state = read_status(&root).unwrap();
    assert!(state.get("halted").is_none(), "{state}");
    assert_eq!(state["rows_dropped"], 3);
    assert_eq!(written_keys(&server, TABLE), ["good"]);
    assert!(stop_daemon(&mut daemon).success());
}

// ---------------------------------------------------------------------------------------
// A 409 "operation schema changed after admission" on a write
//
// The real server binds a request id to its first decision, error decisions included, so
// the same id and body replay the same 409 forever. The monitor must deliver the batch
// under a fresh request id, once, and must keep treating an uncertain outcome as before.
// ---------------------------------------------------------------------------------------

const SCHEMA_CHANGED: &str = "operation schema changed after admission";

/// A client that carries the planted token, which the server is told to expect.
fn planted_client(server: &Server) -> Client {
    server.lock().token = PLANTED.into();
    Client::new(&TargetConfig {
        url: server.url(),
        database: Some(DATABASE.into()),
        token: PLANTED.into(),
        ca_file: None,
    })
    .unwrap()
}

/// The request ids the server bound to a "schema changed" 409.
fn poisoned_ids(server: &Server) -> BTreeSet<String> {
    server
        .lock()
        .decisions
        .iter()
        .filter(|(_, (_, status, reply))| {
            *status == 409 && reply["error"]["message"] == SCHEMA_CHANGED
        })
        .map(|(id, _)| id.clone())
        .collect()
}

/// Request ids of the writes the server applied.
fn applied_ids(server: &Server) -> Vec<String> {
    server
        .lock()
        .operations("table.insert_many")
        .into_iter()
        .filter(|request| request.status == 200)
        .map(|request| request_id(&request.body))
        .collect()
}

/// Run the sink the way the daemon does, only when a write is due and pausing after an
/// error, until nothing is buffered. Returns every error met on the way.
fn settle(queue: &mut Sink, client: &mut Client, what: &str) -> Vec<nabedra_monitor::Error> {
    let deadline = Instant::now() + Duration::from_secs(40);
    let mut errors = Vec::new();
    while queue.stats().buffered_rows > 0 {
        assert!(
            Instant::now() < deadline,
            "{what}: not delivered, errors: {errors:?}"
        );
        if queue.ready_at(client).is_none_or(|at| at <= Instant::now()) {
            match queue.flush_step(client) {
                Ok(_) => (),
                Err(error) => {
                    errors.push(error);
                    thread::sleep(Duration::from_millis(50));
                }
            }
        } else {
            thread::sleep(Duration::from_millis(10));
        }
    }
    errors
}

fn key_of(row: &Map<String, Value>) -> String {
    row["id"].as_str().unwrap().to_owned()
}

/// The rows are stored exactly once, no poisoned id was ever applied, and a poisoned id
/// was served at least once.
fn assert_delivered_once(server: &Server, expected: &[&str], what: &str) {
    let mut expected: Vec<String> = expected.iter().map(|key| (*key).to_owned()).collect();
    expected.sort();
    let mut stored: Vec<String> = server.rows(TABLE).iter().map(key_of).collect();
    stored.sort();
    assert_eq!(stored, expected, "{what}: stored rows");
    let mut written = written_keys(server, TABLE);
    written.sort();
    assert_eq!(written, expected, "{what}: each row accepted exactly once");
    let poisoned = poisoned_ids(server);
    assert!(!poisoned.is_empty(), "{what}: no 409 was ever served");
    let applied = applied_ids(server);
    assert!(
        applied.iter().all(|id| !poisoned.contains(id)),
        "{what}: a poisoned request id was applied"
    );
    let unique: BTreeSet<_> = applied.iter().collect();
    assert_eq!(
        unique.len(),
        applied.len(),
        "{what}: an id was applied twice"
    );
}

#[test]
fn the_fake_binds_a_schema_changed_409_to_the_request_id_like_the_real_server() {
    let server = Server::start();
    server.lock().add_table("t", "id", &[("id", "utf8")], &[]);
    let id = server.lock().by_name("t").id.clone();
    server.lock().insert_conflicts = 1;
    let request = Uuid::new_v4();
    let body = serde_json::to_vec(
        &json!({"request_id": request, "operation": "table.insert_many",
        "payload": {"table_id": id, "rows": [{"id": "a"}]}}),
    )
    .unwrap();
    let first = post(&server, TOKEN, &body);
    rejected(&first, 409, "conflict", SCHEMA_CHANGED);
    assert_eq!(first.1["request_id"], json!(request));
    // The same id and body replay the 409 for ever, though the schema is now quiet.
    for _ in 0..3 {
        assert_eq!(post(&server, TOKEN, &body), first);
    }
    assert!(server.rows("t").is_empty());
    // Another id is decided afresh.
    let other = serde_json::to_vec(&json!({"request_id": Uuid::new_v4(),
        "operation": "table.insert_many",
        "payload": {"table_id": id, "rows": [{"id": "a"}]}}))
    .unwrap();
    assert_eq!(post(&server, TOKEN, &other).0, 200);
    assert_eq!(server.rows("t").len(), 1);
}

#[test]
fn a_409_schema_changed_on_a_write_is_delivered_once_under_a_fresh_request_id() {
    let server = Server::start();
    let root = Temp::new();
    let mut client = planted_client(&server);
    let mut queue = open(root.path(), DISK);
    queue.enqueue(batch(&["before"])).unwrap();
    queue.flush(&mut client).unwrap();
    assert_eq!(queue.stats().rows_sent, 1);

    server.lock().insert_conflicts = 1;
    let skip = server.requests();
    queue.enqueue(batch(&["x", "y"])).unwrap();
    let errors = settle(&mut queue, &mut client, "one 409");

    let stats = queue.stats();
    assert_eq!(
        (stats.rows_sent, stats.rows_dropped, stats.buffered_rows),
        (3, 0, 0)
    );
    assert_delivered_once(&server, &["before", "x", "y"], "one 409");
    let sequence = since(&server, skip);
    assert_eq!(sequence[0], ("table.insert_many".to_owned(), 409));
    assert_eq!(
        sequence.last().unwrap(),
        &("table.insert_many".to_owned(), 200)
    );
    assert!(
        sequence
            .iter()
            .any(|(operation, _)| operation == "table.describe"),
        "the table was not ensured again: {sequence:?}"
    );
    let writes = server.lock().writes();
    let (poisoned, fresh) = (&writes[1], writes.last().unwrap());
    assert_ne!(request_id(poisoned), request_id(fresh));
    assert_eq!(write_rows(poisoned).1, write_rows(fresh).1);
    // The poisoned id was not resent once its 409 was known.
    let again = writes
        .iter()
        .filter(|body| request_id(body) == request_id(poisoned))
        .count();
    assert_eq!(again, 1, "the poisoned id was resent");
    // Every error mentions the server's reason and none the token.
    for error in &errors {
        assert!(error.to_string().contains(SCHEMA_CHANGED), "{error}");
    }
    assert_secret_absent(root.path(), PLANTED, &[], &[&format!("{errors:?}")]);

    // Later pushes carry on normally on the same cache.
    let before = server.requests();
    queue.enqueue(batch(&["z"])).unwrap();
    queue.flush(&mut client).unwrap();
    assert_eq!(since(&server, before), ops(&[("table.insert_many", 200)]));
}

#[test]
fn a_spool_entry_with_an_already_poisoned_request_id_recovers_after_a_restart() {
    let server = Server::start();
    let root = Temp::new();
    let mut client = planted_client(&server);
    // The pre-fix state, or a crash between the reply and the rebinding: the server has
    // decided the persisted id as a 409 and the monitor never saw the reply.
    {
        let mut queue = open(root.path(), DISK);
        queue.enqueue(batch(&["one", "two"])).unwrap();
        queue.enqueue(batch_in(spec("other"), &["next"])).unwrap();
        server.lock().fault = Some(Fault::Disconnect);
        server.lock().insert_conflicts = 1;
        assert!(queue.flush_step(&mut client).is_err());
        assert_eq!(queue.stats().buffered_rows, 3);
    }
    assert_eq!(poisoned_ids(&server).len(), 1);
    assert_eq!(server.writes().len(), 1);

    let mut queue = open(root.path(), DISK);
    assert_eq!(queue.stats().buffered_rows, 3);
    let errors = settle(&mut queue, &mut client, "poisoned spool entry");
    let stats = queue.stats();
    assert_eq!(
        (stats.rows_sent, stats.rows_dropped, stats.buffered_rows),
        (3, 0, 0)
    );
    assert_delivered_once(&server, &["one", "two"], "poisoned spool entry");
    assert_eq!(written_keys(&server, "other"), ["next"]);
    // The persisted request was replayed with its own body (and the server replayed its
    // decision), then given up for a fresh id.
    let writes = server.writes();
    assert_eq!(
        writes[0], writes[1],
        "the persisted request is replayed first"
    );
    let first = request_id(&writes[0]);
    assert_eq!(
        writes
            .iter()
            .filter(|body| request_id(body) == first)
            .count(),
        2,
        "the poisoned id was resent more than the one replay"
    );
    for error in &errors {
        assert!(error.to_string().contains(SCHEMA_CHANGED), "{error}");
    }
    assert_secret_absent(root.path(), PLANTED, &[], &[&format!("{errors:?}")]);

    // One more restart finds nothing left to do.
    drop(queue);
    let queue = open(root.path(), DISK);
    assert_eq!(queue.stats().buffered_rows, 0);
    assert_eq!(queue.stats().rows_sent, 3);
}

#[test]
fn a_schema_that_keeps_changing_backs_off_and_delivers_once_it_settles() {
    let server = Server::start();
    let root = Temp::new();
    let mut client = planted_client(&server);
    let mut queue = open(root.path(), DISK);
    // Create the table first, so that every later write reaches it.
    queue.enqueue(batch(&["a", "b"])).unwrap();
    queue.flush(&mut client).unwrap();
    queue.enqueue(batch(&["c", "d"])).unwrap();

    // Several attempts in a row meet a changed schema.
    server.lock().insert_conflicts = 3;
    let skip = server.requests();
    let started = Instant::now();
    let errors = settle(&mut queue, &mut client, "a schema that keeps changing");
    let writes = since(&server, skip)
        .iter()
        .filter(|(operation, _)| operation == "table.insert_many")
        .count();
    // Three refusals and the delivery, with room for a replay or two: not a spin.
    assert!(
        (4..=8).contains(&writes),
        "{writes} writes in {:?}",
        started.elapsed()
    );
    assert_delivered_once(&server, &["a", "b", "c", "d"], "keeps changing");
    let stats = queue.stats();
    assert_eq!((stats.rows_dropped, stats.buffered_rows), (0, 0));
    assert_secret_absent(root.path(), PLANTED, &[], &[&format!("{errors:?}")]);
}

#[test]
fn an_endless_schema_race_on_a_write_returns_promptly_keeps_the_rows_and_reports_the_reason() {
    let server = Server::start();
    let root = Temp::new();
    let mut client = planted_client(&server);
    let mut queue = open(root.path(), DISK);
    queue.enqueue(batch(&["a"])).unwrap();
    queue.flush(&mut client).unwrap();
    queue.enqueue(batch(&["b"])).unwrap();
    server.lock().insert_conflicts = 1_000_000;
    let skip = server.requests();

    // One step must come back, not loop for ever on fresh request ids.
    let (sent, received) = std::sync::mpsc::channel();
    let worker = thread::spawn(move || {
        let result = queue.flush_step(&mut client).map_err(|e| e.to_string());
        let _ = sent.send(result);
        (queue, client)
    });
    let result = received
        .recv_timeout(Duration::from_secs(20))
        .expect("a step spun on a schema that keeps changing");
    let (mut queue, mut client) = worker.join().unwrap();
    let writes = since(&server, skip)
        .iter()
        .filter(|(operation, _)| operation == "table.insert_many")
        .count();
    assert!(
        (1..=6).contains(&writes),
        "{writes} writes in one step: {result:?}"
    );
    if let Err(error) = &result {
        // The definite reply is reported with the server's own words.
        assert!(error.contains(SCHEMA_CHANGED), "{error}");
        assert!(error.contains("409"), "{error}");
        assert!(!error.contains(PLANTED), "{error}");
    }
    let stats = queue.stats();
    assert_eq!((stats.rows_sent, stats.rows_dropped), (1, 0));
    assert_eq!(stats.buffered_rows, 1);

    // Once the schema settles the row arrives, once.
    server.lock().insert_conflicts = 0;
    let _ = settle(&mut queue, &mut client, "after the race");
    assert_delivered_once(&server, &["a", "b"], "endless race");
    assert_eq!(queue.stats().rows_dropped, 0);
    assert_secret_absent(root.path(), PLANTED, &[], &[]);
}

#[test]
fn an_uncertain_outcome_still_resends_the_same_request_id_and_body() {
    for fault in [Fault::Disconnect, Fault::Unknown] {
        let server = Server::start();
        let root = Temp::new();
        let mut client = planted_client(&server);
        let mut queue = open(root.path(), DISK);
        queue.enqueue(batch(&["one", "two"])).unwrap();
        server.lock().fault = Some(fault);
        let error = queue.flush_step(&mut client).unwrap_err();
        assert!(!error.to_string().contains(PLANTED), "{fault:?}");
        assert_eq!(queue.stats().buffered_rows, 2, "{fault:?}");
        assert_eq!(queue.stats().rows_dropped, 0, "{fault:?}");
        let skip = server.requests();
        assert!(queue.flush_step(&mut client).unwrap(), "{fault:?}");
        // One replay of the very same request: no ensuring, no fresh id.
        assert_eq!(
            since(&server, skip),
            ops(&[("table.insert_many", 200)]),
            "{fault:?}"
        );
        let writes = server.writes();
        assert_eq!(writes.len(), 2, "{fault:?}");
        assert_eq!(writes[0], writes[1], "{fault:?}");
        assert_eq!(server.rows(TABLE).len(), 2, "{fault:?}");
        assert!(poisoned_ids(&server).is_empty(), "{fault:?}");
        assert_secret_absent(root.path(), PLANTED, &[], &[&error.to_string()]);
    }
}

#[test]
fn a_duplicate_key_409_still_goes_through_verification_and_not_a_fresh_request_id() {
    let server = Server::start();
    let mut client = planted_client(&server);
    let first = Temp::new();
    {
        let mut queue = open(first.path(), DISK);
        queue.enqueue(batch(&["dup"])).unwrap();
        queue.flush(&mut client).unwrap();
    }
    // Another sender wrote the same row earlier, as a lost reply would leave it.
    let second = Temp::new();
    let mut queue = open(second.path(), DISK);
    queue.enqueue(batch(&["dup"])).unwrap();
    let skip = server.requests();
    queue.flush(&mut client).unwrap();
    assert_eq!(
        since(&server, skip),
        ops(&[
            ("table.describe", 200),
            ("table.insert_many", 409),
            ("query.collect", 200),
        ])
    );
    assert_eq!(queue.stats().rows_sent, 1);
    assert_eq!(queue.stats().rows_dropped, 0);
    assert!(poisoned_ids(&server).is_empty());
    assert_eq!(server.rows(TABLE).len(), 1);

    // A duplicate with other values is not accepted either, and is not retried.
    let mut other = batch(&["dup"]);
    other.rows[0].insert("count".into(), json!(5));
    queue.enqueue(other).unwrap();
    let skip = server.requests();
    let error = queue.flush_step(&mut client).unwrap_err();
    assert!(
        error.to_string().contains("conflicts with stored rows"),
        "{error}"
    );
    assert_eq!(
        since(&server, skip),
        ops(&[("table.insert_many", 409), ("query.collect", 200)])
    );
    assert_eq!(queue.stats().rows_dropped, 1);
    assert_secret_absent(second.path(), PLANTED, &[], &[&error.to_string()]);
}

// ---------------------------------------------------------------------------------------
// Error text carries the server's message
// ---------------------------------------------------------------------------------------

#[test]
fn a_definite_reply_is_reported_with_the_servers_message_and_never_the_token() {
    // A write the table rejects, twice.
    let server = Server::start();
    let root = Temp::new();
    let mut client = planted_client(&server);
    let mut queue = open(root.path(), DISK);
    let mut bad = batch(&["bad"]);
    bad.rows[0].insert("count".into(), json!("text"));
    queue.enqueue(bad).unwrap();
    let error = queue.flush_step(&mut client).unwrap_err().to_string();
    assert!(
        error.contains("scalar must match exact column type and be finite"),
        "{error}"
    );
    assert!(
        error.contains("400") && error.contains("validation_error"),
        "{error}"
    );
    assert!(!error.contains(PLANTED), "{error}");

    // A reply without a request id (from a gateway or from overload) keeps its message.
    server
        .lock()
        .refusals
        .push_back((503, "unavailable", "the gateway is draining".into()));
    queue.enqueue(batch(&["good"])).unwrap();
    let error = queue.flush_step(&mut client).unwrap_err().to_string();
    assert!(error.contains("the gateway is draining"), "{error}");
    assert!(error.contains("503"), "{error}");
    assert!(!error.contains(PLANTED), "{error}");

    // The schema changed under a write.
    server.lock().insert_conflicts = 1_000_000;
    let mut texts = vec![error];
    for _ in 0..3 {
        if let Err(error) = queue.flush_step(&mut client) {
            texts.push(error.to_string());
        }
    }
    assert!(
        texts.iter().any(|text| text.contains(SCHEMA_CHANGED)),
        "{texts:?}"
    );
    assert_secret_absent(root.path(), PLANTED, &[], &[&texts.join("\n")]);
}

// ---------------------------------------------------------------------------------------
// The daemon
// ---------------------------------------------------------------------------------------

/// A daemon config that samples the cpu once a second.
fn sampling(server: &Server, host: &str) -> Value {
    let mut config = daemon_config(server, host);
    config["every"] = json!("1s");
    config["collect"]["cpu"] = json!(true);
    config
}

fn timestamps(server: &Server) -> Vec<i64> {
    let mut stamps: Vec<i64> = server
        .rows(TABLE)
        .iter()
        .map(|row| row["ts"].as_i64().unwrap())
        .collect();
    stamps.sort_unstable();
    stamps
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

#[test]
fn a_running_daemon_hit_by_a_409_keeps_delivering_and_ends_with_no_backlog() {
    let server = Server::start();
    server.lock().token = PLANTED.into();
    let config = sampling(&server, "race-host");
    let root = Temp::with_proc();
    let mut daemon = start_daemon(&root, &config);
    wait_for("the daemon never delivered", || {
        (server.count("table.insert_many") >= 2).then_some(())
    });
    server.lock().insert_conflicts = 1;
    wait_for("the 409 was never served", || {
        (!poisoned_ids(&server).is_empty()).then_some(())
    });
    let at = server.rows(TABLE).len();
    // Later ticks keep arriving, whatever the backoff after the 409.
    let deadline = Instant::now() + Duration::from_secs(40);
    loop {
        assert!(
            Instant::now() < deadline,
            "the daemon stopped delivering after the 409: {:?}",
            read_status(&root)
        );
        if let Some(state) = read_status(&root)
            && server.rows(TABLE).len() >= at + 3
            && state["buffered_rows"] == 0
        {
            break;
        }
        thread::sleep(Duration::from_millis(100));
    }
    let (text, _) = status_output(&root, &config, false);
    assert!(!text.contains(PLANTED), "{text}");
    let (json_text, _) = status_output(&root, &config, true);
    let parsed: Value = serde_json::from_str(&json_text).unwrap();
    assert_eq!(parsed["buffered_rows"], 0, "{parsed}");
    assert!(stop_daemon(&mut daemon).success());

    let state = read_status(&root).unwrap();
    assert_eq!(state["buffered_rows"], 0, "{state}");
    assert_eq!(state["rows_dropped"], 0, "{state}");
    let rows = server.rows(TABLE);
    assert_eq!(state["rows_sent"].as_u64().unwrap(), rows.len() as u64);
    // Nothing duplicated: one row per tick, and each tick accepted once.
    let stamps = timestamps(&server);
    assert_eq!(
        stamps.iter().collect::<BTreeSet<_>>().len(),
        stamps.len(),
        "a tick was stored twice"
    );
    let poisoned = poisoned_ids(&server);
    assert!(applied_ids(&server).iter().all(|id| !poisoned.contains(id)));
    assert_eq!(written_keys(&server, TABLE).len(), rows.len());
    // The rows of the refused write are stored, under another request id.
    let refused: Vec<_> = server
        .lock()
        .operations("table.insert_many")
        .into_iter()
        .filter(|request| request.status == 409)
        .map(|request| write_rows(&request.body).1)
        .collect();
    assert!(!refused.is_empty());
    for batch in refused {
        for row in batch {
            assert!(
                rows.iter().any(|stored| stored["id"] == row["id"]),
                "a row of the 409 write was lost"
            );
        }
    }
    assert_secret_absent(
        root.path(),
        PLANTED,
        &["config.json"],
        &[&stderr_logs(&root), &text, &json_text],
    );
}

#[test]
fn a_daemon_facing_a_schema_that_keeps_changing_backs_off_reports_why_and_delivers_after() {
    let server = Server::start();
    server.lock().token = PLANTED.into();
    let config = quiet(&server, "racing-host");
    let root = Temp::new();
    prefill(&root, &[(spec(TABLE), "a")]);
    // The table exists, so that every write reaches it and meets the changed schema.
    server.lock().add_table(
        TABLE,
        "id",
        &[("id", "utf8"), ("count", "int64"), ("note", "utf8")],
        &["note"],
    );
    server.lock().insert_conflicts = 1_000_000;
    let mut daemon = start_daemon(&root, &config);
    let state = wait_for("the reason never reached status", || {
        let state = read_status(&root)?;
        state["last_error"].is_string().then_some(state)
    });
    let message = state["last_error"].as_str().unwrap().to_owned();
    assert!(message.contains(SCHEMA_CHANGED), "{message}");
    assert!(!message.contains(PLANTED), "{message}");
    thread::sleep(Duration::from_millis(4_000));
    let writes = server.count("table.insert_many");
    // With a backoff that starts at a second and doubles, a handful of tries in 4 s.
    assert!((1..=12).contains(&writes), "{writes} writes in about 4 s");
    let state = read_status(&root).unwrap();
    assert_eq!(state["buffered_rows"], 1, "{state}");
    assert_eq!(state["rows_dropped"], 0, "{state}");
    assert!(state.get("halted").is_none(), "{state}");
    stays_running(&mut daemon, Duration::from_millis(200));

    // It settles: the row is delivered, once.
    server.lock().insert_conflicts = 0;
    wait_for("the row was not delivered after the schema settled", || {
        let state = read_status(&root)?;
        (state["rows_sent"] == 1 && state["buffered_rows"] == 0).then_some(())
    });
    assert!(stop_daemon(&mut daemon).success());
    assert_delivered_once(&server, &["a"], "daemon, endless race");
    let state = read_status(&root).unwrap();
    assert_eq!(state["rows_dropped"], 0);
    assert_secret_absent(
        root.path(),
        PLANTED,
        &["config.json"],
        &[&stderr_logs(&root), &message],
    );
}

#[test]
fn a_daemon_restarted_on_a_poisoned_request_id_recovers_and_delivers_once() {
    let server = Server::start();
    server.lock().token = PLANTED.into();
    let config = quiet(&server, "poisoned-host");
    let root = Temp::new();
    let mut client = planted_client(&server);
    {
        // The state a pre-fix monitor left behind: a persisted id the server bound to a 409.
        let mut queue = open(root.path(), DISK);
        queue.enqueue(batch(&["p", "q"])).unwrap();
        server.lock().fault = Some(Fault::Disconnect);
        server.lock().insert_conflicts = 1;
        assert!(queue.flush_step(&mut client).is_err());
    }
    assert_eq!(poisoned_ids(&server).len(), 1);
    let mut daemon = start_daemon(&root, &config);
    wait_for("the poisoned entry was never delivered", || {
        let state = read_status(&root)?;
        (state["rows_sent"] == 2 && state["buffered_rows"] == 0).then_some(())
    });
    assert!(stop_daemon(&mut daemon).success());
    assert_delivered_once(&server, &["p", "q"], "restart on a poisoned id");
    let state = read_status(&root).unwrap();
    assert_eq!(state["rows_dropped"], 0);
    assert_secret_absent(
        root.path(),
        PLANTED,
        &["config.json"],
        &[&stderr_logs(&root)],
    );
}

// ---------------------------------------------------------------------------------------
// Which rows survive a full buffer, end to end
// ---------------------------------------------------------------------------------------

/// Replace the fixture's interface list with `count` interfaces, so that one `net` tick
/// carries that many rows.
fn many_interfaces(root: &Temp, count: usize) {
    let mut dev = String::from(
        "Inter-|   Receive                                                |  Transmit\n \
         face |bytes    packets errs drop fifo frame compressed multicast|bytes    packets \
         errs drop fifo colls carrier compressed\n",
    );
    for index in 0..count {
        dev.push_str(&format!(
            "net{index:05}: 1000 100 1 4 0 0 0 0 2000 200 2 6 0 0 0 0\n"
        ));
    }
    fs::write(root.path().join("proc/net/dev"), dev).unwrap();
}

/// A daemon config that samples only `net`, once a second.
fn heavy(server: &Server, host: &str) -> Value {
    let mut config = daemon_config(server, host);
    config["every"] = json!("1s");
    config["collect"]["net"] = json!(true);
    config
}

/// The rows stored in the table, by tick.
fn ticks(server: &Server) -> BTreeMap<i64, usize> {
    let mut ticks = BTreeMap::new();
    for row in server.rows(TABLE) {
        *ticks.entry(row["ts"].as_i64().unwrap()).or_default() += 1;
    }
    ticks
}

#[test]
fn a_full_buffer_during_an_outage_keeps_the_newest_ticks_and_counts_the_dropped_ones() {
    // The smallest buffer a config allows. A tick of 1,500 interfaces is about 450 KB, so
    // the buffer holds two and every later tick evicts the oldest.
    const LIMIT: u64 = config::MIN_BUFFER;
    const INTERFACES: usize = 1_500;
    let server = Server::start();
    server.lock().token = PLANTED.into();
    // The target is overloaded: every request is refused until the test lets it answer.
    for _ in 0..100_000 {
        server
            .lock()
            .refusals
            .push_back((503, "unavailable", "overloaded".into()));
    }
    let mut config = heavy(&server, "outage-host");
    config["buffer"] = json!({"max_disk": "1MiB"});
    let root = Temp::with_proc();
    many_interfaces(&root, INTERFACES);
    let started = now_ms();
    let mut daemon = start_daemon(&root, &config);

    // Overflow the buffer several times over, watching the real disk use.
    let directory = root.path().join("spool");
    let mut worst = 0;
    let deadline = Instant::now() + Duration::from_secs(60);
    let outage = loop {
        assert!(
            Instant::now() < deadline,
            "the buffer never overflowed: {:?}",
            read_status(&root)
        );
        if directory.exists() {
            worst = worst.max(allocated(&directory));
        }
        if let Some(state) = read_status(&root)
            && state["rows_dropped"].as_u64().unwrap_or(0) >= 4 * INTERFACES as u64
        {
            break state;
        }
        thread::sleep(Duration::from_millis(100));
    };
    assert!(worst <= LIMIT, "{worst} bytes on disk with a {LIMIT} limit");
    assert!(
        !server.lock().has_table(TABLE),
        "a refused target holds a table"
    );
    assert!(outage["buffered_rows"].as_u64().unwrap() > 0, "{outage}");
    // The drops are visible while the outage lasts.
    assert!(outage["last_error"].is_string(), "{outage}");

    // The target answers again.
    server.lock().refusals.clear();
    let deadline = Instant::now() + Duration::from_secs(90);
    loop {
        assert!(
            Instant::now() < deadline,
            "the backlog never drained: {:?}",
            read_status(&root)
        );
        if let Some(state) = read_status(&root)
            && state["rows_sent"].as_u64().unwrap_or(0) > 0
            && state["buffered_rows"] == 0
        {
            break;
        }
        thread::sleep(Duration::from_millis(200));
    }
    // Let a couple of live ticks follow, then stop.
    thread::sleep(Duration::from_millis(2_200));
    assert!(stop_daemon(&mut daemon).success());
    let stopped = now_ms();

    let state = read_status(&root).unwrap();
    let dropped = state["rows_dropped"].as_u64().unwrap();
    let sent = state["rows_sent"].as_u64().unwrap();
    assert_eq!(state["buffered_rows"], 0, "{state}");
    let stored = ticks(&server);
    // Whole ticks were dropped, at least four of them, and every stored tick is whole.
    assert_eq!(dropped % INTERFACES as u64, 0, "{state}");
    let dropped_ticks = (dropped / INTERFACES as u64) as i64;
    assert!(dropped_ticks >= 4, "{state}");
    assert!(
        stored.values().all(|rows| *rows == INTERFACES),
        "a tick was stored in part: {:?}",
        stored.values().collect::<Vec<_>>()
    );
    // No duplicates, and everything the monitor calls sent is stored.
    assert_eq!(server.rows(TABLE).len() as u64, sent, "{state}");
    let written = written_keys(&server, TABLE);
    assert_eq!(written.len() as u64, sent);
    assert_eq!(
        written.iter().collect::<BTreeSet<_>>().len(),
        written.len(),
        "a row was stored twice"
    );
    // The newest ticks survived, up to shutdown...
    let stamps: Vec<i64> = stored.keys().copied().collect();
    let (first, last) = (stamps[0], *stamps.last().unwrap());
    assert!(
        last >= stopped - 3_500,
        "the last stored tick is {} ms before shutdown",
        stopped - last
    );
    // ...with no gap between the surviving outage ticks and the live ones (the oldest
    // were dropped, not the newest)...
    let widest = stamps
        .windows(2)
        .map(|pair| pair[1] - pair[0])
        .max()
        .unwrap();
    assert!(
        widest <= 2_500,
        "a gap of {widest} ms in the stored ticks: the newest of the outage were lost ({state})"
    );
    // ...and what is missing is the start of the timeline, as many ticks as were counted.
    let missing_before = (first - started) / 1_000;
    assert!(
        (missing_before - dropped_ticks).abs() <= 4,
        "{dropped_ticks} ticks dropped, but {missing_before} s lie before the first stored tick"
    );
    assert!(
        first >= started + (dropped_ticks - 2) * 1_000,
        "the earliest ticks were kept: first {first}, start {started}, dropped {dropped_ticks}"
    );
    assert_secret_absent(
        root.path(),
        PLANTED,
        &["config.json"],
        &[&stderr_logs(&root)],
    );
}

// ---------------------------------------------------------------------------------------
// Prompt shutdown while ensuring a table
// ---------------------------------------------------------------------------------------

/// SIGTERM the daemon and return how long it took to exit, bounded.
fn terminate_within(
    daemon: &mut SenderProcess,
    limit: Duration,
) -> (std::process::ExitStatus, Duration) {
    let sent = Instant::now();
    assert_eq!(
        unsafe { libc::kill(daemon.0.id() as i32, libc::SIGTERM) },
        0
    );
    loop {
        if let Some(status) = daemon.0.try_wait().unwrap() {
            return (status, sent.elapsed());
        }
        assert!(
            sent.elapsed() < limit,
            "the daemon was still running {limit:?} after SIGTERM"
        );
        thread::sleep(Duration::from_millis(20));
    }
}

fn restart_delivers_once(
    server: &Server,
    root: &Temp,
    config: &Value,
    expected: &[&str],
    what: &str,
) {
    {
        let mut state = server.lock();
        state.delays.clear();
        state.schema_changed = 0;
        state.insert_conflicts = 0;
    }
    let mut daemon = start_daemon(root, config);
    wait_for("the restarted daemon did not deliver", || {
        let state = read_status(root)?;
        (state["rows_sent"].as_u64()? == expected.len() as u64 && state["buffered_rows"] == 0)
            .then_some(())
    });
    assert!(stop_daemon(&mut daemon).success());
    assert_eq!(written_keys(server, TABLE), expected, "{what}");
    assert_eq!(server.rows(TABLE).len(), expected.len(), "{what}");
    let sink = open(root.path(), DISK);
    assert_eq!(sink.stats().rows_sent, expected.len() as u64, "{what}");
    assert_eq!(sink.stats().rows_dropped, 0, "{what}");
    assert_eq!(sink.stats().buffered_rows, 0, "{what}");
}

#[test]
fn sigterm_while_the_schema_keeps_racing_exits_promptly_and_a_restart_delivers_once() {
    let server = Server::start();
    server.lock().token = PLANTED.into();
    // The table lacks `note`, so every write needs an add_column, which keeps losing.
    server
        .lock()
        .add_table(TABLE, "id", &[("id", "utf8"), ("count", "int64")], &[]);
    {
        let mut state = server.lock();
        state.schema_changed = 1_000_000;
        state
            .delays
            .insert("table.add_column".into(), Duration::from_millis(400));
    }
    let config = quiet(&server, "term-race");
    let root = Temp::new();
    prefill(
        &root,
        &[(spec(TABLE), "a"), (spec(TABLE), "b"), (spec(TABLE), "c")],
    );
    let mut daemon = start_daemon(&root, &config);
    wait_for("the daemon never raced for the schema", || {
        let adds = server
            .lock()
            .arrived
            .iter()
            .filter(|op| *op == "table.add_column")
            .count();
        (adds >= 2).then_some(())
    });
    let (status, took) = terminate_within(&mut daemon, Duration::from_secs(10));
    assert!(status.code().is_some(), "{status:?}: killed by a signal");
    assert!(took < Duration::from_secs(10), "{took:?}");
    let log = stderr_logs(&root);
    assert!(!log.contains("panicked"), "{log}");
    assert_eq!(server.rows(TABLE).len(), 0);
    // The spool is intact: all three rows are still in it, and it opens without complaint.
    {
        let sink = open(root.path(), DISK);
        assert_eq!(sink.stats().buffered_rows, 3);
        assert_eq!(sink.stats().rows_dropped, 0);
    }
    restart_delivers_once(
        &server,
        &root,
        &config,
        &["a", "b", "c"],
        "after a raced stop",
    );
    assert_secret_absent(
        root.path(),
        PLANTED,
        &["config.json"],
        &[&stderr_logs(&root)],
    );
}

#[test]
fn sigterm_while_the_server_is_slow_to_describe_exits_promptly_and_a_restart_delivers_once() {
    let server = Server::start();
    server.lock().token = PLANTED.into();
    server
        .lock()
        .delays
        .insert("table.describe".into(), Duration::from_secs(30));
    let config = quiet(&server, "term-slow");
    let root = Temp::new();
    prefill(&root, &[(spec(TABLE), "a"), (spec(TABLE), "b")]);
    let mut daemon = start_daemon(&root, &config);
    wait_for("the daemon never asked for the table", || {
        server
            .lock()
            .arrived
            .iter()
            .any(|op| op == "table.describe")
            .then_some(())
    });
    let (status, took) = terminate_within(&mut daemon, Duration::from_secs(10));
    assert!(status.code().is_some(), "{status:?}: killed by a signal");
    assert!(took < Duration::from_secs(10), "{took:?}");
    let log = stderr_logs(&root);
    assert!(!log.contains("panicked"), "{log}");
    {
        let sink = open(root.path(), DISK);
        assert_eq!(sink.stats().buffered_rows, 2);
        assert_eq!(sink.stats().rows_dropped, 0);
    }
    restart_delivers_once(&server, &root, &config, &["a", "b"], "after a slow stop");
    assert_secret_absent(
        root.path(),
        PLANTED,
        &["config.json"],
        &[&stderr_logs(&root)],
    );
}

// ---------------------------------------------------------------------------------------
// A busy server must never cost rows
//
// The real server answers HTTP 413 `limit_exceeded` (not applied) both for limits on the
// size of a request and for its own capacity ("worker resource limit exceeded", "worker
// storage capacity unavailable"), and keeps the answer for the request id. The monitor
// tells them apart by message and by how many rows the request carried.
// ---------------------------------------------------------------------------------------

/// Every `table.insert_many` the server saw after the first `skip` requests: the request
/// id, the status and the keys of the rows.
fn writes_since(server: &Server, skip: usize) -> Vec<(String, u16, Vec<String>)> {
    server.lock().requests[skip..]
        .iter()
        .filter(|request| request.operation == "table.insert_many")
        .map(|request| {
            (
                request_id(&request.body),
                request.status,
                write_rows(&request.body).1.iter().map(key_of).collect(),
            )
        })
        .collect()
}

fn owned(keys: &[&str]) -> Vec<String> {
    keys.iter().map(|key| (*key).to_owned()).collect()
}

fn stored_keys(server: &Server) -> Vec<String> {
    server.rows(TABLE).iter().map(key_of).collect()
}

/// [`wait_for`] with a minute, for what takes a dozen sampling ticks.
fn wait_for_long<T>(failure: &str, mut observe: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if let Some(value) = observe() {
            return value;
        }
        assert!(Instant::now() < deadline, "{failure}");
        thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn the_fake_replays_a_capacity_413_for_the_same_request_id_only() {
    let server = Server::start();
    let id = server.lock().add_table("t", "id", &[("id", "utf8")], &[]);
    server.lock().capacity = 1;
    let request = |request_id: Uuid| {
        serde_json::to_vec(
            &json!({"request_id": request_id, "operation": "table.insert_many",
            "payload": {"table_id": id, "rows": [{"id": "a"}]}}),
        )
        .unwrap()
    };
    let first = Uuid::new_v4();
    let reply = post(&server, TOKEN, &request(first));
    rejected(&reply, 413, "limit_exceeded", CAPACITY_MESSAGE);
    assert_eq!(reply.1["request_id"], json!(first));
    assert_eq!(reply.1["error"]["outcome"], "not_applied");
    // The capacity is back, but the same id gets the same answer for ever.
    for _ in 0..3 {
        assert_eq!(post(&server, TOKEN, &request(first)), reply);
    }
    assert!(server.rows("t").is_empty());
    // A new id is decided afresh.
    assert_eq!(post(&server, TOKEN, &request(Uuid::new_v4())).0, 200);
    assert_eq!(server.rows("t").len(), 1);
}

#[test]
fn a_capacity_413_never_splits_or_drops_and_every_retry_uses_a_fresh_request_id() {
    for message in [CAPACITY_MESSAGE, CAPACITY_STORAGE_MESSAGE] {
        for keys in [&["a"][..], &["a", "b", "c", "d", "e"][..]] {
            let what = format!("{message}, {} rows", keys.len());
            let server = Server::start();
            {
                let mut state = server.lock();
                state.capacity = 3;
                state.capacity_message = message.into();
            }
            let root = Temp::new();
            let mut client = planted_client(&server);
            let mut queue = open(root.path(), DISK);
            queue.enqueue(batch(keys)).unwrap();
            let mut texts = Vec::new();
            for attempt in 0..3 {
                let error = queue.flush_step(&mut client).unwrap_err();
                let text = error.to_string();
                assert!(text.contains(message), "{what}: {text}");
                assert!(text.contains("413"), "{what}: {text}");
                assert!(!text.contains(PLANTED), "{what}: {text}");
                // Never a reason for the daemon to stop.
                assert_eq!(Permanent::of(&error), None, "{what}");
                let stats = queue.stats();
                assert_eq!(
                    (stats.buffered_rows, stats.rows_dropped, stats.rows_sent),
                    (keys.len() as u64, 0, 0),
                    "{what}, attempt {attempt}"
                );
                assert!(server.rows(TABLE).is_empty(), "{what}");
                texts.push(text);
            }
            // The server recovers: the same rows are delivered once.
            assert!(queue.flush_step(&mut client).unwrap(), "{what}");
            let stats = queue.stats();
            assert_eq!(
                (stats.rows_sent, stats.rows_dropped, stats.buffered_rows),
                (keys.len() as u64, 0, 0),
                "{what}"
            );
            let writes = writes_since(&server, 0);
            assert_eq!(
                writes.iter().map(|write| write.1).collect::<Vec<_>>(),
                [413, 413, 413, 200],
                "{what}"
            );
            // No split: every request carried every row. A new id each time.
            assert!(
                writes.iter().all(|write| write.2 == owned(keys)),
                "{what}: {writes:?}"
            );
            let ids: BTreeSet<_> = writes.iter().map(|write| &write.0).collect();
            assert_eq!(ids.len(), 4, "{what}: an id was reused");
            assert_eq!(stored_keys(&server), owned(keys), "{what}");
            assert_secret_absent(root.path(), PLANTED, &[], &[&texts.join("\n")]);
        }
    }
}

#[test]
fn a_capacity_413_never_drops_even_a_row_of_a_megabyte_or_more() {
    let server = Server::start();
    server.lock().capacity = 2;
    let root = Temp::new();
    let mut client = planted_client(&server);
    let mut queue = open(root.path(), DISK);
    let mut huge = batch(&["huge"]);
    huge.rows[0].insert("note".into(), json!("x".repeat(1_200_000)));
    queue.enqueue(huge).unwrap();
    for _ in 0..2 {
        let error = queue.flush_step(&mut client).unwrap_err();
        assert!(error.to_string().contains(CAPACITY_MESSAGE), "{error}");
        assert_eq!(queue.stats().rows_dropped, 0);
        assert_eq!(queue.stats().buffered_rows, 1);
    }
    assert!(queue.flush_step(&mut client).unwrap());
    assert_eq!(queue.stats().rows_dropped, 0);
    assert_eq!(queue.stats().rows_sent, 1);
    assert_eq!(stored_keys(&server), ["huge"]);
    let ids: BTreeSet<_> = writes_since(&server, 0).into_iter().map(|w| w.0).collect();
    assert_eq!(ids.len(), 3, "an id was reused");
    assert_secret_absent(root.path(), PLANTED, &[], &[]);
}

#[test]
fn another_413_splits_several_rows_and_decides_a_single_row_by_what_it_says() {
    let size = |message: &'static str| (413, "limit_exceeded", message.to_owned());
    // Several rows: whatever the size message says, send half.
    for message in [
        "mutation memory limit",
        "something nobody has seen before",
        "request body exceeds 8 MiB",
        "batch exceeds 10000 rows",
    ] {
        let server = Server::start();
        server.lock().insert_refusals.push_back(size(message));
        let root = Temp::new();
        let mut client = planted_client(&server);
        let mut queue = open(root.path(), DISK);
        queue.enqueue(batch(&["a", "b", "c", "d"])).unwrap();
        assert!(queue.flush_step(&mut client).unwrap(), "{message}");
        queue.flush(&mut client).unwrap();
        let stats = queue.stats();
        assert_eq!(
            (stats.rows_sent, stats.rows_dropped, stats.buffered_rows),
            (4, 0, 0),
            "{message}"
        );
        let writes = writes_since(&server, 0);
        assert_eq!(
            writes
                .iter()
                .map(|write| (write.1, write.2.len()))
                .collect::<Vec<_>>(),
            [(413, 4), (200, 2), (200, 2)],
            "{message}"
        );
        let ids: BTreeSet<_> = writes.iter().map(|write| &write.0).collect();
        assert_eq!(ids.len(), 3, "{message}: an id was reused");
        assert_eq!(stored_keys(&server), ["a", "b", "c", "d"], "{message}");
        assert_secret_absent(root.path(), PLANTED, &[], &[]);
    }
    // One small row: the two messages about the request alone drop it at once...
    for message in ["request body exceeds 8 MiB", "batch exceeds 10000 rows"] {
        let server = Server::start();
        server.lock().insert_refusals.push_back(size(message));
        let root = Temp::new();
        let mut client = planted_client(&server);
        let mut queue = open(root.path(), DISK);
        queue.enqueue(batch(&["a"])).unwrap();
        let error = queue.flush_step(&mut client).unwrap_err();
        let text = error.to_string();
        assert!(text.contains("rejected by Nabedra"), "{message}: {text}");
        assert!(text.contains(message), "{message}: {text}");
        assert_eq!(Permanent::of(&error), None, "{message}");
        let stats = queue.stats();
        assert_eq!(
            (stats.rows_dropped, stats.buffered_rows, stats.rows_sent),
            (1, 0, 0),
            "{message}"
        );
        assert_eq!(writes_since(&server, 0).len(), 1, "{message}: tried again");
        assert!(server.rows(TABLE).is_empty());
        assert_secret_absent(root.path(), PLANTED, &[], &[&text]);
    }
    // ...any other message does not: it is retried under a fresh id.
    for message in ["mutation memory limit", "something nobody has seen before"] {
        let server = Server::start();
        server.lock().insert_refusals.push_back(size(message));
        let root = Temp::new();
        let mut client = planted_client(&server);
        let mut queue = open(root.path(), DISK);
        queue.enqueue(batch(&["a"])).unwrap();
        let error = queue.flush_step(&mut client).unwrap_err();
        let text = error.to_string();
        assert!(text.contains(message), "{message}: {text}");
        assert!(text.contains("buffered"), "{message}: {text}");
        assert_eq!(Permanent::of(&error), None, "{message}");
        let stats = queue.stats();
        assert_eq!(
            (stats.rows_dropped, stats.buffered_rows, stats.rows_sent),
            (0, 1, 0),
            "{message}"
        );
        assert!(queue.flush_step(&mut client).unwrap());
        assert_eq!(queue.stats().rows_sent, 1, "{message}");
        assert_eq!(queue.stats().rows_dropped, 0, "{message}");
        let writes = writes_since(&server, 0);
        assert_eq!(
            writes.iter().map(|write| write.1).collect::<Vec<_>>(),
            [413, 200],
            "{message}"
        );
        assert_ne!(writes[0].0, writes[1].0, "{message}: the id was reused");
        assert_eq!(stored_keys(&server), ["a"], "{message}");
        assert_secret_absent(root.path(), PLANTED, &[], &[&text]);
    }
}

#[test]
fn a_small_row_refused_for_its_size_is_retried_for_a_while_and_not_dropped() {
    let server = Server::start();
    server.lock().byte_limit = Some(1_500);
    let root = Temp::new();
    let mut client = planted_client(&server);
    let mut queue = open(root.path(), DISK);
    let wide = format!("wide-{}", "x".repeat(3_000));
    queue.enqueue(batch(&[&wide])).unwrap();
    for _ in 0..6 {
        let error = queue.flush_step(&mut client).unwrap_err();
        assert!(
            error.to_string().contains("mutation memory limit"),
            "{error}"
        );
        assert_eq!(queue.stats().rows_dropped, 0);
        assert_eq!(queue.stats().buffered_rows, 1);
    }
    let ids: BTreeSet<_> = writes_since(&server, 0).into_iter().map(|w| w.0).collect();
    assert_eq!(ids.len(), 6, "an id was reused");
    // The server's condition passes: the row arrives once.
    server.lock().byte_limit = None;
    assert!(queue.flush_step(&mut client).unwrap());
    assert_eq!(queue.stats().rows_sent, 1);
    assert_eq!(queue.stats().rows_dropped, 0);
    assert_eq!(stored_keys(&server), std::slice::from_ref(&wide));
    assert_secret_absent(root.path(), PLANTED, &[], &[]);
}

/// A daemon over a spool that holds `keys` as one batch, against a server that answers
/// 413 for its capacity three times and then recovers. The daemon is told to stop after
/// 300 ms of a permanent error.
fn capacity_refused_daemon(keys: &[&str], message: &'static str) {
    let what = format!("{message}, {} rows", keys.len());
    let server = Server::start();
    {
        let mut state = server.lock();
        state.token = PLANTED.into();
        state.capacity = 3;
        state.capacity_message = message.into();
    }
    let config = quiet(&server, "capacity-host");
    let root = Temp::new();
    {
        let mut queue = open(root.path(), DISK);
        queue.enqueue(batch(keys)).unwrap();
    }
    let mut daemon = start_halting(&root, &config, 300);
    // The cause reaches status while it lasts...
    let state = wait_for("the cause never reached status", || {
        let state = read_status(&root)?;
        state["last_error"]
            .as_str()
            .is_some_and(|error| error.contains(message))
            .then_some(state)
    });
    assert_eq!(state["buffered_rows"], keys.len(), "{what}: {state}");
    assert_eq!(state["rows_dropped"], 0, "{what}: {state}");
    let (text, _) = status_output(&root, &config, false);
    assert!(text.contains(message), "{what}: {text}");
    assert!(!text.contains(PLANTED), "{what}: {text}");
    // ...and it never counts toward the stop: refused three times over several seconds,
    // with a stop limit of 300 ms, the daemon is still there.
    wait_for("the server was not refused three times", || {
        (writes_since(&server, 0)
            .iter()
            .filter(|write| write.1 == 413)
            .count()
            >= 3)
            .then_some(())
    });
    stays_running(&mut daemon, Duration::from_millis(500));
    let state = wait_for("the rows were not delivered after the recovery", || {
        let state = read_status(&root)?;
        (state["rows_sent"] == keys.len() && state["buffered_rows"] == 0).then_some(state)
    });
    assert!(state.get("halted").is_none(), "{what}: {state}");
    assert_eq!(state["rows_dropped"], 0, "{what}: {state}");
    assert!(stop_daemon(&mut daemon).success());
    let writes = writes_since(&server, 0);
    assert_eq!(
        writes.iter().map(|write| write.1).collect::<Vec<_>>(),
        [413, 413, 413, 200],
        "{what}"
    );
    assert!(writes.iter().all(|write| write.2 == owned(keys)), "{what}");
    let ids: BTreeSet<_> = writes.iter().map(|write| &write.0).collect();
    assert_eq!(ids.len(), 4, "{what}: an id was reused");
    assert_eq!(stored_keys(&server), owned(keys), "{what}");
    assert_secret_absent(
        root.path(),
        PLANTED,
        &["config.json"],
        &[&stderr_logs(&root), &text],
    );
}

#[test]
fn a_daemon_refused_for_capacity_keeps_a_one_row_batch_and_does_not_stop() {
    capacity_refused_daemon(&["a"], CAPACITY_MESSAGE);
}

#[test]
fn a_daemon_refused_for_capacity_keeps_a_multi_row_batch_whole_and_does_not_stop() {
    capacity_refused_daemon(&["a", "b", "c", "d"], CAPACITY_STORAGE_MESSAGE);
}

#[test]
fn a_daemon_refused_for_capacity_loses_no_tick_and_leaves_no_gap() {
    let server = Server::start();
    {
        let mut state = server.lock();
        state.token = PLANTED.into();
        state.capacity = usize::MAX;
    }
    let config = sampling(&server, "capacity-ticks");
    let root = Temp::with_proc();
    let mut daemon = start_halting(&root, &config, 300);
    wait_for("the server was not refused three times", || {
        (writes_since(&server, 0).len() >= 3).then_some(())
    });
    stays_running(&mut daemon, Duration::from_millis(500));
    // Ticks pile up in the buffer, whole, and the cause is on status.
    let state = wait_for("ticks never piled up", || {
        let state = read_status(&root)?;
        (state["buffered_rows"].as_u64()? >= 3).then_some(state)
    });
    assert_eq!(state["rows_dropped"], 0, "{state}");
    assert!(
        state["last_error"]
            .as_str()
            .is_some_and(|error| error.contains(CAPACITY_MESSAGE)),
        "{state}"
    );
    assert!(server.rows(TABLE).is_empty());
    // The server recovers.
    server.lock().capacity = 0;
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let state = read_status(&root).unwrap();
        if state["rows_sent"].as_u64().unwrap() >= 3
            && state["buffered_rows"].as_u64().unwrap() == 0
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the backlog was not delivered: {state}; stored {:?}",
            timestamps(&server)
        );
        thread::sleep(Duration::from_millis(10));
    }
    thread::sleep(Duration::from_millis(1_300));
    assert!(stop_daemon(&mut daemon).success());

    let state = read_status(&root).unwrap();
    assert_eq!(state["rows_dropped"], 0, "{state}");
    assert_eq!(state["buffered_rows"], 0, "{state}");
    assert!(state.get("halted").is_none(), "{state}");
    let stamps = timestamps(&server);
    assert!(stamps.len() >= 5, "{stamps:?}");
    assert_eq!(state["rows_sent"].as_u64().unwrap(), stamps.len() as u64);
    assert_eq!(
        stamps.iter().collect::<BTreeSet<_>>().len(),
        stamps.len(),
        "a tick was stored twice"
    );
    // One tick a second, from the first to the last: not one is missing.
    let widest = stamps
        .windows(2)
        .map(|pair| pair[1] - pair[0])
        .max()
        .unwrap();
    assert!(widest <= 2_500, "a gap of {widest} ms: {stamps:?}");
    // Every refused write was repeated under a fresh id, and no id was applied twice.
    let writes = writes_since(&server, 0);
    assert!(writes.iter().filter(|write| write.1 == 413).count() >= 3);
    let ids: BTreeSet<_> = writes.iter().map(|write| &write.0).collect();
    assert_eq!(ids.len(), writes.len(), "a request id was reused");
    assert_eq!(written_keys(&server, TABLE).len(), stamps.len());
    assert_secret_absent(
        root.path(),
        PLANTED,
        &["config.json"],
        &[&stderr_logs(&root)],
    );
}

// ---------------------------------------------------------------------------------------
// Any other definite refusal of a write gets a fresh request id
// ---------------------------------------------------------------------------------------

#[test]
fn an_unknown_409_or_4xx_on_a_write_is_delivered_once_under_a_fresh_request_id() {
    for (status, code, message) in [
        (409, "conflict", "a conflict nobody has seen before"),
        (409, "conflict", "request identity has a different body"),
        (410, "gone", "a refusal with another status"),
    ] {
        let what = format!("{status} {message}");
        let server = Server::start();
        let root = Temp::new();
        let mut client = planted_client(&server);
        let mut queue = open(root.path(), DISK);
        queue.enqueue(batch(&["before"])).unwrap();
        queue.flush(&mut client).unwrap();

        server
            .lock()
            .insert_refusals
            .push_back((status, code, message.into()));
        let skip = server.requests();
        queue.enqueue(batch(&["x", "y"])).unwrap();
        let errors = settle(&mut queue, &mut client, &what);

        let stats = queue.stats();
        assert_eq!(
            (stats.rows_sent, stats.rows_dropped, stats.buffered_rows),
            (3, 0, 0),
            "{what}"
        );
        assert_eq!(stored_keys(&server), ["before", "x", "y"], "{what}");
        let writes = writes_since(&server, skip);
        assert_eq!(
            writes.iter().map(|write| write.1).collect::<Vec<_>>(),
            [status, 200],
            "{what}"
        );
        assert_ne!(writes[0].0, writes[1].0, "{what}: the spent id was reused");
        assert_eq!(writes[0].2, writes[1].2, "{what}");
        // The table was ensured again before the fresh id was used.
        assert!(
            since(&server, skip)
                .iter()
                .any(|(operation, _)| operation == "table.describe"),
            "{what}"
        );
        assert_secret_absent(root.path(), PLANTED, &[], &[&format!("{errors:?}")]);
    }
}

#[test]
fn a_refusal_about_load_that_names_the_request_keeps_its_request_id() {
    for status in [408, 429] {
        let server = Server::start();
        let root = Temp::new();
        let mut client = planted_client(&server);
        let mut queue = open(root.path(), DISK);
        queue.enqueue(batch(&["a"])).unwrap();
        server
            .lock()
            .insert_refusals
            .push_back((status, "refused", "slow down".into()));
        for _ in 0..2 {
            let error = queue.flush_step(&mut client).unwrap_err();
            assert!(!error.to_string().contains(PLANTED), "{status}");
            assert_eq!(Permanent::of(&error), None, "{status}");
        }
        // (The fake keeps the first reply for the id, as it does for any decision.)
        let writes = writes_since(&server, 0);
        assert_eq!(writes.len(), 2, "{status}");
        assert_eq!(writes[0].0, writes[1].0, "{status}: the id was replaced");
        assert_eq!(queue.stats().buffered_rows, 1, "{status}");
        assert_eq!(queue.stats().rows_dropped, 0, "{status}");
    }
}

// ---------------------------------------------------------------------------------------
// The buffer has a floor
// ---------------------------------------------------------------------------------------

#[test]
fn a_daemon_refuses_a_buffer_below_one_mebibyte_and_a_reload_keeps_the_old_one() {
    let server = Server::start();
    server.lock().token = PLANTED.into();
    let mut config = quiet(&server, "floor-host");
    config["buffer"] = json!({"max_disk": "512KiB"});
    let root = Temp::new();
    let output = {
        let mut command = monitor_command(&root, &config);
        command.arg("run").output().unwrap()
    };
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
    assert!(stderr.contains("buffer.max_disk"), "{stderr}");
    assert!(stderr.contains("1MiB"), "{stderr}");
    assert!(!stderr.contains(PLANTED), "{stderr}");
    assert_secret_absent(root.path(), PLANTED, &["config.json"], &[&stderr]);

    // A running daemon that is given such a config says why and carries on as it was.
    let mut config = quiet(&server, "floor-host");
    config["buffer"] = json!({"max_disk": "1MiB"});
    let root = Temp::new();
    let mut daemon = start_daemon(&root, &config);
    wait_for("the daemon never started", || {
        read_status(&root).map(|_| ())
    });
    // The daemon notes the config file's identity when its sampling loop starts, a moment
    // after it publishes its first state: a file changed in between is taken as the file it
    // started with, as it was already read. Edit again, a different size each time, until the
    // change is noticed.
    let write_floor = |size: u32| {
        let mut config = config.clone();
        config["buffer"] = json!({"max_disk": format!("{size}KiB")});
        fs::write(
            root.path().join("config.json"),
            serde_json::to_vec(&config).unwrap(),
        )
        .unwrap();
    };
    let mut edits = 0;
    let mut edited = Instant::now();
    write_floor(1000);
    let state = wait_for("the refused reload never reached status", || {
        if edited.elapsed() > Duration::from_millis(2_500) {
            edits += 1;
            edited = Instant::now();
            write_floor(1000 + edits);
        }
        let state = read_status(&root)?;
        state["last_error"]
            .as_str()
            .is_some_and(|error| error.contains("buffer.max_disk"))
            .then_some(state)
    });
    let message = state["last_error"].as_str().unwrap();
    assert!(message.contains("reload"), "{message}");
    assert!(!message.contains(PLANTED), "{message}");
    stays_running(&mut daemon, Duration::from_millis(1_500));
    assert!(read_status(&root).unwrap().get("halted").is_none());
    assert!(stop_daemon(&mut daemon).success());
    assert_secret_absent(
        root.path(),
        PLANTED,
        &["config.json"],
        &[&stderr_logs(&root)],
    );
}

// ---------------------------------------------------------------------------------------
// Drops are visible
// ---------------------------------------------------------------------------------------

#[test]
fn rows_the_buffer_cannot_take_are_counted_and_reported_and_the_rest_is_kept() {
    let server = Server::start();
    let root = Temp::new();
    let mut client = planted_client(&server);
    let mut queue = open(root.path(), MIN_BUFFER);
    let mut rows = batch(&["a"]).rows;
    let mut huge = batch(&["huge"]).rows;
    huge[0].insert("note".into(), json!("x".repeat(1_200_000)));
    rows.extend(huge);
    rows.extend(batch(&["c"]).rows);
    let error = queue
        .enqueue(Batch {
            table: spec(TABLE),
            rows,
        })
        .unwrap_err()
        .to_string();
    assert!(error.contains("dropped"), "{error}");
    assert!(error.contains("buffer.max_disk"), "{error}");
    assert!(error.contains(TABLE), "{error}");
    assert!(
        !error.contains("xxxx"),
        "the error repeats row data: {error}"
    );
    let stats = queue.stats();
    assert_eq!((stats.rows_dropped, stats.buffered_rows), (1, 2));
    queue.flush(&mut client).unwrap();
    assert_eq!(stored_keys(&server), ["a", "c"]);
    assert_eq!(queue.stats().rows_dropped, 1);
    assert_secret_absent(root.path(), PLANTED, &[], &[&error]);
}

#[test]
fn a_tick_of_many_rows_goes_through_the_disk_buffer_and_is_delivered_whole() {
    // About 3 MB of rows in one tick: the sampler holds nothing in memory, so there is no
    // memory bound to drop it for, and the default buffer takes it.
    const INTERFACES: usize = 14_000;
    let server = Server::start();
    server.lock().token = PLANTED.into();
    let config = heavy(&server, "bound-host");
    let root = Temp::with_proc();
    many_interfaces(&root, INTERFACES);
    let mut daemon = start_daemon(&root, &config);
    wait_for_long("the tick was never delivered", || {
        let table = server.lock().has_table(TABLE);
        (table && ticks(&server).values().any(|rows| *rows == INTERFACES)).then_some(())
    });
    assert!(stop_daemon(&mut daemon).success());
    let state = read_status(&root).unwrap();
    assert_eq!(state["rows_dropped"], 0, "{state}");
    assert!(state["last_drop"].is_null(), "{state}");
    assert!(ticks(&server).values().all(|rows| *rows == INTERFACES));
    let log = stderr_logs(&root);
    assert!(
        !log.contains("dropped") && !log.contains("panicked"),
        "{log}"
    );
    let (text, _) = status_output(&root, &config, false);
    assert!(!text.contains("Last drop"), "{text}");
    assert_secret_absent(root.path(), PLANTED, &["config.json"], &[&log, &text]);
}

#[test]
fn a_tick_over_the_buffer_limit_is_dropped_counted_and_the_reason_stays_in_status() {
    // About 3 MB of rows in one tick, over the 1 MiB the smallest buffer allows.
    const INTERFACES: usize = 14_000;
    let server = Server::start();
    server.lock().token = PLANTED.into();
    let mut config = heavy(&server, "bound-host");
    config["buffer"] = json!({"max_disk": "1MiB"});
    let root = Temp::with_proc();
    many_interfaces(&root, INTERFACES);
    let mut daemon = start_daemon(&root, &config);
    let state = wait_for_long("no rows were dropped", || {
        let state = read_status(&root)?;
        (state["rows_dropped"].as_u64()? > 0 && state["last_drop"].is_object()).then_some(state)
    });
    let drop = &state["last_drop"];
    let reason = drop["reason"].as_str().unwrap();
    assert!(reason.contains("buffer.max_disk"), "{reason}");
    assert!(drop["rows"].as_u64().unwrap() >= 1, "{drop}");
    assert!(!reason.contains(PLANTED), "{reason}");
    assert!(daemon.0.try_wait().unwrap().is_none());
    // It stays in status while later ticks go the same way.
    thread::sleep(Duration::from_millis(2_200));
    let (text, _) = status_output(&root, &config, false);
    assert!(text.contains("Rows dropped"), "{text}");
    assert!(
        text.lines()
            .any(|line| line.contains("Last drop") && line.contains("buffer.max_disk")),
        "{text}"
    );
    assert!(stop_daemon(&mut daemon).success());
    let log = stderr_logs(&root);
    assert!(!log.contains("panicked"), "{log}");
    assert_secret_absent(root.path(), PLANTED, &["config.json"], &[&log, &text]);
}

#[test]
fn while_a_write_hangs_heavy_ticks_pile_up_on_disk_and_all_arrive_once_it_ends() {
    // One tick of 4,000 interfaces is over 1 MB. Every one of them is on disk while the
    // first write waits for its reply, and none is dropped.
    const INTERFACES: usize = 4_000;
    let server = Server::start();
    {
        let mut state = server.lock();
        state.token = PLANTED.into();
        state.hold_writes = Some(Duration::from_secs(60));
    }
    let config = heavy(&server, "pending-host");
    let root = Temp::with_proc();
    many_interfaces(&root, INTERFACES);
    let mut daemon = start_daemon(&root, &config);
    // Wait for the backlog, written by the sender's blocked state file or not.
    wait_for_long("the backlog never reached three ticks", || {
        let state = read_status(&root)?;
        (state["buffered_rows"].as_u64()? >= 3 * INTERFACES as u64).then_some(())
    });
    assert_eq!(read_status(&root).unwrap()["rows_dropped"], 0);
    server.lock().hold_writes = None;
    let state = wait_for_long("the backlog never drained", || {
        let state = read_status(&root)?;
        (state["rows_sent"].as_u64()? >= 3 * INTERFACES as u64
            && state["buffered_rows"].as_u64()? == 0)
            .then_some(state)
    });
    assert_eq!(state["rows_dropped"], 0, "{state}");
    assert!(stop_daemon(&mut daemon).success());
    let state = read_status(&root).unwrap();
    let sent = state["rows_sent"].as_u64().unwrap();
    assert_eq!(state["rows_dropped"], 0, "{state}");
    assert_eq!(sent % INTERFACES as u64, 0, "{state}");
    let stored = ticks(&server);
    assert!(stored.values().all(|rows| *rows == INTERFACES));
    assert_eq!(stored.len() as u64 * INTERFACES as u64, sent, "{state}");
    // One tick a second, no gap.
    let stamps: Vec<i64> = stored.keys().copied().collect();
    assert!(
        stamps.windows(2).all(|pair| pair[1] - pair[0] < 1_500),
        "{stamps:?}"
    );
    assert_eq!(written_keys(&server, TABLE).len() as u64, sent);
    assert_secret_absent(
        root.path(),
        PLANTED,
        &["config.json"],
        &[&stderr_logs(&root)],
    );
}

// ---------------------------------------------------------------------------------------
// Shutdown while a write hangs
// ---------------------------------------------------------------------------------------

#[test]
fn sigterm_while_a_write_hangs_exits_in_time_keeps_the_rows_and_a_restart_resends_the_same_id() {
    let server = Server::start();
    {
        let mut state = server.lock();
        state.token = PLANTED.into();
        // The server applies the write and then says nothing for a minute.
        state.hold_writes = Some(Duration::from_secs(60));
    }
    let config = quiet(&server, "hang-host");
    let root = Temp::new();
    prefill(
        &root,
        &[(spec(TABLE), "a"), (spec(TABLE), "b"), (spec(TABLE), "c")],
    );
    let mut daemon = start_daemon(&root, &config);
    wait_for("the daemon never wrote", || {
        (server.count("table.insert_many") >= 1).then_some(())
    });
    let held = server.writes()[0].clone();
    let (status, took) = terminate_within(&mut daemon, Duration::from_secs(8));
    assert!(status.success(), "{status:?}");
    assert!(took < Duration::from_secs(8), "{took:?}");
    let log = stderr_logs(&root);
    assert!(!log.contains("panicked"), "{log}");
    // Every row is still in the buffer, the hung one included, and nothing is lost.
    {
        let sink = open(root.path(), DISK);
        let stats = sink.stats();
        assert_eq!(
            (stats.buffered_rows, stats.rows_dropped, stats.rows_sent),
            (3, 0, 0)
        );
    }
    assert_eq!(stored_keys(&server), ["a"], "the server applied the write");

    // A restart delivers them, and sends the hung write again under the same id and body.
    server.lock().hold_writes = None;
    let mut daemon = start_daemon(&root, &config);
    wait_for("the restarted daemon did not deliver", || {
        let state = read_status(&root)?;
        (state["rows_sent"] == 3 && state["buffered_rows"] == 0).then_some(())
    });
    assert!(stop_daemon(&mut daemon).success());
    let writes = server.writes();
    assert_eq!(writes.len(), 4, "a, a again, b, c");
    assert_eq!(
        writes[1], held,
        "the hung write was not sent again as it was"
    );
    let ids: BTreeSet<_> = writes.iter().map(|body| request_id(body)).collect();
    assert_eq!(ids.len(), 3, "a request id was replaced or reused");
    assert_eq!(stored_keys(&server), ["a", "b", "c"]);
    let sink = open(root.path(), DISK);
    assert_eq!(sink.stats().rows_sent, 3);
    assert_eq!(sink.stats().rows_dropped, 0);
    assert_eq!(sink.stats().buffered_rows, 0);
    assert_secret_absent(
        root.path(),
        PLANTED,
        &["config.json"],
        &[&stderr_logs(&root)],
    );
}

// ---------------------------------------------------------------------------------------
// The server's words in errors, bounded and printable
// ---------------------------------------------------------------------------------------

/// A server message with terminal escapes, line breaks and a tail far past the bound.
fn untidy() -> String {
    format!("start\x1b[31m\nline2\t\r{}end-marker", "a".repeat(300))
}

/// The server's message as an error may show it: 160 characters, controls as spaces.
fn tidied(text: &str) -> String {
    let shown: String = text
        .chars()
        .take(160)
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect();
    format!("{shown}…")
}

#[test]
fn a_long_server_message_with_control_characters_is_cut_and_cleaned_in_every_error() {
    let message = untidy();
    let expected = tidied(&message);
    assert_eq!(expected.chars().count(), 161);
    // A definite refusal twice in a row: the fresh id is refused too, and that is reported.
    let server = Server::start();
    let root = Temp::new();
    let mut client = planted_client(&server);
    let mut queue = open(root.path(), DISK);
    queue.enqueue(batch(&["a"])).unwrap();
    for _ in 0..2 {
        server
            .lock()
            .insert_refusals
            .push_back((409, "conflict", message.clone()));
    }
    let error = queue.flush_step(&mut client).unwrap_err().to_string();
    assert!(!error.chars().any(char::is_control), "{error:?}");
    assert!(error.ends_with(&expected), "{error}");
    assert!(
        error.starts_with("Nabedra HTTP 409 (conflict, not_applied): "),
        "{error}"
    );
    assert!(error.contains("start [31m line2"), "{error}");
    assert!(!error.contains("end-marker"), "{error}");
    assert!(!error.contains(PLANTED), "{error}");
    assert_eq!(queue.stats().buffered_rows, 1);

    // The 413 that keeps the row for later says it the same way.
    server
        .lock()
        .insert_refusals
        .push_back((413, "limit_exceeded", message.clone()));
    let kept = queue.flush_step(&mut client).unwrap_err().to_string();
    assert!(!kept.chars().any(char::is_control), "{kept:?}");
    assert!(kept.contains(&expected), "{kept}");
    assert!(!kept.contains("end-marker"), "{kept}");
    assert!(!kept.contains(PLANTED), "{kept}");
    assert_secret_absent(root.path(), PLANTED, &[], &[&error, &kept]);

    // So does the one that drops a row.
    let server = Server::start();
    let root = Temp::new();
    let mut client = planted_client(&server);
    let mut queue = open(root.path(), DISK);
    let mut huge = batch(&["huge"]);
    huge.rows[0].insert("note".into(), json!("x".repeat(1_100_000)));
    queue.enqueue(huge).unwrap();
    server
        .lock()
        .insert_refusals
        .push_back((413, "limit_exceeded", message));
    let dropped = queue.flush_step(&mut client).unwrap_err().to_string();
    assert!(dropped.contains("rejected by Nabedra"), "{dropped}");
    assert!(dropped.contains(&expected), "{dropped}");
    assert!(!dropped.chars().any(char::is_control), "{dropped:?}");
    assert!(!dropped.contains("end-marker"), "{dropped}");
    assert!(!dropped.contains(PLANTED), "{dropped}");
    assert_eq!(queue.stats().rows_dropped, 1);
    assert_secret_absent(root.path(), PLANTED, &[], &[&dropped]);
}

#[test]
fn a_daemon_reports_a_long_server_message_cut_and_cleaned_in_status_and_the_log() {
    let server = Server::start();
    server.lock().token = PLANTED.into();
    let message = untidy();
    let expected = tidied(&message);
    // The first refusal gets the row a fresh id; the second is what the daemon reports.
    for _ in 0..2 {
        server
            .lock()
            .insert_refusals
            .push_back((409, "conflict", message.clone()));
    }
    let config = quiet(&server, "untidy-host");
    let root = Temp::new();
    prefill(&root, &[(spec(TABLE), "a")]);
    let mut daemon = start_daemon(&root, &config);
    let state = wait_for("the refusal never reached status", || {
        let state = read_status(&root)?;
        state["last_error"]
            .as_str()
            .is_some_and(|error| error.contains("start"))
            .then_some(state)
    });
    let reason = state["last_error"].as_str().unwrap();
    assert!(reason.starts_with("write: "), "{reason}");
    assert!(reason.ends_with(&expected), "{reason}");
    assert!(!reason.chars().any(char::is_control), "{reason:?}");
    assert!(!reason.contains("end-marker"), "{reason}");
    assert!(!reason.contains(PLANTED), "{reason}");
    let (text, _) = status_output(&root, &config, false);
    assert!(text.contains(&expected), "{text}");
    assert!(!text.contains('\x1b'), "{text:?}");
    assert!(!text.contains("end-marker"), "{text}");
    // It goes on and delivers the row.
    wait_for("the row was never delivered", || {
        let state = read_status(&root)?;
        (state["rows_sent"] == 1 && state["buffered_rows"] == 0).then_some(())
    });
    assert!(stop_daemon(&mut daemon).success());
    let log = stderr_logs(&root);
    assert!(!log.contains('\x1b'), "{log:?}");
    assert!(!log.contains("end-marker"), "{log}");
    assert_eq!(stored_keys(&server), ["a"]);
    assert_secret_absent(root.path(), PLANTED, &["config.json"], &[&log, &text]);
}

// ---------------------------------------------------------------------------------------
// What `status` shows of the buffer
// ---------------------------------------------------------------------------------------

/// Read the state file `reads` times, at uneven offsets of 15 to 60 ms (so that the reads
/// fall at every phase of the one-second tick), and return `buffered_rows` of each.
fn buffered_over_time(root: &Temp, reads: usize) -> Vec<u64> {
    let mut seen = Vec::with_capacity(reads);
    let mut noise = 0x2545_f491_4f6c_dd1d_u64;
    while seen.len() < reads {
        noise ^= noise << 13;
        noise ^= noise >> 7;
        noise ^= noise << 17;
        thread::sleep(Duration::from_millis(15 + noise % 46));
        if let Some(state) = read_status(root) {
            seen.push(state["buffered_rows"].as_u64().unwrap());
        }
    }
    seen
}

#[test]
fn a_healthy_daemon_shows_an_empty_buffer_in_status_not_the_tick_in_between() {
    let server = Server::start();
    let config = sampling(&server, "settled-display");
    let root = Temp::with_proc();
    let mut daemon = start_daemon(&root, &config);
    wait_for("the daemon never delivered", || {
        (server.count("table.insert_many") >= 2).then_some(())
    });
    // About 8 s: eight ticks, and some 200 reads.
    let seen = buffered_over_time(&root, 200);
    let zero = seen.iter().filter(|rows| **rows == 0).count();
    let longest = seen
        .split(|rows| *rows == 0)
        .map(<[u64]>::len)
        .max()
        .unwrap_or(0);
    // A tick sits in the buffer for a moment between being sampled and being written, so
    // a read may catch it; it is never the usual picture, and never a steady one. Before
    // the state file was refreshed when a write emptied the buffer, about 80% of reads
    // showed a row, in runs of 25 to 38.
    assert!(
        zero * 100 >= seen.len() * 80,
        "{zero} of {} reads showed an empty buffer: {seen:?}",
        seen.len()
    );
    assert!(
        longest <= 5,
        "{longest} consecutive reads showed buffered rows: {seen:?}"
    );
    // The CLI reads the same file (one read cannot be told from a tick caught on its way).
    let (json_text, _) = status_output(&root, &config, true);
    let parsed: Value = serde_json::from_str(&json_text).unwrap();
    assert!(parsed["buffered_rows"].is_u64(), "{parsed}");
    assert!(stop_daemon(&mut daemon).success());
    assert_eq!(read_status(&root).unwrap()["buffered_rows"], 0);
}

#[test]
fn status_shows_the_backlog_while_writes_are_held_and_keeps_being_refreshed() {
    let server = Server::start();
    server.lock().hold_writes = Some(Duration::from_secs(60));
    let config = sampling(&server, "held-display");
    let root = Temp::with_proc();
    let mut daemon = start_daemon(&root, &config);
    wait_for("no write reached the server", || {
        (server.count("table.insert_many") >= 1).then_some(())
    });
    // The first write hangs; the ticks after it pile up in the buffer, and status says so
    // within a couple of seconds.
    let held_at = Instant::now();
    let first = loop {
        if let Some(state) = read_status(&root)
            && state["buffered_rows"].as_u64().unwrap() >= 1
        {
            break state;
        }
        assert!(
            held_at.elapsed() < Duration::from_secs(3),
            "status showed no buffered row 3 s after the write was held"
        );
        thread::sleep(Duration::from_millis(25));
    };
    let mut stamps = BTreeSet::from([first["updated_ms"].as_i64().unwrap()]);
    let started = Instant::now();
    let mut rows = 0;
    while started.elapsed() < Duration::from_millis(4_500) {
        let state = read_status(&root).unwrap();
        stamps.insert(state["updated_ms"].as_i64().unwrap());
        rows = state["buffered_rows"].as_u64().unwrap();
        assert!(
            rows >= 1,
            "a held write cannot leave the buffer empty: {state}"
        );
        thread::sleep(Duration::from_millis(25));
    }
    // The state file is published about once a second, whatever the held write does.
    assert!(
        stamps.len() >= 3,
        "updated_ms advanced only {} times in 4.5 s: {stamps:?}",
        stamps.len() - 1
    );
    assert!(rows >= 3, "the backlog stopped growing: {rows}");
    assert_eq!(server.count("table.insert_many"), 1);
    server.lock().hold_writes = None;
    assert!(stop_daemon(&mut daemon).success());
}
