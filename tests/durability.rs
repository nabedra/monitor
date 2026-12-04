//! A sampled row is safe on disk whatever the network does, schema churn does not drop a
//! batch, the reason for a drop stays visible in `status`, and a refused row is given up
//! only after the give-up period. All against the fake Nabedra Database server
//! (`tests/fixtures/fake_server.rs`), through the real daemon where the behaviour is the
//! daemon's.

#[path = "fixtures/fake_server.rs"]
mod fake_server;

use fake_server::{CAPACITY_MESSAGE, CAPACITY_STORAGE_MESSAGE, DATABASE, Refusal, Server};
use nabedra_monitor::{
    config,
    sink::{Batch, Sink, TableSpec},
};
use serde_json::{Map, Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    process::{Child, Command, ExitStatus, Stdio},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use uuid::Uuid;

const DISK: u64 = 64 * 1024 * 1024;
const MIN_BUFFER: u64 = config::MIN_BUFFER;
const TABLE: &str = "monitor";
const PLANTED: &str = "planted-token-5d02c9e1a7";
const GIVE_UP_ENV: &str = "NABEDRA_MONITOR_TEST_GIVE_UP_MS";
/// How long a stopping daemon may take, with a write hanging.
const STOP_BOUND: Duration = Duration::from_secs(8);
const SCHEMA_UNKNOWN: &str = "unknown row column";
const SCHEMA_REQUIRED: &str = "complete row must contain every required column";
const SCHEMA_ALL: &str = "complete row must contain every schema column";
const CONTENT: &str = "scalar must match exact column type and be finite";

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

/// A batch whose rows the server refuses for their own content.
fn bad_batch_in(spec: TableSpec, keys: &[&str]) -> Batch {
    let mut batch = batch_in(spec, keys);
    for row in &mut batch.rows {
        row.insert("count".into(), json!("not a number"));
    }
    batch
}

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

    fn spool(&self) -> PathBuf {
        self.0.join("spool")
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

struct Daemon(Child);

impl Drop for Daemon {
    fn drop(&mut self) {
        if self.0.try_wait().ok().flatten().is_none() {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

fn wait_for<T>(failure: &str, mut observe: impl FnMut() -> Option<T>) -> T {
    wait_for_within(Duration::from_secs(20), failure, &mut observe)
}

fn wait_for_within<T>(
    limit: Duration,
    failure: &str,
    observe: &mut impl FnMut() -> Option<T>,
) -> T {
    let deadline = Instant::now() + limit;
    loop {
        if let Some(value) = observe() {
            return value;
        }
        assert!(Instant::now() < deadline, "{failure}");
        thread::sleep(Duration::from_millis(10));
    }
}

fn sleep_until(instant: Instant) {
    let now = Instant::now();
    if instant > now {
        thread::sleep(instant - now);
    }
}

fn daemon_config(server: &Server, host: &str) -> Value {
    json!({
        "target": {"url": server.url(), "database": DATABASE, "token": server.lock().token.clone()},
        "preset": "minimal", "host": host, "cloud_labels": false,
        "collect": {"cpu": false, "memory": false, "pressure": false, "system": false, "fs": false}
    })
}

/// Samples the cpu category every second, nothing else.
fn cpu_config(server: &Server, host: &str) -> Value {
    let mut config = daemon_config(server, host);
    config["every"] = json!("1h");
    config["collect"]["cpu"] = json!({"every": "1s"});
    config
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

fn start_daemon(root: &Temp, config: &Value) -> Daemon {
    start_daemon_with(root, config, |_| ())
}

fn start_daemon_with(root: &Temp, config: &Value, setup: impl FnOnce(&mut Command)) -> Daemon {
    let log_path = root.path().join(format!("stderr-{}.log", Uuid::new_v4()));
    let log = fs::File::create(&log_path).unwrap();
    let mut command = monitor_command(root, config);
    command.arg("run").stdout(Stdio::null()).stderr(log);
    setup(&mut command);
    Daemon(spawn_past_the_lock_race(&mut command, &log_path))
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

fn with_give_up(millis: u64) -> impl FnOnce(&mut Command) {
    move |command| {
        command.env(GIVE_UP_ENV, millis.to_string());
    }
}

/// Send `signal` and wait for the daemon to exit within `bound`.
fn stop(daemon: &mut Daemon, signal: i32, bound: Duration) -> (ExitStatus, Duration) {
    let started = Instant::now();
    assert_eq!(unsafe { libc::kill(daemon.0.id() as i32, signal) }, 0);
    loop {
        if let Some(status) = daemon.0.try_wait().unwrap() {
            return (status, started.elapsed());
        }
        assert!(
            started.elapsed() < bound,
            "the daemon did not exit within {bound:?} of signal {signal}"
        );
        thread::sleep(Duration::from_millis(20));
    }
}

fn terminate(daemon: &mut Daemon) -> ExitStatus {
    let (status, _) = stop(daemon, libc::SIGTERM, STOP_BOUND);
    status
}

fn read_status(root: &Temp) -> Option<Value> {
    serde_json::from_slice(&fs::read(root.path().join("state.json")).ok()?).ok()
}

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

fn assert_secret_absent(root: &Path, secret: &str, except: &[&str], outputs: &[&str]) {
    fn walk(directory: &Path, secret: &str, except: &[&str]) {
        let Ok(entries) = fs::read_dir(directory) else {
            return;
        };
        for entry in entries {
            let Ok(entry) = entry else { continue };
            let path = entry.path();
            if path.is_dir() {
                walk(&path, secret, except);
                continue;
            }
            let name = path.file_name().unwrap().to_string_lossy().into_owned();
            if except.contains(&name.as_str()) {
                continue;
            }
            let Ok(bytes) = fs::read(&path) else { continue };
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

/// The token is nowhere under the root (except the config), in the daemon's stderr or in
/// the output of `status`, plain and JSON.
fn assert_private(root: &Temp, config: &Value) {
    let (text, json) = (
        status_output(root, config, false),
        status_output(root, config, true),
    );
    let logs = stderr_logs(root);
    assert_secret_absent(
        root.path(),
        PLANTED,
        &["config.json"],
        &[&logs, &text, &json],
    );
    assert!(!logs.contains("panicked"), "the daemon panicked: {logs}");
}

fn status_output(root: &Temp, config: &Value, json: bool) -> String {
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
    String::from_utf8_lossy(&output.stdout).into_owned()
}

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

/// The (request id, status) of every write whose rows include the key `key`, in order.
fn attempts_for(server: &Server, key: &str) -> Vec<(String, u16)> {
    server
        .lock()
        .operations("table.insert_many")
        .into_iter()
        .filter(|request| {
            write_rows(&request.body)
                .1
                .iter()
                .any(|row| row["id"].as_str() == Some(key))
        })
        .map(|request| (request_id(&request.body), request.status))
        .collect()
}

/// The keys stored in a table, sorted.
fn stored_keys(server: &Server, table: &str) -> Vec<String> {
    server.lock().by_name(table).rows.keys().cloned().collect()
}

/// For every key, the distinct request ids of the writes the server accepted with it:
/// more than one means a row was accepted twice.
fn accepted_ids(server: &Server) -> BTreeMap<String, BTreeSet<String>> {
    let mut accepted: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for request in server.lock().operations("table.insert_many") {
        if request.status != 200 {
            continue;
        }
        let id = request_id(&request.body);
        for row in write_rows(&request.body).1 {
            accepted
                .entry(row["id"].as_str().unwrap().to_owned())
                .or_default()
                .insert(id.clone());
        }
    }
    accepted
}

fn assert_no_duplicates(server: &Server, what: &str) {
    for (key, ids) in accepted_ids(server) {
        assert_eq!(ids.len(), 1, "{what}: row {key} was accepted under {ids:?}");
    }
}

fn prefill(root: &Temp, batches: Vec<Batch>) {
    let mut queue = open(root.path(), DISK);
    for batch in batches {
        queue.enqueue(batch).unwrap();
    }
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

/// Disk space the files of a directory occupy: allocated blocks. Tolerates files that
/// vanish while it looks.
fn allocated(directory: &Path) -> u64 {
    let Ok(entries) = fs::read_dir(directory) else {
        return 0;
    };
    entries
        .filter_map(|entry| entry.ok()?.metadata().ok())
        .filter(std::fs::Metadata::is_file)
        .map(|metadata| metadata.blocks() * 512)
        .sum()
}

/// The rows of the cpu category on disk in the spool's row files.
fn cpu_rows_on_disk(root: &Temp) -> usize {
    let needle = br#""category":"cpu""#;
    let Ok(entries) = fs::read_dir(root.spool()) else {
        return 0;
    };
    entries
        .filter_map(|entry| {
            let path = entry.ok()?.path();
            path.extension()
                .is_some_and(|ext| ext == "rows")
                .then(|| fs::read(path).ok())?
        })
        .map(|bytes| {
            bytes
                .windows(needle.len())
                .filter(|window| window == needle)
                .count()
        })
        .sum()
}

/// The names of the keys of the state file that record a drop, other than the counters.
fn drop_keys(state: &Value) -> Vec<String> {
    state
        .as_object()
        .unwrap()
        .iter()
        .filter(|(key, value)| {
            key.contains("drop")
                && !matches!(key.as_str(), "rows_dropped" | "sampler_dropped")
                && !value.is_null()
        })
        .map(|(key, _)| key.clone())
        .collect()
}

// ---------------------------------------------------------------------------------------
// 1. A sampled row is safe on disk whatever the network is doing
// ---------------------------------------------------------------------------------------

/// A daemon whose first write has been applied and whose replies then hang.
struct Hung {
    server: Server,
    root: Temp,
    config: Value,
    daemon: Daemon,
    /// When the first write reached the server.
    first: Instant,
    first_body: Vec<u8>,
}

fn hang(host: &str) -> Hung {
    let server = Server::start();
    server.lock().token = PLANTED.into();
    server.lock().hold_writes = Some(Duration::from_secs(120));
    let config = cpu_config(&server, host);
    let root = Temp::with_proc();
    let daemon = start_daemon(&root, &config);
    wait_for("the first write never reached the server", || {
        (server.count("table.insert_many") >= 1).then_some(())
    });
    let first = Instant::now();
    let first_body = server.writes()[0].clone();
    Hung {
        server,
        root,
        config,
        daemon,
        first,
        first_body,
    }
}

impl Hung {
    fn at(&self, seconds: f64) {
        sleep_until(self.first + Duration::from_secs_f64(seconds));
    }
}

#[test]
fn while_a_write_hangs_each_new_tick_reaches_the_disk_buffer_within_a_tick() {
    let mut hung = hang("disk-during-hang");
    hung.at(2.5);
    let early = cpu_rows_on_disk(&hung.root);
    // Ticks 1 and 2 were sampled while tick 0's write hangs: both are on disk.
    assert!(early >= 2, "{early} rows on disk 2.5 s into the hang");
    hung.at(4.5);
    let late = cpu_rows_on_disk(&hung.root);
    assert!(late >= 4, "{late} rows on disk 4.5 s into the hang");
    assert!(late > early, "the spool did not grow: {early} then {late}");
    // The write is still hanging: nothing was delivered by luck.
    assert_eq!(hung.server.count("table.insert_many"), 1);
    hung.server.lock().hold_writes = None;
    assert!(terminate(&mut hung.daemon).success());
    assert_private(&hung.root, &hung.config);
}

#[test]
fn status_follows_the_backlog_while_a_write_hangs() {
    let mut hung = hang("status-during-hang");
    hung.at(2.5);
    let early = wait_for("status never showed the backlog", || {
        let state = read_status(&hung.root)?;
        (state["buffered_rows"].as_u64()? >= 1).then_some(state["buffered_rows"].as_u64()?)
    });
    hung.at(5.0);
    // Ticks 0 to 4 have been sampled; the file may lag by a second or so, so wait for it
    // to catch up rather than read it once.
    let state = wait_for("status never showed three buffered rows", || {
        let state = read_status(&hung.root)?;
        (state["buffered_rows"].as_u64()? >= 3).then_some(state)
    });
    let late = state["buffered_rows"].as_u64().unwrap();
    assert!(late > early || early >= 4, "{early} then {late}");
    assert_eq!(state["rows_dropped"], 0, "{state}");
    // The CLI reads the same file.
    let json: Value = serde_json::from_str(&status_output(&hung.root, &hung.config, true)).unwrap();
    assert!(json["buffered_rows"].as_u64().unwrap() >= 3, "{json}");
    hung.server.lock().hold_writes = None;
    assert!(terminate(&mut hung.daemon).success());
    assert_private(&hung.root, &hung.config);
}

/// Everything the table holds from the daemon that was stopped, in tick order, checked:
/// ticks are one second apart without a gap, nothing was accepted twice, and the write
/// that hung was sent again with the same request id and body.
fn check_recovery(hung: &Hung, restarted_ms: i64, min_ticks: usize, max_ticks: usize) -> usize {
    let server = &hung.server;
    let rows: Vec<(i64, String)> = server
        .lock()
        .by_name(TABLE)
        .rows
        .iter()
        .filter(|(_, row)| row["category"] == "cpu")
        .map(|(key, row)| (row["ts"].as_i64().unwrap(), key.clone()))
        .filter(|(ts, _)| *ts < restarted_ms)
        .collect();
    let first = rows.iter().map(|(ts, _)| *ts).min().expect("no row stored");
    let ticks: BTreeSet<i64> = rows
        .iter()
        .map(|(ts, _)| (ts - first + 500) / 1000)
        .collect();
    assert_eq!(ticks.len(), rows.len(), "two rows for one tick: {rows:?}");
    let wanted: BTreeSet<i64> = (0..rows.len() as i64).collect();
    assert_eq!(ticks, wanted, "a gap in the tick sequence: {rows:?}");
    assert!(
        (min_ticks..=max_ticks).contains(&rows.len()),
        "{} ticks stored, expected {min_ticks} to {max_ticks}",
        rows.len()
    );
    assert_no_duplicates(server, "recovery");

    // The write whose outcome was never learned goes out again, byte for byte.
    let state = server.lock();
    let writes = state.writes();
    assert_eq!(writes[0], hung.first_body);
    assert!(
        writes[1..].contains(&hung.first_body),
        "the in-flight batch was never resent with its request id and body"
    );
    drop(state);
    rows.len()
}

/// Run a stopped daemon's spool through a healthy server with a new daemon, and return
/// the final status.
fn recover(hung: &mut Hung) -> (i64, Value) {
    hung.server.lock().hold_writes = None;
    let restarted_ms = now_ms();
    let mut daemon = start_daemon(&hung.root, &hung.config);
    wait_for("the spool was never delivered", || {
        let delivered = hung
            .server
            .lock()
            .by_name(TABLE)
            .rows
            .values()
            .any(|row| row["ts"].as_i64().unwrap() > restarted_ms);
        // Older ticks go out first, so a new one stored means the backlog is out. The state
        // file is not a test of that: it is written as each tick is buffered.
        delivered.then_some(())
    });
    assert!(terminate(&mut daemon).success());
    let state = read_status(&hung.root).unwrap();
    assert_eq!(state["buffered_rows"], 0, "{state}");
    assert!(drop_keys(&state).is_empty(), "{state}");
    (restarted_ms, state)
}

#[test]
fn a_stop_during_a_hung_write_loses_nothing_sampled_before_it() {
    let mut hung = hang("sigterm-during-hang");
    hung.at(5.0);
    let elapsed = hung.first.elapsed().as_secs() as usize;
    let (status, took) = stop(&mut hung.daemon, libc::SIGTERM, STOP_BOUND);
    assert!(status.success(), "{status:?} after {took:?}");
    assert!(took < STOP_BOUND);
    let (restarted_ms, state) = recover(&mut hung);
    // Ticks 0 to `elapsed - 1` were certainly sampled; the one at the instant of the stop
    // may or may not have been. No bound on loss: every one of them must be there.
    let stored = check_recovery(&hung, restarted_ms, elapsed, elapsed + 2);
    // Stored rows plus rows counted as dropped are the rows sampled, and with a normal
    // buffer nothing is dropped: the ticks are contiguous, so `stored` is all of them.
    assert_eq!(state["rows_dropped"], 0, "{state}");
    assert!(stored >= elapsed);
    assert_private(&hung.root, &hung.config);
}

#[test]
fn a_kill_during_a_hung_write_loses_at_most_the_tick_being_sampled() {
    let mut hung = hang("sigkill-during-hang");
    hung.at(5.0);
    // Ticks 0 to `sampled - 1` had been sampled when the kill came; at most the tick being
    // sampled at that instant, and one more in a race with its spool write, may be lost.
    let sampled = hung.first.elapsed().as_secs() as usize + 1;
    stop(&mut hung.daemon, libc::SIGKILL, STOP_BOUND);
    let (restarted_ms, state) = recover(&mut hung);
    let allowed_loss = 2;
    check_recovery(&hung, restarted_ms, sampled - allowed_loss, sampled + 1);
    assert_eq!(state["rows_dropped"], 0, "{state}");
    assert_private(&hung.root, &hung.config);
}

// ---------------------------------------------------------------------------------------
// Stress: the buffer is shared by the sampling and the sending side
// ---------------------------------------------------------------------------------------

const CATEGORIES: [&str; 4] = ["cpu", "memory", "pressure", "system"];

/// A config whose rows are about 50 KB each, so that the smallest buffer holds a handful of
/// ticks and eviction runs while the sampler enqueues.
fn heavy_config(server: &Server) -> Value {
    let mut config = daemon_config(server, "stress-host");
    config["every"] = json!("1s");
    config["buffer"] = json!({"max_disk": "1MiB"});
    for category in CATEGORIES {
        config["collect"][category] = json!(true);
    }
    let labels: Map<String, Value> = (0..50)
        .map(|index| (format!("label_{index:02}"), json!("x".repeat(1000))))
        .collect();
    config["labels"] = Value::Object(labels);
    config
}

/// A small deterministic generator, so that a run is repeatable in what it does.
struct Lcg(u64);

impl Lcg {
    fn below(&mut self, bound: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (self.0 >> 33) % bound
    }
}

/// What the stress test watches while the server misbehaves.
struct Watch {
    stop: Arc<AtomicBool>,
    worst_disk: Arc<AtomicU64>,
    worst_silence_ms: Arc<AtomicU64>,
    thread: thread::JoinHandle<()>,
}

impl Watch {
    fn start(root: &Temp) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let worst_disk = Arc::new(AtomicU64::new(0));
        let worst_silence_ms = Arc::new(AtomicU64::new(0));
        let (spool, state) = (root.spool(), root.path().join("state.json"));
        let (halt, disk, silence) = (
            Arc::clone(&stop),
            Arc::clone(&worst_disk),
            Arc::clone(&worst_silence_ms),
        );
        let thread = thread::spawn(move || {
            while !halt.load(Ordering::SeqCst) {
                disk.fetch_max(allocated(&spool), Ordering::SeqCst);
                if let Ok(modified) = fs::metadata(&state).and_then(|meta| meta.modified()) {
                    let age = SystemTime::now()
                        .duration_since(modified)
                        .unwrap_or_default()
                        .as_millis() as u64;
                    silence.fetch_max(age, Ordering::SeqCst);
                }
                thread::sleep(Duration::from_millis(10));
            }
        });
        Self {
            stop,
            worst_disk,
            worst_silence_ms,
            thread,
        }
    }

    fn finish(self) -> (u64, u64) {
        self.stop.store(true, Ordering::SeqCst);
        self.thread.join().unwrap();
        (
            self.worst_disk.load(Ordering::SeqCst),
            self.worst_silence_ms.load(Ordering::SeqCst),
        )
    }
}

#[test]
fn stress_the_shared_buffer_with_a_misbehaving_server() {
    let server = Server::start();
    server.lock().token = PLANTED.into();
    let config = heavy_config(&server);
    let root = Temp::with_proc();
    let mut daemon = start_daemon(&root, &config);
    // A healthy start fixes the first tick.
    wait_for("the first tick was never stored", || {
        (server
            .lock()
            .by_name_opt(TABLE)
            .is_some_and(|table| table.rows.len() >= CATEGORIES.len()))
        .then_some(())
    });
    let watch = Watch::start(&root);

    // Chaos: a long hang that fills the buffer past its limit while ticks keep arriving,
    // then four seconds of seeded random delays, holds and refusals.
    server.lock().hold_writes = Some(Duration::from_secs(30));
    thread::sleep(Duration::from_secs(5));
    server.lock().hold_writes = None;
    let mut random = Lcg(0x5eed_1234);
    let chaos_end = Instant::now() + Duration::from_secs(4);
    while Instant::now() < chaos_end {
        assert!(daemon.0.try_wait().unwrap().is_none(), "the daemon exited");
        {
            let mut state = server.lock();
            state.delays.clear();
            state.hold_writes = None;
            match random.below(6) {
                0 => state.hold_writes = Some(Duration::from_millis(600 + random.below(900))),
                1 => {
                    state.delays.insert(
                        "table.insert_many".into(),
                        Duration::from_millis(random.below(800)),
                    );
                }
                2 => state.insert_refusals.push_back((
                    400,
                    "validation_error",
                    SCHEMA_UNKNOWN.to_owned(),
                )),
                3 => state.capacity = 1,
                4 => state.insert_refusals.push_back((
                    409,
                    "conflict",
                    "operation schema changed after admission".to_owned(),
                )),
                _ => (),
            }
        }
        thread::sleep(Duration::from_millis(300 + random.below(400)));
    }
    {
        let mut state = server.lock();
        state.hold_writes = None;
        state.delays.clear();
        state.insert_refusals.clear();
        state.capacity = 0;
    }
    let healthy_ms = now_ms();

    // Settle: everything buffered goes out and a tick sampled after the chaos arrives.
    wait_for("the buffer never drained after the chaos", || {
        let stored = server
            .lock()
            .by_name(TABLE)
            .rows
            .values()
            .any(|row| row["ts"].as_i64().unwrap() > healthy_ms);
        stored.then_some(())
    });
    let (disk, silence) = watch.finish();
    assert!(terminate(&mut daemon).success(), "the daemon crashed");
    let state = read_status(&root).unwrap();

    let rows: Vec<i64> = server
        .lock()
        .by_name(TABLE)
        .rows
        .values()
        .map(|row| row["ts"].as_i64().unwrap())
        .collect();
    let first = *rows.iter().min().unwrap();
    let last = *rows.iter().max().unwrap();
    // Ticks are one second apart from the first to the last; a tick is one row per category.
    let sampled = ((last - first + 500) / 1000 + 1) as u64 * CATEGORIES.len() as u64;
    let dropped = state["rows_dropped"].as_u64().unwrap();
    assert!(dropped > 0, "the test never evicted anything: {state}");
    assert_eq!(state["buffered_rows"], 0, "{state}");
    assert_eq!(
        rows.len() as u64 + dropped,
        sampled,
        "stored {} + dropped {dropped} != sampled {sampled}",
        rows.len()
    );
    assert_no_duplicates(&server, "stress");
    assert!(
        disk <= MIN_BUFFER,
        "the spool occupied {disk} bytes with buffer.max_disk at {MIN_BUFFER}"
    );
    assert!(
        silence < 5_000,
        "status was not rewritten for {silence} ms: the daemon hung"
    );
    assert_private(&root, &config);
}

// ---------------------------------------------------------------------------------------
// 2. Schema churn does not drop a batch
// ---------------------------------------------------------------------------------------

/// Run the sink as the daemon does, only when a write is due, pausing after an error,
/// until nothing is buffered.
fn settle(queue: &mut Sink, client: &mut nabedra_monitor::sink::Client) -> usize {
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut errors = 0;
    while queue.stats().buffered_rows > 0 {
        assert!(Instant::now() < deadline, "not delivered ({errors} errors)");
        if queue.ready_at(client).is_none_or(|at| at <= Instant::now()) {
            if queue.flush_step(client).is_err() {
                errors += 1;
                thread::sleep(Duration::from_millis(20));
            }
        } else {
            thread::sleep(Duration::from_millis(10));
        }
    }
    errors
}

#[test]
fn consecutive_schema_mismatch_refusals_keep_the_batch_and_deliver_it_once() {
    for (count, message) in [
        (2, SCHEMA_UNKNOWN),
        (5, SCHEMA_UNKNOWN),
        (2, SCHEMA_REQUIRED),
        (2, SCHEMA_ALL),
    ] {
        let server = Server::start();
        server.lock().token = PLANTED.into();
        let mut client =
            nabedra_monitor::sink::Client::new(&nabedra_monitor::config::TargetConfig {
                url: server.url(),
                database: Some(DATABASE.into()),
                token: PLANTED.into(),
                ca_file: None,
            })
            .unwrap();
        let root = Temp::new();
        let mut queue = open(root.path(), DISK);
        queue.enqueue(batch_in(spec(TABLE), &["before"])).unwrap();
        queue.flush(&mut client).unwrap();
        server.lock().insert_refusals.extend(
            std::iter::repeat_with(|| (400, "validation_error", message.to_owned())).take(count),
        );
        let skip = server.requests();
        queue.enqueue(batch_in(spec(TABLE), &["x", "y"])).unwrap();
        let errors = settle(&mut queue, &mut client);
        let what = format!("{count} x {message}");

        let stats = queue.stats();
        assert_eq!(
            (stats.rows_sent, stats.rows_dropped, stats.buffered_rows),
            (3, 0, 0),
            "{what}"
        );
        assert!(errors >= 1, "{what}: no refusal was ever seen");
        assert_eq!(stored_keys(&server, TABLE), ["before", "x", "y"], "{what}");
        assert_no_duplicates(&server, &what);
        let state = server.lock();
        let writes = &state.requests[skip..];
        let refused: Vec<_> = writes
            .iter()
            .filter(|request| request.operation == "table.insert_many" && request.status == 400)
            .collect();
        assert_eq!(refused.len(), count, "{what}");
        // The table was looked at again after the first refusal.
        let first_refusal = writes.iter().position(|r| r.status == 400).unwrap();
        assert!(
            writes[first_refusal..]
                .iter()
                .any(|request| request.operation == "table.describe"),
            "{what}: the table was not checked again"
        );
        // A refusal is bound to its request id for ever, so every attempt has a fresh one.
        let ids: BTreeSet<String> = writes
            .iter()
            .filter(|request| request.operation == "table.insert_many")
            .map(|request| request_id(&request.body))
            .collect();
        assert_eq!(ids.len(), count + 1, "{what}: request ids were reused");
        drop(state);
        assert_secret_absent(root.path(), PLANTED, &[], &[&format!("{errors}")]);
    }
}

#[test]
fn a_refusal_about_the_rows_content_drops_the_batch_at_once_and_counts_it() {
    let server = Server::start();
    server.lock().token = PLANTED.into();
    let mut client = nabedra_monitor::sink::Client::new(&nabedra_monitor::config::TargetConfig {
        url: server.url(),
        database: Some(DATABASE.into()),
        token: PLANTED.into(),
        ca_file: None,
    })
    .unwrap();
    let root = Temp::new();
    let mut queue = open(root.path(), DISK);
    queue.enqueue(batch_in(spec(TABLE), &["warm"])).unwrap();
    queue.flush(&mut client).unwrap();
    queue
        .enqueue(bad_batch_in(spec(TABLE), &["bad1", "bad2"]))
        .unwrap();
    queue.enqueue(batch_in(spec(TABLE), &["good"])).unwrap();
    // The real server's own refusal, then a refusal of its row by name that no re-check of
    // the table can change.
    let started = Instant::now();
    assert!(queue.flush_step(&mut client).is_err());
    let stats = queue.stats();
    assert_eq!((stats.rows_dropped, stats.buffered_rows), (2, 1));
    assert!(started.elapsed() < Duration::from_secs(5));
    server
        .lock()
        .standing_refusals
        .push(Refusal::row("bad3", 400, "validation_error", CONTENT));
    queue.enqueue(batch_in(spec(TABLE), &["bad3"])).unwrap();
    queue.enqueue(batch_in(spec(TABLE), &["after"])).unwrap();
    let errors = settle(&mut queue, &mut client);
    assert!(errors >= 1);
    let stats = queue.stats();
    assert_eq!(
        (stats.rows_sent, stats.rows_dropped, stats.buffered_rows),
        (3, 3, 0)
    );
    assert_eq!(stored_keys(&server, TABLE), ["after", "good", "warm"]);
    assert_no_duplicates(&server, "content");
    assert_secret_absent(root.path(), PLANTED, &[], &[]);
}

#[test]
fn a_schema_race_on_one_table_does_not_hold_up_the_others() {
    let server = Server::start();
    server.lock().token = PLANTED.into();
    let config = daemon_config(&server, "schema-other");
    let root = Temp::new();
    prefill(
        &root,
        vec![
            batch_in(spec("raced"), &["r1"]),
            batch_in(spec("other"), &["o1"]),
            batch_in(spec("other"), &["o2"]),
        ],
    );
    // Both tables exist, and `raced` is refused as if its columns kept changing.
    {
        let mut state = server.lock();
        for name in ["raced", "other"] {
            state.add_table(
                name,
                "id",
                &[("id", "utf8"), ("count", "int64"), ("note", "utf8")],
                &["note"],
            );
        }
        state.standing_refusals.push(Refusal::table(
            "raced",
            400,
            "validation_error",
            SCHEMA_UNKNOWN,
        ));
    }
    let mut daemon = start_daemon(&root, &config);
    wait_for("the other table was held up", || {
        (server.lock().by_name("other").rows.len() == 2).then_some(())
    });
    // The raced table's rows are kept and were tried more than once.
    wait_for("the raced table was not retried", || {
        (attempts_for(&server, "r1").len() >= 2).then_some(())
    });
    // Status catches up with the delivery within a second or two.
    let state = wait_for("status never showed the kept row", || {
        let state = read_status(&root)?;
        (state["rows_sent"] == 2 && state["buffered_rows"] == 1).then_some(state)
    });
    assert_eq!(state["rows_dropped"], 0, "{state}");
    // The table settles; the rows go out once.
    server.lock().standing_refusals.clear();
    wait_for("the raced row was never delivered", || {
        (server.lock().by_name("raced").rows.len() == 1).then_some(())
    });
    assert!(terminate(&mut daemon).success());
    let state = read_status(&root).unwrap();
    assert_eq!(
        (
            state["rows_dropped"].as_u64(),
            state["buffered_rows"].as_u64()
        ),
        (Some(0), Some(0))
    );
    assert_no_duplicates(&server, "other tables");
    assert_private(&root, &config);
}

#[test]
fn the_daemon_keeps_a_batch_through_schema_refusals_and_then_delivers_it() {
    let server = Server::start();
    server.lock().token = PLANTED.into();
    let config = daemon_config(&server, "schema-daemon");
    let root = Temp::new();
    prefill(&root, vec![batch_in(spec(TABLE), &["only"])]);
    // The table is there, so that the first refusals are for the write and not the table.
    server.lock().add_table(
        TABLE,
        "id",
        &[("id", "utf8"), ("count", "int64"), ("note", "utf8")],
        &["note"],
    );
    server.lock().insert_refusals.extend(
        [SCHEMA_UNKNOWN, SCHEMA_REQUIRED]
            .map(|message| (400, "validation_error", message.to_owned())),
    );
    let mut daemon = start_daemon(&root, &config);
    wait_for("the batch was never delivered", || {
        (!server.lock().by_name(TABLE).rows.is_empty()).then_some(())
    });
    assert!(terminate(&mut daemon).success());
    let state = read_status(&root).unwrap();
    assert_eq!(
        (
            state["rows_sent"].as_u64(),
            state["rows_dropped"].as_u64(),
            state["buffered_rows"].as_u64()
        ),
        (Some(1), Some(0), Some(0)),
        "{state}"
    );
    assert!(drop_keys(&state).is_empty(), "{state}");
    assert_eq!(stored_keys(&server, TABLE), ["only"]);
    assert_no_duplicates(&server, "daemon");
    assert_eq!(
        attempts_for(&server, "only")
            .iter()
            .filter(|(_, s)| *s == 400)
            .count(),
        2
    );
    assert_private(&root, &config);
}

#[test]
fn a_persistent_schema_mismatch_keeps_the_rows_and_retries_under_fresh_request_ids() {
    // The give-up period is the production one: half an hour.
    let server = Server::start();
    server.lock().token = PLANTED.into();
    let config = daemon_config(&server, "schema-persists");
    let root = Temp::new();
    prefill(&root, vec![batch_in(spec(TABLE), &["stuck"])]);
    server.lock().add_table(
        TABLE,
        "id",
        &[("id", "utf8"), ("count", "int64"), ("note", "utf8")],
        &["note"],
    );
    server.lock().standing_refusals.push(Refusal::row(
        "stuck",
        400,
        "validation_error",
        SCHEMA_UNKNOWN,
    ));
    let mut daemon = start_daemon(&root, &config);
    wait_for("the row was not retried", || {
        (attempts_for(&server, "stuck").len() >= 3).then_some(())
    });
    thread::sleep(Duration::from_secs(4));
    let state = read_status(&root).unwrap();
    assert_eq!(state["rows_dropped"], 0, "{state}");
    assert_eq!(state["buffered_rows"], 1, "{state}");
    assert!(drop_keys(&state).is_empty(), "{state}");
    let attempts = attempts_for(&server, "stuck");
    let ids: BTreeSet<_> = attempts.iter().map(|(id, _)| id.clone()).collect();
    assert_eq!(ids.len(), attempts.len(), "a refused request id was reused");
    // Backed off: not a loop.
    assert!(attempts.len() <= 12, "{} attempts", attempts.len());
    // The schema settles, and the row goes out once.
    server.lock().standing_refusals.clear();
    wait_for("the row was never delivered", || {
        (server.lock().by_name(TABLE).rows.len() == 1).then_some(())
    });
    assert!(terminate(&mut daemon).success());
    assert_no_duplicates(&server, "persistent mismatch");
    assert_private(&root, &config);
}

// ---------------------------------------------------------------------------------------
// 3. The reason for dropped rows stays visible
// ---------------------------------------------------------------------------------------

/// The text of the `status` line that is about the last drop, if there is one.
fn drop_line(text: &str) -> Option<&str> {
    text.lines()
        .find(|line| line.to_ascii_lowercase().contains("last drop"))
}

/// A config that samples the cpu once a second into `monitor` while another table, the
/// one a test feeds the spool for, is refused.
fn feeding_config(server: &Server) -> Value {
    cpu_config(server, "drop-record")
}

#[test]
fn status_has_no_drop_record_when_nothing_was_ever_dropped() {
    let server = Server::start();
    server.lock().token = PLANTED.into();
    let config = feeding_config(&server);
    let root = Temp::with_proc();
    let mut daemon = start_daemon(&root, &config);
    wait_for("nothing was delivered", || {
        (read_status(&root)?["rows_sent"].as_u64()? >= 2).then_some(())
    });
    let state = read_status(&root).unwrap();
    assert!(drop_keys(&state).is_empty(), "{state}");
    let text = status_output(&root, &config, false);
    assert!(drop_line(&text).is_none(), "{text}");
    let json: Value = serde_json::from_str(&status_output(&root, &config, true)).unwrap();
    assert!(drop_keys(&json).is_empty(), "{json}");
    assert!(terminate(&mut daemon).success());
    assert_private(&root, &config);
}

#[test]
fn the_last_drop_stays_in_status_through_later_writes_and_is_replaced_by_the_next_drop() {
    let server = Server::start();
    server.lock().token = PLANTED.into();
    let config = feeding_config(&server);
    let root = Temp::with_proc();
    // Two rows the server refuses for their content, in a table of their own.
    prefill(&root, vec![bad_batch_in(spec("legacy"), &["bad1", "bad2"])]);
    let started_ms = now_ms();
    let mut daemon = start_daemon(&root, &config);
    let state = wait_for("the drop was never recorded", || {
        let state = read_status(&root)?;
        (state["rows_dropped"].as_u64()? >= 2 && state.get("last_drop").is_some()).then_some(state)
    });
    let first = state["last_drop"].clone();
    // The reason, the number of rows and the time are all there.
    assert_eq!(first["rows"], 2, "{first}");
    assert!(
        first["at_ms"].as_i64().unwrap() >= started_ms
            && first["at_ms"].as_i64().unwrap() <= now_ms(),
        "{first}"
    );
    let reason = first["reason"].as_str().unwrap();
    assert!(reason.contains(CONTENT), "{reason}");
    assert!(!reason.contains(PLANTED));

    // Several successful writes later it is still there, unchanged.
    let sent = state["rows_sent"].as_u64().unwrap();
    wait_for("later writes never succeeded", || {
        (read_status(&root)?["rows_sent"].as_u64()? >= sent + 3).then_some(())
    });
    let later = read_status(&root).unwrap();
    assert_eq!(later["last_drop"], first, "{later}");
    let text_output = status_output(&root, &config, false);
    let line = drop_line(&text_output).unwrap_or_else(|| panic!("no drop line: {text_output}"));
    assert!(line.contains(CONTENT) && line.contains('2'), "{line}");
    let json: Value = serde_json::from_str(&status_output(&root, &config, true)).unwrap();
    assert_eq!(json["last_drop"], first, "{json}");
    assert_eq!(drop_keys(&json), ["last_drop"]);
    // The next drop replaces it: sampled rows refused for their content. The batch is
    // refused again once the table has been looked at again, so refuse twice.
    server
        .lock()
        .standing_refusals
        .push(Refusal::table(TABLE, 400, "validation_error", CONTENT).times(2));
    wait_for("the second drop never replaced the first", || {
        let state = read_status(&root)?;
        (state["rows_dropped"].as_u64()? >= 3 && state["last_drop"] != first).then_some(())
    });
    // Whatever refusals are left over are cleared; the record then settles.
    server.lock().standing_refusals.clear();
    thread::sleep(Duration::from_millis(2_500));
    let replaced = read_status(&root).unwrap();
    let second = &replaced["last_drop"];
    assert!(second["rows"].as_u64().unwrap() >= 1, "{second}");
    assert_ne!(second, &first);
    assert!(second["reason"].as_str().unwrap().contains(CONTENT));
    assert!(second["at_ms"].as_i64() >= first["at_ms"].as_i64());
    assert!(
        replaced["rows_dropped"].as_u64().unwrap() >= 3,
        "{replaced}"
    );
    assert!(terminate(&mut daemon).success());

    // It survives the daemon: stopped, and after a restart that drops nothing.
    let stopped = status_output(&root, &config, true);
    let stopped: Value = serde_json::from_str(&stopped).unwrap();
    assert_eq!(stopped["last_drop"], *second);
    let mut daemon = start_daemon(&root, &config);
    let sent = read_status(&root).unwrap()["rows_sent"].as_u64().unwrap();
    wait_for("the restarted daemon never wrote", || {
        (read_status(&root)?["rows_sent"].as_u64()? > sent).then_some(())
    });
    assert_eq!(read_status(&root).unwrap()["last_drop"], *second);
    assert!(terminate(&mut daemon).success());
    assert_private(&root, &config);
}

#[test]
fn a_damaged_drop_record_reads_as_absent() {
    let root = Temp::new();
    let config = json!({"target": {"url": "http://127.0.0.1:9", "token": PLANTED}});
    let state = |last_drop: Value| {
        let mut state = json!({
            "target": "http://127.0.0.1:9", "last_write_ms": null, "rows_sent": 4,
            "rows_dropped": 3, "buffered_rows": 0, "buffered_bytes": 0, "errors": 0,
            "last_error": null, "send_ms": 0, "updated_ms": 0
        });
        state["last_drop"] = last_drop;
        fs::write(root.path().join("state.json"), state.to_string()).unwrap();
    };
    state(json!({"reason": "rejected by Nabedra: bad", "rows": 3, "at_ms": 1_700_000_000_000_i64}));
    let text = status_output(&root, &config, false);
    let line = drop_line(&text).unwrap_or_else(|| panic!("{text}"));
    assert!(
        line.contains("rejected by Nabedra: bad") && line.contains('3'),
        "{line}"
    );
    for damaged in [json!("text"), json!(7), json!([1]), json!({"rows": "x"})] {
        state(damaged.clone());
        let text = status_output(&root, &config, false);
        assert!(drop_line(&text).is_none(), "{damaged}: {text}");
        assert!(text.contains("Rows dropped"), "{text}");
        status_output(&root, &config, true);
    }
}

// ---------------------------------------------------------------------------------------
// 4. The give-up period
// ---------------------------------------------------------------------------------------

/// A daemon with a shortened give-up period, a table that exists and the batches `stuck`
/// and `after` queued in that order in it. The server refuses `stuck` as told.
fn refused_row(
    host: &str,
    give_up_ms: u64,
    refusal: impl FnOnce(Refusal) -> Refusal,
) -> (Server, Temp, Value, Daemon, Instant) {
    let server = Server::start();
    server.lock().token = PLANTED.into();
    let config = daemon_config(&server, host);
    let root = Temp::new();
    prefill(
        &root,
        vec![
            batch_in(spec(TABLE), &["stuck"]),
            batch_in(spec(TABLE), &["after"]),
        ],
    );
    server.lock().add_table(
        TABLE,
        "id",
        &[("id", "utf8"), ("count", "int64"), ("note", "utf8")],
        &["note"],
    );
    server
        .lock()
        .standing_refusals
        .push(refusal(Refusal::row("stuck", 0, "", "")));
    let started = Instant::now();
    let daemon = start_daemon_with(&root, &config, with_give_up(give_up_ms));
    (server, root, config, daemon, started)
}

fn definite(status: u16, code: &'static str, message: &str) -> impl FnOnce(Refusal) -> Refusal {
    let message = message.to_owned();
    move |mut refusal| {
        refusal.status = status;
        refusal.code = code;
        refusal.message = message;
        refusal
    }
}

/// A refused row that is given up after the period: kept at first, retried under fresh
/// request ids, then dropped and counted with its cause in `status`, and the row behind it
/// is delivered.
fn assert_given_up_after_the_period(
    host: &str,
    status: u16,
    code: &'static str,
    message: &'static str,
) {
    let give_up = 2_500;
    let (server, root, config, mut daemon, started) =
        refused_row(host, give_up, definite(status, code, message));
    wait_for("the row was never tried", || {
        (!attempts_for(&server, "stuck").is_empty()).then_some(())
    });
    // Well inside the period it is kept and counts as buffered, not dropped.
    thread::sleep(Duration::from_millis(1_000));
    let state = read_status(&root).unwrap();
    assert_eq!(state["rows_dropped"], 0, "{host}: dropped early: {state}");
    assert_eq!(state["buffered_rows"], 2, "{host}: {state}");

    let state = wait_for("the row was never given up", || {
        let state = read_status(&root)?;
        (state["rows_dropped"].as_u64()? == 1).then_some(state)
    });
    assert!(
        started.elapsed() >= Duration::from_millis(give_up),
        "{host}: given up after {:?}, before the period",
        started.elapsed()
    );
    // The row behind it follows.
    wait_for("the row behind it was never delivered", || {
        (server.lock().by_name(TABLE).rows.len() == 1).then_some(())
    });
    assert_eq!(stored_keys(&server, TABLE), ["after"], "{host}");
    let attempts = attempts_for(&server, "stuck");
    let ids: BTreeSet<_> = attempts.iter().map(|(id, _)| id.clone()).collect();
    assert!(
        attempts.len() >= 2,
        "{host}: tried {} times",
        attempts.len()
    );
    assert_eq!(ids.len(), attempts.len(), "{host}: a request id was reused");
    assert!(attempts.iter().all(|(_, status)| *status != 200));

    // The cause is in status, in the drop record, with the rows.
    let keys = drop_keys(&read_status(&root).unwrap());
    assert_eq!(keys.len(), 1, "{host}: {state}");
    let state = read_status(&root).unwrap();
    let record = state[&keys[0]].to_string();
    assert!(
        record.contains(message) || record.contains(code),
        "{host}: the drop record does not name the cause: {record}"
    );
    let text = status_output(&root, &config, false);
    let line = drop_line(&text).unwrap_or_else(|| panic!("{host}: no drop line in {text}"));
    assert!(line.contains(message) || line.contains(code), "{line}");
    assert!(terminate(&mut daemon).success());
    assert_eq!(read_status(&root).unwrap()["buffered_rows"], 0);
    assert_no_duplicates(&server, host);
    assert_private(&root, &config);
}

#[test]
fn a_row_refused_for_an_unknown_reason_is_dropped_only_after_the_give_up_period() {
    assert_given_up_after_the_period(
        "giveup-409",
        409,
        "conflict",
        "something the server did not explain",
    );
}

#[test]
fn a_small_row_refused_for_the_servers_memory_is_dropped_only_after_the_give_up_period() {
    assert_given_up_after_the_period("giveup-413", 413, "limit_exceeded", "mutation memory limit");
}

#[test]
fn a_schema_mismatch_is_kept_only_up_to_the_give_up_period() {
    assert_given_up_after_the_period("giveup-schema", 400, "validation_error", SCHEMA_UNKNOWN);
}

#[test]
fn a_capacity_refusal_is_never_dropped_however_long_it_lasts() {
    for message in [CAPACITY_MESSAGE, CAPACITY_STORAGE_MESSAGE] {
        let give_up = 1_000;
        let (server, root, config, mut daemon, _) = refused_row(
            "capacity",
            give_up,
            definite(413, "limit_exceeded", message),
        );
        wait_for("the row was never tried", || {
            (!attempts_for(&server, "stuck").is_empty()).then_some(())
        });
        // Well past the period: six times as long.
        thread::sleep(Duration::from_millis(6 * give_up));
        let state = read_status(&root).unwrap();
        assert_eq!(state["rows_dropped"], 0, "{message}: {state}");
        assert_eq!(state["buffered_rows"], 2, "{message}: {state}");
        assert!(drop_keys(&state).is_empty(), "{message}: {state}");
        assert!(
            attempts_for(&server, "stuck").len() >= 2,
            "{message}: not retried"
        );
        assert!(daemon.0.try_wait().unwrap().is_none());
        // The server recovers: both rows go out, in order, once.
        server.lock().standing_refusals.clear();
        wait_for("the rows were never delivered", || {
            (server.lock().by_name(TABLE).rows.len() == 2).then_some(())
        });
        assert!(terminate(&mut daemon).success());
        assert_eq!(stored_keys(&server, TABLE), ["after", "stuck"]);
        let state = read_status(&root).unwrap();
        assert_eq!(state["rows_dropped"], 0, "{state}");
        assert_no_duplicates(&server, message);
        assert_private(&root, &config);
    }
}

// ---------------------------------------------------------------------------------------
// 4. The shared buffer while a write is in flight
// ---------------------------------------------------------------------------------------

/// A batch of one row of about 600 KiB: the smallest buffer a config allows holds one,
/// not two.
fn large(key: &str) -> Batch {
    let mut batch = batch_in(spec(TABLE), &[key]);
    batch.rows[0].insert("note".into(), json!("x".repeat(600 * 1024)));
    batch
}

/// The write of the sink's oldest batch, sent from another thread, with the server's reply
/// held back until it is finished. Starting returns once the server has the request, so
/// the batch is certainly in flight.
struct InFlight {
    writer: thread::JoinHandle<(Sink, Result<bool, String>)>,
    release: std::sync::mpsc::Sender<()>,
}

impl InFlight {
    fn start(server: &Server, mut queue: Sink) -> Self {
        let mut client = server.client();
        let (arrived, release) = server.stall_next_write();
        let writer = thread::spawn(move || {
            let step = queue.flush_step(&mut client).map_err(|e| e.to_string());
            (queue, step)
        });
        arrived
            .recv_timeout(Duration::from_secs(20))
            .expect("the write never reached the server");
        Self { writer, release }
    }

    /// Let the reply through and take the sink back with the outcome of the write.
    fn finish(self) -> (Sink, Result<bool, String>) {
        self.release.send(()).unwrap();
        self.writer.join().unwrap()
    }
}

fn counters(stats: nabedra_monitor::sink::Stats) -> (u64, u64, u64) {
    (stats.rows_sent, stats.rows_dropped, stats.buffered_rows)
}

#[test]
fn a_full_buffer_keeps_the_batch_in_flight_and_refuses_one_that_only_it_could_make_room_for() {
    let server = Server::start();
    let root = Temp::new();
    let mut queue = open(root.path(), DISK);
    queue.set_max_disk(MIN_BUFFER).unwrap();
    queue.enqueue(large("held")).unwrap();
    let buffer = queue.buffer();
    let write = InFlight::start(&server, queue);

    // Nothing but the batch being written is there to make room, so the new one is refused
    // and counted: it is not buffered, and the batch in flight is not evicted.
    let refused = buffer.enqueue(large("refused")).unwrap_err();
    assert_eq!(
        refused.lost, 0,
        "the refusal must count the rows: {refused}"
    );
    assert_eq!(counters(buffer.stats()), (0, 1, 1));
    let note = buffer.take_drop().expect("the refusal was not recorded");
    assert_eq!(note.rows, 1);
    assert!(
        note.reason.contains("only the batch being written"),
        "{}",
        note.reason
    );
    assert!(!buffer.requires_reopen());

    // The batch in flight is settled when its write ends, and the buffer is usable again.
    let (mut queue, step) = write.finish();
    assert_eq!(step, Ok(true));
    assert_eq!(counters(queue.stats()), (1, 1, 0));
    assert_eq!(stored_keys(&server, TABLE), ["held"]);
    queue.enqueue(large("after")).unwrap();
    queue.flush(&mut server.client()).unwrap();
    assert_eq!(stored_keys(&server, TABLE), ["after", "held"]);
    assert_eq!(counters(queue.stats()), (2, 1, 0));
    assert_no_duplicates(&server, "full buffer");
}

#[test]
fn a_full_buffer_still_evicts_older_batches_that_are_not_in_flight() {
    // The converse: the refusal is only for room that the batch in flight alone could make.
    let server = Server::start();
    let root = Temp::new();
    let mut queue = open(root.path(), DISK);
    queue.set_max_disk(3 * MIN_BUFFER / 2).unwrap();
    queue.enqueue(large("held")).unwrap();
    queue.enqueue(large("old")).unwrap();
    let buffer = queue.buffer();
    let write = InFlight::start(&server, queue);
    // Two batches fit in a mebibyte and a half, three do not: "old" makes room, "held" stays.
    buffer.enqueue(large("new")).unwrap();
    assert_eq!(counters(buffer.stats()), (0, 1, 2));
    let (mut queue, step) = write.finish();
    assert_eq!(step, Ok(true));
    queue.flush(&mut server.client()).unwrap();
    assert_eq!(stored_keys(&server, TABLE), ["held", "new"]);
    assert_eq!(counters(queue.stats()), (2, 1, 0));
    assert_no_duplicates(&server, "eviction while in flight");
}

#[test]
fn lowering_the_budget_during_a_write_evicts_the_others_and_never_the_batch_in_flight() {
    let server = Server::start();
    let root = Temp::new();
    let mut queue = open(root.path(), DISK);
    queue.set_max_disk(2 * MIN_BUFFER).unwrap();
    queue.enqueue(large("held")).unwrap();
    queue.enqueue(large("later")).unwrap();
    let buffer = queue.buffer();
    let write = InFlight::start(&server, queue);
    buffer.set_max_disk(MIN_BUFFER).unwrap();
    assert_eq!(counters(buffer.stats()), (0, 1, 1));
    let note = buffer.take_drop().expect("the eviction was not recorded");
    assert!(note.reason.contains("lowered"), "{}", note.reason);
    let (queue, step) = write.finish();
    assert_eq!(step, Ok(true));
    assert_eq!(counters(queue.stats()), (1, 1, 0));
    assert_eq!(stored_keys(&server, TABLE), ["held"]);
}

#[test]
fn a_budget_lowered_below_the_batch_in_flight_still_delivers_it() {
    let server = Server::start();
    let root = Temp::new();
    let mut queue = open(root.path(), DISK);
    queue.enqueue(large("held")).unwrap();
    let buffer = queue.buffer();
    let write = InFlight::start(&server, queue);
    // Less than the buffer's own files: whatever is not in flight would go.
    buffer.set_max_disk(1).unwrap();
    assert_eq!(
        counters(buffer.stats()),
        (0, 0, 1),
        "the batch in flight was evicted"
    );
    let (queue, step) = write.finish();
    assert_eq!(step, Ok(true));
    assert_eq!(counters(queue.stats()), (1, 0, 0));
    assert_eq!(stored_keys(&server, TABLE), ["held"]);
}

#[test]
fn a_reload_lowering_buffer_max_disk_during_a_hung_write_evicts_the_others_only() {
    let server = Server::start();
    let mut config = daemon_config(&server, "lower-while-hung");
    config["buffer"] = json!({"max_disk": "2MiB"});
    let root = Temp::new();
    {
        let mut queue = open(root.path(), 2 * MIN_BUFFER);
        queue.enqueue(large("held")).unwrap();
        queue.enqueue(large("later")).unwrap();
    }
    let (arrived, release) = server.stall_next_write();
    let mut daemon = start_daemon(&root, &config);
    arrived
        .recv_timeout(Duration::from_secs(20))
        .expect("the write never reached the server");

    config["buffer"] = json!({"max_disk": "1MiB"});
    fs::write(
        root.path().join("config.json"),
        serde_json::to_vec(&config).unwrap(),
    )
    .unwrap();
    assert_eq!(unsafe { libc::kill(daemon.0.id() as i32, libc::SIGHUP) }, 0);
    let state = wait_for("the eviction never reached status", || {
        let state = read_status(&root)?;
        (state["rows_dropped"] == 1).then_some(state)
    });
    assert_eq!(state["buffered_rows"], 1, "{state}");
    let reason = state["last_drop"]["reason"].as_str().unwrap_or_default();
    assert!(reason.contains("buffer.max_disk"), "{state}");

    release.send(()).unwrap();
    wait_for("the batch in flight was never settled", || {
        let state = read_status(&root)?;
        (state["rows_sent"] == 1 && state["buffered_rows"] == 0).then_some(())
    });
    assert!(terminate(&mut daemon).success());
    let state = read_status(&root).unwrap();
    assert_eq!(state["rows_dropped"], 1, "{state}");
    assert_eq!(stored_keys(&server, TABLE), ["held"]);
    assert_eq!(server.count("table.insert_many"), 1);
    assert_no_duplicates(&server, "reload while hung");
}

#[test]
fn a_write_refused_with_404_twice_in_a_row_keeps_the_rows_and_delivers_them_once() {
    let server = Server::start();
    server.lock().token = PLANTED.into();
    let mut client = nabedra_monitor::sink::Client::new(&nabedra_monitor::config::TargetConfig {
        url: server.url(),
        database: Some(DATABASE.into()),
        token: PLANTED.into(),
        ca_file: None,
    })
    .unwrap();
    let root = Temp::new();
    let mut queue = open(root.path(), DISK);
    queue.enqueue(batch_in(spec(TABLE), &["before"])).unwrap();
    queue.flush(&mut client).unwrap();
    // The table is gone under the write, and is still gone after it was prepared again.
    server.lock().insert_refusals.extend(
        std::iter::repeat_with(|| (404, "not_found", "table not found".to_owned())).take(2),
    );
    let skip = server.requests();
    queue.enqueue(batch_in(spec(TABLE), &["x", "y"])).unwrap();
    let error = queue.flush_step(&mut client).unwrap_err();
    assert!(
        error
            .downcast_ref::<nabedra_monitor::sink::SchemaRace>()
            .is_some(),
        "not a schema race that keeps the rows: {error}"
    );
    assert_eq!(counters(queue.stats()), (1, 0, 2), "{error}");
    let errors = settle(&mut queue, &mut client);
    assert_eq!(errors, 0, "the third attempt must go through");
    assert_eq!(counters(queue.stats()), (3, 0, 0));
    assert_eq!(stored_keys(&server, TABLE), ["before", "x", "y"]);
    assert_no_duplicates(&server, "404 twice");
    let state = server.lock();
    let writes: Vec<_> = state.requests[skip..]
        .iter()
        .filter(|request| request.operation == "table.insert_many")
        .collect();
    assert_eq!(
        writes.iter().map(|w| w.status).collect::<Vec<_>>(),
        [404, 404, 200]
    );
    let ids: BTreeSet<_> = writes.iter().map(|w| request_id(&w.body)).collect();
    assert_eq!(ids.len(), 3, "a refused request id was reused");
    drop(state);
    assert_secret_absent(root.path(), PLANTED, &[], &[&error.to_string()]);
}

#[test]
fn a_target_changed_by_a_reload_during_a_hung_write_takes_effect_when_it_ends() {
    let (old, new) = (Server::start(), Server::start());
    let config = daemon_config(&old, "retarget");
    let root = Temp::new();
    prefill(
        &root,
        vec![
            batch_in(spec(TABLE), &["first"]),
            batch_in(spec(TABLE), &["second"]),
            batch_in(spec(TABLE), &["third"]),
        ],
    );
    let (arrived, release) = old.stall_next_write();
    let mut daemon = start_daemon(&root, &config);
    arrived
        .recv_timeout(Duration::from_secs(20))
        .expect("the write never reached the old target");

    let moved = daemon_config(&new, "retarget");
    fs::write(
        root.path().join("config.json"),
        serde_json::to_vec(&moved).unwrap(),
    )
    .unwrap();
    assert_eq!(unsafe { libc::kill(daemon.0.id() as i32, libc::SIGHUP) }, 0);
    // The reload is adopted at once, but the write in flight goes on to the old target.
    wait_for("status never showed the new target", || {
        (read_status(&root)?["target"] == new.url().as_str()).then_some(())
    });
    assert_eq!(old.count("table.insert_many"), 1);
    assert_eq!(
        new.requests(),
        0,
        "the new target was used before the write ended"
    );

    release.send(()).unwrap();
    wait_for("the rest was never delivered to the new target", || {
        (new.lock().by_name_opt(TABLE)?.rows.len() == 2).then_some(())
    });
    wait_for("status never settled", || {
        let state = read_status(&root)?;
        (state["rows_sent"] == 3 && state["buffered_rows"] == 0).then_some(())
    });
    assert!(terminate(&mut daemon).success());
    // The batch in flight was settled where it was sent; the others went to the new target.
    assert_eq!(stored_keys(&old, TABLE), ["first"]);
    assert_eq!(stored_keys(&new, TABLE), ["second", "third"]);
    assert_eq!(
        old.count("table.insert_many"),
        1,
        "the old target was written again"
    );
    assert_no_duplicates(&old, "old target");
    assert_no_duplicates(&new, "new target");
    let state = read_status(&root).unwrap();
    assert_eq!(state["rows_dropped"], 0, "{state}");
    assert_eq!(state["target"], new.url().as_str(), "{state}");
}
