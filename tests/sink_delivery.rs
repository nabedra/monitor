use nabedra_monitor::{
    config::{Config, TargetConfig},
    model,
    sink::{Batch, Client, Sink},
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap},
    fs,
    io::{BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::{Arc, Mutex, mpsc},
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};
use uuid::Uuid;

const DISK: u64 = 64 * 1024 * 1024;
const SHARD: &str = "mon_cpu_20261203";

#[test]
fn a_killed_sender_replays_a_committed_batch() {
    const CHILD_ROOT: &str = "MONITOR_TEST_CHILD_ROOT";
    const CHILD_URL: &str = "MONITOR_TEST_CHILD_URL";
    if let Some(root) = std::env::var_os(CHILD_ROOT) {
        let root = PathBuf::from(root);
        let mut queue = Sink::open(&root, DISK).unwrap();
        queue.enqueue(batch(&["survives"])).unwrap();
        let mut client = client(std::env::var(CHILD_URL).unwrap());
        assert!(queue.flush_step(&mut client).is_err());
        fs::write(root.join("reply_lost"), []).unwrap();
        loop {
            thread::park();
        }
    }

    let server = Server::start();
    server.state.lock().unwrap().fault = Some(Fault::Disconnect);
    let root = Temp::new();
    let mut child = SenderProcess(
        Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "a_killed_sender_replays_a_committed_batch"])
            .env(CHILD_ROOT, root.path())
            .env(CHILD_URL, format!("http://{}", server.address))
            .stdout(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let deadline = Instant::now() + Duration::from_secs(5);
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

    let mut resumed = Sink::open(root.path(), DISK).unwrap();
    assert_eq!(resumed.stats().buffered_rows, 1);
    resumed.flush(&mut server.client()).unwrap();
    assert_eq!(resumed.stats().rows_sent, 1);
    let state = server.state.lock().unwrap();
    assert_eq!(state.writes.len(), 2);
    assert_eq!(state.writes[0], state.writes[1]);
    assert_eq!(state.by_name(SHARD).rows.len(), 1);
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

fn daemon_config(server: &Server, host: &str) -> Value {
    json!({
        "target": {"url":format!("http://{}", server.address), "database":"monitor-test", "token":"fixture"},
        "preset":"minimal", "host":host, "cloud_labels":false,
        "tables":{"retention":"0"},
        "collectors":{"cpu":false,"memory":false,"pressure":false,"system":false,"fs":false}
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
        .env("NABEDRA_MONITOR_ROOT", root.path());
    command
}

fn start_daemon(root: &Temp, config: &Value) -> SenderProcess {
    SenderProcess(
        monitor_command(root, config)
            .arg("run")
            .stdout(Stdio::null())
            .spawn()
            .unwrap(),
    )
}

fn stop_daemon(process: &mut SenderProcess) -> std::process::ExitStatus {
    assert_eq!(
        unsafe { libc::kill(process.0.id() as i32, libc::SIGTERM) },
        0
    );
    wait_for("the daemon did not stop", || process.0.try_wait().unwrap())
}

fn wait_for<T>(failure: &str, mut observe: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + Duration::from_secs(8);
    loop {
        if let Some(value) = observe() {
            return value;
        }
        assert!(Instant::now() < deadline, "{failure}");
        thread::sleep(Duration::from_millis(10));
    }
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
        server.state.lock().unwrap().fault = Some(fault);
        let root = Temp::new();
        let mut client = server.client();
        {
            let mut queue = Sink::open(root.path(), DISK).unwrap();
            queue.enqueue(batch(&["one", "two"])).unwrap();
            assert!(queue.flush_step(&mut client).is_err());
            assert_eq!(queue.stats().buffered_rows, 2);
            assert_eq!(queue.stats().rows_sent, 0);
            assert_eq!(queue.stats().rows_dropped, 0);
        }

        let mut resumed = Sink::open(root.path(), DISK).unwrap();
        assert!(resumed.flush_step(&mut server.client()).unwrap());
        assert_eq!(resumed.stats().buffered_rows, 0);
        drop(resumed);
        let final_queue = Sink::open(root.path(), DISK).unwrap();
        assert_eq!(final_queue.stats().rows_sent, 2);
        assert_eq!(final_queue.stats().rows_dropped, 0);
        let state = server.state.lock().unwrap();
        assert_eq!(state.writes.len(), 2);
        assert_eq!(state.writes[0], state.writes[1]);
        assert_eq!(state.by_name(SHARD).rows.len(), 2);
        assert_eq!(state.by_name("mon_tables").rows.len(), 1);
    }
}

#[test]
fn a_recovered_terminal_rejection_releases_the_next_batch() {
    let server = Server::start();
    server.state.lock().unwrap().fault = Some(Fault::ValidationDisconnect);
    let root = Temp::new();
    {
        let mut queue = Sink::open(root.path(), DISK).unwrap();
        queue.enqueue(batch(&["invalid"])).unwrap();
        queue.enqueue(batch(&["independent"])).unwrap();
        assert!(queue.flush_step(&mut server.client()).is_err());
        assert_eq!(queue.stats().buffered_rows, 2);
        assert_eq!(queue.stats().rows_dropped, 0);
    }
    let mut resumed = Sink::open(root.path(), DISK).unwrap();
    let mut client = server.client();
    let error = resumed.flush_step(&mut client).unwrap_err();
    assert!(error.to_string().contains("validation_error, not_applied"));
    assert_eq!(resumed.stats().rows_dropped, 1);
    assert!(resumed.flush_step(&mut client).unwrap());
    assert_eq!(resumed.stats().rows_sent, 1);
    assert_eq!(resumed.stats().buffered_rows, 0);
    let state = server.state.lock().unwrap();
    assert_eq!(state.writes.len(), 3);
    assert_eq!(state.writes[0], state.writes[1]);
    assert_eq!(
        state.by_name(SHARD).rows.keys().collect::<Vec<_>>(),
        ["independent"]
    );
}

#[test]
fn a_definitive_request_limit_splits_in_place_and_replays_its_unconfirmed_chunk() {
    let server = Server::start();
    {
        let mut state = server.state.lock().unwrap();
        state.row_limit = Some(2);
        state.fault = Some(Fault::Disconnect);
    }
    let root = Temp::new();
    let mut client = server.client();
    let budget = {
        let mut queue = Sink::open(root.path(), DISK).unwrap();
        queue
            .enqueue(batch(&["a", "b", "c", "oversize", "e", "f"]))
            .unwrap();
        queue.enqueue(batch(&["independent"])).unwrap();
        let budget = queue.stats().buffered_bytes;
        queue.set_max_disk(budget).unwrap();
        assert!(queue.flush_step(&mut client).unwrap());
        assert!(queue.flush_step(&mut client).unwrap());
        assert!(queue.flush_step(&mut client).is_err());
        assert_eq!(queue.stats().buffered_rows, 7);
        assert_eq!(queue.stats().buffered_bytes, budget);
        assert_eq!(queue.stats().rows_dropped, 0);
        budget
    };
    let mut resumed = Sink::open(root.path(), budget).unwrap();
    for _ in 0..8 {
        match resumed.flush_step(&mut client) {
            Ok(true) => (),
            Ok(false) => break,
            Err(error) => assert!(error.to_string().contains("limit_exceeded, not_applied")),
        }
    }
    assert_eq!(resumed.stats().buffered_rows, 0);
    assert_eq!(resumed.stats().buffered_bytes, 0);
    assert_eq!(resumed.stats().rows_dropped, 1);
    assert_eq!(resumed.stats().rows_sent, 6);
    let state = server.state.lock().unwrap();
    assert_eq!(state.writes[2], state.writes[3]);
    assert_eq!(
        state.by_name(SHARD).rows.keys().collect::<Vec<_>>(),
        ["a", "b", "c", "e", "f", "independent"]
    );
}

#[test]
fn a_retired_bound_shard_releases_the_next_batch_without_recreating_old_data() {
    let server = Server::start();
    server.state.lock().unwrap().row_limit = Some(2);
    let root = Temp::new();
    let mut client = server.client();
    let mut queue = Sink::open(root.path(), DISK).unwrap();
    queue
        .enqueue(batch(&[
            "old_a", "old_b", "old_c", "old_d", "old_e", "old_f",
        ]))
        .unwrap();
    assert!(queue.flush_step(&mut client).unwrap());
    assert!(queue.flush_step(&mut client).unwrap());
    assert!(queue.flush_step(&mut client).unwrap());
    assert_eq!(queue.stats().rows_sent, 2);
    server.state.lock().unwrap().fault = Some(Fault::StaleMissing);
    assert!(queue.flush_step(&mut client).is_err());
    assert_eq!(queue.stats().buffered_rows, 4);
    assert_eq!(queue.stats().rows_dropped, 0);

    server.state.lock().unwrap().fault = Some(Fault::Disconnect);
    assert!(queue.flush_step(&mut client).is_err());
    drop(queue);
    let janitor_dir = Temp::new();
    let mut janitor = Sink::open(janitor_dir.path(), DISK).unwrap();
    janitor.retain(&mut client, "mon_", 21).unwrap();
    server.state.lock().unwrap().receipts.clear();
    assert!(
        client
            .tables("mon_")
            .unwrap()
            .as_array()
            .unwrap()
            .is_empty()
    );

    let mut resumed = Sink::open(root.path(), DISK).unwrap();
    let mut fresh = batch(&["fresh"]);
    fresh.shard = "mon_cpu_20261204".into();
    fresh.start_ms = 20;
    fresh.end_ms = 30;
    resumed.enqueue(fresh).unwrap();
    let error = resumed.flush_step(&mut client).unwrap_err();
    assert!(error.to_string().contains("removed shard"));
    assert_eq!(resumed.stats().rows_dropped, 4);
    assert!(resumed.flush_step(&mut client).unwrap());
    assert_eq!(resumed.stats().rows_sent, 3);
    assert_eq!(resumed.stats().buffered_rows, 0);
    let state = server.state.lock().unwrap();
    assert_eq!(state.writes.len(), 7);
    assert_eq!(state.writes[3], state.writes[4]);
    assert_eq!(state.writes[4], state.writes[5]);
    assert!(!state.names.contains_key(SHARD));
    assert!(state.by_name("mon_cpu_20261204").rows.contains_key("fresh"));
}

#[test]
fn changing_from_iso_week_to_month_keeps_both_windows_writable() {
    let server = Server::start();
    let root = Temp::new();
    let mut queue = Sink::open(root.path(), DISK).unwrap();
    let mut client = server.client();
    let timestamp = chrono::DateTime::parse_from_rfc3339("2026-01-01T12:00:00Z")
        .unwrap()
        .timestamp_millis();
    for (mode, key) in [
        ("week", "weekly"),
        ("month", "monthly"),
        ("week", "weekly_again"),
    ] {
        let mut raw = daemon_config(&server, "fixture");
        raw["collectors"]["cpu"] = json!({});
        raw["tables"]["shard"] = json!(mode);
        let config: Config = serde_json::from_value(raw).unwrap();
        let settings = config.settings(root.path()).unwrap();
        let plans = model::build(&settings, &BTreeMap::new()).unwrap();
        let window = plans[0]
            .window(settings.raw.tables.shard, timestamp)
            .unwrap();
        let mut data = batch(&[key]);
        data.logical = plans[0].logical.clone();
        data.shard = window.name;
        data.start_ms = window.start_ms;
        data.end_ms = window.end_ms;
        queue.enqueue(data).unwrap();
        queue.flush(&mut client).unwrap();
    }
    let tables = client.tables("mon_").unwrap();
    let tables = tables.as_array().unwrap();
    assert_eq!(tables.len(), 2);
    let state = server.state.lock().unwrap();
    for (name, keys, start, end) in [
        (
            "mon_host_w202601",
            vec!["weekly", "weekly_again"],
            "2025-12-29",
            "2026-01-05",
        ),
        (
            "mon_host_m202601",
            vec!["monthly"],
            "2026-01-01",
            "2026-02-01",
        ),
    ] {
        let registered = tables.iter().find(|table| table["name"] == name).unwrap();
        assert_eq!(registered["logical_table"], "mon_host");
        for (field, date) in [("start_ts", start), ("end_ts", end)] {
            let bound = chrono::DateTime::parse_from_rfc3339(&format!("{date}T00:00:00Z"))
                .unwrap()
                .timestamp_millis();
            assert_eq!(registered[field], bound);
        }
        assert_eq!(state.by_name(name).rows.keys().collect::<Vec<_>>(), keys);
    }
    assert_eq!(queue.stats().rows_sent, 3);
}

#[test]
fn a_daemon_exits_on_an_index_write_failure_and_recovers_the_acknowledged_batch() {
    let server = Server::start();
    let root = Temp::new();
    let mut queue = Sink::open(root.path(), DISK).unwrap();
    queue.enqueue(batch(&["committed"])).unwrap();
    drop(queue);
    let (arrived, release) = server.stall_next_write();
    let config = daemon_config(&server, "fixture");
    let mut daemon = start_daemon(&root, &config);
    arrived.recv_timeout(Duration::from_secs(8)).unwrap();
    let blocked = root.path().join("spool/index.tmp");
    fs::create_dir(&blocked).unwrap();
    release.send(()).unwrap();
    let status = wait_for("daemon did not exit after the sink failed", || {
        daemon.0.try_wait().unwrap()
    });
    assert!(!status.success());
    fs::remove_dir(&blocked).unwrap();

    let mut restarted = start_daemon(&root, &config);
    wait_for("the restarted daemon did not confirm the batch", || {
        let status: Value =
            serde_json::from_slice(&fs::read(root.path().join("state.json")).ok()?).ok()?;
        (status["rows_sent"] == 1 && status["buffered_rows"] == 0).then_some(())
    });
    assert!(stop_daemon(&mut restarted).success());
    let queue = Sink::open(root.path(), DISK).unwrap();
    assert_eq!(queue.stats().rows_sent, 1);
    assert_eq!(queue.stats().rows_dropped, 0);
    let state = server.state.lock().unwrap();
    assert_eq!(state.writes.len(), 2);
    assert_eq!(state.writes[0], state.writes[1]);
    assert_eq!(state.by_name(SHARD).rows.len(), 1);
}

#[test]
fn a_manual_sample_cannot_send_another_targets_backlog() {
    let source = Server::start();
    let destination = Server::start();
    source.state.lock().unwrap().fault = Some(Fault::Disconnect);
    let root = Temp::new();
    let send_sample = |server: &Server, host| {
        let mut config = daemon_config(server, host);
        config["collectors"]["agent"] = json!({});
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
    assert_eq!(destination.state.lock().unwrap().writes.len(), 1);
    let result = send_sample(&source, "source");
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let source = source.state.lock().unwrap();
    assert_eq!(source.writes.len(), 3);
    assert_eq!(source.writes[0], source.writes[1]);
    assert_ne!(source.writes[1], source.writes[2]);
}

#[test]
fn repeated_aggregate_flushes_bound_waiting_batches_and_count_overflow() {
    let server = Server::start();
    let root = Temp::new();
    for pid in 1..=128 {
        let process = root.path().join(format!("proc/{pid}"));
        fs::create_dir_all(&process).unwrap();
        fs::write(
            process.join("stat"),
            format!("{pid} (worker) S 1 1 1 0 0 0 0 0 0 0 10 0 0 0 20 0 2 0 1000 999 {pid}\n"),
        )
        .unwrap();
        fs::write(
            process.join("cmdline"),
            "worker ".to_owned() + &"x".repeat(4_080),
        )
        .unwrap();
    }
    let mut config = daemon_config(&server, "fixture");
    config["interval"] = json!("1s");
    config["flush"] = json!("1s");
    config["labels"] = Value::Object(
        (0..15)
            .map(|index| (format!("label{index}"), json!("x".repeat(1_024))))
            .collect(),
    );
    config["collectors"]["process"] = json!({
        "top":128,"match":"worker","fields":["cmd","rss_b"],"aggregate":{"stats":["avg"]}
    });
    let (arrived, release) = server.stall_next_write();
    let mut daemon = start_daemon(&root, &config);
    arrived.recv_timeout(Duration::from_secs(8)).unwrap();
    // The ~2.5 MiB rollup produces multiple messages each second. Hold the
    // first reply until multiple flushes have hit the full eight-slot channel.
    thread::sleep(Duration::from_secs(7));
    release.send(()).unwrap();
    assert!(stop_daemon(&mut daemon).success());

    let status: Value =
        serde_json::from_slice(&fs::read(root.path().join("state.json")).unwrap()).unwrap();
    assert!(status["rows_dropped"].as_u64().unwrap() > 0);
    assert_eq!(status["buffered_rows"], 0);
    let state = server.state.lock().unwrap();
    assert!(
        state.writes.len() > 8,
        "the stalled writer never filled its channel"
    );
    let mut sent = 0;
    for body in &state.writes {
        let envelope: Value = serde_json::from_slice(body).unwrap();
        let rows = &envelope["payload"]["rows"];
        assert!(serde_json::to_vec(rows).unwrap().len() <= 2 * 1024 * 1024);
        sent += rows.as_array().unwrap().len();
    }
    assert_eq!(status["rows_sent"], sent);
}

#[test]
fn a_duplicate_without_a_receipt_requires_every_row_and_value() {
    let server = Server::start();
    let root = Temp::new();
    let mut client = server.client();
    let mut queue = Sink::open(root.path(), DISK).unwrap();
    for (keys, mismatch, sent, dropped) in [
        (["same_1", "same_2"], None, 2, 0),
        (["missing_1", "missing_2"], Some(false), 3, 2),
        (["changed_1", "changed_2"], Some(true), 4, 4),
    ] {
        queue.enqueue(batch(&keys)).unwrap();
        server.state.lock().unwrap().fault = Some(Fault::Disconnect);
        assert!(queue.flush_step(&mut client).is_err());
        {
            let mut state = server.state.lock().unwrap();
            state.receipts.clear();
            let table = state.by_name_mut(SHARD);
            match mismatch {
                None => (),
                Some(false) => {
                    table.rows.remove(keys[1]);
                }
                Some(true) => {
                    table.rows.get_mut(keys[1]).unwrap()["count"] = json!(9);
                }
            }
        }
        if mismatch.is_none() {
            assert!(queue.flush_step(&mut client).unwrap());
        } else {
            let mut independent = batch(&[keys[0]]);
            independent.logical.push_str("_independent");
            independent.shard.push_str("_independent");
            queue.enqueue(independent).unwrap();
            let before = queue.stats().rows_sent;
            assert!(queue.flush_step(&mut client).is_err());
            assert_eq!(queue.stats().rows_sent, before);
            assert_eq!(queue.stats().buffered_rows, 1);
            assert!(queue.flush_step(&mut client).unwrap());
        }
        assert_eq!(queue.stats().rows_sent, sent);
        assert_eq!(queue.stats().rows_dropped, dropped);
    }
}

#[test]
fn a_destination_change_rebinds_the_waiting_rows_to_the_new_table_generation() {
    let source = Server::start();
    let destination = Server::start();
    source.state.lock().unwrap().fault = Some(Fault::Disconnect);
    let root = Temp::new();
    let mut queue = Sink::open(root.path(), DISK).unwrap();
    queue.enqueue(batch(&["sample"])).unwrap();
    assert!(queue.flush_step(&mut source.client()).is_err());
    assert!(queue.flush_step(&mut destination.client()).unwrap());
    let source = source.state.lock().unwrap();
    let destination = destination.state.lock().unwrap();
    let row = &source.by_name(SHARD).rows["sample"];
    assert_eq!(row, &destination.by_name(SHARD).rows["sample"]);
    assert_ne!(source.writes[0], destination.writes[0]);
    assert_eq!(queue.stats().rows_sent, 1);
}

#[test]
fn queue_budget_evicts_oldest_and_keeps_counters_through_restart() {
    let server = Server::start();
    let root = Temp::new();
    {
        let mut queue = Sink::open(root.path(), DISK).unwrap();
        assert!(Sink::open(root.path(), DISK).is_err());
        queue.enqueue(batch(&["old"])).unwrap();
        let charge = queue.stats().buffered_bytes;
        queue.set_max_disk(charge + 10).unwrap();
        queue.enqueue(batch(&["new"])).unwrap();
        assert_eq!(queue.stats().buffered_rows, 1);
        assert_eq!(queue.stats().rows_dropped, 1);
        assert!(queue.stats().buffered_bytes <= charge + 10);
    }
    let mut queue = Sink::open(root.path(), DISK).unwrap();
    queue.flush(&mut server.client()).unwrap();
    assert_eq!(queue.stats().rows_dropped, 1);
    assert_eq!(queue.stats().rows_sent, 1);
    let state = server.state.lock().unwrap();
    assert!(state.by_name(SHARD).rows.contains_key("new"));
    assert!(!state.by_name(SHARD).rows.contains_key("old"));
}

#[test]
fn keeps_schema_variants_and_retires_only_the_registered_generation() {
    let server = Server::start();
    let root = Temp::new();
    let mut queue = Sink::open(root.path(), DISK).unwrap();
    queue.enqueue(batch(&["base"])).unwrap();
    let mut variant = batch(&["alternate"]);
    variant.schema.insert("label".into(), "utf8".into());
    variant.rows[0].insert("label".into(), json!("updated"));
    queue.enqueue(variant).unwrap();
    let mut client = server.client();
    queue.flush(&mut client).unwrap();
    assert_eq!(client.tables("mon_").unwrap().as_array().unwrap().len(), 2);
    let replacement = {
        let mut state = server.state.lock().unwrap();
        let alternate = state
            .names
            .keys()
            .find(|name| name.starts_with(&format!("{SHARD}_")))
            .expect("schema-qualified variant");
        assert_eq!(alternate.len(), SHARD.len() + 7);
        assert_eq!(
            state.by_name(alternate).rows["alternate"]["label"],
            "updated"
        );
        let old = state.names.remove(SHARD).unwrap();
        let mut table = state.tables.remove(&old).unwrap();
        let replacement = Uuid::new_v4().to_string();
        table.descriptor["id"] = json!(replacement);
        state.names.insert(SHARD.to_owned(), replacement.clone());
        state.tables.insert(replacement.clone(), table);
        replacement
    };
    queue.retain(&mut client, "mon_", 20).unwrap();
    assert_eq!(
        server
            .state
            .lock()
            .unwrap()
            .by_name("mon_tables")
            .rows
            .len(),
        2
    );
    queue.retain(&mut client, "mon_", 21).unwrap();
    queue.retain(&mut client, "mon_", 21).unwrap();
    let state = server.state.lock().unwrap();
    assert_eq!(state.names[SHARD], replacement);
    assert_eq!(state.names.len(), 2);
    assert!(state.by_name("mon_tables").rows.is_empty());
}

#[test]
fn splits_at_public_row_and_byte_limits_and_probes_write_permission() {
    let server = Server::start();
    let root = Temp::new();
    let mut queue = Sink::open(root.path(), DISK).unwrap();
    let keys: Vec<_> = (0..10_001).map(|key| format!("n{key}")).collect();
    let keys: Vec<_> = keys.iter().map(String::as_str).collect();
    queue.enqueue(batch(&keys)).unwrap();
    let mut large = batch(&["wide_1", "wide_2"]);
    large.shard.push_str("_large");
    large.schema.insert("message".to_owned(), "utf8".to_owned());
    for row in &mut large.rows {
        row.insert("message".to_owned(), json!("x".repeat(4 * 1024 * 1024)));
    }
    queue.enqueue(large).unwrap();
    let mut client = server.client();
    assert_eq!(client.probe_write().unwrap()["can_create_tables"], true);
    queue.flush(&mut client).unwrap();
    assert_eq!(queue.stats().rows_sent, 10_003);
    let state = server.state.lock().unwrap();
    assert_eq!(state.writes.len(), 4);
    let sizes: Vec<_> = state
        .writes
        .iter()
        .map(|bytes| {
            assert!(bytes.len() <= 8 * 1024 * 1024);
            serde_json::from_slice::<Value>(bytes).unwrap()["payload"]["rows"]
                .as_array()
                .unwrap()
                .len()
        })
        .collect();
    assert_eq!(sizes, [10_000, 1, 1, 1]);
    assert!(
        !state
            .names
            .keys()
            .any(|name| name.starts_with("_nabedra_monitor_probe_"))
    );
}

fn batch(keys: &[&str]) -> Batch {
    Batch {
        logical: "mon_cpu".to_owned(),
        shard: SHARD.to_owned(),
        start_ms: 10,
        end_ms: 20,
        schema: [("id", "utf8"), ("count", "int64")]
            .into_iter()
            .map(|(key, ty)| (key.to_owned(), ty.to_owned()))
            .collect(),
        rows: keys
            .iter()
            .map(|key| {
                serde_json::from_value(json!({"id": key, "count": -9223372036854775808_i64}))
                    .unwrap()
            })
            .collect(),
        registry: "mon_tables".to_owned(),
    }
}

struct Temp(PathBuf);

impl Temp {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("nabedra-monitor-test-{}", Uuid::new_v4()));
        fs::create_dir(&path).unwrap();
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

#[derive(Clone, Copy)]
enum Fault {
    Disconnect,
    Unknown,
    Partial,
    WrongIdentity,
    ValidationDisconnect,
    StaleMissing,
}

#[derive(Default)]
struct State {
    names: BTreeMap<String, String>,
    tables: HashMap<String, Table>,
    writes: Vec<Vec<u8>>,
    receipts: HashMap<String, (Vec<u8>, usize)>,
    invalid: HashMap<String, Vec<u8>>,
    row_limit: Option<usize>,
    fault: Option<Fault>,
    stall: Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>,
}

struct Table {
    descriptor: Value,
    rows: BTreeMap<String, Value>,
}

impl State {
    fn by_name(&self, name: &str) -> &Table {
        &self.tables[&self.names[name]]
    }

    fn by_name_mut(&mut self, name: &str) -> &mut Table {
        self.tables.get_mut(&self.names[name]).unwrap()
    }
}

struct Server {
    address: SocketAddr,
    state: Arc<Mutex<State>>,
    thread: Option<JoinHandle<()>>,
}

impl Server {
    fn start() -> Self {
        let server = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = server.local_addr().unwrap();
        let state = Arc::new(Mutex::new(State::default()));
        let shared = Arc::clone(&state);
        let thread = thread::spawn(move || {
            for connection in server.incoming() {
                let mut connection = connection.unwrap();
                if !respond(&mut connection, &shared) {
                    break;
                }
            }
        });
        Self {
            address,
            state,
            thread: Some(thread),
        }
    }

    fn client(&self) -> Client {
        client(format!("http://{}", self.address))
    }

    fn stall_next_write(&self) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
        let (entered, arrived) = mpsc::channel();
        let (release, stalled) = mpsc::channel();
        self.state.lock().unwrap().stall = Some((entered, stalled));
        (arrived, release)
    }
}

fn client(url: String) -> Client {
    Client::new(&TargetConfig {
        url,
        database: Some("monitor-test".into()),
        token: "fixture".into(),
        ca_file: None,
    })
    .unwrap()
}

impl Drop for Server {
    fn drop(&mut self) {
        if let Ok(mut stop) = TcpStream::connect_timeout(&self.address, Duration::from_secs(2)) {
            let _ = stop.write_all(b"STOP\r\n");
        }
        if let Some(thread) = self.thread.take() {
            thread.join().unwrap();
        }
    }
}

fn respond(connection: &mut TcpStream, shared: &Mutex<State>) -> bool {
    connection
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut request = BufReader::new(&mut *connection);
    let mut line = String::new();
    if request.read_line(&mut line).unwrap() == 0 {
        return true;
    }
    let route = line.trim_end().to_owned();
    if route == "STOP" {
        return false;
    }
    let mut headers = BTreeMap::new();
    loop {
        line.clear();
        request.read_line(&mut line).unwrap();
        if line == "\r\n" {
            break;
        }
        let (key, value) = line.trim_end().split_once(':').unwrap();
        headers.insert(key.to_ascii_lowercase(), value.trim().to_owned());
    }
    if route == "GET /health/ready HTTP/1.1" {
        reply(connection, 200, json!({"version":"0.4.0"}));
        return true;
    }
    assert_eq!(route, "POST /v1/operations HTTP/1.1");
    assert_eq!(headers["authorization"], "Bearer fixture");
    assert_eq!(headers["x-nabedra-database"], "monitor-test");
    assert_eq!(headers["content-type"], "application/json");
    let mut bytes = vec![0; headers["content-length"].parse().unwrap()];
    request.read_exact(&mut bytes).unwrap();
    let envelope: Value = serde_json::from_slice(&bytes).unwrap();
    let id = envelope["request_id"].as_str().unwrap();
    assert!(Uuid::parse_str(id).is_ok());
    let (response, stall) = {
        let mut state = shared.lock().unwrap();
        let response = execute(&mut state, id, &envelope, bytes);
        let stall = if envelope["operation"] == "table.insert_many" {
            state.stall.take()
        } else {
            None
        };
        (response, stall)
    };
    if let Some((entered, release)) = stall {
        let _ = entered.send(());
        let _ = release.recv_timeout(Duration::from_secs(25));
    }
    if let Some((status, body)) = response {
        reply(connection, status, body);
    }
    true
}

fn reply(connection: &mut TcpStream, status: u16, body: Value) {
    let body = serde_json::to_vec(&body).unwrap();
    write!(connection, "HTTP/1.1 {status} Fixture\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len()).unwrap();
    connection.write_all(&body).unwrap();
    connection.flush().unwrap();
}

fn execute(state: &mut State, id: &str, envelope: &Value, bytes: Vec<u8>) -> Option<(u16, Value)> {
    let payload = &envelope["payload"];
    let name = payload["name"].as_str().unwrap_or_default();
    let table_id = payload["table_id"].as_str().unwrap_or_default();
    let success = |data| Some((200, json!({"request_id": id, "data": data})));
    let rejected = |status, code, message| {
        Some((
            status,
            json!({
                "request_id":id, "error":{"code":code,"message":message,"outcome":"not_applied"},
            }),
        ))
    };
    let missing = || rejected(404, "not_found", "table not found");
    let duplicate = || rejected(409, "conflict", "primary key already exists");
    match envelope["operation"].as_str().unwrap() {
        "table.describe" => state
            .names
            .get(name)
            .map_or_else(missing, |id| success(state.tables[id].descriptor.clone())),
        "table.create" => {
            if state.names.contains_key(name) {
                return rejected(409, "conflict", "table already exists");
            }
            let table_id = Uuid::new_v4().to_string();
            let mut descriptor = payload.clone();
            descriptor["id"] = json!(table_id);
            state.names.insert(name.to_owned(), table_id.clone());
            state.tables.insert(
                table_id,
                Table {
                    descriptor: descriptor.clone(),
                    rows: BTreeMap::new(),
                },
            );
            success(descriptor)
        }
        "table.get" => {
            let Some(table) = state.tables.get(table_id) else {
                return missing();
            };
            success(
                table
                    .rows
                    .get(payload["key"].as_str().unwrap())
                    .cloned()
                    .unwrap_or(Value::Null),
            )
        }
        "table.insert" => {
            let Some(table) = state.tables.get_mut(table_id) else {
                return missing();
            };
            let row = &payload["row"];
            let key = row["id"].as_str().unwrap();
            if table.rows.contains_key(key) {
                return duplicate();
            }
            table.rows.insert(key.to_owned(), row.clone());
            success(Value::Null)
        }
        "table.insert_many" => {
            state.writes.push(bytes.clone());
            if matches!(state.fault, Some(Fault::StaleMissing)) {
                state.fault = None;
                return missing();
            }
            if let Some(receipt) = state.invalid.get(id) {
                assert_eq!(&bytes, receipt);
                return rejected(400, "validation_error", "invalid row");
            }
            if matches!(state.fault, Some(Fault::ValidationDisconnect)) {
                state.fault = None;
                state.invalid.insert(id.to_owned(), bytes);
                return None;
            }
            if let Some((receipt, count)) = state.receipts.get(id) {
                assert_eq!(
                    &bytes, receipt,
                    "same request identity must carry exact bytes"
                );
                return success(json!(count.to_string()));
            }
            let Some(table) = state.tables.get_mut(table_id) else {
                return missing();
            };
            let rows = payload["rows"].as_array().unwrap();
            if state.row_limit.is_some_and(|limit| {
                rows.len() > limit || rows.iter().any(|row| row["id"] == "oversize")
            }) {
                return rejected(413, "limit_exceeded", "request memory limit exceeded");
            }
            for row in rows {
                if table.rows.contains_key(row["id"].as_str().unwrap()) {
                    return duplicate();
                }
            }
            for row in rows {
                table
                    .rows
                    .insert(row["id"].as_str().unwrap().to_owned(), row.clone());
            }
            state.receipts.insert(id.to_owned(), (bytes, rows.len()));
            match state.fault.take() {
                None => success(json!(rows.len())),
                Some(Fault::Disconnect) => None,
                Some(Fault::Unknown) => Some((
                    503,
                    json!({
                        "request_id": id,
                        "error": {"code":"outcome_unknown","message":"unknown","outcome":"unknown"},
                    }),
                )),
                Some(Fault::Partial) => success(json!(rows.len() - 1)),
                Some(Fault::WrongIdentity) => Some((
                    200,
                    json!({
                        "request_id": Uuid::new_v4(), "data": rows.len(),
                    }),
                )),
                Some(Fault::ValidationDisconnect) => unreachable!(),
                Some(Fault::StaleMissing) => unreachable!(),
            }
        }
        "table.drop" => {
            let Some(table) = state.tables.remove(table_id) else {
                return missing();
            };
            state
                .names
                .remove(table.descriptor["name"].as_str().unwrap());
            success(Value::Null)
        }
        "table.delete" => {
            let Some(table) = state.tables.get_mut(table_id) else {
                return missing();
            };
            success(json!(
                table
                    .rows
                    .remove(payload["key"].as_str().unwrap())
                    .is_some()
            ))
        }
        "table.list_page" => success(json!({"entries": [], "next": null})),
        "query.collect" => {
            let Some(table) = state.tables.get(table_id) else {
                return missing();
            };
            let filter = &payload["query"]["filter"];
            let limit = payload["query"]["limit"].as_u64().unwrap() as usize;
            let rows: Vec<_> = match filter["op"].as_str() {
                None => table.rows.values().take(limit).cloned().collect(),
                Some("lt") => table
                    .rows
                    .values()
                    .filter(|row| row["end_ts"].as_i64() < filter["value"].as_i64())
                    .take(limit)
                    .cloned()
                    .collect(),
                Some("or") => filter["args"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter_map(|arg| table.rows.get(arg["value"].as_str().unwrap()))
                    .take(limit)
                    .cloned()
                    .collect(),
                _ => panic!("unexpected filter"),
            };
            success(json!(rows))
        }
        operation => panic!("unexpected operation {operation}"),
    }
}
