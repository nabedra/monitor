//! A metric the monitor cannot read is left out of the row, not written as zero; a host
//! row survives `per_core`; `fs` sizes come from under `NABEDRA_MONITOR_ROOT`.
//!
//! Library level (`collect`, `model`) against a copied procfs/sysfs fixture tree, then the
//! binary (`test`, `test --send`, `run`, `doctor`) against the same tree and the fake
//! Nabedra Database (`tests/fixtures/fake_server.rs`).

#![cfg(target_os = "linux")]

#[path = "fixtures/fake_server.rs"]
mod fake_server;

use fake_server::{DATABASE, Server};
use nabedra_monitor::collect::{Collector, fields};
use nabedra_monitor::config::{self, Settings};
use nabedra_monitor::model::{Row, Stamp};
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;
use std::ffi::CString;
use std::fs;
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::thread;
use std::time::{Duration, Instant};
use uuid::Uuid;

const PLANTED: &str = "planted-token-3b91c7d0e4";

// ---------------------------------------------------------------------------------------
// Fixture root
// ---------------------------------------------------------------------------------------

/// A temporary directory holding a copy of the procfs/sysfs fixture under `root/`, the
/// config and the state directory.
struct Env {
    dir: PathBuf,
}

impl Env {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!("monitor-missing-{}", Uuid::new_v4()));
        fs::create_dir(&dir).unwrap();
        let env = Self { dir };
        copy_tree(
            &Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/proc"),
            &env.root().join("proc"),
        );
        env.write("sys/dev/block/259:1/partition", "1\n");
        fs::create_dir(env.root().join("data set")).unwrap();
        env
    }

    fn root(&self) -> PathBuf {
        self.dir.join("root")
    }

    fn write(&self, path: &str, data: impl AsRef<[u8]>) {
        let path = self.root().join(path);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, data).unwrap();
    }

    fn remove(&self, path: &str) {
        let path = self.root().join(path);
        if path.is_dir() {
            fs::remove_dir_all(&path).unwrap();
        } else {
            fs::remove_file(&path).unwrap();
        }
    }

    fn collector(&self, name: &str, options: Value) -> Collector {
        Collector::new(name, options.as_object().unwrap(), &self.root()).unwrap()
    }

    fn config_path(&self) -> PathBuf {
        self.dir.join("config.json")
    }

    fn set_config(&self, config: &Value) {
        fs::write(self.config_path(), serde_json::to_vec(config).unwrap()).unwrap();
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_nabedra-monitor"));
        command
            .arg("--config")
            .arg(self.config_path())
            .args(args)
            .env("NABEDRA_MONITOR_STATE", self.dir.join("state"))
            .env("NABEDRA_MONITOR_ROOT", self.root())
            .env_remove("NABEDRA_TOKEN");
        command
    }

    fn run(&self, args: &[&str]) -> Output {
        let output = self.command(args).output().unwrap();
        assert_private(&output);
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
}

impl Drop for Env {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

fn copy_tree(from: &Path, to: &Path) {
    fs::create_dir_all(to).unwrap();
    for entry in fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let dest = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_tree(&entry.path(), &dest);
        } else {
            fs::copy(entry.path(), dest).unwrap();
        }
    }
}

fn assert_private(output: &Output) {
    for (name, bytes) in [("stdout", &output.stdout), ("stderr", &output.stderr)] {
        assert!(
            !String::from_utf8_lossy(bytes).contains(PLANTED),
            "the token is in {name}"
        );
    }
}

// ---------------------------------------------------------------------------------------
// Row assertions
// ---------------------------------------------------------------------------------------

/// The collector leaves the metric out. A null would also read back as empty, so the
/// collector level accepts it; a stored row must not carry one (see `absent`).
fn empty(row: &Map<String, Value>, key: &str) {
    assert!(
        row.get(key).is_none_or(Value::is_null),
        "{key} is unreadable and must be empty, got {}",
        row[key]
    );
}

fn empties(row: &Map<String, Value>, keys: &[&str]) {
    for key in keys {
        empty(row, key);
    }
}

fn number(row: &Map<String, Value>, key: &str) -> f64 {
    row.get(key)
        .and_then(Value::as_f64)
        .unwrap_or_else(|| panic!("{key} must have a number, row: {row:?}"))
}

fn metric(row: &Map<String, Value>, key: &str, expected: f64) {
    let actual = number(row, key);
    assert!(
        (actual - expected).abs() < 0.00001,
        "{key}: got {actual}, want {expected}"
    );
}

fn present(row: &Map<String, Value>, keys: &[&str]) {
    for key in keys {
        assert!(
            row.get(*key).is_some_and(|value| !value.is_null()),
            "{key} is readable and must have a value, row: {row:?}"
        );
    }
}

/// A stored row (or one printed by `test`): the key is not there at all.
fn absent(row: &Map<String, Value>, keys: &[&str]) {
    for key in keys {
        assert!(
            !row.contains_key(*key),
            "{key} must be absent from the row, not {:?}",
            row[*key]
        );
    }
}

fn no_nulls(row: &Map<String, Value>) {
    for (key, value) in row {
        assert!(!value.is_null(), "{key} is a JSON null, omit it instead");
    }
}

fn zero(row: &Map<String, Value>, key: &str) {
    let value = row
        .get(key)
        .unwrap_or_else(|| panic!("{key} is a genuine zero and must be written, row: {row:?}"));
    assert_eq!(value.as_f64(), Some(0.0), "{key}");
}

// ---------------------------------------------------------------------------------------
// Settings and the model
// ---------------------------------------------------------------------------------------

fn settings(patch: Value) -> Settings {
    let mut value = json!({
        "target": {"url": "http://127.0.0.1:9", "token": "t"},
        "preset": "minimal", "host": "missing-host", "cloud_labels": false,
        "collect": {
            "cpu": false, "memory": false, "pressure": false, "system": false, "fs": false
        }
    });
    let object = value.as_object_mut().unwrap();
    for (key, update) in patch.as_object().unwrap() {
        if key == "collect" {
            object["collect"]
                .as_object_mut()
                .unwrap()
                .extend(update.as_object().unwrap().clone());
        } else {
            object.insert(key.clone(), update.clone());
        }
    }
    config::parse("monitor.json", &value.to_string())
        .unwrap()
        .settings(Path::new("monitor.json"))
        .unwrap()
}

/// What the daemon would write for these samples of `category`.
fn stored(settings: &Settings, category: &str, samples: Vec<Row>) -> Vec<Row> {
    let table = settings
        .category(category)
        .map(|category| category.table.clone())
        .unwrap();
    let plan = settings
        .tables
        .iter()
        .find(|plan| plan.name == table)
        .unwrap();
    let labels = BTreeMap::new();
    let stamp = Stamp {
        ts: 1_760_000_123_456,
        host: "missing-host",
        name: None,
        labels: &labels,
    };
    samples
        .iter()
        .enumerate()
        .map(|(index, values)| plan.row(category, &stamp, index as u128, values))
        .collect()
}

/// The samples of the fixture root for `category` with the options of `settings`, the
/// first of them and then a second one two seconds later.
fn two_samples(env: &Env, settings: &Settings, category: &str) -> (Vec<Row>, Vec<Row>) {
    let options = &settings.category(category).unwrap().options;
    let mut collector = Collector::new(category, options, &env.root()).unwrap();
    // The counters of the fixture, then CPU time passes, as it does on a running host.
    env.write("proc/stat", BASE_STAT);
    let now = Instant::now();
    let first = collector.sample(now).unwrap();

    env.write("proc/stat", ADVANCED_STAT);
    (
        first,
        collector.sample(now + Duration::from_secs(2)).unwrap(),
    )
}

const BASE_STAT: &str = "cpu  100 0 50 850 20 10 5 0 0 0\ncpu0 50 0 25 425 10 5 3 0 0 0\n\
    cpu1 50 0 25 425 10 5 2 0 0 0\nintr 20\nctxt 100\nbtime 1760000000\nprocesses 28\n\
    procs_running 2\nprocs_blocked 1\n";

const ADVANCED_STAT: &str = "cpu 120 0 60 920 20 10 5 0 0 0\ncpu0 60 0 30 460 10 5 3 0\n\
    cpu1 70 0 30 450 10 5 2 0\nintr 40\nctxt 160\nbtime 1760000000\nprocesses 30\n\
    procs_running 2\nprocs_blocked 1\n";

// ---------------------------------------------------------------------------------------
// 1. An unreadable metric is empty, not zero: the library
// ---------------------------------------------------------------------------------------

const PRESSURE: &[&str] = &[
    "cpu_some_pct",
    "io_some_pct",
    "io_full_pct",
    "mem_some_pct",
    "mem_full_pct",
];

#[test]
fn without_the_pressure_files_the_pressure_columns_are_absent_not_zero() {
    let env = Env::new();
    env.remove("proc/pressure");
    let settings = settings(json!({"collect": {"pressure": true}}));
    let samples = env
        .collector("pressure", json!({}))
        .sample(Instant::now())
        .unwrap();
    for row in &samples {
        empties(row, PRESSURE);
    }
    let rows = stored(&settings, "pressure", samples);
    assert_eq!(rows.len(), 1, "the category still writes its row");
    let row = &rows[0];
    for fixed in ["id", "ts", "host", "category"] {
        assert!(row.contains_key(fixed), "{fixed}: {row:?}");
    }
    assert_eq!(row["category"], "pressure");
    let columns: Vec<_> = row
        .keys()
        .filter(|key| key.starts_with("pressure_"))
        .collect();
    assert!(
        columns.is_empty(),
        "pressure columns written as {columns:?}"
    );
    // The table still has the columns, so that other hosts can write them.
    for field in PRESSURE {
        assert!(
            settings.tables[0]
                .columns
                .iter()
                .any(|column| column.name == format!("pressure_{field}")),
            "{field}"
        );
    }
}

#[test]
fn a_partly_unreadable_category_writes_what_it_can_read() {
    let env = Env::new();
    // One resource's file is gone, another has only a `some` line, a third cannot be parsed.
    env.remove("proc/pressure/io");
    env.write(
        "proc/pressure/memory",
        "some avg10=0.90 avg60=1.00 avg300=0.21 total=104721\n",
    );
    env.write("proc/pressure/cpu", "some avg10=oops avg60=2.00 total=1\n");
    let settings = settings(json!({"collect": {"pressure": true}}));
    let row = env
        .collector("pressure", json!({}))
        .sample(Instant::now())
        .unwrap()
        .remove(0);
    empties(
        &row,
        &["cpu_some_pct", "io_some_pct", "io_full_pct", "mem_full_pct"],
    );
    metric(&row, "mem_some_pct", 0.9);

    let rows = stored(&settings, "pressure", vec![row]);
    absent(
        &rows[0],
        &[
            "pressure_cpu_some_pct",
            "pressure_io_some_pct",
            "pressure_io_full_pct",
            "pressure_mem_full_pct",
        ],
    );
    metric(&rows[0], "pressure_mem_some_pct", 0.9);
    no_nulls(&rows[0]);

    // And a readable zero is written.
    env.write(
        "proc/pressure/cpu",
        "some avg10=0.00 avg60=0.00 avg300=0.00 total=0\n",
    );
    let row = env
        .collector("pressure", json!({}))
        .sample(Instant::now())
        .unwrap()
        .remove(0);
    zero(&row, "cpu_some_pct");
    zero(
        &stored(&settings, "pressure", vec![row])[0],
        "pressure_cpu_some_pct",
    );
}

#[test]
fn a_counter_that_is_present_and_zero_stays_zero() {
    let env = Env::new();
    env.write("proc/vmstat", "pgmajfault 200\noom_kill 0\n");
    env.write(
        "proc/meminfo",
        "MemTotal: 10000 kB\nMemFree: 2000 kB\nMemAvailable: 4000 kB\nBuffers: 0 kB\n\
         Cached: 0 kB\nSwapTotal: 0 kB\nSwapFree: 0 kB\nShmem: 0 kB\nSReclaimable: 0 kB\n",
    );
    env.write(
        "proc/stat",
        "cpu  100 0 50 850 20 10 5 0 0 0\ncpu0 50 0 25 425 10 5 3 0 0 0\ncpu1 50 0 25 425 10 5 2 0 0 0\n\
         intr 20\nctxt 100\nbtime 1760000000\nprocesses 28\nprocs_running 0\nprocs_blocked 0\n",
    );
    env.write("proc/sys/fs/file-nr", "0 0 65536\n");
    env.write(
        "proc/net/tcp",
        "  sl  local_address rem_address   st tx_queue rx_queue\n",
    );
    env.write(
        "proc/net/tcp6",
        "  sl  local_address rem_address   st tx_queue rx_queue\n",
    );
    let now = Instant::now();
    let later = now + Duration::from_secs(2);

    let mut memory = env.collector("memory", json!({}));
    memory.sample(now).unwrap();
    let memory = memory.sample(later).unwrap().remove(0);
    for key in [
        "oom_kills",
        "swap_used_b",
        "swap_total_b",
        "buffers_b",
        "major_faults_s",
    ] {
        zero(&memory, key);
    }

    let mut cpu = env.collector("cpu", json!({}));
    cpu.sample(now).unwrap();
    let cpu = cpu.sample(later).unwrap().remove(0);
    zero(&cpu, "procs_running");
    zero(&cpu, "procs_blocked");
    zero(&cpu, "ctx_switches_s");
    zero(&cpu, "interrupts_s");

    let system = env
        .collector("system", json!({}))
        .sample(now)
        .unwrap()
        .remove(0);
    zero(&system, "fds_used");

    let mut tcp = env.collector("tcp", json!({}));
    tcp.sample(now).unwrap();
    let tcp = tcp.sample(later).unwrap().remove(0);
    for key in ["established", "time_wait", "close_wait", "listen"] {
        zero(&tcp, key);
    }
    for key in ["retrans_s", "resets_s", "active_opens_s"] {
        zero(&tcp, key);
    }

    // The same through the model: zero is a value, so it is written.
    let settings = settings(json!({"collect": {"memory": true}}));
    let (_, second) = two_samples(&env, &settings, "memory");
    let rows = stored(&settings, "memory", second);
    zero(&rows[0], "memory_oom_kills");
    zero(&rows[0], "memory_swap_total_b");
}

#[test]
fn the_first_sample_of_a_rate_is_empty_and_the_second_has_a_number() {
    let env = Env::new();
    let now = Instant::now();
    let later = now + Duration::from_secs(2);
    let mut cpu = env.collector("cpu", json!({}));
    let mut memory = env.collector("memory", json!({}));
    let mut disk = env.collector("disk", json!({}));
    let mut net = env.collector("net", json!({"include": ["eth*"]}));
    let mut tcp = env.collector("tcp", json!({}));

    let first_cpu = cpu.sample(now).unwrap().remove(0);
    empties(
        &first_cpu,
        &[
            "user_pct",
            "system_pct",
            "iowait_pct",
            "steal_pct",
            "irq_pct",
            "idle_pct",
            "used_pct",
            "ctx_switches_s",
            "interrupts_s",
        ],
    );
    // What is not a rate is there from the first sample.
    metric(&first_cpu, "load1", 0.25);
    present(&first_cpu, &["procs_running", "procs_blocked"]);
    let first_memory = memory.sample(now).unwrap().remove(0);
    empty(&first_memory, "major_faults_s");
    metric(&first_memory, "used_pct", 60.0);
    let first_disk = disk.sample(now).unwrap().remove(0);
    empties(
        &first_disk,
        &[
            "reads_s",
            "writes_s",
            "read_bps",
            "write_bps",
            "await_ms",
            "util_pct",
        ],
    );
    assert_eq!(first_disk["device"], "nvme0n1");
    present(&first_disk, &["queue_depth"]);
    let first_net = net.sample(now).unwrap().remove(0);
    empties(
        &first_net,
        &[
            "rx_bps",
            "tx_bps",
            "rx_pps",
            "tx_pps",
            "rx_errors_s",
            "tx_errors_s",
            "rx_drops_s",
            "tx_drops_s",
        ],
    );
    assert_eq!(first_net["interface"], "eth0");
    let first_tcp = tcp.sample(now).unwrap().remove(0);
    empties(&first_tcp, &["retrans_s", "resets_s", "active_opens_s"]);
    assert_eq!(first_tcp["established"], 1);

    env.write("proc/stat", "cpu 120 0 60 920 20 10 5 0 0 0\ncpu0 60 0 30 460 10 5 3 0\ncpu1 60 0 30 460 10 5 2 0\nintr 40\nctxt 160\nprocs_running 2\nprocs_blocked 1\n");
    env.write("proc/vmstat", "pgmajfault 220\noom_kill 4\n");
    env.write(
        "proc/diskstats",
        "259 0 nvme0n1 110 0 400 320 520 0 1400 2040 3 1500 2200\n",
    );
    env.write(
        "proc/net/dev",
        "header\nheader\neth0: 1600 130 2 6 0 0 0 0 3200 280 3 8 0 0 0 0\n",
    );
    env.write(
        "proc/net/snmp",
        "Tcp: ActiveOpens RetransSegs OutRsts\nTcp: 108 34 14\n",
    );
    let second = cpu.sample(later).unwrap().remove(0);
    metric(&second, "user_pct", 20.0);
    metric(&second, "idle_pct", 70.0);
    metric(&second, "ctx_switches_s", 30.0);
    metric(&second, "interrupts_s", 10.0);
    // A counter that did not move is a genuine zero.
    metric(&second, "steal_pct", 0.0);
    metric(&memory.sample(later).unwrap()[0], "major_faults_s", 10.0);
    let disk = disk.sample(later).unwrap().remove(0);
    metric(&disk, "reads_s", 5.0);
    metric(&disk, "read_bps", 51200.0);
    metric(&disk, "util_pct", 25.0);
    let net = net.sample(later).unwrap().remove(0);
    metric(&net, "rx_bps", 300.0);
    metric(&net, "tx_pps", 40.0);
    let tcp = tcp.sample(later).unwrap().remove(0);
    metric(&tcp, "retrans_s", 2.0);
    metric(&tcp, "active_opens_s", 4.0);
}

#[test]
fn a_rate_whose_counter_stops_being_readable_is_empty_again() {
    let env = Env::new();
    let now = Instant::now();
    let mut memory = env.collector("memory", json!({}));
    memory.sample(now).unwrap();
    env.write("proc/vmstat", "pgmajfault 220\noom_kill 2\n");
    metric(
        &memory.sample(now + Duration::from_secs(2)).unwrap()[0],
        "major_faults_s",
        10.0,
    );
    env.remove("proc/vmstat");
    let row = memory
        .sample(now + Duration::from_secs(4))
        .unwrap()
        .remove(0);
    empties(&row, &["major_faults_s", "oom_kills"]);
    present(&row, &["total_b", "used_pct"]);
    // It comes back as a rate only once there are two readings again.
    env.write("proc/vmstat", "pgmajfault 240\noom_kill 2\n");
    let row = memory
        .sample(now + Duration::from_secs(6))
        .unwrap()
        .remove(0);
    empty(&row, "major_faults_s");
    env.write("proc/vmstat", "pgmajfault 260\noom_kill 2\n");
    let row = memory
        .sample(now + Duration::from_secs(8))
        .unwrap()
        .remove(0);
    metric(&row, "major_faults_s", 10.0);
}

#[test]
fn memory_and_cpu_skip_the_files_and_lines_they_cannot_read() {
    let env = Env::new();
    let now = Instant::now();
    env.remove("proc/vmstat");
    env.remove("proc/loadavg");
    env.write(
        "proc/meminfo",
        "MemFree: 2000 kB\nMemAvailable: 4000 kB\nCached: 1000 kB\n",
    );
    env.write(
        "proc/stat",
        "cpu  100 0 50 850 20 10 5 0 0 0\ncpu0 50 0 25 425 10 5 3 0 0 0\nintr 20\n",
    );
    let mut memory = env.collector("memory", json!({}));
    memory.sample(now).unwrap();
    let memory = memory
        .sample(now + Duration::from_secs(2))
        .unwrap()
        .remove(0);
    empties(
        &memory,
        &[
            "total_b",
            "used_pct",
            "swap_total_b",
            "swap_used_b",
            "buffers_b",
            "major_faults_s",
            "oom_kills",
        ],
    );
    present(&memory, &["available_b"]);

    let mut cpu = env.collector("cpu", json!({}));
    cpu.sample(now).unwrap();
    let cpu = cpu.sample(now + Duration::from_secs(2)).unwrap().remove(0);
    empties(
        &cpu,
        &[
            "load1",
            "load5",
            "load15",
            "procs_running",
            "procs_blocked",
            "ctx_switches_s",
        ],
    );
    // `intr` is there and unchanged; the CPU time did not move either.
    zero(&cpu, "interrupts_s");
}

#[test]
fn system_leaves_out_what_the_host_does_not_show() {
    let env = Env::new();
    env.remove("proc/uptime");
    env.remove("proc/sys/fs/file-nr");
    env.remove("proc/sys/kernel/ostype");
    env.remove("proc/sys/kernel/osrelease");
    env.remove("proc/loadavg");
    env.write(
        "proc/stat",
        "cpu  1 0 1 1 0 0 0 0 0 0\ncpu0 1 0 1 1 0 0 0 0 0 0\n",
    );
    let row = env
        .collector("system", json!({}))
        .sample(Instant::now())
        .unwrap()
        .remove(0);
    empties(
        &row,
        &[
            "uptime_s", "fds_used", "fds_max", "os", "kernel", "threads", "boot_ts",
        ],
    );
    // What is known without procfs, or was read, is there.
    present(&row, &["arch", "agent_version", "cpus", "procs"]);
    let settings = settings(json!({"collect": {"system": true}}));
    let rows = stored(&settings, "system", vec![row]);
    absent(
        &rows[0],
        &[
            "system_uptime_s",
            "system_fds_used",
            "system_os",
            "system_kernel",
            "system_threads",
            "system_boot_ts",
        ],
    );
    assert!(rows[0]["system_arch"].is_string());
}

#[test]
fn truncated_counter_lines_leave_the_missing_counters_empty() {
    let env = Env::new();
    // Only the read counters and the first bytes and packets are on the line.
    env.write("proc/diskstats", "259 0 nvme0n1 100 0 200 300\n");
    env.write("proc/net/dev", "header\nheader\neth0: 1000 100 1 4\n");
    let now = Instant::now();
    let mut disk = env.collector("disk", json!({}));
    let mut net = env.collector("net", json!({"include": ["eth*"]}));
    disk.sample(now).unwrap();
    net.sample(now).unwrap();
    env.write("proc/diskstats", "259 0 nvme0n1 110 0 400 320\n");
    env.write("proc/net/dev", "header\nheader\neth0: 1600 130 2 6\n");
    let disk = disk.sample(now + Duration::from_secs(2)).unwrap().remove(0);
    assert_eq!(disk["device"], "nvme0n1");
    metric(&disk, "reads_s", 5.0);
    metric(&disk, "read_bps", 51200.0);
    empties(&disk, &["writes_s", "write_bps", "queue_depth", "util_pct"]);
    let net = net.sample(now + Duration::from_secs(2)).unwrap().remove(0);
    assert_eq!(net["interface"], "eth0");
    metric(&net, "rx_bps", 300.0);
    metric(&net, "rx_drops_s", 1.0);
    empties(&net, &["tx_bps", "tx_pps", "tx_errors_s", "tx_drops_s"]);
}

#[test]
fn tcp_counts_without_socket_tables_or_counters_are_empty() {
    let env = Env::new();
    env.remove("proc/net/tcp");
    env.remove("proc/net/tcp6");
    env.remove("proc/net/snmp");
    let now = Instant::now();
    let mut tcp = env.collector("tcp", json!({}));
    tcp.sample(now).unwrap();
    let row = tcp.sample(now + Duration::from_secs(2)).unwrap().remove(0);
    empties(
        &row,
        &[
            "established",
            "time_wait",
            "close_wait",
            "listen",
            "retrans_s",
            "resets_s",
            "active_opens_s",
        ],
    );
}

#[test]
fn a_filesystem_that_cannot_be_measured_keeps_its_identity_and_leaves_the_sizes_out() {
    let env = Env::new();
    env.write(
        "proc/self/mountinfo",
        "82 64 0:42 / / rw,relatime - ext4 /dev/root rw\n\
         84 82 0:44 / /gone rw,relatime - ext4 /dev/sdb rw\n",
    );
    let row = |rows: &[Map<String, Value>], mount: &str| {
        rows.iter()
            .find(|row| row.get("mount").is_some_and(|value| value == mount))
            .unwrap()
            .clone()
    };
    let rows = env
        .collector("fs", json!({}))
        .sample(Instant::now())
        .unwrap();
    let gone = row(&rows, "/gone");
    assert_eq!(gone["fstype"], "ext4");
    empties(
        &gone,
        &["total_b", "used_b", "free_b", "used_pct", "inodes_used_pct"],
    );
    let host = row(&rows, "/");
    assert!(host["total_b"].as_i64().unwrap() > 0);
    present(&host, &["used_b", "free_b", "used_pct"]);

    let settings = settings(json!({"collect": {"fs": true}}));
    let stored = stored(&settings, "fs", rows);
    let gone = stored
        .iter()
        .find(|row| row["fs_mount"] == "/gone")
        .unwrap();
    absent(
        gone,
        &[
            "fs_total_b",
            "fs_used_b",
            "fs_free_b",
            "fs_used_pct",
            "fs_inodes_used_pct",
        ],
    );
    no_nulls(gone);
}

#[test]
fn identity_columns_are_always_present_even_when_everything_else_is_unreadable() {
    let env = Env::new();
    let settings = settings(json!({"collect": {
        "disk": true, "net": {"include": ["eth*"]}, "fs": true, "cgroup": true, "process": true,
        "check": {"targets": [{"name": "nothing-here", "tcp": "127.0.0.1:9"}]},
    }}));
    // Counters are unreadable the moment the lines carry only the name.
    env.write("proc/diskstats", "259 0 nvme0n1\n");
    env.write("proc/net/dev", "header\nheader\neth0:\n");
    env.write(
        "proc/self/mountinfo",
        "84 82 0:44 / /vanished rw,relatime - ext4 /dev/sdb rw\n",
    );
    env.write(
        "proc/100/stat",
        "100 (worker) S 1 1 1 0 0 0 0 0 0 0 10 0 0 0 20 0 2 0 1000 999 100\n",
    );
    for (category, identity, value) in [
        ("disk", "disk_device", json!("nvme0n1")),
        ("net", "net_interface", json!("eth0")),
        ("fs", "fs_mount", json!("/vanished")),
        ("process", "process_pid", json!(100)),
        ("check", "check_name", json!("nothing-here")),
    ] {
        let options = &settings.category(category).unwrap().options;
        let samples = Collector::new(category, options, &env.root())
            .unwrap()
            .sample(Instant::now())
            .unwrap();
        let rows = stored(&settings, category, samples);
        assert_eq!(rows.len(), 1, "{category}");
        assert_eq!(rows[0][identity], value, "{category}: {:?}", rows[0]);
        no_nulls(&rows[0]);
    }
    // A cgroup directory with a single controller file.
    let env = Env::new();
    env.write("sys/fs/cgroup/worker/memory.current", "256\n");
    let rows = env
        .collector("cgroup", json!({}))
        .sample(Instant::now())
        .unwrap();
    assert_eq!(rows.len(), 1);
    let rows = stored(&settings, "cgroup", rows);
    assert!(rows[0]["cgroup_path"].is_string(), "{:?}", rows[0]);
    absent(
        &rows[0],
        &["cgroup_pids", "cgroup_cpu_usage_pct", "cgroup_oom_events"],
    );
}

#[test]
fn cgroup_and_process_leave_out_the_files_the_kernel_does_not_give() {
    let env = Env::new();
    let group = "sys/fs/cgroup/worker";
    env.write(&format!("{group}/memory.current"), "256\n");
    env.write(
        &format!("{group}/cpu.stat"),
        "usage_usec 1000\nthrottled_usec 500\n",
    );
    let now = Instant::now();
    let mut cgroup = env.collector("cgroup", json!({}));
    let first = cgroup.sample(now).unwrap().remove(0);
    assert_eq!(first["path"], "/tenant/worker");
    metric(&first, "mem_used_b", 256.0);
    // A rate needs two readings; limits, events, pids and io were not readable at all.
    empties(
        &first,
        &[
            "cpu_usage_pct",
            "throttled_pct",
            "io_read_bps",
            "io_write_bps",
            "cpu_limit_cores",
            "mem_limit_b",
            "oom_events",
            "pids",
        ],
    );
    env.write(
        &format!("{group}/cpu.stat"),
        "usage_usec 501000\nthrottled_usec 200500\n",
    );
    let second = cgroup
        .sample(now + Duration::from_secs(2))
        .unwrap()
        .remove(0);
    metric(&second, "cpu_usage_pct", 12.5);
    metric(&second, "throttled_pct", 10.0);
    empties(
        &second,
        &["io_read_bps", "io_write_bps", "pids", "oom_events"],
    );

    let stat = |pid: u32, name: &str, ticks: u64, seen: u64| {
        format!("{pid} ({name}) S 1 1 1 0 0 0 0 0 0 0 {ticks} 0 0 0 20 0 2 0 {seen} 999 100\n")
    };
    env.write("proc/100/stat", stat(100, "worker", 10, 1000));
    env.write("proc/100/cmdline", b"worker\0--mode=api\0");
    env.write("proc/100/io", "read_bytes: 500\nwrite_bytes: 1000\n");
    env.write("proc/100/fd/0", "");
    env.write("proc/101/stat", stat(101, "bare", 10, 2000));
    let mut process = env.collector("process", json!({"match": ["worker", "bare"]}));
    let first = process.sample(now).unwrap();
    let find = |rows: &[Map<String, Value>], pid: i64| {
        rows.iter().find(|row| row["pid"] == pid).unwrap().clone()
    };
    let bare = find(&first, 101);
    assert_eq!(bare["name"], "bare");
    empties(&bare, &["cmd", "cpu_pct", "fds", "read_bps", "write_bps"]);
    present(&bare, &["rss_b", "threads", "uptime_s"]);
    let worker = find(&first, 100);
    assert_eq!(worker["cmd"], "worker --mode=api");
    present(&worker, &["fds"]);
    empties(&worker, &["cpu_pct", "read_bps", "write_bps"]);

    env.write("proc/100/stat", stat(100, "worker", 110, 1000));
    env.write("proc/100/io", "read_bytes: 1500\nwrite_bytes: 3000\n");
    env.write("proc/101/stat", stat(101, "bare", 10, 2000));
    let second = process.sample(now + Duration::from_secs(2)).unwrap();
    let worker = find(&second, 100);
    metric(&worker, "cpu_pct", 25.0);
    metric(&worker, "read_bps", 500.0);
    metric(&worker, "write_bps", 1000.0);
    // No io file, no io rates, however many samples there are; its CPU did not move.
    let bare = find(&second, 101);
    empties(&bare, &["read_bps", "write_bps", "cmd", "fds"]);
    metric(&bare, "cpu_pct", 0.0);
    // A recycled pid is a new process with no previous reading.
    env.write("proc/100/stat", stat(100, "worker", 200, 3000));
    let reused = process.sample(now + Duration::from_secs(4)).unwrap();
    let reused = find(&reused, 100);
    assert_eq!(reused["__entity"], "100:3000");
    empty(&reused, "cpu_pct");
}

#[test]
fn a_check_row_keeps_its_name_and_leaves_out_what_the_probe_did_not_learn() {
    let env = Env::new();
    let settings = settings(json!({"collect": {
        "check": {"targets": [{"name": "closed", "tcp": "127.0.0.1:9"}]}
    }}));
    let rows = env
        .collector(
            "check",
            json!({"targets": [{"name": "closed", "tcp": "127.0.0.1:9"}]}),
        )
        .sample(Instant::now())
        .unwrap();
    let rows = stored(&settings, "check", rows);
    assert_eq!(rows[0]["check_name"], "closed");
    assert_eq!(rows[0]["check_up"], false, "a failed probe is a real false");
    no_nulls(&rows[0]);
}

// ---------------------------------------------------------------------------------------
// 2. per_core keeps the whole-host row
// ---------------------------------------------------------------------------------------

const HOST_ONLY: &[&str] = &[
    "load1",
    "load5",
    "load15",
    "procs_running",
    "procs_blocked",
    "ctx_switches_s",
    "interrupts_s",
];

fn is_host_row(row: &Map<String, Value>) -> bool {
    row.get("core").is_none_or(Value::is_null)
}

#[test]
fn per_core_writes_the_host_row_and_one_row_per_core() {
    let env = Env::new();
    let now = Instant::now();
    let mut cpu = env.collector("cpu", json!({"per_core": true}));
    let first = cpu.sample(now).unwrap();
    assert_eq!(first.len(), 3, "host + cpu0 + cpu1: {first:?}");
    assert_eq!(first.iter().filter(|row| is_host_row(row)).count(), 1);

    env.write("proc/stat", "cpu 120 0 60 920 20 10 5 0 0 0\ncpu0 60 0 30 460 10 5 3 0\ncpu1 70 0 30 450 10 5 2 0\nintr 40\nctxt 160\nprocs_running 2\nprocs_blocked 1\n");
    let rows = cpu.sample(now + Duration::from_secs(2)).unwrap();
    assert_eq!(rows.len(), 3);
    let host: Vec<_> = rows.iter().filter(|row| is_host_row(row)).collect();
    assert_eq!(host.len(), 1);
    let host = host[0];
    // The whole-host figures and the host-only metrics are on the host row.
    metric(host, "user_pct", 20.0);
    metric(host, "system_pct", 10.0);
    metric(host, "idle_pct", 70.0);
    metric(host, "load1", 0.25);
    metric(host, "ctx_switches_s", 30.0);
    metric(host, "interrupts_s", 10.0);
    present(host, &["procs_running", "procs_blocked"]);
    // One row per core, with the core's own figures and none of the host-only metrics.
    let mut cores: Vec<_> = rows
        .iter()
        .filter(|row| !is_host_row(row))
        .map(|row| (row["core"].as_str().unwrap().to_owned(), row))
        .collect();
    cores.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(
        cores
            .iter()
            .map(|(name, _)| name.as_str())
            .collect::<Vec<_>>(),
        ["cpu0", "cpu1"]
    );
    metric(cores[0].1, "user_pct", 20.0);
    metric(cores[1].1, "user_pct", 40.0);
    for (_, row) in &cores {
        empties(row, HOST_ONLY);
    }
}

#[test]
fn without_per_core_there_is_one_cpu_row_and_no_core() {
    let env = Env::new();
    for options in [json!({}), json!({"per_core": false})] {
        let rows = env
            .collector("cpu", options.clone())
            .sample(Instant::now())
            .unwrap();
        assert_eq!(rows.len(), 1, "{options}");
        assert!(is_host_row(&rows[0]));
        assert!(rows[0].get("core").is_none(), "{:?}", rows[0]);
        metric(&rows[0], "load1", 0.25);
    }
    assert!(
        !fields("cpu", json!({}).as_object().unwrap())
            .unwrap()
            .iter()
            .any(|field| field.name == "core")
    );
    let with = fields("cpu", json!({"per_core": true}).as_object().unwrap()).unwrap();
    assert!(
        with.iter()
            .any(|field| field.name == "core" && field.identity)
    );
    assert!(with.iter().any(|field| field.name == "load1"));
}

#[test]
fn per_core_rows_reach_the_table_with_cpu_core_only_on_the_core_rows() {
    let env = Env::new();
    for patch in [
        json!({"collect": {"cpu": {"per_core": true}}}),
        // The full preset turns per_core on.
        json!({"preset": "full", "collect": {
            "disk": false, "net": false, "tcp": false, "cgroup": false, "process": false,
            "agent": false, "cpu": {}
        }, "cloud_labels": false}),
    ] {
        let settings = settings(patch.clone());
        let cpu = settings.category("cpu").unwrap();
        assert!(cpu.enabled, "{patch}");
        assert_eq!(cpu.options["per_core"], true, "{patch}");
        let (_, second) = two_samples(&env, &settings, "cpu");
        let rows = stored(&settings, "cpu", second);
        assert_eq!(rows.len(), 3, "{patch}");
        let host: Vec<_> = rows
            .iter()
            .filter(|row| !row.contains_key("cpu_core"))
            .collect();
        assert_eq!(host.len(), 1, "{patch}: {rows:?}");
        absent(host[0], &["cpu_core"]);
        present(host[0], &["cpu_load1", "cpu_user_pct", "cpu_procs_running"]);
        let mut names: Vec<_> = rows
            .iter()
            .filter_map(|row| row.get("cpu_core"))
            .map(|name| name.as_str().unwrap().to_owned())
            .collect();
        names.sort();
        assert_eq!(names, ["cpu0", "cpu1"], "{patch}");
        for row in rows.iter().filter(|row| row.contains_key("cpu_core")) {
            absent(
                row,
                &[
                    "cpu_load1",
                    "cpu_load5",
                    "cpu_load15",
                    "cpu_procs_running",
                    "cpu_procs_blocked",
                    "cpu_ctx_switches_s",
                    "cpu_interrupts_s",
                ],
            );
            present(row, &["cpu_user_pct", "cpu_used_pct", "cpu_idle_pct"]);
            no_nulls(row);
        }
        let ids: std::collections::BTreeSet<_> =
            rows.iter().map(|row| row["id"].as_str().unwrap()).collect();
        assert_eq!(ids.len(), 3, "ids are unique");
        // The table has the column either way.
        assert!(
            settings.tables[0]
                .columns
                .iter()
                .any(|c| c.name == "cpu_core")
        );
    }
    // Without the option there is no core column.
    let plain = settings(json!({"collect": {"cpu": true}}));
    assert!(!plain.tables[0].columns.iter().any(|c| c.name == "cpu_core"));
    let (_, second) = two_samples(&env, &plain, "cpu");
    let rows = stored(&plain, "cpu", second);
    assert_eq!(rows.len(), 1);
    absent(&rows[0], &["cpu_core"]);
    present(&rows[0], &["cpu_load1"]);
}

// ---------------------------------------------------------------------------------------
// 6. Filesystem sizes come from under the host root
// ---------------------------------------------------------------------------------------

// The field types of `statvfs` differ between Linux targets.
#[allow(clippy::unnecessary_cast)]
fn statvfs_total(path: &Path) -> i64 {
    let path = CString::new(path.as_os_str().as_bytes()).unwrap();
    let mut stat: libc::statvfs = unsafe { std::mem::zeroed() };
    assert_eq!(unsafe { libc::statvfs(path.as_ptr(), &mut stat) }, 0);
    (stat.f_blocks as u64).saturating_mul(stat.f_frsize as u64) as i64
}

/// The sizes of a mount path that exists only under the root come from there. The same path
/// in the test process's own filesystem does not exist, so a monitor that measured it would
/// have nothing to report.
#[test]
fn filesystem_sizes_are_measured_under_the_host_root() {
    let only = format!("/hostonly-{}", &Uuid::new_v4().simple().to_string()[..12]);
    assert!(
        !Path::new(&only).exists(),
        "{only} must not exist in the test process's own filesystem"
    );
    let mountinfo = format!(
        "82 64 0:42 / / rw,relatime - ext4 /dev/root rw\n\
         83 82 0:43 / {only} rw,relatime - ext4 /dev/sdb1 rw\n\
         84 82 0:44 / /dev/shm rw,relatime - ext4 /dev/sdc1 ro\n\
         85 82 0:45 / /absent-everywhere rw,relatime - ext4 /dev/sdd1 rw\n"
    );
    // Where the mount table comes from, and whether `proc/1/root` leads back to the
    // process's own filesystem as it does for a procfs bind-mounted from the host.
    for (name, table, link) in [
        ("self mountinfo", "proc/self/mountinfo", false),
        ("pid 1 mountinfo", "proc/1/mountinfo", false),
        ("pid 1 mountinfo and root link", "proc/1/mountinfo", true),
    ] {
        let env = Env::new();
        fs::create_dir_all(env.root().join(&only[1..])).unwrap();
        fs::create_dir_all(env.root().join("dev/shm")).unwrap();
        env.write(table, &mountinfo);
        if link {
            std::os::unix::fs::symlink("/", env.root().join("proc/1/root")).unwrap();
        }
        let rows = env
            .collector("fs", json!({}))
            .sample(Instant::now())
            .unwrap();
        let find = |mount: &str| {
            rows.iter()
                .find(|row| row.get("mount").is_some_and(|value| value == mount))
                .unwrap_or_else(|| panic!("{name}: no row for {mount} in {rows:?}"))
        };
        let only_row = find(&only);
        assert!(
            only_row
                .get("total_b")
                .and_then(Value::as_i64)
                .unwrap_or_default()
                > 0,
            "{name}: {only} exists under the root and must be measured there: {only_row:?}"
        );
        present(only_row, &["used_b", "free_b", "used_pct"]);
        assert_eq!(
            find("/dev/shm").get("total_b").and_then(Value::as_i64),
            Some(statvfs_total(&env.root().join("dev/shm"))),
            "{name}: /dev/shm is the directory under the root, not the host's tmpfs"
        );
        assert_eq!(
            find("/").get("total_b").and_then(Value::as_i64),
            Some(statvfs_total(&env.root())),
            "{name}"
        );
        // Not there under the root either: identity only.
        let absent_row = find("/absent-everywhere");
        empties(absent_row, &["total_b", "used_b", "free_b", "used_pct"]);
    }
}

// ---------------------------------------------------------------------------------------
// 1 and 2 through the binary
// ---------------------------------------------------------------------------------------

fn offline(patch: Value) -> Value {
    let mut config = json!({
        "target": {"url": "http://127.0.0.1:9", "token": PLANTED},
        "preset": "minimal", "host": "missing-host", "cloud_labels": false,
        "collect": {
            "cpu": false, "memory": false, "pressure": false, "system": false, "fs": false
        }
    });
    let object = config.as_object_mut().unwrap();
    for (key, update) in patch.as_object().unwrap() {
        if key == "collect" {
            object["collect"]
                .as_object_mut()
                .unwrap()
                .extend(update.as_object().unwrap().clone());
        } else {
            object.insert(key.clone(), update.clone());
        }
    }
    config
}

fn against(server: &Server, patch: Value) -> Value {
    let mut config = offline(patch);
    config["target"] = json!({"url": server.url(), "database": DATABASE, "token": PLANTED});
    config
}

fn rows_printed(output: &Output, category: &str) -> Vec<Map<String, Value>> {
    let tables: Vec<Value> = serde_json::from_slice(&output.stdout).unwrap();
    tables
        .iter()
        .flat_map(|table| table["rows"].as_array().unwrap().clone())
        .filter(|row| row["category"] == category)
        .map(|row| row.as_object().unwrap().clone())
        .collect()
}

#[test]
fn test_leaves_out_the_pressure_columns_when_the_kernel_has_no_pressure_files() {
    let env = Env::new();
    env.remove("proc/pressure");
    env.set_config(&offline(
        json!({"collect": {"pressure": true, "memory": true}}),
    ));
    let output = env.succeed(&["test"]);
    let pressure = rows_printed(&output, "pressure");
    assert_eq!(pressure.len(), 1);
    let columns: Vec<_> = pressure[0]
        .keys()
        .filter(|key| key.starts_with("pressure_"))
        .collect();
    assert!(columns.is_empty(), "{columns:?}");
    assert_eq!(pressure[0]["host"], "missing-host");
    no_nulls(&pressure[0]);
    // The other category is whole, and its rate has a number: `test` samples twice.
    let memory = rows_printed(&output, "memory");
    metric(&memory[0], "memory_used_pct", 60.0);
    zero(&memory[0], "memory_major_faults_s");
}

#[test]
fn test_prints_a_partly_unreadable_category_with_what_it_could_read() {
    let env = Env::new();
    env.remove("proc/pressure/io");
    env.remove("proc/vmstat");
    env.write(
        "proc/pressure/memory",
        "some avg10=0.90 avg60=1 avg300=1 total=1\n",
    );
    env.set_config(&offline(
        json!({"collect": {"pressure": true, "memory": true}}),
    ));
    let output = env.succeed(&["test"]);
    let pressure = rows_printed(&output, "pressure").remove(0);
    absent(
        &pressure,
        &[
            "pressure_io_some_pct",
            "pressure_io_full_pct",
            "pressure_mem_full_pct",
        ],
    );
    metric(&pressure, "pressure_cpu_some_pct", 2.1);
    metric(&pressure, "pressure_mem_some_pct", 0.9);
    let memory = rows_printed(&output, "memory").remove(0);
    absent(&memory, &["memory_major_faults_s", "memory_oom_kills"]);
    present(
        &memory,
        &["memory_total_b", "memory_used_b", "memory_swap_total_b"],
    );
    no_nulls(&memory);
}

#[test]
fn test_writes_a_genuine_zero_counter_as_zero() {
    let env = Env::new();
    env.write("proc/vmstat", "pgmajfault 200\noom_kill 0\n");
    env.set_config(&offline(json!({"collect": {"memory": true}})));
    let memory = rows_printed(&env.succeed(&["test"]), "memory").remove(0);
    assert_eq!(memory["memory_oom_kills"], 0);
    assert!(memory["memory_oom_kills"].is_i64());
}

#[test]
fn test_with_per_core_prints_the_host_row_and_the_core_rows() {
    let env = Env::new();
    env.set_config(&offline(json!({"collect": {"cpu": {"per_core": true}}})));
    let rows = rows_printed(&env.succeed(&["test"]), "cpu");
    assert_eq!(rows.len(), 3, "{rows:?}");
    let host: Vec<_> = rows
        .iter()
        .filter(|row| !row.contains_key("cpu_core"))
        .collect();
    assert_eq!(host.len(), 1);
    present(host[0], &["cpu_load1", "cpu_procs_running"]);
    for row in rows.iter().filter(|row| row.contains_key("cpu_core")) {
        assert!(row["cpu_core"].as_str().unwrap().starts_with("cpu"));
        absent(
            row,
            &["cpu_load1", "cpu_procs_running", "cpu_ctx_switches_s"],
        );
    }
    // The full preset turns it on.
    env.set_config(&offline(json!({"preset": "full", "collect": {
        "disk": false, "net": false, "tcp": false, "cgroup": false, "process": false,
        "agent": false, "memory": false, "pressure": false, "system": false, "fs": false,
        "cpu": true
    }})));
    let rows = rows_printed(&env.succeed(&["test"]), "cpu");
    assert_eq!(rows.len(), 3, "{rows:?}");
    // Not turned on: exactly one row and no core.
    env.set_config(&offline(json!({"collect": {"cpu": true}})));
    let rows = rows_printed(&env.succeed(&["test"]), "cpu");
    assert_eq!(rows.len(), 1);
    absent(&rows[0], &["cpu_core"]);
}

#[test]
fn rows_the_fake_stores_have_no_key_for_an_unreadable_metric() {
    let env = Env::new();
    env.remove("proc/pressure");
    env.remove("proc/vmstat");
    let server = Server::start();
    server.lock().token = PLANTED.into();
    env.set_config(&against(
        &server,
        json!({"collect": {"pressure": true, "memory": true, "cpu": {"per_core": true}}}),
    ));
    env.succeed(&["test", "--send"]);
    let rows = server.rows("monitor");
    let of = |category: &str| -> Vec<&Map<String, Value>> {
        rows.iter()
            .filter(|row| row["category"] == category)
            .collect()
    };
    assert_eq!(of("pressure").len(), 1);
    for row in &rows {
        no_nulls(row);
    }
    let pressure = of("pressure")[0];
    let columns: Vec<_> = pressure
        .keys()
        .filter(|key| key.starts_with("pressure_"))
        .collect();
    assert!(columns.is_empty(), "stored as {columns:?}");
    let memory = of("memory")[0];
    absent(memory, &["memory_oom_kills", "memory_major_faults_s"]);
    present(memory, &["memory_total_b"]);
    // per_core: the host row has no core and the core rows have no host-only metrics.
    let cpu = of("cpu");
    assert_eq!(cpu.len(), 3);
    assert_eq!(
        cpu.iter()
            .filter(|row| !row.contains_key("cpu_core"))
            .count(),
        1
    );
    for row in cpu.iter().filter(|row| row.contains_key("cpu_core")) {
        absent(row, &["cpu_load1", "cpu_procs_blocked"]);
    }
    // The columns of the missing metrics exist, nullable, so other rows can carry them.
    let state = server.lock();
    let table = state.by_name("monitor");
    for column in [
        "pressure_cpu_some_pct",
        "memory_oom_kills",
        "cpu_core",
        "cpu_load1",
    ] {
        assert!(table.schema.contains_key(column), "{column}");
        assert!(table.nullable.contains(column), "{column} must be nullable");
    }
}

struct Daemon(Child);

impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn a_running_daemon_stores_rows_without_the_unreadable_metrics() {
    let env = Env::new();
    env.remove("proc/pressure/io");
    env.remove("proc/vmstat");
    let server = Server::start();
    server.lock().token = PLANTED.into();
    let mut config = against(
        &server,
        json!({"collect": {
            "pressure": {"every": "1s"}, "memory": {"every": "1s"}, "cpu": {"every": "1s", "per_core": true}
        }}),
    );
    config["every"] = json!("1h");
    env.set_config(&config);
    let log = fs::File::create(env.dir.join("stderr.log")).unwrap();
    let mut command = env.command(&["run"]);
    command.stdout(Stdio::null()).stderr(log);
    let mut daemon = Daemon(command.spawn().unwrap());
    let deadline = Instant::now() + Duration::from_secs(20);
    let rows = loop {
        let rows = if server.lock().has_table("monitor") {
            server.rows("monitor")
        } else {
            Vec::new()
        };
        let categories = |name: &str| rows.iter().filter(|row| row["category"] == name).count();
        if categories("pressure") >= 1 && categories("memory") >= 1 && categories("cpu") >= 3 {
            break rows;
        }
        assert!(
            Instant::now() < deadline,
            "the daemon never wrote the rows, it is {:?}",
            daemon.0.try_wait()
        );
        thread::sleep(Duration::from_millis(50));
    };
    for row in &rows {
        no_nulls(row);
        match row["category"].as_str().unwrap() {
            "pressure" => {
                absent(row, &["pressure_io_some_pct", "pressure_io_full_pct"]);
                metric(row, "pressure_cpu_some_pct", 2.1);
            }
            "memory" => {
                absent(row, &["memory_oom_kills", "memory_major_faults_s"]);
                present(row, &["memory_used_pct"]);
            }
            "cpu" if row.contains_key("cpu_core") => absent(row, &["cpu_load1"]),
            "cpu" => present(row, &["cpu_load1"]),
            other => panic!("unexpected category {other}"),
        }
    }
    let _ = unsafe { libc::kill(daemon.0.id() as i32, libc::SIGTERM) };
    let log = fs::read_to_string(env.dir.join("stderr.log")).unwrap_or_default();
    assert!(!log.contains(PLANTED), "the token is in the log");
}

/// The estimate counts the host row and one row per core.
#[test]
fn doctor_counts_the_host_row_and_the_core_rows_per_day() {
    let env = Env::new();
    let server = Server::start();
    server.lock().token = PLANTED.into();
    let estimate = |config: Value| -> u64 {
        env.set_config(&config);
        let output = env.succeed(&["doctor"]);
        let text = String::from_utf8_lossy(&output.stdout).into_owned();
        let line = text
            .lines()
            .find(|line| line.trim_start().starts_with("monitor "))
            .unwrap_or_else(|| panic!("no table line in {text}"));
        line.split_whitespace().last().unwrap().parse().unwrap()
    };
    let one_minute = |cpu: Value| {
        let mut config = against(&server, json!({"collect": {"cpu": cpu}}));
        config["every"] = json!("1m");
        config
    };
    assert_eq!(estimate(one_minute(json!(true))), 1_440);
    // The fixture has two cores: the host row and two core rows.
    assert_eq!(estimate(one_minute(json!({"per_core": true}))), 3 * 1_440);
    assert!(
        server.lock().names.is_empty(),
        "doctor must not create the table"
    );
}
