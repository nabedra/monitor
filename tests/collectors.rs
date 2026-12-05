#![cfg(target_os = "linux")]

use nabedra_monitor::collect::{Collector, fields};
use nabedra_monitor::config::Config;
use serde_json::{Map, Value, json};
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::thread;
use std::time::{Duration, Instant};

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("monitor-fixture-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&path).unwrap();
        copy_tree(
            &Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/proc"),
            &path.join("proc"),
        );
        let fixture = Self(path);
        fixture.write("sys/dev/block/259:1/partition", "1\n");
        fs::create_dir(fixture.0.join("data set")).unwrap();
        fixture
    }

    fn write(&self, path: &str, data: impl AsRef<[u8]>) {
        let path = self.0.join(path);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, data).unwrap();
    }

    fn collector(&self, name: &str, options: Value) -> Collector {
        Collector::new(name, options.as_object().unwrap(), &self.0).unwrap()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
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

fn metric(row: &Map<String, Value>, key: &str, expected: f64) {
    let actual = row
        .get(key)
        .and_then(Value::as_f64)
        .unwrap_or_else(|| panic!("{key} is missing from {row:?}"));
    assert!(
        (actual - expected).abs() < 0.00001,
        "{key}: got {actual}, want {expected}"
    );
}

#[test]
fn host_collectors_report_kernel_counters_and_interval_deltas() {
    let fixture = Fixture::new();
    let now = Instant::now();
    let mut cpu = fixture.collector("cpu", json!({}));
    let mut per_core = fixture.collector("cpu", json!({"per_core":true}));
    let mut memory = fixture.collector("memory", json!({}));
    let mut pressure = fixture.collector("pressure", json!({}));
    let mut system = fixture.collector("system", json!({}));
    let mut disk = fixture.collector("disk", json!({}));
    let mut fs = fixture.collector("fs", json!({}));
    let mut net = fixture.collector("net", json!({"include":["eth*"]}));
    let mut tcp = fixture.collector("tcp", json!({}));

    let cpu_first = cpu.sample(now).unwrap();
    let cores = per_core.sample(now).unwrap();
    let mem_first = memory.sample(now).unwrap();
    let psi = pressure.sample(now).unwrap();
    let sys = system.sample(now).unwrap();
    let disks = disk.sample(now).unwrap();
    let mounts = fs.sample(now).unwrap();
    let interfaces = net.sample(now).unwrap();
    let sockets = tcp.sample(now).unwrap();

    assert_eq!(cpu_first.len(), 1);
    metric(&cpu_first[0], "load1", 0.25);
    // A rate has no previous sample yet: it is empty, not zero.
    for key in ["user_pct", "used_pct", "ctx_switches_s"] {
        assert!(cpu_first[0].get(key).is_none_or(Value::is_null), "{key}");
    }
    // per_core adds the whole-host row to the two core rows.
    assert_eq!(cores.len(), 3);
    assert_eq!(
        cores.iter().filter(|row| !row.contains_key("core")).count(),
        1
    );
    assert!(
        cores
            .iter()
            .any(|row| row.get("core").is_some_and(|core| core == "cpu1"))
    );
    metric(&mem_first[0], "used_b", 6_144_000.0);
    metric(&mem_first[0], "used_pct", 60.0);
    metric(&mem_first[0], "cached_b", 1_228_800.0);
    metric(&mem_first[0], "swap_used_b", 512_000.0);
    metric(&mem_first[0], "oom_kills", 2.0);
    metric(&psi[0], "cpu_some_pct", 2.1);
    metric(&psi[0], "io_full_pct", 0.15);
    metric(&psi[0], "mem_full_pct", 0.2);
    assert_eq!(sys[0]["os"], "Linux");
    metric(&sys[0], "boot_ts", 1_760_000_000_000.0);
    metric(&sys[0], "uptime_s", 100.5);
    metric(&sys[0], "cpus", 2.0);
    metric(&sys[0], "threads", 120.0);
    metric(&sys[0], "fds_used", 2000.0);
    assert_eq!(disks.len(), 1);
    assert_eq!(disks[0]["device"], "nvme0n1");
    assert_eq!(mounts.len(), 2);
    assert_eq!(mounts[1]["mount"], "/data set");
    assert_eq!(mounts[1]["readonly"], true);
    assert!(mounts[1]["total_b"].as_i64().unwrap() > 0);
    assert_eq!(interfaces.len(), 1);
    assert_eq!(interfaces[0]["interface"], "eth0");
    assert_eq!(sockets[0]["established"], 1);
    assert_eq!(sockets[0]["time_wait"], 1);
    assert_eq!(sockets[0]["listen"], 1);
    assert_eq!(sockets[0]["close_wait"], 1);

    fixture.write("proc/stat", "cpu 120 0 60 920 20 10 5 0 0 0\ncpu0 60 0 30 460 10 5 3 0\ncpu1 60 0 30 460 10 5 2 0\nintr 40\nctxt 160\n");
    fixture.write("proc/vmstat", "pgmajfault 220\noom_kill 4\n");
    fixture.write(
        "proc/diskstats",
        "259 0 nvme0n1 110 0 400 320 520 0 1400 2040 3 1500 2200\n",
    );
    fixture.write(
        "proc/net/dev",
        "header\nheader\neth0: 1600 130 2 6 0 0 0 0 3200 280 3 8 0 0 0 0\n",
    );
    fixture.write(
        "proc/net/snmp",
        "Tcp: ActiveOpens RetransSegs OutRsts\nTcp: 108 34 14\n",
    );
    fs::remove_file(fixture.0.join("proc/pressure/cpu")).unwrap();
    let later = now + Duration::from_secs(2);
    let cpu = cpu.sample(later).unwrap();
    metric(&cpu[0], "user_pct", 20.0);
    metric(&cpu[0], "system_pct", 10.0);
    metric(&cpu[0], "idle_pct", 70.0);
    metric(&cpu[0], "used_pct", 30.0);
    metric(&cpu[0], "ctx_switches_s", 30.0);
    metric(&cpu[0], "interrupts_s", 10.0);
    let cores = per_core.sample(later).unwrap();
    assert_eq!(cores.len(), 3);
    for row in &cores {
        metric(row, "user_pct", 20.0);
    }
    let memory = memory.sample(later).unwrap();
    metric(&memory[0], "major_faults_s", 10.0);
    metric(&memory[0], "oom_kills", 4.0);
    // Its file is gone: the metric is unreadable, which is empty and not zero.
    let psi = pressure.sample(later).unwrap();
    assert!(psi[0].get("cpu_some_pct").is_none_or(Value::is_null));
    metric(&psi[0], "io_full_pct", 0.15);
    let disk = disk.sample(later).unwrap();
    metric(&disk[0], "reads_s", 5.0);
    metric(&disk[0], "read_bps", 51200.0);
    metric(&disk[0], "write_bps", 102400.0);
    metric(&disk[0], "await_ms", 2.0);
    metric(&disk[0], "util_pct", 25.0);
    metric(&disk[0], "queue_depth", 3.0);
    let interface = net.sample(later).unwrap();
    metric(&interface[0], "rx_bps", 300.0);
    metric(&interface[0], "tx_pps", 40.0);
    metric(&interface[0], "rx_drops_s", 1.0);
    let sockets = tcp.sample(later).unwrap();
    metric(&sockets[0], "active_opens_s", 4.0);
    metric(&sockets[0], "retrans_s", 2.0);
    metric(&sockets[0], "resets_s", 1.0);

    fixture.write(
        "proc/1/net/dev",
        "header\nheader\neth0: 300 30 1 4 0 0 0 0 200 20 1 6 0 0 0 0\n",
    );
    let reset = net.sample(later + Duration::from_secs(2)).unwrap();
    // The counters went backwards: no negative or spiked rate, either a zero or empty.
    assert!(
        reset[0]
            .get("rx_bps")
            .is_none_or(|rate| rate.is_null() || rate.as_f64() == Some(0.0)),
        "{:?}",
        reset[0]
    );
}

#[test]
fn cgroup_mount_root_and_v1_fallback_report_the_current_scope() {
    let fixture = Fixture::new();
    let group = "sys/fs/cgroup/worker";
    for (name, value) in [
        ("cpu.max", "50000 100000\n"),
        ("cpu.stat", "usage_usec 1000\nthrottled_usec 500\n"),
        ("memory.current", "256\n"),
        ("memory.max", "1024\n"),
        ("memory.events", "oom 2\noom_kill 1\n"),
        ("pids.current", "3\n"),
        ("io.stat", "8:0 rbytes=500 wbytes=200\n"),
        ("child/memory.current", "128\n"),
    ] {
        fixture.write(&format!("{group}/{name}"), value);
    }
    let now = Instant::now();
    let mut collector = fixture.collector("cgroup", json!({}));
    let first = collector.sample(now).unwrap();
    assert_eq!(first[0]["path"], "/tenant/worker");
    metric(&first[0], "cpu_limit_cores", 0.5);
    metric(&first[0], "mem_used_pct", 25.0);
    metric(&first[0], "oom_events", 2.0);
    metric(&first[0], "pids", 3.0);
    fixture.write(
        &format!("{group}/cpu.stat"),
        "usage_usec 501000\nthrottled_usec 200500\n",
    );
    fixture.write(&format!("{group}/io.stat"), "8:0 rbytes=1000 wbytes=800\n");
    let later = now + Duration::from_secs(2);
    let v2 = collector.sample(later).unwrap();
    metric(&v2[0], "cpu_usage_pct", 50.0);
    metric(&v2[0], "throttled_pct", 10.0);
    metric(&v2[0], "io_read_bps", 250.0);
    metric(&v2[0], "io_write_bps", 300.0);
    let child = fixture
        .collector("cgroup", json!({"children":true}))
        .sample(later)
        .unwrap();
    assert_eq!(child.len(), 1);
    assert_eq!(child[0]["path"], "/tenant/worker/child");
    metric(&child[0], "mem_used_b", 128.0);

    fixture.write(
        "proc/self/cgroup",
        "4:cpu,cpuacct:/task\n3:memory:/task\n2:blkio:/task\n1:pids:/task\n",
    );
    fixture.write(
        "proc/self/mountinfo",
        concat!(
            "1 0 0:27 /task /sys/cpu rw - cgroup cgroup rw,cpu,cpuacct\n",
            "2 0 0:28 / /sys/mem rw - cgroup cgroup rw,memory\n",
            "3 0 0:29 / /sys/io rw - cgroup cgroup rw,blkio\n",
            "4 0 0:30 / /sys/pids rw - cgroup cgroup rw,pids\n",
        ),
    );
    for (name, value) in [
        ("cpu/cpuacct.usage", "1000\n"),
        ("cpu/cpu.stat", "nr_periods 100\nthrottled_time 500\n"),
        ("cpu/cpu.cfs_quota_us", "200000\n"),
        ("cpu/cpu.cfs_period_us", "100000\n"),
        ("mem/task/memory.usage_in_bytes", "512\n"),
        ("mem/task/memory.limit_in_bytes", "9223372036854771712\n"),
        (
            "mem/task/memory.oom_control",
            "oom_kill_disable 0\nunder_oom 0\noom_kill 3\n",
        ),
        (
            "io/task/blkio.throttle.io_service_bytes",
            "8:0 Read 501\n8:0 Write 2001\nTotal 2502\n",
        ),
        ("pids/task/pids.current", "4\n"),
    ] {
        fixture.write(&format!("sys/{name}"), value);
    }
    let legacy = collector.sample(later + Duration::from_secs(2)).unwrap();
    assert_eq!(legacy[0]["path"], "/task");
    metric(&legacy[0], "cpu_limit_cores", 2.0);
    metric(&legacy[0], "mem_used_b", 512.0);
    // The v1 "no limit" sentinel is no limit: there is no number to report, and not a zero.
    assert!(legacy[0].get("mem_limit_b").is_none_or(Value::is_null));
    metric(&legacy[0], "oom_events", 3.0);
    metric(&legacy[0], "pids", 4.0);
}

#[test]
fn process_ranking_handles_parentheses_permissions_and_recycled_pid() {
    let fixture = Fixture::new();
    let stat = |pid, name, ticks, seen, rss| {
        format!("{pid} ({name}) S 1 1 1 0 0 0 0 0 0 0 {ticks} 0 0 0 20 0 2 0 {seen} 999 {rss}\n")
    };
    fixture.write("proc/100/stat", stat(100, "worker) api", 10, 1000, 100));
    fixture.write("proc/100/cmdline", b"worker\0--mode=api\0");
    fixture.write("proc/100/io", "read_bytes: 500\nwrite_bytes: 1000\n");
    fixture.write("proc/100/fd/0", "");
    fixture.write("proc/101/stat", stat(101, "worker task", 10, 2000, 200));
    fixture.write("proc/102/stat", stat(102, "db", 10, 1000, 300));
    let now = Instant::now();
    let mut process = fixture.collector("process", json!({"match":["worker*"],"top":1}));
    let first = process.sample(now).unwrap();
    assert_eq!(first[0]["pid"], 101);
    // No cmdline file and a first reading of the CPU: both are empty, not "" and 0.
    assert!(first[0].get("cmd").is_none_or(Value::is_null));
    assert!(first[0].get("cpu_pct").is_none_or(Value::is_null));
    fixture.write("proc/100/stat", stat(100, "worker) api", 110, 1000, 100));
    fixture.write("proc/100/io", "read_bytes: 1500\nwrite_bytes: 3000\n");
    let next = now + Duration::from_secs(2);
    let sample = process.sample(next).unwrap();
    assert_eq!(sample[0]["pid"], 100);
    assert_eq!(sample[0]["name"], "worker) api");
    assert_eq!(sample[0]["cmd"], "worker --mode=api");
    metric(&sample[0], "cpu_pct", 25.0);
    metric(&sample[0], "threads", 2.0);
    metric(&sample[0], "fds", 1.0);
    metric(&sample[0], "read_bps", 500.0);
    metric(&sample[0], "write_bps", 1000.0);
    metric(&sample[0], "uptime_s", 90.5);

    let mut selected = fixture.collector("process", json!({"match":"worker) api"}));
    selected.sample(next).unwrap();
    fixture.write("proc/100/stat", stat(100, "worker) api", 200, 3000, 100));
    let reused = selected.sample(next + Duration::from_secs(2)).unwrap();
    assert_eq!(reused[0]["__entity"], "100:3000");
    // A recycled pid is a new process: it has no previous reading.
    assert!(reused[0].get("cpu_pct").is_none_or(Value::is_null));
}

#[test]
fn configured_process_matches_only_use_a_ranking_limit_when_requested() {
    let fixture = Fixture::new();
    for pid in 1..=15 {
        let name = if pid <= 13 { "worker" } else { "database" };
        fixture.write(
            &format!("proc/{pid}/stat"),
            format!("{pid} ({name}) S 1 1 1 0 0 0 0 0 0 0 10 0 0 0 20 0 2 0 1000 999 {pid}\n"),
        );
    }
    for (options, count) in [
        (json!({"match":"worker"}), 13),
        (json!({"match":["worker"],"top":3}), 3),
        (json!({}), 10),
    ] {
        let config: Config = serde_json::from_value(json!({
            "target":{"url":"http://127.0.0.1:9","token":"fixture"},
            "collect":{"process":options}
        }))
        .unwrap();
        let settings = config.settings(Path::new("config.json")).unwrap();
        let process = settings
            .categories
            .iter()
            .find(|source| source.name == "process")
            .unwrap();
        let rows = Collector::new("process", &process.options, &fixture.0)
            .unwrap()
            .sample(Instant::now())
            .unwrap();
        assert_eq!(rows.len(), count);
        if process.options.contains_key("match") {
            assert!(rows.iter().all(|row| row["name"] == "worker"));
        }
    }
}

#[test]
fn checks_report_local_http_tcp_and_deadline() {
    let http = TcpListener::bind("127.0.0.1:0").unwrap();
    let http_address = http.local_addr().unwrap();
    let tcp = TcpListener::bind("127.0.0.1:0").unwrap();
    let tcp_address = tcp.local_addr().unwrap();
    let server = thread::spawn(move || {
        let (connection, _) = http.accept().unwrap();
        let mut reader = BufReader::new(connection);
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        assert!(line.starts_with("GET /ready?token=testing HTTP/1.1"));
        loop {
            line.clear();
            if reader.read_line(&mut line).unwrap() == 0 || line == "\r\n" {
                break;
            }
        }
        reader.get_mut().write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
        tcp.accept().unwrap();
    });
    let options = json!({"targets":[
        {"name":"ready","url":format!("http://{http_address}/ready?token=testing")},
        {"name":"listen","tcp":tcp_address.to_string()},
    ]});
    let mut checks = Collector::new("check", options.as_object().unwrap(), Path::new("/")).unwrap();
    let rows = checks.sample(Instant::now()).unwrap();
    assert_eq!(rows[0]["up"], false);
    assert_eq!(rows[0]["status"], 503);
    assert!(rows[0]["target"].as_str().unwrap().ends_with("/ready"));
    assert_eq!(rows[1]["up"], true);
    assert_eq!(rows[1]["kind"], "tcp");
    server.join().unwrap();

    let stalled = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = stalled.local_addr().unwrap();
    let options =
        json!({"timeout":"50ms", "targets":[{"name":"stall","url":format!("http://{address}")}]});
    let mut checks = Collector::new("check", options.as_object().unwrap(), Path::new("/")).unwrap();
    let start = Instant::now();
    let rows = checks.sample(start).unwrap();
    assert!(start.elapsed() < Duration::from_secs(1));
    assert_eq!(rows[0]["error"], "probe timed out");
    let options = json!({"targets":[{"name":"invalid","url":"https://user:secret@example.com/"}]});
    let error = fields("check", options.as_object().unwrap()).unwrap_err();
    assert!(!error.contains("secret"));
}

#[test]
fn exec_types_rows_and_kills_descendants_on_timeout_and_success() {
    let fixture = Fixture::new();
    let mut exec = fixture.collector("exec", json!({
        "command":["/bin/sh","-c","printf '%s\\n' '{\"depth\":3,\"busy\":12.5,\"ok\":true,\"text\":\"a b\"}' 'depth=4 busy=10 ok=false'"],
        "columns":{"depth":"int64","busy":"float64","ok":"bool","text":"utf8"},
    }));
    let values = exec.sample(Instant::now()).unwrap();
    assert_eq!(values.len(), 2);
    assert_eq!(values[0]["text"], "a b");
    assert_eq!(values[0]["depth"], 3);
    metric(&values[0], "busy", 12.5);
    assert!(
        values[1].get("text").is_none_or(Value::is_null),
        "a column the line lacks is empty"
    );
    assert_eq!(values[1]["ok"], false);

    for exit in ["sleep 2", "exit 0"] {
        let marker = fixture.0.join("descendant");
        let command = format!(
            "(sleep .3; touch '{}') & printf 'depth=1\\n'; {exit}",
            marker.display()
        );
        let mut exec = fixture.collector(
            "exec",
            json!({
                "command":["/bin/sh","-c",command], "columns":{"depth":"int64"}, "timeout":"100ms"
            }),
        );
        let start = Instant::now();
        let result = exec.sample(start);
        assert!(start.elapsed() < Duration::from_secs(1));
        if exit == "exit 0" {
            assert_eq!(result.unwrap()[0]["depth"], 1);
        } else {
            assert_eq!(result.unwrap_err(), "exec command timed out");
        }
        thread::sleep(Duration::from_millis(350));
        assert!(!marker.exists());
    }
    let mut noisy = fixture.collector(
        "exec",
        json!({
            "command":["/bin/sh","-c","head -c 70000 /dev/zero"], "columns":{"depth":"int64"},
        }),
    );
    assert_eq!(
        noisy.sample(Instant::now()).unwrap_err(),
        "exec output exceeds 65536 bytes"
    );
}

// ---------------------------------------------------------------------------------------
// Samples become rows: one row per category per entity, with only that category's columns.
// ---------------------------------------------------------------------------------------

mod rows {
    use super::*;
    use nabedra_monitor::config;
    use nabedra_monitor::model::{Row, Stamp, TablePlan};
    use std::collections::{BTreeMap, BTreeSet};

    const FIXED: &[&str] = &["id", "ts", "host", "category"];

    fn settings(patch: Value) -> config::Settings {
        let mut value = json!({
            "target": {"url": "http://127.0.0.1:9", "token": "t"},
            "preset": "minimal", "host": "rows-host", "cloud_labels": false,
            "collect": {
                "cpu": {"per_core": true}, "memory": true, "pressure": true, "system": true,
                "fs": true, "disk": true, "net": {"include": ["eth*"]}
            }
        });
        value
            .as_object_mut()
            .unwrap()
            .extend(patch.as_object().unwrap().clone());
        let config = config::parse("monitor.json", &value.to_string()).unwrap();
        config.settings(Path::new("monitor.json")).unwrap()
    }

    /// Sample every enabled category from the fixture and build its rows.
    fn rows(
        fixture: &Fixture,
        settings: &config::Settings,
        name: Option<&str>,
        labels: &BTreeMap<String, String>,
    ) -> Vec<(String, Map<String, Value>)> {
        let stamp = Stamp {
            ts: 1_760_000_123_456,
            host: "rows-host",
            name,
            labels,
        };
        let mut ordinal = 7;
        let mut output = Vec::new();
        // Every collector is sampled twice, with CPU time passing in between, so that the
        // rates have a previous sample: the rows are built from the second.
        let mut collectors: Vec<_> = settings
            .categories
            .iter()
            .filter(|category| category.enabled)
            .map(|category| {
                let collector =
                    Collector::new(category.name, &category.options, &fixture.0).unwrap();
                (category, collector)
            })
            .collect();
        let now = Instant::now();
        for (_, collector) in &mut collectors {
            collector.sample(now).unwrap();
        }
        fixture.write(
            "proc/stat",
            "cpu 120 0 60 920 20 10 5 0 0 0\ncpu0 60 0 30 460 10 5 3 0\ncpu1 60 0 30 460 10 5 2 0\n\
             intr 40\nctxt 160\nbtime 1760000000\nprocesses 28\nprocs_running 2\nprocs_blocked 1\n",
        );
        for (category, collector) in &mut collectors {
            let plan: &TablePlan = settings
                .tables
                .iter()
                .find(|plan| plan.name == category.table)
                .unwrap();
            let samples = collector.sample(now + Duration::from_secs(2)).unwrap();
            for values in samples {
                output.push((
                    category.name.to_owned(),
                    plan.row(category.name, &stamp, ordinal, &values),
                ));
                ordinal += 1;
            }
        }
        output
    }

    fn count(rows: &[(String, Map<String, Value>)], category: &str) -> usize {
        rows.iter().filter(|(name, _)| name == category).count()
    }

    #[test]
    fn one_row_per_category_per_entity_with_fixed_columns_and_only_its_own_metrics() {
        let fixture = Fixture::new();
        let settings = settings(json!({"labels": {"team": "core"}}));
        let rows = rows(
            &fixture,
            &settings,
            None,
            &BTreeMap::from([("team".into(), "core".into())]),
        );
        // cpu per core: the host row and two core rows. fs: two mounts. disk and net: one
        // device each.
        for (category, expected) in [
            ("cpu", 3),
            ("memory", 1),
            ("pressure", 1),
            ("system", 1),
            ("fs", 2),
            ("disk", 1),
            ("net", 1),
        ] {
            assert_eq!(count(&rows, category), expected, "{category}");
        }
        let schema = settings.tables[0].spec().schema;
        let mut ids = BTreeSet::new();
        for (category, row) in &rows {
            for fixed in FIXED {
                assert!(row.contains_key(*fixed), "{category} row lacks {fixed}");
            }
            assert_eq!(row["category"], category.as_str());
            assert_eq!(row["host"], "rows-host");
            assert_eq!(row["ts"], 1_760_000_123_456_i64);
            assert_eq!(row["team"], "core");
            assert!(
                !row.contains_key("name"),
                "name is omitted when it is not configured"
            );
            assert!(
                ids.insert(row["id"].as_str().unwrap().to_owned()),
                "ids are unique"
            );
            for (column, value) in row {
                assert!(!value.is_null(), "{column} is null, omit it instead");
                let ty = &schema[column];
                let fits = match ty.as_str() {
                    "utf8" => value.is_string(),
                    "int64" => value.is_i64(),
                    "float64" => value.is_f64(),
                    "bool" => value.is_boolean(),
                    _ => false,
                };
                assert!(fits, "{column} is {ty} but the row has {value}");
                assert!(
                    FIXED.contains(&column.as_str())
                        || column == "team"
                        || column.starts_with(&format!("{category}_")),
                    "a {category} row carries {column}"
                );
            }
        }
        let id = rows[0].1["id"].as_str().unwrap();
        assert!(id.starts_with("1760000123456-"), "{id}");
        assert!(id.ends_with("-7"), "{id}");
        // The category's identity and a few values arrive under their column names.
        let cpu: Vec<_> = rows.iter().filter(|(c, _)| c == "cpu").collect();
        let cores: Vec<_> = cpu
            .iter()
            .filter(|(_, row)| row.contains_key("cpu_core"))
            .collect();
        assert_eq!(cores.len(), 2);
        assert_eq!(cores[1].1["cpu_core"], "cpu1");
        let host: Vec<_> = cpu
            .iter()
            .filter(|(_, row)| !row.contains_key("cpu_core"))
            .collect();
        assert_eq!(host.len(), 1, "one whole-host row");
        assert!(host[0].1["cpu_load1"].is_f64());
        assert!(!cores[0].1.contains_key("cpu_load1"));
        assert!(cpu[0].1["cpu_used_pct"].is_f64());
        let fs: Vec<_> = rows.iter().filter(|(c, _)| c == "fs").collect();
        assert_eq!(fs[1].1["fs_mount"], "/data set");
        assert!(
            rows.iter().find(|(c, _)| c == "memory").unwrap().1["memory_used_pct"]
                .as_f64()
                .unwrap()
                > 59.9
        );
    }

    #[test]
    fn name_is_written_only_when_configured_and_rename_applies_to_fixed_and_metric_columns() {
        let fixture = Fixture::new();
        let settings = settings(json!({
            "name": "api-eu-1", "labels": {"team": "core"},
            "rename": {"ts": "at", "id": "row_id", "host": "node", "name": "monitor_name",
                       "cpu_user_pct": "cpu_usage", "team": "squad", "memory_used_pct": "mem_pct"}
        }));
        let rows = rows(
            &fixture,
            &settings,
            Some("api-eu-1"),
            &BTreeMap::from([("team".into(), "core".into())]),
        );
        for (category, row) in &rows {
            assert_eq!(row["monitor_name"], "api-eu-1");
            assert_eq!(row["squad"], "core");
            assert_eq!(row["node"], "rows-host");
            assert_eq!(row["at"], 1_760_000_123_456_i64);
            assert!(row["row_id"].is_string());
            for old in ["ts", "id", "host", "name", "team"] {
                assert!(!row.contains_key(old), "{category} row still has {old}");
            }
            assert_eq!(
                row["category"],
                category.as_str(),
                "category was not renamed"
            );
        }
        let cpu = &rows.iter().find(|(c, _)| c == "cpu").unwrap().1;
        assert!(cpu["cpu_usage"].is_f64());
        assert!(!cpu.contains_key("cpu_user_pct"));
        assert!(rows.iter().find(|(c, _)| c == "memory").unwrap().1["mem_pct"].is_f64());
    }

    #[test]
    fn a_label_the_host_lacks_and_a_metric_the_sample_lacks_are_left_out_without_nulls() {
        let settings = settings(json!({"cloud_labels": true}));
        let plan = &settings.tables[0];
        let spec = plan.spec();
        // The cloud label columns exist in the table, nullable.
        for label in ["instance_id", "cloud_region", "cloud_zone", "instance_type"] {
            assert_eq!(spec.schema[label], "utf8");
            assert!(!spec.required.contains(label));
        }
        let none = BTreeMap::new();
        let stamp = Stamp {
            ts: 5,
            host: "h",
            name: None,
            labels: &none,
        };
        // A host with no cloud metadata sends no label at all.
        let empty = plan.row("cpu", &stamp, 0, &Row::new());
        assert!(
            ["instance_id", "cloud_region", "cloud_zone", "instance_type"]
                .iter()
                .all(|l| !empty.contains_key(*l))
        );
        // The metrics the collector could not read are left out, not filled.
        assert!(!empty.keys().any(|c| c.starts_with("cpu_")), "{empty:?}");
        assert!(empty.values().all(|value| !value.is_null()));
        for fixed in ["id", "ts", "host", "category"] {
            assert!(empty.contains_key(fixed), "{fixed}");
        }
        // With a value the label is sent.
        let labels = BTreeMap::from([("cloud_region".to_owned(), "eu-west-1".to_owned())]);
        let stamp = Stamp {
            ts: 5,
            host: "h",
            name: None,
            labels: &labels,
        };
        let row = plan.row("memory", &stamp, 1, &Row::new());
        assert_eq!(row["cloud_region"], "eu-west-1");
        assert!(!row.contains_key("instance_id"));
        // A value of the wrong type is not sent: the metric is left out.
        let mut wrong = Row::new();
        wrong.insert("used_pct".into(), json!("many"));
        assert!(
            !plan
                .row("memory", &stamp, 2, &wrong)
                .contains_key("memory_used_pct")
        );
    }

    #[test]
    fn cgroup_rows_use_the_path_column() {
        let fixture = Fixture::new();
        fixture.write("sys/fs/cgroup/worker/memory.current", "256\n");
        fixture.write("sys/fs/cgroup/worker/memory.max", "1024\n");
        let settings = settings(
            json!({"collect": {"cgroup": true, "cpu": false, "memory": false,
            "pressure": false, "system": false, "fs": false, "disk": false, "net": false}}),
        );
        let rows = rows(&fixture, &settings, None, &BTreeMap::new());
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].1["cgroup_path"], "/tenant/worker");
        assert!(!rows[0].1.contains_key("cgroup_cgroup"));
        assert!(settings.tables[0].spec().schema.contains_key("cgroup_path"));
    }
}
