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
    let actual = row[key].as_f64().unwrap();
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
    metric(&cpu_first[0], "user_pct", 0.0);
    assert_eq!(cores.len(), 2);
    assert_eq!(cores[1]["core"], "cpu1");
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
    metric(&cpu[0], "ctx_switches_s", 30.0);
    metric(&cpu[0], "interrupts_s", 10.0);
    metric(&per_core.sample(later).unwrap()[0], "user_pct", 20.0);
    let memory = memory.sample(later).unwrap();
    metric(&memory[0], "major_faults_s", 10.0);
    metric(&memory[0], "oom_kills", 4.0);
    metric(&pressure.sample(later).unwrap()[0], "cpu_some_pct", 0.0);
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
    metric(&reset[0], "rx_bps", 0.0);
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
    assert_eq!(first[0]["cgroup"], "/tenant/worker");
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
    assert_eq!(child[0]["cgroup"], "/tenant/worker/child");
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
    assert_eq!(legacy[0]["cgroup"], "/task");
    metric(&legacy[0], "cpu_limit_cores", 2.0);
    metric(&legacy[0], "mem_used_b", 512.0);
    metric(&legacy[0], "mem_limit_b", 0.0);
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
    assert_eq!(first[0]["cmd"], "");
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
    metric(&reused[0], "cpu_pct", 0.0);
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
            "collectors":{"process":options}
        }))
        .unwrap();
        let settings = config.settings(Path::new("config.json")).unwrap();
        let process = settings
            .collectors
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
    assert_eq!(values[1]["text"], "");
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
