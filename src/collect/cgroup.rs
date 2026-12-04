use super::{
    devices::{local_path, mounts},
    host::cpu_count,
    *,
};
use std::collections::{BTreeSet, HashMap};

pub(super) const FIELDS: &[(&str, ColumnType, &str)] = &[
    ("path", UTF8, ""),
    ("cpu_usage_pct", FLOAT, "pct"),
    ("cpu_limit_cores", FLOAT, "cores"),
    ("throttled_pct", FLOAT, "pct"),
    ("mem_used_b", INT, "bytes"),
    ("mem_limit_b", INT, "bytes"),
    ("mem_used_pct", FLOAT, "pct"),
    ("oom_events", INT, "events"),
    ("pids", INT, "processes"),
    ("io_read_bps", FLOAT, "bytes_per_s"),
    ("io_write_bps", FLOAT, "bytes_per_s"),
];

pub(super) fn sample(root: &Path, rates: &mut Rates, children: bool) -> Sample {
    let subject = if root != Path::new("/") && root.join("proc/1/cgroup").is_file() {
        "1"
    } else {
        "self"
    };
    let membership = text(root, &format!("proc/{subject}/cgroup"));
    let mountinfo = text(root, &format!("proc/{subject}/mountinfo"));
    let stat = text(root, "proc/stat");
    let cpus = cpu_count(&stat).max(1) as f64;
    let mut groups = HashMap::new();
    let mut unified = None;
    for line in membership.lines() {
        let mut fields = line.splitn(3, ':');
        let (Some(_), Some(controllers), Some(group)) =
            (fields.next(), fields.next(), fields.next())
        else {
            continue;
        };
        if controllers.is_empty() {
            unified = Some(group);
        } else {
            groups.extend(controllers.split(',').map(|controller| (controller, group)));
        }
    }

    let mut legacy = HashMap::new();
    let mut v2 = None;
    for mount in mounts(&mountinfo) {
        if mount.filesystem == "cgroup2"
            && let Some(group) = unified
            && let Some(path) = member_path(root, &mount.root, &mount.target, group)
        {
            v2 = Some((group, path));
        }
        if mount.filesystem == "cgroup" {
            for name in mount.super_options.split(',') {
                if let Some(group) = groups.get(name)
                    && let Some(path) = member_path(root, &mount.root, &mount.target, group)
                {
                    legacy.insert(name, path);
                }
            }
        }
    }

    if let Some((group, path)) = v2.or_else(|| {
        let base = root.join("sys/fs/cgroup");
        let group = unified?;
        (base.join("cgroup.controllers").is_file()).then(|| {
            let path = local_path(&base, group)
                .filter(|path| path.is_dir())
                .unwrap_or(base);
            (group, path)
        })
    }) {
        let children = group_children(children, std::iter::once(&path));
        return Ok(children
            .into_iter()
            .map(|name| {
                let id = group_name(group, &name);
                metrics(&id, read_v2(&path.join(name)), rates, cpus)
            })
            .collect());
    }

    // Older container views may expose controller directories without mountinfo.
    for (controller, group) in &groups {
        if legacy.contains_key(controller) {
            continue;
        }
        let controller_root = root.join("sys/fs/cgroup").join(controller);
        if let Some(path) = local_path(&controller_root, group).filter(|path| path.is_dir()) {
            legacy.insert(controller, path);
        }
    }
    let identity = ["memory", "cpu", "cpuacct", "pids", "blkio"]
        .iter()
        .find_map(|controller| groups.get(controller))
        .copied()
        .unwrap_or("/");
    let children = group_children(children, legacy.values());
    Ok(children
        .into_iter()
        .map(|name| {
            let id = group_name(identity, &name);
            metrics(&id, read_v1(&legacy, &name), rates, cpus)
        })
        .collect())
}

fn member_path(root: &Path, mounted: &str, target: &str, member: &str) -> Option<PathBuf> {
    let base = local_path(root, target)?;
    if member == "/" {
        // A cgroup namespace can expose its root while the mount retains its host scope.
        return Some(base);
    }
    let relative = Path::new(member).strip_prefix(mounted).ok()?;
    let suffix = format!("/{}", relative.to_str()?);
    local_path(&base, &suffix).filter(|path| path.is_dir())
}

fn group_children<'a>(
    children: bool,
    roots: impl Iterator<Item = &'a PathBuf>,
) -> BTreeSet<String> {
    if !children {
        return BTreeSet::from([String::new()]);
    }
    roots
        .filter_map(|path| fs::read_dir(path).ok())
        .flatten()
        .filter_map(Result::ok)
        .filter(|entry| entry.file_type().is_ok_and(|ty| ty.is_dir()))
        .filter_map(|entry| entry.file_name().into_string().ok())
        .collect()
}

fn group_name(parent: &str, child: &str) -> String {
    if child.is_empty() {
        parent.to_owned()
    } else {
        format!("{}/{child}", parent.trim_end_matches('/'))
    }
}

/// What a group's files say. `None` is a value the files do not give: the file cannot be
/// read, or it says "max" (no limit).
#[derive(Default)]
struct Counters {
    usage_ns: Option<u64>,
    throttled_ns: Option<u64>,
    /// The CPU limit in cores; `None` without a limit.
    quota: Option<f64>,
    memory: Option<u64>,
    memory_max: Option<u64>,
    oom: Option<u64>,
    pids: Option<u64>,
    reads: Option<u64>,
    writes: Option<u64>,
}

fn metrics(name: &str, counters: Counters, rates: &mut Rates, cpus: f64) -> Row {
    let [usage, throttled, read, write] = rates.delta(
        name,
        [
            counters.usage_ns,
            counters.throttled_ns,
            counters.reads,
            counters.writes,
        ],
    );
    let capacity = counters.quota.map_or(cpus, |quota| quota.min(cpus));
    let mut row = row([
        ("path", name.into()),
        (
            "cpu_usage_pct",
            known(
                rates
                    .per_sec(usage)
                    .map(|usage| pct(usage, capacity * 1_000_000_000.0)),
            ),
        ),
        ("cpu_limit_cores", known(counters.quota)),
        (
            "throttled_pct",
            known(
                rates
                    .per_sec(throttled)
                    .map(|throttled| pct(throttled, 1_000_000_000.0)),
            ),
        ),
        ("mem_used_b", count(counters.memory)),
        ("mem_limit_b", count(counters.memory_max)),
        (
            "mem_used_pct",
            known(share(
                counters.memory.map(|used| used as f64),
                counters.memory_max.map(|limit| limit as f64),
            )),
        ),
        ("oom_events", count(counters.oom)),
        ("pids", count(counters.pids)),
        ("io_read_bps", known(rates.per_sec(read))),
        ("io_write_bps", known(rates.per_sec(write))),
    ]);
    entity(&mut row, name);
    row
}

/// CPU cores from a quota and a period in microseconds. No quota (`max`, or -1 in v1)
/// is no limit.
fn cores(quota: Option<u64>, period: Option<u64>) -> Option<f64> {
    let (quota, period) = (quota?, period?);
    (quota > 0 && period > 0).then(|| quota as f64 / period as f64)
}

fn read_v2(path: &Path) -> Counters {
    let cpu = text(path, "cpu.stat");
    let max = text(path, "cpu.max");
    let mut limit = words(&max);
    let quota = number(limit.next());
    let period = number(limit.next());
    let memory_events = text(path, "memory.events");
    // An io.stat with no line means no I/O yet; an unreadable one means no io controller.
    let io = read(path, "io.stat");
    let io_total = |prefix: &str| {
        io.as_deref()
            .and_then(|io| sum(words(io).filter_map(|word| number(word.strip_prefix(prefix)))))
    };
    Counters {
        usage_ns: number(keyed(&cpu, "usage_usec")).map(|value| value.saturating_mul(1_000)),
        throttled_ns: number(keyed(&cpu, "throttled_usec"))
            .map(|value| value.saturating_mul(1_000)),
        quota: cores(quota, period),
        memory: read_number(path, "memory.current"),
        memory_max: read_number(path, "memory.max"),
        oom: number(keyed(&memory_events, "oom")),
        pids: read_number(path, "pids.current"),
        reads: io_total("rbytes="),
        writes: io_total("wbytes="),
    }
}

fn read_v1(paths: &HashMap<&str, PathBuf>, name: &str) -> Counters {
    let read = |controller, file| {
        paths
            .get(controller)
            .and_then(|path| super::read(&path.join(name), file))
    };
    let value = |controller, file| number(read(controller, file).as_deref().map(str::trim));
    let cpu = read("cpu", "cpu.stat").unwrap_or_default();
    let memory_max = value("memory", "memory.limit_in_bytes");
    let oom = read("memory", "memory.oom_control").unwrap_or_default();
    let io = read("blkio", "blkio.throttle.io_service_bytes_recursive")
        .filter(|io| !io.is_empty())
        .or_else(|| read("blkio", "blkio.throttle.io_service_bytes").filter(|io| !io.is_empty()))
        .or_else(|| read("blkio", "blkio.io_service_bytes_recursive"));
    let total = |operation| {
        sum(io.as_deref()?.lines().filter_map(|line| {
            let mut values = words(line).skip(1);
            if values.next()? != operation {
                return None;
            }
            number(values.next())
        }))
    };
    Counters {
        usage_ns: value("cpuacct", "cpuacct.usage"),
        throttled_ns: number(keyed(&cpu, "throttled_time")),
        quota: cores(
            value("cpu", "cpu.cfs_quota_us"),
            value("cpu", "cpu.cfs_period_us"),
        ),
        memory: value("memory", "memory.usage_in_bytes"),
        // v1 represents an unlimited controller with a page-aligned LONG_MAX sentinel.
        memory_max: memory_max.filter(|bytes| *bytes < (i64::MAX as u64) / 2),
        oom: number(keyed(&oom, "oom_kill")),
        pids: value("pids", "pids.current"),
        reads: total("Read"),
        writes: total("Write"),
    }
}

fn read_number(root: &Path, file: &str) -> Option<u64> {
    number(read(root, file).as_deref().map(str::trim))
}

fn sum(mut values: impl Iterator<Item = u64>) -> Option<u64> {
    values.try_fold(0_u64, |total, value| total.checked_add(value))
}
