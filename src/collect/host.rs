use super::*;

type Catalog = &'static [(&'static str, ColumnType, &'static str)];

pub(super) const CPU: Catalog = &[
    ("user_pct", FLOAT, "pct"),
    ("system_pct", FLOAT, "pct"),
    ("iowait_pct", FLOAT, "pct"),
    ("steal_pct", FLOAT, "pct"),
    ("irq_pct", FLOAT, "pct"),
    ("idle_pct", FLOAT, "pct"),
    ("used_pct", FLOAT, "pct"),
    ("load1", FLOAT, ""),
    ("load5", FLOAT, ""),
    ("load15", FLOAT, ""),
    ("procs_running", INT, "processes"),
    ("procs_blocked", INT, "processes"),
    ("ctx_switches_s", FLOAT, "per_s"),
    ("interrupts_s", FLOAT, "per_s"),
];

pub(super) const MEMORY: Catalog = &[
    ("total_b", INT, "bytes"),
    ("used_b", INT, "bytes"),
    ("available_b", INT, "bytes"),
    ("cached_b", INT, "bytes"),
    ("buffers_b", INT, "bytes"),
    ("used_pct", FLOAT, "pct"),
    ("swap_used_b", INT, "bytes"),
    ("swap_total_b", INT, "bytes"),
    ("major_faults_s", FLOAT, "per_s"),
    ("oom_kills", INT, "kills"),
];

pub(super) const PRESSURE: Catalog = &[
    ("cpu_some_pct", FLOAT, "pct"),
    ("io_some_pct", FLOAT, "pct"),
    ("io_full_pct", FLOAT, "pct"),
    ("mem_some_pct", FLOAT, "pct"),
    ("mem_full_pct", FLOAT, "pct"),
];

pub(super) const SYSTEM: Catalog = &[
    ("uptime_s", FLOAT, "s"),
    ("boot_ts", INT, "unix_ms"),
    ("os", UTF8, ""),
    ("kernel", UTF8, ""),
    ("arch", UTF8, ""),
    ("cpus", INT, "cores"),
    ("procs", INT, "processes"),
    ("threads", INT, "threads"),
    ("fds_used", INT, "fds"),
    ("fds_max", INT, "fds"),
    ("agent_version", UTF8, ""),
];

/// cpu metrics that describe the whole host. With `per_core` they are written on the
/// whole-host row only, and are empty on the per-core rows.
pub(super) const HOST_ONLY: &[&str] = &[
    "load1",
    "load5",
    "load15",
    "procs_running",
    "procs_blocked",
    "ctx_switches_s",
    "interrupts_s",
];

/// One row for the whole host and, with `per_core`, one more per core with `core` set.
pub(super) fn cpu(root: &Path, rates: &mut Rates, per_core: bool) -> Sample {
    let stat = required(root, "proc/stat")?;
    let load = read(root, "proc/loadavg").unwrap_or_default();
    let mut loads = words(&load).map(|value| value.parse::<f64>().ok().filter(|v| v.is_finite()));
    let [switches, interrupts] = rates.delta(
        "host",
        [number(keyed(&stat, "ctxt")), number(keyed(&stat, "intr"))],
    );
    let mut host = row([
        ("load1", known(loads.next().flatten())),
        ("load5", known(loads.next().flatten())),
        ("load15", known(loads.next().flatten())),
        (
            "procs_running",
            count(number(keyed(&stat, "procs_running"))),
        ),
        (
            "procs_blocked",
            count(number(keyed(&stat, "procs_blocked"))),
        ),
        ("ctx_switches_s", known(rates.per_sec(switches))),
        ("interrupts_s", known(rates.per_sec(interrupts))),
    ]);
    let mut cores = Vec::new();
    for line in stat.lines() {
        let mut fields = words(line);
        let Some(name) = fields.next().filter(|name| name.starts_with("cpu")) else {
            continue;
        };
        let whole = name == "cpu";
        if !whole && !per_core {
            continue;
        }
        // Guest CPU time is already included in user and nice by the kernel.
        let values = std::array::from_fn(|_| number(fields.next()));
        let times = cpu_times(rates.delta(name, values));
        if whole {
            host.extend(times);
        } else {
            let mut row = times;
            entity(&mut row, name);
            row.insert("core".to_owned(), name.into());
            cores.push(row);
        }
    }
    let mut rows = vec![host];
    rows.extend(cores);
    Ok(rows)
}

/// The share of each kind of CPU time in one interval. Every share is unknown before
/// the first interval (no previous sample); a kind the kernel does not report is unknown
/// on its own. Counters that did not move give shares of 0.
fn cpu_times(deltas: [Option<u64>; 8]) -> Row {
    let [user, nice, system, idle, wait, irq, softirq, steal] = deltas;
    let total = deltas.iter().any(Option::is_some).then(|| {
        deltas
            .iter()
            .flatten()
            .map(|value| *value as f64)
            .sum::<f64>()
    });
    let add = |a: Option<u64>, b: Option<u64>| match (a, b) {
        (Some(a), Some(b)) => Some(a.saturating_add(b)),
        (Some(value), None) | (None, Some(value)) => Some(value),
        (None, None) => None,
    };
    let of_total = |value: Option<u64>| {
        known(
            value
                .zip(total)
                .map(|(value, total)| pct(value as f64, total)),
        )
    };
    // Equals 100 - idle_pct once time was counted.
    let used = idle
        .zip(total)
        .map(|(idle, total)| pct(total - idle as f64, total));
    row([
        ("user_pct", of_total(add(user, nice))),
        ("system_pct", of_total(system)),
        ("idle_pct", of_total(idle)),
        ("iowait_pct", of_total(wait)),
        ("irq_pct", of_total(add(irq, softirq))),
        ("steal_pct", of_total(steal)),
        ("used_pct", known(used)),
    ])
}

pub(super) fn memory(root: &Path, rates: &mut Rates) -> Sample {
    let meminfo = required(root, "proc/meminfo")?;
    let vmstat = read(root, "proc/vmstat").unwrap_or_default();
    let bytes = |key| number(keyed(&meminfo, key)).map(|kib| kib.saturating_mul(1024));
    let total = bytes("MemTotal");
    // Kernels without SReclaimable or Shmem count neither in Cached.
    let cached = bytes("Cached").map(|cached| {
        cached
            .saturating_add(bytes("SReclaimable").unwrap_or_default())
            .saturating_sub(bytes("Shmem").unwrap_or_default())
    });
    let buffers = bytes("Buffers");
    let available = bytes("MemAvailable")
        .or_else(|| {
            Some(
                bytes("MemFree")?
                    .saturating_add(buffers.unwrap_or_default())
                    .saturating_add(cached.unwrap_or_default()),
            )
        })
        .map(|available| total.map_or(available, |total| available.min(total)));
    let used = total
        .zip(available)
        .map(|(total, available)| total.saturating_sub(available));
    let swap_total = bytes("SwapTotal");
    let swap_used = swap_total
        .zip(bytes("SwapFree"))
        .map(|(total, free)| total.saturating_sub(free));
    let [faults] = rates.delta("memory", [number(keyed(&vmstat, "pgmajfault"))]);
    Ok(vec![row([
        ("total_b", count(total)),
        ("used_b", count(used)),
        ("available_b", count(available)),
        ("cached_b", count(cached)),
        ("buffers_b", count(buffers)),
        (
            "used_pct",
            known(share(
                used.map(|used| used as f64),
                total.map(|total| total as f64),
            )),
        ),
        ("swap_used_b", count(swap_used)),
        ("swap_total_b", count(swap_total)),
        ("major_faults_s", known(rates.per_sec(faults))),
        // Linux reports oom_kill since 4.13.
        ("oom_kills", count(number(keyed(&vmstat, "oom_kill")))),
    ])])
}

pub(super) fn pressure(root: &Path) -> Sample {
    let mut row = Row::new();
    for (resource, totals) in [
        ("cpu", &[("some", "cpu_some_pct")][..]),
        (
            "io",
            &[("some", "io_some_pct"), ("full", "io_full_pct")][..],
        ),
        (
            "memory",
            &[("some", "mem_some_pct"), ("full", "mem_full_pct")][..],
        ),
    ] {
        // Absent before Linux 4.20, or when the kernel runs without PSI: then empty.
        let input = text(root, &format!("proc/pressure/{resource}"));
        for &(kind, field) in totals {
            let avg = input.lines().find_map(|line| {
                let mut values = words(line);
                if values.next()? != kind {
                    return None;
                }
                values
                    .find_map(|word| word.strip_prefix("avg10="))?
                    .parse::<f64>()
                    .ok()
            });
            if let Some(avg) = avg.filter(|average| average.is_finite()) {
                row.insert(field.to_owned(), avg.clamp(0.0, 100.0).into());
            }
        }
    }
    Ok(vec![row])
}

pub(super) fn system(root: &Path) -> Sample {
    let stat = read(root, "proc/stat").unwrap_or_default();
    let cpus = Some(cpu_count(&stat) as u64).filter(|cpus| *cpus > 0);
    let boot_ts = number(keyed(&stat, "btime")).map(|seconds| seconds.saturating_mul(1_000));
    let uptime = read(root, "proc/uptime").unwrap_or_default();
    let uptime = words(&uptime)
        .next()
        .and_then(|value| value.parse::<f64>().ok())
        .filter(|value| value.is_finite());
    let load = read(root, "proc/loadavg").unwrap_or_default();
    let threads = words(&load)
        .nth(3)
        .and_then(|value| value.split_once('/'))
        .and_then(|(_, all)| number(Some(all)));
    let processes = fs::read_dir(root.join("proc")).ok().map(|entries| {
        entries
            .filter_map(Result::ok)
            .filter(|entry| {
                entry
                    .file_name()
                    .to_str()
                    .and_then(|pid| pid.parse::<u32>().ok())
                    .is_some()
            })
            .count() as u64
    });
    let files = read(root, "proc/sys/fs/file-nr").unwrap_or_default();
    let mut handles = words(&files);
    let allocated = number(handles.next());
    let unused = number(handles.next());
    let max = number(handles.next());
    let line = |file| {
        read(root, file)
            .map(|text| text.trim().to_owned())
            .filter(|text| !text.is_empty())
    };
    Ok(vec![row([
        ("uptime_s", known(uptime)),
        ("boot_ts", count(boot_ts)),
        ("os", known(line("proc/sys/kernel/ostype"))),
        ("kernel", known(line("proc/sys/kernel/osrelease"))),
        ("arch", std::env::consts::ARCH.into()),
        ("cpus", count(cpus)),
        ("procs", count(processes)),
        ("threads", count(threads)),
        (
            "fds_used",
            count(
                allocated
                    .zip(unused)
                    .map(|(allocated, unused)| allocated.saturating_sub(unused)),
            ),
        ),
        ("fds_max", count(max)),
        ("agent_version", env!("CARGO_PKG_VERSION").into()),
    ])])
}

pub(super) fn cpu_count(stat: &str) -> usize {
    stat.lines()
        .filter(|line| {
            words(line)
                .next()
                .and_then(|name| name.strip_prefix("cpu"))
                .is_some_and(|suffix| suffix.parse::<u32>().is_ok())
        })
        .count()
}
