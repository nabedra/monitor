use super::*;

type Catalog = &'static [(&'static str, ColumnType, &'static str)];

pub(super) const CPU: Catalog = &[
    ("user_pct", FLOAT, "pct"),
    ("system_pct", FLOAT, "pct"),
    ("iowait_pct", FLOAT, "pct"),
    ("steal_pct", FLOAT, "pct"),
    ("irq_pct", FLOAT, "pct"),
    ("idle_pct", FLOAT, "pct"),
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

pub(super) fn cpu(root: &Path, rates: &mut Rates, per_core: bool) -> Sample {
    let stat = required(root, "proc/stat")?;
    let load = text(root, "proc/loadavg");
    let mut loads = words(&load).map(|value| value.parse::<f64>().unwrap_or_default());
    let [switches, interrupts] = rates.delta(
        "host",
        [number(keyed(&stat, "ctxt")), number(keyed(&stat, "intr"))],
    );
    let host = row([
        ("load1", loads.next().unwrap_or_default().into()),
        ("load5", loads.next().unwrap_or_default().into()),
        ("load15", loads.next().unwrap_or_default().into()),
        (
            "procs_running",
            integer(number(keyed(&stat, "procs_running")).unwrap_or_default()),
        ),
        (
            "procs_blocked",
            integer(number(keyed(&stat, "procs_blocked")).unwrap_or_default()),
        ),
        ("ctx_switches_s", rates.per_sec(switches).into()),
        ("interrupts_s", rates.per_sec(interrupts).into()),
    ]);
    let mut rows = Vec::new();
    for line in stat.lines() {
        let mut fields = words(line);
        let Some(name) = fields.next().filter(|name| name.starts_with("cpu")) else {
            continue;
        };
        if (name == "cpu") == per_core {
            continue;
        }
        // Guest CPU time is already included in user and nice by the kernel.
        let values = std::array::from_fn(|_| number(fields.next()));
        let [user, nice, system, idle, wait, irq, softirq, steal] = rates.delta(name, values);
        let total = [user, nice, system, idle, wait, irq, softirq, steal]
            .into_iter()
            .map(|value| value as f64)
            .sum::<f64>();
        let mut row = host.clone();
        for (field, value) in [
            ("user_pct", user.saturating_add(nice)),
            ("system_pct", system),
            ("idle_pct", idle),
            ("iowait_pct", wait),
            ("irq_pct", irq.saturating_add(softirq)),
            ("steal_pct", steal),
        ] {
            row.insert(field.to_owned(), pct(value as f64, total).into());
        }
        if per_core {
            entity(&mut row, name);
            row.insert("core".to_owned(), name.into());
        }
        rows.push(row);
    }
    if rows.is_empty() && !per_core {
        rows.push(host);
    }
    Ok(rows)
}

pub(super) fn memory(root: &Path, rates: &mut Rates) -> Sample {
    let meminfo = required(root, "proc/meminfo")?;
    let vmstat = text(root, "proc/vmstat");
    let kib = |key| number(keyed(&meminfo, key));
    let bytes = |key| kib(key).unwrap_or_default().saturating_mul(1024);
    let total = bytes("MemTotal");
    let cached = bytes("Cached")
        .saturating_add(bytes("SReclaimable"))
        .saturating_sub(bytes("Shmem"));
    let buffers = bytes("Buffers");
    let available = kib("MemAvailable")
        .map_or_else(
            || {
                bytes("MemFree")
                    .saturating_add(buffers)
                    .saturating_add(cached)
            },
            |value| value.saturating_mul(1024),
        )
        .min(total);
    let swap_total = bytes("SwapTotal");
    let used = total.saturating_sub(available);
    let [faults] = rates.delta("memory", [number(keyed(&vmstat, "pgmajfault"))]);
    Ok(vec![row([
        ("total_b", integer(total)),
        ("used_b", integer(used)),
        ("available_b", integer(available)),
        ("cached_b", integer(cached)),
        ("buffers_b", integer(buffers)),
        ("used_pct", pct(used as f64, total as f64).into()),
        (
            "swap_used_b",
            integer(swap_total.saturating_sub(bytes("SwapFree"))),
        ),
        ("swap_total_b", integer(swap_total)),
        ("major_faults_s", rates.per_sec(faults).into()),
        (
            "oom_kills",
            integer(number(keyed(&vmstat, "oom_kill")).unwrap_or_default()),
        ),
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
    let stat = text(root, "proc/stat");
    let cpus = cpu_count(&stat);
    let boot_ts = number(keyed(&stat, "btime"))
        .unwrap_or_default()
        .saturating_mul(1_000);
    let uptime = text(root, "proc/uptime");
    let uptime = words(&uptime)
        .next()
        .and_then(|value| value.parse::<f64>().ok())
        .unwrap_or_default();
    let load = text(root, "proc/loadavg");
    let threads = words(&load)
        .nth(3)
        .and_then(|value| value.split_once('/'))
        .and_then(|(_, all)| number(Some(all)));
    let processes = fs::read_dir(root.join("proc"))
        .ok()
        .into_iter()
        .flatten()
        .filter_map(Result::ok)
        .filter(|entry| {
            entry
                .file_name()
                .to_str()
                .and_then(|pid| pid.parse::<u32>().ok())
                .is_some()
        })
        .count();
    let files = text(root, "proc/sys/fs/file-nr");
    let mut handles = words(&files);
    let allocated = number(handles.next()).unwrap_or_default();
    let unused = number(handles.next()).unwrap_or_default();
    let max = number(handles.next()).unwrap_or_default();
    Ok(vec![row([
        ("uptime_s", uptime.into()),
        ("boot_ts", integer(boot_ts)),
        ("os", text(root, "proc/sys/kernel/ostype").trim().into()),
        (
            "kernel",
            text(root, "proc/sys/kernel/osrelease").trim().into(),
        ),
        ("arch", std::env::consts::ARCH.into()),
        ("cpus", integer(cpus as u64)),
        ("procs", integer(processes as u64)),
        ("threads", integer(threads.unwrap_or_default())),
        ("fds_used", integer(allocated.saturating_sub(unused))),
        ("fds_max", integer(max)),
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
