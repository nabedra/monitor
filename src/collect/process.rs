use super::{host::cpu_count, *};
use std::io::Read;

pub(super) const FIELDS: &[(&str, ColumnType, &str)] = &[
    ("pid", INT, ""),
    ("name", UTF8, ""),
    ("cmd", UTF8, ""),
    ("cpu_pct", FLOAT, "pct"),
    ("rss_b", INT, "bytes"),
    ("threads", INT, "threads"),
    ("fds", INT, "fds"),
    ("read_bps", FLOAT, "bytes_per_s"),
    ("write_bps", FLOAT, "bytes_per_s"),
    ("uptime_s", FLOAT, "s"),
];

const MAX_ROWS: usize = 1_024;
const MAX_PROCESSES: usize = 65_536;
const MAX_CMD: u64 = 4_096;

#[derive(Clone, Copy)]
enum Sort {
    Cpu,
    Memory,
}

pub(super) struct Options {
    top: usize,
    sort: Sort,
    matches: Option<Vec<String>>,
}

impl Options {
    pub(super) fn parse(config: &Row) -> Result<Self, String> {
        let matches = match config.get("match") {
            Some(Value::String(pattern)) if !pattern.is_empty() && !pattern.contains('\0') => {
                Some(vec![pattern.clone()])
            }
            _ => string_list(config, "match")?,
        };
        let top = if let Some(value) = config.get("top") {
            value
                .as_u64()
                .filter(|value| (1..=MAX_ROWS as u64).contains(value))
                .ok_or_else(|| format!("process top must be between 1 and {MAX_ROWS}"))?
                as usize
        } else if matches.is_some() {
            MAX_ROWS
        } else {
            10
        };
        let sort = match config.get("by") {
            None => Sort::Cpu,
            Some(Value::String(value)) if value == "cpu" => Sort::Cpu,
            Some(Value::String(value)) if value == "memory" || value == "rss" => Sort::Memory,
            _ => return Err("process by must be cpu or memory".to_owned()),
        };
        Ok(Self { top, sort, matches })
    }
}

/// One process. `None` is a value that could not be read: `io` and `fd` of another user's
/// process need privileges, and a rate needs a previous sample of the same process.
struct Process {
    path: PathBuf,
    pid: u32,
    id: String,
    name: String,
    start_ticks: u64,
    threads: Option<u64>,
    rss: Option<u64>,
    cpu_pct: Option<f64>,
    read_bps: Option<f64>,
    write_bps: Option<f64>,
}

pub(super) fn sample(root: &Path, rates: &mut Rates, options: &Options) -> Sample {
    let proc = root.join("proc");
    let entries = fs::read_dir(&proc).map_err(|error| format!("cannot list proc: {error}"))?;
    let uptime = text(&proc, "uptime");
    let uptime = words(&uptime)
        .next()
        .and_then(|value| value.parse::<f64>().ok());
    let cpus = cpu_count(&text(&proc, "stat")).max(1) as f64;
    let (ticks, page_size) = clock_and_pages();
    let mut processes = Vec::new();
    let pids = entries.filter_map(Result::ok).filter_map(|entry| {
        let pid = entry.file_name().to_str()?.parse::<u32>().ok()?;
        Some((pid, entry.path()))
    });
    for (pid, path) in pids.take(MAX_PROCESSES) {
        let stat = text(&path, "stat");
        let Some((_, command)) = stat.split_once('(') else {
            continue;
        };
        let Some((name, stat)) = command.rsplit_once(')') else {
            continue;
        };
        if options
            .matches
            .as_ref()
            .is_some_and(|matches| !matches.iter().any(|pattern| glob(pattern, name)))
        {
            continue;
        }
        let mut stat = words(stat).skip(11);
        let (Some(user), Some(system)) = (number(stat.next()), number(stat.next())) else {
            continue;
        };
        let threads = number(stat.nth(4));
        let Some(start_ticks) = number(stat.nth(1)) else {
            continue;
        };
        let rss = number(stat.nth(1)).map(|pages| pages.saturating_mul(page_size));
        let id = format!("{pid}:{start_ticks}");
        let io = text(&path, "io");
        let [usage, reads, writes] = rates.delta(
            &id,
            [
                user.checked_add(system),
                number(keyed(&io, "read_bytes")),
                number(keyed(&io, "write_bytes")),
            ],
        );
        processes.push(Process {
            path,
            pid,
            id,
            name: name.to_owned(),
            start_ticks,
            threads,
            rss,
            cpu_pct: rates.per_sec(usage).map(|usage| pct(usage, ticks * cpus)),
            read_bps: rates.per_sec(reads),
            write_bps: rates.per_sec(writes),
        });
    }
    // An unknown value ranks below every known one.
    let cpu = |process: &Process| process.cpu_pct.unwrap_or(-1.0);
    let order = |a: &Process, b: &Process| {
        let by = match options.sort {
            Sort::Cpu => cpu(b).total_cmp(&cpu(a)).then_with(|| b.rss.cmp(&a.rss)),
            Sort::Memory => b.rss.cmp(&a.rss).then_with(|| cpu(b).total_cmp(&cpu(a))),
        };
        by.then_with(|| a.pid.cmp(&b.pid))
    };
    if processes.len() > options.top {
        processes.select_nth_unstable_by(options.top, order);
        processes.truncate(options.top);
    }
    processes.sort_unstable_by(order);
    Ok(processes
        .into_iter()
        .map(|process| {
            let fds = fs::read_dir(process.path.join("fd"))
                .ok()
                .map(|entries| entries.filter_map(Result::ok).count() as u64);
            let cmd = command_line(&process.path);
            let mut row = row([
                ("pid", integer(process.pid.into())),
                ("name", process.name.into()),
                ("cmd", known(cmd)),
                ("cpu_pct", known(process.cpu_pct)),
                ("rss_b", count(process.rss)),
                ("threads", count(process.threads)),
                ("fds", count(fds)),
                ("read_bps", known(process.read_bps)),
                ("write_bps", known(process.write_bps)),
                (
                    "uptime_s",
                    known(
                        uptime
                            .map(|uptime| (uptime - (process.start_ticks as f64 / ticks)).max(0.0)),
                    ),
                ),
            ]);
            entity(&mut row, &process.id);
            row
        })
        .collect())
}

/// The command line, empty for a kernel thread, or `None` when it cannot be read.
fn command_line(path: &Path) -> Option<String> {
    let mut command = Vec::new();
    fs::File::open(path.join("cmdline"))
        .and_then(|file| file.take(MAX_CMD).read_to_end(&mut command))
        .ok()?;
    while command.last() == Some(&0) {
        command.pop();
    }
    for byte in &mut command {
        if *byte == 0 {
            *byte = b' ';
        }
    }
    Some(String::from_utf8_lossy(&command).into_owned())
}

#[cfg(target_os = "linux")]
fn clock_and_pages() -> (f64, u64) {
    // Both constants are valid sysconf parameters and return process-independent values.
    let ticks = unsafe { libc::sysconf(libc::_SC_CLK_TCK) };
    let pages = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    (
        if ticks > 0 { ticks as f64 } else { 100.0 },
        if pages > 0 { pages as u64 } else { 4096 },
    )
}

#[cfg(not(target_os = "linux"))]
fn clock_and_pages() -> (f64, u64) {
    (100.0, 4096)
}
