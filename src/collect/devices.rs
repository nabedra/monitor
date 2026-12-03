use super::*;
use std::io::{BufRead, BufReader};

type Catalog = &'static [(&'static str, ColumnType, &'static str)];

pub(super) const DISK: Catalog = &[
    ("device", UTF8, ""),
    ("reads_s", FLOAT, "per_s"),
    ("writes_s", FLOAT, "per_s"),
    ("read_bps", FLOAT, "bytes_per_s"),
    ("write_bps", FLOAT, "bytes_per_s"),
    ("await_ms", FLOAT, "ms"),
    ("util_pct", FLOAT, "pct"),
    ("queue_depth", INT, "requests"),
];

pub(super) const FS: Catalog = &[
    ("mount", UTF8, ""),
    ("fstype", UTF8, ""),
    ("total_b", INT, "bytes"),
    ("used_b", INT, "bytes"),
    ("free_b", INT, "bytes"),
    ("used_pct", FLOAT, "pct"),
    ("inodes_used_pct", FLOAT, "pct"),
    ("readonly", BOOL, ""),
];

pub(super) const NET: Catalog = &[
    ("interface", UTF8, ""),
    ("rx_bps", FLOAT, "bytes_per_s"),
    ("tx_bps", FLOAT, "bytes_per_s"),
    ("rx_pps", FLOAT, "per_s"),
    ("tx_pps", FLOAT, "per_s"),
    ("rx_errors_s", FLOAT, "per_s"),
    ("tx_errors_s", FLOAT, "per_s"),
    ("rx_drops_s", FLOAT, "per_s"),
    ("tx_drops_s", FLOAT, "per_s"),
];

pub(super) const TCP: Catalog = &[
    ("established", INT, "connections"),
    ("time_wait", INT, "connections"),
    ("close_wait", INT, "connections"),
    ("listen", INT, "sockets"),
    ("retrans_s", FLOAT, "per_s"),
    ("resets_s", FLOAT, "per_s"),
    ("active_opens_s", FLOAT, "per_s"),
];

pub(super) fn disk(root: &Path, rates: &mut Rates, filter: &Filter) -> Sample {
    let input = required(root, "proc/diskstats")?;
    let mut rows = Vec::new();
    for line in input.lines() {
        let mut words = words(line);
        let (Some(major), Some(minor), Some(device)) = (words.next(), words.next(), words.next())
        else {
            continue;
        };
        if !filter.matches(device)
            || (filter.include.is_none()
                && (device.starts_with("loop") || device.starts_with("ram")))
            || root
                .join(format!("sys/dev/block/{major}:{minor}/partition"))
                .is_file()
        {
            continue;
        }
        let [
            reads,
            _,
            sectors_read,
            read_time,
            writes,
            _,
            sectors_written,
            write_time,
            inflight,
            busy,
        ] = std::array::from_fn(|_| number(words.next()));
        let id = format!("{major}:{minor}:{device}");
        let [
            reads,
            writes,
            sectors_read,
            sectors_written,
            read_time,
            write_time,
            busy,
        ] = rates.delta(
            &id,
            [
                reads,
                writes,
                sectors_read,
                sectors_written,
                read_time,
                write_time,
                busy,
            ],
        );
        let mut row = row([
            ("device", device.into()),
            ("reads_s", rates.per_sec(reads).into()),
            ("writes_s", rates.per_sec(writes).into()),
            // Linux diskstats always counts 512-byte sectors.
            ("read_bps", (rates.per_sec(sectors_read) * 512.0).into()),
            ("write_bps", (rates.per_sec(sectors_written) * 512.0).into()),
            (
                "await_ms",
                divide(
                    (read_time as f64) + (write_time as f64),
                    (reads as f64) + (writes as f64),
                )
                .into(),
            ),
            ("util_pct", pct(rates.per_sec(busy), 1_000.0).into()),
            ("queue_depth", integer(inflight.unwrap_or_default())),
        ]);
        entity(&mut row, device);
        rows.push(row);
    }
    Ok(rows)
}

pub(super) fn net(root: &Path, rates: &mut Rates, filter: &Filter) -> Sample {
    let input = required(&network_proc(root), "dev")?;
    let mut rows = Vec::new();
    for line in input.lines().skip(2) {
        let Some((name, values)) = line.rsplit_once(':') else {
            continue;
        };
        let name = name.trim();
        if !filter.matches(name) {
            continue;
        }
        let mut values = words(values);
        let [
            rx_bytes,
            rx_packets,
            rx_errors,
            rx_drops,
            _,
            _,
            _,
            _,
            tx_bytes,
            tx_packets,
            tx_errors,
            tx_drops,
        ] = std::array::from_fn(|_| number(values.next()));
        let [
            rx_bytes,
            rx_packets,
            rx_errors,
            rx_drops,
            tx_bytes,
            tx_packets,
            tx_errors,
            tx_drops,
        ] = rates.delta(
            name,
            [
                rx_bytes, rx_packets, rx_errors, rx_drops, tx_bytes, tx_packets, tx_errors,
                tx_drops,
            ],
        );
        let mut row = row([
            ("interface", name.into()),
            ("rx_bps", rates.per_sec(rx_bytes).into()),
            ("tx_bps", rates.per_sec(tx_bytes).into()),
            ("rx_pps", rates.per_sec(rx_packets).into()),
            ("tx_pps", rates.per_sec(tx_packets).into()),
            ("rx_errors_s", rates.per_sec(rx_errors).into()),
            ("tx_errors_s", rates.per_sec(tx_errors).into()),
            ("rx_drops_s", rates.per_sec(rx_drops).into()),
            ("tx_drops_s", rates.per_sec(tx_drops).into()),
        ]);
        entity(&mut row, name);
        rows.push(row);
    }
    Ok(rows)
}

pub(super) fn tcp(root: &Path, rates: &mut Rates) -> Sample {
    let root = network_proc(root);
    let snmp = text(&root, "snmp");
    let mut tcp = snmp.lines().filter_map(|line| line.strip_prefix("Tcp:"));
    let fields = words(tcp.next().unwrap_or_default())
        .zip(words(tcp.next().unwrap_or_default()))
        .collect::<HashMap<_, _>>();
    let field = |key| number(fields.get(key).copied());
    let [retrans, resets, opens] = rates.delta(
        "tcp",
        [field("RetransSegs"), field("OutRsts"), field("ActiveOpens")],
    );
    let mut states = [0; 4];
    let mut observed = false;
    for file in ["tcp", "tcp6"] {
        if let Ok(input) = fs::File::open(root.join(file)) {
            observed = true;
            let mut reader = BufReader::new(input);
            let mut line = String::new();
            let _ = reader.read_line(&mut line);
            loop {
                line.clear();
                if !matches!(reader.read_line(&mut line), Ok(n) if n > 0) {
                    break;
                }
                let index = match words(&line).nth(3) {
                    Some("01") => 0,
                    Some("06") => 1,
                    Some("08") => 2,
                    Some("0A") => 3,
                    _ => continue,
                };
                states[index] += 1;
            }
        }
    }
    if !observed {
        let sockstat = text(&root, "sockstat");
        states[0] = field("CurrEstab").unwrap_or_default();
        states[1] = sockstat
            .lines()
            .find_map(|line| {
                let mut words = words(line.strip_prefix("TCP:")?);
                words.find(|word| *word == "tw")?;
                number(words.next())
            })
            .unwrap_or_default();
    }
    Ok(vec![row([
        ("established", integer(states[0])),
        ("time_wait", integer(states[1])),
        ("close_wait", integer(states[2])),
        ("listen", integer(states[3])),
        ("retrans_s", rates.per_sec(retrans).into()),
        ("resets_s", rates.per_sec(resets).into()),
        ("active_opens_s", rates.per_sec(opens).into()),
    ])])
}

pub(super) struct Mount<'a> {
    pub root: String,
    pub target: String,
    pub filesystem: &'a str,
    pub options: &'a str,
    pub super_options: &'a str,
}

pub(super) fn mounts(input: &str) -> impl Iterator<Item = Mount<'_>> {
    input.lines().filter_map(|line| {
        let (mount, filesystem) = line.split_once(" - ")?;
        let mut mount = words(mount).skip(3);
        let mut filesystem = words(filesystem);
        let root = unescape_mount(mount.next()?);
        let target = unescape_mount(mount.next()?);
        let options = mount.next()?;
        let fstype = filesystem.next()?;
        filesystem.next()?;
        Some(Mount {
            root,
            target,
            filesystem: fstype,
            options,
            super_options: filesystem.next()?,
        })
    })
}

fn unescape_mount(field: &str) -> String {
    let mut bytes = field.bytes().peekable();
    let mut output = Vec::with_capacity(field.len());
    while let Some(byte) = bytes.next() {
        if byte == b'\\' {
            let digits = bytes.clone().take(3).collect::<Vec<_>>();
            if digits.len() == 3 && digits.iter().all(|digit| (b'0'..=b'7').contains(digit)) {
                let value =
                    ((digits[0] - b'0') << 6) | ((digits[1] - b'0') << 3) | (digits[2] - b'0');
                output.push(value);
                bytes.nth(2);
                continue;
            }
        }
        output.push(byte);
    }
    String::from_utf8_lossy(&output).into_owned()
}

pub(super) fn filesystems(root: &Path, filter: &Filter) -> Sample {
    let host_mount = root != Path::new("/") && root.join("proc/1/mountinfo").is_file();
    let (mount_source, mount_root) = if host_mount {
        let host_root = root.join("proc/1/root");
        (
            "proc/1/mountinfo",
            if host_root.is_dir() {
                host_root
            } else {
                root.to_path_buf()
            },
        )
    } else {
        ("proc/self/mountinfo", root.to_path_buf())
    };
    let mountinfo = required(root, mount_source)?;
    let mut visible = std::collections::BTreeMap::new();
    for mount in mounts(&mountinfo) {
        visible.insert(mount.target.clone(), mount);
    }
    let mut rows = Vec::new();
    for (name, mount) in visible {
        if !filter.matches(&name)
            || (filter.include.is_none()
                && name != "/"
                && (matches!(
                    mount.filesystem,
                    "proc"
                        | "sysfs"
                        | "cgroup"
                        | "cgroup2"
                        | "devpts"
                        | "mqueue"
                        | "hugetlbfs"
                        | "autofs"
                        | "tracefs"
                        | "debugfs"
                        | "securityfs"
                        | "configfs"
                        | "fusectl"
                        | "pstore"
                        | "bpf"
                        | "nsfs"
                        | "rpc_pipefs"
                        | "binfmt_misc"
                        | "efivarfs"
                        | "tmpfs"
                        | "devtmpfs"
                        | "ramfs"
                        | "squashfs"
                )))
        {
            continue;
        }
        let Some(path) = local_path(&mount_root, &name) else {
            continue;
        };
        let mut row = row([
            ("mount", name.as_str().into()),
            ("fstype", mount.filesystem.into()),
            (
                "readonly",
                mount.options.split(',').any(|flag| flag == "ro").into(),
            ),
        ]);
        entity(&mut row, &name);
        stat_filesystem(&path, &mut row);
        rows.push(row);
    }
    Ok(rows)
}

pub(super) fn local_path(root: &Path, absolute: &str) -> Option<PathBuf> {
    let path = Path::new(absolute.strip_prefix('/')?);
    path.components()
        .all(|part| matches!(part, std::path::Component::Normal(_)))
        .then(|| root.join(path))
}

#[cfg(target_os = "linux")]
fn stat_filesystem(path: &Path, row: &mut Row) {
    use std::{ffi::CString, mem::MaybeUninit, os::unix::ffi::OsStrExt};
    let Ok(path) = CString::new(path.as_os_str().as_bytes()) else {
        return;
    };
    let mut stat = MaybeUninit::uninit();
    // Both pointers are valid for the duration of statvfs, which initializes stat on success.
    if unsafe { libc::statvfs(path.as_ptr(), stat.as_mut_ptr()) } != 0 {
        return;
    }
    let stat = unsafe { stat.assume_init() };
    let total = stat.f_blocks.saturating_mul(stat.f_frsize);
    let free = stat.f_bavail.saturating_mul(stat.f_frsize);
    let used = stat
        .f_blocks
        .saturating_sub(stat.f_bfree)
        .saturating_mul(stat.f_frsize);
    let inodes_used = stat.f_files.saturating_sub(stat.f_ffree);
    row.extend(super::row([
        ("total_b", integer(total)),
        ("used_b", integer(used)),
        ("free_b", integer(free)),
        (
            "used_pct",
            pct(used as f64, (used as f64) + (free as f64)).into(),
        ),
        (
            "inodes_used_pct",
            pct(inodes_used as f64, stat.f_files as f64).into(),
        ),
    ]));
}

#[cfg(not(target_os = "linux"))]
fn stat_filesystem(_: &Path, _: &mut Row) {}
