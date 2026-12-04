use crate::daemon::{self, Compiled};
use nabedra_monitor::Result;
use nabedra_monitor::config::{
    self, CredentialBundle, MANAGED_CONFIG, MANAGED_TOKEN, STATE_DIR, Settings,
};
use nabedra_monitor::sink::Client;
use sha2::{Digest, Sha256};
use std::fs::{self, File, OpenOptions};
use std::io;
use std::os::fd::AsRawFd;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::Path;
use std::process::Command;
use std::thread;
use std::time::{Duration, Instant};
use uuid::Uuid;

const SERVICE: &str = "nabedra-monitor.service";
const UNIT_PATH: &str = "/etc/systemd/system/nabedra-monitor.service";
const UNIT_DROPS: &str = "/etc/systemd/system/nabedra-monitor.service.d";
const PROCESS_DROP: &str = "/etc/systemd/system/nabedra-monitor.service.d/process.conf";
const CONFIG_DIR: &str = "/etc/nabedra-monitor";
const BIN_DIR: &str = "/usr/local/lib/nabedra-monitor";
const BIN_PATH: &str = "/usr/local/lib/nabedra-monitor/nabedra-monitor";
const UNIT: &str = include_str!("../deploy/nabedra-monitor.service");
const PROCESS_CAPS: &[u8] = b"[Service]\nCapabilityBoundingSet=CAP_SYS_PTRACE CAP_DAC_READ_SEARCH\nAmbientCapabilities=CAP_SYS_PTRACE CAP_DAC_READ_SEARCH\n";

pub fn assert_available() -> Result<()> {
    if !Path::new("/run/systemd/system").is_dir() {
        return Err("systemd is required for init and service commands. Use nabedra-monitor run --config FILE".into());
    }
    if unsafe { libc::geteuid() } != 0 {
        return Err("this service command requires root".into());
    }
    Ok(())
}

pub fn installed() -> bool {
    Path::new(UNIT_PATH).is_file()
}

pub fn init(compiled: Compiled) -> Result<()> {
    assert_available()?;
    let _lock = config_lock()?;
    if installed() {
        return Err(
            "nabedra-monitor is already installed. Use config apply or uninstall first".into(),
        );
    }

    let mut client = Client::new(&compiled.target)?;
    client.probe_write()?;
    println!("Connected with a writable data token");
    for spec in compiled.specs() {
        client.ensure_table(&spec)?;
        println!("Table     {} is ready", spec.name);
    }

    // Install a root-owned copy that DynamicUser can execute when invoked via cargo install.
    fs::create_dir_all(BIN_DIR)?;
    let executable = std::env::current_exe()?;
    config::atomic_write(Path::new(BIN_PATH), &fs::read(executable)?, 0o755)?;
    store(compiled)?;

    let result = (|| {
        config::atomic_write(Path::new(UNIT_PATH), UNIT.as_bytes(), 0o644)?;
        systemctl(&["daemon-reload"])?;
        systemctl(&["enable", "--now", SERVICE])
    })();
    if let Err(error) = result {
        let _ = systemctl(&["disable", "--now", SERVICE]);
        let _ = remove(Path::new(UNIT_PATH));
        let _ = remove(Path::new(PROCESS_DROP));
        let _ = systemctl(&["daemon-reload"]);
        return Err(error);
    }

    println!("Config    {MANAGED_CONFIG}");
    println!("Token     {MANAGED_TOKEN} (0600)");
    println!("Service   {SERVICE}, enabled and started");
    let started = Instant::now();
    loop {
        if let Ok(state) = daemon::read_state(Path::new(STATE_DIR))
            && state
                .last_write_ms
                .is_some_and(|at| at > daemon::wall_ms() - 10_000)
        {
            println!("Rows sent {}", state.rows_sent);
            break;
        }
        if started.elapsed() >= Duration::from_secs(3) {
            println!("The first rows are sent at the first tick of the configured interval");
            break;
        }
        if !active() {
            return Err(
                "service stopped during installation. Check journalctl -u nabedra-monitor".into(),
            );
        }
        thread::sleep(Duration::from_millis(100));
    }
    Ok(())
}

pub fn config_lock() -> Result<File> {
    if unsafe { libc::geteuid() } != 0 {
        return Err("updating the installed config requires root".into());
    }
    fs::create_dir_all(CONFIG_DIR)?;
    fs::set_permissions(CONFIG_DIR, fs::Permissions::from_mode(0o755))?;
    let lock = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(Path::new(CONFIG_DIR).join(".lock"))?;
    if unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX) } != 0 {
        return Err(io::Error::last_os_error().into());
    }
    Ok(lock)
}

pub fn apply(compiled: Compiled) -> Result<()> {
    let caps_changed = store(compiled)?;
    reload(caps_changed)
}

fn reload(caps_changed: bool) -> Result<()> {
    if installed() {
        if caps_changed {
            systemctl(&["daemon-reload"])?;
        }
        if active() {
            if caps_changed {
                systemctl(&["restart", SERVICE])?;
            } else {
                systemctl(&["reload", SERVICE])?;
            }
        }
    }
    Ok(())
}

fn store(compiled: Compiled) -> Result<bool> {
    let process = compiled
        .settings
        .category("process")
        .is_some_and(|category| category.enabled);
    let target = compiled.target;
    let mut raw = compiled.settings.raw;
    let previous_id = config::load(Path::new(MANAGED_CONFIG))
        .ok()
        .and_then(|current| current.target.credential_id);
    let mut credentials = match fs::read(Path::new(MANAGED_TOKEN)) {
        Ok(data) => serde_json::from_slice::<CredentialBundle>(&data)?,
        Err(error) if error.kind() == io::ErrorKind::NotFound => CredentialBundle::new(),
        Err(error) => return Err(error.into()),
    };
    credentials.retain(|id, _| Some(*id) == previous_id);
    let id = previous_id
        .filter(|id| {
            raw.target.credential_id == Some(*id) && credentials.get(id) == Some(&target.token)
        })
        .unwrap_or_else(Uuid::new_v4);
    let changed = !credentials.contains_key(&id);
    credentials.insert(id, target.token);
    raw.target.url = target.url;
    raw.target.database = target.database;
    raw.target.token = None;
    raw.target.token_file = Some(Path::new(MANAGED_TOKEN).into());
    raw.target.credential_id = Some(id);
    let ca = if let Some(path) = target.ca_file {
        let bytes = fs::read(path)?;
        if bytes.len() > 1024 * 1024 {
            return Err("target CA file exceeds 1 MiB".into());
        }
        let hash = Sha256::digest(&bytes);
        let fingerprint = hash
            .iter()
            .take(16)
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        let installed = Path::new(CONFIG_DIR).join(format!("ca-{fingerprint}.pem"));
        Some((installed, bytes))
    } else {
        None
    };
    raw.target.ca_file = ca.as_ref().map(|(path, _)| path.clone());
    let config_bytes = config::encode(&raw)?;
    let process_changed = process != Path::new(PROCESS_DROP).exists();

    if changed || !Path::new(MANAGED_TOKEN).exists() {
        let data = serde_json::to_vec(&credentials)?;
        if active() {
            let state = Path::new(STATE_DIR);
            let owner = fs::metadata(state)?;
            config::atomic_write_owned(
                &state.join("credentials.json"),
                &data,
                0o600,
                Some((owner.uid(), owner.gid())),
            )?;
        }
        config::atomic_write(Path::new(MANAGED_TOKEN), &data, 0o600)?;
    }
    if let Some((path, bytes)) = ca
        && !path.exists()
    {
        config::atomic_write(&path, &bytes, 0o644)?;
    }
    if process_changed {
        set_process_caps(process)?;
    }
    config::atomic_write(Path::new(MANAGED_CONFIG), &config_bytes, 0o644)?;
    Ok(process_changed)
}

fn set_process_caps(process: bool) -> Result<()> {
    if process {
        fs::create_dir_all(UNIT_DROPS)?;
        Ok(config::atomic_write(
            Path::new(PROCESS_DROP),
            PROCESS_CAPS,
            0o644,
        )?)
    } else {
        remove(Path::new(PROCESS_DROP))
    }
}

/// Write an edited managed config whose token could not be read. The target, the
/// stored credential and the CA copy are kept exactly as they are.
pub fn apply_settings(settings: &Settings) -> Result<()> {
    let process = settings
        .category("process")
        .is_some_and(|category| category.enabled);
    let config_bytes = config::encode(&settings.raw)?;
    let caps_changed = process != Path::new(PROCESS_DROP).exists();
    if caps_changed {
        set_process_caps(process)?;
    }
    config::atomic_write(Path::new(MANAGED_CONFIG), &config_bytes, 0o644)?;
    reload(caps_changed)
}

/// Whether `uninstall` without `--purge` left a config behind for a later `init`.
pub fn preserved_config() -> bool {
    !installed() && Path::new(MANAGED_CONFIG).exists()
}

pub fn stop() -> Result<()> {
    require_install()?;
    systemctl(&["disable", "--now", SERVICE])
}

pub fn start() -> Result<()> {
    require_install()?;
    // After the daemon stopped itself (exit status 78, which the unit does not restart)
    // the unit is failed until the operator starts it again here.
    reset_failed()?;
    systemctl(&["enable", "--now", SERVICE])
}

pub fn uninstall(purge: bool) -> Result<()> {
    assert_available()?;
    if !installed() && purge {
        // A previous uninstall kept the config, credentials and state: remove them now.
        let _lock = config_lock()?;
        purge_data()?;
        println!("Removed the configuration, credentials and state of {SERVICE}");
        return Ok(());
    }
    require_install()?;
    let _lock = config_lock()?;
    stop()?;
    // Otherwise a removed unit that had failed stays listed by "systemctl --failed".
    reset_failed()?;
    remove(Path::new(UNIT_PATH))?;
    remove(Path::new(PROCESS_DROP))?;
    remove(Path::new(BIN_PATH))?;
    for path in [UNIT_DROPS, BIN_DIR] {
        match fs::remove_dir(path) {
            Ok(()) => (),
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::DirectoryNotEmpty
                ) => {}
            Err(error) => return Err(error.into()),
        }
    }
    systemctl(&["daemon-reload"])?;
    if purge {
        purge_data()?;
    }
    println!("Removed {SERVICE}");
    Ok(())
}

fn purge_data() -> Result<()> {
    for directory in [CONFIG_DIR, "/var/lib/private/nabedra-monitor", STATE_DIR] {
        remove_tree(Path::new(directory))?;
    }
    Ok(())
}

fn remove_tree(path: &Path) -> Result<()> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_dir() => fs::remove_dir_all(path)?,
        Ok(_) => fs::remove_file(path)?,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    Ok(())
}

fn remove(path: &Path) -> Result<()> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

fn require_install() -> Result<()> {
    assert_available()?;
    if !installed() {
        return Err("nabedra-monitor is not installed".into());
    }
    Ok(())
}

fn active() -> bool {
    Command::new("systemctl")
        .args(["is-active", "--quiet", SERVICE])
        .status()
        .is_ok_and(|status| status.success())
}

/// Clear the unit's failed state and its start rate limit, if it is failed.
fn reset_failed() -> Result<()> {
    let failed = Command::new("systemctl")
        .args(["is-failed", "--quiet", SERVICE])
        .status()
        .is_ok_and(|status| status.success());
    if failed {
        systemctl(&["reset-failed", SERVICE])?;
    }
    Ok(())
}

fn systemctl(args: &[&str]) -> Result<()> {
    let status = Command::new("systemctl").args(args).status()?;
    if status.success() {
        Ok(())
    } else {
        Err(format!("systemctl {} failed ({status})", args.join(" ")).into())
    }
}
