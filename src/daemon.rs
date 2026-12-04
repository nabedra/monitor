use nabedra_monitor::Result;
use nabedra_monitor::collect::Collector;
use nabedra_monitor::config::{self, Config, STATE_DIR, Settings, TargetConfig, TargetSpec};
use nabedra_monitor::model::{Row, Stamp};
use nabedra_monitor::sink::{
    Batch, Buffer, Client, DropNote, Dropped, Interrupted, Permanent, SchemaRace, Sink, TableSpec,
};
use serde::Serialize;
use serde_json::{Value, json};
use signal_hook::{
    consts::signal::{SIGHUP, SIGINT, SIGTERM},
    flag,
};
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io;
use std::os::fd::AsRawFd;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, SyncSender};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use uuid::Uuid;

/// Room for a wake-up and a stop: the sampler keeps at most one wake-up queued.
const QUEUE_LIMIT: usize = 4;
/// After a stop request is seen, until when the sender starts new writes of buffered
/// rows. A table that still needs ensuring is not ensured.
const STOP_FLUSH: Duration = Duration::from_secs(3);
/// After a stop request is seen, the process exits by then at the latest, even with a
/// write still waiting for its reply. Every sampled row is in the buffer by then: that
/// write's request is in it too, and is sent again, with the same ID and body, at the
/// next start.
const STOP_LIMIT: Duration = Duration::from_secs(5);
/// How often the state file is brought up to date, by a thread that does nothing else.
const PUBLISH_EVERY: Duration = Duration::from_secs(1);
/// Why rows were dropped when the config's `buffer.epoch` changed.
const CLEARED: &str = "the buffer was cleared because buffer.epoch changed (target --drop-buffer)";
/// Why sampled rows were dropped without reaching the buffer.
const UNBUFFERED: &str = "the disk buffer failed while sampled rows were being written to it";
const MAX_START_OFFSET: Duration = Duration::from_secs(60);
/// Categories whose first sample has no rate history to prime.
const UNPRIMED: &[&str] = &["check", "exec"];

/// A validated config with its resolved target, labels and host name.
pub struct Compiled {
    pub settings: Settings,
    pub target: TargetConfig,
    pub labels: BTreeMap<String, String>,
    pub host: String,
}

impl Compiled {
    pub fn new(config: Config, path: &Path) -> Result<Self> {
        Self::with_cloud(config, path, &Cloud::default())
    }

    pub fn from_local_host(config: Config, path: &Path) -> Result<Self> {
        let cloud = if config.cloud_labels() || config.host() == "auto" {
            cloud_metadata(&source_root())
        } else {
            Cloud::default()
        };
        Self::with_cloud(config, path, &cloud)
    }

    fn with_cloud(config: Config, path: &Path, cloud: &Cloud) -> Result<Self> {
        let settings = config.settings(path)?;
        let target = settings.raw.target_config(path)?;
        let mut labels = if settings.raw.cloud_labels() {
            cloud.labels.clone()
        } else {
            BTreeMap::new()
        };
        labels.extend(settings.raw.labels.clone());
        let host = if settings.raw.host() == "auto" {
            cloud.host.clone().unwrap_or_else(hostname)
        } else {
            settings.raw.host().to_owned()
        };
        Ok(Self {
            settings,
            target,
            labels,
            host,
        })
    }

    pub fn specs(&self) -> Vec<TableSpec> {
        self.settings
            .tables
            .iter()
            .map(|plan| plan.spec())
            .collect()
    }
}

#[derive(Clone, Default, PartialEq, Eq, Serialize, serde::Deserialize)]
pub struct State {
    pub target: String,
    #[serde(default)]
    pub database: Option<String>,
    pub last_write_ms: Option<i64>,
    pub rows_sent: u64,
    pub rows_dropped: u64,
    pub buffered_rows: u64,
    pub buffered_bytes: u64,
    pub errors: u64,
    pub last_error: Option<String>,
    pub send_ms: u64,
    pub updated_ms: i64,
    #[serde(default)]
    sampler_dropped: u64,
    #[serde(default)]
    pub buffer_epoch: Option<Uuid>,
    /// Why the daemon stopped itself, set just before it exits with [`HALT_EXIT`].
    /// Absent while it runs normally; cleared when it starts again. Anything but a
    /// string in a hand-edited or damaged state file reads as absent.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "text_or_absent"
    )]
    pub halted: Option<String>,
    /// The most recent time rows were counted in `rows_dropped`: why, how many and when.
    /// Kept across successful writes and restarts; replaced by the next drop. Anything
    /// else in a hand-edited or damaged state file reads as absent.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "drop_or_absent"
    )]
    pub last_drop: Option<DropNote>,
}

fn drop_or_absent<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<DropNote>, D::Error> {
    let value = <Value as serde::Deserialize>::deserialize(deserializer)?;
    Ok(serde_json::from_value(value).ok())
}

fn text_or_absent<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<String>, D::Error> {
    Ok(
        match <Value as serde::Deserialize>::deserialize(deserializer)? {
            Value::String(text) => Some(text),
            _ => None,
        },
    )
}

type SharedState = Arc<Mutex<State>>;

/// Exit status of a daemon that stopped because retrying cannot fix the error (sysexits
/// `EX_CONFIG`). The service must not restart it automatically.
pub const HALT_EXIT: u8 = 78;

/// How long one class of permanent error must persist, with no successful write in
/// between, before the daemon stops.
const HALT_AFTER: Duration = Duration::from_secs(10 * 60);

/// [`HALT_AFTER`], which tests of debug builds may shorten with
/// `NABEDRA_MONITOR_TEST_HALT_AFTER_MS`. Release builds never read the variable.
fn halt_after() -> Duration {
    #[cfg(debug_assertions)]
    if let Some(millis) = std::env::var("NABEDRA_MONITOR_TEST_HALT_AFTER_MS")
        .ok()
        .and_then(|value| value.parse().ok())
    {
        return Duration::from_millis(millis);
    }
    HALT_AFTER
}

/// The daemon stopped itself; the message says why and what to do.
#[derive(Debug)]
struct Halted(String);

impl std::fmt::Display for Halted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Halted {}

/// The permanent error that has persisted since `since` with no successful write.
struct Persisting {
    class: Permanent,
    since: Instant,
}

/// What the sampler tells the sender. Rows do not travel here: the sampler queues them in
/// the disk buffer itself.
enum Message {
    /// Rows were buffered or the target changed: look again.
    Wake,
    /// Stop, writing buffered rows until this instant.
    Stop(Instant),
}

/// What the sender needs from a config: where to write, which tables the config writes
/// to, and what to tell the operator if the target keeps rejecting the token.
struct SenderConfig {
    target: TargetConfig,
    tables: Vec<String>,
    token_advice: String,
}

impl SenderConfig {
    fn new(compiled: &Compiled, path: &Path) -> Self {
        // The tables enabled categories write to, and `target.table`, which the config
        // names even while every category that would write to it is off.
        let mut tables: Vec<String> = compiled
            .settings
            .tables
            .iter()
            .map(|plan| plan.name.clone())
            .collect();
        tables.push(compiled.settings.raw.table().to_owned());
        Self {
            target: compiled.target.clone(),
            tables,
            token_advice: token_advice(&compiled.settings.raw.target, path),
        }
    }
}

/// What to do about a rejected token, for the way this config gives it. Names the key or
/// the environment variable to change, never a token or a file path from the config.
fn token_advice(target: &TargetSpec, path: &Path) -> String {
    // The installed service keeps its token in a root-owned credential file.
    if target.credential_id.is_some() {
        return "Set a valid token with `nabedra-monitor target --token TOKEN` as root, then \
                start the monitor again."
            .into();
    }
    if target.token_file.is_some() {
        return "Put a valid token in the file that \"target.token_file\" names, then start the \
                monitor again."
            .into();
    }
    let token = target.token.as_deref().unwrap_or_default();
    let variables: Vec<&str> = token
        .split("${")
        .skip(1)
        .filter_map(|rest| rest.split_once('}').map(|(name, _)| name))
        .collect();
    if !variables.is_empty() {
        let (noun, names) = match variables.as_slice() {
            [name] => ("variable", (*name).to_owned()),
            names => ("variables", names.join(" and ")),
        };
        return format!(
            "\"target.token\" comes from the environment {noun} {names}: start the monitor \
             again with a valid token in {names}."
        );
    }
    format!(
        "Set a valid token with `nabedra-monitor --config {} target --token TOKEN`, then start \
         the monitor again.",
        path.display()
    )
}

/// What the sampler and the sender share besides the buffer and the state.
struct Control {
    /// The target, tables and advice of a reloaded config for the sender to switch to.
    next_target: Mutex<Option<SenderConfig>>,
    /// A wake-up is queued or the sender has not looked at the buffer since the last one,
    /// so another is not needed. Keeps the queue from filling while a write hangs.
    woken: AtomicBool,
    /// The thread that keeps the state file current.
    publisher: OnceLock<thread::Thread>,
    /// A write emptied the buffer since the publisher last looked.
    emptied: AtomicBool,
}

impl Control {
    fn wake(&self, tx: &SyncSender<Message>) {
        if !self.woken.swap(true, Ordering::SeqCst) {
            // A full queue holds a wake-up or a stop already.
            let _ = tx.try_send(Message::Wake);
        }
    }

    /// A write emptied the buffer: have the publisher show it now, not a tick's rows
    /// caught between being buffered and being written.
    fn emptied(&self) {
        if let Some(publisher) = self.publisher.get() {
            self.emptied.store(true, Ordering::SeqCst);
            publisher.unpark();
        }
    }
}

pub fn state_dir() -> PathBuf {
    std::env::var_os("NABEDRA_MONITOR_STATE")
        .or_else(|| std::env::var_os("STATE_DIRECTORY"))
        .map_or_else(
            || {
                if unsafe { libc::geteuid() } == 0 {
                    return PathBuf::from(STATE_DIR);
                }
                std::env::var_os("XDG_STATE_HOME")
                    .map(PathBuf::from)
                    .or_else(|| {
                        std::env::var_os("HOME")
                            .map(|home| PathBuf::from(home).join(".local/state"))
                    })
                    .unwrap_or_else(|| PathBuf::from("."))
                    .join("nabedra-monitor")
            },
            PathBuf::from,
        )
}

pub fn source_root() -> PathBuf {
    std::env::var_os("NABEDRA_MONITOR_ROOT").map_or_else(|| PathBuf::from("/"), PathBuf::from)
}

/// The state directory cannot hold the monitor's files: say which directory, and what it
/// needs. The io error says why, such as "Permission denied (os error 13)".
fn unusable_state(directory: &Path, error: impl std::fmt::Display) -> nabedra_monitor::Error {
    let uid = unsafe { libc::geteuid() };
    format!(
        "cannot use the state directory {}: {error}. The monitor keeps its lock, its status and \
         its buffer of unsent rows there, so the directory must exist or be creatable, and be \
         writable by the user the monitor runs as (UID {uid}). Fix its owner or mode, or set \
         NABEDRA_MONITOR_STATE to another directory",
        directory.display()
    )
    .into()
}

fn lock(state_dir: &Path) -> Result<File> {
    fs::create_dir_all(state_dir).map_err(|error| unusable_state(state_dir, error))?;
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(state_dir.join("lock"))
        .map_err(|error| unusable_state(state_dir, error))?;
    if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
        return Err(format!(
            "could not lock {}: {}",
            state_dir.display(),
            io::Error::last_os_error()
        )
        .into());
    }
    Ok(file)
}

pub fn running(state_dir: &Path) -> Result<bool> {
    let file = match File::open(state_dir.join("lock")) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error.into()),
    };
    if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0 {
        return Ok(false);
    }
    let error = io::Error::last_os_error();
    if error.kind() == io::ErrorKind::WouldBlock {
        Ok(true)
    } else {
        Err(error.into())
    }
}

pub fn read_state(state_dir: &Path) -> Result<State> {
    match fs::read(state_dir.join("state.json")) {
        Ok(bytes) => Ok(serde_json::from_slice(&bytes)?),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(State::default()),
        Err(error) => Err(error.into()),
    }
}

fn publish_state(directory: &Path, shared: &SharedState) -> Result<State> {
    let mut snapshot = shared.lock().expect("state lock");
    snapshot.updated_ms = wall_ms();
    config::atomic_write(
        &directory.join("state.json"),
        &serde_json::to_vec(&*snapshot)?,
        0o600,
    )?;
    Ok(snapshot.clone())
}

pub fn wall_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .try_into()
        .unwrap_or(i64::MAX)
}

pub fn run(config_path: &Path, directory: &Path) -> Result<()> {
    let _lock = lock(directory)?;
    let root = source_root();
    let raw = config::load(config_path)?;
    let cloud = if raw.cloud_labels() || raw.host() == "auto" {
        cloud_metadata(&root)
    } else {
        Cloud::default()
    };
    let compiled = Compiled::with_cloud(raw, config_path, &cloud)?;
    let target = compiled.target.clone();
    let sender_config = SenderConfig::new(&compiled, config_path);
    let buffer_epoch = compiled.settings.raw.buffer.epoch;
    let stop = Arc::new(AtomicBool::new(false));
    let mut client = Client::new(&target)?;
    client.interrupt_on(stop.clone());
    // A disk error here is about the directory; a damaged or newer buffer says so itself.
    let unusable = |error: nabedra_monitor::Error| {
        if error.is::<io::Error>() {
            unusable_state(directory, error)
        } else {
            error
        }
    };
    let mut sink = Sink::open(directory, compiled.settings.max_disk).map_err(unusable)?;
    sink.set_configured_tables(sender_config.tables.iter().cloned());
    let buffer = sink.buffer();
    let disk = sink.disk_lock();
    let mut snapshot = read_state(directory).map_err(unusable)?;
    if buffer_epoch.is_some() && snapshot.buffer_epoch != buffer_epoch {
        buffer.clear(CLEARED)?;
    }
    snapshot.buffer_epoch = buffer_epoch;
    snapshot.target.clone_from(&target.url);
    snapshot.database.clone_from(&target.database);
    snapshot.halted = None;
    let shared = Arc::new(Mutex::new(snapshot));
    update_stats(&shared, &buffer);
    publish_state(directory, &shared).map_err(unusable)?;
    let mut sampler = Sampler::new(compiled, &root)?;
    sampler.prime(&shared);

    let reload = Arc::new(AtomicBool::new(false));
    flag::register(SIGTERM, stop.clone())?;
    flag::register(SIGINT, stop.clone())?;
    flag::register(SIGHUP, reload.clone())?;
    let control = Control {
        next_target: Mutex::new(None),
        woken: AtomicBool::new(false),
        publisher: OnceLock::new(),
        emptied: AtomicBool::new(false),
    };
    let done = AtomicBool::new(false);

    thread::scope(|scope| {
        let (tx, rx) = mpsc::sync_channel(QUEUE_LIMIT);
        let writer = {
            let (state, stop, control) = (shared.clone(), &stop, &control);
            let advice = sender_config.token_advice;
            scope.spawn(move || {
                let result = sender_loop(
                    directory,
                    &mut sink,
                    &mut client,
                    advice,
                    rx,
                    &state,
                    stop,
                    control,
                );
                stop.store(true, Ordering::Relaxed);
                result
            })
        };
        // The state file is kept current by a thread that never waits for the network,
        // nor for the buffer's lock.
        let publisher = scope.spawn(|| publish_loop(directory, &shared, &buffer, &control, &done));
        let result = sample_loop(
            &mut sampler,
            config_path,
            &root,
            &cloud,
            &buffer,
            &tx,
            &shared,
            &stop,
            &reload,
            &control,
        );
        // Every sampled row is in the buffer now, or counted as dropped.
        stop.store(true, Ordering::Relaxed);
        let seen = *result.as_ref().unwrap_or(&Instant::now());
        // If the queue is full the sender stops when the channel closes instead.
        let _ = tx.try_send(Message::Stop(seen + STOP_FLUSH));
        drop(tx);
        // The rows are safe in the buffer: do not wait long for a write's reply.
        while !writer.is_finished() && Instant::now() < seen + STOP_LIMIT {
            thread::sleep(Duration::from_millis(20));
        }
        if !writer.is_finished() {
            exit_now(directory, &disk, &buffer, &shared, result.as_ref().err());
        }
        let written = writer.join().map_err(|_| "sender thread panicked");
        done.store(true, Ordering::Relaxed);
        publisher.thread().unpark();
        let _ = publisher.join();
        update_stats(&shared, &buffer);
        if let Err(error) = publish_state(directory, &shared) {
            eprintln!("nabedra-monitor: state file: {error}");
        }
        written?.and(result.map(drop))
    })
    .inspect_err(|error| {
        // The state file already records why. The spool stays as it is on disk.
        if let Some(halted) = error.downcast_ref::<Halted>() {
            eprintln!("nabedra-monitor: {halted}");
            std::process::exit(i32::from(HALT_EXIT));
        }
    })
}

/// The sender did not finish within [`STOP_LIMIT`] of the stop request, because a write is
/// waiting for its reply. End the process anyway, once no buffer file is being written:
/// the buffer is consistent on disk, every sampled row is in it, and the request in
/// flight is in it with its ID and body, so the next start sends it again and Nabedra
/// applies it at most once. `failure` is why the sampler stopped, if it failed.
fn exit_now(
    directory: &Path,
    disk: &Mutex<()>,
    buffer: &Buffer,
    shared: &SharedState,
    failure: Option<&nabedra_monitor::Error>,
) -> ! {
    update_stats(shared, buffer);
    let _no_buffer_write = disk.lock().unwrap_or_else(PoisonError::into_inner);
    // Holding the state lock also keeps the other threads from writing the state file.
    let mut snapshot = shared.lock().unwrap_or_else(PoisonError::into_inner);
    snapshot.updated_ms = wall_ms();
    if let Err(error) = serde_json::to_vec(&*snapshot)
        .map_err(io::Error::other)
        .and_then(|bytes| config::atomic_write(&directory.join("state.json"), &bytes, 0o600))
    {
        eprintln!("nabedra-monitor: state file: {error}");
    }
    if let Some(failure) = failure {
        eprintln!("nabedra-monitor: {failure}");
        std::process::exit(1);
    }
    eprintln!(
        "nabedra-monitor: stopped without waiting for the reply to a write; its rows stay \
         buffered and are sent again at the next start"
    );
    std::process::exit(0)
}

/// Sample until a stop is requested, queuing every tick's rows in the disk buffer before
/// the next tick. Returns when the stop request was seen, with the last tick buffered.
#[allow(clippy::too_many_arguments)]
fn sample_loop(
    sampler: &mut Sampler,
    path: &Path,
    root: &Path,
    cloud: &Cloud,
    buffer: &Buffer,
    tx: &SyncSender<Message>,
    state: &SharedState,
    stop: &AtomicBool,
    reload: &AtomicBool,
    control: &Control,
) -> Result<Instant> {
    let mut observed = signature(path);
    let mut next_watch = Instant::now();
    while !stop.load(Ordering::Relaxed) {
        if buffer.requires_reopen() {
            return Err("monitor spool encountered a disk failure and must be reopened".into());
        }
        let now = Instant::now();
        let signaled = reload.swap(false, Ordering::Relaxed);
        if signaled || now >= next_watch {
            let after = signature(path);
            let changed = after != observed;
            observed = after;
            next_watch = now + Duration::from_secs(1);
            // SIGHUP also covers edits to credentials or certificate files outside the config.
            if changed || signaled {
                match reload_sampler(sampler, path, root, cloud, buffer, state) {
                    Ok(()) => {
                        // Set before the wake-up: the sender looks for it after waking.
                        *control
                            .next_target
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner) =
                            Some(SenderConfig::new(&sampler.compiled, path));
                        control.wake(tx);
                    }
                    Err(error) => add_error(state, format!("reload: {error}")),
                }
            }
        }

        let (batches, failures) = sampler.tick(Instant::now(), state);
        for failure in failures {
            add_error(state, failure);
        }
        if !batches.is_empty() {
            let mut failed = None;
            for batch in batches {
                if failed.is_some() {
                    // The buffer cannot take them: count them, so none vanishes.
                    drop_rows(state, batch.rows.len() as u64, UNBUFFERED);
                } else if let Err(error) = store(buffer, batch, state) {
                    failed = Some(error);
                }
            }
            if let Some(error) = failed {
                return Err(error);
            }
            control.wake(tx);
        }
        let wait_until = sampler
            .next_due()
            .map_or(next_watch, |due| due.min(next_watch));
        thread::sleep(
            wait_until
                .saturating_duration_since(Instant::now())
                .min(Duration::from_millis(100)),
        );
    }
    Ok(Instant::now())
}

/// Queue one batch in the disk buffer. Only a disk failure of the buffer is an error.
fn store(buffer: &Buffer, batch: Batch, state: &SharedState) -> Result<()> {
    let Err(unstored) = buffer.enqueue(batch) else {
        return Ok(());
    };
    let error = format!("spool enqueue: {}", unstored.error);
    // Rows the buffer refused are counted by the buffer, with the reason.
    if unstored.lost > 0 {
        drop_rows(state, unstored.lost, UNBUFFERED);
    }
    add_error(state, error.clone());
    if buffer.requires_reopen() {
        return Err(error.into());
    }
    Ok(())
}

/// Adopt a changed config: the buffer's limit and epoch at once, here, so that rows
/// sampled under the new config are never cleared for it; the target in the sender
/// before its next write.
fn reload_sampler(
    sampler: &mut Sampler,
    path: &Path,
    root: &Path,
    cloud: &Cloud,
    buffer: &Buffer,
    state: &SharedState,
) -> Result<()> {
    let compiled = Compiled::with_cloud(config::load(path)?, path, cloud)?;
    // Constructing the client validates CA parsing before either thread adopts the new config.
    Client::new(&compiled.target)?;
    let mut next = Sampler::new(compiled, root)?;
    next.prime(state);
    let settings = &next.compiled.settings;
    let epoch = settings.raw.buffer.epoch;
    let current = state.lock().expect("state lock").buffer_epoch;
    if epoch.is_some() && epoch != current {
        buffer.clear(CLEARED)?;
    }
    buffer.set_max_disk(settings.max_disk)?;
    {
        let mut snapshot = state.lock().expect("state lock");
        snapshot.buffer_epoch = epoch;
        snapshot.target.clone_from(&next.compiled.target.url);
        snapshot.database.clone_from(&next.compiled.target.database);
    }
    *sampler = next;
    Ok(())
}

fn signature(path: &Path) -> Option<(u64, u64, i64, i64)> {
    let metadata = fs::metadata(path).ok()?;
    Some((
        metadata.ino(),
        metadata.len(),
        metadata.mtime(),
        metadata.mtime_nsec(),
    ))
}

fn random_below(limit: Duration) -> Duration {
    let millis = limit.as_millis() as u64;
    Duration::from_millis(Uuid::new_v4().as_u128() as u64 % millis.max(1))
}

/// Write buffered rows. The sender never queues rows; it reads, sends and settles what
/// the sampler buffered, and it locks the buffer only for the buffer's own reads and
/// writes, never across a request.
#[allow(clippy::too_many_arguments)]
fn sender_loop(
    directory: &Path,
    sink: &mut Sink,
    client: &mut Client,
    mut token_advice: String,
    rx: Receiver<Message>,
    state: &SharedState,
    stop: &Arc<AtomicBool>,
    control: &Control,
) -> Result<()> {
    // After a failure that is not about one table (the target is unreachable, the
    // token is rejected), no write is tried before this instant. A table whose ensure
    // was refused, or whose columns keep changing under its writes, waits on its own
    // inside the sink, so other tables keep flowing.
    let mut retry_at: Option<Instant> = None;
    let mut backoff = Duration::from_secs(1);
    // Retrying cannot fix a rejected token or a refused table. Once one of them has
    // persisted for `halt_after()` with no row written, the daemon stops.
    let mut persisting: Option<Persisting> = None;
    loop {
        // From here on, rows the sampler buffers wake this thread again.
        control.woken.store(false, Ordering::SeqCst);
        let next_target = control
            .next_target
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(next) = next_target {
            let mut new_client = Client::new(&next.target)?;
            new_client.interrupt_on(stop.clone());
            *client = new_client;
            sink.set_configured_tables(next.tables);
            token_advice = next.token_advice;
            retry_at = None;
            backoff = Duration::from_secs(1);
            persisting = None;
        }
        let next_attempt = sink
            .ready_at(client)
            .map(|ready| retry_at.map_or(ready, |retry| retry.max(ready)));
        let due = min_deadline(next_attempt, Instant::now() + PUBLISH_EVERY);
        match rx.recv_timeout(due.saturating_duration_since(Instant::now())) {
            Ok(Message::Wake) => (),
            stopping @ (Ok(Message::Stop(_)) | Err(RecvTimeoutError::Disconnected)) => {
                let deadline = match stopping {
                    Ok(Message::Stop(deadline)) => deadline,
                    _ => Instant::now() + STOP_FLUSH,
                };
                // Deliver what is ready; refused tables keep their rows for the next start,
                // and so does a table that still needs ensuring.
                while Instant::now() < deadline
                    && sink
                        .ready_at(client)
                        .is_some_and(|ready| ready <= Instant::now())
                {
                    match flush_step(sink, client, state) {
                        Ok(true) => (),
                        Ok(false) => break,
                        Err(error) if sink.requires_reopen() => {
                            return Err(format!("shutdown spool write: {error}").into());
                        }
                        Err(error) if error.downcast_ref::<Interrupted>().is_some() => break,
                        Err(error) => {
                            add_error(state, format!("shutdown write: {error}"));
                            if Permanent::of(&error) != Some(Permanent::TableRefused)
                                && error.downcast_ref::<SchemaRace>().is_none()
                            {
                                break;
                            }
                        }
                    }
                }
                update_stats(state, &sink.buffer());
                publish_state(directory, state)?;
                return Ok(());
            }
            Err(RecvTimeoutError::Timeout) => {
                if next_attempt.is_some_and(|deadline| Instant::now() >= deadline) {
                    let sent = sink.stats().rows_sent;
                    let step = flush_step(sink, client, state);
                    if sink.stats().buffered_rows == 0 {
                        control.emptied();
                    }
                    match step {
                        Ok(_) => {
                            retry_at = None;
                            backoff = Duration::from_secs(1);
                            if sink.stats().rows_sent > sent {
                                persisting = None;
                            }
                        }
                        Err(error) if sink.requires_reopen() => {
                            return Err(format!("spool write: {error}").into());
                        }
                        // Stopping: the stop message follows.
                        Err(error) if error.downcast_ref::<Interrupted>().is_some() => (),
                        Err(error) => {
                            add_error(state, format!("write: {error}"));
                            let class = Permanent::of(&error);
                            // A refused table, or one whose columns keep changing, waits
                            // inside the sink with its own backoff; anything else holds back
                            // every write.
                            if class != Some(Permanent::TableRefused)
                                && error.downcast_ref::<SchemaRace>().is_none()
                            {
                                retry_at =
                                    Some(Instant::now() + backoff + random_below(backoff / 4));
                                backoff = (backoff * 2).min(Duration::from_secs(240));
                            }
                            if let Some(class) = class {
                                let since = match &persisting {
                                    Some(earlier) if earlier.class == class => earlier.since,
                                    _ => Instant::now(),
                                };
                                persisting = Some(Persisting { class, since });
                                if since.elapsed() >= halt_after() {
                                    return Err(halt(
                                        directory,
                                        sink,
                                        state,
                                        class,
                                        &error,
                                        &token_advice,
                                    ));
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

/// Keep the state file current, once a second and whenever a write empties the buffer,
/// until `done`. This thread waits for nothing but the state file's own disk: the
/// counters come from the buffer without its lock, so neither a hung request nor a slow
/// buffer write makes `status` stale.
fn publish_loop(
    directory: &Path,
    state: &SharedState,
    buffer: &Buffer,
    control: &Control,
    done: &AtomicBool,
) {
    let _ = control.publisher.set(thread::current());
    let mut written: Option<State> = None;
    let mut next = Instant::now() + PUBLISH_EVERY;
    while !done.load(Ordering::Relaxed) {
        let now = Instant::now();
        if control.emptied.swap(false, Ordering::SeqCst) {
            // The next rounds fall between writes, not just after a tick is buffered.
            next = now + PUBLISH_EVERY / 2;
        } else if now < next {
            // Unparked when `done` is set or a write empties the buffer.
            thread::park_timeout(next - now);
            continue;
        } else {
            next = now + PUBLISH_EVERY;
        }
        update_stats(state, buffer);
        if written.as_ref() == Some(&*state.lock().expect("state lock")) {
            continue;
        }
        match publish_state(directory, state) {
            Ok(snapshot) => written = Some(snapshot),
            Err(error) => add_error(state, format!("state file: {error}")),
        }
    }
}

fn flush_step(sink: &mut Sink, client: &mut Client, state: &SharedState) -> Result<bool> {
    // Only this thread delivers rows, so a change in `rows_sent` is this step's.
    let before = sink.stats().rows_sent;
    let now = Instant::now();
    let advanced = match sink.flush_step(client) {
        Ok(advanced) => advanced,
        // The batch is settled as dropped, with its reason: the next one can go.
        Err(error) if error.downcast_ref::<Dropped>().is_some() => {
            add_error(state, format!("write: {error}"));
            return Ok(true);
        }
        Err(error) => return Err(error),
    };
    if advanced && sink.stats().rows_sent > before {
        let mut snapshot = state.lock().expect("state lock");
        snapshot.last_write_ms = Some(wall_ms());
        snapshot.send_ms = now.elapsed().as_millis() as u64;
        // A table that is still refused stays visible while other tables deliver.
        snapshot.last_error = sink.blocked().map(|error| format!("write: {error}"));
    }
    Ok(advanced)
}

/// Stop for good: keep every row already buffered on disk, record why in the state file,
/// and say what to do.
fn halt(
    directory: &Path,
    sink: &Sink,
    state: &SharedState,
    class: Permanent,
    error: &nabedra_monitor::Error,
    token_advice: &str,
) -> nabedra_monitor::Error {
    let after = halt_after().as_secs();
    let persisted = if after >= 60 {
        format!("{} minutes", after / 60)
    } else {
        format!("{after} seconds")
    };
    // `halted` holds only the reason; `status` adds what to do for the way it runs.
    let (reason, advice) = match class {
        Permanent::TokenRejected => (format!("{error} for {persisted}"), token_advice),
        Permanent::TableRefused => (
            format!("{error} (refused for {persisted})"),
            "Fix the table in Nabedra or change the table or column names in the config, \
             then start the monitor again.",
        ),
    };
    update_stats(state, &sink.buffer());
    let buffered = state.lock().expect("state lock").buffered_rows;
    {
        let mut snapshot = state.lock().expect("state lock");
        snapshot.halted = Some(reason.clone());
        snapshot.last_error = Some(format!("write: {error}"));
    }
    if let Err(error) = publish_state(directory, state) {
        eprintln!("nabedra-monitor: state file: {error}");
    }
    Halted(format!(
        "stopped: {reason}. {buffered} buffered rows are kept on disk and will be sent once \
         this is fixed. {advice}"
    ))
    .into()
}

fn min_deadline(attempt: Option<Instant>, periodic: Instant) -> Instant {
    attempt.map_or(periodic, |attempt| attempt.min(periodic))
}

/// Bring the state's counters, and the most recent drop's reason, up to date from the
/// buffer. Neither waits for the buffer's lock.
fn update_stats(state: &SharedState, buffer: &Buffer) {
    let stats = buffer.stats();
    let dropped = buffer.take_drop();
    let mut snapshot = state.lock().expect("state lock");
    snapshot.rows_sent = stats.rows_sent;
    snapshot.rows_dropped = stats.rows_dropped.saturating_add(snapshot.sampler_dropped);
    snapshot.buffered_rows = stats.buffered_rows;
    snapshot.buffered_bytes = stats.buffered_bytes;
    if let Some(note) = dropped {
        note_drop(&mut snapshot, note);
    }
}

/// Record `note` as the most recent drop unless a later one is recorded already.
fn note_drop(snapshot: &mut State, note: DropNote) {
    if snapshot
        .last_drop
        .as_ref()
        .is_none_or(|last| last.at_ms <= note.at_ms)
    {
        snapshot.last_drop = Some(note);
    }
}

fn add_error(state: &SharedState, error: String) {
    eprintln!("{error}");
    let mut snapshot = state.lock().expect("state lock");
    snapshot.errors = snapshot.errors.saturating_add(1);
    snapshot.last_error = Some(error);
}

/// Count rows that never reached the buffer as dropped, for `reason`.
fn drop_rows(state: &SharedState, rows: u64, reason: &str) {
    let mut snapshot = state.lock().expect("state lock");
    snapshot.sampler_dropped = snapshot.sampler_dropped.saturating_add(rows);
    snapshot.rows_dropped = snapshot.rows_dropped.saturating_add(rows);
    note_drop(
        &mut snapshot,
        DropNote {
            reason: reason.to_owned(),
            rows,
            at_ms: wall_ms(),
        },
    );
}

/// One enabled category on the shared clock.
struct Slot {
    name: &'static str,
    table: usize,
    /// `None` for `agent`, which reports the monitor's own counters.
    collector: Option<Collector>,
    every: Duration,
    next: Instant,
}

struct Sampler {
    compiled: Compiled,
    specs: Vec<TableSpec>,
    slots: Vec<Slot>,
    ordinal: u128,
    agent_cpu: Option<(Instant, u64)>,
}

impl Sampler {
    /// Every category is due at `start + k * every`. All categories share `start`, a
    /// random offset within the smallest interval (from 1 s, capped at 60 s) that spreads
    /// a fleet's requests and gives primed rates at least a second of history.
    fn new(compiled: Compiled, root: &Path) -> Result<Self> {
        let enabled: Vec<_> = compiled
            .settings
            .categories
            .iter()
            .filter(|category| category.enabled)
            .collect();
        let smallest = enabled
            .iter()
            .map(|category| category.every)
            .min()
            .unwrap_or(MAX_START_OFFSET)
            .min(MAX_START_OFFSET);
        let one = Duration::from_secs(1);
        let start = Instant::now() + one + random_below(smallest.saturating_sub(one));
        let mut slots = Vec::new();
        for category in enabled {
            let table = compiled
                .settings
                .tables
                .iter()
                .position(|plan| plan.name == category.table)
                .ok_or("an enabled category has no table plan")?;
            let collector = if category.name == "agent" {
                None
            } else {
                Some(Collector::new(category.name, &category.options, root)?)
            };
            slots.push(Slot {
                name: category.name,
                table,
                collector,
                every: category.every,
                next: start,
            });
        }
        Ok(Self {
            specs: compiled.specs(),
            compiled,
            slots,
            ordinal: Uuid::new_v4().as_u128() & !u128::from(u32::MAX),
            agent_cpu: None,
        })
    }

    /// Sample rate-based categories once without emitting rows, so the first rows
    /// have real rates. `check` and `exec` run only when due.
    fn prime(&mut self, state: &SharedState) {
        let now = Instant::now();
        for slot in &mut self.slots {
            match &mut slot.collector {
                Some(collector) if !UNPRIMED.contains(&slot.name) => {
                    let _ = collector.sample(now);
                }
                Some(_) => (),
                None => {
                    agent_metrics(state, now, &mut self.agent_cpu);
                }
            }
        }
    }

    fn next_due(&self) -> Option<Instant> {
        self.slots.iter().map(|slot| slot.next).min()
    }

    /// Sample every due category and build one batch per table, for the caller to queue
    /// in the disk buffer at once, with why each category that failed did.
    fn tick(&mut self, now: Instant, state: &SharedState) -> (Vec<Batch>, Vec<String>) {
        let mut failures = Vec::new();
        if self.next_due().is_none_or(|due| due > now) {
            return (Vec::new(), failures);
        }
        let ts = wall_ms();
        let stamp = Stamp {
            ts,
            host: &self.compiled.host,
            name: self.compiled.settings.raw.name.as_deref(),
            labels: &self.compiled.labels,
        };
        let mut tables: BTreeMap<usize, Vec<Row>> = BTreeMap::new();
        for slot in &mut self.slots {
            if slot.next > now {
                continue;
            }
            // Keep the schedule aligned and skip ticks missed while the process fell behind.
            while slot.next <= now {
                slot.next += slot.every;
            }
            let sample = match &mut slot.collector {
                Some(collector) => collector.sample(now),
                None => Ok(vec![agent_metrics(state, now, &mut self.agent_cpu)]),
            };
            let values = match sample {
                Ok(values) => values,
                Err(error) => {
                    failures.push(format!("{}: {error}", slot.name));
                    continue;
                }
            };
            let plan = &self.compiled.settings.tables[slot.table];
            let rows = tables.entry(slot.table).or_default();
            for values in values {
                rows.push(plan.row(slot.name, &stamp, self.ordinal, &values));
                self.ordinal = self.ordinal.wrapping_add(1);
            }
        }
        let batches = tables
            .into_iter()
            .filter(|(_, rows)| !rows.is_empty())
            .map(|(table, rows)| Batch {
                table: self.specs[table].clone(),
                rows,
            })
            .collect();
        (batches, failures)
    }
}

fn agent_metrics(state: &SharedState, now: Instant, previous: &mut Option<(Instant, u64)>) -> Row {
    let stat = fs::read_to_string("/proc/self/stat").ok();
    let stats = stat
        .as_deref()
        .and_then(|line| line.rsplit_once(')'))
        .map(|(_, tail)| tail.split_ascii_whitespace().collect::<Vec<_>>());
    let count = |index: usize| {
        stats
            .as_ref()
            .and_then(|fields| fields.get(index))
            .and_then(|value| value.parse::<u64>().ok())
    };
    let cpu_ticks = count(11)
        .zip(count(12))
        .map(|(user, system)| user.saturating_add(system));
    let hz = unsafe { libc::sysconf(libc::_SC_CLK_TCK) }.max(1) as f64;
    // Unknown on the first sample, which has no earlier one to compare with.
    let earlier = match cpu_ticks {
        Some(ticks) => previous.replace((now, ticks)),
        None => previous.take(),
    };
    let cpu_pct = cpu_ticks
        .zip(earlier)
        .map(|(cpu_ticks, (earlier, previous))| {
            let elapsed = now.duration_since(earlier).as_secs_f64().max(0.001);
            (cpu_ticks.saturating_sub(previous) as f64 * 100.0 / hz / elapsed).min(100.0)
        });
    let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) }.max(1) as u64;
    let rss = count(21).map(|pages| pages.saturating_mul(page));
    let snapshot = state.lock().expect("state lock");
    [
        ("rows_sent", json!(snapshot.rows_sent)),
        ("rows_dropped", json!(snapshot.rows_dropped)),
        ("buffered_b", json!(snapshot.buffered_bytes)),
        ("send_ms", json!(snapshot.send_ms)),
        ("errors", json!(snapshot.errors)),
        ("rss_b", json!(rss)),
        ("cpu_pct", json!(cpu_pct)),
    ]
    .into_iter()
    .map(|(key, value)| (key.into(), value))
    .collect()
}

/// Sample every enabled category once, one second after priming rates, and return
/// one batch per table.
pub fn sample_once(compiled: Compiled) -> Result<Vec<Batch>> {
    let mut sampler = Sampler::new(compiled, &source_root())?;
    let state = Arc::new(Mutex::new(State::default()));
    if sampler
        .slots
        .iter()
        .any(|slot| !UNPRIMED.contains(&slot.name))
    {
        sampler.prime(&state);
        thread::sleep(Duration::from_secs(1));
    }
    let now = Instant::now();
    for slot in &mut sampler.slots {
        slot.next = now;
    }
    // The caller prints the error once: nothing is printed here.
    let (batches, failures) = sampler.tick(now, &state);
    if !failures.is_empty() {
        return Err(failures.join("; ").into());
    }
    Ok(batches)
}

/// Write one sample. The sample is a one-off: it uses its own buffer for this target,
/// apart from the daemon's, and whatever it cannot deliver before it returns is
/// discarded and reported, never left for a later run.
pub fn send_once(target: &TargetConfig, batches: Vec<Batch>) -> Result<()> {
    let mut client = Client::new(target)?;
    let directory = state_dir().join("manual").join(client.destination_id());
    let _lock = lock(&directory)?;
    let mut sink = Sink::open(&directory, 64 * 1024 * 1024)?;
    // Rows of an earlier run that was interrupted are not this sample: discard them.
    sink.clear()?;
    let before = sink.stats();
    let total: u64 = batches.iter().map(|batch| batch.rows.len() as u64).sum();
    let mut errors = Vec::new();
    for batch in batches {
        if let Err(error) = sink.enqueue(batch) {
            errors.push(format!("buffer: {error}"));
            // Rows the buffer could not take are counted; the other batches still go.
            if sink.requires_reopen() {
                break;
            }
        }
    }
    // A refused table is not tried again: its error is already recorded.
    loop {
        if sink
            .ready_at(&client)
            .is_none_or(|ready| ready > Instant::now())
        {
            break;
        }
        let dropped = sink.stats().rows_dropped;
        match sink.flush_step(&mut client) {
            Ok(true) => (),
            Ok(false) => break,
            Err(error) => {
                errors.push(error.to_string());
                // Keep going after a rejected batch or a refused table; stop when the
                // target cannot be reached or the outcome is uncertain.
                if sink.requires_reopen()
                    || !(Permanent::of(&error) == Some(Permanent::TableRefused)
                        || sink.stats().rows_dropped > dropped)
                {
                    break;
                }
            }
        }
    }
    let after = sink.stats();
    let sent = after.rows_sent - before.rows_sent;
    let rejected = after.rows_dropped - before.rows_dropped;
    let undelivered = after.buffered_rows;
    if undelivered > 0 && !sink.requires_reopen() {
        sink.clear()?;
    }
    if errors.is_empty() {
        if rejected == 0 && undelivered == 0 {
            return Ok(());
        }
        errors.push("sample rows exceed the request limits".into());
    }
    let mut summary = format!("{sent} of {total} sample rows were written");
    if rejected > 0 {
        summary.push_str(&format!(", {rejected} were rejected"));
    }
    if undelivered > 0 {
        summary.push_str(&format!(
            ", {undelivered} were not confirmed by the target and were discarded"
        ));
    }
    Err(format!("{} ({summary})", errors.join("; ")).into())
}

#[derive(Default)]
struct Cloud {
    host: Option<String>,
    labels: BTreeMap<String, String>,
}

fn hostname() -> String {
    let mut bytes = [0u8; 256];
    if unsafe { libc::gethostname(bytes.as_mut_ptr().cast(), bytes.len()) } == 0 {
        let end = bytes
            .iter()
            .position(|byte| *byte == 0)
            .unwrap_or(bytes.len());
        let name = String::from_utf8_lossy(&bytes[..end]);
        if !name.is_empty() {
            return name.into_owned();
        }
    }
    "unknown".into()
}

fn cloud_metadata(root: &Path) -> Cloud {
    let mut cloud = Cloud::default();
    for key in ["CONTAINER_APP_REPLICA_NAME", "POD_UID", "POD_NAME"] {
        if let Ok(value) = std::env::var(key)
            && !value.is_empty()
        {
            cloud.host = Some(value.clone());
            cloud.labels.insert("instance_id".into(), value);
            break;
        }
    }
    for (column, variables) in [
        (
            "cloud_region",
            &["AWS_REGION", "REGION_NAME", "K8S_REGION"][..],
        ),
        ("cloud_zone", &["AVAILABILITY_ZONE", "K8S_ZONE"][..]),
        ("instance_type", &["K8S_INSTANCE_TYPE"][..]),
    ] {
        if let Some(value) = variables
            .iter()
            .find_map(|name| std::env::var(name).ok())
            .filter(|s| !s.is_empty())
        {
            cloud.labels.insert(column.into(), value);
        }
    }
    let amazon = fs::read_to_string(root.join("sys/class/dmi/id/sys_vendor"))
        .is_ok_and(|vendor| vendor.contains("Amazon EC2"));
    if let Some(value) = ecs_metadata() {
        let arn = value.get("TaskARN").and_then(Value::as_str);
        if let Some(id) = arn.and_then(|arn| arn.rsplit('/').next()) {
            cloud.host = Some(id.into());
            cloud.labels.insert("instance_id".into(), id.into());
        }
        if let Some(region) = arn.and_then(|arn| arn.split(':').nth(3)) {
            cloud.labels.insert("cloud_region".into(), region.into());
        }
        if let Some(zone) = value.get("AvailabilityZone").and_then(Value::as_str) {
            cloud.labels.insert("cloud_zone".into(), zone.into());
        }
    } else if amazon
        && cloud.host.is_none()
        && let Some(value) = ec2_metadata()
    {
        for (column, key) in [
            ("cloud_region", "region"),
            ("cloud_zone", "availabilityZone"),
            ("instance_id", "instanceId"),
            ("instance_type", "instanceType"),
        ] {
            if let Some(value) = value.get(key).and_then(Value::as_str) {
                cloud.labels.insert(column.into(), value.into());
            }
        }
        cloud.host = cloud.labels.get("instance_id").cloned();
    }
    cloud
}

fn metadata_agent() -> ureq::Agent {
    ureq::Agent::config_builder()
        .timeout_global(Some(Duration::from_millis(600)))
        .max_redirects(0)
        .proxy(None)
        .build()
        .into()
}

fn ecs_metadata() -> Option<Value> {
    let endpoint = std::env::var("ECS_CONTAINER_METADATA_URI_V4").ok()?;
    let uri = url::Url::parse(&endpoint).ok()?;
    if uri.scheme() != "http"
        || uri.host_str()? != "169.254.170.2"
        || !uri.username().is_empty()
        || uri.password().is_some()
        || uri.query().is_some()
        || uri.fragment().is_some()
    {
        return None;
    }
    let url = format!("{}/task", uri.as_str().trim_end_matches('/'));
    let mut response = metadata_agent().get(url).call().ok()?;
    response
        .body_mut()
        .with_config()
        .limit(32_768)
        .read_json()
        .ok()
}

fn ec2_metadata() -> Option<Value> {
    let agent = metadata_agent();
    let mut response = agent
        .put("http://169.254.169.254/latest/api/token")
        .header("X-aws-ec2-metadata-token-ttl-seconds", "60")
        .send_empty()
        .ok()?;
    let token = response
        .body_mut()
        .with_config()
        .limit(4096)
        .read_to_string()
        .ok()?;
    let mut response = agent
        .get("http://169.254.169.254/latest/dynamic/instance-identity/document")
        .header("X-aws-ec2-metadata-token", token.trim())
        .call()
        .ok()?;
    response
        .body_mut()
        .with_config()
        .limit(32_768)
        .read_json()
        .ok()
}
