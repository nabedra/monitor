use nabedra_monitor::Result;
use nabedra_monitor::collect::Collector;
use nabedra_monitor::config::{self, Config, STATE_DIR, Settings, TargetConfig};
use nabedra_monitor::model::{self, Aggregates, Row, TablePlan};
use nabedra_monitor::sink::{Batch, Client, Sink};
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
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, SyncSender, TrySendError};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use uuid::Uuid;

const QUEUE_LIMIT: usize = 8;
const MEMORY_BATCH_BYTES: usize = 1024 * 1024;
const MAX_PENDING_BYTES: usize = 2 * MEMORY_BATCH_BYTES;
const AGGREGATE_ENTITIES: usize = 128;

pub struct Compiled {
    pub settings: Settings,
    pub plans: Vec<TablePlan>,
    pub labels: BTreeMap<String, String>,
    pub host: String,
}

impl Compiled {
    pub fn new(config: Config, path: &Path) -> Result<Self> {
        Self::with_cloud(config, path, &Cloud::default())
    }

    pub fn from_local_host(config: Config, path: &Path) -> Result<Self> {
        let cloud = if config.cloud_labels || config.host == "auto" {
            cloud_metadata(&source_root())
        } else {
            Cloud::default()
        };
        Self::with_cloud(config, path, &cloud)
    }

    fn with_cloud(config: Config, path: &Path, cloud: &Cloud) -> Result<Self> {
        let settings = config.settings(path)?;
        let mut labels = if settings.raw.cloud_labels {
            cloud.labels.clone()
        } else {
            BTreeMap::new()
        };
        labels.extend(settings.raw.labels.clone());
        let host = if settings.raw.host == "auto" {
            cloud.host.clone().unwrap_or_else(hostname)
        } else {
            settings.raw.host.clone()
        };
        let plans = model::build(&settings, &labels)?;
        Ok(Self {
            settings,
            plans,
            labels,
            host,
        })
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
}

type SharedState = Arc<Mutex<State>>;

enum Message {
    Batch(Batch),
    Configure(SenderSettings),
    Stop,
}

struct SenderSettings {
    target: TargetConfig,
    prefix: String,
    retention: Duration,
    max_disk: u64,
    buffer_epoch: Option<Uuid>,
}

impl From<&Settings> for SenderSettings {
    fn from(settings: &Settings) -> Self {
        Self {
            target: settings.target.clone(),
            prefix: settings.raw.tables.prefix.clone(),
            retention: settings.retention,
            max_disk: settings.max_disk,
            buffer_epoch: settings.raw.buffer.epoch,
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

fn lock(state_dir: &Path) -> Result<File> {
    fs::create_dir_all(state_dir)?;
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(state_dir.join("lock"))?;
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
    let cloud = if raw.cloud_labels || raw.host == "auto" {
        cloud_metadata(&root)
    } else {
        Cloud::default()
    };
    let compiled = Compiled::with_cloud(raw, config_path, &cloud)?;
    let options = SenderSettings::from(&compiled.settings);
    let mut runtime = Sampler::new(compiled, &root)?;
    let mut client = Client::new(&options.target)?;
    let mut sink = Sink::open(directory, options.max_disk)?;
    let mut snapshot = read_state(directory)?;
    if options.buffer_epoch.is_some() && snapshot.buffer_epoch != options.buffer_epoch {
        sink.clear()?;
    }
    snapshot.buffer_epoch = options.buffer_epoch;
    snapshot.target.clone_from(&options.target.url);
    snapshot.database.clone_from(&options.target.database);
    let shared = Arc::new(Mutex::new(snapshot));
    update_stats(&shared, &sink);
    publish_state(directory, &shared)?;

    let stop = Arc::new(AtomicBool::new(false));
    let reload = Arc::new(AtomicBool::new(false));
    flag::register(SIGTERM, stop.clone())?;
    flag::register(SIGINT, stop.clone())?;
    flag::register(SIGHUP, reload.clone())?;

    let flush = AtomicBool::new(false);
    thread::scope(|scope| {
        let (tx, rx) = mpsc::sync_channel(QUEUE_LIMIT);
        let state = shared.clone();
        let flush_signal = &flush;
        let writer_stop = &stop;
        let writer = scope.spawn(move || {
            let result = sender_loop(
                directory,
                options,
                &mut sink,
                &mut client,
                rx,
                state,
                flush_signal,
            );
            writer_stop.store(true, Ordering::Relaxed);
            result
        });
        let result = sample_loop(
            &mut runtime,
            config_path,
            &root,
            &cloud,
            &tx,
            &shared,
            &stop,
            &reload,
            &flush,
        );
        drop(tx);
        let written = writer.join().map_err(|_| "sender thread panicked")?;
        written.and(result)
    })
}

fn send(tx: &SyncSender<Message>, message: Message) -> Result<()> {
    tx.send(message).map_err(|_| "sender stopped".into())
}

#[allow(clippy::too_many_arguments)]
fn sample_loop(
    sampler: &mut Sampler,
    path: &Path,
    root: &Path,
    cloud: &Cloud,
    tx: &SyncSender<Message>,
    state: &SharedState,
    stop: &AtomicBool,
    reload: &AtomicBool,
    flush: &AtomicBool,
) -> Result<()> {
    let mut observed = signature(path);
    let mut next_watch = Instant::now();
    let mut next_flush = Instant::now() + jitter(sampler.compiled.settings.flush);
    while !stop.load(Ordering::Relaxed) {
        let now = Instant::now();
        let signaled = reload.swap(false, Ordering::Relaxed);
        if signaled || now >= next_watch {
            let after = signature(path);
            let changed = after != observed;
            observed = after;
            next_watch = now + Duration::from_secs(1);
            // SIGHUP also covers edits to credentials or certificate files outside the config.
            if changed || signaled {
                match reload_sampler(sampler, path, root, cloud, tx, state) {
                    Ok(()) => next_flush = now + sampler.compiled.settings.flush,
                    Err(error) => add_error(state, format!("reload: {error}")),
                }
            }
        }

        sampler.tick(now, wall_ms(), state)?;
        if sampler.pending_bytes >= MEMORY_BATCH_BYTES {
            sampler.deliver(tx, state, false)?;
        }
        if now >= next_flush {
            sampler.finish_aggregates(wall_ms(), state, Some((tx, false)))?;
            sampler.deliver(tx, state, false)?;
            flush.store(true, Ordering::Relaxed);
            next_flush = now + sampler.compiled.settings.flush;
        }
        let next_collect = sampler
            .sources
            .values()
            .map(|source| source.next)
            .min()
            .unwrap_or(next_watch);
        let wait_until = next_watch.min(next_collect).min(next_flush);
        thread::sleep(
            wait_until
                .saturating_duration_since(Instant::now())
                .min(Duration::from_millis(100)),
        );
    }
    sampler.finish_aggregates(wall_ms(), state, Some((tx, true)))?;
    sampler.deliver(tx, state, true)?;
    send(tx, Message::Stop)
}

fn reload_sampler(
    sampler: &mut Sampler,
    path: &Path,
    root: &Path,
    cloud: &Cloud,
    tx: &SyncSender<Message>,
    state: &SharedState,
) -> Result<()> {
    let next = Sampler::new(
        Compiled::with_cloud(config::load(path)?, path, cloud)?,
        root,
    )?;
    let options = SenderSettings::from(&next.compiled.settings);
    // Constructing the client validates CA parsing before either thread adopts the new config.
    Client::new(&options.target)?;
    sampler.finish_aggregates(wall_ms(), state, Some((tx, true)))?;
    sampler.deliver(tx, state, true)?;
    send(tx, Message::Configure(options))?;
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

fn jitter(window: Duration) -> Duration {
    let millis = window.as_millis() as u64;
    Duration::from_millis(Uuid::new_v4().as_u128() as u64 % millis.max(1))
}

#[allow(clippy::too_many_arguments)]
fn sender_loop(
    directory: &Path,
    mut options: SenderSettings,
    sink: &mut Sink,
    client: &mut Client,
    rx: Receiver<Message>,
    state: SharedState,
    flush: &AtomicBool,
) -> Result<()> {
    let mut next_attempt = (sink.stats().buffered_rows > 0).then(Instant::now);
    let mut next_retention = Instant::now();
    let mut backoff = Duration::from_secs(1);
    let mut next_state = Instant::now();
    let mut last_published = state.lock().expect("state lock").clone();
    loop {
        if flush.swap(false, Ordering::Relaxed) && next_attempt.is_none() {
            next_attempt = Some(Instant::now());
        }
        let due = min_deadline(next_attempt, next_state);
        match rx.recv_timeout(due.saturating_duration_since(Instant::now())) {
            Ok(Message::Batch(batch)) => {
                let rows = batch.rows.len() as u64;
                let before = sink.stats();
                if let Err(error) = sink.enqueue(batch) {
                    if sink.requires_reopen() {
                        return Err(format!("spool enqueue: {error}").into());
                    }
                    let after = sink.stats();
                    let accounted = (u128::from(after.buffered_rows)
                        + u128::from(after.rows_dropped))
                    .saturating_sub(
                        u128::from(before.buffered_rows) + u128::from(before.rows_dropped),
                    );
                    drop_rows(&state, u128::from(rows).saturating_sub(accounted) as u64);
                    add_error(&state, format!("spool enqueue: {error}"));
                }
            }
            Ok(Message::Configure(next)) => {
                let new_client = Client::new(&next.target)?;
                if next.buffer_epoch.is_some() && next.buffer_epoch != options.buffer_epoch {
                    sink.clear()?;
                }
                sink.set_max_disk(next.max_disk)?;
                *client = new_client;
                options = next;
                {
                    let mut snapshot = state.lock().expect("state lock");
                    snapshot.target.clone_from(&options.target.url);
                    snapshot.database.clone_from(&options.target.database);
                    snapshot.buffer_epoch = options.buffer_epoch;
                }
                update_stats(&state, sink);
                last_published = publish_state(directory, &state)?;
                next_attempt = Some(Instant::now());
                next_retention = Instant::now();
                backoff = Duration::from_secs(1);
            }
            Ok(Message::Stop) | Err(RecvTimeoutError::Disconnected) => {
                let deadline = Instant::now() + Duration::from_secs(8);
                while Instant::now() < deadline {
                    match flush_step(sink, client, &state) {
                        Ok(true) => (),
                        Ok(false) => break,
                        Err(error) if sink.requires_reopen() => {
                            return Err(format!("shutdown spool write: {error}").into());
                        }
                        Err(error) => {
                            add_error(&state, format!("shutdown write: {error}"));
                            break;
                        }
                    }
                }
                update_stats(&state, sink);
                publish_state(directory, &state)?;
                return Ok(());
            }
            Err(RecvTimeoutError::Timeout) => {
                let now = Instant::now();
                if next_attempt.is_some_and(|deadline| now >= deadline) {
                    match flush_step(sink, client, &state) {
                        Ok(advanced) => {
                            next_attempt = advanced.then_some(Instant::now());
                            backoff = Duration::from_secs(1);
                            if options.retention > Duration::ZERO && now >= next_retention {
                                if let Err(error) = sink.retain(
                                    client,
                                    &options.prefix,
                                    wall_ms().saturating_sub(options.retention.as_millis() as i64),
                                ) {
                                    add_error(&state, format!("retention: {error}"));
                                    next_retention = now + Duration::from_secs(60);
                                } else {
                                    next_retention = now + Duration::from_secs(3600);
                                }
                            }
                        }
                        Err(error) if sink.requires_reopen() => {
                            return Err(format!("spool write: {error}").into());
                        }
                        Err(error) => {
                            add_error(&state, format!("write: {error}"));
                            next_attempt = Some(Instant::now() + backoff + jitter(backoff / 4));
                            backoff = (backoff * 2).min(Duration::from_secs(240));
                        }
                    }
                }
            }
        }
        if Instant::now() >= next_state {
            update_stats(&state, sink);
            if *state.lock().expect("state lock") != last_published {
                match publish_state(directory, &state) {
                    Ok(snapshot) => last_published = snapshot,
                    Err(error) => add_error(&state, format!("state file: {error}")),
                }
            }
            next_state = Instant::now() + Duration::from_secs(1);
        }
    }
}

fn flush_step(sink: &mut Sink, client: &mut Client, state: &SharedState) -> Result<bool> {
    let before = sink.stats();
    let now = Instant::now();
    let advanced = match sink.flush_step(client) {
        Ok(advanced) => advanced,
        Err(error)
            if !sink.requires_reopen() && sink.stats().rows_dropped > before.rows_dropped =>
        {
            add_error(state, format!("write: {error}"));
            return Ok(true);
        }
        Err(error) => return Err(error),
    };
    if advanced && sink.stats().rows_sent > before.rows_sent {
        let mut snapshot = state.lock().expect("state lock");
        snapshot.last_write_ms = Some(wall_ms());
        snapshot.send_ms = now.elapsed().as_millis() as u64;
        snapshot.last_error = None;
    }
    Ok(advanced)
}

fn min_deadline(attempt: Option<Instant>, periodic: Instant) -> Instant {
    attempt.map_or(periodic, |attempt| attempt.min(periodic))
}

fn update_stats(state: &SharedState, sink: &Sink) {
    let stats = sink.stats();
    let mut snapshot = state.lock().expect("state lock");
    snapshot.rows_sent = stats.rows_sent;
    snapshot.rows_dropped = stats.rows_dropped.saturating_add(snapshot.sampler_dropped);
    snapshot.buffered_rows = stats.buffered_rows;
    snapshot.buffered_bytes = stats.buffered_bytes;
}

fn add_error(state: &SharedState, error: String) {
    eprintln!("{error}");
    let mut snapshot = state.lock().expect("state lock");
    snapshot.errors = snapshot.errors.saturating_add(1);
    snapshot.last_error = Some(error);
}

fn drop_rows(state: &SharedState, rows: u64) {
    let mut snapshot = state.lock().expect("state lock");
    snapshot.sampler_dropped = snapshot.sampler_dropped.saturating_add(rows);
    snapshot.rows_dropped = snapshot.rows_dropped.saturating_add(rows);
}

struct Source {
    collector: Option<Collector>,
    interval: Duration,
    next: Instant,
}

struct PendingBatch {
    batch: Batch,
    bytes: usize,
}

struct Sampler {
    compiled: Compiled,
    sources: BTreeMap<String, Source>,
    latest: BTreeMap<String, Row>,
    aggregates: BTreeMap<(usize, String), (i64, Aggregates)>,
    pending: BTreeMap<(usize, String), PendingBatch>,
    pending_bytes: usize,
    ordinal: u128,
    agent_cpu: Option<(Instant, u64)>,
}

impl Sampler {
    fn new(compiled: Compiled, root: &Path) -> Result<Self> {
        let now = Instant::now();
        let mut sources = BTreeMap::new();
        for config in compiled
            .settings
            .collectors
            .iter()
            .filter(|config| config.enabled)
        {
            let collector = if config.name == "agent" {
                None
            } else {
                Some(Collector::new(&config.name, &config.options, root)?)
            };
            sources.insert(
                config.name.clone(),
                Source {
                    collector,
                    interval: config.interval,
                    next: now,
                },
            );
        }
        Ok(Self {
            compiled,
            sources,
            latest: BTreeMap::new(),
            aggregates: BTreeMap::new(),
            pending: BTreeMap::new(),
            pending_bytes: 0,
            ordinal: Uuid::new_v4().as_u128() & !u128::from(u32::MAX),
            agent_cpu: None,
        })
    }

    fn tick(&mut self, now: Instant, ts: i64, state: &SharedState) -> Result<()> {
        let mut samples = BTreeMap::new();
        for (name, source) in &mut self.sources {
            if now < source.next {
                continue;
            }
            source.next = now + source.interval;
            let rows = match &mut source.collector {
                Some(collector) => collector.sample(now),
                None => Ok(vec![agent_metrics(state, now, &mut self.agent_cpu)]),
            };
            match rows {
                Ok(rows) => {
                    samples.insert(name.clone(), rows);
                }
                Err(error) => add_error(state, format!("{name} sample: {error}")),
            }
        }
        self.record(samples, ts, state)
    }

    fn record(
        &mut self,
        mut samples: BTreeMap<String, Vec<Row>>,
        ts: i64,
        state: &SharedState,
    ) -> Result<()> {
        for index in 0..self.compiled.plans.len() {
            let plan = &self.compiled.plans[index];
            if plan.grouped_host {
                let mut fresh = BTreeMap::new();
                for collector in &plan.collectors {
                    if let Some(row) = samples.remove(collector).and_then(|mut rows| rows.pop()) {
                        self.latest.insert(collector.clone(), row.clone());
                        fresh.insert(collector.clone(), row);
                    }
                }
                if !fresh.is_empty() {
                    let values = if plan.aggregate { &fresh } else { &self.latest };
                    let values = plan.collect_values(values);
                    self.record_values(index, String::new(), ts, values, state)?;
                }
            } else if let Some(rows) = samples.remove(&plan.collectors[0]) {
                let name = plan.collectors[0].clone();
                for (ordinal, row) in rows.into_iter().enumerate() {
                    let entity = row
                        .get("__entity")
                        .and_then(Value::as_str)
                        .map_or_else(|| ordinal.to_string(), str::to_owned);
                    let values =
                        self.compiled.plans[index].collect_values(&[(name.clone(), row)].into());
                    self.record_values(index, entity, ts, values, state)?;
                }
            }
        }
        Ok(())
    }

    fn record_values(
        &mut self,
        index: usize,
        entity: String,
        ts: i64,
        values: Row,
        state: &SharedState,
    ) -> Result<()> {
        let plan = &self.compiled.plans[index];
        if plan.aggregate {
            let key = (index, entity);
            if self.aggregates.len() >= AGGREGATE_ENTITIES && !self.aggregates.contains_key(&key) {
                drop_rows(state, 1);
                return Ok(());
            }
            let aggregate = self.aggregates.entry(key).or_default();
            aggregate.0 = ts;
            aggregate.1.update(plan, &values);
            return Ok(());
        }
        self.push_row(index, ts, values, state)
    }

    fn push_row(&mut self, index: usize, ts: i64, values: Row, state: &SharedState) -> Result<()> {
        let plan = &self.compiled.plans[index];
        let window = plan.window(self.compiled.settings.raw.tables.shard, ts)?;
        let row = plan.finish_row(
            &self.compiled.host,
            &self.compiled.labels,
            ts,
            self.ordinal,
            values,
        );
        let key = (index, window.name.clone());
        // Charge the encoded row and either its comma or the new array's brackets.
        let framing = if self.pending.contains_key(&key) {
            1
        } else {
            2
        };
        let bytes = serde_json::to_vec(&row)?.len() + framing;
        if bytes > MAX_PENDING_BYTES - self.pending_bytes {
            drop_rows(state, 1);
            return Ok(());
        }
        let pending = self.pending.entry(key).or_insert_with(|| PendingBatch {
            bytes: 0,
            batch: Batch {
                logical: plan.logical.clone(),
                shard: window.name,
                start_ms: window.start_ms,
                end_ms: window.end_ms,
                schema: plan.schema(),
                rows: Vec::new(),
                registry: format!("{}tables", self.compiled.settings.raw.tables.prefix),
            },
        });
        self.ordinal = self.ordinal.wrapping_add(1);
        self.pending_bytes += bytes;
        pending.bytes += bytes;
        pending.batch.rows.push(row);
        Ok(())
    }

    fn finish_aggregates(
        &mut self,
        now: i64,
        state: &SharedState,
        sender: Option<(&SyncSender<Message>, bool)>,
    ) -> Result<()> {
        for ((index, _), (latest, aggregate)) in std::mem::take(&mut self.aggregates) {
            if self.pending_bytes >= MEMORY_BATCH_BYTES
                && let Some((tx, blocking)) = sender
            {
                self.deliver(tx, state, blocking)?;
            }
            let values = aggregate.finish(&self.compiled.plans[index]);
            // Attribute each rollup to the latest contributing sample's shard.
            self.push_row(index, latest.min(now), values, state)?;
        }
        Ok(())
    }

    fn deliver(
        &mut self,
        tx: &SyncSender<Message>,
        state: &SharedState,
        blocking: bool,
    ) -> Result<()> {
        while let Some((key, PendingBatch { batch, bytes })) = self.pending.pop_first() {
            self.pending_bytes -= bytes;
            if blocking {
                send(tx, Message::Batch(batch))?;
                continue;
            }
            match tx.try_send(Message::Batch(batch)) {
                Ok(()) => (),
                Err(TrySendError::Full(Message::Batch(batch))) => {
                    self.pending.insert(key, PendingBatch { batch, bytes });
                    self.pending_bytes += bytes;
                    return Ok(());
                }
                Err(TrySendError::Full(_)) => unreachable!("only a batch was sent"),
                Err(TrySendError::Disconnected(_)) => {
                    add_error(state, "sender stopped".into());
                    return Err("sender stopped".into());
                }
            }
        }
        Ok(())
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
            .unwrap_or_default()
    };
    let cpu_ticks = count(11).saturating_add(count(12));
    let hz = unsafe { libc::sysconf(libc::_SC_CLK_TCK) }.max(1) as f64;
    let cpu_pct = previous
        .replace((now, cpu_ticks))
        .map_or(0.0, |(earlier, previous)| {
            let elapsed = now.duration_since(earlier).as_secs_f64().max(0.001);
            (cpu_ticks.saturating_sub(previous) as f64 * 100.0 / hz / elapsed).min(100.0)
        });
    let rss = count(21).saturating_mul(unsafe { libc::sysconf(libc::_SC_PAGESIZE) }.max(1) as u64);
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

pub fn sample_once(compiled: Compiled) -> Result<Vec<Batch>> {
    let mut sampler = Sampler::new(compiled, &source_root())?;
    let state = Arc::new(Mutex::new(State::default()));
    sampler.tick(Instant::now(), wall_ms(), &state)?;
    if let Some(error) = &state.lock().expect("state lock").last_error {
        return Err(error.clone().into());
    }
    sampler.finish_aggregates(wall_ms(), &state, None)?;
    let dropped = state.lock().expect("state lock").sampler_dropped;
    if dropped > 0 {
        return Err(format!("sample exceeded buffer limits ({dropped} rows dropped)").into());
    }
    Ok(sampler
        .pending
        .into_values()
        .map(|pending| pending.batch)
        .collect())
}

pub fn send_once(target: &TargetConfig, batches: Vec<Batch>) -> Result<()> {
    let mut client = Client::new(target)?;
    let directory = state_dir().join("manual").join(client.destination_id());
    let _lock = lock(&directory)?;
    let mut sink = Sink::open(&directory, 64 * 1024 * 1024)?;
    let dropped_before = sink.stats().rows_dropped;
    for batch in batches {
        sink.enqueue(batch)?;
    }
    while sink.flush_step(&mut client)? {}
    if sink.stats().rows_dropped > dropped_before {
        return Err("target rejected one or more sample rows".into());
    }
    Ok(())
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
