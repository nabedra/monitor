use super::*;
use std::collections::BTreeSet;
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicI64, Ordering},
    mpsc,
};
use std::time::{SystemTime, UNIX_EPOCH};
use ureq::unversioned::{
    resolver::{ResolvedSocketAddrs, Resolver},
    transport::{
        Buffers, ConnectionDetails, Connector, Either, LazyBuffers, NextTimeout, TcpConnector,
        Transport, TransportAdapter,
    },
};
use url::{Host, Url};

pub(super) const CHECK: &[(&str, ColumnType, &str)] = &[
    ("name", UTF8, ""),
    ("kind", UTF8, ""),
    ("target", UTF8, ""),
    ("up", BOOL, ""),
    ("status", INT, "http_status"),
    ("latency_ms", FLOAT, "ms"),
    ("cert_days_left", INT, "days"),
    ("error", UTF8, ""),
];

const MAX_TARGETS: usize = 32;
const MAX_ADDRESSES: usize = 16;
const MAX_OUTPUT: usize = 64 * 1024;
const MAX_LINES: usize = 1_024;

pub(super) struct CheckOptions {
    targets: Vec<Target>,
    timeout: Duration,
}

struct Target {
    name: String,
    endpoint: Url,
    label: String,
    timeout: Duration,
}

impl CheckOptions {
    pub(super) fn parse(config: &Row) -> Result<Self, String> {
        let timeout = positive_duration(config, "timeout", Duration::from_secs(5))?;
        let Some(targets) = config
            .get("targets")
            .and_then(Value::as_array)
            .filter(|targets| !targets.is_empty() && targets.len() <= MAX_TARGETS)
        else {
            return Err(format!(
                "check requires between 1 and {MAX_TARGETS} targets"
            ));
        };
        let mut names = BTreeSet::new();
        let mut configured = Vec::new();
        for (index, target) in targets.iter().enumerate() {
            let invalid = || format!("invalid check target at index {index}");
            let target = target.as_object().ok_or_else(invalid)?;
            if target
                .keys()
                .any(|key| !["name", "url", "tcp", "timeout"].contains(&key.as_str()))
            {
                return Err(invalid());
            }
            let name = target
                .get("name")
                .and_then(Value::as_str)
                .filter(|name| {
                    !name.is_empty() && name.len() <= 128 && !name.chars().any(char::is_control)
                })
                .ok_or_else(invalid)?;
            if !names.insert(name) {
                return Err(format!("duplicate check name at index {index}"));
            }
            let endpoint = match (target.get("url"), target.get("tcp")) {
                (Some(Value::String(url)), None) => Url::parse(url),
                (None, Some(Value::String(address))) => Url::parse(&format!("tcp://{address}")),
                _ => return Err(invalid()),
            }
            .ok()
            .filter(|url| {
                url.host().is_some()
                    && url.username().is_empty()
                    && url.password().is_none()
                    && url.fragment().is_none()
                    && match url.scheme() {
                        "http" | "https" => true,
                        "tcp" => {
                            url.port().is_some_and(|port| port > 0)
                                && matches!(url.path(), "" | "/")
                                && url.query().is_none()
                        }
                        _ => false,
                    }
            })
            .ok_or_else(invalid)?;
            let mut label = endpoint.clone();
            label.set_query(None);
            configured.push(Target {
                name: name.to_owned(),
                endpoint,
                label: label.to_string(),
                timeout: positive_duration(target, "timeout", timeout)?,
            });
        }
        Ok(Self {
            targets: configured,
            timeout,
        })
    }
}

#[derive(Default)]
pub(super) struct Probe {
    tls: Option<Arc<rustls::ClientConfig>>,
}

impl Probe {
    pub(super) fn check(&mut self, options: &CheckOptions) -> Sample {
        if self.tls.is_none()
            && options
                .targets
                .iter()
                .any(|target| target.endpoint.scheme() == "https")
        {
            let mut roots = rustls::RootCertStore::empty();
            roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
            self.tls = Some(Arc::new(
                rustls::ClientConfig::builder()
                    .with_root_certificates(roots)
                    .with_no_client_auth(),
            ));
        }
        let deadline = Instant::now() + options.timeout;
        let mut rows = Vec::new();
        for (index, target) in options.targets.iter().enumerate() {
            let start = Instant::now();
            let remaining_targets = (options.targets.len() - index) as u32;
            let timeout = target
                .timeout
                .min(deadline.saturating_duration_since(start) / remaining_targets);
            let kind = if target.endpoint.scheme() == "tcp" {
                "tcp"
            } else {
                "http"
            };
            let certificate = Arc::new(AtomicI64::new(-1));
            let result = check_target(
                &target.endpoint,
                start + timeout,
                self.tls.clone(),
                certificate.clone(),
            );
            let checked = result.is_ok_and(|status| status == 0 || (200..400).contains(&status));
            let days = certificate.load(Ordering::Relaxed);
            let error = match result {
                Ok(_) if checked && target.endpoint.scheme() == "https" && days < 0 => {
                    "TLS certificate expiry unavailable"
                }
                Ok(_) if checked => "",
                Ok(_) => "unexpected HTTP status",
                Err(error) => error,
            };
            // A TCP check has no HTTP status, and a failed request got none. The days are
            // known only when an HTTPS certificate was read.
            let status = result.ok().filter(|status| *status != 0).map(i64::from);
            let days = (days >= 0).then_some(days);
            let mut row = row([
                ("name", target.name.as_str().into()),
                ("kind", kind.into()),
                ("target", target.label.as_str().into()),
                ("up", checked.into()),
                ("status", known(status)),
                (
                    "latency_ms",
                    (start.elapsed().as_secs_f64() * 1_000.0).into(),
                ),
                ("cert_days_left", known(days)),
                ("error", error.into()),
            ]);
            entity(&mut row, &target.name);
            rows.push(row);
        }
        Ok(rows)
    }
}

fn check_target(
    url: &Url,
    deadline: Instant,
    tls: Option<Arc<rustls::ClientConfig>>,
    certificate: Arc<AtomicI64>,
) -> Result<u16, &'static str> {
    let remaining = |deadline: Instant| {
        let duration = deadline.saturating_duration_since(Instant::now());
        if duration.is_zero() {
            Err("probe timed out")
        } else {
            Ok(duration)
        }
    };
    let port = url.port_or_known_default().ok_or("missing port")?;
    let addresses = resolve(
        url.host().ok_or("missing host")?,
        port,
        remaining(deadline)?,
    )?;
    if url.scheme() == "tcp" {
        for address in addresses {
            match TcpStream::connect_timeout(&address, remaining(deadline)?) {
                Ok(_) => return Ok(0),
                Err(error) if error.kind() == io::ErrorKind::TimedOut => {
                    return Err("probe timed out");
                }
                Err(_) => {}
            }
        }
        return Err("TCP connection failed");
    }
    let config = ureq::config::Config::builder()
        .proxy(None)
        .max_redirects(0)
        .http_status_as_error(false)
        .timeout_global(Some(remaining(deadline)?))
        .build();
    let connector = ().chain(TcpConnector::default()).chain(TlsConnector {
        tls,
        certificate,
        deadline,
    });
    let client = ureq::Agent::with_parts(config, connector, FixedAddresses(addresses));
    client
        .get(url.as_str())
        .call()
        .map(|response| response.status().as_u16())
        .map_err(|error| match error {
            ureq::Error::Timeout(_) => "probe timed out",
            ureq::Error::Tls(_) | ureq::Error::Rustls(_) => "TLS verification or handshake failed",
            ureq::Error::Io(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
                ) =>
            {
                "probe timed out"
            }
            _ => "HTTP request failed",
        })
}

fn resolve(
    host: Host<&str>,
    port: u16,
    timeout: Duration,
) -> Result<Vec<SocketAddr>, &'static str> {
    match host {
        Host::Ipv4(ip) => Ok(vec![SocketAddr::new(ip.into(), port)]),
        Host::Ipv6(ip) => Ok(vec![SocketAddr::new(ip.into(), port)]),
        Host::Domain(name) => {
            if let Ok(ip) = name.parse::<std::net::IpAddr>() {
                return Ok(vec![SocketAddr::new(ip, port)]);
            }
            // Blocking system hostname resolution can outlive a probe's timeout. Keep at
            // most one in flight, even when a config reload replaces the collector.
            static BUSY: AtomicBool = AtomicBool::new(false);
            if BUSY
                .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
                .is_err()
            {
                return Err("DNS resolver busy");
            }
            let name = name.to_owned();
            let (send, receive) = mpsc::sync_channel(1);
            if std::thread::Builder::new()
                .name("monitor-dns".into())
                .spawn(move || {
                    let addresses = (name.as_str(), port)
                        .to_socket_addrs()
                        .ok()
                        .map(|addresses| addresses.take(MAX_ADDRESSES).collect::<Vec<_>>())
                        .unwrap_or_default();
                    BUSY.store(false, Ordering::Release);
                    let _ = send.send(addresses);
                })
                .is_err()
            {
                BUSY.store(false, Ordering::Release);
                return Err("DNS resolver unavailable");
            }
            match receive.recv_timeout(timeout) {
                Ok(addresses) if !addresses.is_empty() => Ok(addresses),
                Err(mpsc::RecvTimeoutError::Timeout) => Err("DNS resolution timed out"),
                _ => Err("DNS resolution failed"),
            }
        }
    }
}

#[derive(Debug)]
struct FixedAddresses(Vec<SocketAddr>);

impl Resolver for FixedAddresses {
    fn resolve(
        &self,
        _: &ureq::http::Uri,
        _: &ureq::config::Config,
        _: NextTimeout,
    ) -> Result<ResolvedSocketAddrs, ureq::Error> {
        let mut addresses = self.empty();
        for address in &self.0 {
            addresses.push(*address);
        }
        Ok(addresses)
    }
}

#[derive(Debug)]
struct TlsConnector {
    tls: Option<Arc<rustls::ClientConfig>>,
    certificate: Arc<AtomicI64>,
    deadline: Instant,
}

impl<T: Transport> Connector<T> for TlsConnector {
    type Out = Either<T, TlsTransport>;

    fn connect(
        &self,
        details: &ConnectionDetails,
        transport: Option<T>,
    ) -> Result<Option<Self::Out>, ureq::Error> {
        let transport = transport.ok_or(ureq::Error::ConnectionFailed)?;
        if !details.needs_tls() {
            return Ok(Some(Either::A(transport)));
        }
        let tls = self
            .tls
            .clone()
            .ok_or(ureq::Error::Tls("TLS unavailable"))?;
        let host = details
            .uri
            .host()
            .ok_or(ureq::Error::Tls("missing server name"))?;
        let host = host
            .strip_prefix('[')
            .and_then(|host| host.strip_suffix(']'))
            .unwrap_or(host);
        let name = rustls::pki_types::ServerName::try_from(host.to_owned())
            .map_err(|_| ureq::Error::Tls("invalid server name"))?;
        let mut conn = rustls::ClientConnection::new(tls, name)?;
        let mut sock = TransportAdapter::new(transport.boxed(), details.current_time.clone());
        let mut timeout = details.timeout;
        timeout.after = timeout.after.min(
            self.deadline
                .saturating_duration_since(Instant::now())
                .into(),
        );
        if timeout.after.is_zero() {
            return Err(ureq::Error::Timeout(timeout.reason));
        }
        sock.set_timeout(timeout);
        conn.complete_io(&mut sock).map_err(|error| {
            if matches!(
                error.kind(),
                io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
            ) {
                ureq::Error::Io(error)
            } else {
                ureq::Error::Tls("verification or handshake failed")
            }
        })?;
        if let Some(days) = conn
            .peer_certificates()
            .and_then(|chain| chain.first())
            .and_then(|cert| days_remaining(cert.as_ref()))
        {
            self.certificate.store(days, Ordering::Relaxed);
        }
        let buffers = LazyBuffers::new(
            details.config.input_buffer_size(),
            details.config.output_buffer_size(),
        );
        let stream = rustls::StreamOwned { conn, sock };
        Ok(Some(Either::B(TlsTransport { buffers, stream })))
    }
}

fn days_remaining(certificate: &[u8]) -> Option<i64> {
    let (_, parsed) = x509_parser::parse_x509_certificate(certificate).ok()?;
    let now = SystemTime::now().duration_since(UNIX_EPOCH).ok()?.as_secs() as i64;
    Some(
        parsed
            .validity()
            .not_after
            .timestamp()
            .saturating_sub(now)
            .max(0)
            / 86_400,
    )
}

struct TlsTransport {
    buffers: LazyBuffers,
    stream: rustls::StreamOwned<rustls::ClientConnection, TransportAdapter>,
}

impl std::fmt::Debug for TlsTransport {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("TlsTransport")
    }
}

impl Transport for TlsTransport {
    fn buffers(&mut self) -> &mut dyn Buffers {
        &mut self.buffers
    }

    fn transmit_output(&mut self, amount: usize, timeout: NextTimeout) -> Result<(), ureq::Error> {
        self.stream.sock.set_timeout(timeout);
        self.stream.write_all(&self.buffers.output()[..amount])?;
        Ok(())
    }

    fn await_input(&mut self, timeout: NextTimeout) -> Result<bool, ureq::Error> {
        self.stream.sock.set_timeout(timeout);
        let count = self.stream.read(self.buffers.input_append_buf())?;
        self.buffers.input_appended(count);
        Ok(count > 0)
    }

    fn is_open(&mut self) -> bool {
        self.stream.sock.get_mut().is_open()
    }

    fn is_tls(&self) -> bool {
        true
    }
}

#[derive(Clone, Copy)]
enum Format {
    Auto,
    Json,
    KeyValue,
}

pub(super) struct ExecOptions {
    command: Vec<String>,
    columns: Vec<(String, ColumnType)>,
    timeout: Duration,
    format: Format,
}

impl ExecOptions {
    pub(super) fn parse(config: &Row) -> Result<Self, String> {
        let command = string_list(config, "command")?
            .filter(|command| !command.is_empty())
            .ok_or_else(|| "exec requires a nonempty command array".to_owned())?;
        let columns = config
            .get("columns")
            .and_then(Value::as_object)
            .filter(|columns| !columns.is_empty())
            .ok_or_else(|| "exec requires a nonempty columns object".to_owned())?;
        let mut specs = Vec::new();
        for (name, ty) in columns {
            if name == "__entity" || !valid_name(name) {
                return Err(format!("invalid exec column {name}"));
            }
            let ty = match ty.as_str() {
                Some("utf8") => UTF8,
                Some("int64") => INT,
                Some("float64") => FLOAT,
                Some("bool") => BOOL,
                _ => return Err(format!("invalid type for exec column {name}")),
            };
            specs.push((name.clone(), ty));
        }
        let format = match config.get("format") {
            None => Format::Auto,
            Some(Value::String(format)) if format == "json" => Format::Json,
            Some(Value::String(format)) if format == "key=value" => Format::KeyValue,
            _ => return Err("exec format must be json or key=value".to_owned()),
        };
        Ok(Self {
            command,
            columns: specs,
            timeout: positive_duration(config, "timeout", Duration::from_secs(5))?,
            format,
        })
    }

    pub(super) fn fields(&self) -> Vec<FieldSpec> {
        self.columns
            .iter()
            .map(|(name, ty)| FieldSpec {
                name: name.clone(),
                ty: *ty,
                unit: "",
                identity: false,
            })
            .collect()
    }
}

fn valid_name(name: &str) -> bool {
    let mut bytes = name.bytes();
    name.len() <= 64
        && bytes
            .next()
            .is_some_and(|byte| byte.is_ascii_alphabetic() || byte == b'_')
        && bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

pub(super) fn exec(options: &ExecOptions) -> Sample {
    let stdout = run_command(options)?;
    let output =
        std::str::from_utf8(&stdout).map_err(|_| "exec output must be UTF-8".to_owned())?;
    let mut rows = Vec::new();
    for (number, line) in output.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let json = matches!(options.format, Format::Json)
            || (matches!(options.format, Format::Auto) && line.starts_with('{'));
        let invalid = || format!("invalid exec output on line {}", number + 1);
        let mut parsed = if json {
            serde_json::from_str::<Row>(line).map_err(|_| invalid())?
        } else {
            let mut fields = Row::new();
            for entry in words(line) {
                let (name, value) = entry.split_once('=').ok_or_else(invalid)?;
                if fields.insert(name.to_owned(), value.into()).is_some() {
                    return Err(invalid());
                }
            }
            fields
        };
        let mut row = Row::new();
        for (name, ty) in &options.columns {
            if let Some(value) = parsed.remove(name) {
                row.insert(name.clone(), typed(value, *ty, json).ok_or_else(invalid)?);
            }
        }
        if row.is_empty() {
            return Err(invalid());
        }
        if rows.len() == MAX_LINES {
            return Err(format!("exec output exceeds {MAX_LINES} lines"));
        }
        entity(&mut row, &rows.len().to_string());
        rows.push(row);
    }
    Ok(rows)
}

fn typed(value: Value, ty: ColumnType, json: bool) -> Option<Value> {
    let string = value.as_str();
    match (ty, json) {
        (ColumnType::Utf8, _) => string.map(Value::from),
        (ColumnType::Int64, true) => value.as_i64().map(Value::from),
        (ColumnType::Int64, false) => string?.parse::<i64>().ok().map(Value::from),
        (ColumnType::Float64, true) => value
            .as_f64()
            .filter(|value| value.is_finite())
            .map(Value::from),
        (ColumnType::Float64, false) => string?
            .parse::<f64>()
            .ok()
            .filter(|value| value.is_finite())
            .map(Value::from),
        (ColumnType::Bool, true) => value.as_bool().map(Value::from),
        (ColumnType::Bool, false) => string?.parse::<bool>().ok().map(Value::from),
    }
}

#[cfg(target_os = "linux")]
fn run_command(options: &ExecOptions) -> Result<Vec<u8>, String> {
    use std::{
        os::{fd::AsRawFd, unix::process::CommandExt},
        process::{Child, Command, Stdio},
    };

    struct Group(Child);
    impl Drop for Group {
        fn drop(&mut self) {
            // Keep the leader unreaped until after signaling so its process ID remains reserved.
            unsafe { libc::kill(-(self.0.id() as i32), libc::SIGKILL) };
            let _ = self.0.wait();
        }
    }

    let executable = &options.command[0];
    let deadline = Instant::now() + options.timeout;
    let mut child = Group(
        Command::new(executable)
            .args(&options.command[1..])
            .env_clear()
            .env(
                "PATH",
                std::env::var_os("PATH").unwrap_or_else(|| "/usr/bin:/bin".into()),
            )
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .process_group(0)
            .spawn()
            .map_err(|error| format!("cannot start exec command: {error}"))?,
    );
    let mut pipe = child
        .0
        .stdout
        .take()
        .ok_or_else(|| "missing exec output pipe".to_owned())?;
    let fd = pipe.as_raw_fd();
    // The stdout pipe belongs to this function. Nonblocking I/O keeps descendants
    // which retain stdout from delaying the timeout or a completed command.
    if unsafe { libc::fcntl(fd, libc::F_SETFL, libc::O_NONBLOCK) } == -1 {
        return Err("cannot configure exec output pipe".to_owned());
    }
    let mut stdout = Vec::new();
    let mut buffer = [0; 4096];
    let mut pipe_closed = false;
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err("exec command timed out".to_owned());
        }
        let mut status: libc::siginfo_t = unsafe { std::mem::zeroed() };
        // WNOWAIT reports completion while retaining the leader's PID for cleanup.
        let result = unsafe {
            libc::waitid(
                libc::P_PID,
                child.0.id(),
                &mut status,
                libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
            )
        };
        if result == -1 {
            if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err("cannot check exec command status".to_owned());
        }
        let done = unsafe { status.si_pid() } != 0;
        if done {
            // Stop any children which inherited the pipe before draining the final bytes.
            unsafe { libc::kill(-(child.0.id() as i32), libc::SIGKILL) };
        }
        if !pipe_closed {
            loop {
                match pipe.read(&mut buffer) {
                    Ok(0) => {
                        pipe_closed = true;
                        break;
                    }
                    Ok(count) => {
                        if stdout.len() + count > MAX_OUTPUT {
                            return Err(format!("exec output exceeds {MAX_OUTPUT} bytes"));
                        }
                        stdout.extend_from_slice(&buffer[..count]);
                    }
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                    Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                    Err(_) => return Err("cannot read exec command output".to_owned()),
                }
            }
        }
        if done {
            return if status.si_code == libc::CLD_EXITED && unsafe { status.si_status() } == 0 {
                Ok(stdout)
            } else {
                Err("exec command exited unsuccessfully".to_owned())
            };
        }
        if pipe_closed {
            std::thread::sleep(remaining.min(Duration::from_millis(10)));
        } else {
            let mut poll = libc::pollfd {
                fd,
                events: libc::POLLIN,
                revents: 0,
            };
            // poll can return early on signal delivery. The loop rechecks the deadline.
            unsafe { libc::poll(&mut poll, 1, remaining.as_millis().clamp(1, 10) as i32) };
        }
    }
}

#[cfg(not(target_os = "linux"))]
fn run_command(_: &ExecOptions) -> Result<Vec<u8>, String> {
    Err("exec requires Linux".to_owned())
}
