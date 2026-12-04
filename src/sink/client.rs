use crate::{Result, config::TargetConfig};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::File,
    io::BufReader,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use ureq::{
    Agent,
    tls::{Certificate, RootCerts, TlsConfig},
};
use url::{Host, Url};
use uuid::Uuid;

pub(super) const MAX_BODY: usize = 8 * 1024 * 1024;
pub(super) const MAX_ROWS: usize = 10_000;

#[derive(Debug)]
pub(super) enum Error {
    /// A reply to this request. `rejected` decisions are definitive.
    Remote {
        status: u16,
        error: RemoteError,
    },
    /// An error reply that names no request: Nabedra refused the HTTP request before
    /// reading it as an operation (a bad token, overload). Never a decision on the
    /// operation, so the request stays buffered and is tried again.
    Unattributed {
        status: u16,
        error: RemoteError,
    },
    Uncertain(String),
}

impl Error {
    pub(super) fn rejected(&self, expected_status: u16, code: &str) -> bool {
        matches!(self, Self::Remote { status, error }
            if *status == expected_status && error.code == code && error.outcome == "not_applied")
    }

    /// The server's message of a reply to this request, or "".
    pub(super) fn message(&self) -> &str {
        match self {
            Self::Remote { error, .. } => &error.message,
            _ => "",
        }
    }

    pub(super) fn message_is(&self, status: u16, code: &str, message: &str) -> bool {
        self.rejected(status, code)
            && matches!(self, Self::Remote { error, .. } if error.message == message)
    }

    pub(super) fn duplicate_key(&self) -> bool {
        self.message_is(409, "conflict", "duplicate primary key")
            || self.message_is(409, "conflict", "primary key already exists")
    }

    /// A definite refusal of this exact request: a reply that names this request ID,
    /// says `not_applied`, and has a 4xx status that is not about the credentials (401,
    /// 403) or about load (408, 429). Nabedra records such a reply as the request's
    /// terminal decision and answers every later attempt with the same ID with the same
    /// reply (`engine/identified.rs`: 400, 404, 409 and 413 decisions are stored and
    /// replayed), so the ID can never succeed. Nothing of the request was applied, so its
    /// rows may be sent again under a new ID.
    pub(super) fn refused_for_good(&self) -> bool {
        matches!(self, Self::Remote { status, error }
            if error.outcome == "not_applied"
                && (400..500).contains(status)
                && !matches!(status, 401 | 403 | 408 | 429))
    }

    /// The target refused the credentials: HTTP 401, or 403 if a server or gateway
    /// ever sends it, in Nabedra's error shape.
    pub(super) fn token_rejected(&self) -> bool {
        matches!(self, Self::Remote { status, .. } | Self::Unattributed { status, .. }
            if matches!(status, 401 | 403))
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Remote { status, error } => {
                write!(
                    f,
                    "Nabedra HTTP {status} ({}, {})",
                    shown(&error.code),
                    shown(&error.outcome)
                )?;
                if !error.message.is_empty() {
                    write!(f, ": {}", shown(&error.message))?;
                }
                Ok(())
            }
            Self::Unattributed { status: 401, error } if error.code == "unauthorized" => {
                f.write_str("Nabedra rejected the token (HTTP 401 unauthorized)")
            }
            Self::Unattributed { status, error } => write!(
                f,
                "Nabedra refused the request before reading it: HTTP {status} ({}, {}): {}",
                shown(&error.code),
                shown(&error.outcome),
                shown(&error.message)
            ),
            Self::Uncertain(message) => f.write_str(message),
        }
    }
}

impl std::error::Error for Error {}

/// The longest piece of server-authored text an error repeats.
const MAX_SHOWN: usize = 160;

/// Server-authored text as it may appear in an error, the log and `status`: at most
/// [`MAX_SHOWN`] characters, with control characters (line breaks, terminal escapes)
/// replaced. Nabedra's messages are fixed phrases such as "operation schema changed
/// after admission". The text comes only from the reply body, never from the request,
/// whose token travels in a header the monitor never prints.
fn shown(text: &str) -> std::borrow::Cow<'_, str> {
    if text.chars().count() <= MAX_SHOWN && !text.chars().any(char::is_control) {
        return text.into();
    }
    let mut out: String = text
        .chars()
        .take(MAX_SHOWN)
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect();
    if text.chars().count() > MAX_SHOWN {
        out.push('…');
    }
    out.into()
}

#[derive(Debug, Deserialize)]
pub(super) struct RemoteError {
    code: String,
    message: String,
    outcome: String,
}

#[derive(Serialize)]
struct Envelope<'a, T> {
    request_id: Uuid,
    operation: &'a str,
    payload: T,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Success<'a> {
    request_id: Uuid,
    #[serde(borrow)]
    data: &'a serde_json::value::RawValue,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Failure {
    request_id: Option<Uuid>,
    error: RemoteError,
}

/// A table descriptor. Fields added by newer servers, such as `column_ids`, are ignored.
#[derive(Debug, Clone, Deserialize)]
pub(super) struct Descriptor {
    pub id: Uuid,
    pub name: String,
    pub schema: BTreeMap<String, String>,
    pub key: String,
    #[serde(default)]
    pub nullable_columns: BTreeSet<String>,
}

#[derive(Serialize)]
struct ByName<'a> {
    name: &'a str,
}

#[derive(Serialize)]
struct ById {
    table_id: Uuid,
}

pub struct Client {
    agent: Agent,
    operations: String,
    readiness: String,
    authorization: String,
    database: Option<String>,
    pub(super) identity: String,
    /// Set when the monitor is asked to stop: a table ensure then gives up between
    /// requests instead of finishing its reconcile rounds.
    stop: Option<Arc<AtomicBool>>,
}

impl Client {
    pub fn destination_id(&self) -> &str {
        &self.identity
    }

    /// Give up table ensures as soon as `stop` is set.
    pub fn interrupt_on(&mut self, stop: Arc<AtomicBool>) {
        self.stop = Some(stop);
    }

    pub(super) fn interrupted(&self) -> bool {
        self.stop
            .as_ref()
            .is_some_and(|stop| stop.load(Ordering::Relaxed))
    }

    pub fn new(target: &TargetConfig) -> Result<Self> {
        let url = Url::parse(&target.url)?;
        let local = match url.host() {
            Some(Host::Domain(name)) => name == "localhost",
            Some(Host::Ipv4(address)) => address.is_loopback(),
            Some(Host::Ipv6(address)) => address.is_loopback(),
            None => false,
        };
        if !(url.scheme() == "https" || (url.scheme() == "http" && local))
            || url.host().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err("target must be an HTTPS URL or a loopback HTTP URL".into());
        }
        let mut settings = Agent::config_builder()
            .http_status_as_error(false)
            .max_redirects(0)
            .timeout_global(Some(Duration::from_secs(30)))
            .timeout_connect(Some(Duration::from_secs(5)));
        if local {
            settings = settings.proxy(None);
        }
        if url.scheme() == "https" {
            let native = rustls_native_certs::load_native_certs();
            let mut certificates = native.certs;
            if let Some(path) = &target.ca_file {
                let mut file = BufReader::new(File::open(path)?);
                let additional =
                    rustls_pemfile::certs(&mut file).collect::<std::io::Result<Vec<_>>>()?;
                if additional.is_empty() {
                    return Err("target CA file contains no certificates".into());
                }
                certificates.extend(additional);
            }
            if !certificates.is_empty() {
                let roots = RootCerts::from(
                    certificates
                        .iter()
                        .map(|cert| Certificate::from_der(cert).to_owned()),
                );
                settings = settings.tls_config(TlsConfig::builder().root_certs(roots).build());
            }
        }
        let base = url.as_str().trim_end_matches('/');
        let operations = format!("{base}/v1/operations");
        let identity = super::digest(&serde_json::to_vec(&(&operations, &target.database))?);
        Ok(Self {
            agent: Agent::new_with_config(settings.build()),
            operations,
            readiness: format!("{base}/health/ready"),
            authorization: format!("Bearer {}", target.token),
            database: target.database.clone(),
            identity,
            stop: None,
        })
    }

    pub fn probe(&mut self) -> Result<Value> {
        let mut readiness = self.agent.get(&self.readiness).call()?;
        if readiness.status().as_u16() != 200 {
            return Err(format!("target readiness returned HTTP {}", readiness.status()).into());
        }
        let mut version = server_version(&readiness);
        let readiness_body = readiness
            .body_mut()
            .with_config()
            .limit(4096)
            .read_to_vec()?;
        if version.is_none() {
            version = serde_json::from_slice::<Value>(&readiness_body)
                .ok()
                .and_then(|value| value["version"].as_str().map(str::to_owned));
        }
        #[derive(Deserialize)]
        struct Page {
            entries: Vec<Membership>,
        }
        #[derive(Deserialize)]
        struct Membership {
            name: String,
            table_id: Uuid,
        }
        let request_id = Uuid::new_v4();
        let bytes = serde_json::to_vec(&Envelope {
            request_id,
            operation: "table.list_page",
            payload: json!({"limit": 1}),
        })?;
        let (page, reply_version) = self.send::<Page>(request_id, &bytes)?;
        if page.entries.len() > 1
            || page
                .entries
                .iter()
                .any(|e| e.name.is_empty() || e.table_id.is_nil())
        {
            return Err("Nabedra returned an invalid table membership page".into());
        }
        Ok(json!({
            "ready": true,
            "authenticated": true,
            "server_version": version.or(reply_version),
            "max_batch_rows": MAX_ROWS,
            "max_request_bytes": MAX_BODY,
        }))
    }

    /// Validate write permission with a scratch table, without touching monitor tables.
    pub fn probe_write(&mut self) -> Result<Value> {
        let mut result = self.probe()?;
        let name = format!("_nabedra_monitor_probe_{}", Uuid::new_v4().simple());
        let schema: BTreeMap<String, String> =
            [("id".to_owned(), "utf8".to_owned())].into_iter().collect();
        let scratch = |table: &Descriptor| {
            table.name == name && !table.id.is_nil() && table.schema == schema && table.key == "id"
        };
        let created = self.operation::<Descriptor>(
            "table.create",
            json!({"name": name, "schema": schema, "key": "id", "format": "parquet"}),
        );
        let table = match created {
            Ok(table) => table,
            Err(error) => {
                if let Ok(Some(table)) = self.describe(&name)
                    && scratch(&table)
                {
                    let _ = self.drop_table(table.id);
                }
                return Err(error.into());
            }
        };
        if !scratch(&table) {
            return Err("target returned a different table to the write probe".into());
        }
        self.drop_table(table.id)?;
        result["can_create_tables"] = Value::Bool(true);
        Ok(result)
    }

    pub(super) fn describe(&self, name: &str) -> Result<Option<Descriptor>> {
        match self.operation("table.describe", ByName { name }) {
            Err(error) if error.rejected(404, "not_found") => Ok(None),
            response => Ok(Some(response?)),
        }
    }

    fn drop_table(&self, table_id: Uuid) -> std::result::Result<(), Error> {
        match self.operation("table.drop", ById { table_id }) {
            Err(error) if error.rejected(404, "not_found") => Ok(()),
            result => result,
        }
    }

    pub(super) fn operation<T: DeserializeOwned>(
        &self,
        operation: &str,
        payload: impl Serialize,
    ) -> std::result::Result<T, Error> {
        let request_id = Uuid::new_v4();
        let bytes = serde_json::to_vec(&Envelope {
            request_id,
            operation,
            payload,
        })
        .map_err(|_| Error::Uncertain("could not encode the Nabedra operation".into()))?;
        self.send(request_id, &bytes).map(|(data, _)| data)
    }

    pub(super) fn send<T: DeserializeOwned>(
        &self,
        request_id: Uuid,
        bytes: &[u8],
    ) -> std::result::Result<(T, Option<String>), Error> {
        if bytes.len() > MAX_BODY {
            return Err(Error::Uncertain(
                "Nabedra operation exceeds the request byte limit".into(),
            ));
        }
        let mut request = self
            .agent
            .post(&self.operations)
            .header("authorization", &self.authorization)
            .header("content-type", "application/json");
        if let Some(database) = &self.database {
            request = request.header("x-nabedra-database", database);
        }
        let mut response = request.send(bytes).map_err(|_| {
            Error::Uncertain("Nabedra connection failed before a reply was verified".into())
        })?;
        let status = response.status().as_u16();
        let version = server_version(&response);
        let invalid = || {
            Error::Uncertain(format!(
                "Nabedra returned an invalid HTTP {status} operation reply"
            ))
        };
        let body = response
            .body_mut()
            .with_config()
            .limit(MAX_BODY as u64)
            .read_to_vec()
            .map_err(|_| invalid())?;
        if status != 200 {
            let failure: Failure = serde_json::from_slice(&body).map_err(|_| invalid())?;
            return Err(match failure.request_id {
                Some(id) if id == request_id => Error::Remote {
                    status,
                    error: failure.error,
                },
                Some(_) => return Err(invalid()),
                // Nabedra refuses a body over 8 MiB while reading it, before it knows the
                // request id. That refusal is definitive: nothing of the request was read,
                // so it is handled like any other 413 (split, or reject a single row).
                // The monitor checks the size first, so this needs a proxy that grows the
                // body or a server with a smaller limit.
                None if status == 413
                    && failure.error.code == "limit_exceeded"
                    && failure.error.outcome == "not_applied" =>
                {
                    Error::Remote {
                        status,
                        error: failure.error,
                    }
                }
                None => Error::Unattributed {
                    status,
                    error: failure.error,
                },
            });
        }
        let success: Success = serde_json::from_slice(&body).map_err(|_| invalid())?;
        if success.request_id != request_id {
            return Err(invalid());
        }
        let data = serde_json::from_str(success.data.get()).map_err(|_| invalid())?;
        Ok((data, version))
    }
}

fn server_version(response: &ureq::http::Response<ureq::Body>) -> Option<String> {
    response
        .headers()
        .get("x-nabedra-version")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned)
}
