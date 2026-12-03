use crate::{Result, config::TargetConfig};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::{collections::BTreeMap, fs::File, io::BufReader, time::Duration};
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
    Remote { status: u16, error: RemoteError },
    Uncertain(String),
}

impl Error {
    pub(super) fn rejected(&self, expected_status: u16, code: &str) -> bool {
        matches!(self, Self::Remote { status, error }
            if *status == expected_status && error.code == code && error.outcome == "not_applied")
    }

    pub(super) fn duplicate_key(&self) -> bool {
        self.rejected(409, "conflict")
            && matches!(self, Self::Remote { error, .. }
                if matches!(error.message.as_str(), "duplicate primary key" | "primary key already exists"))
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Remote { status, error } => {
                write!(
                    f,
                    "Nabedra HTTP {status} ({}, {})",
                    error.code, error.outcome
                )
            }
            Self::Uncertain(message) => f.write_str(message),
        }
    }
}

impl std::error::Error for Error {}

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

#[derive(Debug, Clone, Deserialize)]
pub(super) struct Descriptor {
    pub id: Uuid,
    pub name: String,
    pub schema: BTreeMap<String, String>,
    pub key: String,
    pub format: String,
    #[serde(default)]
    pub nullable_columns: Vec<String>,
}

#[derive(Serialize)]
struct Create<'a> {
    name: &'a str,
    schema: &'a BTreeMap<String, String>,
    key: &'static str,
    format: &'static str,
}

#[derive(Serialize)]
struct ByName<'a> {
    name: &'a str,
}

#[derive(Serialize)]
pub(super) struct ById {
    pub table_id: Uuid,
}

#[derive(Serialize)]
struct RowKey<'a> {
    table_id: Uuid,
    key: &'a str,
}

#[derive(Serialize)]
struct RowValue<'a, T> {
    table_id: Uuid,
    row: &'a T,
}

pub struct Client {
    agent: Agent,
    operations: String,
    readiness: String,
    authorization: String,
    database: Option<String>,
    pub(super) identity: String,
}

impl Client {
    pub fn destination_id(&self) -> &str {
        &self.identity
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

    /// Validate write permission without touching any monitor-owned data.
    pub fn probe_write(&mut self) -> Result<Value> {
        let mut result = self.probe()?;
        let name = format!("_nabedra_monitor_probe_{}", Uuid::new_v4().simple());
        let schema = [("id".to_owned(), "utf8".to_owned())].into_iter().collect();
        let table = match self.table(&name, &schema) {
            Ok(table) => table,
            Err(error) => {
                if let Ok(Some(table)) = self.describe(&name)
                    && super::registry::matches(&table, &name, &schema)
                {
                    let _ = self.drop_table(table.id);
                }
                return Err(error);
            }
        };
        if !super::registry::matches(&table, &name, &schema) {
            return Err("target returned a different table to the write probe".into());
        }
        self.drop_table(table.id)?;
        result["can_create_tables"] = Value::Bool(true);
        Ok(result)
    }

    pub fn tables(&mut self, prefix: &str) -> Result<Value> {
        let name = format!("{prefix}tables");
        let Some(table) = self.describe(&name)? else {
            return Ok(json!([]));
        };
        if !super::registry::matches(&table, &name, &super::registry::schema()) {
            return Err(format!("monitor registry {name} has a different schema").into());
        }
        Ok(serde_json::to_value(super::registry::list(
            self, table.id,
        )?)?)
    }

    pub(super) fn describe(&self, name: &str) -> Result<Option<Descriptor>> {
        match self.operation("table.describe", ByName { name }) {
            Err(error) if error.rejected(404, "not_found") => Ok(None),
            response => Ok(Some(response?)),
        }
    }

    pub(super) fn table(
        &self,
        name: &str,
        schema: &BTreeMap<String, String>,
    ) -> Result<Descriptor> {
        if let Some(descriptor) = self.describe(name)? {
            return Ok(descriptor);
        }
        let payload = Create {
            name,
            schema,
            key: "id",
            format: "parquet",
        };
        match self.operation("table.create", payload) {
            Ok(descriptor) => Ok(descriptor),
            Err(error) if error.rejected(409, "conflict") => {
                self.describe(name)?.ok_or_else(|| error.into())
            }
            Err(error) => Err(error.into()),
        }
    }

    pub(super) fn get(
        &self,
        table_id: Uuid,
        key: &str,
    ) -> std::result::Result<Option<Value>, Error> {
        self.operation("table.get", RowKey { table_id, key })
    }

    pub(super) fn insert<T: Serialize>(
        &self,
        table_id: Uuid,
        row: &T,
    ) -> std::result::Result<(), Error> {
        self.operation("table.insert", RowValue { table_id, row })
    }

    pub(super) fn delete(&self, table_id: Uuid, key: &str) -> std::result::Result<bool, Error> {
        self.operation("table.delete", RowKey { table_id, key })
    }

    pub(super) fn drop_table(&self, table_id: Uuid) -> std::result::Result<(), Error> {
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
            if failure.request_id != Some(request_id) {
                return Err(invalid());
            }
            return Err(Error::Remote {
                status,
                error: failure.error,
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
