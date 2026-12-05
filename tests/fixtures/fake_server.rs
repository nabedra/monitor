#![allow(dead_code)]
//! A fake Nabedra Database 0.5.1 HTTP server for the monitor's integration tests.
//!
//! It follows the public wire contract in `server/protocol/src/protocol.rs` of the
//! database repository, with the real error codes, statuses and messages, for what the
//! monitor depends on: `table.create` (with `nullable_columns`), `table.describe`,
//! `table.add_column`, `table.drop`, `table.insert_many`, `table.list_page` and
//! `query.collect` (an `or` of `eq` filters). It is multi-threaded, sends no version
//! header, answers readiness with an empty body, and replays a mutation's recorded
//! decision when the same request id and body arrive again. Operations the monitor
//! never calls are answered with `unsupported_operation`.
//!
//! Where it is still a simplification, see the list in `tests/fixtures/README.md`.

use nabedra_monitor::{config::TargetConfig, sink::Client};
use serde_json::{Map, Value, json};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, VecDeque},
    io::{BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread::{self, JoinHandle},
    time::Duration,
};
use uuid::Uuid;

pub const TOKEN: &str = "fixture";
pub const DATABASE: &str = "monitor-test";
pub const MAX_BODY_BYTES: usize = 8 * 1024 * 1024;
pub const MAX_BATCH_ROWS: usize = 10_000;
pub const MAX_SCHEMA_COLUMNS: usize = 128;
/// The first of the real server's two 413 messages that depend on its load.
pub const CAPACITY_MESSAGE: &str = "worker resource limit exceeded";
/// The second.
pub const CAPACITY_STORAGE_MESSAGE: &str = "worker storage capacity unavailable";

/// What the next `table.insert_many` does after the server has decided it.
#[derive(Clone, Copy, Debug)]
pub enum Fault {
    /// Decide and record the request, then close the connection without a reply.
    Disconnect,
    /// Reply 503 `outcome_unknown`.
    Unknown,
    /// Reply with a count one lower than the rows written.
    Partial,
    /// Reply 200 with another request id.
    WrongIdentity,
}

pub type Rows = BTreeMap<String, Map<String, Value>>;

pub struct Table {
    pub id: String,
    pub name: String,
    pub key: String,
    pub schema: BTreeMap<String, String>,
    pub nullable: BTreeSet<String>,
    pub column_ids: BTreeMap<String, u64>,
    pub next_column_id: u64,
    /// Bumped by every schema change. An `add_column` that was admitted at an older
    /// version is answered 409 "operation schema changed after admission".
    pub version: u64,
    pub rows: Rows,
}

impl Table {
    pub fn descriptor(&self) -> Value {
        let mut descriptor = json!({
            "id": self.id, "name": self.name, "schema": self.schema,
            "key": self.key, "format": "parquet", "column_ids": self.column_ids,
        });
        if !self.nullable.is_empty() {
            descriptor["nullable_columns"] = json!(self.nullable);
        }
        descriptor
    }
}

/// One operation request as the server saw it.
#[derive(Clone)]
pub struct Recorded {
    pub operation: String,
    pub body: Vec<u8>,
    /// 0 when the server closed the connection without a reply.
    pub status: u16,
}

type Hook = Box<dyn FnOnce(&mut State) + Send>;

/// A standing refusal for `table.insert_many` requests that match it: the server keeps
/// refusing them, not applied and recorded for the request id like every decision, until
/// the test removes the rule or `remaining` runs out (`usize::MAX` means never).
#[derive(Clone)]
pub struct Refusal {
    /// Only requests for this table name, or any table when `None`.
    pub table: Option<String>,
    /// Only requests with a row whose key column holds this value, or any when `None`.
    pub key: Option<String>,
    pub status: u16,
    pub code: &'static str,
    pub message: String,
    pub remaining: usize,
}

impl Refusal {
    /// Refuse every write of `table` for ever.
    pub fn table(table: &str, status: u16, code: &'static str, message: &str) -> Self {
        Self {
            table: Some(table.to_owned()),
            key: None,
            status,
            code,
            message: message.to_owned(),
            remaining: usize::MAX,
        }
    }

    /// Refuse every write with a row whose key is `key`, for ever.
    pub fn row(key: &str, status: u16, code: &'static str, message: &str) -> Self {
        Self {
            table: None,
            key: Some(key.to_owned()),
            status,
            code,
            message: message.to_owned(),
            remaining: usize::MAX,
        }
    }

    pub fn times(mut self, remaining: usize) -> Self {
        self.remaining = remaining;
        self
    }
}

pub struct State {
    pub names: BTreeMap<String, String>,
    pub tables: HashMap<String, Table>,
    pub requests: Vec<Recorded>,
    /// Request id to (body, status, reply) for every decided mutation.
    pub decisions: HashMap<String, (Vec<u8>, u16, Value)>,
    /// A smaller row cap than the real 10,000, answered like the real one.
    pub row_limit: Option<usize>,
    /// A smaller byte cap for one `table.insert_many`, answered like the engine answers a
    /// mutation it cannot hold: 413 `limit_exceeded` "mutation memory limit".
    /// (The body limit has no request id in its reply: see `body_limit`.)
    pub byte_limit: Option<usize>,
    /// A smaller body cap than the real 8 MiB, answered like the real one: 413
    /// `limit_exceeded` "request body exceeds 8 MiB" with `request_id: null`, because the
    /// server refuses the body while reading it, before it knows the request id.
    pub body_limit: Option<usize>,
    /// Replies for the next operation requests, one per request, sent with
    /// `request_id: null` before the operation is read (a 429 or 503 from overload, a 403
    /// from a gateway). The operation is not applied and no decision is recorded; the
    /// request shows up as `<refused>`.
    pub refusals: VecDeque<(u16, &'static str, String)>,
    /// The next this many `table.add_column` requests are answered 409 `conflict`
    /// "operation schema changed after admission" and not applied, as when a concurrent
    /// schema change landed between admission and execution.
    pub schema_changed: usize,
    /// The next this many `table.insert_many` requests for an existing table are answered
    /// 409 `conflict` "operation schema changed after admission" and not applied, as the
    /// real server does when another client changed the schema (a `table.drop_column`)
    /// between admission and execution. Like every mutation's decision, it is recorded
    /// for the request id: the same id and body replay the same 409 forever.
    pub insert_conflicts: usize,
    /// The next this many `table.insert_many` requests for an existing table are answered
    /// 413 `limit_exceeded` with [`State::capacity_message`] and not applied, as the real
    /// server does when its worker cannot grant memory or storage: a reply about the
    /// server's load, not about the request. `usize::MAX` means until a test sets it to
    /// 0. Like every mutation's decision it is recorded for the request id: the same id
    /// and body replay the same 413 forever, and only a fresh id is decided afresh.
    pub capacity: usize,
    /// What a capacity refusal says. The real server words it "worker resource limit
    /// exceeded" or "worker storage capacity unavailable".
    pub capacity_message: String,
    /// Definite refusals for the next `table.insert_many` requests for an existing table,
    /// one per request, in the real error shape with the request id, not applied and
    /// recorded for the request id like the 409 above. A test uses it for any other
    /// status and message (an unknown 409, a size 413, a long message).
    pub insert_refusals: VecDeque<(u16, &'static str, String)>,
    /// Standing refusals, checked before `insert_refusals`: the first rule that matches a
    /// `table.insert_many` for an existing table answers it (see [`Refusal`]).
    pub standing_refusals: Vec<Refusal>,
    /// Hold the reply to every `table.insert_many` for this long after the request has
    /// been decided (and applied, if it was accepted), polling so that a test may end the
    /// hold early by setting this to `None`: a write whose outcome the sender never learns.
    pub hold_writes: Option<Duration>,
    /// A pause before the named operation is handled (with the state unlocked), for
    /// every request of it: a slow server.
    pub delays: BTreeMap<String, Duration>,
    /// The operation of every request, noted when it arrives, before any delay.
    pub arrived: Vec<String>,
    /// Simulates admission: an `add_column` waits up to this long (random) between being
    /// admitted and being applied, with the state unlocked, and is answered 409 as above
    /// if another schema change was applied to the table meanwhile. Concurrent clients
    /// then really race, as against the real server.
    pub admission_pause: Option<Duration>,
    pub fault: Option<Fault>,
    pub stall: Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>,
    /// Run once before the next request for the named operation is handled. This is how
    /// a test plays another host that got there first.
    pub hooks: Vec<(String, Hook)>,
    pub token: String,
    pub database: Option<String>,
    /// Requests that broke the wire contract, such as a wrong route or content type.
    pub violations: Vec<String>,
    /// The real server sends no version header. A test sets this to see how the monitor
    /// reports a version.
    pub version_header: Option<String>,
}

impl State {
    fn new() -> Self {
        Self {
            names: BTreeMap::new(),
            tables: HashMap::new(),
            requests: Vec::new(),
            decisions: HashMap::new(),
            row_limit: None,
            byte_limit: None,
            body_limit: None,
            refusals: VecDeque::new(),
            schema_changed: 0,
            insert_conflicts: 0,
            capacity: 0,
            capacity_message: CAPACITY_MESSAGE.to_owned(),
            insert_refusals: VecDeque::new(),
            standing_refusals: Vec::new(),
            hold_writes: None,
            delays: BTreeMap::new(),
            arrived: Vec::new(),
            admission_pause: None,
            fault: None,
            stall: None,
            hooks: Vec::new(),
            token: TOKEN.to_owned(),
            database: Some(DATABASE.to_owned()),
            violations: Vec::new(),
            version_header: None,
        }
    }

    pub fn by_name(&self, name: &str) -> &Table {
        &self.tables[&self.names[name]]
    }

    pub fn by_name_opt(&self, name: &str) -> Option<&Table> {
        self.names.get(name).map(|id| &self.tables[id])
    }

    pub fn by_name_mut(&mut self, name: &str) -> &mut Table {
        self.tables.get_mut(&self.names[name]).unwrap()
    }

    pub fn has_table(&self, name: &str) -> bool {
        self.names.contains_key(name)
    }

    /// Create a table directly, as another client would have. Returns its id.
    pub fn add_table(
        &mut self,
        name: &str,
        key: &str,
        schema: &[(&str, &str)],
        nullable: &[&str],
    ) -> String {
        let id = Uuid::new_v4().to_string();
        let schema: BTreeMap<String, String> = schema
            .iter()
            .map(|(column, ty)| ((*column).to_owned(), (*ty).to_owned()))
            .collect();
        let column_ids = schema
            .keys()
            .enumerate()
            .map(|(index, column)| (column.clone(), index as u64 + 1))
            .collect();
        let next_column_id = schema.len() as u64 + 1;
        self.names.insert(name.to_owned(), id.clone());
        self.tables.insert(
            id.clone(),
            Table {
                id: id.clone(),
                name: name.to_owned(),
                key: key.to_owned(),
                schema,
                nullable: nullable.iter().map(|column| (*column).to_owned()).collect(),
                column_ids,
                next_column_id,
                version: 0,
                rows: BTreeMap::new(),
            },
        );
        id
    }

    /// Drop a table directly, as another client would have.
    pub fn drop_table(&mut self, name: &str) {
        let id = self.names.remove(name).unwrap();
        self.tables.remove(&id);
    }

    /// Add a column directly, as another client would have. `nullable` false adds a
    /// required column, which the real operation never does.
    pub fn add_column(&mut self, name: &str, column: &str, ty: &str, nullable: bool) {
        let table = self.by_name_mut(name);
        table.schema.insert(column.to_owned(), ty.to_owned());
        table
            .column_ids
            .insert(column.to_owned(), table.next_column_id);
        table.next_column_id += 1;
        table.version += 1;
        if nullable {
            table.nullable.insert(column.to_owned());
        }
    }

    pub fn operations(&self, operation: &str) -> Vec<&Recorded> {
        self.requests
            .iter()
            .filter(|request| request.operation == operation)
            .collect()
    }

    pub fn count(&self, operation: &str) -> usize {
        self.operations(operation).len()
    }

    /// The bodies of every `table.insert_many` request, in arrival order.
    pub fn writes(&self) -> Vec<Vec<u8>> {
        self.operations("table.insert_many")
            .into_iter()
            .map(|request| request.body.clone())
            .collect()
    }

    /// The rows stored in a table, in key order.
    pub fn rows(&self, name: &str) -> Vec<Map<String, Value>> {
        self.by_name(name).rows.values().cloned().collect()
    }
}

pub struct Server {
    pub address: SocketAddr,
    pub state: Arc<Mutex<State>>,
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl Server {
    pub fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let state = Arc::new(Mutex::new(State::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let (shared, halt) = (Arc::clone(&state), Arc::clone(&stop));
        let thread = thread::spawn(move || {
            for connection in listener.incoming() {
                if halt.load(Ordering::SeqCst) {
                    break;
                }
                let Ok(connection) = connection else { continue };
                let shared = Arc::clone(&shared);
                thread::spawn(move || serve(connection, &shared));
            }
        });
        Self {
            address,
            state,
            stop,
            thread: Some(thread),
        }
    }

    pub fn url(&self) -> String {
        format!("http://{}", self.address)
    }

    pub fn target(&self) -> TargetConfig {
        TargetConfig {
            url: self.url(),
            database: Some(DATABASE.into()),
            token: TOKEN.into(),
            ca_file: None,
        }
    }

    pub fn client(&self) -> Client {
        Client::new(&self.target()).unwrap()
    }

    pub fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap()
    }

    /// Hold the reply to the next `table.insert_many` until `release` is sent.
    pub fn stall_next_write(&self) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
        let (entered, arrived) = mpsc::channel();
        let (release, stalled) = mpsc::channel();
        self.lock().stall = Some((entered, stalled));
        (arrived, release)
    }

    pub fn count(&self, operation: &str) -> usize {
        self.lock().count(operation)
    }

    pub fn writes(&self) -> Vec<Vec<u8>> {
        self.lock().writes()
    }

    pub fn rows(&self, table: &str) -> Vec<Map<String, Value>> {
        self.lock().rows(table)
    }

    /// The number of operation requests of any kind.
    pub fn requests(&self) -> usize {
        self.lock().requests.len()
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        let _ = TcpStream::connect_timeout(&self.address, Duration::from_secs(2));
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
        if !thread::panicking() {
            let violations = self.state.lock().map(|state| state.violations.clone());
            assert!(
                violations.as_ref().is_ok_and(Vec::is_empty),
                "the monitor broke the wire contract: {violations:?}"
            );
        }
    }
}

enum Reply {
    Respond(u16, Value),
    /// Close the connection without a reply.
    Drop,
}

fn serve(mut connection: TcpStream, shared: &Mutex<State>) {
    let _ = connection.set_read_timeout(Some(Duration::from_secs(10)));
    let mut request = BufReader::new(connection.try_clone().unwrap());
    let mut line = String::new();
    if request.read_line(&mut line).unwrap_or(0) == 0 {
        return;
    }
    let route = line.trim_end().to_owned();
    let mut headers = BTreeMap::new();
    loop {
        line.clear();
        if request.read_line(&mut line).unwrap_or(0) == 0 {
            return;
        }
        if line == "\r\n" {
            break;
        }
        if let Some((key, value)) = line.trim_end().split_once(':') {
            headers.insert(key.to_ascii_lowercase(), value.trim().to_owned());
        }
    }
    if route == "GET /health/ready HTTP/1.1" {
        let version = shared.lock().unwrap().version_header.clone();
        write_reply(&mut connection, 200, None, version.as_deref());
        return;
    }
    let mut bytes = vec![
        0;
        headers
            .get("content-length")
            .map_or(0, |n| n.parse().unwrap())
    ];
    if request.read_exact(&mut bytes).is_err() {
        return;
    }
    delay(shared, &bytes);
    let admitted = admit(shared, &bytes);
    let (reply, stall, hold) = {
        let mut state = shared.lock().unwrap();
        if route != "POST /v1/operations HTTP/1.1" {
            state.violations.push(format!("unexpected route {route}"));
        }
        if headers.get("content-type").map(String::as_str) != Some("application/json") {
            state
                .violations
                .push("operation without content-type application/json".into());
        }
        if headers.contains_key("x-nabedra-version") {
            state
                .violations
                .push("monitor sent a version header".into());
        }
        let authorized = headers.get("authorization").map(String::as_str)
            == Some(format!("Bearer {}", state.token).as_str())
            && headers.get("x-nabedra-database") == state.database.as_ref();
        let reply = if authorized {
            if let Some((status, code, message)) = state.refusals.pop_front() {
                state.requests.push(Recorded {
                    operation: "<refused>".into(),
                    body: bytes,
                    status,
                });
                Reply::Respond(status, failure(None, code, &message))
            } else {
                handle(&mut state, &bytes, admitted)
            }
        } else {
            let status = 401;
            state.requests.push(Recorded {
                operation: "<unauthorized>".into(),
                body: bytes,
                status,
            });
            Reply::Respond(status, failure(None, "unauthorized", "unauthorized"))
        };
        let stall = match &reply {
            Reply::Respond(200, _) | Reply::Drop => state
                .requests
                .last()
                .is_some_and(|last| last.operation == "table.insert_many")
                .then(|| state.stall.take())
                .flatten(),
            _ => None,
        };
        let hold = state
            .requests
            .last()
            .is_some_and(|last| last.operation == "table.insert_many")
            .then_some(state.hold_writes)
            .flatten();
        (reply, stall, hold)
    };
    if let Some(hold) = hold {
        let until = std::time::Instant::now() + hold;
        while std::time::Instant::now() < until && shared.lock().unwrap().hold_writes.is_some() {
            thread::sleep(Duration::from_millis(25));
        }
    }
    if let Some((entered, release)) = stall {
        let _ = entered.send(());
        let _ = release.recv_timeout(Duration::from_secs(25));
    }
    if let Reply::Respond(status, body) = reply {
        let version = shared.lock().unwrap().version_header.clone();
        write_reply(&mut connection, status, Some(&body), version.as_deref());
    }
}

/// Wait as [`State::delays`] says for the operation of this request.
fn delay(shared: &Mutex<State>, bytes: &[u8]) {
    let pause = {
        let mut state = shared.lock().unwrap();
        let Ok(envelope) = serde_json::from_slice::<Value>(bytes) else {
            return;
        };
        let Some(operation) = envelope["operation"].as_str() else {
            return;
        };
        state.arrived.push(operation.to_owned());
        state.delays.get(operation).copied()
    };
    if let Some(pause) = pause {
        thread::sleep(pause);
    }
}

/// The admission of a `table.add_column`: the table's schema version when the request was
/// admitted, taken after a short random wait with the state unlocked (see
/// [`State::admission_pause`]).
type Admission = Option<(String, u64)>;

fn admit(shared: &Mutex<State>, bytes: &[u8]) -> Admission {
    let (id, version, pause) = {
        let state = shared.lock().unwrap();
        let pause = state.admission_pause?;
        let envelope: Value = serde_json::from_slice(bytes).ok()?;
        if envelope["operation"] != "table.add_column" {
            return None;
        }
        let id = envelope["payload"]["table_id"].as_str()?.to_owned();
        let version = state.tables.get(&id)?.version;
        (id, version, pause)
    };
    let limit = pause.as_micros().max(1) as u64;
    thread::sleep(Duration::from_micros(
        Uuid::new_v4().as_u128() as u64 % limit,
    ));
    Some((id, version))
}

fn write_reply(
    connection: &mut TcpStream,
    status: u16,
    body: Option<&Value>,
    version: Option<&str>,
) {
    let version = version.map_or_else(String::new, |v| format!("X-Nabedra-Version: {v}\r\n"));
    let body = body.map(|body| serde_json::to_vec(body).unwrap());
    let length = body.as_ref().map_or(0, Vec::len);
    let _ = write!(
        connection,
        "HTTP/1.1 {status} Fixture\r\nContent-Type: application/json\r\nContent-Length: {length}\r\n{version}Connection: close\r\n\r\n"
    );
    if let Some(body) = body {
        let _ = connection.write_all(&body);
    }
    let _ = connection.flush();
}

fn failure(id: Option<&str>, code: &str, message: &str) -> Value {
    json!({"request_id": id, "error": {"code": code, "message": message, "outcome": "not_applied"}})
}

/// An error decided by the server: status, code and message.
type Rejection = (u16, &'static str, String);

fn invalid(message: &str) -> Rejection {
    (400, "validation_error", message.to_owned())
}

fn conflict(message: &str) -> Rejection {
    (409, "conflict", message.to_owned())
}

fn not_found() -> Rejection {
    (404, "not_found", "table not found".to_owned())
}

const MUTATIONS: &[&str] = &[
    "table.create",
    "table.add_column",
    "table.drop",
    "table.insert_many",
];

fn handle(state: &mut State, bytes: &[u8], admitted: Admission) -> Reply {
    let record = |state: &mut State, operation: &str, status: u16| {
        state.requests.push(Recorded {
            operation: operation.to_owned(),
            body: bytes.to_vec(),
            status,
        });
    };
    if bytes.len() > state.body_limit.unwrap_or(MAX_BODY_BYTES) {
        record(state, "<oversized>", 413);
        return Reply::Respond(
            413,
            failure(None, "limit_exceeded", "request body exceeds 8 MiB"),
        );
    }
    let Ok(envelope) = serde_json::from_slice::<Value>(bytes) else {
        record(state, "<malformed>", 400);
        return Reply::Respond(
            400,
            failure(None, "validation_error", "invalid request envelope or UUID"),
        );
    };
    let id = envelope["request_id"]
        .as_str()
        .unwrap_or_default()
        .to_owned();
    let operation = envelope["operation"]
        .as_str()
        .unwrap_or_default()
        .to_owned();
    if Uuid::parse_str(&id).is_err()
        || envelope
            .as_object()
            .is_none_or(|object| object.len() != 3 || !object.contains_key("payload"))
    {
        record(state, "<malformed>", 400);
        return Reply::Respond(
            400,
            failure(None, "validation_error", "invalid request envelope or UUID"),
        );
    }
    if let Some(position) = state.hooks.iter().position(|(name, _)| *name == operation) {
        let (_, hook) = state.hooks.remove(position);
        hook(state);
    }
    let mutation = MUTATIONS.contains(&operation.as_str());
    if mutation && let Some((body, status, reply)) = state.decisions.get(&id).cloned() {
        record(state, &operation, status);
        if body != bytes {
            return Reply::Respond(
                409,
                failure(
                    Some(&id),
                    "conflict",
                    "request identity has a different body",
                ),
            );
        }
        return Reply::Respond(status, reply);
    }
    let result = execute(
        state,
        &operation,
        &envelope["payload"],
        bytes.len(),
        admitted,
    );
    let (status, reply) = match result {
        Ok(data) => (200, json!({"request_id": id, "data": data})),
        Err((status, code, message)) => (status, failure(Some(&id), code, &message)),
    };
    record(state, &operation, status);
    if mutation {
        state
            .decisions
            .insert(id.clone(), (bytes.to_vec(), status, reply.clone()));
    }
    if operation == "table.insert_many"
        && let Some(fault) = state.fault.take()
    {
        let rows = reply["data"].as_u64().unwrap_or_default();
        return match fault {
            Fault::Disconnect => {
                state.requests.last_mut().unwrap().status = 0;
                Reply::Drop
            }
            _ if status != 200 => Reply::Respond(status, reply),
            Fault::Unknown => Reply::Respond(
                503,
                json!({"request_id": id, "error": {
                    "code":"outcome_unknown", "message":"outcome unknown", "outcome":"unknown"}}),
            ),
            Fault::Partial => Reply::Respond(200, json!({"request_id": id, "data": rows - 1})),
            Fault::WrongIdentity => {
                Reply::Respond(200, json!({"request_id": Uuid::new_v4(), "data": rows}))
            }
        };
    }
    Reply::Respond(status, reply)
}

fn only_keys(payload: &Value, allowed: &[&str]) -> Result<(), Rejection> {
    let object = payload
        .as_object()
        .ok_or_else(|| invalid("malformed operation payload"))?;
    if object.keys().any(|key| !allowed.contains(&key.as_str())) {
        return Err(invalid("malformed operation payload"));
    }
    Ok(())
}

fn identifier(name: &str) -> Result<(), Rejection> {
    let bytes = name.as_bytes();
    if !(1..=64).contains(&bytes.len())
        || !(bytes[0].is_ascii_alphabetic() || bytes[0] == b'_')
        || !bytes[1..]
            .iter()
            .all(|byte| byte.is_ascii_alphanumeric() || *byte == b'_')
    {
        return Err(invalid("identifier must match [A-Za-z_][A-Za-z0-9_]{0,63}"));
    }
    Ok(())
}

fn text<'a>(payload: &'a Value, key: &str) -> Result<&'a str, Rejection> {
    payload[key]
        .as_str()
        .ok_or_else(|| invalid("malformed operation payload"))
}

fn table_id<'a>(state: &'a mut State, payload: &Value) -> Result<&'a mut Table, Rejection> {
    let id = text(payload, "table_id")?;
    Uuid::parse_str(id).map_err(|_| invalid("malformed operation payload"))?;
    state.tables.get_mut(id).ok_or_else(not_found)
}

fn execute(
    state: &mut State,
    operation: &str,
    payload: &Value,
    size: usize,
    admitted: Admission,
) -> Result<Value, Rejection> {
    match operation {
        "table.describe" => {
            only_keys(payload, &["name"])?;
            let name = text(payload, "name")?;
            identifier(name)?;
            state
                .names
                .get(name)
                .map(|id| state.tables[id].descriptor())
                .ok_or_else(not_found)
        }
        "table.create" => create(state, payload),
        "table.add_column" => {
            only_keys(payload, &["table_id", "column", "type"])?;
            let column = text(payload, "column")?.to_owned();
            let ty = text(payload, "type")?.to_owned();
            if !["utf8", "int64", "float64", "bool"].contains(&ty.as_str()) {
                return Err(invalid("malformed operation payload"));
            }
            identifier(&column)?;
            let changed = "operation schema changed after admission";
            if state.schema_changed > 0
                && payload["table_id"]
                    .as_str()
                    .is_some_and(|id| state.tables.contains_key(id))
            {
                state.schema_changed -= 1;
                return Err(conflict(changed));
            }
            let table = table_id(state, payload)?;
            if admitted.is_some_and(|(id, version)| id == table.id && version != table.version) {
                return Err(conflict(changed));
            }
            if table.schema.contains_key(&column) {
                return Err(invalid("column already exists"));
            }
            if table.schema.len() >= MAX_SCHEMA_COLUMNS {
                return Err(invalid("schema requires 1 to 128 columns"));
            }
            table.schema.insert(column.clone(), ty);
            table
                .column_ids
                .insert(column.clone(), table.next_column_id);
            table.next_column_id += 1;
            table.version += 1;
            // A column added after creation is always nullable.
            table.nullable.insert(column);
            Ok(table.descriptor())
        }
        "table.drop" => {
            only_keys(payload, &["table_id"])?;
            let table = table_id(state, payload)?;
            let (id, name) = (table.id.clone(), table.name.clone());
            state.tables.remove(&id);
            state.names.remove(&name);
            Ok(Value::Null)
        }
        "table.insert_many" => insert_many(state, payload, size),
        "table.list_page" => {
            only_keys(payload, &["limit", "cursor"])?;
            let limit = payload["limit"].as_u64().unwrap_or(100);
            if !(1..=1000).contains(&limit) {
                return Err(invalid("table list page limit must be between 1 and 1000"));
            }
            let entries: Vec<_> = state
                .names
                .iter()
                .take(limit as usize)
                .map(|(name, id)| json!({"name": name, "table_id": id}))
                .collect();
            Ok(json!({"entries": entries, "next": null}))
        }
        "query.collect" => {
            only_keys(payload, &["table_id", "query"])?;
            let table = table_id(state, payload)?;
            let query = &payload["query"];
            let limit = query["limit"].as_u64().unwrap_or(10_000) as usize;
            let filter = &query["filter"];
            let wanted: Vec<&str> = match filter["op"].as_str() {
                Some("or") => filter["args"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|arg| arg["op"] == "eq" && arg["column"] == table.key.as_str())
                    .filter_map(|arg| arg["value"].as_str())
                    .collect(),
                Some("eq") if filter["column"] == table.key.as_str() => {
                    filter["value"].as_str().into_iter().collect()
                }
                None => table.rows.keys().map(String::as_str).collect(),
                _ => return Err(invalid("unknown query column")),
            };
            let rows: Vec<_> = wanted
                .into_iter()
                .filter_map(|key| table.rows.get(key))
                .take(limit)
                .map(|row| {
                    // Stored rows come back with every column, null where unset.
                    let full: Map<String, Value> = table
                        .schema
                        .keys()
                        .map(|column| {
                            (
                                column.clone(),
                                row.get(column).cloned().unwrap_or(Value::Null),
                            )
                        })
                        .collect();
                    Value::Object(full)
                })
                .collect();
            Ok(Value::Array(rows))
        }
        _ => Err((400, "unsupported_operation", "unsupported operation".into())),
    }
}

fn create(state: &mut State, payload: &Value) -> Result<Value, Rejection> {
    only_keys(
        payload,
        &["name", "schema", "key", "format", "nullable_columns"],
    )?;
    let name = text(payload, "name")?;
    let key = text(payload, "key")?;
    if payload["format"] != "parquet" {
        return Err(invalid("malformed operation payload"));
    }
    let schema = payload["schema"]
        .as_object()
        .ok_or_else(|| invalid("malformed operation payload"))?;
    let mut columns = BTreeMap::new();
    for (column, ty) in schema {
        match ty.as_str() {
            Some(ty @ ("utf8" | "int64" | "float64" | "bool")) => {
                columns.insert(column.clone(), ty.to_owned());
            }
            _ => return Err(invalid("malformed operation payload")),
        }
    }
    let nullable: BTreeSet<String> = match payload.get("nullable_columns") {
        None => BTreeSet::new(),
        Some(Value::Array(items)) => items
            .iter()
            .map(|item| item.as_str().map(str::to_owned))
            .collect::<Option<_>>()
            .ok_or_else(|| invalid("malformed operation payload"))?,
        Some(_) => return Err(invalid("malformed operation payload")),
    };
    identifier(name)?;
    if !(1..=MAX_SCHEMA_COLUMNS).contains(&columns.len()) {
        return Err(invalid("schema requires 1 to 128 columns"));
    }
    for column in columns.keys() {
        identifier(column)?;
    }
    if !matches!(columns.get(key).map(String::as_str), Some("utf8" | "int64")) {
        return Err(invalid("primary key must name a utf8 or int64 column"));
    }
    if nullable.contains(key) {
        return Err(invalid("primary key cannot be nullable"));
    }
    if !nullable.iter().all(|column| columns.contains_key(column)) {
        return Err(invalid("nullable_columns must name schema columns"));
    }
    if state.names.contains_key(name) {
        return Err(conflict("table name already exists"));
    }
    let schema: Vec<(&str, &str)> = columns
        .iter()
        .map(|(column, ty)| (column.as_str(), ty.as_str()))
        .collect();
    let nullable: Vec<&str> = nullable.iter().map(String::as_str).collect();
    let id = state.add_table(name, key, &schema, &nullable);
    Ok(state.tables[&id].descriptor())
}

fn scalar(value: &Value, ty: &str) -> Result<(), Rejection> {
    let valid = match (value, ty) {
        (Value::String(_), "utf8") | (Value::Bool(_), "bool") => true,
        (Value::Number(number), "int64") => {
            let text = number.to_string();
            !text.contains(['.', 'e', 'E']) && text.parse::<i64>().is_ok()
        }
        (Value::Number(number), "float64") => {
            let text = number.to_string();
            text.contains(['.', 'e', 'E']) && text.parse::<f64>().is_ok_and(f64::is_finite)
        }
        _ => false,
    };
    if valid {
        Ok(())
    } else {
        Err(invalid("scalar must match exact column type and be finite"))
    }
}

/// `validate_row` with `RowMode::Complete`.
fn validate_row(row: &Map<String, Value>, table: &Table) -> Result<(), Rejection> {
    if table.nullable.is_empty() && row.len() != table.schema.len() {
        return Err(invalid("complete row must contain every schema column"));
    }
    for (column, value) in row {
        let ty = table
            .schema
            .get(column)
            .ok_or_else(|| invalid("unknown row column"))?;
        if !(value.is_null() && table.nullable.contains(column)) {
            scalar(value, ty)?;
        }
    }
    if row.len() < table.schema.len()
        && table
            .schema
            .keys()
            .any(|column| !row.contains_key(column) && !table.nullable.contains(column))
    {
        return Err(invalid("complete row must contain every required column"));
    }
    Ok(())
}

/// The reply of the first standing refusal that matches this write, if any.
fn standing_refusal(state: &mut State, payload: &Value, rows: &[Value]) -> Option<Rejection> {
    let table = payload["table_id"]
        .as_str()
        .and_then(|id| state.tables.get(id))?;
    let (name, key) = (table.name.clone(), table.key.clone());
    let rule = state.standing_refusals.iter_mut().find(|rule| {
        rule.remaining > 0
            && rule.table.as_ref().is_none_or(|wanted| *wanted == name)
            && rule.key.as_ref().is_none_or(|wanted| {
                rows.iter()
                    .any(|row| row[&key].as_str() == Some(wanted.as_str()))
            })
    })?;
    if rule.remaining != usize::MAX {
        rule.remaining -= 1;
    }
    Some((rule.status, rule.code, rule.message.clone()))
}

fn insert_many(state: &mut State, payload: &Value, size: usize) -> Result<Value, Rejection> {
    only_keys(payload, &["table_id", "rows"])?;
    let rows = payload["rows"]
        .as_array()
        .ok_or_else(|| invalid("malformed operation payload"))?;
    if rows.len() > state.row_limit.unwrap_or(MAX_BATCH_ROWS) {
        return Err((413, "limit_exceeded", "batch exceeds 10000 rows".into()));
    }
    if state.byte_limit.is_some_and(|limit| size > limit) {
        // The engine refuses a mutation it cannot hold, with the request id.
        return Err((413, "limit_exceeded", "mutation memory limit".into()));
    }
    let existing = payload["table_id"]
        .as_str()
        .is_some_and(|id| state.tables.contains_key(id));
    if state.capacity > 0 && existing {
        if state.capacity != usize::MAX {
            state.capacity -= 1;
        }
        return Err((413, "limit_exceeded", state.capacity_message.clone()));
    }
    if existing && let Some(refusal) = standing_refusal(state, payload, rows) {
        return Err(refusal);
    }
    if existing && let Some(refusal) = state.insert_refusals.pop_front() {
        return Err(refusal);
    }
    if state.insert_conflicts > 0
        && payload["table_id"]
            .as_str()
            .is_some_and(|id| state.tables.contains_key(id))
    {
        state.insert_conflicts -= 1;
        return Err(conflict("operation schema changed after admission"));
    }
    let table = table_id(state, payload)?;
    let mut parsed = Vec::with_capacity(rows.len());
    for row in rows {
        let row = row
            .as_object()
            .ok_or_else(|| invalid("malformed operation payload"))?;
        validate_row(row, table)?;
        parsed.push(row);
    }
    let key = |row: &Map<String, Value>| row[&table.key].as_str().unwrap_or_default().to_owned();
    let mut seen = BTreeSet::new();
    if parsed.iter().any(|row| !seen.insert(key(row))) {
        return Err(conflict("duplicate primary key"));
    }
    if seen.iter().any(|key| table.rows.contains_key(key)) {
        return Err(conflict("duplicate primary key"));
    }
    for row in parsed {
        table.rows.insert(key(row), row.clone());
    }
    Ok(json!(rows.len()))
}
