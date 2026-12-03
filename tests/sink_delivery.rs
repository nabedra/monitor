use nabedra_monitor::{
    config::TargetConfig,
    sink::{Batch, Client, Sink},
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap},
    fs,
    io::{BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::{Arc, Mutex},
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};
use uuid::Uuid;

const DISK: u64 = 64 * 1024 * 1024;
const SHARD: &str = "mon_cpu_20261203";

#[test]
fn a_killed_sender_replays_a_committed_batch() {
    const CHILD_ROOT: &str = "MONITOR_TEST_CHILD_ROOT";
    const CHILD_URL: &str = "MONITOR_TEST_CHILD_URL";
    if let Some(root) = std::env::var_os(CHILD_ROOT) {
        let root = PathBuf::from(root);
        let mut queue = Sink::open(&root, DISK).unwrap();
        queue.enqueue(batch(&["survives"])).unwrap();
        let mut client = client(std::env::var(CHILD_URL).unwrap());
        assert!(queue.flush_step(&mut client).is_err());
        fs::write(root.join("reply_lost"), []).unwrap();
        loop {
            thread::park();
        }
    }

    let server = Server::start();
    server.state.lock().unwrap().fault = Some(Fault::Disconnect);
    let root = Temp::new();
    let mut child = SenderProcess(
        Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "a_killed_sender_replays_a_committed_batch"])
            .env(CHILD_ROOT, root.path())
            .env(CHILD_URL, format!("http://{}", server.address))
            .stdout(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    while !root.path().join("reply_lost").exists() {
        assert!(
            child.0.try_wait().unwrap().is_none(),
            "sender exited before the fault"
        );
        assert!(
            Instant::now() < deadline,
            "sender did not observe the fault"
        );
        thread::sleep(Duration::from_millis(10));
    }
    child.0.kill().unwrap();
    assert!(!child.0.wait().unwrap().success());

    let mut resumed = Sink::open(root.path(), DISK).unwrap();
    assert_eq!(resumed.stats().buffered_rows, 1);
    resumed.flush(&mut server.client()).unwrap();
    assert_eq!(resumed.stats().rows_sent, 1);
    let state = server.state.lock().unwrap();
    assert_eq!(state.writes.len(), 2);
    assert_eq!(state.writes[0], state.writes[1]);
    assert_eq!(state.by_name(SHARD).rows.len(), 1);
}

struct SenderProcess(Child);

impl Drop for SenderProcess {
    fn drop(&mut self) {
        if self.0.try_wait().ok().flatten().is_none() {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

#[test]
fn restart_replays_the_same_body_after_an_untrustworthy_reply() {
    for fault in [
        Fault::Disconnect,
        Fault::Unknown,
        Fault::Partial,
        Fault::WrongIdentity,
    ] {
        let server = Server::start();
        server.state.lock().unwrap().fault = Some(fault);
        let root = Temp::new();
        let mut client = server.client();
        {
            let mut queue = Sink::open(root.path(), DISK).unwrap();
            queue.enqueue(batch(&["one", "two"])).unwrap();
            assert!(queue.flush_step(&mut client).is_err());
            assert_eq!(queue.stats().buffered_rows, 2);
            assert_eq!(queue.stats().rows_sent, 0);
            assert_eq!(queue.stats().rows_dropped, 0);
        }

        let mut resumed = Sink::open(root.path(), DISK).unwrap();
        assert!(resumed.flush_step(&mut server.client()).unwrap());
        assert_eq!(resumed.stats().buffered_rows, 0);
        drop(resumed);
        let final_queue = Sink::open(root.path(), DISK).unwrap();
        assert_eq!(final_queue.stats().rows_sent, 2);
        assert_eq!(final_queue.stats().rows_dropped, 0);
        let state = server.state.lock().unwrap();
        assert_eq!(state.writes.len(), 2);
        assert_eq!(state.writes[0], state.writes[1]);
        assert_eq!(state.by_name(SHARD).rows.len(), 2);
        assert_eq!(state.by_name("mon_tables").rows.len(), 1);
    }
}

#[test]
fn a_duplicate_without_a_receipt_requires_every_row_and_value() {
    let server = Server::start();
    let root = Temp::new();
    let mut client = server.client();
    let mut queue = Sink::open(root.path(), DISK).unwrap();
    for (keys, mismatch) in [
        (["same_1", "same_2"], None),
        (["missing_1", "missing_2"], Some(false)),
        (["changed_1", "changed_2"], Some(true)),
    ] {
        queue.enqueue(batch(&keys)).unwrap();
        server.state.lock().unwrap().fault = Some(Fault::Disconnect);
        assert!(queue.flush_step(&mut client).is_err());
        {
            let mut state = server.state.lock().unwrap();
            state.receipts.clear();
            let table = state.by_name_mut(SHARD);
            match mismatch {
                None => (),
                Some(false) => {
                    table.rows.remove(keys[1]);
                }
                Some(true) => {
                    table.rows.get_mut(keys[1]).unwrap()["count"] = json!(9);
                }
            }
        }
        if mismatch.is_none() {
            assert!(queue.flush_step(&mut client).unwrap());
            assert_eq!(queue.stats().rows_sent, 2);
        } else {
            assert!(queue.flush_step(&mut client).is_err());
            assert_eq!(queue.stats().rows_sent, 2);
            assert_eq!(queue.stats().buffered_rows, 2);
            queue.clear().unwrap();
        }
    }
}

#[test]
fn a_destination_change_rebinds_the_waiting_rows_to_the_new_table_generation() {
    let source = Server::start();
    let destination = Server::start();
    source.state.lock().unwrap().fault = Some(Fault::Disconnect);
    let root = Temp::new();
    let mut queue = Sink::open(root.path(), DISK).unwrap();
    queue.enqueue(batch(&["sample"])).unwrap();
    assert!(queue.flush_step(&mut source.client()).is_err());
    assert!(queue.flush_step(&mut destination.client()).unwrap());
    let source = source.state.lock().unwrap();
    let destination = destination.state.lock().unwrap();
    let row = &source.by_name(SHARD).rows["sample"];
    assert_eq!(row, &destination.by_name(SHARD).rows["sample"]);
    assert_ne!(source.writes[0], destination.writes[0]);
    assert_eq!(queue.stats().rows_sent, 1);
}

#[test]
fn queue_budget_evicts_oldest_and_keeps_counters_through_restart() {
    let server = Server::start();
    let root = Temp::new();
    {
        let mut queue = Sink::open(root.path(), DISK).unwrap();
        assert!(Sink::open(root.path(), DISK).is_err());
        queue.enqueue(batch(&["old"])).unwrap();
        let charge = queue.stats().buffered_bytes;
        queue.set_max_disk(charge + 10).unwrap();
        queue.enqueue(batch(&["new"])).unwrap();
        assert_eq!(queue.stats().buffered_rows, 1);
        assert_eq!(queue.stats().rows_dropped, 1);
        assert!(queue.stats().buffered_bytes <= charge + 10);
    }
    let mut queue = Sink::open(root.path(), DISK).unwrap();
    queue.flush(&mut server.client()).unwrap();
    assert_eq!(queue.stats().rows_dropped, 1);
    assert_eq!(queue.stats().rows_sent, 1);
    let state = server.state.lock().unwrap();
    assert!(state.by_name(SHARD).rows.contains_key("new"));
    assert!(!state.by_name(SHARD).rows.contains_key("old"));
}

#[test]
fn keeps_schema_variants_and_retires_only_the_registered_generation() {
    let server = Server::start();
    let root = Temp::new();
    let mut queue = Sink::open(root.path(), DISK).unwrap();
    queue.enqueue(batch(&["base"])).unwrap();
    let mut variant = batch(&["alternate"]);
    variant.schema.insert("label".into(), "utf8".into());
    variant.rows[0].insert("label".into(), json!("updated"));
    queue.enqueue(variant).unwrap();
    let mut client = server.client();
    queue.flush(&mut client).unwrap();
    assert_eq!(client.tables("mon_").unwrap().as_array().unwrap().len(), 2);
    let replacement = {
        let mut state = server.state.lock().unwrap();
        let alternate = state
            .names
            .keys()
            .find(|name| name.starts_with(&format!("{SHARD}_")))
            .expect("schema-qualified variant");
        assert_eq!(alternate.len(), SHARD.len() + 7);
        assert_eq!(
            state.by_name(alternate).rows["alternate"]["label"],
            "updated"
        );
        let old = state.names.remove(SHARD).unwrap();
        let mut table = state.tables.remove(&old).unwrap();
        let replacement = Uuid::new_v4().to_string();
        table.descriptor["id"] = json!(replacement);
        state.names.insert(SHARD.to_owned(), replacement.clone());
        state.tables.insert(replacement.clone(), table);
        replacement
    };
    queue.retain(&mut client, "mon_", 20).unwrap();
    assert_eq!(
        server
            .state
            .lock()
            .unwrap()
            .by_name("mon_tables")
            .rows
            .len(),
        2
    );
    queue.retain(&mut client, "mon_", 21).unwrap();
    queue.retain(&mut client, "mon_", 21).unwrap();
    let state = server.state.lock().unwrap();
    assert_eq!(state.names[SHARD], replacement);
    assert_eq!(state.names.len(), 2);
    assert!(state.by_name("mon_tables").rows.is_empty());
}

#[test]
fn splits_at_public_row_and_byte_limits_and_probes_write_permission() {
    let server = Server::start();
    let root = Temp::new();
    let mut queue = Sink::open(root.path(), DISK).unwrap();
    let keys: Vec<_> = (0..10_001).map(|key| format!("n{key}")).collect();
    let keys: Vec<_> = keys.iter().map(String::as_str).collect();
    queue.enqueue(batch(&keys)).unwrap();
    let mut large = batch(&["wide_1", "wide_2"]);
    large.shard.push_str("_large");
    large.schema.insert("message".to_owned(), "utf8".to_owned());
    for row in &mut large.rows {
        row.insert("message".to_owned(), json!("x".repeat(4 * 1024 * 1024)));
    }
    queue.enqueue(large).unwrap();
    let mut client = server.client();
    assert_eq!(client.probe_write().unwrap()["can_create_tables"], true);
    queue.flush(&mut client).unwrap();
    assert_eq!(queue.stats().rows_sent, 10_003);
    let state = server.state.lock().unwrap();
    assert_eq!(state.writes.len(), 4);
    let sizes: Vec<_> = state
        .writes
        .iter()
        .map(|bytes| {
            assert!(bytes.len() <= 8 * 1024 * 1024);
            serde_json::from_slice::<Value>(bytes).unwrap()["payload"]["rows"]
                .as_array()
                .unwrap()
                .len()
        })
        .collect();
    assert_eq!(sizes, [10_000, 1, 1, 1]);
    assert!(
        !state
            .names
            .keys()
            .any(|name| name.starts_with("_nabedra_monitor_probe_"))
    );
}

fn batch(keys: &[&str]) -> Batch {
    Batch {
        logical: "mon_cpu".to_owned(),
        shard: SHARD.to_owned(),
        start_ms: 10,
        end_ms: 20,
        schema: [("id", "utf8"), ("count", "int64")]
            .into_iter()
            .map(|(key, ty)| (key.to_owned(), ty.to_owned()))
            .collect(),
        rows: keys
            .iter()
            .map(|key| {
                serde_json::from_value(json!({"id": key, "count": -9223372036854775808_i64}))
                    .unwrap()
            })
            .collect(),
        registry: "mon_tables".to_owned(),
    }
}

struct Temp(PathBuf);

impl Temp {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("nabedra-monitor-test-{}", Uuid::new_v4()));
        fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[derive(Clone, Copy)]
enum Fault {
    Disconnect,
    Unknown,
    Partial,
    WrongIdentity,
}

#[derive(Default)]
struct State {
    names: BTreeMap<String, String>,
    tables: HashMap<String, Table>,
    writes: Vec<Vec<u8>>,
    receipts: HashMap<String, (Vec<u8>, usize)>,
    fault: Option<Fault>,
}

struct Table {
    descriptor: Value,
    rows: BTreeMap<String, Value>,
}

impl State {
    fn by_name(&self, name: &str) -> &Table {
        &self.tables[&self.names[name]]
    }

    fn by_name_mut(&mut self, name: &str) -> &mut Table {
        self.tables.get_mut(&self.names[name]).unwrap()
    }
}

struct Server {
    address: SocketAddr,
    state: Arc<Mutex<State>>,
    thread: Option<JoinHandle<()>>,
}

impl Server {
    fn start() -> Self {
        let server = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = server.local_addr().unwrap();
        let state = Arc::new(Mutex::new(State::default()));
        let shared = Arc::clone(&state);
        let thread = thread::spawn(move || {
            for connection in server.incoming() {
                let mut connection = connection.unwrap();
                if !respond(&mut connection, &shared) {
                    break;
                }
            }
        });
        Self {
            address,
            state,
            thread: Some(thread),
        }
    }

    fn client(&self) -> Client {
        client(format!("http://{}", self.address))
    }
}

fn client(url: String) -> Client {
    Client::new(&TargetConfig {
        url,
        database: Some("monitor-test".into()),
        token: "fixture".into(),
        ca_file: None,
    })
    .unwrap()
}

impl Drop for Server {
    fn drop(&mut self) {
        if let Ok(mut stop) = TcpStream::connect_timeout(&self.address, Duration::from_secs(2)) {
            let _ = stop.write_all(b"STOP\r\n");
        }
        if let Some(thread) = self.thread.take() {
            thread.join().unwrap();
        }
    }
}

fn respond(connection: &mut TcpStream, shared: &Mutex<State>) -> bool {
    connection
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut request = BufReader::new(&mut *connection);
    let mut line = String::new();
    if request.read_line(&mut line).unwrap() == 0 {
        return true;
    }
    let route = line.trim_end().to_owned();
    if route == "STOP" {
        return false;
    }
    let mut headers = BTreeMap::new();
    loop {
        line.clear();
        request.read_line(&mut line).unwrap();
        if line == "\r\n" {
            break;
        }
        let (key, value) = line.trim_end().split_once(':').unwrap();
        headers.insert(key.to_ascii_lowercase(), value.trim().to_owned());
    }
    if route == "GET /health/ready HTTP/1.1" {
        reply(connection, 200, json!({"version":"0.4.0"}));
        return true;
    }
    assert_eq!(route, "POST /v1/operations HTTP/1.1");
    assert_eq!(headers["authorization"], "Bearer fixture");
    assert_eq!(headers["x-nabedra-database"], "monitor-test");
    assert_eq!(headers["content-type"], "application/json");
    let mut bytes = vec![0; headers["content-length"].parse().unwrap()];
    request.read_exact(&mut bytes).unwrap();
    let envelope: Value = serde_json::from_slice(&bytes).unwrap();
    let id = envelope["request_id"].as_str().unwrap();
    assert!(Uuid::parse_str(id).is_ok());
    let mut state = shared.lock().unwrap();
    if let Some((status, body)) = execute(&mut state, id, &envelope, bytes) {
        reply(connection, status, body);
    }
    true
}

fn reply(connection: &mut TcpStream, status: u16, body: Value) {
    let body = serde_json::to_vec(&body).unwrap();
    write!(connection, "HTTP/1.1 {status} Fixture\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len()).unwrap();
    connection.write_all(&body).unwrap();
    connection.flush().unwrap();
}

fn execute(state: &mut State, id: &str, envelope: &Value, bytes: Vec<u8>) -> Option<(u16, Value)> {
    let payload = &envelope["payload"];
    let name = payload["name"].as_str().unwrap_or_default();
    let table_id = payload["table_id"].as_str().unwrap_or_default();
    let success = |data| Some((200, json!({"request_id": id, "data": data})));
    let rejected = |status, code, message| {
        Some((
            status,
            json!({
                "request_id":id, "error":{"code":code,"message":message,"outcome":"not_applied"},
            }),
        ))
    };
    let missing = || rejected(404, "not_found", "table not found");
    let duplicate = || rejected(409, "conflict", "primary key already exists");
    match envelope["operation"].as_str().unwrap() {
        "table.describe" => state
            .names
            .get(name)
            .map_or_else(missing, |id| success(state.tables[id].descriptor.clone())),
        "table.create" => {
            if state.names.contains_key(name) {
                return rejected(409, "conflict", "table already exists");
            }
            let table_id = Uuid::new_v4().to_string();
            let mut descriptor = payload.clone();
            descriptor["id"] = json!(table_id);
            state.names.insert(name.to_owned(), table_id.clone());
            state.tables.insert(
                table_id,
                Table {
                    descriptor: descriptor.clone(),
                    rows: BTreeMap::new(),
                },
            );
            success(descriptor)
        }
        "table.get" => {
            let Some(table) = state.tables.get(table_id) else {
                return missing();
            };
            success(
                table
                    .rows
                    .get(payload["key"].as_str().unwrap())
                    .cloned()
                    .unwrap_or(Value::Null),
            )
        }
        "table.insert" => {
            let Some(table) = state.tables.get_mut(table_id) else {
                return missing();
            };
            let row = &payload["row"];
            let key = row["id"].as_str().unwrap();
            if table.rows.contains_key(key) {
                return duplicate();
            }
            table.rows.insert(key.to_owned(), row.clone());
            success(Value::Null)
        }
        "table.insert_many" => {
            state.writes.push(bytes.clone());
            if let Some((receipt, count)) = state.receipts.get(id) {
                assert_eq!(
                    &bytes, receipt,
                    "same request identity must carry exact bytes"
                );
                return success(json!(count.to_string()));
            }
            let Some(table) = state.tables.get_mut(table_id) else {
                return missing();
            };
            let rows = payload["rows"].as_array().unwrap();
            for row in rows {
                if table.rows.contains_key(row["id"].as_str().unwrap()) {
                    return duplicate();
                }
            }
            for row in rows {
                table
                    .rows
                    .insert(row["id"].as_str().unwrap().to_owned(), row.clone());
            }
            state.receipts.insert(id.to_owned(), (bytes, rows.len()));
            match state.fault.take() {
                None => success(json!(rows.len())),
                Some(Fault::Disconnect) => None,
                Some(Fault::Unknown) => Some((
                    503,
                    json!({
                        "request_id": id,
                        "error": {"code":"outcome_unknown","message":"unknown","outcome":"unknown"},
                    }),
                )),
                Some(Fault::Partial) => success(json!(rows.len() - 1)),
                Some(Fault::WrongIdentity) => Some((
                    200,
                    json!({
                        "request_id": Uuid::new_v4(), "data": rows.len(),
                    }),
                )),
            }
        }
        "table.drop" => {
            let Some(table) = state.tables.remove(table_id) else {
                return missing();
            };
            state
                .names
                .remove(table.descriptor["name"].as_str().unwrap());
            success(Value::Null)
        }
        "table.delete" => {
            let Some(table) = state.tables.get_mut(table_id) else {
                return missing();
            };
            success(json!(
                table
                    .rows
                    .remove(payload["key"].as_str().unwrap())
                    .is_some()
            ))
        }
        "table.list_page" => success(json!({"entries": [], "next": null})),
        "query.collect" => {
            let Some(table) = state.tables.get(table_id) else {
                return missing();
            };
            let filter = &payload["query"]["filter"];
            let limit = payload["query"]["limit"].as_u64().unwrap() as usize;
            let rows: Vec<_> = match filter["op"].as_str() {
                None => table.rows.values().take(limit).cloned().collect(),
                Some("lt") => table
                    .rows
                    .values()
                    .filter(|row| row["end_ts"].as_i64() < filter["value"].as_i64())
                    .take(limit)
                    .cloned()
                    .collect(),
                Some("or") => filter["args"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter_map(|arg| table.rows.get(arg["value"].as_str().unwrap()))
                    .take(limit)
                    .cloned()
                    .collect(),
                _ => panic!("unexpected filter"),
            };
            success(json!(rows))
        }
        operation => panic!("unexpected operation {operation}"),
    }
}
