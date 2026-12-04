//! Replays the recorded Nabedra Database wire exchanges (`olap-vectors.json`, database
//! 0.4.0) against the monitor's real client and sink. See `README.md` for exactly what
//! this does and does not cover.

use nabedra_monitor::{
    config::TargetConfig,
    sink::{Batch, Client, Sink, TableSpec},
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    path::PathBuf,
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};
use uuid::Uuid;

const REQUEST_ID: &str = "@request_id";

fn vectors() -> Value {
    serde_json::from_str(include_str!("olap-vectors.json")).unwrap()
}

/// The response `data` of a recorded exchange.
fn recorded_data(vectors: &Value, operation: &str) -> Value {
    let body = vectors["operations"][operation]["response"]["body"]
        .as_str()
        .unwrap();
    serde_json::from_str::<Value>(body).unwrap()["data"].clone()
}

/// The table the `create` and `insert_many` vectors share: three columns, all required.
fn monitor_spec(vectors: &Value) -> TableSpec {
    let descriptor = recorded_data(vectors, "create");
    let schema: BTreeMap<String, String> =
        serde_json::from_value(descriptor["schema"].clone()).unwrap();
    TableSpec {
        name: descriptor["name"].as_str().unwrap().to_owned(),
        key: descriptor["key"].as_str().unwrap().to_owned(),
        required: schema.keys().cloned().collect::<BTreeSet<_>>(),
        schema,
    }
}

fn vector_rows(vectors: &Value) -> Vec<serde_json::Map<String, Value>> {
    let input = &vectors["input"];
    vec![
        json!({"active": true, "id": input["insert_id"],
               "age": input["insert_age"].as_str().unwrap().parse::<i64>().unwrap()}),
        json!({"active": false, "id": "second",
               "age": input["minimum_age"].as_str().unwrap().parse::<i64>().unwrap()}),
    ]
    .into_iter()
    .map(|row| row.as_object().unwrap().clone())
    .collect()
}

fn client(address: std::net::SocketAddr) -> Client {
    Client::new(&TargetConfig {
        url: format!("http://{address}"),
        database: Some("analytics-v1".to_owned()),
        token: "fixture".to_owned(),
        ca_file: None,
    })
    .unwrap()
}

/// Serve one scripted exchange per connection, in order. Join the handle to learn that
/// the monitor sent every request, and nothing before its turn.
fn serve(steps: Vec<Step>) -> (std::net::SocketAddr, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let peer = thread::spawn(move || {
        listener.set_nonblocking(true).unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        for step in steps {
            let mut socket = loop {
                match listener.accept() {
                    Ok((socket, _)) => break socket,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        assert!(
                            Instant::now() < deadline,
                            "missing request: {:?}",
                            step.expected
                        );
                        thread::sleep(Duration::from_millis(1));
                    }
                    Err(error) => panic!("fixture could not accept request: {error}"),
                }
            };
            socket
                .set_read_timeout(Some(Duration::from_secs(2)))
                .unwrap();
            step.exchange(&mut socket);
        }
    });
    (address, peer)
}

/// The recorded `describe` exchange: request bytes, headers and response are the
/// database's own. The monitor's table inspection must send exactly this request and
/// understand this response.
#[test]
fn table_inspection_sends_the_recorded_describe_request_and_reads_the_recorded_descriptor() {
    let vectors = vectors();
    let descriptor = recorded_data(&vectors, "describe");
    let schema: BTreeMap<String, String> =
        serde_json::from_value(descriptor["schema"].clone()).unwrap();
    let spec = TableSpec {
        name: descriptor["name"].as_str().unwrap().to_owned(),
        key: descriptor["key"].as_str().unwrap().to_owned(),
        required: schema.keys().cloned().collect(),
        schema,
    };
    let (address, peer) = serve(vec![Step::canonical(&vectors, "describe")]);
    let check = client(address).inspect_table(&spec).unwrap();
    peer.join().unwrap();
    assert!(check.exists);
    assert!(check.add.is_empty());
    assert_eq!(check.conflict, None);
    assert_eq!(check.free, 128 - 3);
}

/// The recorded `insert_many` exchange, preceded by the monitor's describe (which the
/// vectors do not record, so the peer answers it with the recorded `create` descriptor,
/// `column_ids` included).
#[test]
fn a_sink_write_sends_the_recorded_insert_many_request_and_accepts_the_recorded_count() {
    let vectors = vectors();
    let spec = monitor_spec(&vectors);
    let (address, peer) = serve(vec![
        Step::success(
            "table.describe",
            json!({"name": spec.name}),
            recorded_data(&vectors, "create"),
        ),
        Step::canonical(&vectors, "insert_many"),
    ]);
    let mut client = client(address);
    let state = StateDir::new();
    let mut sink = Sink::open(&state.0, 1024 * 1024).unwrap();
    sink.enqueue(Batch {
        table: spec,
        rows: vector_rows(&vectors),
    })
    .unwrap();
    assert!(sink.flush_step(&mut client).unwrap());
    peer.join().unwrap();
    assert_eq!(sink.stats().rows_sent, 2);
    assert_eq!(sink.stats().buffered_rows, 0);
}

/// Creation. The vectors record a `create` without `nullable_columns`, which the monitor
/// no longer sends: its request equals the recorded bytes plus that one field. The
/// recorded 409 name conflict is what the peer answers, and the monitor must then
/// describe the table again and carry on to the recorded `insert_many`.
#[test]
fn losing_a_create_to_the_recorded_name_conflict_describes_again_and_writes() {
    let vectors = vectors();
    let spec = monitor_spec(&vectors);
    let conflict = vectors["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|case| case["name"] == "create rejects a name conflict")
        .unwrap();
    let recorded_create = vectors["operations"]["create"]["request"]["body"]
        .as_str()
        .unwrap();
    let with_nullable = recorded_create.replacen(
        r#""format":"parquet"}}"#,
        r#""format":"parquet","nullable_columns":[]}}"#,
        1,
    );
    assert_ne!(
        with_nullable, recorded_create,
        "the vector no longer ends as expected"
    );
    let (address, peer) = serve(vec![
        Step::extra(
            "table.describe",
            json!({"name": spec.name}),
            404,
            json!({"error": {"code": "not_found", "message": "table not found", "outcome": "not_applied"}}),
        ),
        Step {
            expected: Expected::Body {
                request: vectors["operations"]["create"]["request"].clone(),
                body: with_nullable,
            },
            status: conflict["response"]["status"].as_u64().unwrap(),
            body: conflict["response"]["body"].as_str().unwrap().to_owned(),
        },
        Step::success(
            "table.describe",
            json!({"name": spec.name}),
            recorded_data(&vectors, "create"),
        ),
        Step::canonical(&vectors, "insert_many"),
    ]);
    let mut client = client(address);
    let state = StateDir::new();
    let mut sink = Sink::open(&state.0, 1024 * 1024).unwrap();
    sink.enqueue(Batch {
        table: spec,
        rows: vector_rows(&vectors),
    })
    .unwrap();
    assert!(sink.flush_step(&mut client).unwrap());
    peer.join().unwrap();
    assert_eq!(sink.stats().rows_sent, 2);
}

#[derive(Debug)]
enum Expected {
    /// The vector's request, byte for byte, with the request id substituted.
    Canonical(Value),
    /// The vector's method, path and headers, but this body instead of the vector's.
    Body { request: Value, body: String },
    /// Only the operation name and payload.
    Payload(&'static str, Value),
}

struct Step {
    expected: Expected,
    status: u64,
    body: String,
}

impl Step {
    fn canonical(vectors: &Value, name: &str) -> Self {
        let exchange = &vectors["operations"][name];
        Self {
            expected: Expected::Canonical(exchange["request"].clone()),
            status: exchange["response"]["status"].as_u64().unwrap(),
            body: exchange["response"]["body"].as_str().unwrap().to_owned(),
        }
    }

    fn extra(operation: &'static str, payload: Value, status: u64, mut envelope: Value) -> Self {
        envelope["request_id"] = json!(REQUEST_ID);
        Self {
            expected: Expected::Payload(operation, payload),
            status,
            body: envelope.to_string(),
        }
    }

    fn success(operation: &'static str, payload: Value, data: Value) -> Self {
        Self::extra(operation, payload, 200, json!({"data": data}))
    }

    fn exchange(self, socket: &mut TcpStream) {
        let mut reader = BufReader::new(&mut *socket);
        let mut request_line = String::new();
        reader.read_line(&mut request_line).unwrap();
        let mut headers = BTreeMap::new();
        loop {
            let mut line = String::new();
            assert_ne!(reader.read_line(&mut line).unwrap(), 0, "truncated headers");
            if line == "\r\n" {
                break;
            }
            let (name, value) = line.split_once(':').unwrap();
            headers.insert(name.to_ascii_lowercase(), value.trim().to_owned());
        }
        let mut bytes = vec![0; headers["content-length"].parse().unwrap()];
        reader.read_exact(&mut bytes).unwrap();
        let raw = String::from_utf8(bytes).unwrap();
        let request: Value = serde_json::from_str(&raw).unwrap();
        let request_id = request["request_id"].as_str().unwrap();
        assert_eq!(Uuid::parse_str(request_id).unwrap().to_string(), request_id);
        let check_recorded = |expected: &Value, body: &str| {
            let expected_line = format!(
                "{} {} HTTP/1.1\r\n",
                expected["method"].as_str().unwrap(),
                expected["path"].as_str().unwrap(),
            );
            assert_eq!(request_line, expected_line);
            for (name, value) in expected["headers"].as_object().unwrap() {
                assert_eq!(headers[name], value.as_str().unwrap());
            }
            assert_eq!(raw.replacen(request_id, REQUEST_ID, 1), body);
        };
        match self.expected {
            Expected::Canonical(expected) => {
                check_recorded(&expected, expected["body"].as_str().unwrap());
            }
            Expected::Body { request, body } => check_recorded(&request, &body),
            Expected::Payload(operation, payload) => {
                assert_eq!(request_line, "POST /v1/operations HTTP/1.1\r\n");
                assert_eq!(request["operation"], operation);
                assert_eq!(request["payload"], payload);
            }
        }
        let body = self.body.replace(REQUEST_ID, request_id);
        write!(
            socket,
            "HTTP/1.1 {} Fixture\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            self.status,
            body.len(),
            body,
        )
        .unwrap();
    }
}

struct StateDir(PathBuf);

impl StateDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("monitor-contract-{}", Uuid::new_v4()));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}

impl Drop for StateDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
