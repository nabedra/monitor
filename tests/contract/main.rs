use nabedra_monitor::{
    config::TargetConfig,
    sink::{Batch, Client, Sink},
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs,
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    path::PathBuf,
    thread,
    time::{Duration, Instant},
};
use uuid::Uuid;

const REQUEST_ID: &str = "@request_id";
const REGISTRY_ID: &str = "00000000-0000-0000-0000-000000000012";

#[test]
fn sink_creates_writes_and_retires_a_shard_using_the_database_vectors() {
    let vectors: Value = serde_json::from_str(include_str!("olap-vectors.json")).unwrap();
    let input = &vectors["input"];
    let shard = input["monitor_table"].as_str().unwrap();
    let shard_id = &vectors["operations"]["create"]["result"]["table_id"];
    let schema = json!({"active":"bool","age":"int64","id":"utf8"});
    let registry = json!({
        "id": REGISTRY_ID, "name": "mon_tables", "key": "id", "format": "parquet",
        "schema": {"id":"utf8","name":"utf8","logical_table":"utf8","start_ts":"int64",
                   "end_ts":"int64","columns":"utf8","schema_hash":"utf8"}
    });
    let registration = json!({
        "id":shard_id,"name":shard,"logical_table":"mon_host","start_ts":0,"end_ts":60,
        "columns":schema.to_string(),"schema_hash":"dc6721"
    });
    let rows = [
        json!({"active":true,"age":input["insert_age"].as_str().unwrap().parse::<i64>().unwrap(),
               "id":input["insert_id"]}),
        json!({"active":false,"age":input["minimum_age"].as_str().unwrap().parse::<i64>().unwrap(),
               "id":"second"}),
    ];
    let steps = [
        Step::extra(
            "table.describe",
            json!({"name":shard}),
            404,
            json!({"error":{"code":"not_found","message":"table not found","outcome":"not_applied"}}),
        ),
        Step::canonical(&vectors, "create"),
        Step::success(
            "table.describe",
            json!({"name":"mon_tables"}),
            registry.clone(),
        ),
        Step::success(
            "table.get",
            json!({"table_id":REGISTRY_ID,"key":shard_id}),
            registration.clone(),
        ),
        Step::canonical(&vectors, "insert_many"),
        Step::success("table.describe", json!({"name":"mon_tables"}), registry),
        Step::success(
            "query.collect",
            json!({"table_id":REGISTRY_ID,"query":{
                "select":null,"filter":{"op":"lt","column":"end_ts","value":61},
                "group_by":null,"aggregates":null,"order_by":null,"limit":64
            }}),
            json!([registration]),
        ),
        Step::canonical(&vectors, "drop"),
        Step::success(
            "table.delete",
            json!({"table_id":REGISTRY_ID,"key":shard_id}),
            json!(true),
        ),
    ];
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
    let mut client = Client::new(&TargetConfig {
        url: format!("http://{address}"),
        database: Some("analytics-v1".to_owned()),
        token: "fixture".to_owned(),
        ca_file: None,
    })
    .unwrap();
    let state = StateDir::new();
    let mut sink = Sink::open(&state.0, 1024 * 1024).unwrap();
    sink.enqueue(Batch {
        logical: "mon_host".to_owned(),
        shard: shard.to_owned(),
        start_ms: 0,
        end_ms: 60,
        schema: serde_json::from_value(schema).unwrap(),
        rows: rows.map(|row| row.as_object().unwrap().clone()).into(),
        registry: "mon_tables".to_owned(),
    })
    .unwrap();
    assert!(sink.flush_step(&mut client).unwrap());
    assert_eq!(sink.stats().rows_sent, 2);
    assert_eq!(sink.stats().buffered_rows, 0);
    sink.retain(&mut client, "mon_", 61).unwrap();
    peer.join().unwrap();
}

#[derive(Debug)]
enum Expected {
    Canonical(Value),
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
        Self::extra(operation, payload, 200, json!({"data":data}))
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
        match self.expected {
            Expected::Canonical(expected) => {
                let expected_line = format!(
                    "{} {} HTTP/1.1\r\n",
                    expected["method"].as_str().unwrap(),
                    expected["path"].as_str().unwrap(),
                );
                assert_eq!(request_line, expected_line);
                for (name, value) in expected["headers"].as_object().unwrap() {
                    assert_eq!(headers[name], value.as_str().unwrap());
                }
                assert_eq!(
                    raw.replacen(request_id, REQUEST_ID, 1),
                    expected["body"].as_str().unwrap()
                );
            }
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
