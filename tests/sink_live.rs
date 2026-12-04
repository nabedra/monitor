//! Live checks of the sink against a real Nabedra OLAP server (database 0.5.1).
//!
//! Run with:
//!
//! ```sh
//! MONITOR_TEST_URL=http://127.0.0.1:PORT MONITOR_TEST_TOKEN=... \
//!   cargo test --locked --test sink_live -- --ignored --nocapture --test-threads=1
//! ```
//!
//! Optional: `MONITOR_TEST_DATABASE`, `MONITOR_TEST_CA` (a PEM file for a private CA) and
//! `MONITOR_TEST_ROWS` (rows for the single-table scale check, default 110000; it needs more
//! than 100000 to mean anything, so set a smaller number only for a quick smoke run).
//! Every table is created under a unique `sink_<random>_` name and dropped afterwards.

use nabedra_monitor::{
    config::TargetConfig,
    sink::{Batch, Client, Conflict, Sink, TableSpec},
};
use serde_json::{Map, Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    env, fs,
    path::PathBuf,
    time::Instant,
};
use ureq::tls::{Certificate, RootCerts, TlsConfig};
use uuid::Uuid;

const SPOOL: u64 = 256 * 1024 * 1024;

fn target() -> TargetConfig {
    TargetConfig {
        url: env::var("MONITOR_TEST_URL").expect("MONITOR_TEST_URL"),
        database: env::var("MONITOR_TEST_DATABASE").ok(),
        token: env::var("MONITOR_TEST_TOKEN").expect("MONITOR_TEST_TOKEN"),
        ca_file: env::var_os("MONITOR_TEST_CA").map(PathBuf::from),
    }
}

/// Unique names, scratch state and cleanup for one test.
struct Live {
    target: TargetConfig,
    agent: ureq::Agent,
    prefix: String,
    state: PathBuf,
    tables: Vec<String>,
}

impl Live {
    fn new() -> Self {
        let target = target();
        let mut settings = ureq::Agent::config_builder().http_status_as_error(false);
        if let Some(path) = &target.ca_file {
            let certificate = Certificate::from_pem(&fs::read(path).unwrap()).unwrap();
            let tls = TlsConfig::builder()
                .root_certs(RootCerts::from([certificate]))
                .build();
            settings = settings.tls_config(tls);
        }
        let identity = Uuid::new_v4().simple().to_string();
        Self {
            target,
            agent: ureq::Agent::new_with_config(settings.build()),
            prefix: format!("sink_{}_", &identity[..12]),
            state: env::temp_dir().join(format!("nabedra-monitor-live-{}", &identity[..12])),
            tables: Vec::new(),
        }
    }

    fn table(&mut self, suffix: &str) -> String {
        let name = format!("{}{suffix}", self.prefix);
        self.tables.push(name.clone());
        name
    }

    /// One raw operation with a chosen request id. Returns the HTTP status and the body.
    fn raw(&self, request_id: Uuid, operation: &str, payload: Value) -> (u16, Value) {
        let url = format!("{}/v1/operations", self.target.url.trim_end_matches('/'));
        let mut request = self
            .agent
            .post(url)
            .header("authorization", format!("Bearer {}", self.target.token));
        if let Some(database) = &self.target.database {
            request = request.header("x-nabedra-database", database);
        }
        let mut response = request
            .send_json(json!({
                "request_id": request_id,
                "operation": operation,
                "payload": payload,
            }))
            .unwrap();
        let status = response.status().as_u16();
        (status, response.body_mut().read_json().unwrap())
    }

    /// An operation that must succeed. Returns its `data`.
    fn operation(&self, operation: &str, payload: Value) -> Value {
        let (status, body) = self.raw(Uuid::new_v4(), operation, payload);
        assert_eq!(status, 200, "{operation}: {body}");
        body["data"].clone()
    }

    fn describe(&self, name: &str) -> Option<Value> {
        let (status, body) = self.raw(Uuid::new_v4(), "table.describe", json!({"name": name}));
        match status {
            200 => Some(body["data"].clone()),
            404 => None,
            _ => panic!("table.describe {name}: HTTP {status} {body}"),
        }
    }

    fn id(&self, name: &str) -> String {
        self.describe(name).expect("table exists")["id"]
            .as_str()
            .unwrap()
            .to_owned()
    }

    fn query(&self, id: &str, count: bool, query: Value) -> Value {
        let mut full = json!({
            "select": null, "filter": null, "group_by": null, "aggregates": null,
            "order_by": null, "limit": null,
        });
        for (key, value) in query.as_object().unwrap() {
            full[key] = value.clone();
        }
        self.operation(
            if count {
                "query.count"
            } else {
                "query.collect"
            },
            json!({"table_id": id, "query": full}),
        )
    }

    /// The server returns counts as decimal strings.
    fn count(&self, id: &str) -> u64 {
        match self.query(id, true, json!({})) {
            Value::String(text) => text.parse().unwrap(),
            other => other.as_u64().unwrap(),
        }
    }

    fn rows(&self, id: &str) -> Vec<Map<String, Value>> {
        let rows = self.query(
            id,
            false,
            json!({"order_by": {"column":"id","desc":false}, "limit": 10000}),
        );
        rows.as_array()
            .unwrap()
            .iter()
            .map(|row| row.as_object().unwrap().clone())
            .collect()
    }

    fn sink(&self) -> Sink {
        Sink::open(&self.state, SPOOL).unwrap()
    }

    fn client(&self) -> Client {
        Client::new(&self.target).unwrap()
    }
}

impl Drop for Live {
    fn drop(&mut self) {
        for name in &self.tables {
            if let Some(descriptor) = self.describe_quiet(name) {
                let _ = self.raw(
                    Uuid::new_v4(),
                    "table.drop",
                    json!({"table_id": descriptor["id"]}),
                );
            }
        }
        let _ = fs::remove_dir_all(&self.state);
    }
}

impl Live {
    fn describe_quiet(&self, name: &str) -> Option<Value> {
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.describe(name)))
            .ok()
            .flatten()
    }
}

/// The monitor's fixed columns plus `extra`. Everything else is nullable.
fn spec(name: &str, extra: &[(&str, &str)]) -> TableSpec {
    let required = ["id", "ts", "host", "category"];
    let mut schema: BTreeMap<String, String> = [
        ("id", "utf8"),
        ("ts", "int64"),
        ("host", "utf8"),
        ("category", "utf8"),
    ]
    .into_iter()
    .chain(extra.iter().copied())
    .map(|(column, ty)| (column.to_owned(), ty.to_owned()))
    .collect();
    schema.insert("id".into(), "utf8".into());
    TableSpec {
        name: name.to_owned(),
        key: "id".into(),
        schema,
        required: required.iter().map(|column| (*column).to_owned()).collect(),
    }
}

fn row(value: Value) -> Map<String, Value> {
    value.as_object().unwrap().clone()
}

/// A stored row reads back with every other column of the table as null.
fn with_nulls(spec: &TableSpec, row: &Map<String, Value>) -> Map<String, Value> {
    spec.schema
        .keys()
        .map(|column| {
            (
                column.clone(),
                row.get(column).cloned().unwrap_or(Value::Null),
            )
        })
        .collect()
}

fn flush_all(sink: &mut Sink, client: &mut Client) {
    while sink.flush_step(client).unwrap() {}
}

#[test]
#[ignore = "requires an isolated Nabedra OLAP server and credentials"]
fn single_table_round_trip() {
    let mut live = Live::new();
    let mut client = live.client();
    assert_eq!(client.probe_write().unwrap()["can_create_tables"], true);

    // Create with nullable columns; the rows survive a restart of the sink (spool replay).
    let name = live.table("mon");
    let base = spec(
        &name,
        &[
            ("cpu_user_pct", "float64"),
            ("fs_mount", "utf8"),
            ("fs_readonly", "bool"),
            ("fs_total_b", "int64"),
        ],
    );
    let rows = vec![
        row(json!({"id":"a-cpu","ts":i64::MAX,"host":"h1","category":"cpu","cpu_user_pct":4.0})),
        row(
            json!({"id":"b-fs","ts":1,"host":"h1","category":"fs","fs_mount":"/",
                   "fs_readonly":true,"fs_total_b":i64::MAX}),
        ),
        row(
            json!({"id":"c-fs","ts":i64::MIN,"host":"h1","category":"fs","fs_mount":"/data",
                   "fs_readonly":false,"fs_total_b":i64::MIN}),
        ),
    ];
    let mut sink = live.sink();
    sink.enqueue(Batch {
        table: base.clone(),
        rows: rows.clone(),
    })
    .unwrap();
    drop(sink);
    let mut sink = live.sink();
    assert_eq!(sink.stats().buffered_rows, 3);
    flush_all(&mut sink, &mut client);
    assert_eq!(sink.stats().rows_sent, 3);
    assert_eq!(sink.stats().buffered_rows, 0);

    let descriptor = live.describe(&name).unwrap();
    let id = descriptor["id"].as_str().unwrap().to_owned();
    assert_eq!(descriptor["key"], "id");
    let nullable: BTreeSet<String> = descriptor["nullable_columns"]
        .as_array()
        .unwrap()
        .iter()
        .map(|column| column.as_str().unwrap().to_owned())
        .collect();
    assert_eq!(nullable, base.nullable());
    assert!(!nullable.contains("ts") && !nullable.contains("id"));
    let stored = live.rows(&id);
    let expected: Vec<_> = rows.iter().map(|row| with_nulls(&base, row)).collect();
    assert_eq!(
        stored, expected,
        "typed rows round trip with nulls elsewhere"
    );

    // Reconcile: a wider spec adds only the missing columns to the same table.
    let wider = spec(
        &name,
        &[
            ("cpu_user_pct", "float64"),
            ("fs_mount", "utf8"),
            ("fs_readonly", "bool"),
            ("fs_total_b", "int64"),
            ("memory_used_pct", "float64"),
            ("agent_errors", "int64"),
        ],
    );
    let check = client.inspect_table(&wider).unwrap();
    assert!(check.exists && check.conflict.is_none());
    assert_eq!(check.add, ["agent_errors", "memory_used_pct"]);
    assert_eq!(check.free, 128 - wider.schema.len());
    let memory = row(json!({"id":"d-mem","ts":2,"host":"h1","category":"memory",
                            "memory_used_pct":61.5}));
    sink.enqueue(Batch {
        table: wider.clone(),
        rows: vec![memory.clone()],
    })
    .unwrap();
    flush_all(&mut sink, &mut client);
    assert_eq!(live.id(&name), id, "reconcile keeps the table");
    let after = live.describe(&name).unwrap();
    assert_eq!(
        after["schema"].as_object().unwrap().len(),
        wider.schema.len()
    );
    assert_eq!(after["schema"]["memory_used_pct"], "float64");
    let stored = live.rows(&id);
    assert_eq!(stored.len(), 4);
    assert_eq!(stored[3], with_nulls(&wider, &memory));
    assert_eq!(
        stored[0]["memory_used_pct"],
        Value::Null,
        "old rows read null"
    );
    assert_eq!(client.inspect_table(&wider).unwrap().add.len(), 0);

    // Replay of identical rows (a request the server may already have applied) is accepted.
    let again = Sink::open(&live.state.join("replay"), SPOOL);
    let mut again = again.unwrap();
    again
        .enqueue(Batch {
            table: wider.clone(),
            rows: rows.clone(),
        })
        .unwrap();
    flush_all(&mut again, &mut client);
    assert_eq!(again.stats().rows_sent, 3);
    assert_eq!(again.stats().rows_dropped, 0);
    assert_eq!(live.count(&id), 4, "identical rows are not stored twice");

    // The same keys with other values are a real conflict: settled as rejected, not stored.
    let mut changed = rows[0].clone();
    changed.insert("cpu_user_pct".into(), json!(99.0));
    let mut other = Sink::open(&live.state.join("conflict"), SPOOL).unwrap();
    other
        .enqueue(Batch {
            table: wider.clone(),
            rows: vec![changed],
        })
        .unwrap();
    let error = other.flush_step(&mut client).unwrap_err().to_string();
    assert!(error.contains("conflicts with stored rows"), "{error}");
    assert_eq!(other.stats().rows_dropped, 1);
    assert_eq!(live.rows(&id)[0]["cpu_user_pct"], json!(4.0));

    // The server's own replay contract for one request id.
    let request_id = Uuid::new_v4();
    let payload =
        json!({"table_id": id, "rows": [{"id":"e-replay","ts":3,"host":"h1","category":"cpu"}]});
    let first = live.raw(request_id, "table.insert_many", payload.clone());
    let second = live.raw(request_id, "table.insert_many", payload);
    assert_eq!(first, second);
    assert_eq!(first.0, 200);
    let different = live.raw(
        request_id,
        "table.insert_many",
        json!({"table_id": id, "rows": [{"id":"e-other","ts":3,"host":"h1","category":"cpu"}]}),
    );
    assert_eq!(different.0, 409);
    assert_eq!(different.1["error"]["code"], "conflict");
    assert_eq!(live.count(&id), 5);

    // A dropped table is created again by the next write.
    live.operation("table.drop", json!({"table_id": id}));
    let late = row(json!({"id":"f-late","ts":4,"host":"h1","category":"cpu","cpu_user_pct":1.0}));
    sink.enqueue(Batch {
        table: wider.clone(),
        rows: vec![late],
    })
    .unwrap();
    flush_all(&mut sink, &mut client);
    let recreated = live.id(&name);
    assert_ne!(recreated, id);
    assert_eq!(live.count(&recreated), 1);
    assert_eq!(sink.stats().rows_dropped, 0);
    println!("round trip, reconcile, replay, conflict and drop recovery confirmed");
}

#[test]
#[ignore = "requires an isolated Nabedra OLAP server and credentials"]
fn existing_table_conflicts_are_refused() {
    let mut live = Live::new();
    let client = live.client();
    let wanted = spec("unused", &[("cpu_user_pct", "float64")]);
    let cases: [(&str, Value, &str); 3] = [
        (
            "ts_key",
            json!({"schema":{"id":"utf8","ts":"int64","host":"utf8","category":"utf8"},
                   "key":"ts","nullable_columns":["id"]}),
            "primary key",
        ),
        (
            "type",
            json!({"schema":{"id":"utf8","ts":"int64","host":"utf8","category":"utf8",
                             "cpu_user_pct":"utf8"},
                   "key":"id","nullable_columns":["cpu_user_pct"]}),
            "cpu_user_pct",
        ),
        (
            "required",
            json!({"schema":{"id":"utf8","ts":"int64","host":"utf8","category":"utf8",
                             "team_owner":"utf8"},
                   "key":"id"}),
            "not nullable",
        ),
    ];
    for (suffix, mut payload, needle) in cases {
        let name = live.table(suffix);
        payload["name"] = json!(name);
        payload["format"] = json!("parquet");
        live.operation("table.create", payload);
        let before = live.describe(&name).unwrap();
        let mut wanted = wanted.clone();
        wanted.name = name.clone();
        let error = client.ensure_table(&wanted).unwrap_err();
        assert!(error.downcast_ref::<Conflict>().is_some(), "{error}");
        assert!(error.to_string().contains(needle), "{error}");
        let check = client.inspect_table(&wanted).unwrap();
        assert!(check.conflict.is_some());
        assert_eq!(
            live.describe(&name).unwrap(),
            before,
            "table must not change"
        );
    }

    // No room: 126 columns leave two free, the monitor needs more.
    let name = live.table("full");
    let mut schema = json!({"id":"utf8","ts":"int64","host":"utf8","category":"utf8"});
    let mut nullable = Vec::new();
    for index in 0..122 {
        let column = format!("x{index:03}");
        schema[&column] = json!("int64");
        nullable.push(column);
    }
    live.operation(
        "table.create",
        json!({"name":name,"schema":schema,"key":"id","format":"parquet",
               "nullable_columns":nullable}),
    );
    let mut wide = spec(&name, &[]);
    for index in 0..5 {
        wide.schema.insert(format!("m{index}"), "int64".into());
    }
    let before = live.describe(&name).unwrap();
    let error = client.ensure_table(&wide).unwrap_err();
    assert!(error.downcast_ref::<Conflict>().is_some(), "{error}");
    assert!(error.to_string().contains("only 2 of 128"), "{error}");
    assert_eq!(live.describe(&name).unwrap(), before);
    println!("wrong key, wrong type, required column and no room all refused");
}

/// The design keeps every category in one table, so the table must keep accepting rows
/// past 100000. 11 requests of at most 10000 rows each, through the real sink.
#[test]
#[ignore = "requires an isolated Nabedra OLAP server; writes 110000 rows"]
fn one_table_holds_more_than_100000_rows() {
    let total: u64 = env::var("MONITOR_TEST_ROWS")
        .ok()
        .map_or(110_000, |value| value.parse().unwrap());
    let mut live = Live::new();
    let mut client = live.client();
    let name = live.table("scale");
    let table = spec(&name, &[("load_value", "float64")]);
    let mut sink = live.sink();
    let started = Instant::now();
    for start in (0..total).step_by(20_000) {
        let rows = (start..(start + 20_000).min(total))
            .map(|index| {
                row(
                    json!({"id": format!("{index:09}"), "ts": index as i64, "host": "scale",
                           "category": "load", "load_value": index as f64 / 4.0}),
                )
            })
            .collect();
        sink.enqueue(Batch {
            table: table.clone(),
            rows,
        })
        .unwrap();
        flush_all(&mut sink, &mut client);
    }
    let stats = sink.stats();
    assert_eq!(stats.rows_sent, total);
    assert_eq!(stats.rows_dropped, 0);
    assert_eq!(stats.buffered_rows, 0);
    let id = live.id(&name);
    assert_eq!(live.count(&id), total, "the server counted every row");
    let last = format!("{:09}", total - 1);
    let found = live.query(
        &id,
        false,
        json!({"filter": {"op":"eq","column":"id","value":last}, "limit": 2}),
    );
    assert_eq!(
        found.as_array().unwrap().len(),
        1,
        "the newest row is readable"
    );
    println!(
        "{total} rows in one table in {:.1}s through the sink; server counted {total}",
        started.elapsed().as_secs_f64()
    );
}
