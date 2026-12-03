use nabedra_monitor::{
    config::TargetConfig,
    sink::{Batch, Client, Sink},
};
use serde_json::{Value, json};
use std::{env, fs, path::PathBuf};
use ureq::tls::{Certificate, RootCerts, TlsConfig};
use uuid::Uuid;

#[test]
#[ignore = "requires an isolated Nabedra OLAP server and credentials"]
fn published_olap_round_trip() {
    let target = TargetConfig {
        url: env::var("MONITOR_TEST_URL").unwrap(),
        database: env::var("MONITOR_TEST_DATABASE").ok(),
        token: env::var("MONITOR_TEST_TOKEN").unwrap(),
        ca_file: env::var_os("MONITOR_TEST_CA").map(PathBuf::from),
    };
    let identity = Uuid::new_v4().simple().to_string();
    let prefix = format!("sink_{}_", &identity[..12]);
    let logical = format!("{prefix}probe");
    let shard = format!("{logical}_20261203");
    let mut client = Client::new(&target).unwrap();
    assert_eq!(client.probe_write().unwrap()["can_create_tables"], true);
    let state = Scratch(env::temp_dir().join(format!("nabedra-monitor-live-{identity}")));
    let expected = vec![
        json!({"id":"first", "count":9223372036854775807_i64, "ratio":4.0, "enabled":true}),
        json!({"id":"second", "count":-9223372036854775808_i64, "ratio":1.25, "enabled":false}),
    ];
    let mut queue = Sink::open(&state.0, 64 * 1024 * 1024).unwrap();
    queue
        .enqueue(Batch {
            logical: logical.clone(),
            shard: shard.clone(),
            start_ms: 10,
            end_ms: 20,
            schema: [
                ("id", "utf8"),
                ("count", "int64"),
                ("ratio", "float64"),
                ("enabled", "bool"),
            ]
            .into_iter()
            .map(|(key, ty)| (key.to_owned(), ty.to_owned()))
            .collect(),
            rows: expected
                .iter()
                .map(|row| row.as_object().unwrap().clone())
                .collect(),
            registry: format!("{prefix}tables"),
        })
        .unwrap();
    drop(queue);
    let mut queue = Sink::open(&state.0, 64 * 1024 * 1024).unwrap();
    queue.flush(&mut client).unwrap();
    assert_eq!(queue.stats().rows_sent, 2);
    assert_eq!(queue.stats().buffered_rows, 0);

    let registry = client.tables(&prefix).unwrap();
    assert_eq!(registry.as_array().unwrap().len(), 1);
    assert_eq!(registry[0]["name"], shard);
    assert_eq!(registry[0]["logical_table"], logical);
    let id = registry[0]["id"].as_str().unwrap();
    assert!(Uuid::parse_str(id).is_ok());

    let rows = operation(
        &target,
        "query.collect",
        json!({
            "table_id": id,
            "query": {
                "select": null, "filter": null, "group_by": null, "aggregates": null,
                "order_by": {"column":"id", "desc":false}, "limit":2,
            },
        }),
    );
    assert_eq!(rows, json!(expected));
    queue.retain(&mut client, &prefix, 21).unwrap();
    assert_eq!(client.tables(&prefix).unwrap(), json!([]));
    let registry_name = format!("{prefix}tables");
    let descriptor = operation(&target, "table.describe", json!({"name": registry_name}));
    operation(&target, "table.drop", json!({"table_id": descriptor["id"]}));
    println!(
        "confirmed two full rows, exact signed int64 bounds, registry and retention over {}",
        target.url
    );
}

fn operation(target: &TargetConfig, name: &str, payload: Value) -> Value {
    let mut settings = ureq::Agent::config_builder();
    if let Some(path) = &target.ca_file {
        let certificate = Certificate::from_pem(&fs::read(path).unwrap()).unwrap();
        let tls = TlsConfig::builder()
            .root_certs(RootCerts::from([certificate]))
            .build();
        settings = settings.tls_config(tls);
    }
    let agent = ureq::Agent::new_with_config(settings.build());
    let url = format!("{}/v1/operations", target.url.trim_end_matches('/'));
    let mut request = agent
        .post(url)
        .header("authorization", format!("Bearer {}", target.token));
    if let Some(database) = &target.database {
        request = request.header("x-nabedra-database", database);
    }
    let reply: Value = request
        .send_json(json!({
            "request_id": Uuid::new_v4(),
            "operation": name,
            "payload": payload,
        }))
        .unwrap()
        .body_mut()
        .read_json()
        .unwrap();
    reply["data"].clone()
}

struct Scratch(PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
