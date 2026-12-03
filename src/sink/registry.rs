use crate::Result;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use uuid::Uuid;

use super::{Client, client::Descriptor, spool::Table};

#[derive(Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Registration {
    pub id: Uuid,
    pub name: String,
    pub logical_table: String,
    pub start_ts: i64,
    pub end_ts: i64,
    pub columns: String,
    pub schema_hash: String,
}

pub(super) fn schema() -> BTreeMap<String, String> {
    [
        ("id", "utf8"),
        ("name", "utf8"),
        ("logical_table", "utf8"),
        ("start_ts", "int64"),
        ("end_ts", "int64"),
        ("columns", "utf8"),
        ("schema_hash", "utf8"),
    ]
    .into_iter()
    .map(|(name, ty)| (name.to_owned(), ty.to_owned()))
    .collect()
}

pub(super) fn matches(
    descriptor: &Descriptor,
    name: &str,
    schema: &BTreeMap<String, String>,
) -> bool {
    descriptor.name == name
        && !descriptor.id.is_nil()
        && &descriptor.schema == schema
        && descriptor.key == "id"
        && descriptor.format == "parquet"
        && descriptor.nullable_columns.is_empty()
}

pub(super) fn ensure_table(client: &Client, table: &Table) -> Result<Descriptor> {
    let base = client.table(&table.shard, &table.schema)?;
    if matches(&base, &table.shard, &table.schema) {
        return Ok(base);
    }

    let name = alternate_name(table);
    let alternate = client.table(&name, &table.schema)?;
    if !matches(&alternate, &name, &table.schema) {
        return Err(format!("monitor shard {name} has a different schema").into());
    }
    Ok(alternate)
}

pub(super) fn generation_exists(client: &Client, table: &Table, id: Uuid) -> Result<bool> {
    for name in [&table.shard, &alternate_name(table)] {
        if client
            .describe(name)?
            .is_some_and(|descriptor| descriptor.id == id)
        {
            return Ok(true);
        }
    }
    Ok(false)
}

fn alternate_name(table: &Table) -> String {
    format!("{}_{}", table.shard, table.schema_hash)
}

pub(super) fn register(client: &Client, table: &Table, physical: &Descriptor) -> Result<()> {
    let schema = schema();
    let registry = client.table(&table.registry, &schema)?;
    if !matches(&registry, &table.registry, &schema) {
        return Err(format!("monitor registry {} has a different schema", table.registry).into());
    }
    let row = Registration {
        id: physical.id,
        name: physical.name.clone(),
        logical_table: table.logical.clone(),
        start_ts: table.start_ms,
        end_ts: table.end_ms,
        columns: serde_json::to_string(&table.schema)?,
        schema_hash: table.schema_hash.clone(),
    };
    let key = row.id.to_string();
    let expected = serde_json::to_value(&row)?;
    if let Some(existing) = client.get(registry.id, &key)? {
        return check_registration(existing, &expected);
    }
    match client.insert(registry.id, &row) {
        Ok(()) => Ok(()),
        Err(error) if error.duplicate_key() => client.get(registry.id, &key)?.map_or_else(
            || Err(error.into()),
            |row| check_registration(row, &expected),
        ),
        Err(error) => Err(error.into()),
    }
}

fn check_registration(existing: Value, expected: &Value) -> Result<()> {
    if &existing == expected {
        return Ok(());
    }
    Err("monitor registry contains a conflicting shard record".into())
}

pub(super) fn expired(
    client: &Client,
    registry: Uuid,
    before_ms: i64,
) -> Result<Vec<Registration>> {
    Ok(collect(
        client,
        registry,
        json!({"op":"lt","column":"end_ts","value":before_ms}),
        64,
    )?)
}

pub(super) fn list(client: &Client, registry: Uuid) -> Result<Vec<Registration>> {
    const PAGE: usize = 64;
    let order = json!({"column":"id","desc":false});
    let mut rows = Vec::new();
    let mut cursor: Option<Uuid> = None;
    loop {
        let filter = cursor.map_or(
            Value::Null,
            |id| json!({"op":"gt","column":"id","value":id}),
        );
        let page: Vec<Registration> = query(client, registry, filter, order.clone(), PAGE)?;
        let size = page.len();
        if size > PAGE {
            return Err("Nabedra returned more monitor registry rows than requested".into());
        }
        for row in page {
            if cursor.is_some_and(|id| id >= row.id) {
                return Err("Nabedra returned monitor registry rows out of order".into());
            }
            cursor = Some(row.id);
            rows.push(row);
        }
        if size < PAGE {
            return Ok(rows);
        }
    }
}

pub(super) fn collect<T: serde::de::DeserializeOwned>(
    client: &Client,
    table_id: Uuid,
    filter: Value,
    limit: usize,
) -> std::result::Result<Vec<T>, super::client::Error> {
    query(client, table_id, filter, Value::Null, limit)
}

fn query<T: serde::de::DeserializeOwned>(
    client: &Client,
    table_id: Uuid,
    filter: Value,
    order_by: Value,
    limit: usize,
) -> std::result::Result<Vec<T>, super::client::Error> {
    client.operation(
        "query.collect",
        json!({
            "table_id": table_id,
            "query": {
                "select": null,
                "filter": filter,
                "group_by": null,
                "aggregates": null,
                "order_by": order_by,
                "limit": limit,
            },
        }),
    )
}
