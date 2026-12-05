# Wire contract replay

`olap-vectors.json` is a byte-for-byte copy of the database ORM fixture
`orm/contract/olap/vectors.json` at the commit in `source.json`. It records
exchanges of **Nabedra Database 0.4.0** (the pinned snapshot inherits the 0.4.0
behaviour at `ba6efb81c1f31c2cea4be67810076ec1110e3902`; the database repository
has no 0.4.0 Git tag). The file is never edited here. Monitor targets database
0.5.1, so this test is a floor, not a statement about 0.5.1.

`cargo test --locked --test contract` runs the real Monitor client and sink against
a peer that serves the recorded responses.

## What is covered

| Test | Recorded by the database | Checked |
| --- | --- | --- |
| `table_inspection_sends_the_recorded_describe_request_and_reads_the_recorded_descriptor` | `describe` request and response | Request line, headers and body bytes (request id substituted); the descriptor parses and reconciles with a matching spec. |
| `a_sink_write_sends_the_recorded_insert_many_request_and_accepts_the_recorded_count` | `insert_many` request and response | Request line, headers and body bytes, including the exact int64 bounds and the Unicode key; the numeric count is accepted. The `table.describe` before it is **not** recorded: the peer answers it with the recorded `create` descriptor (with `column_ids`) and checks only the operation and payload. |
| `losing_a_create_to_the_recorded_name_conflict_describes_again_and_writes` | `create` request, the `create rejects a name conflict` case, `insert_many` | The monitor's `table.create` equals the recorded bytes **plus one field**, `"nullable_columns":[]` (the vectors predate it). It then handles the recorded 409 `table name already exists` by describing again and writing. The two `table.describe` requests are not recorded; only their operation and payload are checked. |

## What is not covered

* **`table.create` with a non-empty `nullable_columns`** (the shape every monitor
  table uses) has no recorded exchange.
* **`table.add_column`** has no recorded exchange.
* A descriptor that carries `nullable_columns` has no recorded response.
* A row that omits a nullable column, and the database's row validation, are not
  recorded.
* `table.list_page` with the monitor's `limit: 1` (used by the readiness and
  authorization probe), `table.drop` of the monitor's random scratch table (the write
  probe) and `query.collect` with an `or` of `eq` filters (duplicate-key
  verification) differ from the recorded requests, so they are not replayed here.
* HTTP errors the vectors do not record: 401, 413 and 409 for a reused request id.

Covering table creation with nullable columns and column addition needs **new
vectors from the database repository** (`orm/contract/olap/vectors.json`), recorded
from a server that implements them. The monitor repository must not invent them.
Those exchanges, and the 0.5.1 behaviour of row validation, are exercised only
against the fake server in `tests/fixtures/fake_server.rs`, which is written from the
database source and is not evidence about the real server. Run `tests/sink_live.rs`
against an isolated server for that.

The drift workflow always checks the pinned snapshot. It also compares the newest
GitHub database release when one exists. A release commit that is an ancestor of the
vector snapshot is skipped.
