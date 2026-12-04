# Linux collector fixtures

The proc files use WSL Ubuntu and Linux cgroup counter formats, with shortened
device lists, addresses, paths and counters for deterministic samples. The
collector integration tests copy the snapshot to a temporary root and advance
cumulative kernel counters at a known interval. Cgroup v1 and v2 controller
files and process directories are populated in the tests.

# Fake Nabedra Database server

`fake_server.rs` is shared by `cli.rs` and `sink_delivery.rs`. It answers like Nabedra
Database 0.5.1 for the operations the monitor uses. Beyond the basics, it can:

- send replies with `request_id: null` before the operation is read (`refusals`: 429, 503,
  403 and so on), answer 401 for a wrong token, and refuse a body over a smaller limit with
  413 "request body exceeds 8 MiB" (`body_limit`), as the real server does;
- answer `table.add_column` with 409 `conflict` "operation schema changed after
  admission", either on demand (`schema_changed`) or because a concurrent schema change
  really landed between admission and execution (`admission_pause`);
- answer `table.insert_many` with the same 409 (`insert_conflicts`), as the real server
  does when another client changed the schema (a `table.drop_column`) between admission
  and execution. The decision is recorded for the request id like every mutation's, so the
  same id and body get the same 409 back for ever, and the rows are not applied. Combined
  with `Fault::Disconnect` it leaves a poisoned id in the spool, as a pre-fix monitor did;
- answer `table.insert_many` for an existing table with 413 `limit_exceeded` and a capacity
  message ("worker resource limit exceeded" or "worker storage capacity unavailable"),
  `not_applied`, for the next N requests or until a test clears it (`capacity`,
  `capacity_message`). The real server answers this for its own load, not for the request,
  and records it for the request id like any decision: the same id replays it, a fresh id
  is decided afresh;
- answer the next `table.insert_many` requests for an existing table with any chosen
  status, code and message in the real error shape, recorded for the request id
  (`insert_refusals`): an unknown 409, a size 413, a very long message;
- keep refusing the `table.insert_many` requests that match a rule, for a table name or for
  any write that carries a given key, for ever or a set number of times
  (`standing_refusals`, built with `Refusal::table` or `Refusal::row`). It models a server
  that refuses one table's rows, or one particular row, for as long as the test wants, and it
  records each refusal for its request id like any decision;
- apply a `table.insert_many` and then hold its reply (`hold_writes`, ended by clearing
  it): a write whose outcome the sender never learns;
- pause before it handles a chosen operation (`delays`), and note every request when it
  arrives (`arrived`), before any pause, so a test can act while a request is in flight.

Where it differs from the real server: it holds one lock while it handles a request (only
`add_column` is admitted and applied in two steps), so it cannot show a mutation that is
slow for other reasons; it never sends a version header unless told to; the status codes
and messages of 429/503/403 replies are the tests' own choice, because the real wording
is not in the public contract. Its capacity and `insert_refusals` replies are scripted by
the test and decided before the table is looked at, whereas the real server decides capacity
when a worker runs the request; it records a 408/429 for a request id when told to, which the
real server does not (it does not store those decisions).
