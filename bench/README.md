# Real-server acceptance and measurements

`monitor.py` drives the shipped CLI, the daemon and the public OLAP HTTP API.
`fixture.py` starts a production `nabedra-db 0.5.1 olap` binary, a pinned local
RustFS container and a private TLS CA (or loopback HTTP with `--plain-http`). It
verifies conditional object writes before starting. No AWS credentials, account,
infrastructure, image publication or package publication are used.

The monitor writes every category into one table (`target.table`, default
`monitor`), so each check below looks at that one table.

| Check | Input and load | Oracle and timing boundary |
| --- | --- | --- |
| `journey` | `config validate`, `metrics --json`, invalid `config apply`, `doctor`, `test --send` with the standard preset; a table created in advance with renamed `ts` and `cpu_user_pct`; a table with a conflicting column type; the daemon on an aligned clock; a table dropped under a running daemon; a database restart | Every sampled row equals its stored row and every other column reads null; only `id`, `ts`, `host` and `category` are required; rows of a tick share one `ts`; the faster category writes proportionally more rows; a refused change names the column and types and leaves the config file and the table unchanged; missing columns are added to an existing table; a dropped table is recreated with no dropped rows; table ids, counts and a mutation replay decision survive a fenced server restart |
| `sustain` | Standard preset on the default clock (`every` 1m) for 1800 s; separate 3600 s footprint run | Stored rows equal durable sender counters; zero dropped or buffered rows and zero errors after a healthy final drain; every category that emits one row per tick wrote at least `floor(duration / every) - 1` rows; each-second `/proc/PID/stat` CPU, RSS and thread samples |
| `fleet` | 10, 50 and 200 synthetic hosts share one table; each host sends one `insert_many` of 19 rows (the standard preset's shape) per 60 s; the table starts empty or with 110000 rows | Open-loop phased arrivals; bounded 32 outstanding requests; retain missed slots, timeouts and errors; verify the exact final count and idempotent request replay. The 110000-row preload also checks that one table keeps accepting rows past 100000 |

Fleet rows use a compact synthetic schema (`id`, `ts`, `host`, `category` and one
nullable `value`). They measure the cost of the shared table and the standard
write shape, not collector cost or the complete standard payload size. Each point
has 120 s of offered load in Actions; this brackets neither long-term capacity nor
a production latency guarantee. Every point reports offered writes and rows,
achieved correct goodput, counts, p50/p95/p99/max latency, sample count, queueing
from scheduled arrival and request wire latency. Errors remain in raw samples,
including generator-bound slots; they are never excluded from the denominator. One
point is one trial; repeat/spread evidence remains required for a capacity claim.

A client timeout does not say whether the server stored the write, so the fleet
mode never counts it as a failure. It resends the same request id and body until
the server gives a definite answer (the server replays its original decision) and
then counts the write by that answer. The report states the reconciled timeouts and
resends; a write that never gets a definite answer within `--reconcile-timeout`
(300 s) is reported as outcome-unknown, and the stored count may then exceed the
acknowledged rows by at most those rows. `--request-timeout` (30 s) sets when a
request is treated as outcome-unknown. The report and its samples are written even
when a check fails.

"Pass" judges errors and exact counts only, unless `--max-p99-ms N` is given: then a
point whose 99th-percentile whole-push latency (scheduled arrival to the last
acknowledgement, reconciled timeouts included) exceeds N ms fails, and the report
records the threshold, the measured p99 and `latency_ok` per point. The summary line
always prints p50, p99 and max and any threshold.

The footprint target comparisons are observations, not acceptance promises.
The canonical sustained runs use direct HTTPS and include startup samples.
`--observe` adds a loopback proxy to retain operation-level timings, request
counts per operation and JSON payload sizes; that altered transport disqualifies
footprint comparisons. JSON payload size excludes HTTP/TLS overhead and is not
billed wire traffic. CAS retry counters are not exposed by the public API and are
reported as unavailable. The fixture records object-store sizes and catalog object
sizes after the run. Node exporter and Telegraf reference measurements remain
explicitly not run; comparisons to those agents need a separate matched run.
Numbers taken with a debug build of the monitor are not footprint evidence.

Build the monitor once, use an existing production database binary
(`cargo install nabedra-database --version '=0.5.1' --no-default-features
--features olap,s3`), install `boto3==1.42.8`, and ensure Docker and OpenSSL are
available. For example:

```sh
python3 bench/fixture.py --database-binary /path/to/nabedra-db \
  --monitor-binary target/release/nabedra-monitor --mode journey --out /tmp/monitor-journey
python3 bench/fixture.py --database-binary /path/to/nabedra-db \
  --monitor-binary target/release/nabedra-monitor --mode sustain --duration 1800 --out /tmp/monitor-standard
python3 bench/fixture.py --database-binary /path/to/nabedra-db \
  --monitor-binary target/release/nabedra-monitor --mode fleet --duration 120 --out /tmp/monitor-fleet
```

For a warm scoped check, use `sustain --duration 15 --accelerated`; its 1 s
clock is labeled and cannot stand in for the standard 30-minute run. For a quick
fleet smoke, run `monitor.py fleet` directly with `--hosts 10 --preload 0 110000
--duration 20 --every 10`. To use an already-running isolated server, run
`monitor.py` directly, passing `--binary`, `--url`, `--ca` (HTTPS only) and `--out`;
the token is read from `MONITOR_TEST_TOKEN`. Each invocation creates uniquely named
tables. It never stops that external server or deletes its unrelated tables. Test
tables remain for inspection; `fixture.py` removes its disposable local
object-store container.

Besides these harness modes, `tests/sink_live.rs` runs the monitor's own sink
against a running server (`MONITOR_TEST_URL`, `MONITOR_TEST_TOKEN`; see the file
header). It covers table creation, reconciliation, typed round trips, replay and
a 110000-row table; `MONITOR_TEST_ROWS` changes the size.

Actions runs the CLI journey and bounded fleet on each PR and on main pushes.
Adding the `qualify-monitor` PR label enables the real 30-minute and one-hour
runs concurrently on the PR revision, before the workflow reaches main.
Workflow dispatch offers the same qualification once available on main.
The build is shared across jobs; no full database builds run locally.
Raw JSON/log evidence is uploaded even on failure. Private keys are excluded.
