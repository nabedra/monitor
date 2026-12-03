# Real-server acceptance and measurements

`monitor.py` drives the shipped CLI and public OLAP HTTP API. `fixture.py`
starts a production `nabedra-db 0.4.0 olap` binary, a pinned local RustFS
container and a private TLS CA. It verifies conditional object writes before
starting. No AWS credentials, account, infrastructure, image publication or
package publication are used.

| Check | Input and load | Oracle and timing boundary |
| --- | --- | --- |
| `journey` | Linux standard collectors, CLI validation, invalid apply, send, retention and server restart | Compare every sampled field to stored rows; require all five table groups and combined CPU/memory host fields; verify shard UUID/schema registry; delete an expired shard through the daemon; persist counts and mutation replay decisions across a fenced server restart |
| `sustain` | Standard preset, real 30s sampling and 60s flush for 1800s; separate 3600s footprint | Stored rows equal durable sender counters; zero dropped/buffered rows/errors after healthy final drain; host/agent minimum cadence; each-second `/proc/PID/stat` CPU, RSS and thread samples |
| `fleet` | 10/50/200 synthetic hosts; five logical tables; each 60s flush offers host2/disk4/fs6/net4/agent1 rows; empty and 10k-row-per-table preloads | Open-loop phased arrivals; bounded 32 outstanding requests; retain missed slots, timeouts and errors; verify exact final counts per table and idempotent request replay |

Fleet signals use a compact four-column synthetic schema. They measure catalog
write cost and the standard write/batch shape, not collector cost or complete
standard schema payload size. Each point has 120s of offered load in Actions;
this brackets neither long-term capacity nor a production latency guarantee.
Every point reports offered writes and rows, achieved correct goodput, counts,
p50/p95/p99/max latency, sample count, queueing from scheduled arrival and
request wire latency. Errors remain in raw samples, including generator-bound
slots; they are never excluded from the denominator. One point is one trial;
repeat/spread evidence remains required for a capacity claim.

The footprint target comparisons are observations, not acceptance promises.
The canonical sustained runs use direct HTTPS and include startup samples.
`--observe` adds a loopback proxy to retain operation-level timings and JSON
payload sizes; that altered transport disqualifies footprint comparisons.
JSON payload size excludes HTTP/TLS overhead and is not billed wire traffic.
CAS retry counters are not exposed by the public API and are reported as
unavailable. The fixture records object-store sizes and catalog object sizes
after the run. Node exporter and Telegraf reference measurements remain
explicitly not run; comparisons to those agents need a separate matched run.

Build the monitor once, use an existing production database binary, install
`boto3==1.42.8`, and ensure Docker and OpenSSL are available. For example:

```sh
python3 bench/fixture.py --database-binary /path/to/nabedra-db \
  --monitor-binary target/release/nabedra-monitor --mode journey --out /tmp/monitor-journey
python3 bench/fixture.py --database-binary /path/to/nabedra-db \
  --monitor-binary target/release/nabedra-monitor --mode sustain --duration 1800 --out /tmp/monitor-standard
python3 bench/fixture.py --database-binary /path/to/nabedra-db \
  --monitor-binary target/release/nabedra-monitor --mode fleet --duration 120 --out /tmp/monitor-fleet
```

For a warm scoped check, use `sustain --duration 10 --accelerated`; its 1s
sampling/2s flush is labeled and cannot stand in for the standard 30-minute
run. To use an already-running isolated server, run `monitor.py` directly,
passing `--binary`, `--url`, `--ca`, and `--out`; the token is read from
`MONITOR_TEST_TOKEN`. Each invocation creates a unique table prefix. It never
stops that external server or deletes its unrelated tables. Test tables remain
for inspection; `fixture.py` removes its disposable local object-store container.

Actions runs the CLI journey and bounded fleet on each PR and on main pushes.
Adding the `qualify-monitor` PR label enables the real 30-minute and one-hour
runs concurrently on the PR revision, before the workflow reaches main.
Workflow dispatch offers the same qualification once available on main.
The build is shared across jobs; no full database builds run locally.
Raw JSON/log evidence is uploaded even on failure. Private keys are excluded.

Local regression evidence during development: the sustained oracle detected
29 buffered rows after a healthy SIGTERM on binary SHA-256
`3d12a7fb75b30fa59d5f55d4a3ef573b48cc32ce5d3655870e05280f719ccc04`.
With the bounded final-drain fix, the same real journey stored all 225 rows
and reported zero buffered/dropped rows and zero errors. These short WSL
checks establish sensitivity to that defect; canonical measurements still
come from the reviewed CI revision.
