Nabedra Monitor is a small agent, `nabedra-monitor`, that runs in the background on a machine or container. It samples host, container and application signals and writes them as rows to tables in a Nabedra OLAP database. It is the collection half of a Grafana replacement: one config, one binary, no other services.

Status: proposal for approval, 2026-12-02. The commands, the config format, the field names and the defaults below are proposals. Implementation is planned for GPT Sol agents, sliced in [Work breakdown](#work-breakdown).

Nabedra Monitor is a separate product: its own repository, its own Cargo package and its own releases. It shares no code with Nabedra Database. The only link is the database's public HTTP API. See [Repository and package](#repository-and-package). This file is drafted in the database repository and moves to the new repository as its first commit.

## Goals

- **Two-step setup.** `nabedra-monitor install` asks what to collect and for the database credentials, then starts at every boot. `nabedra-monitor install config.json` does the same with no prompts, for EC2 user data, images and containers.
- **Runs until removed.** Only `stop` or `uninstall` stop collection. Reboots, crashes, network loss and server outages do not.
- **Uses almost nothing.** One static binary, no runtime, two threads, fixed memory. Targets in [Footprint](#footprint).
- **Flexible.** Collectors, fields, cadence, table names, column names, labels and aggregation can be set in the config file or with CLI commands, and take effect without a restart.
- **Never duplicates or silently loses a row.** Each batch is written once, even if a response is lost or the agent restarts, and is kept on disk while the database is unreachable, up to a set size.

Out of scope for this plan: dashboards, alerting and log shipping. They read the tables this agent writes and get their own plans.

---

## Commands

```sh
nabedra-monitor install                    # interactive: credentials, what to collect, cadence
nabedra-monitor install config.json        # no prompts; also: install --url ... --token-file ... --preset standard
nabedra-monitor status [--json]            # running?, target, last write, rows sent, buffered rows, errors
nabedra-monitor stop                       # stop and stay stopped across reboots
nabedra-monitor start                      # undo stop
nabedra-monitor uninstall [--purge]        # remove the service; --purge also removes config, token and buffer

nabedra-monitor target                     # show the database rows are sent to
nabedra-monitor target set --url https://<id>.db.nabedra.com --database ops --token-file ./token
                                           # tests the new target, then switches; buffered rows go to the new target

nabedra-monitor collect                    # list collectors: enabled?, interval, table, row estimate per day
nabedra-monitor collect enable process --top 10
nabedra-monitor collect disable network
nabedra-monitor cadence --interval 15s     # all collectors; cadence cpu --interval 5s for one
nabedra-monitor cadence --flush 120s       # how often buffered rows are sent

nabedra-monitor columns cpu                # field -> column, type, unit, enabled
nabedra-monitor columns cpu --only user_pct,system_pct,iowait_pct
nabedra-monitor columns cpu --rename user_pct=cpu_user
nabedra-monitor columns cpu --table host   # write cpu into a shared table (see "Shared tables")

nabedra-monitor config show|edit|validate FILE|apply FILE   # apply replaces the whole config and reloads
nabedra-monitor test [--send]              # sample once and print the rows; --send writes them
nabedra-monitor doctor                     # check permissions, connectivity, token, table limits
nabedra-monitor run --config FILE          # foreground; what the service runs, and the container entrypoint
```

`init` is an alias of `install`; `delete` and `remove` are aliases of `uninstall`. Every command that changes the config validates it, writes it atomically, then asks the running agent to reload. A change that fails validation leaves the old config in force. Exit codes match `nabedra`: `0` success, `2` invalid arguments or config, `1` runtime failure.

### Interactive install

```text
$ sudo nabedra-monitor install
Database URL: https://3f2a….db.nabedra.com
Database name (blank for default): ops
Data token: ********                          (hidden; or --token-file)
✓ Connected, token accepted, can create tables

What should this machine report?
  [x] host      CPU, memory, load, pressure, uptime
  [x] disk      I/O per device
  [x] fs        space and inodes per mount
  [x] net       traffic and errors per interface, TCP states
  [ ] process   top processes by CPU and memory
  [ ] cgroup    container CPU, memory and throttling limits
  [ ] check     HTTP and TCP probes
  [ ] exec      your own script's numbers
How often? (1) every 60s  (2) every 30s [default]  (3) every 10s  (4) custom
Labels (key=value, blank to finish): env=prod
                                      service=api

Config:  /etc/nabedra-monitor/config.json
Token:   /etc/nabedra-monitor/token (0600)
Service: nabedra-monitor.service, enabled, running
First rows written to mon_host_20261202 (4 rows)
```

`install` refuses to run twice. Use `config apply` or the other commands to change an installed agent, or `uninstall` first.

---

## Config file

One JSON file. Everything except `target` has a default, so the smallest config is just the target.

```json
{
  "version": 1,
  "target": {
    "url": "https://3f2a.db.nabedra.com",
    "database": "ops",
    "token": "${NABEDRA_TOKEN}"
  },
  "preset": "standard",
  "labels": { "env": "prod", "service": "api" },
  "interval": "30s",
  "flush": "60s",
  "tables": { "prefix": "mon_", "shard": "day", "retention": "14d" },
  "collectors": {
    "cpu":     { "interval": "10s", "rename": { "user_pct": "cpu_user" } },
    "process": { "top": 10, "by": "cpu" },
    "net":     { "include": ["eth*", "ens*"] },
    "check":   { "interval": "30s", "targets": [ { "name": "api", "url": "https://api.example.com/health" } ] },
    "exec":    { "interval": "60s", "command": ["/opt/app/metrics.sh"],
                 "columns": { "queue_depth": "int64", "worker_busy_pct": "float64" } },
    "disk":    false
  },
  "buffer": { "max_disk": "64MiB" }
}
```

| Key | Default | Meaning |
| --- | --- | --- |
| `target.url` | required | OLAP API URL. Must be `https`, except for `localhost` and loopback addresses. |
| `target.database` | none | Sent as `X-Nabedra-Database`. |
| `target.token` / `token_file` | one required | Data token. `${VAR}` reads an environment variable. On `install` an inline token moves to the protected token file and the stored config keeps only `token_file`. |
| `target.ca_file` | system roots | Extra CA bundle. |
| `preset` | `standard` | Starting set of collectors and intervals; keys below override it. |
| `host` | `auto` | Host name column value. `auto` is the hostname, or the instance or task ID in the cloud. |
| `labels` | `{}` | Constant `utf8` columns added to every row. |
| `cloud_labels` | `true` | Add `cloud_region`, `cloud_zone`, `instance_id`, `instance_type` from EC2 IMDSv2, ECS task metadata, Azure Container Apps environment or Kubernetes downward API, when present. One lookup at start. |
| `interval` | preset | How often a row is taken, for collectors without their own `interval`. 1 s minimum. |
| `flush` | `60s` | How often buffered rows are sent. Each host adds a random offset within the window so a fleet does not write at the same moment. |
| `aggregate` | off | `{"stats": ["avg", "max"]}` samples at `interval` but writes one row per `flush` with one column per field and stat, for example `user_pct_avg`, `user_pct_max`. Fewer rows for the same detail. |
| `tables.prefix` | `mon_` | Prefix of every table. |
| `tables.shard` | `day` | `hour`, `day`, `week` or `month`. See [Tables](#tables-in-olap). |
| `tables.retention` | `14d` | Shards older than this are dropped. `0` keeps everything. |
| `collectors.<name>` | preset | `false` disables, `{}` enables with defaults, an object overrides. Common keys: `interval`, `fields` (list or `"*"`), `rename`, `table`, `aggregate`. Collector-specific keys are listed with each collector. |
| `buffer.max_disk` | `64MiB` | Spool size while the target is unreachable. When full, the oldest batches are dropped and counted. |

Presets: `minimal` (host, fs; every 60s), `standard` (host, disk, fs, net, agent; every 30s), `full` (standard plus per-core CPU, process top 10, cgroup, TCP states; every 10s).

Containers and CI pass secrets as environment variables, so `${VAR}` works everywhere in `target`. `run --config` reads the file each start and never writes it.

---

## What it collects

Every row has `id` (`utf8` key), `ts` (`int64`, Unix milliseconds), `host` (`utf8`), the labels, and the fields below. The `id` is `<ts, 13 digits>-<host hash, 8 hex>-<ordinal>`, so keys sort by time and the same row always gets the same key.

The OLAP engine has four types (`utf8`, `int64`, `float64`, `bool`) and no nulls. A field that a machine cannot report is written as `0`, `""` or `false`; `columns <collector>` lists each field's fill value. Rates are per second over the last interval. Percentages are 0 to 100.

| Collector | Row per | Default fields (abridged) | Source on Linux |
| --- | --- | --- | --- |
| `cpu` | host (or core with `per_core: true`) | `user_pct system_pct iowait_pct steal_pct irq_pct idle_pct load1 load5 load15 procs_running procs_blocked ctx_switches_s interrupts_s` | `/proc/stat`, `/proc/loadavg` |
| `memory` | host | `total_b used_b available_b cached_b buffers_b used_pct swap_used_b swap_total_b major_faults_s oom_kills` | `/proc/meminfo`, `/proc/vmstat` |
| `pressure` | host | `cpu_some_pct io_some_pct io_full_pct mem_some_pct mem_full_pct` (avg10) | `/proc/pressure/*` |
| `system` | host, every 5 min | `uptime_s boot_ts os kernel arch cpus procs threads fds_used fds_max agent_version` | `/proc`, `uname` |
| `disk` | block device | `reads_s writes_s read_bps write_bps await_ms util_pct queue_depth` | `/proc/diskstats` |
| `fs` | mount | `mount fstype total_b used_b free_b used_pct inodes_used_pct readonly` | `statvfs`, `/proc/self/mountinfo` |
| `net` | interface | `rx_bps tx_bps rx_pps tx_pps rx_errors_s tx_errors_s rx_drops_s tx_drops_s` | `/proc/net/dev` |
| `tcp` | host | `established time_wait close_wait listen retrans_s resets_s active_opens_s` | `/proc/net/snmp`, `/proc/net/sockstat` |
| `cgroup` | own cgroup, or each child cgroup with `children: true` | `cpu_usage_pct cpu_limit_cores throttled_pct mem_used_b mem_limit_b mem_used_pct oom_events pids io_read_bps io_write_bps` | cgroup v2, v1 fallback |
| `process` | process (top N, or `match` names) | `pid name cmd cpu_pct rss_b threads fds read_bps write_bps uptime_s` | `/proc/<pid>/*` |
| `check` | target | `name kind target up status latency_ms cert_days_left error` | HTTP(S) or TCP probe |
| `exec` | line of output | the declared `columns` | runs `command`, reads JSON objects or `key=value` lines from stdout, with a timeout |
| `agent` | host | `rows_sent rows_dropped buffered_b send_ms errors rss_b cpu_pct` | the agent itself |

`host`, `memory`, `pressure` and `system` default to one shared table, `mon_host`, so one row per tick holds the machine's main numbers. `cpu` and `memory` names stay prefixed in that table (`cpu_user_pct`, `mem_used_pct`).

Later collectors, each a separate slice after v1: `prometheus` (scrape an endpoint, map chosen series to columns), `statsd` (local UDP receiver for application counters and timings), `gpu` (NVIDIA through NVML loaded at run time), `journald` (error counts by unit), and Windows and macOS sources.

### Shared tables and custom columns

- `fields` picks which fields become columns. `rename` changes column names. Names must match `[A-Za-z_][A-Za-z0-9_]{0,63}`, and `validate` rejects duplicates and more than 128 columns in one table.
- `table` sends a collector to a named table. Collectors that write one row per host and share a table and interval are joined into one row. Collectors with a row per device or process cannot share a table with others.
- `exec` declares its own columns and types, so any number an application can print becomes a column.
- `columns` shows the result for every table: column, type, source collector and field, unit.

---

## Tables in OLAP

The current OLAP limits decide this design (see the [server reference](https://github.com/nabedra/database/blob/main/server/docs/reference.md#storage-behavior-and-limits)):

| Limit today | Consequence |
| --- | --- |
| 100,000 rows and 64 MiB of logical data per table | Time series need many tables. |
| No nulls, no `ALTER`, full rows required | A column change needs a new table. |
| One catalog commit per write, for the whole database | The number of writes per second, not rows, limits the fleet. |
| `table.drop` removes the entry but not the S3 objects | Retention frees catalog room, not bucket space. |
| No time-bucket function in queries | The agent writes bucket columns when asked (`tables.buckets: ["1m", "1h"]` adds `ts_1m`, `ts_1h`). |

So each logical table is written as **shards**: `mon_host_20261202` for `shard: day`, `mon_host_2026120214` for `hour`. When a shard fills, the next write gets `limit_exceeded` and the agent moves to `mon_host_20261202_2`. When the table's schema in the database does not match the agent's, because hosts run different configs, the agent writes to `mon_host_20261202_<schema hash, 6 hex>` instead of failing.

Every shard is recorded in `mon_tables`, one row per shard: `name`, `logical_table`, `start_ts`, `end_ts`, `columns` (JSON), `schema_hash`. Dashboards and `nabedra-monitor tables` find data for a time range there instead of guessing names. Retention drops shards whose `end_ts` is older than `retention`, and their `mon_tables` rows. Any agent may do this; a second drop of the same shard is a no-op.

```mermaid
flowchart LR
    subgraph Host
      S[Sampler thread<br/>collectors on their own intervals] -->|rows| B[Batcher<br/>one batch per shard per flush]
      B -->|bounded channel| W[Sender thread]
      W <-->|unsent batches| D[(Spool on disk<br/>64 MiB, oldest dropped first)]
    end
    W -->|table.insert_many<br/>same request ID on every retry| A[OLAP API]
    W -->|table.create, table.drop| A
    A --> C[(mon_host_20261202<br/>mon_disk_20261202<br/>mon_tables …)]
    R[CLI] -->|write config, reload| S
    R -->|read state.json| W
```

### Rows and writes per host

At the `standard` preset, every 30 s and a 60 s flush, one host with two disks, three mounts and two interfaces writes about:

| Table | Rows per day | Writes per day |
| --- | --- | --- |
| `mon_host` | 2,880 | 1,440 |
| `mon_disk` | 5,760 | 1,440 |
| `mon_fs` | 8,640 | 1,440 |
| `mon_net` | 5,760 | 1,440 |
| `mon_agent` | 1,440 | 1,440 |

That is 24,480 rows and 7,200 writes (one per table per flush, 0.083 per second) per host per day. A `day` shard of `mon_fs` holds 11 such hosts before it rolls to `_2`. Phase 0 measures how many writes per second one database sustains and how write cost grows with shard size. The measured numbers set the default `flush`, `shard` and the fleet size the docs promise. `doctor` prints this table for the local config.

### Exactly once

A batch gets a request ID when it is formed and keeps it in the spool. Every resend uses the same ID and the same body. The server returns the original decision for a repeated request, also after a server restart, so a lost response or an agent crash never writes a batch twice. Row keys are deterministic, so a resend after the decision record expires fails as a duplicate key and the agent counts the batch as already written.

A batch that the server rejects as invalid (`validation_error`) is logged, counted in `mon_agent.rows_dropped`, and removed. An unreachable server, `overloaded`, `storage_error` or `outcome_unknown` keeps the batch in the spool and retries with jittered backoff up to 5 minutes.

### Target change

`target set` tests the new URL and token first. Then the agent finishes the batch in flight, points the sender at the new target, and sends buffered rows there. `--drop-buffer` discards them instead. The old database keeps what it already has.

---

## Background service

| Platform | Installed as | Notes |
| --- | --- | --- |
| Linux with systemd | `/etc/systemd/system/nabedra-monitor.service`, enabled | v1. `Restart=always`, `DynamicUser=yes`, `ProtectSystem=strict`, `NoNewPrivileges=yes`, `Nice=10`, `CPUQuota=5%`, `MemoryMax=64M`, token passed with `LoadCredential=`. The `process` collector adds `CAP_SYS_PTRACE` and `CAP_DAC_READ_SEARCH` only when enabled. |
| Container | no service; `run` is the entrypoint or a sidecar | v1. Container Apps, ECS and Kubernetes restart it. A scratch image holds only the binary. To watch the Docker host instead of the container, mount `/proc` and `/sys` read-only and set `NABEDRA_MONITOR_ROOT=/host`. |
| Linux without systemd | OpenRC or SysV script | Later. `install` says so and prints the `run` command. |
| macOS | launchd daemon | Later. |
| Windows | Windows service | Later. |

`install` needs root, because it writes `/etc`, the unit and the token. `run` does not. State lives in `/var/lib/nabedra-monitor/` (spool, `state.json` with the last write, counters and errors), which `status` reads, so the CLI needs no socket to the agent. Reload is `SIGHUP` (`systemctl reload`); the agent also notices a changed config file within one interval.

EC2 user data:

```sh
#!/bin/sh
set -eu
install -m 0755 ./nabedra-monitor /usr/local/bin/nabedra-monitor   # from the release, see "Distribution"
cat > /tmp/monitor.json <<'EOF'
{ "version": 1,
  "target": { "url": "https://3f2a.db.nabedra.com", "database": "ops",
              "token": "${NABEDRA_TOKEN}" },
  "labels": { "env": "prod", "service": "api" } }
EOF
NABEDRA_TOKEN="$(aws ssm get-parameter --name /ops/nabedra-token --with-decryption --query Parameter.Value --output text)" \
  nabedra-monitor install /tmp/monitor.json
rm /tmp/monitor.json
```

Container sidecar:

```yaml
- name: nabedra-monitor
  image: nabedra/monitor:0.1.0
  args: ["run", "--config", "/etc/nabedra-monitor/config.json"]
  env: [{ name: NABEDRA_TOKEN, secretRef: nabedra-token }]
  resources: { cpu: 0.05, memory: 32Mi }
```

---

## Implementation

### Repository and package

The monitor is fully separate from Nabedra Database:

| | Nabedra Database | Nabedra Monitor |
| --- | --- | --- |
| Repository | `nabedra/database` | `nabedra/monitor`, cloned locally as `Nabedra/nabedra-monitor/`, next to `Nabedra/nabedra-database/` |
| Cargo package | `nabedra-database` (`nabedra-db`) | `nabedra-monitor`, a single crate at the repository root |
| Install | `cargo install nabedra-database` | `cargo install nabedra-monitor --locked`, or a static binary, or the `nabedra/monitor` image |
| Versions | `0.3.x` | Its own, starting at `0.1.0` |
| Releases, CI, issues | the database's | its own |

Why separate: the monitor runs on every machine, the database on a few. Each is installed, versioned and released independently, so fixing a collector never waits for a database release, and installing the agent never builds or downloads database code. The agent's dependency tree stays small enough to audit.

Rules for the split:

- **No shared code.** The monitor depends on no `nabedra-*` crate and does not use the Python or TypeScript ORM. It implements the few OLAP operations it needs (`table.describe`, `table.create`, `table.insert_many`, `table.list`, `table.drop`) on the public `POST /v1/operations` API.
- **The API is the contract.** The monitor keeps a copy of the database's OLAP wire vectors in `tests/contract/olap-vectors.json`, with the database tag it came from. A CI job fetches the vectors from the newest database release and fails when they differ, so a breaking API change shows up as a failing check instead of a broken fleet. The database repository adds vectors for `table.create`, `table.insert_many`, `table.list` and `table.drop` (it covers only `table.describe` and `table.insert` today). That is the one change in the database repository.
- **Compatibility table.** The README lists which monitor versions work with which database versions. `doctor` reads the server version from `/health/ready` or the first response, and warns when it is outside the tested range.
- **Own agent rules.** The new repository gets its own `AGENTS.md`, CI, branch protection and release workflow. The database's design-review gate, `modules.toml` and test tiers do not apply to it. A change that needs a new server capability (see [Decisions](#decisions-for-the-user)) is planned and reviewed in the database repository and the monitor adopts it after it ships.
- **Toolchain.** The monitor pins its own `rust-toolchain.toml` and dependency versions with `=`, starting from the same versions the database uses.

Creating the GitHub repository and reserving `nabedra-monitor` on crates.io need the user's approval. They are the first step of M0.

### Layout

| Path | Contents |
| --- | --- |
| `Cargo.toml`, `Cargo.lock`, `rust-toolchain.toml` | The one crate, binary `nabedra-monitor` |
| `AGENTS.md`, `plans/olap-monitor.md` | Agent rules and this plan |
| `src/main.rs`, `src/cli/` | `clap` commands and the interactive install |
| `src/config/` | Schema, `${VAR}` substitution, presets, validation, atomic write |
| `src/model/` | Field catalog → table plans: field selection, renames, shared tables, aggregates, bucket columns, schema hash, shard names |
| `src/collect/` | One file per collector, plus fixtures under `tests/fixtures/proc/` |
| `src/daemon/` | Scheduler, reload, `state.json`, self-telemetry |
| `src/sink/` | OLAP client, batcher, spool, shard registry and retention |
| `src/service/` | systemd now; launchd, Windows and OpenRC later |
| `deploy/` | Unit file, Dockerfile, user-data and sidecar examples, example configs |
| `tests/contract/` | The copied OLAP wire vectors and the database tag they came from |
| `bench/` | The Phase 0 load tool and the footprint harness |
| `.github/workflows/` | Build and test, contract check against the newest database release, release |

Dependencies: `clap`, `serde`, `serde_json`, `ureq` with `rustls` on `ring` (the repository's only TLS provider), `libc`, `signal-hook`, and a small prompt library for `install`. No async runtime: two threads (sampler and sender) and blocking I/O. Collectors read `/proc` and `/sys` into reused buffers and parse without allocating per tick. Rows are encoded straight to JSON bytes.

### Interfaces

```rust
pub enum ColumnType { Utf8, Int64, Float64, Bool }

pub struct FieldSpec {
    pub name: &'static str,        // stable field name, e.g. "user_pct"
    pub ty: ColumnType,
    pub unit: &'static str,        // "pct", "bytes", "per_s", ...
    pub fill: Value,               // written when the machine cannot report it
    pub default_on: bool,
    pub help: &'static str,
}

pub trait Collector {
    fn name(&self) -> &'static str;
    fn fields(&self) -> &[FieldSpec];          // dynamic for exec
    fn row_per(&self) -> RowPer;               // Host, Device, Process, Target, Line
    /// Append one sample. Rates use the previous sample kept inside the collector.
    fn sample(&mut self, now: Instant, out: &mut SampleSink) -> Result<(), CollectError>;
}

pub struct TablePlan {                     // built by model/ from config + field catalogs
    pub logical: String,                   // "mon_host"
    pub columns: Vec<(String, ColumnType, Source)>,
    pub schema_hash: [u8; 3],
}

pub trait Target {                         // sink/olap_client.rs; a fake implements it in tests
    fn describe(&mut self, table: &str) -> Result<Option<Schema>, SendError>;
    fn create(&mut self, table: &str, schema: &Schema, key: &str) -> Result<(), SendError>;
    fn insert_many(&mut self, req: &PreparedBatch) -> Result<u64, SendError>; // fixed request_id + body
    fn drop_table(&mut self, table: &str) -> Result<(), SendError>;
}
```

The OLAP client speaks the existing v0 `POST /v1/operations` envelope (`table.describe`, `table.create`, `table.insert_many`, `table.list`, `table.drop`) and changes nothing in the server. Batches respect the 10,000-row and 8 MiB limits and split when larger.

### Footprint

| Measure | Target, `standard` preset |
| --- | --- |
| Binary, static musl x86_64 | ≤ 6 MiB |
| Resident memory, steady | ≤ 10 MiB, plus the spool's in-memory index |
| CPU, 2-vCPU host | ≤ 0.1% of one core average; ≤ 1% during a flush |
| Threads | 2 (3 while `check` or `exec` runs) |
| Network | ≤ 30 KiB per flush |

Measured over one hour with `/proc/<pid>/stat` sampled each second, reporting mean, p99 and max. Run the same measurement for Prometheus `node_exporter` and Telegraf on the same host as a reference.

### Distribution

From the `nabedra/monitor` repository's own release workflow, on a version tag:

- `cargo publish` of `nabedra-monitor` to crates.io, so `cargo install nabedra-monitor --locked` works on any machine with Rust.
- Static musl binaries for Linux `x86_64` and `aarch64` with SHA-256 checksums, attached to the GitHub release. These are what EC2 user data and images download.
- The `nabedra/monitor` scratch image for both architectures.

Its releases do not follow or wait for [Releasing Nabedra](https://github.com/nabedra/database/blob/main/.agents/skills/nabedra-change/references/releasing.md). Each release still needs the user's go-ahead.

---

## Phases

| Phase | Delivers | Exit evidence |
| --- | --- | --- |
| 0. Measure | A load tool that simulates N agents against a real S3 OLAP database | Writes per second, p50/p99 `insert_many` latency vs. shard size, CAS retries, catalog size for 10, 50 and 200 simulated hosts. Sets the defaults and the documented fleet size. |
| 1. Agent core | Config, model, Linux collectors (`cpu memory pressure system disk fs net tcp cgroup agent`), OLAP client, spool, sharding, retention, `run`, `test`, `doctor` | Fixture tests per collector, contract replay, fault-injection tests below, footprint run. |
| 2. Install and CLI | systemd install and uninstall, interactive install, `install FILE`, `target`, `collect`, `cadence`, `columns`, `config`, `status`, reload | Install, reboot and uninstall on an Ubuntu 24.04 and an Amazon Linux 2023 VM. |
| 3. More sources | `process`, `check`, `exec`; container image; EC2 and sidecar examples | Container Apps or ECS sidecar run for 24 h; EC2 user-data boot test. |
| 4. Later | `prometheus`, `statsd`, `gpu`, `journald`; macOS and Windows | Own acceptance each. |

### Tests

- **Collectors.** Each parses recorded `/proc` and `/sys` trees from real machines: EC2 Nitro, a laptop, cgroup v1 and v2 containers, a host without PSI. Golden rows per fixture.
- **Model.** Golden table plans for each preset and for rename, shared-table, aggregate and bucket configs. Validation rejects bad names, duplicates, types and more than 128 columns.
- **Client.** Replay the copied OLAP wire vectors in `tests/contract/` and compare the bytes the client sends. The database repository adds the missing `table.create`, `table.insert_many`, `table.list` and `table.drop` cases first (slice D1), so the monitor and the ORMs are checked against the same bytes.
- **Exactly once.** With a fake target: drop the response after the commit, kill the agent between commit and spool removal, restart the server mid-flush, return `outcome_unknown`. Assert every row arrives once.
- **Sharding.** Fill a shard to `limit_exceeded`; two hosts with different schemas; two agents dropping the same expired shard.
- **Live.** `nabedra database serve` on MinIO, run `standard` for 30 minutes, then check row counts, `mon_tables` and retention against the agent's counters.
- **Footprint** as above, attached to the PR.

---

## Work breakdown

For GPT Sol agents. The workflow follows the database's [subagent-driven workflow](https://github.com/nabedra/database/blob/main/.agents/skills/nabedra-change/references/subagent-driven-development.md), copied into the new repository's `AGENTS.md`. The lead creates the repository, the crate skeleton and the interfaces above first (slice M0). Each later slice owns only its paths. `Cargo.toml` and `src/main.rs` belong to the lead. Paths below are in `nabedra/monitor` unless marked.

| Slice | Owns | Needs | Done when |
| --- | --- | --- | --- |
| D1 Vectors (database repo) | `orm/contract/olap/vectors.json` and both ORM replay tests | — | `table.create`, `table.insert_many`, `table.list`, `table.drop` cases pass from Python and TypeScript |
| M0 Skeleton | New repository, `Cargo.toml`, `main.rs`, interface modules, `AGENTS.md`, CI, crates.io name | user approval | `cargo build` and an empty `cargo test` pass in CI |
| M1 Load tool | `bench/` | M0 | Phase 0 numbers in the PR |
| M2 Config | `src/config/` | M0 | Presets, `${VAR}`, validation and atomic write tested |
| M3 Model | `src/model/` | M0 | Golden table plans |
| M4 Collectors | `src/collect/` except `process check exec` | M0 | Fixture tests for all core collectors |
| M5 Sink | `src/sink/`, `tests/contract/` | M0, M3, D1 | Contract replay, exactly-once and sharding tests |
| M6 Daemon | `src/daemon/`, `run`, `test`, `doctor` | M2–M5 | Live 30-minute run, footprint run |
| M7 Service and CLI | `src/service/`, `src/cli/` | M6 | VM install, reboot, uninstall |
| M8 Extra collectors | `collect/{process,check,exec}.rs` | M4 | Fixture and probe tests |
| M9 Packaging | `deploy/`, `README.md`, release workflow | M7 | Image, EC2 and sidecar examples run; a dry-run release builds the crate, binaries and image |

---

## Decisions for the user

1. **Scale today vs. a server change.** With the limits above, the agent works for small and medium fleets with sharded tables. Past the Phase 0 numbers, the fix is on the server: an append-only time-series table kind with no 100,000-row cap, time partitions, retention that deletes objects, nullable and added columns, and batched commits across tables. That is an L2 change with its own plan and design review. The agent's sink would detect the capability and stop sharding, with no change to commands or config. Proposed: ship the agent on today's server, and start the server plan only if Phase 0 shows the limits bind for the fleets you expect.
2. **Linux first.** v1 covers Linux hosts and containers. Windows and macOS services come later. Proposed: yes.
3. **Repository.** Create `nabedra/monitor` on GitHub and reserve `nabedra-monitor` on crates.io. Proposed: yes, as the first step of M0.
4. **Default cadence.** `standard` every 30 s, sent every 60 s, daily shards, 14-day retention. Phase 0 may change these.
