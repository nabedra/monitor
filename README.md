# Nabedra Monitor

Nabedra Monitor collects Linux host, container and application metrics and writes them directly to Nabedra OLAP. It uses one binary, one JSON config file and a local disk spool.

Nabedra Monitor is available under the [MIT License](LICENSE).

## Build and run

On Linux with Rust 1.94.1 or newer, install from GitHub once the monitor source is on `main`.

```sh
cargo install --locked --git https://github.com/nabedra/monitor
```

For a local checkout, `cargo build --locked` builds the binary and `cargo install --path . --locked` installs it using the checkout's pinned Rust toolchain.

Save the example configuration as `config.json`. It targets a native standalone OLAP server on `http://127.0.0.1:8000`. Export `NABEDRA_TOKEN` with the server's data token. To read the token from a file, replace the `target.token` field with `"token_file": "/path/to/token"` inside `target`. Relative target file paths are resolved next to the config file. [Example config](deploy/config.example.json)

```sh
nabedra-monitor config validate config.json
nabedra-monitor --config config.json doctor
nabedra-monitor --config config.json test
nabedra-monitor run --config config.json
```

`doctor` checks readiness, authenticates and creates and drops a scratch table. It reports the configured row estimate and the protocol's 10,000-row and 8 MiB request limits.

### Choose the target

- **Native standalone OLAP.** Set `target.url` to the server origin and use its data token. Leave `target.database` unset. `nabedra-db serve` serves one database at the bucket and prefix configured on the server.
- **Application gateway.** Set `target.url` to the gateway origin and use its application bearer token. Set `target.database` only if the gateway authorizes that named database for the token. Monitor sends it as `X-Nabedra-Database`. The gateway authenticates the token and maps the authorized selector to the tenant's storage. Expose `GET /health/ready` and `POST /v1/operations` at the origin root. For a gateway mounted under a path, route the root operation endpoint to its authenticated handler.

Monitor requires an origin URL with a scheme, host and optional port. Use HTTPS for remote targets and HTTP only on loopback. HTTPS verifies the endpoint and encrypts traffic. Set `target.ca_file` to a PEM bundle when using a private CA. Tenant isolation comes from the gateway's token and storage authorization or separate standalone deployments with distinct data tokens and scoped storage credentials.

## Linux service

On a systemd host, `sudo nabedra-monitor install` prompts for configuration and hides the token. Leave the database-name prompt blank for standalone OLAP. On an image or in user data, pass `sudo nabedra-monitor install config.json` to skip prompts. You can also use `install --url URL --token-file FILE --preset standard`. A successful install validates the target, installs a systemd unit and starts collection.

```sh
sudo nabedra-monitor status --json
sudo nabedra-monitor collect
sudo nabedra-monitor collect enable process --top 10
sudo nabedra-monitor cadence cpu --interval 5s
sudo nabedra-monitor cadence --flush 120s
sudo nabedra-monitor columns cpu --rename user_pct=cpu_user
sudo nabedra-monitor target set --url https://example.db.nabedra.com --token-file ./token
sudo nabedra-monitor tables
sudo nabedra-monitor stop
sudo nabedra-monitor start
sudo nabedra-monitor uninstall --purge
```

For a gateway that authorizes a named database, add `--database NAME` to `target set`.

The service runs as a dynamic, unprivileged user. The installed configuration is in `/etc/nabedra-monitor/config.json`. Its token lives in a root-owned credential file at `/etc/nabedra-monitor/token` (mode `0600`), passed to the service with `LoadCredential`. The process collector's additional capabilities are enabled only when configured. Changing that setting restarts the running service to apply the capability change.

`config apply FILE` and other config commands validate before replacing the config atomically. The foreground agent also watches its config file for changes. A SIGHUP reloads referenced token and CA files. `target set` verifies the new target and directs queued batches to it. `--drop-buffer` clears the queue at the config transition. `stop` disables the service at boot and `start` reenables it. `uninstall` preserves data on disk unless you pass `--purge`.

## Sampling and storage

| Preset | Sources | Sample interval |
| --- | --- | --- |
| `minimal` | CPU, memory, pressure, system, filesystem | 60 s |
| `standard` | Minimal plus disk, network and agent telemetry | 30 s |
| `full` | Standard plus per-core CPU, TCP, processes and cgroups | 10 s |

System metrics default to five-minute updates. Agent telemetry defaults to the flush interval. The standard flush interval is 60 s with an initial random offset. Optional HTTP, TCP and exec collectors need an explicit target or command definition.

The process collector defaults to the top 10 processes. A `match` filter selects up to 1,024 matching processes. Set `top` to apply a smaller ranking limit to that selection.

`columns COLLECTOR` lists the available fields and their output names, types and fill values. `fields`, `rename` and `table` can override each collector. The default `mon_host` table joins CPU, memory, pressure and system values. Additional single-row collectors can share a table if their sampling interval and aggregation mode match. `aggregate.stats` supports `min`, `max`, `avg` and `sum`. For example, `"aggregate": {"stats": ["avg", "max"]}` emits numeric summaries per entity per flush. With `tables.buckets`, a duration such as `1m` adds a UTC millisecond bucket column `ts_1m`.

Physical tables use hourly, daily, ISO-week or monthly UTC shards. Weekly shards use `_wYYYYWW` with the ISO week-year, and monthly shards use `_mYYYYMM`. Daily shards and 14-day retention are the defaults. The `mon_tables` registry, available through `nabedra-monitor tables`, stores the logical name, physical table name and UUID, UTC bounds, schema and schema hash. Retention removes catalog entries from the server. It follows the server's storage cleanup behavior. When configurations disagree on the same table schema, the monitor adds a stable schema hash suffix.

A completed spool enqueue is durable. Retries reuse the persisted request ID and body after process restart or a lost response. When Nabedra definitively rejects an oversized request, the monitor retries with smaller chunks against the same physical table. The default spool limit is 64 MiB. The agent counts dropped rows when it exhausts disk or memory buffering, when validation or an irreconcilable key conflict prevents delivery, when a single row exceeds server limits, or when a bound shard has been retired. A spool write failure stops the daemon so the next start can recover from the durable queue. Systemd restarts it automatically. Measurements still in the sampler's current flush window are held in memory.

Foreground runs use `NABEDRA_MONITOR_STATE` when set. An unprivileged run otherwise uses the current user's state directory. The systemd service uses `/var/lib/nabedra-monitor`. `test --send` keeps a separate manual spool for each target URL and database.

## Containers

Use `run --config /config/config.json` as the entry point. Mount a writable state volume per agent and a config file readable by the image's UID 65532. Feed the token from your platform's secrets. Both the [Kubernetes](deploy/kubernetes-sidecar.yml) and [Container Apps](deploy/container-apps-sidecar.yml) examples require a separate state location per replica. The EC2 example reads a token from SSM and shows a named gateway target. For standalone OLAP, use the server origin and omit `database`. [EC2 user-data fragment](deploy/ec2-user-data.sh)

For a local container build, place a static Linux executable at `deploy/dist/amd64/nabedra-monitor` or `deploy/dist/arm64/nabedra-monitor`, then build with `docker build -f deploy/Dockerfile deploy`. To observe a Docker host, mount its procfs and sysfs read-only under `/host` and set `NABEDRA_MONITOR_ROOT=/host`. EC2 IMDSv2, ECS task metadata and selected Azure Container Apps or Kubernetes environment variables can add cloud columns at startup.

## Compatibility and evidence

| Monitor | Nabedra Database | Evidence |
| --- | --- | --- |
| 0.1.0 development | 0.4.0 | Public HTTPS OLAP API, write probe, shard writes and retention |

The wire client uses `POST /v1/operations`. If the server omits its version from both readiness and operation replies, `doctor` reports it as unavailable. Nabedra OLAP 0.4.0 stores table data and namespace membership in bounded shards and pages. Monitor follows the request limits and keeps time sharding for retention and schema suffixes to handle schema changes. [Nabedra OLAP 0.4.0 release notes](https://github.com/nabedra/database/blob/main/docs/releases/v0.4.0.md)

Run `cargo test --locked` for CLI and integration checks. Fixture, live acceptance and package jobs are separate. The package workflow has a dry-run default. Publication requires an explicit dispatch on the release tag. Support for other operating-system services is deferred.

### Fleet measurements

Each 120-second case ran synthetic clients, Nabedra OLAP 0.4.0, and a local RustFS store on the same 2-vCPU runner. Clients used loopback HTTPS and staggered their 60-second flushes. Each flush sent five serial writes with 17 rows total. Whole-flush latency ran from the scheduled start to the last acknowledgement. [Fleet qualification run](https://github.com/nabedra/monitor/actions/runs/47122117079)

| Synthetic hosts | Whole-flush p99, empty tables | Whole-flush p99, 10,000 rows preloaded per table |
| ---: | ---: | ---: |
| 10 | 169 ms | 1,385 ms |
| 50 | 148 ms | 926 ms |
| 200 | 156 ms | 293 ms |

Across all six cases, all 5,200 offered writes succeeded with zero errors. The test verified the exact contents of all 17,680 measurement rows and idempotent replay. The highest offered load was 16.67 writes/s at 200 hosts. Size a production fleet and assess service targets using the actual provider, endpoint, and expected load. [Acceptance workload and metrics](bench/README.md)

### Standard preset and footprint

In the 30-minute standard-preset run on a 2-vCPU hosted runner, the daemon stored 635 rows over HTTPS with zero errors or dropped rows and an empty spool after shutdown. The daemon's p99 resident memory was 4.32 MiB and mean CPU use was 0.068% of one core. [30-minute run](https://github.com/nabedra/monitor/actions/runs/47115790613/job/144295473051)

The one-hour standard run used normal sampling and flush intervals on a 2-vCPU hosted runner over HTTPS. All 1,271 sent rows were stored over 3,600.21 seconds, with zero errors, drops or backlog after shutdown. Resident memory was 4.34 MiB at p99 and 4.83 MiB at peak, with at most two threads. CPU averaged 0.0608% of one core. One-second samples across the full run reached 2.00% at p99 and 3.00% at peak. [One-hour run](https://github.com/nabedra/monitor/actions/runs/47115790613/job/144295472953)

A WSL2 run of the daemon over direct TLS measured two periodic 41-row flushes. In windows of about one second, peak CPU use reached 2.58% and 2.69% of one core. Each flush used about 70 KiB of IP traffic including replies, with about 39 KiB sent. Both flushes exceeded the targets of 1% of one core and 30 KiB per flush. [Footprint targets](plans/olap-monitor.md#footprint)

A separate trace of the same periodic workload recorded 20 HTTP operations per flush, comprising 15 shard and registry lookups and five batch writes. The tested OLAP 0.4.0 listener closed the connection after each reply. Monitor resolves the current shard generation and keeps each batch's request ID and body for safe replay after an uncertain reply.

### Linux service verification

The systemd checks used direct SSH to Ubuntu 24.04 and Amazon Linux 2023 x86_64 KVM guests. Both installed and wrote rows to OLAP, resumed delivery after an enabled reboot, stayed stopped after a disabled reboot, and resumed delivery after `start`. `uninstall --purge` removed the managed service, configuration, credentials, and state. For a public-cloud deployment, verify TLS and authorization on the actual endpoint and exercise writes and recovery on the target store. [Linux VM qualification run](https://github.com/nabedra/monitor/actions/runs/47121405886)
