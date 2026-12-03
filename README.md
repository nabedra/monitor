# Nabedra Monitor

Nabedra Monitor collects Linux host, container and application metrics and writes them directly to Nabedra OLAP. It uses one binary, one JSON config file and a local disk spool.

## Build and run

The crate has its own pinned Rust toolchain. Build on Linux with `cargo build --locked` or install from this checkout with `cargo install --path . --locked`.

Copy [deploy/config.example.json](deploy/config.example.json) to `config.json` and give it the URL and database for a writable Nabedra data token. Supply `NABEDRA_TOKEN` through your environment or use `"token_file": "/path/to/token"` in the target. Relative target file paths are resolved next to the source config file.

```sh
nabedra-monitor config validate config.json
nabedra-monitor --config config.json doctor
nabedra-monitor --config config.json test
nabedra-monitor run --config config.json
```

With HTTPS, the monitor uses trusted roots and accepts an extra PEM bundle at `target.ca_file`. HTTP is limited to loopback. `doctor` authenticates and creates and drops a scratch table. It reports the configured row estimate and the protocol's 10,000-row and 8 MiB request limits.

## Linux service

On a systemd host, `sudo nabedra-monitor install` prompts for configuration and hides the token. On an image or in user data, pass `sudo nabedra-monitor install config.json` to skip prompts. You can also use `install --url URL --token-file FILE --preset standard`. A successful install validates the target, installs a systemd unit and starts collection.

```sh
sudo nabedra-monitor status --json
sudo nabedra-monitor collect
sudo nabedra-monitor collect enable process --top 10
sudo nabedra-monitor cadence cpu --interval 5s
sudo nabedra-monitor cadence --flush 120s
sudo nabedra-monitor columns cpu --rename user_pct=cpu_user
sudo nabedra-monitor target set --url https://example.db.nabedra.com --database ops --token-file ./token
sudo nabedra-monitor tables
sudo nabedra-monitor stop
sudo nabedra-monitor start
sudo nabedra-monitor uninstall --purge
```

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

Use `run --config /config/config.json` as the entry point. Mount a writable state volume per agent and a config file readable by the image's UID 65532. Feed the token from your platform's secrets. Both the [Kubernetes](deploy/kubernetes-sidecar.yml) and [Container Apps](deploy/container-apps-sidecar.yml) examples require a separate state location per replica. On EC2, the [user-data fragment](deploy/ec2-user-data.sh) reads a token from SSM.

For a local container build, place a static Linux executable at `deploy/dist/amd64/nabedra-monitor` or `deploy/dist/arm64/nabedra-monitor`, then build with `docker build -f deploy/Dockerfile deploy`. To observe a Docker host, mount its procfs and sysfs read-only under `/host` and set `NABEDRA_MONITOR_ROOT=/host`. EC2 IMDSv2, ECS task metadata and selected Azure Container Apps or Kubernetes environment variables can add cloud columns at startup.

## Compatibility and evidence

| Monitor | Nabedra Database | Evidence |
| --- | --- | --- |
| 0.1.0 development | 0.4.0 | Public HTTPS OLAP API, write probe, shard writes and retention |

The wire client uses `POST /v1/operations`. The 0.4.0 readiness response may omit its version, in which case `doctor` reports it as unavailable. The [original plan](plans/olap-monitor.md) records the historical 100,000-row logical table limit. Nabedra 0.4.0 raised the table limits. The client follows batch limits and server responses, and the monitor keeps time sharding and schema suffixes.

Run `cargo test --locked` for CLI and integration checks. Fixture, live acceptance and package jobs are separate. The package workflow has a dry-run default. Publication requires an explicit dispatch on the release tag. The original footprint and long-run targets remain acceptance measurements, and support for other operating-system services is deferred.
