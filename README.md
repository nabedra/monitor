# Nabedra Monitor

Nabedra Monitor collects Linux host, container and application metrics and writes them directly to Nabedra OLAP. It uses one binary, one JSON config file and a local disk spool. By default every category of metrics goes to one table.

Nabedra Monitor is available under the [MIT License](LICENSE).

## Build and run

On Linux with Rust 1.94.1 or newer, install from GitHub once the monitor source is on `main`.

```sh
cargo install --locked --git https://github.com/nabedra/monitor
```

For a local checkout, `cargo build --locked` builds the binary and `cargo install --path . --locked` installs it using the checkout's pinned Rust toolchain.

Save the example configuration as `monitor.json`. It targets a native standalone OLAP server on `http://127.0.0.1:8000`. Export `NABEDRA_TOKEN` with the server's data token. To read the token from a file, replace `target.token` with `"token_file": "/path/to/token"` inside `target`. Relative target file paths are resolved next to the config file. [Example config](deploy/monitor.example.json)

```sh
nabedra-monitor config validate monitor.json
nabedra-monitor --config monitor.json metrics
nabedra-monitor --config monitor.json doctor
nabedra-monitor --config monitor.json test
nabedra-monitor run --config monitor.json
```

`metrics` lists the fixed columns every row carries and each category's columns, with their type and unit, and works without a config file or token. The last column, `NOTE`, says when a column is written only under a condition, such as `cpu_core` (`only with per_core`) and the whole-host cpu metrics (`empty on the per-core rows`). `exec` is listed as `exec_<name>` with the note that its columns come from `collect.exec.columns` in the config, until a config declares them. With a readable config it also lists the label columns and shows whether each category is on, its interval, its table and the name each column is written under. If the config file is invalid, `metrics` prints a one-line warning on stderr and lists the plain catalogue. `--json` prints the same rows as JSON. `config validate` checks a file without applying it and without contacting the target. It also checks that the token can be read, and fails when it cannot, for example when `target.token_file` is missing or `target.token` refers to an unset environment variable, because a config without a token cannot connect. The error names the key, never the token or the token file's path. `test` samples every enabled category once and prints the rows. `doctor` checks readiness, authenticates, creates and drops a scratch table, then shows for each table whether it exists or will be created, the columns it would add, the free column slots and the estimated rows per day.

### Configuration

Only the target URL and a token are required.

```json
{
  "target": { "url": "https://example.db.nabedra.com", "token": "${NABEDRA_TOKEN}" }
}
```

| Key | Default | Meaning |
| --- | --- | --- |
| `version` | `1` | Config format version. Only `1` is accepted. |
| `target.url` | required | Origin URL of the database or gateway. |
| `target.token` | one of `token` or `token_file` | Data token, literal or an `${ENV}` reference. |
| `target.token_file` | - | File holding the token, such as a mounted secret. |
| `target.table` | `"monitor"` | Table for every category. |
| `target.database`, `target.ca_file` | - | Named database for a gateway, and a PEM bundle for a private CA. |
| `name` | unset | Identifier for this monitor, 1 to 255 bytes, written to the `name` column. |
| `preset` | `standard` | Which categories are on: `minimal`, `standard` or `full`. |
| `every` | `"1m"` | How often to sample and send. Units `s`, `m`, `h` and `d`, from 1 s to 365 d. |
| `collect` | `{}` | Per-category settings. `true` or `{}` turns a category on, `false` turns it off. |
| `collect.<category>.enabled` | `true` | `false` turns the category off and keeps the rest of its settings. |
| `rename` | `{}` | Map from a default column name to the name to write. |
| `host` | `"auto"` | Value of the `host` column. `auto` uses the cloud instance or the hostname. |
| `labels` | `{}` | Extra columns with a fixed value for every row. |
| `cloud_labels` | `true` | Add `instance_id`, `cloud_region`, `cloud_zone` and `instance_type` when the host reports them. |
| `buffer.max_disk` | `"64MiB"` | Disk limit of the local buffer of unsent rows, at least `"1MiB"`. The buffer's own files take about 36 KiB of it. |

An object in `collect` turns the category on and accepts `every` (its own interval), `table` (its own table) and `only` (default column names to keep), plus the options of that category listed below. With `"enabled": false` the object turns the category off and keeps those settings for later. For example, `"collect": {"cpu": {"every": "10s"}, "disk": false, "process": {"top": 5}, "check": {"enabled": false, "targets": [{"name": "api", "url": "https://api.example.com/health"}]}}`. While a category is off its settings must still use known keys with values of the right type, but they need not be complete: a `check` without `targets` or an `exec` without a `command` is accepted until the category is turned on.

Unknown keys are errors. Errors name the key and what was expected, such as `monitor.json: "collect.cpu.every" must be a duration such as "30s"`, and never repeat a value from the file.

### Choose the target

- **Native standalone OLAP.** Set `target.url` to the server origin and use its data token. Leave `target.database` unset. `nabedra-db serve` serves one database at the bucket and prefix configured on the server.
- **Application gateway.** Set `target.url` to the gateway origin and use its application bearer token. Set `target.database` only if the gateway authorizes that named database for the token. Monitor sends it as `X-Nabedra-Database`. The gateway authenticates the token and maps the authorized selector to the tenant's storage. Expose `GET /health/ready` and `POST /v1/operations` at the origin root. For a gateway mounted under a path, route the root operation endpoint to its authenticated handler.

Monitor requires an origin URL with a scheme, host and optional port. Use HTTPS for remote targets and HTTP only on loopback. HTTPS verifies the endpoint and encrypts traffic. Set `target.ca_file` to a PEM bundle when using a private CA. Tenant isolation comes from the gateway's token and storage authorization or separate standalone deployments with distinct data tokens and scoped storage credentials.

## Linux service

The service commands need root. `sudo` resets the environment and replaces `PATH` with its own `secure_path`, so it does not find a binary in `~/.cargo/bin` and does not pass on `NABEDRA_TOKEN`. Install the binary where root finds it first:

```sh
sudo install -m 0755 "$(command -v nabedra-monitor)" /usr/local/bin/nabedra-monitor
sudo sh -c 'command -v nabedra-monitor'
```

The second command prints the path when `sudo nabedra-monitor` works. If it prints nothing, the distribution's `secure_path` leaves out `/usr/local/bin`: write `sudo /usr/local/bin/nabedra-monitor` wherever this README writes `sudo nabedra-monitor`.

On a systemd host, `sudo nabedra-monitor init` prompts for the database URL and the token, which it hides. In a script or user data, pass the settings as options. The token comes from `--token`, else the `NABEDRA_TOKEN` environment variable, else a hidden prompt on a terminal. Because `sudo` drops `NABEDRA_TOKEN`, pass it on by name:

```sh
export NABEDRA_TOKEN=...   # the data token
sudo --preserve-env=NABEDRA_TOKEN nabedra-monitor init --url https://example.db.nabedra.com --preset standard
```

`--token` works too but puts the token in the process list and the shell history. A script that already runs as root, such as cloud-init user data, needs no `sudo` and passes the variable directly, as the [EC2 user-data fragment](deploy/ec2-user-data.sh) does. `--table`, `--name`, `--database` and `--ca-file` are optional. To install a complete config file instead, run `sudo nabedra-monitor init monitor.json`. A file whose `target.token` refers to `${NABEDRA_TOKEN}` also needs `--preserve-env=NABEDRA_TOKEN`, while one with `target.token_file` needs nothing from the environment. `init` stores the token in its own credential file either way. `init` checks the file or the options first, so a mistake is reported even without root. A successful `init` then checks that the target accepts writes, prepares the table, installs a systemd unit and starts collection.

`uninstall` without `--purge` keeps `/etc/nabedra-monitor/monitor.json` and its token. A later `init` with options, or with none, refuses to replace that config. Reuse it with `sudo nabedra-monitor init /etc/nabedra-monitor/monitor.json`, or remove it with `sudo nabedra-monitor uninstall --purge` and run `init` again.

```sh
sudo nabedra-monitor status --json
nabedra-monitor metrics
sudo nabedra-monitor enable process --top 10
sudo nabedra-monitor enable disk --every 5m
sudo nabedra-monitor disable net
sudo nabedra-monitor every 30s
sudo nabedra-monitor every cpu 10s
sudo nabedra-monitor rename cpu_user_pct cpu_usage
sudo nabedra-monitor target --url https://example.db.nabedra.com
sudo nabedra-monitor stop
sudo nabedra-monitor start
sudo nabedra-monitor uninstall --purge
```

`disable CATEGORY` keeps the category's settings: an entry with settings gets `"enabled": false`, and any other entry becomes `false`. `enable CATEGORY` turns it back on with those settings: it removes `"enabled": false`, or writes `true` when the entry has no settings. So `disable check` followed by `enable check` restores the same targets. `enable CATEGORY` also accepts `--every` and `--table`, and `--top` for `process`. `every DURATION` sets the default interval and leaves categories with their own `every` alone. `every CATEGORY DURATION` sets one category. `rename COLUMN NEW_NAME` accepts the default or the current name, and renaming a column back to its default name removes the entry.

`target` with no options prints the URL, database and table. With options it changes only what was given: `--url`, `--token`, `--table`, `--database` and `--ca-file`. Only `--token` changes the token. Without it, the stored token, token file or `${ENV}` reference is kept exactly as it is, and `NABEDRA_TOKEN` is not read unless the config refers to it. On the installed service `--token` goes into the root-owned credential file. In a config file of your own it is written into the file, which is saved with mode `0600`. It verifies that the new target accepts writes and prepares the table before switching. If the target refuses, for example a `--table` whose columns conflict, it prints why, ending with "The configuration was not changed", and exits with status 1. Queued rows go to the new target. `--drop-buffer` clears the queue instead.

The service runs as a dynamic, unprivileged user. The installed configuration is in `/etc/nabedra-monitor/monitor.json`. Its token lives in a root-owned credential file at `/etc/nabedra-monitor/token` (mode `0600`), passed to the service with `LoadCredential`. The process category's additional capabilities are enabled only when it is on. Changing that setting restarts the running service to apply the capability change.

Every command that changes the config validates it first and replaces the file atomically. When the change alters a table or its columns, the command also prepares the table on the target. If the table conflicts with the change, for example a column with another type, the command refuses and the running setup is untouched. If the target is unreachable, it prints a warning and applies the change, and the running monitor prepares the table itself and reports problems in `status`. `config apply FILE` and `config edit` follow the same rules. `enable`, `disable`, `every` and `rename` also work when the token cannot be read, for example on a copy of a config whose token comes from an unset environment variable. They then skip the table check with a warning and apply the change. `target`, `config apply`, `config edit`, `config validate`, `test`, `doctor`, `run` and `init` need the token. The foreground monitor also watches its config file for changes. A SIGHUP reloads referenced token and CA files. `stop` disables the service at boot and `start` reenables it. `start` also restarts a service that stopped itself after a rejected token or a refused table, as described in [When writes fail](#when-writes-fail). `uninstall` preserves the config, token and state on disk unless you pass `--purge`.

## Sampling and storage

### Categories

| Category | Preset | Rows per tick | Options |
| --- | --- | --- | --- |
| `cpu` | minimal | One for the whole host, plus one per core with `per_core` | `per_core` |
| `memory` | minimal | One | |
| `pressure` | minimal | One | |
| `system` | minimal | One | |
| `fs` | minimal | One per mount | `include`, `exclude` |
| `disk` | standard | One per device | `include`, `exclude` |
| `net` | standard | One per interface | `include`, `exclude` |
| `agent` | standard | One, with the monitor's own counters | |
| `tcp` | full | One | |
| `cgroup` | full | One, or one per child group with `children` | `children` |
| `process` | full | The top 10 processes | `top`, `by`, `match` |
| `check` | none | One per HTTP or TCP target | `targets`, `timeout` |
| `exec` | none | One per output line | `command`, `columns`, `timeout`, `format` |

`minimal` turns on the minimal categories, `standard` adds the standard ones and `full` adds the rest, with `per_core` set for `cpu` unless the config sets it. `check` and `exec` need targets or a command, so they are never in a preset.

With `per_core`, `cpu` still writes its whole-host row, with `cpu_core` empty, and adds one row per core with `cpu_core` set to the kernel's name for it, such as `cpu0`. The CPU time shares (`cpu_user_pct`, `cpu_used_pct` and the others) are on every row. The metrics of the whole host, `cpu_load1`, `cpu_load5`, `cpu_load15`, `cpu_procs_running`, `cpu_procs_blocked`, `cpu_ctx_switches_s` and `cpu_interrupts_s`, are on the whole-host row only and empty on the per-core rows. To read the host's figures, filter on `cpu_core` being null. A host with 16 cores writes 17 cpu rows per tick, and `doctor` counts them all in its rows-per-day estimate.

The process category ranks by CPU, or by memory with `"by": "memory"`. A `match` filter selects up to 1,024 matching processes, and `top` applies a smaller limit to that selection.

### One clock

Each enabled category has one interval: its own `every`, or the top-level `every`. At each tick the monitor samples the categories that are due, builds their rows and sends one request per table straight away. With all defaults that is one request per minute, and `"cpu": {"every": "10s"}` adds five single-row requests per minute.

Ticks are aligned. All categories start together at a random offset within the shortest interval, capped at 60 s, which spreads a fleet's requests. A category is due every `every` from that start, so a 10 s and a 1 m category share a tick each minute. If the process falls behind, it skips the missed ticks. Categories with rates, such as CPU percentages and network throughput, are sampled once at startup without writing rows, so the first rows have real rates. A disk, interface, cgroup or process that appears later has no earlier reading, so its rates are empty in its first row.

### Tables and columns

Every category writes to `target.table` unless it sets its own `table`. Each tick writes one row per category and entity: one for cpu (plus one per core with `per_core`), one per mount for fs, one per device for disk, and so on. All rows of one tick share one `ts`.

| Column | Type | Value |
| --- | --- | --- |
| `id` | utf8, primary key | `{ts}-{host hash}-{sequence}` |
| `ts` | int64 | Unix milliseconds |
| `host` | utf8 | The `host` setting |
| `category` | utf8 | `cpu`, `memory`, `fs` and so on |
| `name` | utf8, nullable | The `name` setting, present only when it is set |
| labels | utf8, nullable | One column per label and cloud label, omitted from a row when the host has no value |

Metric columns are named `<category>_<metric>`, such as `cpu_used_pct`, `memory_used_pct`, `fs_used_pct`, `disk_device` and `process_pid`. `exec` columns are `exec_` followed by the declared name. `metrics` lists them all. Metric columns are nullable, and a row carries only its own category's columns.

A metric the monitor could not read is left out of the row, so it reads back as null. Null means "not known": a file or counter that is absent or cannot be parsed, a value the kernel does not give, or a rate without an earlier reading. Zero means the value was read and is zero, such as a counter that did not move. The identity columns (`cpu_core` on per-core rows, `disk_device`, `fs_mount`, `net_interface`, `cgroup_path`, `process_pid` with `process_name`, `check_name`) are always present, and so are `fs_fstype`, `fs_readonly`, `system_arch`, `system_agent_version`, `check_kind`, `check_target`, `check_up` and `check_latency_ms`.

| Category | Can be empty | When |
| --- | --- | --- |
| `cpu` | the `_pct` shares, `ctx_switches_s`, `interrupts_s` | Before the first interval (the priming sample), or when `/proc/stat` lacks the counter. A share the kernel does not count, such as `steal` on old kernels, is empty on its own. |
| `cpu` | `load1`, `load5`, `load15`, `procs_running`, `procs_blocked` | `/proc/loadavg` or the line in `/proc/stat` is missing, and always on per-core rows. |
| `memory` | every metric | Its `/proc/meminfo` or `/proc/vmstat` line is missing: for example `oom_kills` before Linux 4.13, `used_b` and `used_pct` without `MemTotal`. `major_faults_s` is empty before the first interval. |
| `pressure` | every metric | The kernel has no `/proc/pressure` files (before Linux 4.20, or PSI turned off), or a line cannot be parsed. |
| `system` | every metric except `arch` and `agent_version` | Its file in `/proc` is missing or cannot be parsed. |
| `fs` | `total_b`, `used_b`, `free_b`, `used_pct`, `inodes_used_pct` | The mount cannot be measured, or, in a container, its path under `NABEDRA_MONITOR_ROOT` is not that mount (see [Containers](#containers)). `used_pct` is also empty for a filesystem without blocks, and `inodes_used_pct` for one without an inode count, such as btrfs. |
| `disk`, `net` | every rate | In the first row of a device or interface, when its counter is missing from a short `/proc/diskstats` or `/proc/net/dev` line, and after a counter went backwards (a reset). `disk_queue_depth` is empty when it is missing. `disk_await_ms` is 0 when no request completed. |
| `tcp` | the four state counts | `/proc/net/tcp` and `tcp6` cannot be read: `established` and `time_wait` then come from `snmp` and `sockstat` if they can, and `close_wait` and `listen` are empty. |
| `tcp` | `retrans_s`, `resets_s`, `active_opens_s` | Before the first interval, or without `/proc/net/snmp`. |
| `cgroup` | every metric but `path` | Its control file is missing, as when a controller is not enabled for the group. `cpu_limit_cores` and `mem_limit_b`, and with it `mem_used_pct`, are empty when the group has no limit (`max`). Rates are empty before the first interval. |
| `process` | `cmd`, `fds`, `read_bps`, `write_bps`, `rss_b`, `threads`, `uptime_s`, `cpu_pct` | The file cannot be read, as for another user's process without the extra capabilities. `cmd` is an empty string for a kernel thread. `cpu_pct`, `read_bps` and `write_bps` are empty in a process's first row; a reused PID is a new process. |
| `check` | `status`, `cert_days_left` | `status` for a TCP check or a failed request; `cert_days_left` unless an HTTPS certificate was read. `error` is an empty string when the check succeeded. |
| `exec` | any declared column | The output line does not give it. |
| `agent` | `cpu_pct`, `rss_b` | `/proc/self/stat` cannot be read. The priming sample at startup gives `cpu_pct` its earlier reading. |

`only` keeps some of a category's columns, such as `"disk": {"only": ["disk_util_pct"]}`. Identity columns such as `disk_device` are always kept. `rename` writes any column under another name, including `id`, `ts`, `host` and labels. Names must match `[A-Za-z_][A-Za-z0-9_]{0,63}`, two columns in one table cannot end up with the same name, and a table can hold at most 128 columns. The config is checked against these rules before it is used.

Before the first write to a table, the monitor describes it. A missing table is created with every column the config needs. `id` is the key, and every column except `id`, `ts`, `host` and `category` is nullable. An existing table gets the missing columns added. The monitor refuses a table whose key is not the utf8 `id` column, a column with a different type, a column that is not nullable outside those four, or a table without room for the new columns. That error appears in `status`, and the monitor retries with backoff. If no rows can be written for 10 minutes because of it, the monitor stops, as described in [When writes fail](#when-writes-fail). If a write finds the table dropped or its columns changed by another client, the monitor prepares the table again, adding back any missing column, and sends the same rows once more under a new request ID. Nothing of the refused write was applied, so no row is written twice. [When writes fail](#when-writes-fail) describes what happens if the columns keep changing. Several monitors can share a table, and the monitor never removes columns.

The database cannot expire rows yet, so the monitor keeps every row it writes.

### Delivery

Every sampled row goes to the local disk buffer as soon as its tick is sampled, before the next tick, whatever the network is doing. The thread that samples writes the rows to the buffer itself, and the thread that sends only reads and settles them, so a slow or hung request never delays them: the buffer is never locked while a request is in flight, and the batch being sent stays in the buffer until its outcome is known. A completed buffer write is durable: its rows file and its journal record are synced to disk first. If the disk itself is slow, sampling waits for it and skips the ticks it misses, so memory stays bounded.

So a sampled row is either in the buffer, delivered, or counted in `Rows dropped`. Only the tick being sampled at the instant the process is killed (SIGKILL, a crash, or a power loss) can be lost without being counted: at most one tick, whose rows are in memory from the start of the tick until their buffer write completes. That takes milliseconds, or longer while a `check` or `exec` category waits for its timeout, or while the disk is slow.

Retries reuse the persisted request ID and body after process restart, a lost response or any reply that leaves the outcome uncertain. A new request ID is used only after Nabedra answers that it did not apply the request (`not_applied`) and will give the same answer to that ID again, as it does for a schema change underneath the write. When Nabedra definitively rejects an oversized request, the monitor retries with smaller chunks. A duplicate-key reply counts as delivered only when the stored rows match exactly. The default buffer limit is 64 MiB, counted as each rows file rounded up to whole filesystem blocks plus a fixed reserve for the index, so the buffer directory stays within it. When a new batch does not fit, the oldest buffered rows are dropped to make room, so the most recent rows are kept. The batch being sent is not dropped while its request is in flight. Every dropped row is counted in `Rows dropped`: rows evicted from a full buffer, a row or batch too large for the buffer or a request, rows cleared by `target --drop-buffer`, and batches given up as described in [When writes fail](#when-writes-fail). A buffer write failure stops the daemon with an error so the next start can recover from the durable queue. Systemd restarts it automatically.

`status` shows why rows were last dropped on a `Last drop` line, with the number of rows and when, and `status --json` has the same in `last_drop` (`reason`, `rows`, `at_ms`). It stays there through later successful writes and restarts until rows are dropped again. It is absent while nothing has been dropped. The reason names the cause and may quote the server's message, never row data or the token.

A stop request (SIGTERM or SIGINT) ends the monitor within about 5 s. The tick being sampled is finished and buffered, and nothing is sampled after it. Buffered rows are written for up to 3 s, a table that still needs preparing is not prepared, and a write still waiting for its reply after 5 s is abandoned. Every sampled row is in the buffer when the process exits, including the rows of the abandoned write, which are sent again with the same request ID at the next start. `status` stays current meanwhile: the state file is updated every second by a thread that waits for neither the network nor the buffer.

### When writes fail

- **Connection problems** are retried indefinitely with backoff: a refused connection, a DNS or TLS failure, a timeout, a 429 or 5xx reply, or a reply that leaves delivery uncertain. Meanwhile rows wait in the disk buffer up to `buffer.max_disk`. Once it is full, each new tick drops the oldest buffered rows, which are counted in `Rows dropped`, so after an outage longer than the buffer holds, the rows from its start are missing and the most recent ones arrive. The backoff grows to 4 minutes, so the first write after the target is back can wait that long, and a full buffer keeps dropping its oldest rows meanwhile.
- **A schema change underneath a write** keeps the rows. If another client changes the table's columns around a write, Nabedra applies nothing and says so: a 409 "operation schema changed after admission", a 400 such as "unknown row column" or "complete row must contain every required column", or a 404 for a dropped table. The monitor prepares the table again and sends the rows under a new request ID straight away. If that is refused too, the columns are still changing: the rows stay buffered and that table waits with its own backoff, from 1 s doubling to 4 minutes, while other tables' rows keep going. The refusal shows as the last error. Only if one batch is still refused like this 30 minutes after the first such refusal is it dropped, counted in `Rows dropped`, with the reason in `Last drop`, so that it cannot hold up its table for ever. These refusals never stop the monitor.
- **A rejected token or a refused table** is retried too. A rejected token is a 401 or 403 reply. A refused table is one the monitor cannot write, as described in [Tables and columns](#tables-and-columns). If the same kind of rejection lasts 10 minutes with no row written to any table, the monitor stops with exit status 78. `status` then shows a `Stopped` line with the reason, and `status --json` has a `halted` field. Under systemd the service is not restarted and shows as failed. Fix the cause, then run `sudo nabedra-monitor start`, or start a foreground monitor again. The message on stderr says how to fix a rejected token for the way the config gives it: `target --token` for a token written in the config or the installed service's credential, the environment variable for a `${NAME}` reference, and the file for `target.token_file`. It never prints the token. The disk buffer is kept, and its rows are sent once the target accepts them.
- **Rows for a table the config no longer uses** are dropped once the target has refused that table for 30 minutes. This happens when a refused table is fixed by pointing its categories at another table: the new table gets the new rows, while the rows already buffered for the old one could never be written. A table is still used when `target.table` names it or an enabled category writes to it. The rows are counted in `Rows dropped`, and `Last drop` names the table and says it is no longer configured. They go at the first retry after the 30 minutes, which can be up to about 5 minutes later. Meanwhile the refusal shows as the last error, with a note that the rows will be dropped. The same applies when the old table's writes keep failing because its columns do not match: once a batch has been refused for 30 minutes, every buffered row of that table goes, with the same reason. Rows for a table that the config still uses are kept for as long as it is refused when the monitor prepares it, and `target --drop-buffer` still clears every buffered row at once.
- **A batch the server rejects for its own content** is dropped and counted in `Rows dropped`, with the reason in `Last drop`: a value of the wrong type, once checking the table again has shown that its columns still match the config, or a key that is already stored with other values. The monitor carries on with the next batch. A 413 for one row of 1 MiB or more, or one that names the request size, drops that row the same way. A 413 that says the server is out of capacity is retried for as long as it lasts. Any other 413 for a single small row is retried and dropped only after 30 minutes.

Foreground runs use `NABEDRA_MONITOR_STATE` when set. An unprivileged run otherwise uses the current user's state directory. The systemd service uses `/var/lib/nabedra-monitor`. `test --send` keeps a separate manual spool for each target URL and database.

## Containers

The image runs `run --config /config/monitor.json` as UID 65532 and keeps its state in `/var/lib/nabedra-monitor`, a directory the image creates for that user. For a local build, place a static Linux executable at `deploy/dist/amd64/nabedra-monitor` or `deploy/dist/arm64/nabedra-monitor`, then build and run:

```sh
docker build -t nabedra-monitor -f deploy/Dockerfile deploy
docker run -d --name nabedra-monitor --restart unless-stopped \
  -e NABEDRA_TOKEN \
  -v nabedra-monitor-state:/var/lib/nabedra-monitor \
  -v "$PWD/monitor.json:/config/monitor.json:ro" \
  nabedra-monitor
docker exec nabedra-monitor /nabedra-monitor --config /config/monitor.json status
```

A new named volume starts as a copy of the image's state directory, so it is writable by UID 65532 with no setup. A bind-mounted host directory must be writable by UID 65532 itself, for example after `sudo chown 65532:65532 DIR`. When the state directory cannot be used, the monitor exits with an error that names the directory and says what it needs, such as `cannot use the state directory /var/lib/nabedra-monitor: Permission denied (os error 13). The monitor keeps its lock, its status and its buffer of unsent rows there, so the directory must exist or be creatable, and be writable by the user the monitor runs as (UID 65532). Fix its owner or mode, or set NABEDRA_MONITOR_STATE to another directory`. The config file must be readable by UID 65532: a file the monitor's own commands saved has mode `0600`, so give it mode `0644` when it holds no token, as with `"token": "${NABEDRA_TOKEN}"`. Feed the token from your platform's secrets.

Give every monitor its own state: the buffer and its lock belong to one process, and two monitors on one state directory fight over it. The [Kubernetes](deploy/kubernetes-sidecar.yml) and [Container Apps](deploy/container-apps-sidecar.yml) sidecar examples use an `emptyDir` volume per pod or replica. It survives container restarts, but it is deleted with the pod or replica, so rows still buffered when it is replaced are lost and the `status` counters start again. Use a volume per replica, such as a StatefulSet volume claim template, to keep the buffer across replacements. Replicas can share one table: each row carries its `host`. A monitor that stops on a rejected token or a refused table exits with status 78 and leaves its state volume as it is. The platform's restart policy then applies, and a restarted monitor stops again after another 10 minutes if the cause remains. The EC2 example reads a token from SSM and shows a named gateway target. For standalone OLAP, use the server origin and omit `database`. [EC2 user-data fragment](deploy/ec2-user-data.sh)

To observe the Docker host instead of the container, mount the host's root filesystem read-only at `/host` and set `NABEDRA_MONITOR_ROOT=/host`:

```sh
docker run -d --name nabedra-monitor --restart unless-stopped \
  -e NABEDRA_TOKEN -e NABEDRA_MONITOR_ROOT=/host \
  -v /:/host:ro,rslave \
  -v nabedra-monitor-state:/var/lib/nabedra-monitor \
  -v "$PWD/monitor.json:/config/monitor.json:ro" \
  nabedra-monitor
```

The monitor then reads the host's `/proc` and `/sys` under `/host`, and measures each of the host's filesystems at its path under `/host`. `rslave` keeps filesystems the host mounts later visible. Docker refuses it where `/` is not a shared mount, as on WSL, with `path / is mounted on / but it is not a shared or slave mount`; there use `-v /:/host:ro`, which shows the filesystems mounted when the container starts. Mounting only the host's procfs and sysfs under `/host` is not enough for `fs`: its rows then keep `fs_mount`, `fs_fstype` and `fs_readonly` but leave the sizes empty, because a path under `/host` that is not the host's own mount would measure the container's filesystem. EC2 IMDSv2, ECS task metadata and selected Azure Container Apps or Kubernetes environment variables can add cloud columns at startup.

## Compatibility and evidence

| Monitor | Nabedra Database | Evidence |
| --- | --- | --- |
| 0.2.0 development | 0.5.1 | Checked against a local debug build with a RustFS object store. The systemd commands and a release-build fleet run are not yet verified. |

The wire client uses `POST /v1/operations`. The single-table layout depends on the OLAP engine's nullable columns and `table.add_column`. The 0.5.1 check covered creating a table with nullable columns, adding columns to an existing table, refusing conflicting tables, preparing a dropped table again, idempotent replay, 110,000 and 300,000 rows in one table, and one request per table per tick. Nabedra Database 0.5.1 does not report its version, so `doctor` prints no version line for it. If a server does report a version, `doctor` prints it and says when it is not 0.5.1.

Run `cargo test --locked` for CLI and integration checks. Fixture, live acceptance and package jobs are separate. The package workflow has a dry-run default. Publication requires an explicit dispatch on the release tag. Support for other operating-system services is deferred.

### Earlier measurements

All measurements in this section were taken before the single-table redesign, against Nabedra OLAP 0.4.0, with the previous layout. That layout wrote time-sharded tables per group of categories, kept a table registry and sent buffered batches once per flush window. They do not describe the current layout, which has not been measured yet.

Each 120-second fleet case ran synthetic clients, Nabedra OLAP 0.4.0, and a local RustFS store on the same 2-vCPU runner. Clients used loopback HTTPS and staggered their 60-second send cycles. Each cycle sent five serial writes with 17 rows total. Whole-cycle latency ran from the scheduled start to the last acknowledgement. [Fleet qualification run](https://github.com/nabedra/monitor/actions/runs/47122117079)

| Synthetic hosts | Whole-cycle p99, empty tables | Whole-cycle p99, 10,000 rows preloaded per table |
| ---: | ---: | ---: |
| 10 | 169 ms | 1,385 ms |
| 50 | 148 ms | 926 ms |
| 200 | 156 ms | 293 ms |

Across all six cases, all 5,200 offered writes succeeded with zero errors. The test verified the exact contents of all 17,680 measurement rows and idempotent replay. The highest offered load was 16.67 writes/s at 200 hosts. Size a production fleet and assess service targets using the actual provider, endpoint, and expected load. [Acceptance workload and metrics](bench/README.md)

In a 30-minute standard-preset run on a 2-vCPU hosted runner, the daemon stored 635 rows over HTTPS with zero errors or dropped rows and an empty spool after shutdown. The daemon's p99 resident memory was 4.32 MiB and mean CPU use was 0.068% of one core. [30-minute run](https://github.com/nabedra/monitor/actions/runs/47115790613/job/144295473051)

A one-hour standard-preset run on a 2-vCPU hosted runner over HTTPS stored all 1,271 sent rows over 3,600.21 seconds, with zero errors, drops or backlog after shutdown. Resident memory was 4.34 MiB at p99 and 4.83 MiB at peak, with at most two threads. CPU averaged 0.0608% of one core. One-second samples across the full run reached 2.00% at p99 and 3.00% at peak. [One-hour run](https://github.com/nabedra/monitor/actions/runs/47115790613/job/144295472953)

A WSL2 run of the daemon over direct TLS measured two periodic sends of 41 rows each. In windows of about one second, peak CPU use reached 2.58% and 2.69% of one core. Each send used about 70 KiB of IP traffic including replies, with about 39 KiB sent. Both exceeded the targets of 1% of one core and 30 KiB per send. [Footprint targets](plans/olap-monitor.md#footprint)

The systemd checks used direct SSH to Ubuntu 24.04 and Amazon Linux 2023 x86_64 KVM guests. Both installed and wrote rows to OLAP, resumed delivery after an enabled reboot, stayed stopped after a disabled reboot, and resumed delivery after `start`. `uninstall --purge` removed the managed service, configuration, credentials, and state. Those runs used the earlier `install` command and config path. For a public-cloud deployment, verify TLS and authorization on the actual endpoint and exercise writes and recovery on the target store. [Linux VM qualification run](https://github.com/nabedra/monitor/actions/runs/47121405886)
