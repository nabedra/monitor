#!/usr/bin/env python3
"""Real CLI/OLAP acceptance (database 0.5.1) and bounded open-loop fleet measurements (stdlib only)."""
import argparse
import concurrent.futures
import contextlib
import datetime
import hashlib
import http.client
import http.server
import json
import math
import os
from pathlib import Path
import platform
import signal
import ssl
import statistics
import subprocess
import threading
import time
import urllib.error
import urllib.request
import uuid


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def write(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n")


def distribution(values):
    values = sorted(values)
    return {"samples": len(values), "mean": statistics.mean(values) if values else None,
            **{name: values[min(len(values)-1, math.ceil(len(values)*q)-1)] if values else None
               for name, q in (("p50", .5), ("p95", .95), ("p99", .99), ("max", 1))}}


def fleet_chart(results, path):
    """Portable artifact plot: p99 includes schedule queueing, errors stay labeled."""
    peak = max((r["scheduled_latency_ms"]["p99"] or 0 for r in results), default=1) or 1
    lines = ['<svg xmlns="http://www.w3.org/2000/svg" width="900" height="460" viewBox="0 0 900 460">',
             '<rect width="900" height="460" fill="white"/>',
             '<g font-family="sans-serif" font-size="14" fill="#18212f">',
             '<text x="40" y="30">Scheduled insert_many p99 vs offered fleet size</text>',
             '<path d="M80 60 V380 H850" fill="none" stroke="#64748b"/>',
             '<text x="400" y="445">Simulated hosts (1 write of 19 rows per host per 60s)</text>',
             '<text x="10" y="55">ms</text>']
    for preload, color in zip(sorted({r["preload_rows"] for r in results}), ("#2563eb","#c2410c","#059669")):
        series = [r for r in results if r["preload_rows"] == preload]
        points = []
        for r in series:
            x = 80 + r["hosts"] / 200 * 740
            value = r["scheduled_latency_ms"]["p99"] or 0
            y = 380-value/peak*290
            points.append(f"{x:.1f},{y:.1f}")
            lines.extend([f'<circle cx="{x:.1f}" cy="{y:.1f}" r="5" fill="{color}"/>',
                f'<text x="{x-40:.1f}" y="{y-12:.1f}">{value:.1f} ms; {r["error_count"]} errors</text>',
                f'<text x="{x-10:.1f}" y="405">{r["hosts"]}</text>'])
        lines.append(f'<polyline points="{" ".join(points)}" fill="none" stroke="{color}" stroke-width="2"/>')
        lines.append(f'<text x="500" y="{52+22*sorted({r["preload_rows"] for r in results}).index(preload)}" fill="{color}">Preload {preload} rows in the table</text>')
    lines.extend(['</g>','</svg>'])
    path.write_text("\n".join(lines))


class API:
    def __init__(self, args):
        self.args = args
        self.context = ssl.create_default_context(cafile=args.ca)
        if args.compat_ca:
            # Only for legacy local fixtures lacking an RFC 5280 keyUsage extension.
            # Certificate chain, hostname and expiry verification remain enabled.
            self.context.verify_flags &= ~ssl.VERIFY_X509_STRICT
        self.opener = urllib.request.build_opener(urllib.request.ProxyHandler({}),
            urllib.request.HTTPSHandler(context=self.context))

    def raw(self, method, path, body=None, timeout=30):
        headers = {"authorization": "Bearer " + os.environ[self.args.token_env],
                   "content-type": "application/json"}
        if self.args.database:
            headers["x-nabedra-database"] = self.args.database
        request = urllib.request.Request(self.args.url.rstrip("/") + path, body, headers, method=method)
        try:
            with self.opener.open(request, timeout=timeout) as reply:
                return reply.status, reply.read()
        except urllib.error.HTTPError as error:
            return error.code, error.read()

    def envelope(self, name, payload):
        return {"request_id": str(uuid.uuid4()), "operation": name, "payload": payload}

    def send(self, envelope):
        status, body = self.raw("POST", "/v1/operations", json.dumps(envelope).encode())
        reply = json.loads(body)
        require(status == 200 and "data" in reply, f"{envelope['operation']}: HTTP {status} {reply}")
        require(reply["request_id"] == envelope["request_id"], "request identity mismatch")
        return reply["data"]

    def attempt(self, envelope, timeout):
        """One try of an envelope. Returns ("ok", data), ("rejected", message) for a definite refusal,
        or ("unknown", message) when the outcome cannot be told: a timeout, a dropped connection,
        a 408/429/5xx reply or a body that is not an operation reply."""
        try:
            status, body = self.raw("POST", "/v1/operations", json.dumps(envelope).encode(), timeout=timeout)
        except (OSError, urllib.error.URLError, http.client.HTTPException) as error:
            return "unknown", f"{type(error).__name__}: {error}"
        try:
            reply = json.loads(body)
        except ValueError:
            return "unknown", f"HTTP {status} with a non-JSON body"
        if status == 200 and isinstance(reply, dict) and "data" in reply:
            if reply.get("request_id") != envelope["request_id"]:
                return "rejected", "request identity mismatch"
            return "ok", reply["data"]
        if status in (408, 429) or status >= 500:
            return "unknown", f"HTTP {status} {reply}"
        return "rejected", f"{envelope['operation']}: HTTP {status} {reply}"

    def send_reconciling(self, envelope, timeout, give_up_s):
        """Send once. If the outcome is unknown, resend the SAME request id and body until a definite
        answer arrives (the server replays its original decision). Returns (state, detail, resends)
        where state is ok, rejected or unresolved."""
        state, detail = self.attempt(envelope, timeout)
        resends = 0
        deadline = time.monotonic() + give_up_s
        while state == "unknown" and time.monotonic() < deadline:
            time.sleep(min(.5, 0.05 * 2 ** min(resends, 4)))
            resends += 1
            state, detail = self.attempt(envelope, max(timeout, 5))
        return ("unresolved" if state == "unknown" else state), detail, resends

    def op(self, name, payload):
        return self.send(self.envelope(name, payload))

    def query(self, table, count=False, **query):
        spec = dict(select=None, filter=None, group_by=None, aggregates=None, order_by=None, limit=None)
        spec.update(query)
        return self.op("query.count" if count else "query.collect", {"table_id": table, "query": spec})

    def call(self, name, payload):
        """One operation without asserting success. Returns the HTTP status and the parsed body."""
        envelope = self.envelope(name, payload)
        status, body = self.raw("POST", "/v1/operations", json.dumps(envelope).encode())
        return status, json.loads(body)

    def create(self, name, schema, nullable=None):
        payload = dict(name=name, schema=schema, key="id", format="parquet")
        if nullable:
            payload["nullable_columns"] = nullable
        return self.op("table.create", payload)


FIXED = ("id", "ts", "host", "category")
# Rows one standard-preset host sends in a tick, by category (fixture mounts, disks, interfaces).
FLEET_SHAPE = {"cpu": 1, "memory": 1, "pressure": 1, "system": 1, "fs": 6, "disk": 4, "net": 4, "agent": 1}
JSON_TYPES = {"utf8": (str,), "int64": (int,), "float64": (int, float), "bool": (bool,)}
STANDARD_CATEGORIES = {"cpu", "memory", "system", "fs", "disk", "net", "agent"}


class Harness:
    def __init__(self, args):
        self.args = args
        self.out = Path(args.out).resolve()
        self.out.mkdir(parents=True, exist_ok=True)
        self.prefix = "b" + uuid.uuid4().hex[:12] + "_"
        self.table = self.prefix + "monitor"
        self.api = API(args)
        self.env = dict(os.environ, NABEDRA_MONITOR_STATE=str(self.out / "state"))
        self.config = self.out / "monitor.json"
        self.target = {"url": args.url, "token": "${" + args.token_env + "}", "table": self.table}
        if args.ca:
            self.target["ca_file"] = str(Path(args.ca).resolve())
        if args.database:
            self.target["database"] = args.database
        self.settings = dict(version=1, target=self.target, preset="standard", cloud_labels=False,
                             host="acceptance", name="acceptance")
        self.report = dict(started_utc=datetime.datetime.now(datetime.timezone.utc).isoformat(),
                           mode=args.mode, table=self.table, database_version="0.5.1",
                           revision=os.environ.get("MONITOR_REVISION",os.environ.get("GITHUB_SHA")), platform=platform.platform(),
                           cpu_count=os.cpu_count(), binary=str(Path(args.binary).resolve()),
                           binary_bytes=Path(args.binary).stat().st_size,
                           binary_sha256=hashlib.sha256(Path(args.binary).read_bytes()).hexdigest())
        self.report["transport"] = "direct configured target with TLS" if args.url.startswith("https:") else "loopback HTTP"
        write(self.config, self.settings)
        os.chmod(self.config, 0o600)

    def cli(self, *arguments, code=0, config=None, stream="stdout"):
        result = subprocess.run([self.args.binary, "--config", str(config or self.config), *arguments],
                                env=self.env, text=True, capture_output=True, timeout=90)
        with (self.out / "cli.log").open("a") as log:
            log.write(f"$ monitor {' '.join(arguments)}\nexit={result.returncode}\n{result.stdout}{result.stderr}\n")
        require(result.returncode == code, f"CLI {arguments} exit {result.returncode}: {result.stderr}")
        return result.stderr if stream == "stderr" else result.stdout

    def daemon(self, config, seconds, during=None):
        """Run the real daemon for `seconds`, then stop it with SIGTERM. Returns its exit code."""
        name = Path(config).stem
        with (self.out / f"daemon-{name}.log").open("ab") as log:
            process = subprocess.Popen([self.args.binary, "--config", str(config), "run", "--config", str(config)],
                                       env=self.env, stdout=log, stderr=log)
            try:
                started = time.monotonic()
                if during:
                    time.sleep(seconds / 2)
                    require(process.poll() is None, "daemon exited early")
                    during()
                time.sleep(max(0, seconds - (time.monotonic() - started)))
            finally:
                process.send_signal(signal.SIGTERM) if process.poll() is None else None
                try:
                    process.wait(timeout=90)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
                    raise AssertionError("daemon did not finish its shutdown flush")
        return process.returncode

    def describe(self, name=None):
        return self.api.op("table.describe", {"name": name or self.table})

    def count(self, table_id, **where):
        return int(self.api.query(table_id, count=True, **({"filter": where} if where else {})))

    def stored(self, table_id):
        return self.api.query(table_id, order_by={"column": "id", "desc": False}, limit=10000)

    def settings_for(self, file, **changes):
        settings = json.loads(json.dumps(self.settings))
        for key, value in changes.items():
            if key == "table":
                settings["target"]["table"] = value
            else:
                settings[key] = value
        path = self.out / file
        write(path, settings)
        os.chmod(path, 0o600)
        return path

    def journey(self):
        # Local checks that need no server state.
        self.cli("config", "validate", str(self.config))
        catalogue = json.loads(self.cli("metrics", "--json"))
        names = {row["column"] for row in catalogue}
        require({"cpu_used_pct", "cpu_user_pct", "memory_used_pct", "cgroup_path", "fs_used_pct"} <= names,
                "metrics catalogue lacks documented columns")
        self.cli("metrics", "cpu")
        bad = self.out / "invalid.json"
        write(bad, {**self.settings, "interval": "0s"})
        original = self.config.read_bytes()
        message = self.cli("config", "apply", str(bad), code=2, stream="stderr")
        require('unknown key "interval"' in message, f"config error does not name the key: {message}")
        require(self.config.read_bytes() == original, "invalid apply altered active config")
        # The target: the table does not exist yet, so doctor reports that it will be created.
        require(self.table in self.cli("doctor"), "doctor does not list the table")
        require(self.api.call("table.describe", {"name": self.table})[0] == 404, "doctor created the monitor table")
        require(json.loads(self.cli("target"))["table"] == self.table, "target does not show the table")

        # One sample of every standard category, written to one table.
        sampled = json.loads(self.cli("test", "--send"))
        require(len(sampled) == 1 and sampled[0]["table"] == self.table and sampled[0]["rows"],
                "standard preset must produce one batch for the single table")
        rows = sampled[0]["rows"]
        categories = {row["category"] for row in rows}
        require(STANDARD_CATEGORIES <= categories, f"missing standard categories: {categories}")
        require(len({row["ts"] for row in rows}) == 1, "rows of one tick must share one ts")
        require(len({row["id"] for row in rows}) == len(rows), "duplicate row ids")
        descriptor = self.describe()
        table_id = descriptor["id"]
        require(descriptor["key"] == "id" and descriptor["schema"]["id"] == "utf8", "wrong primary key")
        nullable = set(descriptor["nullable_columns"])
        require(set(descriptor["schema"]) - nullable == set(FIXED), "only id, ts, host and category are required")
        for row in rows:
            for column, value in row.items():
                require(isinstance(value, JSON_TYPES[descriptor["schema"][column]]) and
                        not (isinstance(value, bool) and descriptor["schema"][column] != "bool"),
                        f"column {column} holds {value!r}, which is not {descriptor['schema'][column]}")
        stored = self.stored(table_id)
        blank = {column: None for column in descriptor["schema"]}
        require(sorted(stored, key=lambda r: r["id"]) == sorted(({**blank, **r} for r in rows), key=lambda r: r["id"]),
                "stored rows differ from the sampled rows (every other column must read null)")
        for row in stored:
            own = row["category"] + "_"
            foreign = [k for k, v in row.items() if v is not None and k not in FIXED + ("name",) and not k.startswith(own)]
            require(not foreign, f"{row['category']} row carries other categories' columns: {foreign}")
        require(self.count(table_id) == len(rows), "stored count differs from CLI output")
        self.report.update(sampled_rows=len(rows), categories=sorted(categories), columns=len(descriptor["schema"]),
                           exact_row_round_trip=True, invalid_apply_preserved_config=True)

        # A table another team created, with a renamed timestamp and a renamed metric.
        team = self.prefix + "team"
        self.api.create(team, {"id": "utf8", "when_ms": "int64", "host": "utf8", "category": "utf8",
                               "cpu_usage": "float64", "unrelated": "utf8"}, nullable=["cpu_usage", "unrelated"])
        team_config = self.settings_for("team.json", table=team, rename={"ts": "when_ms", "cpu_user_pct": "cpu_usage"})
        self.cli("config", "validate", str(team_config))
        sent = json.loads(self.cli("test", "--send", config=team_config))[0]["rows"]
        team_table = self.describe(team)
        require("ts" not in team_table["schema"] and team_table["schema"]["unrelated"] == "utf8",
                "a renamed fixed column or an unrelated column was changed")
        require(all(c in team_table["schema"] for c in ("cpu_usage", "when_ms", "memory_used_pct", "fs_used_pct")),
                "missing columns were not added to the existing table")
        require(self.count(team_table["id"]) == len(sent), "rows did not land in the existing table")
        cpu = next(r for r in self.stored(team_table["id"]) if r["category"] == "cpu")
        require(cpu["cpu_usage"] is not None and "cpu_user_pct" not in team_table["schema"] and cpu["unrelated"] is None,
                "renamed metric landed in the wrong column")

        # A table the monitor must not touch: a metric column of another type.
        clash = self.prefix + "clash"
        self.api.create(clash, {"id": "utf8", "ts": "int64", "host": "utf8", "category": "utf8",
                                "cpu_user_pct": "utf8"}, nullable=["cpu_user_pct"])
        before = self.describe(clash)
        clash_config = self.settings_for("clash.json", table=clash)
        message = self.cli("config", "apply", str(clash_config), code=1, stream="stderr")
        require("cpu_user_pct" in message and "utf8" in message and "float64" in message, f"unclear refusal: {message}")
        require(self.describe(clash) == before, "a refused table was modified")
        require(self.config.read_bytes() == original, "a refused apply altered the active config")

        # The daemon on an aligned clock: cpu every second, everything else every two seconds.
        run_table = self.prefix + "run"
        run_config = self.settings_for("run.json", table=run_table, every="2s", collect={"cpu": {"every": "1s"}})
        require(self.daemon(run_config, 9) == 0, "daemon exited with an error")
        state = json.loads(self.cli("status", "--json", config=run_config))
        run_id = self.describe(run_table)["id"]
        require(state["rows_dropped"] == 0 and state["buffered_rows"] == 0 and state["errors"] == 0, f"daemon state: {state}")
        require(self.count(run_id) == state["rows_sent"], f"stored rows {self.count(run_id)} != counters {state}")
        by_ts = {}
        for row in self.stored(run_id):
            by_ts.setdefault(row["ts"], set()).add(row["category"])
        slow = {ts for ts, cats in by_ts.items() if "memory" in cats}
        require(len(slow) >= 3, f"too few two-second ticks: {len(by_ts)}")
        require(all(STANDARD_CATEGORIES - {"cpu"} <= by_ts[ts] for ts in slow), "categories of one tick must share its ts")
        cpu_rows, memory_rows = self.count(run_id, op="eq", column="category", value="cpu"), \
            self.count(run_id, op="eq", column="category", value="memory")
        require(cpu_rows >= memory_rows * 1.6, f"the faster category must write proportionally more rows: {cpu_rows} vs {memory_rows}")

        # Drop the table under a running daemon: it is created again and delivery continues.
        drop_config = self.settings_for("drop.json", table=self.prefix + "drop", every="1s")
        dropped = {}

        def drop_table():
            dropped["id"] = self.describe(self.prefix + "drop")["id"]
            dropped["rows"] = self.count(dropped["id"])
            self.api.op("table.drop", {"table_id": dropped["id"]})
            dropped["at_ms"] = int(time.time() * 1000)

        require(self.daemon(drop_config, 10, during=drop_table) == 0, "daemon exited with an error after the drop")
        state = json.loads(self.cli("status", "--json", config=drop_config))
        new = self.describe(self.prefix + "drop")
        require(new["id"] != dropped["id"] and self.count(new["id"]) > 0, "dropped table was not recreated and refilled")
        require(min(r["ts"] for r in self.stored(new["id"])) >= dropped["at_ms"] - 1500, "rows predate the drop")
        require(state["rows_dropped"] == 0 and state["buffered_rows"] == 0, f"drop recovery lost rows: {state}")
        self.report.update(daemon_cadence_ok=True, drop_recovery_ok=True, drop_recovery_state=state,
                           refused_conflict_message=message)
        # Counts and ids for the restart check.
        tables = {}
        for name in (self.table, team, clash, run_table, self.prefix + "drop"):
            current = self.describe(name)
            tables[name] = {"id": current["id"], "rows": self.count(current["id"])}
        self.report.update(tables=tables)

    def sustain(self):
        if self.args.accelerated:
            self.settings.update(every="1s")
            write(self.config, self.settings)
        initial = json.loads(self.cli("test"))
        baseline = {}
        for batch in initial:
            for row in batch["rows"]:
                baseline[row["category"]] = baseline.get(row["category"], 0) + 1
        samples = []
        # Canonical resource measurements use the agent's real TLS client path.
        # Proxy observation is opt-in and labeled because it changes transport cost.
        observer = Proxy(self.api,self.out) if self.args.observe else contextlib.nullcontext()
        with observer as proxy:
            if proxy is not None:
                self.settings["target"] = {**self.target, "url": proxy.url}
                write(self.config, self.settings)
            with (self.out / "daemon.log").open("wb") as log:
                process = subprocess.Popen([self.args.binary, "--config", str(self.config), "run"],
                                           env=self.env, stdout=log, stderr=log)
                started = time.monotonic()
                previous = None
                try:
                    while time.monotonic() - started < self.args.duration:
                        require(process.poll() is None, "daemon exited before measurement completed")
                        stat = Path(f"/proc/{process.pid}/stat").read_text().rsplit(")", 1)[1].split()
                        ticks, rss = int(stat[11]) + int(stat[12]), int(stat[21]) * os.sysconf("SC_PAGE_SIZE")
                        now = time.monotonic()
                        sample = {"elapsed_s": now-started, "rss_b": rss, "threads": int(stat[17]), "cpu_pct": None}
                        if previous:
                            sample["cpu_pct"] = (ticks-previous[1]) / os.sysconf("SC_CLK_TCK") / (now-previous[0]) * 100
                        previous = now, ticks
                        samples.append(sample)
                        time.sleep(min(1, max(0, self.args.duration-(time.monotonic()-started))))
                finally:
                    process.send_signal(signal.SIGTERM) if process.poll() is None else None
                    try:
                        process.wait(timeout=90)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait()
                        raise AssertionError("daemon did not finish its shutdown flush")
                    write(self.out / "resources.json", samples)
                require(process.returncode == 0, f"daemon exit {process.returncode}")
        self.settings["target"] = self.target
        write(self.config, self.settings)
        state = json.loads(self.cli("status", "--json"))
        table_id = self.describe()["id"]
        stored = self.count(table_id)
        require(stored == state["rows_sent"], f"stored rows {stored} != counters {state}")
        require(state["rows_dropped"] == 0 and state["buffered_rows"] == 0 and state["errors"] == 0,
                f"sustained run lost/buffered rows or reported errors: {state}")
        every = 1 if self.args.accelerated else 60
        ticks = max(1, math.floor(self.args.duration / every) - 1)
        per_category = {category: self.count(table_id, op="eq", column="category", value=category)
                        for category in baseline}
        # Device discovery may change during long measurements, so the exact cadence is enforced
        # only for categories that emit one row per tick.
        for category, rows in baseline.items():
            if rows == 1:
                require(per_category[category] >= ticks, f"cadence lost rows: {category}: {per_category[category]} < {ticks}")
        self.report.update(duration_s=time.monotonic()-started, accelerated=self.args.accelerated,
                           stored_rows=stored, rows_by_category=per_category, state=state,
                           initial_rows_per_tick=baseline, every_s=every,
                           resource_summary={key: distribution([s[key] for s in samples if s[key] is not None])
                                             for key in ("rss_b", "cpu_pct", "threads")},
                           operations=proxy.summary() if proxy is not None else {"status":"not-observed: direct TLS resource measurement"},
                           footprint_targets={"rss_b":10*1024*1024,
                               "cpu_mean_pct":.1,"cpu_flush_pct":1,"threads":2,"flush_network_b":30*1024},
                           reference_measurements="not-run: node_exporter and Telegraf are not installed")
        summary = self.report["resource_summary"]
        self.report["observed_target_comparisons"] = dict(
            rss_p99_within_10mib=summary["rss_b"]["p99"] <= 10*1024*1024,
            cpu_mean_within_point1pct=summary["cpu_pct"]["mean"] <= .1 if summary["cpu_pct"]["mean"] is not None else None,
            threads_max_within2=summary["threads"]["max"] <= 2,
            qualification="observations include startup; references not run; observer="+str(self.args.observe))
        # A fresh CLI process reads durable sender counters after daemon shutdown.
        require(json.loads(self.cli("status", "--json"))["rows_sent"] == stored, "persisted counters changed")

    def fleet(self):
        """Hosts share one table. Each sends one insert_many of FLEET_SHAPE rows per tick."""
        results, failures = [], []
        per_tick = sum(FLEET_SHAPE.values())
        categories = [category for category, n in FLEET_SHAPE.items() for _ in range(n)]
        schema = {"id": "utf8", "ts": "int64", "host": "utf8", "category": "utf8", "value": "float64"}
        for hosts in self.args.hosts:
            for preload in self.args.preload:
                name = f"{self.prefix}fleet_{hosts}_{preload}"
                table = self.api.create(name, schema, nullable=["value"])
                table = table["id"] if isinstance(table, dict) else table
                for start in range(0, preload, 10000):
                    self.api.op("table.insert_many", {"table_id": table, "rows": [
                        dict(id=f"seed-{i:09}", ts=i, host="seed", category="seed", value=1.0)
                        for i in range(start, min(start + 10000, preload))]})
                require(self.count(table) == preload, "preload did not reach the table")
                attempts, futures = [], []
                started = time.monotonic()
                # Bound outstanding requests. Missed schedule slots remain explicit errors,
                # rather than making the offered rate shrink with response latency.
                semaphore = threading.BoundedSemaphore(self.args.concurrency)

                def rows(host, tick):
                    return [dict(id=f"host-{host}-{tick}-{n}", ts=tick, host=f"host-{host}", category=category, value=1.0)
                            for n, category in enumerate(categories)]

                def insert(host, tick, scheduled):
                    sent = time.monotonic()
                    envelope = self.api.envelope("table.insert_many", {"table_id": table, "rows": rows(host, tick)})
                    record = dict(host=host,tick=tick,rows=per_tick,scheduled_s=scheduled-started,queue_ms=(sent-scheduled)*1000,
                                  request_id=envelope["request_id"],ok=False)
                    try:
                        # A timeout does not say whether the server stored the rows, so it is
                        # reconciled with the same request id and body, never counted as a failure.
                        state, detail, resends = self.api.send_reconciling(
                            envelope, self.args.request_timeout, self.args.reconcile_timeout)
                        record["resends"] = resends
                        if state == "ok":
                            record["ok"] = True
                            record["reconciled"] = resends > 0
                        elif state == "unresolved":
                            record.update(error="outcome unknown after " + str(resends) + " resends: " + detail,
                                          outcome_unknown=True)
                        else:
                            record["error"] = detail
                    except Exception as error:
                        record.update(error=str(error), outcome_unknown=True)
                    finally:
                        ended = time.monotonic()
                        record.update(wire_ms=(ended-sent)*1000,scheduled_latency_ms=(ended-scheduled)*1000)
                        semaphore.release()
                    return record

                with concurrent.futures.ThreadPoolExecutor(max_workers=self.args.concurrency) as executor:
                    for tick in range(math.ceil(self.args.duration / self.args.every)):
                        for host in range(hosts):
                            offset = tick*self.args.every + host*self.args.every/hosts
                            if offset >= self.args.duration:
                                continue
                            scheduled = started+offset
                            time.sleep(max(0,scheduled-time.monotonic()))
                            if semaphore.acquire(blocking=False):
                                futures.append(executor.submit(insert,host,tick,scheduled))
                            else:
                                attempts.append(dict(host=host,tick=tick,rows=per_tick,scheduled_s=offset,ok=False,error="load-generator-bound"))
                    # Measure the complete offered window even if its final event
                    # finishes early (especially short, deliberately sparse smokes).
                    time.sleep(max(0,started+self.args.duration-time.monotonic()))
                    attempts.extend(f.result() for f in futures)
                elapsed = time.monotonic()-started
                attempts.sort(key=lambda result: result["scheduled_s"])
                write(self.out / f"fleet-{hosts}-{preload}-samples.json",attempts)
                good = [r for r in attempts if r["ok"]]
                stored = self.count(table)
                expected = preload + sum(r["rows"] for r in good)
                unknown_rows = sum(r["rows"] for r in attempts if r.get("outcome_unknown"))
                # Only a write whose outcome never became known may legitimately add rows beyond
                # the acknowledged ones; any other mismatch is a defect. The report is written first.
                count_ok = expected <= stored <= expected + unknown_rows
                replay = None
                if good:
                    r = good[0]
                    self.api.send(dict(request_id=r["request_id"],operation="table.insert_many",
                                       payload={"table_id":table,"rows":rows(r["host"],r["tick"])}))
                    replay = self.count(table) == stored
                if not count_ok:
                    failures.append(f"fleet table stored {stored}, expected {expected}"
                                    + (f" to {expected + unknown_rows}" if unknown_rows else ""))
                if replay is False:
                    failures.append("replay duplicated a row")
                whole = distribution([r["scheduled_latency_ms"] for r in good])
                p99 = whole["p99"]
                latency_ok = None
                if self.args.max_p99_ms is not None:
                    latency_ok = p99 is not None and p99 <= self.args.max_p99_ms
                    if not latency_ok:
                        measured = "no successful push" if p99 is None else f"{p99:.1f} ms"
                        failures.append(f"p99 whole-push latency {measured} exceeds --max-p99-ms "
                                        f"{self.args.max_p99_ms:g} ms ({hosts} hosts, {preload} preloaded rows)")
                results.append(dict(hosts=hosts,preload_rows=preload,stored_rows=stored,
                    expected_rows=expected,count_matches=count_ok,
                    reconciled_timeouts=sum(1 for r in good if r.get("reconciled")),
                    resends=sum(r.get("resends",0) for r in attempts),
                    outcome_unknown_writes=sum(1 for r in attempts if r.get("outcome_unknown")),
                    max_p99_ms=self.args.max_p99_ms,p99_ms=p99,latency_ok=latency_ok,
                    p50_ms=whole["p50"],max_ms=whole["max"],
                    workload_rows_per_host_tick=per_tick,offered_writes=len(attempts),
                    successful_writes=len(good),error_count=len(attempts)-len(good),
                    offered_rows=sum(r["rows"] for r in attempts),correct_rows=sum(r["rows"] for r in good),
                    offered_writes_s=len(attempts)/self.args.duration,achieved_goodput_s=len(good)/elapsed,
                    achieved_correct_rows_s=sum(r["rows"] for r in good)/elapsed,
                    measurement_s=self.args.duration,drain_inclusive_s=elapsed,
                    scheduled_latency_ms=whole,
                    wire_latency_ms=distribution([r["wire_ms"] for r in good]),request_replay_exactly_once=replay,
                    cas_retries=None,catalog_bytes=None,
                    instrumentation_limits="CAS retry and catalog size are not exposed by the public OLAP API"))
                self.report["fleet"] = results
                write(self.out / "report.json",self.report)
                fleet_chart(results,self.out / "fleet-latency.svg")
        # Errors are evidence of saturation and should fail acceptance, while preserving all samples.
        if any(r["error_count"] for r in results):
            failures.append("fleet had errors; inspect samples and achieved/offered rates")
        self.report["fleet_summary"] = dict(
            max_p99_ms=self.args.max_p99_ms,
            worst_p99_ms=max((r["p99_ms"] for r in results if r["p99_ms"] is not None), default=None),
            worst_p50_ms=max((r["p50_ms"] for r in results if r["p50_ms"] is not None), default=None),
            worst_max_ms=max((r["max_ms"] for r in results if r["max_ms"] is not None), default=None),
            reconciled_timeouts=sum(r["reconciled_timeouts"] for r in results),
            errors=sum(r["error_count"] for r in results))
        require(not failures,"; ".join(failures))


class Proxy:
    """Loopback observer; forwards every request to the real DB, stores no bearer token."""
    def __init__(self, api, out):
        self.records, self.api, self.out = [], api, out
        observer = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self,*_):
                pass

            def forward(self):
                body = self.rfile.read(int(self.headers.get("Content-Length","0")))
                started = time.monotonic()
                status, reply = observer.api.raw(self.command,self.path,body if body else None)
                envelope = json.loads(body) if body else {}
                observer.records.append(dict(operation=envelope.get("operation"),status=status,
                    elapsed_ms=(time.monotonic()-started)*1000,request_bytes=len(body),response_bytes=len(reply),
                    request_id=envelope.get("request_id")))
                self.send_response(status)
                self.send_header("Content-Type","application/json")
                self.send_header("Content-Length",str(len(reply)))
                self.end_headers()
                self.wfile.write(reply)
            do_GET = do_POST = forward
        self.server = http.server.ThreadingHTTPServer(("127.0.0.1",0),Handler)
        self.url = f"http://127.0.0.1:{self.server.server_port}"

    def __enter__(self):
        self.thread = threading.Thread(target=self.server.serve_forever)
        self.thread.start()
        return self

    def __exit__(self,*_):
        self.server.shutdown()
        self.thread.join()
        self.server.server_close()
        write(self.out / "operations.json",self.records)

    def summary(self):
        inserts = [r for r in self.records if r["operation"] == "table.insert_many"]
        operations = {}
        for r in self.records:
            operations[r["operation"]] = operations.get(r["operation"], 0) + 1
        return dict(requests_by_operation=operations,
                    insert_many_ms=distribution([r["elapsed_ms"] for r in inserts]),
                    insert_many_payload_bytes=distribution([r["request_bytes"] for r in inserts]),
                    unexpected_http_errors=sum(r["status"] not in (200,404) for r in self.records),
                    expected_not_found=sum(r["status"] == 404 for r in self.records),
                    network_boundary="JSON payload bytes, excludes TLS and HTTP overhead")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode",choices=["journey","sustain","fleet"])
    parser.add_argument("--binary",required=True)
    parser.add_argument("--url",required=True)
    parser.add_argument("--token-env",default="MONITOR_TEST_TOKEN")
    parser.add_argument("--ca")
    parser.add_argument("--compat-ca", action="store_true", help="Allow a legacy local CA without keyUsage")
    parser.add_argument("--database")
    parser.add_argument("--out",required=True)
    parser.add_argument("--duration",type=float,default=1800)
    parser.add_argument("--accelerated",action="store_true",help="Scoped smoke only; not standard-cadence evidence")
    parser.add_argument("--observe",action="store_true",help="Proxy operations; changes transport overhead and disqualifies footprint comparison")
    parser.add_argument("--hosts",type=int,nargs="+",default=[10,50,200])
    parser.add_argument("--preload",type=int,nargs="+",default=[0,110000],
                        help="rows already in the shared table; the default checks the table past 100000 rows")
    parser.add_argument("--every",type=float,default=60,help="seconds between each simulated host's writes")
    parser.add_argument("--concurrency",type=int,default=32)
    parser.add_argument("--max-p99-ms",type=float,default=None,
                        help="fleet: fail when the 99th-percentile whole-push latency (scheduled arrival to the last "
                             "acknowledgement, reconciled timeouts included) exceeds this; unset means latency is not judged")
    parser.add_argument("--request-timeout",type=float,default=30,help="fleet: seconds before a request is treated as outcome-unknown")
    parser.add_argument("--reconcile-timeout",type=float,default=300,
                        help="fleet: seconds to keep resending an outcome-unknown request id before giving up on it")
    args = parser.parse_args()
    require(args.duration>0 and args.every>0 and 1<=args.concurrency<=256,"invalid workload bounds")
    require(all(1<=n<=200 for n in args.hosts) and all(0<=n<=1000000 for n in args.preload),"invalid fleet bounds")
    harness = Harness(args)
    started = time.monotonic()
    try:
        getattr(harness,args.mode)()
        harness.report["result"] = "pass"
    except Exception as error:
        harness.report.update(result="fail",error=str(error))
        raise
    finally:
        harness.report["elapsed_s"] = time.monotonic()-started
        write(harness.out / "report.json",harness.report)
        print(json.dumps(harness.report,indent=2))
        summary = harness.report.get("fleet_summary")
        if summary:
            limit = summary["max_p99_ms"]
            print("fleet latency (scheduled arrival to last acknowledgement), worst point: "
                  f"p50 {summary['worst_p50_ms']} ms | p99 {summary['worst_p99_ms']} ms | max {summary['worst_max_ms']} ms"
                  + (f" | threshold --max-p99-ms {limit:g}" if limit is not None else " | no latency threshold")
                  + f" | reconciled timeouts {summary['reconciled_timeouts']} | errors {summary['errors']}")
        print("result:", harness.report["result"], "-", harness.report.get("error","ok"))


if __name__ == "__main__":
    main()
