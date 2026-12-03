#!/usr/bin/env python3
"""Real CLI/OLAP acceptance and bounded open-loop fleet measurements (stdlib only)."""
import argparse
import concurrent.futures
import contextlib
import datetime
import hashlib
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
             '<text x="400" y="445">Simulated hosts (5 writes per host per 60s)</text>',
             '<text x="10" y="55">ms</text>']
    for preload, color in zip(sorted({r["preload_rows_per_table"] for r in results}), ("#2563eb","#c2410c","#059669")):
        series = [r for r in results if r["preload_rows_per_table"] == preload]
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
        lines.append(f'<text x="500" y="{52+22*sorted({r["preload_rows_per_table"] for r in results}).index(preload)}" fill="{color}">Preload {preload} rows per table</text>')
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

    def raw(self, method, path, body=None):
        headers = {"authorization": "Bearer " + os.environ[self.args.token_env],
                   "content-type": "application/json"}
        if self.args.database:
            headers["x-nabedra-database"] = self.args.database
        request = urllib.request.Request(self.args.url.rstrip("/") + path, body, headers, method=method)
        try:
            with self.opener.open(request, timeout=30) as reply:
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

    def op(self, name, payload):
        return self.send(self.envelope(name, payload))

    def query(self, table, count=False, **query):
        spec = dict(select=None, filter=None, group_by=None, aggregates=None, order_by=None, limit=None)
        spec.update(query)
        return self.op("query.count" if count else "query.collect", {"table_id": table, "query": spec})

    def create(self, name, schema):
        return self.op("table.create", dict(name=name, schema=schema, key="id", format="parquet"))


class Harness:
    def __init__(self, args):
        self.args = args
        self.out = Path(args.out).resolve()
        self.out.mkdir(parents=True, exist_ok=True)
        self.prefix = "b" + uuid.uuid4().hex[:12] + "_"
        self.api = API(args)
        self.env = dict(os.environ, NABEDRA_MONITOR_STATE=str(self.out / "state"))
        self.config = self.out / "config.json"
        self.target = {"url": args.url, "token": "${" + args.token_env + "}"}
        if args.ca:
            self.target["ca_file"] = str(Path(args.ca).resolve())
        if args.database:
            self.target["database"] = args.database
        self.settings = dict(version=1, target=self.target, preset="standard", cloud_labels=False,
                             host="acceptance", tables=dict(prefix=self.prefix, retention="0"))
        self.report = dict(started_utc=datetime.datetime.now(datetime.timezone.utc).isoformat(),
                           mode=args.mode, prefix=self.prefix, database_version="0.4.0",
                           revision=os.environ.get("MONITOR_REVISION",os.environ.get("GITHUB_SHA")), platform=platform.platform(),
                           cpu_count=os.cpu_count(), binary=str(Path(args.binary).resolve()),
                           binary_bytes=Path(args.binary).stat().st_size,
                           binary_sha256=hashlib.sha256(Path(args.binary).read_bytes()).hexdigest())
        self.report["transport"] = "direct configured target with TLS" if args.url.startswith("https:") else "loopback HTTP"
        write(self.config, self.settings)
        os.chmod(self.config, 0o600)

    def cli(self, *arguments, code=0):
        result = subprocess.run([self.args.binary, "--config", str(self.config), *arguments],
                                env=self.env, text=True, capture_output=True, timeout=90)
        with (self.out / "cli.log").open("a") as log:
            log.write(f"$ monitor {' '.join(arguments)}\nexit={result.returncode}\n{result.stdout}{result.stderr}\n")
        require(result.returncode == code, f"CLI {arguments} exit {result.returncode}: {result.stderr}")
        return result.stdout

    def registered(self):
        registry = json.loads(self.cli("tables"))
        require(len({row["id"] for row in registry}) == len(registry), "duplicate registry entry")
        counts = {}
        for row in registry:
            descriptor = self.api.op("table.describe", {"name": row["name"]})
            require(descriptor["id"] == row["id"], "registry UUID does not identify physical shard")
            require(descriptor["schema"] == json.loads(row["columns"]), "registry schema mismatch")
            count = int(self.api.query(row["id"], count=True))
            counts[row["name"]] = count
        return registry, counts

    def journey(self):
        self.cli("config", "validate", str(self.config))
        self.cli("doctor")
        self.cli("collect")
        self.cli("columns", "cpu")
        bad = self.out / "invalid.json"
        write(bad, {**self.settings, "interval": "0s"})
        original = self.config.read_bytes()
        self.cli("config", "apply", str(bad), code=2)
        require(self.config.read_bytes() == original, "invalid apply altered active config")
        sampled = json.loads(self.cli("test", "--send"))
        require(sampled and all(batch["rows"] for batch in sampled), "missing standard samples")
        registry, counts = self.registered()
        expected = {batch["table"]: batch["rows"] for batch in sampled}
        require(set(counts) == set(expected), "one or more sampled table groups were omitted")
        for row in registry:
            actual = self.api.query(row["id"], order_by={"column": "id", "desc": False}, limit=10000)
            require(sorted(actual, key=lambda x:x["id"]) == sorted(expected[row["name"]], key=lambda x:x["id"]),
                    f"full stored rows differ: {row['name']}")
            require(counts[row["name"]] == len(expected[row["name"]]), "stored count differs from CLI output")
        logical = {row["logical_table"].removeprefix(self.prefix) for row in registry}
        require({"host", "disk", "fs", "net", "agent"} <= logical, f"missing standard groups: {logical}")
        host_rows = [r for batch in sampled if "_host_" in batch["table"] for r in batch["rows"]]
        require(any("cpu_user_pct" in r and "mem_used_pct" in r for r in host_rows), "shared host lost CPU or memory")
        self.report.update(registry=registry, stored_counts=counts, exact_row_round_trip=True,
                           invalid_apply_preserved_config=True)
        # Put a historical shard in the same registry. Retention uses the real
        # daemon/sender, not a harness-side drop masquerading as agent behavior.
        registry_table = self.api.op("table.describe",{"name":self.prefix+"tables"})
        schema = {"id":"utf8","value":"int64"}
        expired = self.api.create(self.prefix+"expired_20000101",schema)
        expired_id = expired["id"] if isinstance(expired,dict) else expired
        self.api.op("table.insert",{"table_id":registry_table["id"],"row":{
            "id":expired_id,"name":self.prefix+"expired_20000101","logical_table":self.prefix+"expired",
            "start_ts":946684800000,"end_ts":946771200000,"columns":json.dumps(schema,separators=(",",":")),
            "schema_hash":"test00"}})
        self.settings["tables"]["retention"] = "1s"
        self.settings["flush"] = "1s"
        write(self.config,self.settings)
        with (self.out / "retention.log").open("wb") as log:
            process = subprocess.Popen([self.args.binary,"--config",str(self.config),"run"],
                                       env=self.env,stdout=log,stderr=log)
            try:
                time.sleep(2)
            finally:
                process.terminate() if process.poll() is None else None
                try:
                    process.wait(timeout=90)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
                    raise AssertionError("retention daemon did not stop")
            require(process.returncode == 0,"retention daemon failed")
        status, _ = self.api.raw("POST","/v1/operations",json.dumps(self.api.envelope(
            "table.describe",{"name":self.prefix+"expired_20000101"})).encode())
        require(status == 404,"retention did not remove expired physical shard")
        updated, counts = self.registered()
        require(expired_id not in {r["id"] for r in updated},"retention left the expired registry row")
        # The short retention daemon samples current shards; restart verification
        # uses the final, post-retention state rather than the earlier sample count.
        self.report.update(registry=updated,stored_counts=counts,expired_shard_and_registry_removed=True)

    def sustain(self):
        if self.args.accelerated:
            self.settings.update(interval="1s", flush="2s")
            self.settings["collectors"] = {"system": {"interval": "1s"}}
            write(self.config, self.settings)
        initial = json.loads(self.cli("test"))
        baseline_rows = {batch["table"]: len(batch["rows"]) for batch in initial}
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
        registry, counts = self.registered()
        require(sum(counts.values()) == state["rows_sent"], f"stored rows {sum(counts.values())} != counters {state}")
        require(state["rows_dropped"] == 0 and state["buffered_rows"] == 0 and state["errors"] == 0,
                f"sustained run lost/buffered rows or reported errors: {state}")
        logical = {r["logical_table"].removeprefix(self.prefix) for r in registry}
        require({"host", "disk", "fs", "net", "agent"} <= logical, f"missing sustained collector group: {logical}")
        for shard, initial_rows in baseline_rows.items():
            interval = (2 if self.args.accelerated else 60) if "_agent_" in shard else (1 if self.args.accelerated else 30)
            minimum = max(1, math.floor(self.args.duration / interval)) * initial_rows
            # Device discovery may change during long measurements; record the initial
            # shape, but enforce exact cadence only for the stable host/agent groups.
            if "_host_" in shard or "_agent_" in shard:
                logical_name = shard.rsplit("_", 1)[0]
                stored = sum(counts[r["name"]] for r in registry if r["logical_table"] == logical_name)
                require(stored >= minimum, f"collector cadence lost rows: {logical_name}: {stored} < {minimum}")
        self.report.update(duration_s=time.monotonic()-started, accelerated=self.args.accelerated,
                           stored_counts=counts, registry=registry, state=state,
                           initial_rows_per_tick=baseline_rows,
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
        require(json.loads(self.cli("status", "--json"))["rows_sent"] == sum(counts.values()), "persisted counters changed")

    def fleet(self):
        results = []
        groups = {"host":2,"disk":4,"fs":6,"net":4,"agent":1}
        for hosts in self.args.hosts:
            for preload in self.args.preload:
                name = f"{self.prefix}fleet_{hosts}_{preload}"
                tables = {}
                for group in groups:
                    table = self.api.create(f"{name}_{group}", {"id":"utf8","ts":"int64","host":"utf8","value":"float64"})
                    tables[group] = table["id"] if isinstance(table, dict) else table
                    for start in range(0, preload, 1000):
                        self.api.op("table.insert_many", {"table_id":tables[group],"rows":[
                            dict(id=f"seed-{i}",ts=i,host="seed",value=1.0) for i in range(start,min(start+1000,preload))]})
                attempts, futures = [], []
                started = time.monotonic()
                # Bound outstanding requests. Missed schedule slots remain explicit errors,
                # rather than making the offered rate shrink with response latency.
                semaphore = threading.BoundedSemaphore(self.args.concurrency)

                def rows(host,tick,group):
                    return [dict(id=f"host-{host}-{tick}-{ordinal}",ts=tick,host=f"host-{host}",value=1.0)
                            for ordinal in range(groups[group])]

                def insert(host, tick, scheduled, group):
                    sent = time.monotonic()
                    envelope = self.api.envelope("table.insert_many", {"table_id":tables[group],"rows":rows(host,tick,group)})
                    record = dict(host=host,tick=tick,group=group,rows=groups[group],scheduled_s=scheduled-started,queue_ms=(sent-scheduled)*1000,
                                  request_id=envelope["request_id"],ok=False)
                    try:
                        self.api.send(envelope)
                        record["ok"] = True
                    except Exception as error:
                        record["error"] = str(error)
                    finally:
                        ended = time.monotonic()
                        record.update(wire_ms=(ended-sent)*1000,scheduled_latency_ms=(ended-scheduled)*1000)
                        semaphore.release()
                    return record

                with concurrent.futures.ThreadPoolExecutor(max_workers=self.args.concurrency) as executor:
                    for tick in range(math.ceil(self.args.duration / self.args.flush)):
                        for host in range(hosts):
                            for index,group in enumerate(groups):
                                offset = tick*self.args.flush + (host*len(groups)+index)*self.args.flush/(hosts*len(groups))
                                if offset >= self.args.duration:
                                    continue
                                scheduled = started+offset
                                time.sleep(max(0,scheduled-time.monotonic()))
                                if semaphore.acquire(blocking=False):
                                    futures.append(executor.submit(insert,host,tick,scheduled,group))
                                else:
                                    attempts.append(dict(host=host,tick=tick,group=group,rows=groups[group],scheduled_s=offset,ok=False,error="load-generator-bound"))
                    # Measure the complete offered window even if its final event
                    # finishes early (especially short, deliberately sparse smokes).
                    time.sleep(max(0,started+self.args.duration-time.monotonic()))
                    attempts.extend(f.result() for f in futures)
                elapsed = time.monotonic()-started
                attempts.sort(key=lambda result: result["scheduled_s"])
                write(self.out / f"fleet-{hosts}-{preload}-samples.json",attempts)
                good = [r for r in attempts if r["ok"]]
                counts = {group:int(self.api.query(table_id,count=True)) for group,table_id in tables.items()}
                for group,count in counts.items():
                    expected = preload + sum(r["rows"] for r in good if r["group"] == group)
                    require(count == expected, f"fleet {group} stored {count}, expected {expected}")
                replay = None
                if good:
                    r = good[0]
                    table_id = tables[r["group"]]
                    replay_body = dict(request_id=r["request_id"],operation="table.insert_many",payload={
                        "table_id":table_id,"rows":rows(r["host"],r["tick"],r["group"])})
                    self.api.send(replay_body)
                    replay = int(self.api.query(table_id,count=True)) == counts[r["group"]]
                    require(replay,"replay duplicated a row")
                results.append(dict(hosts=hosts,preload_rows_per_table=preload,stored_rows=sum(counts.values()),
                    stored_counts=counts,workload_rows_per_host_flush=groups,offered_writes=len(attempts),
                    successful_writes=len(good),error_count=len(attempts)-len(good),
                    offered_rows=sum(r["rows"] for r in attempts),correct_rows=sum(r["rows"] for r in good),
                    offered_writes_s=len(attempts)/self.args.duration,achieved_goodput_s=len(good)/elapsed,
                    achieved_correct_rows_s=sum(r["rows"] for r in good)/elapsed,
                    measurement_s=self.args.duration,drain_inclusive_s=elapsed,
                    scheduled_latency_ms=distribution([r["scheduled_latency_ms"] for r in good]),
                    wire_latency_ms=distribution([r["wire_ms"] for r in good]),request_replay_exactly_once=replay,
                    cas_retries=None,catalog_bytes=None,
                    instrumentation_limits="CAS retry and catalog size are not exposed by the public OLAP API"))
                self.report["fleet"] = results
                write(self.out / "report.json",self.report)
                fleet_chart(results,self.out / "fleet-latency.svg")
        # Errors are evidence of saturation and should fail acceptance, while preserving all samples.
        require(all(r["error_count"] == 0 for r in results),"fleet had errors; inspect samples and achieved/offered rates")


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
        return dict(insert_many_ms=distribution([r["elapsed_ms"] for r in inserts]),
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
    parser.add_argument("--preload",type=int,nargs="+",default=[0,10000])
    parser.add_argument("--flush",type=float,default=60)
    parser.add_argument("--concurrency",type=int,default=32)
    args = parser.parse_args()
    require(args.duration>0 and args.flush>0 and 1<=args.concurrency<=256,"invalid workload bounds")
    require(all(1<=n<=200 for n in args.hosts) and all(0<=n<=90000 for n in args.preload),"invalid fleet bounds")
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


if __name__ == "__main__":
    main()
