#!/usr/bin/env python3
"""Measure staggered five-write flushes against the released standalone OLAP API."""
import argparse
import concurrent.futures
import hashlib
import json
import math
import os
from pathlib import Path
import threading
import time
import urllib.error
import urllib.request

from monitor import Harness, distribution, require, write

ROWS_PER_WRITE = {"host": 2, "disk": 4, "fs": 6, "net": 4, "agent": 1}
FLUSH_INTERVAL_S = 60
FLUSH_DEADLINE_S = 15
MAX_ACTIVE_FLUSHES = 32


def inserted_rows(host, tick, count):
    return [{"id": f"h{host}-t{tick}-r{ordinal}", "host": f"h{host}",
             "ts": tick, "value": host + ordinal / 8}
            for ordinal in range(count)]


def collect_limits():
    limits = {"cpu_affinity": len(os.sched_getaffinity(0)), "cpu_count": os.cpu_count(),
              "database_workers": 2, "location": "one runner, direct loopback TLS, ephemeral RustFS"}
    for key in ("cpu.max", "memory.max"):
        path = Path("/sys/fs/cgroup") / key
        if path.is_file():
            limits[key] = path.read_text().strip()
    return limits


def run(args):
    harness = Harness(args)
    api, out, report = harness.api, harness.out, harness.report
    report.update(hosts=args.hosts, preload_rows_per_table=args.preload,
                  window_s=args.duration, groups=ROWS_PER_WRITE, limits=collect_limits(),
                  schedule="equal host phases; each flush submits five serial HTTPS writes",
                  warmup="fixture readiness, table creation, optional preload and verified count before schedule",
                  client="synthetic HTTP writes; no daemon launch, spool catchup, or schema discovery timing")
    records, accepted = [], {}
    lock = threading.Lock()
    slots = threading.BoundedSemaphore(MAX_ACTIVE_FLUSHES)
    tables = {}

    def send(raw, timeout_s):
        request = urllib.request.Request(args.url.rstrip("/") + "/v1/operations", raw, {
            "Authorization": "Bearer " + os.environ[args.token_env],
            "Content-Type": "application/json",
        }, method="POST")
        try:
            with api.opener.open(request, timeout=timeout_s) as response:
                return response.status, json.loads(response.read())
        except urllib.error.HTTPError as error:
            return error.code, json.loads(error.read())

    def record(raw_file, values):
        with lock:
            records.append(values)
            raw_file.write(json.dumps(values) + "\n")
            raw_file.flush()

    def flush(raw_file, host, tick, due):
        deadline = due + FLUSH_DEADLINE_S
        try:
            for group, count in ROWS_PER_WRITE.items():
                started = time.monotonic()
                sample = {"host": host, "tick": tick, "group": group, "rows": count,
                          "scheduled_s": due - start, "queue_ms": (started - due) * 1000,
                          "ok": False}
                if started >= deadline:
                    sample["error"] = "flush-deadline-before-send"
                    record(raw_file, sample)
                    continue
                rows = inserted_rows(host, tick, count)
                body = api.envelope("table.insert_many", {"table_id": tables[group], "rows": rows})
                raw = json.dumps(body, separators=(",", ":")).encode()
                sample.update(request_id=body["request_id"], request_bytes=len(raw),
                              body_sha256=hashlib.sha256(raw).hexdigest())
                try:
                    status, reply = send(raw, deadline - started)
                    sample["http_status"] = status
                    sample["ok"] = (status == 200 and reply.get("request_id") == body["request_id"]
                                    and str(reply.get("data")) == str(count))
                    if sample["ok"]:
                        with lock:
                            accepted[body["request_id"]] = (raw, reply, group, rows)
                    else:
                        sample["error"] = reply.get("error", "unexpected-write-acknowledgement")
                except Exception as error:
                    sample.update(error=type(error).__name__, detail=str(error))
                finally:
                    finished = time.monotonic()
                    sample.update(wire_ms=(finished - started) * 1000,
                                  scheduled_latency_ms=(finished - due) * 1000,
                                  finished_s=finished - start)
                    record(raw_file, sample)
        finally:
            slots.release()

    try:
        schema = {"id": "utf8", "host": "utf8", "ts": "int64", "value": "float64"}
        for group in ROWS_PER_WRITE:
            table = api.create(harness.prefix + group, schema)
            table_id = tables[group] = table["id"] if isinstance(table, dict) else table
            for offset in range(0, args.preload, 1000):
                rows = [{"id": f"seed-{num}", "host": "seed", "ts": num, "value": 1.0}
                        for num in range(offset, min(offset + 1000, args.preload))]
                require(int(api.op("table.insert_many", {"table_id": table_id, "rows": rows})) == len(rows),
                        f"{group} preload received an incomplete acknowledgement")
            require(int(api.query(table_id, count=True)) == args.preload, f"{group} preload count mismatch")

        schedule = [(tick * FLUSH_INTERVAL_S + host * FLUSH_INTERVAL_S / args.hosts, host, tick)
                    for tick in range(math.ceil(args.duration / FLUSH_INTERVAL_S))
                    for host in range(args.hosts)]
        schedule = [entry for entry in schedule if entry[0] < args.duration]
        report.update(offered_flushes=len(schedule), offered_writes=len(schedule) * len(ROWS_PER_WRITE),
                      offered_rows=len(schedule) * sum(ROWS_PER_WRITE.values()))
        with (out / "samples.jsonl").open("w") as raw_file:
            with concurrent.futures.ThreadPoolExecutor(max_workers=MAX_ACTIVE_FLUSHES) as pool:
                futures = []
                start = time.monotonic()
                for offset, host, tick in schedule:
                    due = start + offset
                    time.sleep(max(0, due - time.monotonic()))
                    if slots.acquire(blocking=False):
                        futures.append(pool.submit(flush, raw_file, host, tick, due))
                    else:
                        for group, count in ROWS_PER_WRITE.items():
                            record(raw_file, {"host": host, "tick": tick, "group": group,
                                              "rows": count, "scheduled_s": offset, "ok": False,
                                              "error": "load-generator-bound"})
                time.sleep(max(0, start + args.duration - time.monotonic()))
                for future in futures:
                    future.result()
        elapsed = time.monotonic() - start
        good = [sample for sample in records if sample["ok"]]
        flush_groups = {}
        for sample in records:
            key = (sample["host"], sample["tick"])
            flush_groups.setdefault(key, []).append(sample)
        flush_latencies = [max(sample["scheduled_latency_ms"] for sample in samples)
                           for samples in flush_groups.values()
                           if len(samples) == len(ROWS_PER_WRITE) and all(sample["ok"] for sample in samples)]
        report.update(
            measured_writes=len(records), successful_writes=len(good), successful_flushes=len(flush_latencies),
            acknowledged_rows=sum(sample["rows"] for sample in good),
            completed_in_window=sum(sample["finished_s"] <= args.duration for sample in good),
            drain_inclusive_s=elapsed, offered_writes_s=report["offered_writes"] / args.duration,
            acknowledged_writes_s=len(good) / elapsed,
            scheduled_latency_ms=distribution([sample["scheduled_latency_ms"] for sample in good]),
            wire_latency_ms=distribution([sample["wire_ms"] for sample in good]),
            whole_flush_latency_ms=distribution(flush_latencies),
            errors=[sample for sample in records if not sample["ok"]],
            conflicts=sum(sample.get("http_status") == 409 for sample in records),
        )

        observed = {}
        for group, table_id in tables.items():
            wanted = {row["id"]: row for _, _, accepted_group, rows in accepted.values()
                      if accepted_group == group for row in rows}
            found = api.query(table_id, filter={"op": "ne", "column": "host", "value": "seed"}, limit=10000)
            got = {row["id"]: row for row in found}
            all_count = int(api.query(table_id, count=True))
            observed[group] = {"non_seed_rows": len(found), "all_rows": all_count,
                               "missing_ids": sorted(wanted.keys() - got.keys()),
                               "unexpected_ids": sorted(got.keys() - wanted.keys()),
                               "changed_ids": sorted(row_id for row_id in got.keys() & wanted.keys()
                                                     if wanted[row_id] != got[row_id]),
                               "exact": (wanted == got and len(found) == len(got)
                                         and all_count == args.preload + len(wanted))}
        report.update(measurement_rows_by_group=observed,
                      stored_measurement_rows=sum(group["non_seed_rows"] for group in observed.values()),
                      confirmed_correct_rows=sum(group["non_seed_rows"] - len(group["unexpected_ids"])
                                                 - len(group["changed_ids"]) for group in observed.values()))
        report["confirmed_correct_rows_s"] = report["confirmed_correct_rows"] / elapsed
        require(report["measured_writes"] == report["offered_writes"], "not every schedule slot was recorded")
        require(all(group["exact"] for group in observed.values()), "exact per-table readback mismatch")
        if accepted:
            raw, previous, group, rows = next(iter(accepted.values()))
            status, reply = send(raw, FLUSH_DEADLINE_S)
            after = int(api.query(tables[group], count=True))
            report["replay"] = {"status": status, "same_response": reply == previous, "rows": len(rows),
                                "after_count": after, "expected_count": observed[group]["all_rows"]}
            require(status == 200 and reply == previous and after == observed[group]["all_rows"],
                    "replayed body changed acknowledgement or stored count")
        require(not report["errors"], "scheduled writes failed; see samples.jsonl")
        report["result"] = "pass"
    except Exception as error:
        report.update(result="fail", error=str(error))
        raise
    finally:
        write(out / "report.json", report)
        print(json.dumps({key: value for key, value in report.items() if key != "errors"}, indent=2))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["grouped"])
    parser.add_argument("--binary", required=True)
    parser.add_argument("--url", required=True)
    parser.add_argument("--ca", required=True)
    parser.add_argument("--out", required=True)
    parser.add_argument("--hosts", required=True, type=int, choices=[10, 50, 200])
    parser.add_argument("--preload", required=True, type=int, choices=[0, 10000])
    parser.add_argument("--duration", required=True, type=float)
    args = parser.parse_args()
    require(0 < args.duration <= 120, "grouped flush workload must run at most 120 seconds")
    args.token_env, args.database, args.compat_ca = "MONITOR_TEST_TOKEN", None, False
    run(args)


if __name__ == "__main__":
    main()
