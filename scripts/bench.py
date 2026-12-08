#!/usr/bin/env python3 # use Python 3 to run this script
# Benchmark tool to measure Cassandra latency and throughput.
# Runs read and write operations at a selected consistency level (ONE, QUORUM, ALL) and saves the results to results/bench_results.csv each run.


import argparse
import csv
import os
import random
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime

from cassandra import ConsistencyLevel
from cassandra.cluster import Cluster
from cassandra.concurrent import execute_concurrent_with_args

PAYLOAD = "x" * 100 # test value written to the database
REQUEST_TIMEOUT = 5  # Maximum wait time in seconds for each request


def percentile(sorted_vals, p):
    if not sorted_vals:
        return float("nan")
    idx = min(len(sorted_vals) - 1, int(round(p / 100 * (len(sorted_vals) - 1))))
    return sorted_vals[idx]


def parse_args():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--contacts", default="cass1,cass2,cass3",
                    help="comma-separated nodes to connect to (leave out a stopped node in failure tests)")
    ap.add_argument("--cl", choices=["ONE", "QUORUM", "ALL"], default="QUORUM")
    ap.add_argument("--threads", type=int, default=16, help="concurrent client threads")
    ap.add_argument("--duration", type=int, default=60, help="measured seconds")
    ap.add_argument("--warmup", type=int, default=10, help="seconds run first and not measured")
    ap.add_argument("--read-ratio", type=float, default=0.5,
                    help="share of reads: 0.95 = read-heavy, 0.5 = mixed, 0.05 = write-heavy")
    ap.add_argument("--keys", type=int, default=10000, help="number of distinct rows")
    ap.add_argument("--label", default="normal", help="condition label for the CSV, e.g. normal / node_down")
    ap.add_argument("--load", action="store_true", help="only preload the table (all nodes must be up), then exit")
    ap.add_argument("--out", default="results/bench_results.csv")
    return ap.parse_args()


def main():
    args = parse_args()
    contacts = [c.strip() for c in args.contacts.split(",") if c.strip()]
    cluster = Cluster(contacts, protocol_version=4)
    session = cluster.connect()

    insert = session.prepare("INSERT INTO lab.kv (id, version, payload) VALUES (?, ?, ?)")
    select = session.prepare("SELECT version FROM lab.kv WHERE id = ?")

    # loads the table with initial data before benchmarking
    if args.load:
        insert.consistency_level = ConsistencyLevel.ALL
        params = [(i, 0, PAYLOAD) for i in range(args.keys)]
        execute_concurrent_with_args(session, insert, params, concurrency=32, raise_on_first_error=True)
        print(f"Loaded {args.keys} rows at CL=ALL")
        cluster.shutdown()
        return

    # use the selected consisteny level for both reads and writes operations
    cl = getattr(ConsistencyLevel, args.cl)
    insert.consistency_level = cl
    select.consistency_level = cl

    t0 = time.perf_counter()
    # warm-up period is ignored to avoid startup effects
    measure_from = t0 + args.warmup
    # end time of the benchmark
    stop_at = measure_from + args.duration

    # each worker continuously sends read and write requests
    def worker(tid):
        rnd = random.Random(tid)
        lats, errs = [], Counter()
        while True:
            start = time.perf_counter()
            if start >= stop_at:
                break
            # select a randow arrow key
            key = rnd.randrange(args.keys)
            try:
                # perform either a read or a write operation
                if rnd.random() < args.read_ratio:
                    session.execute(select, (key,), timeout=REQUEST_TIMEOUT)
                else:
                    session.execute(insert, (key, rnd.randrange(10**6), PAYLOAD), timeout=REQUEST_TIMEOUT)
                if start >= measure_from:
                    # records request latency in milliseconds
                    lats.append((time.perf_counter() - start) * 1000.0)
            except Exception as exc:  # count every failure type (Unavailable, timeouts, ...)
                if start >= measure_from:
                    # count request failures (example: timeout or unavailable nodes)
                    errs[type(exc).__name__] += 1
        return lats, errs

    # run multiple client threads concurrently
    with ThreadPoolExecutor(max_workers=args.threads) as pool:
        results = list(pool.map(worker, range(args.threads)))

    # combine latency measurements from all threads
    lats = sorted(l for r in results for l in r[0])
    errs = Counter()
    for _, e in results:
        errs.update(e)
    ok, bad = len(lats), sum(errs.values())

    # calculate benchmark statistics
    row = {
        "timestamp": datetime.now().isoformat(timespec="seconds"),
        "label": args.label,
        "cl": args.cl,
        "threads": args.threads,
        "read_ratio": args.read_ratio,
        "duration_s": args.duration,
        "ok_ops": ok,
        "errors": bad,
        "error_rate_pct": round(100 * bad / (ok + bad), 3) if (ok + bad) else "",
        "throughput_ops_s": round(ok / args.duration, 1),
        "mean_ms": round(sum(lats) / ok, 3) if ok else "",
        "p50_ms": round(percentile(lats, 50), 3) if ok else "",
        "p95_ms": round(percentile(lats, 95), 3) if ok else "",
        "p99_ms": round(percentile(lats, 99), 3) if ok else "",
        "error_types": ";".join(f"{k}:{v}" for k, v in errs.items()),
    }

    # create the results folder if it does not exist
    os.makedirs(os.path.dirname(args.out) or ".", exist_ok=True)
    is_new = not os.path.exists(args.out)
    with open(args.out, "a", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(row.keys()))
        if is_new:
            writer.writeheader()
        # add results to the CSV file
        writer.writerow(row)

    print(" | ".join(f"{k}={v}" for k, v in row.items()))
    cluster.shutdown()


if __name__ == "__main__":
    main()
