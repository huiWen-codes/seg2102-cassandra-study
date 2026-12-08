#!/usr/bin/env python3 # use Python 3 to run this script
# Checks for stale reads in a Cassandra cluster
# Writes data through one node, then immediately read it through a different node at a selected consistency level (ONE, QUORUM, ALL)
# The read is considered stale if the version the reader node sees is older than the one just written
# Each run appends a row to results/stale_results.csv


import argparse
import csv
import os
import socket
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime

from cassandra import ConsistencyLevel
from cassandra.cluster import Cluster, ExecutionProfile, EXEC_PROFILE_DEFAULT
from cassandra.policies import HostFilterPolicy, RoundRobinPolicy

REQUEST_TIMEOUT = 5  # Maximum wait time in seconds for each request

# connect to a specific Cassandra node
def connect_via(node):
    # get the node's IP address
    ip = socket.gethostbyname(node)
    # ensures that all requests go through this node
    profile = ExecutionProfile(
        load_balancing_policy=HostFilterPolicy(
            child_policy=RoundRobinPolicy(),
            predicate=lambda host: host.address == ip,
        ),
        request_timeout=REQUEST_TIMEOUT,
    )
    cluster = Cluster([node], execution_profiles={EXEC_PROFILE_DEFAULT: profile}, protocol_version=4)
    # create a session connected to the selected node
    return cluster, cluster.connect()


# read options provided when running the script
def parse_args():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--cl", choices=["ONE", "QUORUM", "ALL"], default="ONE")
    ap.add_argument("--writer", default="cass1", help="node that coordinates the writes")
    ap.add_argument("--reader", default="cass2", help="node that coordinates the reads (must differ from writer)")
    ap.add_argument("--threads", type=int, default=8, help="concurrent writer/reader pairs (one row each)")
    ap.add_argument("--duration", type=int, default=60, help="seconds")
    ap.add_argument("--label", default="normal", help="condition label for the CSV, e.g. normal / node_down")
    ap.add_argument("--out", default="results/stale_results.csv")
    return ap.parse_args()


def main():
    args = parse_args()
    # writer and reader nodes must be different
    if args.writer == args.reader:
        raise SystemExit("--writer and --reader must be different nodes")

    # apply the selected consistency level
    cl = getattr(ConsistencyLevel, args.cl)
    # connect to the write and read coordinator nodes
    w_cluster, w_sess = connect_via(args.writer)
    r_cluster, r_sess = connect_via(args.reader)

    # prepare the write query
    insert = w_sess.prepare("INSERT INTO lab.stale (id, version) VALUES (?, ?)")
    insert.consistency_level = cl
    # prepare the read query
    select = r_sess.prepare("SELECT version FROM lab.stale WHERE id = ?")
    select.consistency_level = cl

    # start versions from the current time in ms, so values from earlier runs are always older and cannot hide a stale read
    base = int(time.time() * 1000)
    # time when the test should stop
    stop_at = time.perf_counter() + args.duration

    # each thread repeatedly writes and reads its own row
    def worker(tid):
        version = base
        reads = stale = 0
        errs = Counter()
        while time.perf_counter() < stop_at:
            version += 1
            try:
                # write a new version number
                w_sess.execute(insert, (tid, version), timeout=REQUEST_TIMEOUT)
            except Exception as exc:
                errs["write_" + type(exc).__name__] += 1
                continue
            try:
                # read the version back through another node
                row = r_sess.execute(select, (tid,), timeout=REQUEST_TIMEOUT).one()
            except Exception as exc:
                errs["read_" + type(exc).__name__] += 1
                continue
            # count successful reads
            reads += 1
            seen = row.version if row else 0
            # checks if the read value is older than the value written
            if seen < version:
                stale += 1
        return reads, stale, errs

    # run several writer-reader pairs at the same time
    with ThreadPoolExecutor(max_workers=args.threads) as pool:
        results = list(pool.map(worker, range(args.threads)))

    # combine results from all threads
    reads = sum(r[0] for r in results)
    stale = sum(r[1] for r in results)
    errs = Counter()
    for _, _, e in results:
        errs.update(e)

    # store the test results
    row = {
        "timestamp": datetime.now().isoformat(timespec="seconds"),
        "label": args.label,
        "cl": args.cl,
        "writer": args.writer,
        "reader": args.reader,
        "threads": args.threads,
        "duration_s": args.duration,
        "reads": reads,
        "stale_reads": stale,
        "stale_rate_pct": round(100 * stale / reads, 4) if reads else "",
        "errors": sum(errs.values()),
        "error_types": ";".join(f"{k}:{v}" for k, v in errs.items()),
    }

    # create the output folder if it does not exist
    os.makedirs(os.path.dirname(args.out) or ".", exist_ok=True)
    is_new = not os.path.exists(args.out)
    with open(args.out, "a", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(row.keys()))
        if is_new:
            writer.writeheader()
        # add results to the CSV file
        writer.writerow(row)

    print(" | ".join(f"{k}={v}" for k, v in row.items()))
    # close connections to the cluster
    w_cluster.shutdown()
    r_cluster.shutdown()


if __name__ == "__main__":
    main()
