#!/usr/bin/env python3 # use Python 3 to run this script
# Runs the staged node-failure timeline for different consistency policies
# Runs through 4 phases: all nodes up, one node down, two nodes down, and recovery
# Records success rate, latency, throughput, and consistency metrics throughout the timeline

import argparse
import csv
import os
import random
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime

from cassandra import ConsistencyLevel
from cassandra.cluster import Cluster
from cassandra.policies import ConstantReconnectionPolicy

import faults
from fallback_policy import FallbackPolicy

# Maps consistency level names to Cassandra driver values
LEVELS = {"ONE": ConsistencyLevel.ONE, "QUORUM": ConsistencyLevel.QUORUM, "ALL": ConsistencyLevel.ALL}
STRONG = ("QUORUM", "ALL") # levels considered strong consistency
REQUEST_TIMEOUT = 5 # Maximum wait time for a request
PAYLOAD = "x" * 100 # test value written to the database
PHASES = ["all_up", "one_down", "two_down", "recovery"] # timeline phases used in the experiment

# Always uses the same consistency level
class FixedPolicy:
    def __init__(self, level):
        self.level = level
    # same interface as Fallback policy
    def choose(self, now):
        return self.level, False
    # No adaptation is needed for fixed policies
    def report(self, now, ok, is_probe, level):
        pass

# Create the selected consistency policy
def make_policy(name, args):
    if name.startswith("fixed_"):
        return FixedPolicy(name.split("_", 1)[1])
    if name == "adaptive":
        return FallbackPolicy(window_s=args.p_window, error_threshold=args.p_threshold,
                              probe_every_s=args.p_probe_every, probes_needed=args.p_probes_needed,
                              min_samples=args.p_min_samples)
    raise SystemExit(f"Unknown policy '{name}'. Use fixed_ONE, fixed_QUORUM, fixed_ALL or adaptive.")

# return the requested percentile from a sorted list
def percentile(sorted_vals, p):
    if not sorted_vals:
        return float("nan")
    idx = min(len(sorted_vals) - 1, int(round(p / 100 * (len(sorted_vals) - 1))))
    return sorted_vals[idx]

# Add one row to a CSV file
def append_csv(path, row):
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    is_new = not os.path.exists(path)
    with open(path, "a", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(row.keys()))
        # Write column names when creating a new file
        if is_new:
            writer.writeheader()
        writer.writerow(row)

# calculate performance statistics from collected records
def metrics(recs, seconds):
    """recs are tuples (t_end, latency_ms, ok, level, op)."""
    oks = [r for r in recs if r[2]] # successful requests
    ok = len(oks)
    lats = sorted(r[1] for r in oks)
    strong = sum(1 for r in oks if r[3] in STRONG) # successful operations using QUORUM or ALL
    return {
        "ok_ops": ok,
        "errors": len(recs) - ok,
        "success_rate_pct": round(100 * ok / len(recs), 3) if recs else "",
        "throughput_ops_s": round(ok / seconds, 1),
        "mean_ms": round(sum(lats) / ok, 3) if ok else "",
        "p95_ms": round(percentile(lats, 95), 3) if ok else "",
        "strong_ok_ops": strong,
        "strong_share_pct": round(100 * strong / ok, 2) if ok else "",
    }

# Ensure the cluster is healthy before starting a run
def prepare_cluster(args):
    if args.faults == "auto":
        print("Making sure all three nodes are up (this can take a few minutes)...")
        if not faults.ensure_all_up():
            raise SystemExit("The cluster did not reach 3 x UN. Check 'docker exec cass1 nodetool status'.")
    else:
        try:
            input("MANUAL MODE: make sure cass1, cass2 and cass3 are all UN (nodetool status), then press Enter... ")
        except EOFError:
            pass
    time.sleep(args.settle_seconds) # Wait for the cluster to stabilize

# Run one complete timeline experiment
def run_one(policy_name, repeat, args):
    prepare_cluster(args)
    policy = make_policy(policy_name, args) # create the selected policy
    cluster = Cluster(args.contacts.split(","), protocol_version=4,
                      reconnection_policy=ConstantReconnectionPolicy(2.0, max_attempts=10000))
    session = cluster.connect()
    # prepare database queries
    insert = session.prepare("INSERT INTO lab.kv (id, version, payload) VALUES (?, ?, ?)")
    select = session.prepare("SELECT version FROM lab.kv WHERE id = ?")

    P, R = args.phase_seconds, args.recovery_seconds
    total = 3 * P + R
    # schedule node failures and recovery events
    plan = [(P, [("stop", "cass3")]),
            (2 * P, [("stop", "cass2")]),
            (3 * P, [("start", "cass2"), ("start", "cass3")])]
    events = [] # stores node and policy events during the test
    fault_errors = []

    print(f"\n=== {policy_name} | repeat {repeat} | {total} s timeline ===")
    run_start = time.perf_counter()
    stop_at = run_start + total

    # Generates workload and records request results
    def worker(tid):
        rnd = random.Random(1000 * repeat + tid)
        recs = []
        while True:
            t0 = time.perf_counter()
            if t0 >= stop_at:
                break
            level, probe = policy.choose(t0) # get the consistency level from the policy
            key = rnd.randrange(args.keys) # select a random row
            is_read = rnd.random() < args.read_ratio # randomly choose a read or write operation
            ok = True
            try:
                if is_read:
                    stmt = select.bind((key,))
                else:
                    stmt = insert.bind((key, rnd.randrange(10 ** 6), PAYLOAD))
                stmt.consistency_level = LEVELS[level] # apply the selected consistency level
                session.execute(stmt, timeout=REQUEST_TIMEOUT)
            except Exception:
                ok = False
            t1 = time.perf_counter()
            policy.report(t1, ok, probe, level) # inform the policy whether request succeeded
            recs.append((t1 - run_start, (t1 - t0) * 1000.0, ok, level, "read" if is_read else "write")) # save request timing and outcome
            if not ok:
                time.sleep(0.005)   # prevent repeated failures from overloading the CPU
        return recs

    # performs the planned node failures and recovery actions
    def fault_controller():
        for at, actions in plan:
            delay = at - (time.perf_counter() - run_start)
            if delay > 0:
                time.sleep(delay)
            for action, node in actions:
                ts = time.perf_counter() - run_start
                events.append((ts, f"{action} {node}")) # record when a node action occur
                if args.faults == "auto":
                    # Stop or start the node automatically
                    try:
                        if action == "stop":
                            faults.stop_node(node, args.fault_mode)
                        else:
                            faults.start_node(node)
                    except Exception as exc:
                        fault_errors.append(f"{action} {node}: {exc}")
                        print(f"!! fault injection failed: {action} {node}: {exc}")
                else:
                    # display instructions for manual fault injection
                    print(f"[t={ts:.0f}s] RUN NOW in another PowerShell window: docker {action} {node}")

    # Records policy mode changes for the adaptive policy
    def mode_monitor():
        last = getattr(policy, "mode", None)
        while time.perf_counter() < stop_at:
            current = getattr(policy, "mode", None)
            if current != last:
                events.append((time.perf_counter() - run_start, f"mode {current}")) # log a switch between STRONG and DEGRADED mode
                last = current
            time.sleep(0.05)

    # Start the fault controller thread
    threads = [threading.Thread(target=fault_controller, daemon=True)]
    # record changes between STRONG and DEGRADED mode
    if hasattr(policy, "mode"):
        threads.append(threading.Thread(target=mode_monitor, daemon=True))
    for t in threads:
        t.start()
    # run workload threads concurrently
    with ThreadPoolExecutor(max_workers=args.threads) as pool:
        results = list(pool.map(worker, range(args.threads)))
    for t in threads:
        t.join(timeout=60)
    cluster.shutdown()

    # discard the run if fault injection did not work correctly
    if fault_errors:
        print("FAULT INJECTION FAILED, so this run is NOT saved. Try --faults manual.")
        return False
    recs = [r for part in results for r in part]
    write_results(recs, events, policy_name, repeat, args)
    return True

# write experiment results to CSV files
def write_results(recs, events, policy_name, repeat, args):
    P, R = args.phase_seconds, args.recovery_seconds
    # define the start and end times of each phase
    bounds = [("all_up", 0, P), ("one_down", P, 2 * P), ("two_down", 2 * P, 3 * P), ("recovery", 3 * P, 3 * P + R)]
    is_adaptive = policy_name == "adaptive"
    # store adaptive policy settings
    base = {
        "timestamp": datetime.now().isoformat(timespec="seconds"),
        "label": args.label,
        "policy": policy_name,
        "repeat": repeat,
        "p_window": args.p_window if is_adaptive else "",
        "p_threshold": args.p_threshold if is_adaptive else "",
        "p_probe_every": args.p_probe_every if is_adaptive else "",
        "p_probes_needed": args.p_probes_needed if is_adaptive else "",
    }

    # determine which phase a timestamp belongs to
    def phase_name(t):
        for name, a, b in bounds:
            if a <= t < b:
                return name
        return "recovery"

    # save results for each timeline phase
    for name, a, b in bounds:
        subset = [r for r in recs if a <= r[0] < b]
        row = dict(base)
        row.update({"phase": name, "phase_seconds": b - a})
        row.update(metrics(subset, b - a))
        append_csv(args.out_phases, row)
        print(f"  {name:9s} success {row['success_rate_pct']}% | p95 {row['p95_ms']} ms | "
              f"{row['throughput_ops_s']} ops/s | strong {row['strong_share_pct']}%")

    total = 3 * P + R
    n_bins = int(total // args.bin_seconds)
    # save results in fixed size time windows
    for i in range(n_bins):
        a, b = i * args.bin_seconds, (i + 1) * args.bin_seconds
        subset = [r for r in recs if a <= r[0] < b]
        m = metrics(subset, args.bin_seconds)
        row = {k: base[k] for k in ("timestamp", "label", "policy", "repeat")}
        row.update({"window_start_s": a, "phase": phase_name(a)})
        for key in ("ok_ops", "errors", "success_rate_pct", "throughput_ops_s", "p95_ms", "strong_share_pct"):
            row[key] = m[key]
        append_csv(args.out_windows, row)

    # Save node and policy events
    for ts, text in sorted(events):
        append_csv(args.out_events, {"timestamp": base["timestamp"], "label": args.label, "policy": policy_name,
                                     "repeat": repeat, "t_s": round(ts, 1), "event": text})

# read command-line options
def parse_args():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--policies", default="fixed_ONE,fixed_QUORUM,fixed_ALL,adaptive")
    ap.add_argument("--phase-seconds", type=int, default=60, help="length of each of the first three phases")
    ap.add_argument("--recovery-seconds", type=int, default=120, help="length of the recovery phase")
    ap.add_argument("--repeats", type=int, default=3)
    ap.add_argument("--threads", type=int, default=8)
    ap.add_argument("--read-ratio", type=float, default=0.5)
    ap.add_argument("--keys", type=int, default=10000)
    ap.add_argument("--contacts", default="cass1,cass2,cass3")
    ap.add_argument("--faults", choices=["auto", "manual"], default="auto")
    ap.add_argument("--fault-mode", choices=["stop", "kill"], default="stop",
                    help="stop = clean shutdown, kill = abrupt (like a crash)")
    ap.add_argument("--settle-seconds", type=int, default=30, help="pause after the cluster is healthy")
    ap.add_argument("--bin-seconds", type=int, default=5, help="length of the reporting windows")
    ap.add_argument("--label", default="e3", help="e3 for the main run, e4_... for sensitivity runs")
    ap.add_argument("--p-window", type=float, default=5)
    ap.add_argument("--p-threshold", type=float, default=0.2)
    ap.add_argument("--p-probe-every", type=float, default=5)
    ap.add_argument("--p-probes-needed", type=int, default=3)
    ap.add_argument("--p-min-samples", type=int, default=20)
    ap.add_argument("--out-phases", default="results/timeline_phases.csv")
    ap.add_argument("--out-windows", default="results/timeline_windows.csv")
    ap.add_argument("--out-events", default="results/timeline_events.csv")
    return ap.parse_args()

# run all requested policies and repeats
def main():
    args = parse_args()
    names = [n.strip() for n in args.policies.split(",") if n.strip()]
    for repeat in range(1, args.repeats + 1): # interleave policies across repeats
        for name in names:
            run_one(name, repeat, args)
    if args.faults == "auto":
        faults.ensure_all_up() # leave the cluster in a healthy state
    print("\nDone. Results are in the results folder (timeline_phases.csv, timeline_windows.csv, timeline_events.csv).")


if __name__ == "__main__":
    main()
