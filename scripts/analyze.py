#!/usr/bin/env python3 # use Python 3 to run this script
# Analyze experiment results
# Read the raw CSV files in the results folder and generate summary tables, a decision table and figures

import argparse
import csv
import os
import statistics
from collections import defaultdict

# Labels that should not be included in the analysis
SKIP_LABELS = {"discard", "smoke", "smoke_down", "warmup"}

# read a CSV file and return all rows
def read_csv(path):
    if not os.path.exists(path):
        return []
    with open(path, newline="") as f:
        return list(csv.DictReader(f))

# Convert text to a number
def num(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return None

# calculate the mean and standard deviation
def mean_sd(values):
    vals = [v for v in values if v is not None]
    if not vals:
        return None, None
    return statistics.mean(vals), (statistics.stdev(vals) if len(vals) > 1 else 0.0)

# round a value for reporting
def r(x, nd=2):
    return "" if x is None else round(x, nd)

# Save rows to a CSV file
def write_csv(path, rows):
    if not rows:
        return
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader() # write column names
        w.writerows(rows)
    print(f"  wrote {path}")

# Display a table in the console
def show(title, rows, cols):
    print(f"\n{title}")
    if not rows:
        print("  (no data)")
        return
    print("  " + " | ".join(cols))
    for row in rows:
        print("  " + " | ".join(str(row.get(c, "")) for c in cols))


# Summarize benchmark results from E1
def summarise_bench(rows, out_dir):
    groups = defaultdict(list)
    for row in rows:
        # skip rows that are not part of the final analysis
        if row["label"] in SKIP_LABELS:
            continue
        # group results by condition, consistency level and thread count
        groups[(row["label"], row["cl"], row["threads"])].append(row)
    out = []
    for (label, cl, threads), rs in sorted(groups.items()):
        item = {"label": label, "cl": cl, "threads": threads, "runs": len(rs)}
        # calculate the mean and standard deviation for each metric
        for col in ("throughput_ops_s", "mean_ms", "p95_ms", "p99_ms", "error_rate_pct"):
            m, s = mean_sd([num(x[col]) for x in rs])
            item[col + "_mean"] = r(m)
            item[col + "_sd"] = r(s)
        err = num(item["error_rate_pct_mean"])
        # mark runs where almost all requests failed
        item["status"] = "FAILED (about 100% errors)" if err is not None and err >= 99.9 else "ok"
        out.append(item)
    show("E1: speed and availability (mean and SD over runs)", out,
         ["label", "cl", "threads", "runs", "throughput_ops_s_mean", "throughput_ops_s_sd", "p95_ms_mean",
          "p95_ms_sd", "error_rate_pct_mean", "status"])
    write_csv(os.path.join(out_dir, "summary_E1.csv"), out)
    return out


# Summarize stale-read results from E2
def summarise_stale(rows, out_dir):
    groups = defaultdict(list)
    for row in rows:
        if row["label"] in SKIP_LABELS:
            continue
        groups[(row["label"], row["cl"])].append(row)
    out = []
    for (label, cl), rs in sorted(groups.items()):
        reads = sum(int(float(x["reads"])) for x in rs) # total reads across all runs
        stale = sum(int(float(x["stale_reads"])) for x in rs) # total stale reads across all runs
        m, s = mean_sd([num(x["stale_rate_pct"]) for x in rs])
        out.append({"label": label, "cl": cl, "runs": len(rs), "total_reads": reads, "total_stale": stale,
                    "stale_rate_pct_overall": r(100 * stale / reads, 4) if reads else "", # calculate the overall stale-read rate
                    "stale_rate_pct_run_mean": r(m, 4), "stale_rate_pct_run_sd": r(s, 4)})
    show("E2: stale reads", out, ["label", "cl", "runs", "total_reads", "total_stale", "stale_rate_pct_overall"])
    write_csv(os.path.join(out_dir, "summary_E2.csv"), out)
    return out


# Summarize timeline results for E3 and E4
def summarise_phases(rows, label_filter, name, group_cols, out_dir):
    groups = defaultdict(list)
    for row in rows:
        if label_filter(row["label"]):
            groups[tuple(row[c] for c in group_cols)].append(row) # group rows based on the selected columns
    out = []
    for key, rs in sorted(groups.items()):
        item = dict(zip(group_cols, key))
        item["runs"] = len(rs)
        # calculate average phase metrics
        for col in ("success_rate_pct", "p95_ms", "throughput_ops_s", "strong_share_pct"):
            m, s = mean_sd([num(x[col]) for x in rs])
            item[col + "_mean"] = r(m)
            item[col + "_sd"] = r(s)
        out.append(item)
    show(f"{name}: per phase (mean and SD over repeats)", out,
         group_cols + ["runs", "success_rate_pct_mean", "p95_ms_mean", "throughput_ops_s_mean",
                       "strong_share_pct_mean"])
    write_csv(os.path.join(out_dir, f"summary_{name}.csv"), out)
    return out


# Compare policies  against the predefined criteria
def decision_table(rows, args, out_dir):
    rows = [x for x in rows if x["label"] == args.e3_label]
    if not rows:
        print("\nDecision table: no E3 data yet.")
        return
    policies = sorted({x["policy"] for x in rows})
    # use healthy ONE p95 as the baseline
    one_up = [num(x["p95_ms"]) for x in rows if x["policy"] == "fixed_ONE" and x["phase"] == "all_up"]
    base_p95, _ = mean_sd(one_up)
    print(f"\nDecision table (baseline healthy ONE p95 = {r(base_p95)} ms)")
    print(f"  Thresholds: C1 success >= {args.c1}% | C2 p95 <= {args.c2} x baseline | C3 strong share >= {args.c3}%")
    # evaluate the main and secondary scenarios
    scenarios = {"main (all_up + one_down)": ["all_up", "one_down"], "secondary (two_down)": ["two_down"]}
    table = []
    for scen, phases in scenarios.items():
        scen_rows = []
        for pol in policies:
            per_repeat = defaultdict(list) # group results by rep
            for x in rows:
                if x["policy"] == pol and x["phase"] in phases:
                    per_repeat[x["repeat"]].append(x)
            succ, p95s, strong, thr = [], [], [], []
            for rs in per_repeat.values():
                ok = sum(int(float(x["ok_ops"])) for x in rs)
                err = sum(int(float(x["errors"])) for x in rs)
                st = sum(int(float(x["strong_ok_ops"])) for x in rs)
                secs = sum(float(x["phase_seconds"]) for x in rs)
                succ.append(100 * ok / (ok + err) if ok + err else None)
                strong.append(100 * st / ok if ok else 0.0)
                thr.append(ok / secs if secs else None)
                ps = [num(x["p95_ms"]) for x in rs if num(x["p95_ms"]) is not None]
                p95s.append(max(ps) if ps else None) # use the worst phase p95 value
            s_m, _ = mean_sd(succ)
            p_m, _ = mean_sd(p95s)
            c_m, _ = mean_sd(strong)
            t_m, _ = mean_sd(thr)
            c1 = s_m is not None and s_m >= args.c1 # check criterion C1 (success rate)
            c2 = p_m is not None and base_p95 is not None and p_m <= args.c2 * base_p95 # check criterion C2 (latency limit)
            c3 = c_m is not None and c_m >= args.c3 # check criterion C3 (strong consistency share)
            item = {"scenario": scen, "option": pol, "success_pct": r(s_m), "worst_phase_p95_ms": r(p_m),
                    "strong_share_pct": r(c_m), "throughput_ops_s": r(t_m),
                    "C1": "PASS" if c1 else "FAIL", "C2": "PASS" if c2 else "FAIL",
                    "C3": "PASS" if c3 else "FAIL", "meets_all": "YES" if (c1 and c2 and c3) else "no"}
            scen_rows.append(item)
        table.extend(scen_rows)
        show(f"Scenario: {scen}", scen_rows,
             ["option", "success_pct", "worst_phase_p95_ms", "strong_share_pct", "throughput_ops_s",
              "C1", "C2", "C3", "meets_all"])
        eligible = [x for x in scen_rows if x["meets_all"] == "YES"]
        if eligible:
            # select the highest-throughput option that meets all criteria
            eligible.sort(key=lambda x: float(x["throughput_ops_s"] or 0), reverse=True)
            best = eligible[0]
            note = ""
            if len(eligible) > 1 and float(best["throughput_ops_s"] or 0) > 0:
                gap = 100 * (float(best["throughput_ops_s"]) - float(eligible[1]["throughput_ops_s"])) / float(best["throughput_ops_s"])
                note = f" (runner-up {eligible[1]['option']} is {gap:.1f}% lower; check the SDs before calling it a real difference)"
            print(f"  -> Recommended in this scenario: {best['option']}{note}")
        else:
            available = [x["option"] for x in scen_rows if x["C1"] == "PASS"]
            # list available options if none meet all criteria
            print(f"  -> No option meets all three criteria. Options that stay available (C1): {available or 'none'}")
    write_csv(os.path.join(out_dir, "decision_table.csv"), table)


# Create charts from the summary results
def make_figures(bench_summary, window_rows, args, fig_dir):
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    # skip figure generation if matplotlib is unavailable
    except ImportError:
        print("\nmatplotlib is not installed, so no figures were made (rebuild the client image).")
        return
    os.makedirs(fig_dir, exist_ok=True)

    # Create E1 performance charts
    rows = [x for x in bench_summary if x["label"] in ("healthy", "one_down")]
    if rows:
        fig, axes = plt.subplots(1, 2, figsize=(7.2, 3.0))
        levels = ["ONE", "QUORUM", "ALL"]
        # plot throughput and p95 latency
        for ax, (col, title, unit) in zip(axes, [("throughput_ops_s", "Throughput", "ops/s"), ("p95_ms", "p95 latency", "ms")]):
            width = 0.38
            for j, (lab, offset) in enumerate([("healthy", -width / 2), ("one_down", width / 2)]):
                xs, ys, es = [], [], []
                for i, lv in enumerate(levels):
                    match = [x for x in rows if x["label"] == lab and x["cl"] == lv]
                    if not match:
                        continue
                    m = match[0]
                    if m["status"].startswith("FAILED"):
                        # mark failed runs on the chart
                        ax.text(i + offset, 0, "failed", ha="center", va="bottom", fontsize=8, rotation=90)
                        continue
                    xs.append(i + offset)
                    ys.append(num(m[col + "_mean"]) or 0)
                    es.append(num(m[col + "_sd"]) or 0)
                ax.bar(xs, ys, width, yerr=es, capsize=2, label=lab.replace("_", " "))
            ax.set_xticks(range(len(levels)))
            ax.set_xticklabels(levels)
            ax.set_ylabel(unit)
            ax.set_title(title)
            ax.legend(fontsize=8)
        fig.tight_layout()
        fig.savefig(os.path.join(fig_dir, "fig_E1_bars.png"), dpi=200)
        plt.close(fig)
        print(f"  wrote {os.path.join(fig_dir, 'fig_E1_bars.png')}")

    # create E3 timeline charts
    wins = [x for x in window_rows if x["label"] == args.e3_label]
    if wins:
        policies = sorted({x["policy"] for x in wins})
        starts = sorted({float(x["window_start_s"]) for x in wins})
        boundaries = [] # find phase boundaries for the timeline
        seen = None
        for s in starts:
            ph = [x["phase"] for x in wins if float(x["window_start_s"]) == s][0]
            if ph != seen and seen is not None:
                boundaries.append(s)
            seen = ph
        for col, title, ylabel, fname in [("success_rate_pct", "Success rate over the failure timeline", "success rate (%)", "fig_E3_success.png"),
                                          ("strong_share_pct", "Share of operations at QUORUM or stronger", "strong share (%)", "fig_E3_strong.png"),
                                          ("p95_ms", "p95 latency over the failure timeline", "p95 (ms)", "fig_E3_p95.png")]:
            fig, ax = plt.subplots(figsize=(7.2, 3.0))
            # draw a line for each policy
            for pol in policies:
                ys = []
                for s in starts:
                    vals = [num(x[col]) for x in wins if x["policy"] == pol and float(x["window_start_s"]) == s]
                    m, _ = mean_sd(vals)
                    ys.append(m)
                ax.plot([s for s, y in zip(starts, ys) if y is not None], [y for y in ys if y is not None],
                        label=pol, linewidth=1.3)
            for b in boundaries:
                ax.axvline(b, color="grey", linestyle="--", linewidth=0.7) # mark phase changes on the chart
            ax.set_xlabel("time (s)")
            ax.set_ylabel(ylabel)
            ax.set_title(title, fontsize=9)
            ax.legend(fontsize=7)
            fig.tight_layout()
            fig.savefig(os.path.join(fig_dir, fname), dpi=200)
            plt.close(fig)
            print(f"  wrote {os.path.join(fig_dir, fname)}")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--results", default="results")
    ap.add_argument("--e3-label", default="e3")
    ap.add_argument("--c1", type=float, default=99.0, help="C1: minimum success rate (%%)")
    ap.add_argument("--c2", type=float, default=2.0, help="C2: p95 limit as a multiple of healthy ONE p95")
    ap.add_argument("--c3", type=float, default=90.0, help="C3: minimum share of ops at QUORUM or stronger (%%)")
    args = ap.parse_args() # read command-line options
    d = args.results

    bench = summarise_bench(read_csv(os.path.join(d, "bench_results.csv")), d) # analyze E1 benchmark results
    summarise_stale(read_csv(os.path.join(d, "stale_results.csv")), d) # analyze E2 stale-read results
    phases = read_csv(os.path.join(d, "timeline_phases.csv"))
    summarise_phases(phases, lambda lab: lab == args.e3_label, "E3", ["policy", "phase"], d) # analyze E3 phase results
    # analyze E4 sensitivity-test results
    summarise_phases(phases, lambda lab: lab.startswith("e4"),
                     "E4", ["label", "p_window", "p_threshold", "p_probe_every", "p_probes_needed", "phase"], d)
    decision_table(phases, args, d) # generate the decision table
    make_figures(bench, read_csv(os.path.join(d, "timeline_windows.csv")), args, os.path.join(d, "figures")) # generate figures from the results


if __name__ == "__main__":
    main()
