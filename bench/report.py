#!/usr/bin/env python3
"""Sums up saved measurements by suite:  bench/report.py NAME

For each suite and number of threads: how many queries were measured in both engines, and the geometric mean of our time
divided by DataFusion's. CPU ratios leave out queries below 20 ms of CPU, which the clocks cannot tell apart. If a query
was measured more than once, the best time of each engine counts. Queries of the suite that are missing are named.
"""
import json
import math
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import engines  # noqa: E402

SUITES = ["tpch", "clickbench", "h2o_groupby", "h2o_join", "h2o_window", "micro"]


def query_names(suite):
    names = os.listdir(os.path.join(engines.HERE, "queries", suite))
    return sorted(n[:-4] for n in names if n.endswith(".sql") and n[0] != "_")


def mean(xs):
    return "%.2f" % math.exp(sum(map(math.log, xs)) / len(xs)) if xs else "-"


def main():
    if len(sys.argv) != 2 or sys.argv[1].startswith("-"):
        print(__doc__.strip())
        return 2
    path = os.path.join(engines.HERE, "results", sys.argv[1] + ".json")
    times, loads = {}, []
    with open(path) as h:
        for line in filter(str.strip, h):
            run = json.loads(line)
            loads += run["load"]
            for t in run["times"]:
                key = t["query"], t["threads"], t["engine"]
                old = times.get(key, t)
                times[key] = dict(t, ms=min(t["ms"], old["ms"]), cpu_ms=min(t["cpu_ms"], old["cpu_ms"]))
    print("| suite | threads | queries | time ratio | worst | CPU ratio | of queries |")
    print("| ----- | ------- | ------- | ---------- | ----- | --------- | ---------- |")
    missing = {}
    for suite in SUITES:
        names = ["%s/%s" % (suite, q) for q in query_names(suite)]
        for threads in sorted({k[1] for k in times}):
            ratios, cpu = {}, []
            for q in names:
                a, b = times.get((q, threads, "datafusion")), times.get((q, threads, "blood"))
                if not a or not b:
                    missing.setdefault(q, []).append(threads)
                    continue
                ratios[q] = b["ms"] / a["ms"]
                if a["cpu_ms"] >= 20 and b["cpu_ms"] > 0:
                    cpu.append(b["cpu_ms"] / a["cpu_ms"])
            if ratios:
                worst = sorted(ratios, key=ratios.get)[-3:][::-1]
                print("| %s | %d | %d of %d | %s | %s | %s | %d |" % (suite, threads, len(ratios), len(names), mean(ratios.values()),
                      ", ".join("%s %.1f" % (q.split("/")[1], ratios[q]) for q in worst), mean(cpu), len(cpu)))
    if missing:
        print("\nNot measured: " + " ".join(sorted(missing)))
    if loads:
        print("\nLoad average %.0f to %.0f." % (min(loads), max(loads)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
