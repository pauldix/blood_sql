#!/usr/bin/env python3
"""Sums up saved measurements by suite:  bench/report.py NAME [--queries]

For each suite and number of threads: how many queries were measured in both engines, and the geometric means of our time
and CPU time divided by DataFusion's, by the rule in pairs.py. CPU ratios leave out queries below 5 ms of CPU. With
--queries, there is also a table of all queries. Queries that are missing are named, and so are those in which we are
slower, and those whose result is still doubtful after all pairs.
"""
import math
import os
import statistics
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import engines  # noqa: E402
import pairs  # noqa: E402

SUITES = ["tpch", "clickbench", "h2o_groupby", "h2o_join", "h2o_window", "micro"]


def query_names(suite):
    names = os.listdir(os.path.join(engines.HERE, "queries", suite))
    return sorted("%s/%s" % (suite, n[:-4]) for n in names if n.endswith(".sql") and n[0] != "_")


def mean(xs):
    return "%.2f" % math.exp(sum(map(math.log, xs)) / len(xs)) if xs else "-"


def number(x):
    return "-" if x is None else "%.1f" % x if x < 100 else "%.0f" % x


def main():
    names = [a for a in sys.argv[1:] if a != "--queries"]
    if len(names) != 1 or names[0].startswith("-"):
        print(__doc__.strip())
        return 2
    s = pairs.Saved(names[0])
    if not s.pairs:
        print("bench/results/%s.json has no pairs" % names[0])
        return 1
    threads = sorted({k[1] for k in s.pairs})
    print("| Suite | Threads | Queries | Time ratio | Worst | CPU ratio | Slower in |")
    print("| ----- | ------- | ------- | ---------- | ----- | --------- | --------- |")
    missing, doubtful, slower, wrong = [], [], [], [q for q, c in s.checks.items() if c == "WRONG"]
    for suite in SUITES:
        for t in threads:
            ratios, cpu = {}, []
            for q in query_names(suite):
                r = s.ratio(q, t)
                if r is None:
                    missing.append(q)
                    continue
                ratios[q] = r
                if r > 1:
                    slower.append((q, t, r, s.ratio(q, t, "cpu_ms")))
                if s.doubtful(q, t):
                    rs = sorted(p["ms"][1] / max(p["ms"][0], 0.1) for p in s.valid(q, t))
                    doubtful.append("%s on %d: %.2f, CPU %.2f, pairs %.2f to %.2f" % (q, t, r, s.ratio(q, t, "cpu_ms"), rs[0], rs[-1]))
                if min(s.median(q, t, "cpu_ms", i) for i in (0, 1)) >= 5:
                    cpu.append(s.ratio(q, t, "cpu_ms"))
            if ratios:
                worst = sorted(ratios, key=ratios.get)[-3:][::-1]
                print("| %s | %d | %d of %d | %s | %s | %s | %d |" % (suite, t, len(ratios), len(query_names(suite)), mean(ratios.values()),
                      ", ".join("%s %.1f" % (q.split("/")[1], ratios[q]) for q in worst), mean(cpu), sum(r > 1 for r in ratios.values())))
    if "--queries" in sys.argv:
        print("\n| Query | Pairs |" + "".join(" DataFusion %dT | blood_sql %dT | Ratio | CPU ratio |" % (t, t) for t in threads))
        print("| ----- | ----- |" + " ---: | ---: | ---: | ---: |" * len(threads))
        for q in (q for suite in SUITES for q in query_names(suite) if any(s.valid(q, t) for t in threads)):
            row = [q, "%d" % min(len(s.valid(q, t)) for t in threads)]
            for t in threads:
                row += [number(s.median(q, t, "ms", i)) for i in (0, 1)] + ["-" if x is None else "%.2f" % x for x in (s.ratio(q, t), s.ratio(q, t, "cpu_ms"))]
            print("| " + " | ".join(row) + " |")
    print("\nWrong results: %s." % (" ".join(wrong) or "none"))
    if missing:
        print("\nNot measured in both engines: " + ", ".join(sorted(set(missing))))
    if slower:
        print("\nSlower in, with the time ratio and the CPU ratio:")
        for t in threads:
            print("- %d thread%s: " % (t, "s" * (t > 1)) + (", ".join("%s %.2f / %.2f" % (q, r, c) for q, u, r, c in slower if u == t) or "none"))
    if doubtful:
        print("\nOutside the limits of pairs.py even so:\n" + "\n".join(doubtful))
    pairs_each = [len(v) for v in s.pairs.values()]
    print("\nCommits: %s. %d pairs, %d to %d for a query and number of threads. Load average when they began: median %.0f, from %.0f to %.0f." % (
        " ".join(sorted(s.commits)), sum(pairs_each), min(pairs_each), max(pairs_each), statistics.median(s.loads), min(s.loads), max(s.loads)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
