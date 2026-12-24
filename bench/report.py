#!/usr/bin/env python3
"""Sums up saved measurements by suite:  bench/report.py NAME [--replace NAME,...] [--or NAME] [--queries]

For each suite and number of threads: how many queries were measured in both engines, and the geometric means of our time
and CPU time divided by DataFusion's, by the rule in pairs.py. CPU ratios leave out queries below 5 ms of CPU. With
--queries, there is also a table of all queries. Queries that are missing are named, and so are those in which we are
slower, and those whose result is still doubtful after all pairs.

--replace NAMES  queries that these files have count from there, for measurements with settings that only they need
--or NAME        a second configuration of the reference: each suite counts from the file in which the reference does
                 better, by the geometric mean of the time ratios of the queries in both, over all numbers of threads
"""
import argparse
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


def mean(xs, digits=2):
    return "%.*f" % (digits, math.exp(sum(map(math.log, xs)) / len(xs))) if xs else "-"


def number(x):
    return "-" if x is None else "%.1f" % x if x < 100 else "%.0f" % x


def replace(s, other, keys):
    """Takes the pairs of these queries and thread counts from another file."""
    for k in keys:
        s.pairs[k] = other.pairs[k]
    s.commits |= other.commits
    for q in {k[0] for k in keys}:
        if s.checks.get(q) != "WRONG" and q in other.checks:
            s.checks[q] = other.checks[q]


def better(s, name):
    """Puts the suites of the file `name` in which the reference does better into `s`."""
    other = pairs.Saved(name)
    for suite in SUITES:
        both = [k for k in other.pairs if k[0].startswith(suite + "/") and s.ratio(*k) and other.ratio(*k)]
        if not both:
            continue
        a, b = (mean([x.ratio(*k) for k in both], 3) for x in (s, other))
        print("%s counts from %s: %s against %s in the other file" % ((suite, name, b, a) if float(b) > float(a) else (suite, "the first file", a, b)))
        if float(b) > float(a):
            for k in [k for k in s.pairs if k[0].startswith(suite + "/")]:
                del s.pairs[k]
            replace(s, other, [k for k in other.pairs if k[0].startswith(suite + "/")])
    print()


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("name")
    ap.add_argument("--replace", type=lambda x: x.split(","), default=[])
    ap.add_argument("--or", dest="other")
    ap.add_argument("--queries", action="store_true")
    opts = ap.parse_args()
    s = pairs.Saved(opts.name)
    if not s.pairs:
        print("bench/results/%s.json has no pairs" % opts.name)
        return 1
    for n in opts.replace:
        o = pairs.Saved(n)
        replace(s, o, [k for k in o.pairs if o.ratio(*k)])
    if opts.other:
        better(s, opts.other)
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
    if opts.queries:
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
    loads = [p["load"] for v in s.pairs.values() for p in v]
    print("\nCommits: %s. %d pairs, %d to %d for a query and number of threads. Load average when they began: median %.0f, from %.0f to %.0f." % (
        " ".join(sorted(s.commits)), sum(pairs_each), min(pairs_each), max(pairs_each), statistics.median(loads), min(loads), max(loads)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
