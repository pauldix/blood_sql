#!/usr/bin/env python3
"""Compares blood_sql with DataFusion: time, CPU, memory, and results.

  bench/run.py SUITE[/QUERY]... [options]       e.g.  bench/run.py tpch   bench/run.py micro/join clickbench/q0

A query is given by the start of its name. Suites: tpch clickbench h2o_groupby h2o_join h2o_window micro.

  --threads 1,8      thread counts
  --engines A,B      the reference first (default datafusion,blood); duckdb can take either place
  --seconds N        stop starting new runs after this time (default 55) and say what is left
  --repeat N         runs in one process (default 3); each process counts with its best run
  --no-check         do not compare results
  --check-only       compare results, and measure nothing
  --limit MB         stop a process that uses more memory than this (default 4000)
  --save NAME        add the numbers to bench/results/NAME.json, with the commit that BLOOD_SQL_REV names, else HEAD

Engines take turns, so that other work on the machine disturbs them alike. As long as time is left, all is measured
again, and the best counts. "ratio" is our time divided by DataFusion's: below 1 we are faster. CPU time suffers
less from other load than time does. Memory is what a process holds itself, without mapped files; DataFusion's
includes about 40 MB of Python.
"""
import argparse
import json
import math
import os
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
if "BENCH_IN_SLOT" not in os.environ:
    os.environ["BENCH_IN_SLOT"] = "1"
    os.execv(HERE + "/../scripts/heavy.sh", ["heavy.sh", sys.executable, "-I", os.path.abspath(__file__)] + sys.argv[1:])

sys.dont_write_bytecode = True
sys.path[:0] = [HERE, os.environ.get("BLOOD_SQL_REF", os.path.expanduser("~/blood_sql_ref")) + "/df_site"]
import engines  # noqa: E402
import results_cmp  # noqa: E402


def queries(wanted):
    out = []
    for w in wanted:
        suite, _, start = w.partition("/")
        names = sorted(f[:-4] for f in os.listdir(os.path.join(HERE, "queries", suite)) if f.endswith(".sql") and f[0] != "_")
        found = [(suite, n) for n in names if n.startswith(start)]
        if not found:
            sys.exit("no query %s" % w)
        out += [q for q in found if q not in out]
    return out


def check(pair, suite, name, opts):
    """Compares the results of two engines: (state, details)."""
    setup, sql = engines.load(suite, name)
    files = {}

    def result(engine, sql, tag):
        path = "%s/%d_%s_%s.%s" % (engines.TEMP, os.getpid(), engine, tag, "parquet" if engine == "duckdb" else "arrow")
        files[path] = 1
        r = engines.run(engine, setup, sql, max(opts.threads), 1, path, opts.limit)
        return r, (results_cmp.Result(path) if not r.error else None)

    try:
        ref, a = result(pair[0], sql, "a")
        if ref.error:
            return "no reference", ref.error
        got, b = result(pair[1], sql, "b")
        if got.error:
            return "error", got.error
        wrong, note = results_cmp.compare(b, a, sql, lambda bare: result(pair[0], bare, "all")[1], "duckdb" in pair)
        return ("WRONG", wrong) if wrong else ("ok", note)
    finally:
        for f in files:
            if os.path.exists(f):
                os.unlink(f)


def fmt(x):
    return "-" if x is None else "%.1f" % x if x < 100 else "%.0f" % x


def main():
    ap = argparse.ArgumentParser(usage=__doc__, add_help=False)
    ap.add_argument("what", nargs="+")
    ap.add_argument("--threads", type=lambda s: [int(x) for x in s.split(",")], default=[1, 8])
    ap.add_argument("--engines", type=lambda s: s.split(","), default=["datafusion", "blood"])
    ap.add_argument("--seconds", type=float, default=55)
    ap.add_argument("--repeat", type=int, default=3)
    ap.add_argument("--no-check", action="store_true")
    ap.add_argument("--check-only", action="store_true")
    ap.add_argument("--limit", type=int, default=4000)
    ap.add_argument("--save")
    opts = ap.parse_args()
    pair, start, load_before = opts.engines, time.time(), os.getloadavg()
    todo = queries(opts.what)
    best, checks, errors, left = {}, {}, {}, []

    def measure(q):
        setup, sql = engines.load(*q)
        for t in opts.threads:
            for e in pair:
                if (q, e) in errors:
                    continue
                r = engines.run(e, setup, sql, t, opts.repeat, None, opts.limit)
                if r.error:
                    errors[q, e] = r.error
                    continue
                b = best.setdefault((q, e, t), {"ms": 1e18, "cpu_ms": 1e18, "mb": 0, "runs": 0})
                b["ms"], b["cpu_ms"] = min([b["ms"]] + r.ms), min(b["cpu_ms"], r.cpu_ms)
                b["mb"], b["runs"] = max(b["mb"], r.peak_mb), b["runs"] + len(r.ms)

    for round_ in range(100):
        for q in todo:
            if time.time() - start > opts.seconds:
                if round_ == 0:
                    left.append("/".join(q))
                continue
            if round_ == 0 and not opts.no_check:
                checks[q] = check(pair, *q, opts)
            # A query that does not run has nothing to compare.
            if not opts.check_only and checks.get(q, ("ok",))[0] in ("ok", "WRONG"):
                measure(q)
        if opts.check_only or time.time() - start > opts.seconds:
            break

    head = ["query"]
    for t in opts.threads if not opts.check_only else []:
        head += ["%s %dT" % (e, t) for e in pair[:2]] + ["ratio", "cpu ratio"]
    head += ["MB " + e for e in pair] * (not opts.check_only) + ["check"]
    rows, ratios = [], {}
    for q in todo:
        if "/".join(q) in left:
            continue
        row = ["/".join(q)]
        for t in opts.threads if not opts.check_only else []:
            a, b = (best.get((q, e, t)) for e in pair)
            row += [fmt(a and a["ms"]), fmt(b and b["ms"])]
            if a and b:
                r = tuple(max(b[k], 0.1) / max(a[k], 0.1) for k in ("ms", "cpu_ms"))
                ratios.setdefault(t, []).append(r)
                row += ["%.2f" % r[0], "%.2f" % r[1]]
            else:
                row += ["-", "-"]
        if not opts.check_only:
            row += [fmt(max([best[q, e, t]["mb"] for t in opts.threads if (q, e, t) in best] or [0])) for e in pair]
        state = checks.get(q, ("", ""))
        row.append(state[0] + (" (%s)" % state[1][:60] if state[0] == "ok" and state[1] else ""))
        rows.append(row)
    if ratios:
        row = ["geometric mean"]
        for t in opts.threads:
            rs = ratios.get(t, [])
            row += ["", ""] + ["%.2f" % math.exp(sum(math.log(r[k]) for r in rs) / len(rs)) if rs else "-" for k in (0, 1)]
        rows.append(row + [""] * (len(head) - len(row)))
    width = [max(len(r[i]) for r in rows + [head]) for i in range(len(head))]
    for r in [head, ["-" * w for w in width]] + rows:
        print("| " + " | ".join(c.ljust(w) if i in (0, len(head) - 1) else c.rjust(w) for i, (c, w) in enumerate(zip(r, width))) + " |")
    for q, (state, why) in checks.items():
        if state != "ok":
            print("%s: %s: %s" % ("/".join(q), state, why[:1500]))
    for (q, e), why in errors.items():
        if checks.get(q, ("ok",))[0] == "ok":
            print("%s: %s: %s" % ("/".join(q), e, why[:500]))
    if left:
        print("not run, for lack of time: " + " ".join(left))
    load_after = os.getloadavg()
    print("load average %.0f before, %.0f after, on %d cores; %.0f s" % (load_before[0], load_after[0], os.cpu_count(), time.time() - start))
    if opts.save:
        save(opts, pair, best, checks, load_before, load_after)
    sys.exit(1 if any(s == "WRONG" for s, _ in checks.values()) else 0)


def save(opts, pair, best, checks, load_before, load_after):
    """Adds a record to a JSON file of one record per line."""
    rev = os.environ.get("BLOOD_SQL_REV") or subprocess.run(["git", "-C", HERE, "rev-parse", "--short", "HEAD"], capture_output=True, text=True).stdout.strip()
    rec = {"when": time.strftime("%Y-%m-%d %H:%M", time.gmtime()), "commit": rev, "engines": pair, "cores": os.cpu_count(),
           "load": [round(load_before[0], 1), round(load_after[0], 1)],
           "times": [{"query": "/".join(q), "engine": e, "threads": t, "ms": round(b["ms"], 2), "cpu_ms": round(b["cpu_ms"], 1),
                      "mb": round(b["mb"]), "runs": b["runs"]} for (q, e, t), b in best.items()],
           "checks": {"/".join(q): s for q, (s, _) in checks.items()}}
    os.makedirs(HERE + "/results", exist_ok=True)
    with open("%s/results/%s.json" % (HERE, opts.save), "a") as f:
        f.write(json.dumps(rec) + "\n")


main()
