#!/usr/bin/env python3
"""Compares blood_sql with DataFusion: time, CPU, memory, and results.

  bench/run.py SUITE[/QUERY]... [options]       e.g.  bench/run.py tpch   bench/run.py micro/join clickbench/q0

A query is given by the start of its name. Suites: tpch clickbench h2o_groupby h2o_join h2o_window micro.

  --threads 1,8      thread counts
  --engines A,B      the reference first (default datafusion,blood); duckdb and clickhouse can take either place
  --seconds N        stop starting new pairs after this time (default 55) and say what is left
  --repeat N         runs in one process (default 3)
  --no-check         do not compare results
  --check-only       compare results, and measure nothing
  --limit MB         stop a process that uses more memory than this (default 4000)
  --pool MB          the memory pool of DataFusion's operators; default 0: only the limit of the process counts.
                     DuckDB gets 2000 then
  --set "KEY = VALUE"  a setting for DataFusion, such as "datafusion.optimizer.enable_window_topn = true"
  --save NAME        add the numbers to bench/results/NAME.json, with the commit that BLOOD_SQL_REV names, else HEAD.
                     What the file already has counts, so repeat the same command until it says "complete".

Both engines run right after each other, and which goes first changes. Such a pair gives one ratio, and a query's ratio
is the median of its pairs: 3, or 7 if the result looks doubtful (the rule is in pairs.py). "ratio" is our time divided
by DataFusion's: below 1 we are faster. CPU time suffers less from other load than time does; neither includes the start
of the program. Memory is what a process holds itself, without mapped files; DataFusion's includes about 40 MB of Python.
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
import pairs  # noqa: E402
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
    _, sql = engines.load(suite, name)
    files = {}

    def result(engine, bare, tag):
        setup, own = engines.load(suite, name, engine)
        path = "%s/%d_%s_%s.%s" % (engines.TEMP, os.getpid(), engine, tag, "parquet" if engine in ("duckdb", "clickhouse") else "arrow")
        files[path] = 1
        r = engines.run(engine, setup, bare or own, max(opts.threads), 1, path, opts.limit, pool_mb=opts.pool)
        return r, (results_cmp.Result(path) if not r.error else None)

    try:
        ref, a = result(pair[0], None, "a")
        if ref.error:
            return "no reference", ref.error
        got, b = result(pair[1], None, "b")
        if got.error:
            return "error", got.error
        wrong, note = results_cmp.compare(b, a, sql, lambda bare: result(pair[0], bare, "all")[1], bool({"duckdb", "clickhouse"} & set(pair)))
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
    ap.add_argument("--pool", type=int, default=0)
    ap.add_argument("--save")
    ap.add_argument("--set", action="append", default=[])
    opts = ap.parse_args()
    engines.settings[:] = opts.set
    both, start, load_before = opts.engines, time.time(), os.getloadavg()
    todo = queries(opts.what)
    old, new = pairs.Saved(opts.save), []
    checks, errors = {}, {}

    def measure(q):
        name = "/".join(q)
        for t in opts.threads:
            before = len(old.pairs.get((name, t), []))
            p = {"query": name, "threads": t, "load": round(os.getloadavg()[0], 1), "ms": [None, None], "cpu_ms": [None, None], "mb": [None, None]}
            for i in (0, 1) if before % 2 == 0 else (1, 0):
                r = engines.run(both[i], *engines.load(*q, both[i]), t, opts.repeat, None, opts.limit, pool_mb=opts.pool)
                if r.error:
                    errors[name, both[i]] = r.error
                    continue
                p["ms"][i], p["cpu_ms"][i], p["mb"][i] = round(min(r.ms), 2), round(r.cpu_ms, 2), round(r.peak_mb)
            old.pairs.setdefault((name, t), []).append(p)
            new.append(p)

    # The queries with the fewest pairs come first, so that the pairs of one lie apart.
    given_up = {q for q in todo if old.checks.get("/".join(q)) in ("no reference", "error")}
    while time.time() - start < opts.seconds:
        open_ = [q for q in todo if q not in given_up and ("/".join(q) not in checks if opts.check_only else old.missing("/".join(q), opts.threads))]
        if not open_:
            break
        q = min(open_, key=lambda q: len(old.pairs.get(("/".join(q), opts.threads[0]), [])))
        name = "/".join(q)
        if not opts.no_check and name not in checks and old.checks.get(name) != "ok":
            checks[name] = check(both, *q, opts)
        if not opts.check_only:
            # A query that does not run has nothing to compare.
            if checks.get(name, ("ok",))[0] in ("ok", "WRONG"):
                measure(q)
            else:
                given_up.add(q)

    head = ["query"]
    for t in opts.threads if not opts.check_only else []:
        head += ["%s %dT" % (e, t) for e in both] + ["ratio", "cpu ratio"]
    head += ["MB " + e for e in both] * (not opts.check_only) + ["pairs"] * (not opts.check_only) + ["check"]
    rows, ratios = [], {}
    for q in todo:
        name = "/".join(q)
        if name not in checks and not any(old.pairs.get((name, t)) for t in opts.threads):
            continue
        row = [name]
        for t in opts.threads if not opts.check_only else []:
            r = old.ratio(name, t), old.ratio(name, t, "cpu_ms")
            row += [fmt(old.median(name, t, "ms", i)) for i in (0, 1)] + ["-" if x is None else "%.2f" % x for x in r]
            if r[0]:
                ratios.setdefault(t, []).append(r)
        if not opts.check_only:
            row += [fmt(max([old.median(name, t, "mb", i) or 0 for t in opts.threads])) for i in (0, 1)]
            row.append(str(min(len(old.pairs.get((name, t), [])) for t in opts.threads)))
        state = checks.get(name, (old.checks.get(name, ""), ""))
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
    for name, (state, why) in checks.items():
        if state != "ok":
            print("%s: %s: %s" % (name, state, why[:1500]))
    for (name, e), why in errors.items():
        print("%s: %s: %s" % (name, e, why[:500]))
    if not opts.check_only:
        left = [(n, old.missing(n, opts.threads)) for n in map("/".join, (q for q in todo if q not in given_up))]
        left = ["%s (%d)" % x for x in left if x[1]]
        print("pairs still needed, repeat the command: " + " ".join(left) if left else "complete")
    load_after = os.getloadavg()
    print("load average %.0f before, %.0f after, on %d cores; %.0f s" % (load_before[0], load_after[0], os.cpu_count(), time.time() - start))
    if opts.save and (new or checks):
        save(opts, both, new, checks, errors)
    sys.exit(1 if any(s == "WRONG" for s, _ in checks.values()) else 0)


def save(opts, both, new, checks, errors):
    """Adds a record to a JSON file of one record per line."""
    rev = os.environ.get("BLOOD_SQL_REV") or subprocess.run(["git", "-C", HERE, "rev-parse", "--short", "HEAD"], capture_output=True, text=True).stdout.strip()
    rec = {"when": time.strftime("%Y-%m-%d %H:%M", time.gmtime()), "commit": rev, "engines": both, "settings": opts.set, "pool_mb": opts.pool, "cores": os.cpu_count(), "pairs": new,
           "checks": {name: s for name, (s, _) in checks.items()},
           "errors": [{"query": n, "engine": e, "why": w[:300]} for (n, e), w in errors.items()]
           + [{"query": n, "engine": both[s != "no reference"], "why": w[:300]} for n, (s, w) in checks.items() if s != "ok"]}
    os.makedirs(HERE + "/results", exist_ok=True)
    with open(pairs.path(opts.save), "a") as f:
        f.write(json.dumps(rec) + "\n")


main()
