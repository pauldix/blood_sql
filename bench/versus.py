#!/usr/bin/env python3
"""Measures blood_sql against DataFusion, DuckDB and ClickHouse, and sums up what was measured.

  bench/versus.py run NAME SUITE[/QUERY]... [--threads 1,8] [--seconds N] [--limit MB] [--rivals A,B]
  bench/versus.py check NAME SUITE[/QUERY]...   compares the results, and measures nothing
  bench/versus.py process NAME SUITE[/QUERY]... measures whole processes, see below
  bench/versus.py first NAME SUITE[/QUERY]...   measures the first run in a process, see below
  bench/versus.py report NAME [--queries] [--publish]

`report --publish` writes each suite with 3 rounds of every query to bench/results/published/SUITE.tsv, and what is needed to read the
files to meta.json there.

`check` can run on another machine with the same data, since it takes longer than the measurement; add the lines of its file to
the other one. `run` adds to bench/results/NAME.json and stops after --seconds (default 800); repeat it until it says "complete".

- A round is one process of each engine for one query and number of threads, right after each other. The order changes from
  round to round: each engine takes each place.
- A process runs the query 3 to 10 times (twice if we need more than 2 s), and all engines equally often. The time of a round is
  the best run, and its CPU time the mean of all runs but the first. The start of the process does not count.
- A process gets as many cores as threads (see `pin` in engines.py), so that the numbers of threads mean the same.
- The number of threads `all` stands for each engine as it comes: all cores, not pinned, no setting for threads or memory.
- A query gets 3 rounds, and up to 7 while the ratio against some rival is unclear: the rounds lie more than 15 % apart, or
  on both sides of 1. Those of h2o_window get 3 in any case. A ratio is the median of the ratios of the rounds, our time divided by the rival's.
- `datafusion` runs with its defaults, `datafusion+` with the options below. Each suite counts from the better of the two.
- Every rival gets the text of the query in bench/queries. Where its dialect or its meaning differs, there is another text
  in SUITE/duckdb or SUITE/clickhouse, whose first line says why. `check` compares the results with ours.
- `process` is a second measure that does not depend on what the clock of an engine includes, such as freeing the result or
  closing files: the time of a whole process with 21 runs, minus that of one with 11, divided by 10. It is the mean of
  the later runs, so it is larger than the time of a round. 3 rounds, with the ratio as above. A process with a single run would not
  do for the smaller one: it often holds less memory at its end, which the system has to clear.
- `first` is a third one, with the clocks of the engines: the median of 5 processes that run the query once. The files are in the
  system's cache, but the engine has everything else before it: memory from the system, threads, dictionaries of its own.
- An engine that fails (an error, or more memory than --limit) is recorded as failed and not run again. If its runs together
  take more than 300 s, it gets one process with a single run instead, and only fails if that takes more than 300 s too.
"""
import argparse
import json
import math
import os
import re
import statistics
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.dont_write_bytecode = True
sys.path[:0] = [HERE, os.environ.get("BLOOD_SQL_REF", os.path.expanduser("~/blood_sql_ref")) + "/df_site"]
import engines  # noqa: E402

RESULTS = os.environ.get("BENCH_RESULTS", HERE + "/results")
SUITES = ["tpch", "clickbench", "h2o_groupby", "h2o_join", "h2o_window", "micro", "tpch_sf10", "clickbench_10"]
RIVALS = ["datafusion", "datafusion+", "duckdb", "clickhouse"]
OPTIONS = ["datafusion.optimizer.enable_window_topn = true", "datafusion.execution.parquet.pushdown_filters = true",
           "datafusion.execution.parquet.reorder_filters = true"]
# Suites whose queries are of two kinds, which one mean would mix: name, what it is, first and last query.
PARTS = {"h2o_window": [("q01 to q12", "plain windows", "q01", "q12"), ("q13 to q29", "top rows of each partition", "q13", "q29")]}
FIRST_ROUNDS = 5
ROUNDS, MORE_ROUNDS, SECONDS = 3, 7, 300
WHOLE_MB = 56000  # The limit of a process with the number of threads `all`, which only keeps the machine alive.


def names_of(suite, start=""):
    suite = engines.LARGER.get(suite, (suite,))[0]
    return sorted(n[:-4] for n in os.listdir(os.path.join(HERE, "queries", suite)) if n.endswith(".sql") and n[0] != "_" and n.startswith(start))


def execute(engine, q, threads, repeat, out=None, limit=4000, sql=None, plain=False):
    """Runs a query in an engine, with the text and the settings that belong to it."""
    base = engine.rstrip("+")
    engines.settings[:] = OPTIONS if engine.endswith("+") else []
    setup, text = engines.load(*q, base)
    engines.plain = plain
    return engines.run(base, setup, sql or text, threads, repeat, out, limit if threads else WHOLE_MB, SECONDS, pool_mb=0)


class Saved:
    def __init__(self, name):
        self.path = os.path.join(RESULTS, name + ".json")
        self.rounds, self.checks, self.about, self.processes, self.firsts = {}, {}, [], {}, {}
        if os.path.exists(self.path):
            with open(self.path) as f:
                for line in f:
                    self.add(json.loads(line))

    def add(self, r):
        if "check" in r:
            self.checks[r["query"], r["engine"]] = r
        elif "process_ms" in r:
            self.processes.setdefault((r["query"], r["threads"]), []).append(r)
        elif "first_ms" in r:
            self.firsts.setdefault((r["query"], r["threads"]), []).append(r)
        elif "ms" in r:
            self.rounds.setdefault((r["query"], r["threads"]), []).append(r)
        else:
            self.about.append(r)

    def write(self, r):
        self.add(r)
        with open(self.path, "a") as f:
            f.write(json.dumps(r) + "\n")

    def failure(self, q, t, e):
        """Why an engine has no time for a query: the last error."""
        if self.single(q, t, e):
            return None
        return next((r["errors"][e] for r in reversed(self.rounds.get((q, t), [])) if e in r["errors"]), None)

    def single(self, q, t, e):
        """Whether the time of an engine is that of a single run."""
        return any(e in r.get("single", []) for r in self.rounds.get((q, t), []))

    def ratios(self, q, t, e, what="ms"):
        """Ours divided by the rival's, for each round. Both have a floor, because rivals print whole milliseconds."""
        return [max(r[what]["blood"], 0.5) / max(r[what][e], 0.5) for r in self.rounds.get((q, t), []) if "blood" in r[what] and e in r[what]]

    def median(self, q, t, e, what="ms"):
        xs = [r[what][e] for r in self.rounds.get((q, t), []) if e in r[what]]
        return statistics.median(xs) if xs else None

    def open(self, q, t, rivals):
        """Whether the query needs another round."""
        n = len(self.rounds.get((q, t), []))
        if n < ROUNDS or n >= MORE_ROUNDS or ROUNDS < 3 or q.startswith("h2o_window/"):
            return n < ROUNDS
        for e in rivals:
            rs = self.ratios(q, t, e)
            if rs and (max(rs) > 1.15 * min(rs) or min(rs) < 1 < max(rs)):
                return True
        return False


def check(q, rivals, threads, limit):
    """Compares the result of each rival with ours, which is the reference of the comparison."""
    import results_cmp
    files = []

    def result(engine, sql=None):
        path = "%s/%d_%d.%s" % (engines.TEMP, os.getpid(), len(files), "arrow" if engine in ("blood", "datafusion", "datafusion+") else "parquet")
        files.append(path)
        r = execute(engine, q, threads, 1, path, limit, sql)
        return r.error, None if r.error else results_cmp.Result(path)

    try:
        _, sql = engines.load(*q)
        error, ours = result("blood")
        for e in rivals:
            if error:
                yield e, "ours failed", error
                continue
            why, got = result(e)
            if why:
                yield e, "failed", why
                continue
            wrong, note = results_cmp.compare(ours, got, sql, lambda bare: None if e in ("duckdb", "clickhouse") else result(e, bare)[1], e in ("duckdb", "clickhouse"))
            if wrong and e in ("duckdb", "clickhouse"):
                # Their text may differ, so ours without the LIMIT has to hold their rows instead.
                wrong, note = results_cmp.compare(got, ours, sql, lambda bare: result("blood", bare)[1], True)
            yield e, "WRONG" if wrong else "ok", wrong or note
    finally:
        for f in files:
            if os.path.exists(f):
                os.unlink(f)


def run(o):
    start, s, engines.pin = time.time(), Saved(o.name), True
    os.makedirs(RESULTS, exist_ok=True)
    todo = []
    for w in o.what:
        suite, _, begin = w.partition("/")
        found = [(suite, n) for n in names_of(suite, begin)]
        if not found:
            sys.exit("no query " + w)
        todo += [q for q in found if q not in todo]
    if o.do == "check":
        for q in todo:
            if o.missing and all((("/".join(q)), e) in s.checks for e in o.rivals):
                continue
            for e, state, why in check(q, o.rivals, max(o.threads) or 16, o.limit):
                print("/".join(q), e, state, why[:200], flush=True)
                s.write({"query": "/".join(q), "engine": e, "check": state, "why": why[:1500]})
        return 0
    if o.do == "process":
        return processes(o, s, todo, start)
    if o.do == "first":
        return firsts(o, s, todo, start)
    rev = os.environ.get("BLOOD_SQL_REV") or subprocess.run(["git", "-C", HERE, "rev-parse", "--short", "HEAD"], capture_output=True, text=True).stdout.strip()
    s.write({"when": time.strftime("%Y-%m-%d %H:%M", time.gmtime()), "commit": rev, "cores": os.cpu_count(), "limit_mb": o.limit, "threads": o.threads,
             "versions": {e: engines.version(e) for e in dict.fromkeys(e.rstrip("+") for e in o.rivals)}})
    while time.time() - start < o.seconds:
        left = [(q, t) for q in todo for t in o.threads if s.open("/".join(q), t, o.rivals)]
        if not left:
            break
        # Those with the fewest rounds first, so that the rounds of one query lie apart.
        q, t = min(left, key=lambda x: len(s.rounds.get(("/".join(x[0]), x[1]), [])))
        name, began = "/".join(q), time.time()
        first = execute("blood", q, t, 2, None, o.limit)
        repeat = 3 if first.error else 2 if min(first.ms) > 2000 else max(3, min(10, math.ceil(1000 / max(min(first.ms), 0.1))))
        # The options do not belong to DataFusion as it comes.
        who = ["blood"] + [e for e in o.rivals if t or e != "datafusion+"]
        k = len(s.rounds.get((name, t), []))
        # Each engine takes each place, and runs once before and once after each other one.
        who = who[k % len(who):] + who[:k % len(who)]
        if k % 2:
            who.reverse()
        r = {"query": name, "threads": t, "repeat": repeat, "order": who, "load": round(os.getloadavg()[0], 1), "ms": {}, "cpu_ms": {}, "mb": {}, "errors": {}, "single": []}
        for e in who:
            if s.single(name, t, e):
                continue
            why = s.failure(name, t, e)
            x = None if why else execute(e, q, t, repeat, None, o.limit)
            why = why or x.error or (None if x.ms else "no time")
            if why == "more than %d s" % SECONDS:
                x = execute(e, q, t, 1, None, o.limit)
                why = x.error and x.error + " for a single run"
                r["single"] += [] if why else [e]
            if why:
                r["errors"][e] = why[-500:]
                continue
            r["ms"][e], r["cpu_ms"][e], r["mb"][e] = round(min(x.ms), 3), round(x.cpu_ms, 3), round(x.peak_mb)
        r["took_s"] = round(time.time() - began, 1)
        s.write(r)
    left = sum(s.open("/".join(q), t, o.rivals) for q in todo for t in o.threads)
    print("%d queries still need rounds, repeat the command" % left if left else "complete")
    return 3 if left else 0


def processes(o, s, todo, start):
    """Measures the difference between processes with 21 runs and with 11."""
    left = [("/".join(q), q, t, k) for k in range(ROUNDS) for q in todo for t in o.threads]
    left = [x for x in left if len(s.processes.get((x[0], x[2]), [])) <= x[3]]
    while left and time.time() - start < o.seconds:
        name, q, t, k = left.pop(0)
        who = ["blood"] + [e for e in o.rivals if t or e != "datafusion+"]
        who = who[k % len(who):] + who[:k % len(who)]
        r = {"query": name, "threads": t, "process_ms": {}, "clock_ms": {}, "errors": {}}
        for e in who:
            wall, x = [], None
            for repeat in (11, 21):
                x = execute(e, q, t, repeat, None, o.limit, plain=True)
                wall.append(engines.wall_ms)
                if x.error:
                    break
            if x.error:
                r["errors"][e] = x.error[-300:]
                continue
            r["process_ms"][e], r["clock_ms"][e] = round((wall[1] - wall[0]) / 10, 3), round(sum(x.ms[11:]) / 10, 3)
        s.write(r)
    print("%d rounds left, repeat the command" % len(left) if left else "complete")
    return 3 if left else 0


def firsts(o, s, todo, start):
    """Measures processes that run a query once."""
    left = [("/".join(q), q, t, k) for k in range(FIRST_ROUNDS) for q in todo for t in o.threads]
    left = [x for x in left if len(s.firsts.get((x[0], x[2]), [])) <= x[3]]
    while left and time.time() - start < o.seconds:
        name, q, t, k = left.pop(0)
        who = ["blood"] + [e for e in o.rivals if t or e != "datafusion+"]
        who = who[k % len(who):] + who[:k % len(who)]
        r = {"query": name, "threads": t, "first_ms": {}, "errors": {}}
        for e in who:
            x = execute(e, q, t, 1, None, o.limit)
            if x.error or not x.ms:
                r["errors"][e] = (x.error or "no time")[-300:]
            else:
                r["first_ms"][e] = round(x.ms[0], 3)
        s.write(r)
    print("%d rounds left, repeat the command" % len(left) if left else "complete")
    return 3 if left else 0


def first_ratios(s, suite, t, e):
    """What `first` found for a rival, or None: the ratio of first runs, that of the best runs of the same queries, and how
    many times as long as its best run the first run of each takes."""
    first, best, more = [], [], {"blood": [], e: []}
    for q in (suite + "/" + n for n in names_of(suite)):
        rs = [r["first_ms"] for r in s.firsts.get((q, t), []) if e in r["first_ms"] and "blood" in r["first_ms"]]
        if not rs or not s.ratios(q, t, e):
            continue
        first.append(statistics.median(max(r["blood"], 0.5) / max(r[e], 0.5) for r in rs))
        best.append(statistics.median(s.ratios(q, t, e)))
        for x in more:
            more[x].append(max(statistics.median(r[x] for r in rs), 0.5) / max(s.median(q, t, x), 0.5))
    if not first:
        return None
    return {"queries": len(first), "time ratio by clock": num(mean(first)), "time ratio of the best runs": num(mean(best)),
            "first by best run, blood": num(mean(more["blood"])), "first by best run, engine": num(mean(more[e]))}


def process_ratios(s, suite, t, e):
    """What `process` found for a rival, or None: ratios by clock and by process over the queries that have both, and what
    the clocks of both leave out."""
    clock, whole, out = [], [], {"blood": [], e: []}
    for q in (suite + "/" + n for n in names_of(suite)):
        rs = [r for r in s.processes.get((q, t), []) if e in r["process_ms"] and "blood" in r["process_ms"]]
        if not rs or not s.ratios(q, t, e):
            continue
        clock.append(statistics.median(s.ratios(q, t, e)))
        whole.append(statistics.median(max(r["process_ms"]["blood"], 0.5) / max(r["process_ms"][e], 0.5) for r in rs))
        for x in out:
            out[x].append(statistics.median(r["process_ms"][x] - r["clock_ms"][x] for r in rs))
    if not clock:
        return None
    return {"queries": len(clock), "time ratio by clock": num(mean(clock)), "time ratio by process": num(mean(whole)),
            "outside the clock, ms, blood": num(statistics.median(out["blood"])), "outside the clock, ms, engine": num(statistics.median(out[e]))}


def report_firsts(s, better):
    """The ratios of first runs next to those of the best."""
    print("\nFirst runs, see `first` above. Longer: the first run divided by the best, geometric mean")
    print("| Suite | Threads | Rival | Queries | Ratio of first runs | Ratio of best runs | Longer, ours | Longer, rival |\n| ----- | ---: | ----- | ---: | ---: | ---: | ---: | ---: |")
    for suite in SUITES:
        for t in sorted({t for q, t in s.firsts if q.startswith(suite + "/")}):
            for e in RIVALS:
                r = None if suite in better and e.startswith("datafusion") and better[suite][0] != e else first_ratios(s, suite, t, e)
                if r:
                    print("| %s | %s | %s | %s |" % (suite, t or "all", e, " | ".join(map(str, r.values()))))


def report_processes(s, better):
    """The ratios of whole processes next to those of the clocks."""
    print("\nWhole processes, see `process` above. Outside: the part of a run that the clock of the engine leaves out, median over the queries")
    print("| Suite | Threads | Rival | Queries | Ratio by clock | Ratio by process | Outside, ours | Outside, rival |\n| ----- | ---: | ----- | ---: | ---: | ---: | ---: | ---: |")
    for suite in SUITES:
        for t in sorted({t for q, t in s.processes if q.startswith(suite + "/")}):
            for e in RIVALS:
                if suite in better and e.startswith("datafusion") and better[suite][0] != e:
                    continue
                r = process_ratios(s, suite, t, e)
                if r:
                    print("| %s | %s | %s | %s |" % (suite, t or "all", e, " | ".join(map(str, r.values()))))


def mean(xs):
    return math.exp(sum(map(math.log, xs)) / len(xs)) if xs else None


def num(x, digits=2):
    return "-" if x is None else "%.*f" % (digits, x)


HARDWARE = "AWS m7g.4xlarge, Graviton3, 16 vCPU, 64 GB, Ubuntu 22.04"
PUBLISHED = RESULTS + "/published"


def used_settings(e, limit):
    """The settings of an engine in words, as in engines.py. N is the number of threads."""
    n = {"blood": ["BLOOD_THREADS=N"], "duckdb": ["threads=N", "memory_limit=%dMB" % (limit * 8 // 10)],
         "clickhouse": ["max_threads=N", "max_memory_usage=%dMB" % (limit * 9 // 10)]}.get(e, ["target_partitions=N", "TOKIO_WORKER_THREADS=N"])
    always = {"datafusion+": OPTIONS, "clickhouse": ["join_use_nulls=1"], "duckdb": ["read_parquet(binary_as_string=true)"]}.get(e, [])
    return {"with N threads": n, "always": always}


def publish(s, suite, names, threads, who, counts, parts):
    """Writes the table of a suite, and its entry in meta.json."""
    os.makedirs(PUBLISHED, exist_ok=True)
    rivals = who[1:]
    with open("%s/%s.tsv" % (PUBLISHED, suite), "w") as f:
        f.write("\t".join(["query", "threads", "rounds"] + [x + " " + e for x in ("ms", "cpu_ms", "mb", "least ms", "largest ms") for e in who]
                          + [x + " " + e for x in ("ratio", "least ratio", "largest ratio", "cpu ratio", "check") for e in rivals] + ["rewritten for", "errors", "single run"]) + "\n")
        for q, t in ((q, t) for q in names for t in threads if (q, t) in s.rounds):
            ms = [[r["ms"][e] for r in s.rounds[q, t] if e in r["ms"]] for e in who]
            rs = [s.ratios(q, t, e) for e in rivals]
            row = [q, t or "all", len(s.rounds[q, t])] + [num(s.median(q, t, e, x), 0 if x == "mb" else 2) for x in ("ms", "cpu_ms", "mb") for e in who]
            row += [num(g(x) if x else None) for g in (min, max) for x in ms] + [num(g(x) if x else None, 3) for g in (statistics.median, min, max) for x in rs]
            row += [num(statistics.median(x) if (x := s.ratios(q, t, e, "cpu_ms")) else None, 3) for e in rivals]
            row += [s.checks.get((q, e), {"check": "-"})["check"] for e in rivals]
            row += [" ".join(e for e in rivals if engines.rewritten(*q.split("/"), e)) or "-", "; ".join("%s: %s" % (e, reason(w)) for e in who if (w := s.failure(q, t, e))) or "-", " ".join(e for e in who if s.single(q, t, e)) or "-"]
            f.write("\t".join(map(str, row)) + "\n")
    path, meta = PUBLISHED + "/meta.json", {"suites": {}}
    if os.path.exists(path):
        with open(path) as f:
            meta = json.load(f)
    about, rounds = s.about[-1], [r for (q, t), rs in s.rounds.items() if q in names for r in rs]
    meta["hardware"] = HARDWARE
    meta["engines"] = {
        "blood": "blood_sql, release build of the commit of the suite", "datafusion": "DataFusion with its defaults", "datafusion+": "DataFusion with the options under settings",
        "duckdb": "DuckDB, command line shell", "clickhouse": "ClickHouse, clickhouse local"}
    meta["columns"] = {
        "threads": "the setting of each engine, and the number of cores that its process gets; all: 16 cores, not pinned, no setting for threads or memory, and a limit of %d MB" % WHOLE_MB,
        "rounds": "a round is one process of each engine, right after each other, in an order that changes",
        "ms": "median over the rounds; the time of a round is the best of its 2 to 10 runs, without the start of the process",
        "least ms, largest ms": "the same for the best and the worst round", "cpu_ms": "CPU time of a run, all threads, without the first run",
        "mb": "largest memory of the process without mapped files", "ratio": "median over the rounds of the time of blood divided by the time of the engine; below 1 blood is faster",
        "process (in meta.json)": "a second measure without the clocks of the engines: the time of a process with 21 runs minus that of one with 11, divided by 10; outside the clock is what a run takes beyond the time that the engine reports, median over the queries",
        "first (in meta.json)": "the first run in a process, by the clock of the engine, median of %d processes; first by best run says how many times as long as the best run it takes" % FIRST_ROUNDS,
        "check": "whether the result is that of blood", "rewritten for": "engines that got another text with the same meaning, bench/queries/SUITE/ENGINE",
        "errors": "why an engine has no time",
        "single run": "engines whose time is that of one run, the first of its process, because several take more than %d s together" % SECONDS}
    meta["suites"][suite] = {
        "commit": about["commit"], "versions": about["versions"], "date": about["when"][:10], "threads": [t or "all" for t in threads], "limit_mb": about["limit_mb"],
        "settings": {e: used_settings(e, about["limit_mb"]) for e in who}, "queries": len(names), "rounds": len(rounds), "geometric means and counts": counts}
    if parts:
        meta["suites"][suite]["parts"] = parts
    with open(path, "w") as f:
        json.dump(meta, f, indent=1)
        f.write("\n")


def reason(why):
    """The cause of a failure in one line, without paths."""
    return re.sub(r"\S*/\S*/\S*", "PATH", " ".join(why.split()))[:200]


def report(o):
    s = Saved(o.name)
    threads = sorted({t for _, t in s.rounds}, key=lambda t: t or 1000)
    rivals = [e for e in RIVALS if any(e in r["ms"] or e in r["errors"] for rs in s.rounds.values() for r in rs)]
    label = {"datafusion": "DataFusion", "datafusion+": "DataFusion", "duckdb": "DuckDB", "clickhouse": "ClickHouse"}
    print("| Suite | Threads | Rival | Queries | Time ratio | CPU ratio | Slower in | More than 1.1 | Failed: rival, ours |")
    print("| ----- | ------: | ----- | ------: | ---------: | --------: | --------: | ------------: | ------------------- |")
    losses, better = [], {}
    for suite in SUITES:
        names = [suite + "/" + n for n in names_of(suite)]
        if not any((q, t) in s.rounds for q in names for t in threads):
            continue
        if "datafusion" in rivals and "datafusion+" in rivals:
            # The better configuration is the one in which our ratio is higher, over the queries that both can do.
            both = [(q, t) for q in names for t in threads if s.ratios(q, t, "datafusion") and s.ratios(q, t, "datafusion+")]
            a, b = (mean([statistics.median(s.ratios(q, t, e)) for q, t in both]) or 0 for e in ("datafusion", "datafusion+"))
            better[suite] = ("datafusion+" if b > a else "datafusion", a, b)
        counts, parts = [], {}
        for t in threads:
            for e in rivals:
                for part, about, first, last in PARTS.get(suite, []):
                    some = {q: statistics.median(x) for q in names if first <= q.split("/")[1] <= last and (x := s.ratios(q, t, e))}
                    if some:
                        cpu = [statistics.median(s.ratios(q, t, e, "cpu_ms")) for q in some]
                        parts.setdefault(part, {"about": about, "geometric means and counts": []})["geometric means and counts"].append(
                            {"threads": t or "all", "engine": e, "time ratio": num(mean(list(some.values()))), "cpu ratio": num(mean(cpu)), "queries": len(some),
                             "blood slower in": sum(x > 1 for x in some.values()),
                             "failed": [q.split("/")[1] for q in names if first <= q.split("/")[1] <= last and s.failure(q, t, e)]})
                rs = {q: statistics.median(x) for q in names if (x := s.ratios(q, t, e))}
                cpu = [statistics.median(x) for q in rs if min(s.median(q, t, "blood", "cpu_ms"), s.median(q, t, e, "cpu_ms")) >= 5 and (x := s.ratios(q, t, e, "cpu_ms"))]
                failed = [[q.split("/")[1] for q in names if s.failure(q, t, x)] for x in (e, "blood")]
                if not rs and not failed[0]:
                    continue
                counts.append({"threads": t or "all", "engine": e, "time ratio": num(mean(list(rs.values()))), "cpu ratio": num(mean(cpu)), "queries": len(rs),
                               "blood slower in": sum(r > 1 for r in rs.values()), "failed": failed[0], "blood failed": failed[1]})
                if all(len(s.processes.get((q, t), [])) >= 3 for q in names) and (whole := process_ratios(s, suite, t, e)):
                    counts[-1]["process"] = whole
                if all(len(s.firsts.get((q, t), [])) >= FIRST_ROUNDS for q in names) and (once := first_ratios(s, suite, t, e)):
                    counts[-1]["first"] = once
                if e.startswith("datafusion") and suite in better and better[suite][0] != e and t:
                    continue
                print("| %s | %s | %s | %d of %d | %s | %s | %d | %d | %s |" % (suite, t or "all", label[e], len(rs), len(names), num(mean(list(rs.values()))), num(mean(cpu)),
                      sum(r > 1 for r in rs.values()), sum(r > 1.1 for r in rs.values()), ", ".join(" ".join(f) or "none" for f in failed)))
                losses += [(q, t, label[e], r, s.median(q, t, "blood") - s.median(q, t, e), statistics.median(s.ratios(q, t, e, "cpu_ms"))) for q, r in rs.items() if r > 1]
        for part, x in parts.items():
            for c in x["geometric means and counts"]:
                if not c["engine"].startswith("datafusion") or suite not in better or better[suite][0] == c["engine"]:
                    print("| %s, %s (%s) | %s | %s | %d | %s | %s | %d | | %s |" % (suite, part, x["about"], c["threads"], label[c["engine"]], c["queries"],
                          c["time ratio"], c["cpu ratio"], c["blood slower in"], " ".join(c["failed"]) or "none"))
        done = {t for q, t in s.rounds if q in names}
        took = [r["took_s"] for (q, t), rs in s.rounds.items() if q in names for r in rs if "took_s" in r]
        if took:
            print("%s took %.0f minutes for %d rounds" % (suite, sum(took) / 60, len(took)), file=sys.stderr)
        if o.publish and not any(len(s.rounds.get((q, t), [])) < ROUNDS for q in names for t in done):
            publish(s, suite, names, [t for t in threads if t in done], ["blood"] + rivals, counts, parts)
    for suite, (e, a, b) in better.items():
        print("\n%s: DataFusion counts with %s; the ratio is %.2f with its defaults and %.2f with the options." % (suite, "the options" if e[-1] == "+" else "its defaults", a, b), end="")
    print("\n\nSlower than a rival: time ratio, difference in ms, CPU ratio")
    for t in threads:
        for e in dict.fromkeys(label.values()):
            xs = sorted((x for x in losses if x[1] == t and x[2] == e), key=lambda x: -x[3])
            print("- %s, %s: %s" % (t or "all", e, ", ".join("%s %.2f (%+.0f ms, %.2f)" % (q, r, d, c) for q, _, _, r, d, c in xs) or "none"))
    if s.processes:
        report_processes(s, better)
    if s.firsts:
        report_firsts(s, better)
    bad = [r for r in s.checks.values() if r["check"] != "ok"]
    print("\nResults that differ or are missing: " + ("none" if not bad else ""))
    for r in bad:
        print("- %s, %s: %s: %s" % (r["query"], r["engine"], r["check"], " ".join(r["why"].split())[:300]))
    if o.queries:
        who = ["blood"] + rivals
        print("\n| Query | Threads | Rounds | " + " | ".join(who) + " |\n| ----- | ---: | ---: |" + " ---: |" * len(who))
        for q, t in ((x + "/" + n, t) for x in SUITES for n in names_of(x) for t in threads if (x + "/" + n, t) in s.rounds):
            print("| %s | %s | %d | %s |" % (q, t or "all", len(s.rounds[q, t]), " | ".join("failed" if s.failure(q, t, e) else num(s.median(q, t, e), 1) for e in who)))
    loads = [r["load"] for rs in s.rounds.values() for r in rs]
    print("\nCommits: %s. %d rounds. Load average when they began: median %.1f, largest %.1f." % (
        " ".join(sorted({a["commit"] for a in s.about})), len(loads), statistics.median(loads), max(loads)))
    return 0


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("do", choices=["run", "check", "process", "first", "report"])
    ap.add_argument("name")
    ap.add_argument("what", nargs="*")
    ap.add_argument("--threads", type=lambda s: [0 if x == "all" else int(x) for x in s.split(",")], default=[1, 8])
    ap.add_argument("--seconds", type=float, default=800)
    ap.add_argument("--limit", type=int, default=4000)
    ap.add_argument("--rivals", type=lambda s: s.split(","), default=RIVALS)
    ap.add_argument("--queries", action="store_true")
    ap.add_argument("--missing", action="store_true", help="check: only what has not been compared")
    ap.add_argument("--publish", action="store_true")
    ap.add_argument("--rounds", type=int, default=3, help="with 1, a quick look: nothing gets more rounds")
    o = ap.parse_args()
    global ROUNDS
    ROUNDS = o.rounds
    return report(o) if o.do == "report" else run(o)


sys.exit(main())
