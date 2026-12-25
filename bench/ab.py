#!/usr/bin/env python3
"""Compares two shells, A and B, on queries, and both with a rival if one is named.

  bench/ab.py A B QUERY... [--threads 1,8] [--rival datafusion|duckdb|clickhouse] [--rounds N] [--seconds N] [--limit MB] [--repeat N]
              [--first] [--b-env NAME=VALUE] [--engine datafusion|duckdb|clickhouse]

QUERY is SUITE, SUITE/START-OF-NAME, or a file FILE.sql whose last statement is measured; {data} in it is the directory of
the benchmark data. Each round runs a process of A and one of B right after each other, and which goes first changes. A
process runs its query 3 to 20 times, the short ones more often, or --repeat times:
with 1 the first run counts, which finds everything cold but the files. A time is the least of all rounds, a ratio the median of the
rounds: B divided by A, so below 1 B is faster. "spread" is the least and the largest ratio of a round: a difference that is
smaller than that means nothing. CPU time leaves out the start of the process and the first run.
With --first there are also the first run of each process, as the median of the rounds, and the peak of memory without files,
which a process of its own tells, so that looking at it takes no time from the others.
--b-env sets a variable of the environment for B alone, so that A and B can be the same shell. --engine compares another engine with
itself in this way, instead of A and B.
A process gets as many cores as threads. Queries that do not fit into --seconds are named at the end. Results are not compared; bench/run.py does that.
"""
import argparse
import math
import os
import statistics
import sys
import time

sys.dont_write_bytecode = True
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import engines  # noqa: E402


def queries(wanted):
    out = []
    for w in wanted:
        if w.endswith(".sql") and os.path.exists(w):
            with open(w) as f:
                parts = engines.split_sql(f.read().replace("{data}", engines.DATA))
            out.append((os.path.basename(w), None, parts[:-1], parts[-1]))
            continue
        suite, _, start = w.partition("/")
        d = os.path.join(HERE, "queries", engines.LARGER.get(suite, (suite,))[0])
        names = sorted(n[:-4] for n in os.listdir(d) if n.endswith(".sql") and n[0] != "_" and n.startswith(start)) if os.path.isdir(d) else []
        if not names:
            sys.exit("no query " + w)
        out += [("%s/%s" % (suite, n), (suite, n), *engines.load(suite, n)) for n in names]
    return out


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("a")
    ap.add_argument("b")
    ap.add_argument("query", nargs="+")
    ap.add_argument("--threads", type=lambda s: [int(x) for x in s.split(",")], default=[1, 8])
    ap.add_argument("--rival", choices=["datafusion", "duckdb", "clickhouse"])
    ap.add_argument("--rounds", type=int, default=5)
    ap.add_argument("--seconds", type=float, default=570)
    ap.add_argument("--limit", type=int, default=4000)
    ap.add_argument("--repeat", type=int)
    ap.add_argument("--first", action="store_true")
    ap.add_argument("--b-env", action="append", default=[])
    ap.add_argument("--engine", choices=["datafusion", "duckdb", "clickhouse"])
    o = ap.parse_args()
    engines.pin = True
    end, left, ratios = time.time() + o.seconds, [], {}
    who = [("blood", o.a), ("blood", o.b)] + ([(o.rival, None)] if o.rival else [])
    if o.engine:
        who[:2] = [(o.engine, None)] * 2
    env_b = dict(x.split("=", 1) for x in o.b_env)
    for path in (o.a, o.b):
        if not os.access(path, os.X_OK):
            sys.exit("cannot run " + path)

    def once(i, name, setup, sql, threads, repeat):
        engine, engines.CLI = who[i][0], who[i][1] or engines.CLI
        if name and engine != "blood":
            setup, sql = engines.load(*name, engine)
        if i == 1:
            os.environ.update(env_b)
        r = engines.run(engine, setup, sql, threads, repeat, None, o.limit, pool_mb=0)
        if o.first and not r.error:
            engines.look, engines.plain = 0.001, True
            r.peak_mb = engines.run(engine, setup, sql, threads, min(repeat, 3), None, o.limit, pool_mb=0).peak_mb
            engines.look, engines.plain = 0.02, False
        for name in env_b if i == 1 else ():
            del os.environ[name]
        return r.error or (min(r.ms), r.cpu_ms, r.ms[0], r.peak_mb)

    print("%-24s %2s %10s %10s %6s %-13s %10s %10s %6s" % ("query", "T", "A ms", "B ms", "B/A", " spread", "A cpu ms", "B cpu ms", "B/A") + ("  %10s %10s %6s %7s %7s %6s" % ("A first", "B first", "B/A", "A MB", "B MB", "B/A") if o.first else "") + ("  %s ms, B/%s" % (o.rival, o.rival) if o.rival else ""))
    for label, name, setup, sql in queries(o.query):
        for t in o.threads:
            if time.time() > end:
                left.append("%s on %d" % (label, t))
                continue
            first = once(0, name, setup, sql, t, 2)
            repeat = o.repeat if o.repeat else 3 if isinstance(first, str) else max(3, min(20, math.ceil(300 / max(first[0], 0.1))))
            rounds, error = [], None
            for k in range(o.rounds):
                if rounds and time.time() > end:
                    break
                got = [None] * len(who)
                for i in list(range(len(who)))[:: 1 if k % 2 == 0 else -1]:
                    got[i] = once(i, name, setup, sql, t, repeat)
                bad = [i for i, g in enumerate(got) if isinstance(g, str)]
                if bad:
                    error = "%s: %s" % ("AB"[bad[0]] if bad[0] < 2 else o.rival, got[bad[0]].replace("\n", " ")[:200])
                if any(i < 2 for i in bad):
                    break
                rounds.append(got)
            if not rounds:
                print("%-24s %2d %s" % (label, t, error), flush=True)
                continue
            least = lambda i, k: min(r[i][k] for r in rounds)  # noqa: E731
            each = [[max(r[1][k], 0.01) / max(r[0][k], 0.01) for r in rounds] for k in (0, 1)]
            mid = [statistics.median(x) for x in each]
            if o.first:
                more = [[statistics.median(r[i][k] for r in rounds) for i in (0, 1)] for k in (2, 3)]
                mid += [statistics.median(r[1][2] / max(r[0][2], 0.01) for r in rounds), max(more[1][1], 1) / max(more[1][0], 1)]
            ratios.setdefault(t, []).append(mid)
            line = "%-24s %2d %10.2f %10.2f %6.3f %.2f to %.2f %10.2f %10.2f %6.3f" % (label, t, least(0, 0), least(1, 0), mid[0], min(each[0]), max(each[0]), least(0, 1), least(1, 1), mid[1])
            if o.first:
                line += "  %10.2f %10.2f %6.3f %7.0f %7.0f %6.3f" % (*more[0], mid[2], *more[1], mid[3])
            if o.rival:
                line += "  " + (error if error else "%.2f, %.2f" % (least(2, 0), statistics.median(max(r[1][0], 0.01) / max(r[2][0], 0.01) for r in rounds)))
            print(line, flush=True)
    for t, rs in ratios.items():
        means = [math.exp(sum(math.log(r[k]) for r in rs) / len(rs)) for k in range(len(rs[0]))]
        print("geometric mean of B/A on %d: time %.3f, CPU %.3f, " % (t, *means[:2]) + ("first run %.3f, memory %.3f, " % tuple(means[2:]) if o.first else "") + "%d queries" % len(rs))
    if left:
        print("no time left for: " + ", ".join(left))


main()
