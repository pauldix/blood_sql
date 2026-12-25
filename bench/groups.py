#!/usr/bin/env python3
"""Times GROUP BY over many different keys, for numbers of groups and orders of the keys between which plans change.

    bench/groups.py [NAME...] --shell PATH [--against PATH] [--rival clickhouse,duckdb,datafusion] [--threads 1]
                    [--rows 4000000] [--rounds 3] [--most 1.15] [--list]

A worker decides while it reads whether it keeps one table, divides its groups or stops looking keys up. A wrong guess costs up
to twice the time, and only for some numbers of groups, which the queries of other suites may all miss. NAME is the start of a
case, like random or sorted_1000k. The keys are spread over 64 bits, one or two columns of them.

It prints the least time of each engine in ms and the peak memory of the shells in MB. Each result is compared with the right
one. With --against, the two shells run in turns, and a case that is slower than --most times the other shell is measured again
with twice the rounds. Exit status 1: a wrong result, or a case that is still slower. Files are made once, below the data
directory.
"""
import argparse, csv, io, os, subprocess, sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.dont_write_bytecode = True
if "BENCH_IN_SLOT" not in os.environ:
    os.environ["BENCH_IN_SLOT"] = "1"
    os.execv(HERE + "/../scripts/heavy.sh", ["heavy.sh", sys.executable, "-I", os.path.abspath(__file__)] + sys.argv[1:])
sys.path[:0] = [HERE, os.environ.get("BLOOD_SQL_REF", os.path.expanduser("~/blood_sql_ref")) + "/df_site"]
import engines  # noqa: E402
import numpy as np  # noqa: E402
import pyarrow as pa  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402

# Numbers of keys for a table of 4 million rows. With other --rows they stay the same.
RANDOM = [1000, 10_000, 100_000, 200_000, 300_000, 500_000, 700_000, 1_000_000, 4_000_000]
REPEAT = 6


def skewed(g, n):
    """Some keys are very frequent, and many come once."""
    return np.minimum(g.zipf(1.3, n), 3_000_000)


def late(g, n):
    """Few keys in the first half, and many new ones in the second."""
    return np.where(np.arange(n) < n // 2, g.integers(0, 40_000, n), g.integers(0, 2_000_000, n))



def runs(g, n):
    """Up to 11 rows with the same key in a row, and most keys come back later."""
    return np.repeat(g.integers(0, 200_000, n), g.integers(1, 12, n))[:n]


def runs_first(g, n):
    return np.where(np.arange(n) < n // 2, runs(g, n), g.integers(0, 200_000, n))


def runs_last(g, n):
    return np.where(np.arange(n) < n // 2, g.integers(0, 200_000, n), runs(g, n))


def runs_begin(g, n):
    """Only the first rows of each piece that a worker reads have the same key, which is what it goes by."""
    return np.where(np.arange(n) % 16384 < 1500, 7, g.integers(0, 200_000, n))


CASES = {"random_%dk" % (k // 1000): (lambda g, n, k=k: g.integers(0, k, n)) for k in RANDOM}
CASES.update({"sorted_%dk" % (k // 1000): (lambda g, n, k=k: np.arange(n) * k // n) for k in (100_000, 1_000_000)})
CASES.update({"cyclic_%dk" % (k // 1000): (lambda g, n, k=k: np.arange(n) % k) for k in (300_000, 1_500_000)})
CASES.update({f.__name__: f for f in (skewed, late, runs, runs_first, runs_last, runs_begin)})
COLUMNS = {"one": ["i"], "two": ["i", "q"]}


def spread(keys, by):
    return ((keys.astype(np.uint64) * np.uint64(by)) >> np.uint64(1)).astype(np.int64)


def make(name, rows):
    """The path of a case's file, and the right result of its query as lines of text for each number of key columns."""
    path = "%s/groups/%s_%d.parquet" % (engines.DATA, name, rows)
    g = np.random.default_rng(3)
    keys, v = np.asarray(CASES[name](g, rows)), g.integers(0, 1000, rows)
    if not os.path.exists(path):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        t = pa.table({"i": spread(keys, 0x9E3779B97F4A7C15), "q": spread(keys, 0xC2B2AE3D27D4EB4F), "v": v})
        pq.write_table(t, path + ".new", compression="none", row_group_size=1_000_000, use_dictionary=False)
        os.replace(path + ".new", path)
    different, at, count = np.unique(keys, return_inverse=True, return_counts=True)
    total = np.bincount(at.reshape(-1), weights=v).astype(np.int64)
    i, q = spread(different, 0x9E3779B97F4A7C15), spread(different, 0xC2B2AE3D27D4EB4F)
    first = np.lexsort((q, i, -count))[:5]
    right = {"one": [[str(x[r]) for x in (i, count, total)] for r in first],
             "two": [[str(x[r]) for x in (i, q, count, total)] for r in first]}
    return path, len(different), right


def query(kind):
    c = ", ".join(COLUMNS[kind])
    return "SELECT %s, count(*) AS n, sum(v) AS s FROM t GROUP BY %s ORDER BY n DESC, %s LIMIT 5" % (c, c, c)


def result(shell, setup, sql, threads):
    p = subprocess.run([shell, "--format", "csv", setup + "; " + sql], capture_output=True, text=True,
                       env=dict(os.environ, BLOOD_THREADS=str(threads)))
    if p.returncode:
        return p.stderr.strip()[-300:]
    return list(csv.reader(io.StringIO(p.stdout)))[-5:]


def measure(who, setup, sql, threads, rounds):
    """The least time and the greatest memory of each of `who`, which run in turns, or an error in place of the time."""
    ms, mb = {}, {}
    for _ in range(rounds):
        for w in who:
            engine = "blood" if os.sep in w else w
            if engine == "blood":
                engines.CLI = w
            r = engines.run(engine, [setup], sql, threads=threads, repeat=REPEAT)
            if r.error:
                sys.exit("%s: %s" % (w, r.error))
            ms[w], mb[w] = min([ms.get(w, 1e9)] + r.ms), max(mb.get(w, 0), r.peak_mb)
    return ms, mb


def main():
    a = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    a.add_argument("names", nargs="*")
    a.add_argument("--shell", default=engines.CLI)
    a.add_argument("--against")
    a.add_argument("--rival", default="")
    a.add_argument("--threads", type=int, default=1)
    a.add_argument("--rows", type=int, default=4_000_000)
    a.add_argument("--rounds", type=int, default=3)
    a.add_argument("--most", type=float, default=1.15)
    a.add_argument("--list", action="store_true")
    o = a.parse_args()
    names = [n for n in CASES if not o.names or any(n.startswith(x) for x in o.names)]
    if o.list or not names:
        print("\n".join(CASES))
        return 0 if o.list else 2
    shell, other = os.path.abspath(o.shell), o.against and os.path.abspath(o.against)
    for s in filter(None, (shell, other)):
        if not os.access(s, os.X_OK):
            sys.exit("no program at " + s)
    rivals = [r for r in o.rival.split(",") if r]
    who = ([other] if other else []) + [shell] + rivals
    # ClickHouse reads files with more threads than it is told, see engines.py.
    engines.pin, engines.plain = True, True
    print("%-14s %-4s %8s" % ("keys", "cols", "groups") + ("%9s" % "against" if other else "") + "%9s" % "shell"
          + "".join("%11s" % r for r in rivals) + ("  ratio" if other else "") + "  peak MB", flush=True)
    wrong, slow = 0, 0
    for name in names:
        path, groups, right = make(name, o.rows)
        setup = "CREATE EXTERNAL TABLE t STORED AS PARQUET LOCATION '%s'" % path
        for kind in COLUMNS:
            sql = query(kind)
            got = result(shell, setup, sql, o.threads)
            if got != right[kind]:
                wrong += 1
                print("WRONG %s %s: %s instead of %s" % (name, kind, got, right[kind]), flush=True)
            ms, mb = measure(who, setup, sql, o.threads, o.rounds)
            if other and ms[shell] > o.most * ms[other]:
                ms, mb = measure(who, setup, sql, o.threads, o.rounds * 2)
            line = "%-14s %-4s %8d" % (name, kind, groups) + "".join("%*.1f" % (9 if os.sep in w else 11, ms[w]) for w in who)
            if other:
                ratio = ms[shell] / ms[other]
                slow += ratio > o.most
                line += "  %5.2f%s" % (ratio, " SLOWER" if ratio > o.most else "")
            print(line + "  " + " / ".join("%d" % mb[w] for w in who if os.sep in w), flush=True)
    print("%d cases, %d wrong, %d slower" % (len(names) * len(COLUMNS), wrong, slow))
    return 1 if wrong or slow else 0


if __name__ == "__main__":
    sys.exit(main())
