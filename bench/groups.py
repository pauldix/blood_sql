#!/usr/bin/env python3
"""Times GROUP BY over many different keys, for numbers of groups and orders of the keys between which plans change.

    bench/groups.py [NAME...] --shell PATH [--against PATH] [--rival clickhouse,duckdb,datafusion] [--threads 1]
                    [--rows 4000000] [--rounds 3] [--most 1.15] [--top K] [--list]

A worker decides while it reads whether it keeps one table, divides its groups or stops looking keys up. A wrong guess costs up
to twice the time, and only for some numbers of groups, which the queries of other suites may all miss. NAME is the start of a
case, like random or sorted_1000k. The keys are spread over 64 bits, one or two columns of them.

It prints the least time of each engine in ms and the peak memory of the shells in MB. Each result is compared with the right
one. With --against, the two shells run in turns, and a case that is slower than --most times the other shell is measured again
with twice the rounds. Exit status 1: a wrong result, or a case that is still slower. Files are made once, below the data
directory.

With --top the queries want the K groups with the most rows and nothing else, for which the engine does not form all groups, see
pkg/exec/top_counts.blood. These are the cases in which that could cost more than it saves, also with texts as keys. Without
--most, 3 % more time and 10 % more memory are an error then.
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


def same(g, n):
    return np.full(n, 7)


def twice(g, n):
    return g.permutation(n) // 2


def hot_late(g, n):
    """All different in the first tenth, and then 20 rows for each key: the first groups say nothing about the others."""
    return np.where(np.arange(n) < n // 10, np.arange(n) + n, g.integers(0, n // 20, n))


def nulls(g, n):
    """Every second key is null, and the others are different."""
    return np.where(np.arange(n) % 2 == 0, NULL, np.arange(n))


NULL = -1
CASES = {"random_%dk" % (k // 1000): (lambda g, n, k=k: g.integers(0, k, n)) for k in RANDOM}
CASES.update({"sorted_%dk" % (k // 1000): (lambda g, n, k=k: np.arange(n) * k // n) for k in (100_000, 1_000_000)})
CASES.update({"cyclic_%dk" % (k // 1000): (lambda g, n, k=k: np.arange(n) % k) for k in (300_000, 1_500_000)})
CASES.update({f.__name__: f for f in (skewed, late, runs, runs_first, runs_last, runs_begin)})
TOP = {f.__name__: f for f in (same, twice, hot_late, nulls)}
TOP.update({k: CASES[k] for k in ("random_10k", "random_100k", "random_1000k", "random_4000k", "sorted_100k", "sorted_1000k",
                                  "cyclic_300k", "skewed", "late", "runs")})
COLUMNS = {"one": ["i"], "two": ["i", "q"], "text": ["t"]}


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


def make_top(name, rows, k):
    """`make` for --top: the right result has the counts and sums of the first `k` groups, those that appear first before others."""
    path = "%s/groups/top_%s_%d.parquet" % (engines.DATA, name, rows)
    g = np.random.default_rng(3)
    keys, v = np.asarray(TOP[name](g, rows)), g.integers(0, 1000, rows)
    if not os.path.exists(path):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        null, i = keys == NULL, spread(keys, 0x9E3779B97F4A7C15)
        text = ["/a/path/%d" % x + "?and=more" * (x % 4) for x in keys.tolist()]
        t = pa.table({"i": pa.array(i, mask=null), "q": pa.array(spread(keys, 0xC2B2AE3D27D4EB4F), mask=null),
                      "t": pa.array(text, mask=null), "v": v})
        pq.write_table(t, path + ".new", compression="none", row_group_size=1_000_000, use_dictionary=False)
        os.replace(path + ".new", path)
    different, first, at, count = np.unique(keys, return_index=True, return_inverse=True, return_counts=True)
    total = np.bincount(at.reshape(-1), weights=v).astype(np.int64)
    right = [[str(count[x]), str(total[x])] for x in np.lexsort((first, -count))[:k]]
    return path, len(different), {kind: right for kind in COLUMNS}


def query(kind, k=0):
    if k:
        return "SELECT count(*) AS n, sum(v) AS s FROM t GROUP BY %s ORDER BY n DESC LIMIT %d" % (", ".join(COLUMNS[kind]), k)
    c = ", ".join(COLUMNS[kind])
    return "SELECT %s, count(*) AS n, sum(v) AS s FROM t GROUP BY %s ORDER BY n DESC, %s LIMIT 5" % (c, c, c)


def result(shell, setup, sql, threads, k):
    p = subprocess.run([shell, "--format", "csv", setup + "; " + sql], capture_output=True, text=True,
                       env=dict(os.environ, BLOOD_THREADS=str(threads)))
    if p.returncode:
        return p.stderr.strip()[-300:]
    rows = list(csv.reader(io.StringIO(p.stdout)))
    return rows[1:] if k else rows[-5:]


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
    a.add_argument("--most", type=float)
    a.add_argument("--top", type=int, default=0)
    a.add_argument("--list", action="store_true")
    o = a.parse_args()
    if o.most is None:
        o.most = 1.03 if o.top else 1.15
    cases = TOP if o.top else CASES
    names = [n for n in cases if not o.names or any(n.startswith(x) for x in o.names)]
    if o.list or not names:
        print("\n".join(cases))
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
    wrong, slow, large = 0, 0, 0
    kinds = list(COLUMNS) if o.top else ["one", "two"]
    for name in names:
        path, groups, right = make_top(name, o.rows, o.top) if o.top else make(name, o.rows)
        setup = "CREATE EXTERNAL TABLE t STORED AS PARQUET LOCATION '%s'" % path
        for kind in kinds:
            sql = query(kind, o.top)
            got = result(shell, setup, sql, o.threads, o.top)
            if got != right[kind]:
                wrong += 1
                print("WRONG %s %s: %s instead of %s" % (name, kind, str(got)[:300], str(right[kind])[:300]), flush=True)
            ms, mb = measure(who, setup, sql, o.threads, o.rounds)
            if other and ms[shell] > o.most * ms[other]:
                ms, mb = measure(who, setup, sql, o.threads, o.rounds * 2)
            line = "%-14s %-4s %8d" % (name, kind, groups) + "".join("%*.1f" % (9 if os.sep in w else 11, ms[w]) for w in who)
            if other:
                ratio = ms[shell] / ms[other]
                slow += ratio > o.most
                line += "  %5.2f%s" % (ratio, " SLOWER" if ratio > o.most else "")
                if o.top and mb[shell] > 1.1 * mb[other]:
                    large += 1
                    line += " LARGER"
            print(line + "  " + " / ".join("%d" % mb[w] for w in who if os.sep in w), flush=True)
    print("%d cases, %d wrong, %d slower%s" % (len(names) * len(kinds), wrong, slow, ", %d larger" % large if o.top else ""))
    return 1 if wrong or slow or large else 0


if __name__ == "__main__":
    sys.exit(main())
