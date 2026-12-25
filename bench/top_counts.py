#!/usr/bin/env python3
"""Checks `GROUP BY ... ORDER BY count(*) DESC LIMIT n` with random keys against answers that numpy computes.

  bench/top_counts.py --shell PATH [--seed N] [--seconds S] [--threads 1,4,8]

The engine does not form groups that cannot be among the first, see pkg/exec/top_counts.blood. So the keys here are such that
this could go wrong: frequent keys that come late, counts that are all equal, sorted keys, as many rows wanted as there are
groups. Groups with equal counts have to come in the order of their first rows on any number of threads, so an answer is only
right if its rows are the expected ones in the expected order.
"""
import argparse
import csv
import io
import os
import random
import subprocess
import sys
import tempfile
import time

sys.dont_write_bytecode = True
sys.path[:0] = [os.environ.get("BLOOD_SQL_REF", os.path.expanduser("~/blood_sql_ref")) + "/df_site"]
import numpy as np  # noqa: E402
import pyarrow as pa  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402

SHAPES = ["skewed", "skewed", "uniform", "distinct", "same", "twice", "sorted", "runs", "late", "early", "turns", "nearly", "sums"]


def keys(r, g, n, shape):
    """`n` whole numbers from 0 on."""
    many = max(1, n // r.choice([1, 2, 3, 5, 10, 50]))
    if shape == "skewed":
        return (g.zipf(r.choice([1.1, 1.3, 2.0]), n) - 1) % (n * 4)
    if shape == "uniform":
        return g.integers(0, many, n)
    if shape == "distinct":
        return g.permutation(n)
    if shape == "same":
        return np.zeros(n, dtype=np.int64)
    if shape == "twice":
        return g.permutation(n) // 2
    if shape == "sorted":
        return np.sort(g.integers(0, many, n))
    if shape == "runs":
        return g.permutation(n // 7 + 1).repeat(7)[:n]
    if shape == "turns":
        return np.arange(n) % many
    if shape == "sums":  # Three groups of rows, each with its own frequency.
        return np.where(g.random(n) < 0.02, g.integers(0, 40, n), np.where(g.random(n) < 0.3, g.integers(100, 5000, n), g.integers(5000, n * 2, n)))
    if shape == "nearly":  # All different but for one key, which comes twice.
        k = g.permutation(n)
        a, b = r.sample(range(n), 2)
        k[a] = k[b]
        return k
    at = r.randrange(n)  # Many different keys, then a few frequent ones, or the other way round.
    k = np.concatenate([g.integers(0, n * 4, at), g.integers(0, r.choice([5, 300, 40000]), n - at)])
    return k if shape == "late" else k[::-1].copy()


def column(r, k, n):
    """An arrow column with one value for each number, and a code for each row, -1 for null."""
    kind = r.choice(["int64", "int64", "int32", "wide", "text", "text", "dict", "long", "date", "dec", "float"])
    u, code = np.unique(k, return_inverse=True)
    spread = (u.astype(np.uint64) * np.uint64(0x9E3779B97F4A7C15)).astype(np.int64)
    if kind == "int64":
        values = pa.array(u)
    elif kind == "int32":
        values = pa.array(u.astype(np.int32))
    elif kind == "wide":
        values = pa.array(spread)
    elif kind == "date":
        values = pa.array((u % 2_000_000).astype(np.int32), pa.date32())
        code = np.unique(u % 2_000_000, return_inverse=True)[1][code]
    elif kind == "dec":
        values = pa.array(u).cast(pa.decimal128(20, 0))
    elif kind == "float":
        values = pa.array(u.astype(np.float64) / 4)
    else:
        tail = ", which is longer than most of the others and says so" if kind == "long" else ""
        values = pa.array(["%s%d%s" % ("" if x % 3 else "key ", x, tail) for x in u.tolist()])
    c = values.take(pa.array(np.unique(k, return_inverse=True)[1]))
    share = r.choice([0, 0, 0.0001, 0.3])
    if share:
        null = np.random.default_rng(r.randrange(2**31)).random(n) < share
        c = pa.array([None if x else i for i, x in enumerate(null.tolist())], pa.int64())
        c = values.take(pa.array(np.unique(k, return_inverse=True)[1])).take(c)
        code = np.where(null, -1, code)
    return kind, c, code


def expected(codes, keep):
    """For the rows that `keep` marks: the first row of each group and the number of its rows, in the wanted order."""
    ids = np.nonzero(keep)[0]
    if len(ids) == 0:
        return np.zeros(0, dtype=np.int64), np.zeros(0, dtype=np.int64)
    one = np.zeros(len(ids), dtype=np.int64)
    for c in codes:
        _, one = np.unique(one * (c.max() + 2) + c[ids] + 1, return_inverse=True)
    _, first, count = np.unique(one, return_index=True, return_counts=True)
    order = np.lexsort((first, -count))
    return ids[first[order]], count[order]


def run(shell, sql, threads):
    env = dict(os.environ, BLOOD_THREADS=str(threads))
    p = subprocess.run([shell, "--format", "csv", "--file", sql], capture_output=True, text=True, env=env, timeout=120)
    return p.returncode, p.stdout, p.stderr


def one_table(r, shell, dir, threads):
    n = r.choice([50000, 200000, 300000, 600000])
    g = np.random.default_rng(r.randrange(2**31))
    cols, names = {"id": pa.array(np.arange(n))}, []
    for i in range(3):
        shape = r.choice(SHAPES)
        kind, c, code = column(r, keys(r, g, n, shape), n)
        cols["k%d" % i] = c
        names.append(("k%d" % i, "%s %s" % (shape, kind), code))
    v = g.integers(-1000, 1000, n)
    cols["v"] = pa.array(v)
    # Without a null, and declared so.
    t = pa.table(cols)
    t = t.cast(pa.schema([f.with_nullable(f.name.startswith("k")) for f in t.schema]))
    path = os.path.join(dir, "t.parquet")
    pq.write_table(t, path, row_group_size=r.choice([20000, 60000, 1000000]), use_dictionary=r.random() < 0.6)
    bad, done = [], 0
    for _ in range(6):
        by = r.sample(names, r.choice([1, 1, 2, 2, 3]))
        where, keep = r.choice([("", np.ones(n, bool)), ("", np.ones(n, bool)), (" WHERE v > 0", v > 0), (" WHERE id % 10 <> 3", np.arange(n) % 10 != 3)])
        first, count = expected([b[2] for b in by], keep)
        limit, offset = r.choice([1, 10, 10, 10, 100, 700, 1000, 5000]), r.choice([0, 0, 0, 5, 300])
        if r.random() < 0.05:
            limit = len(first) + r.choice([-1, 0, 1])
        limit = max(limit, 0)
        call = r.choice(["count(*)", "count(*)", "count(1)", "count(v)"])
        more = r.sample(["sum(v)", "avg(v)", "max(id)", "min(v) FILTER (WHERE id % 2 = 0)", "count(DISTINCT v)"], r.choice([0, 0, 1, 2]))
        items = [b[0] for b in by] + ["%s AS c" % call, "min(id) AS f"] + more
        if not more and r.random() < 0.4:
            items = items[:-1]  # Only counted: the keys tell which group it is.
        r.shuffle(items)
        sql = "SELECT %s FROM t%s GROUP BY %s ORDER BY c DESC LIMIT %d%s" % (
            ", ".join(items), where, ", ".join(b[0] for b in by), limit, " OFFSET %d" % offset if offset else "")
        file = os.path.join(dir, "q.sql")
        with open(file, "w") as f:
            f.write("CREATE EXTERNAL TABLE t STORED AS PARQUET LOCATION '%s';\n%s;\n" % (path, sql))
        want = list(zip(count[offset:offset + limit].tolist(), first[offset:offset + limit].tolist()))
        answers = []
        for w in threads:
            code, out, err = run(shell, file, w)
            rows = list(csv.DictReader(io.StringIO(out)))
            done += 1
            what = None
            if code or "rror" in err:
                what = "failed: " + err[:300]
            elif "min(id) AS f" in items:
                got = [(int(x["c"]), int(x["f"])) for x in rows]
                if got != want:
                    at = next((i for i, (a, b) in enumerate(zip(got, want)) if a != b), min(len(got), len(want)))
                    what = "row %d of %d: %s instead of %s" % (at, len(want), got[at:at + 1], want[at:at + 1])
                    if sorted(a for a, _ in got) == sorted(a for a, _ in want):
                        what = "ties, " + what
            elif [int(x["c"]) for x in rows] != [a for a, _ in want]:
                what = "counts"
            answers.append(out)
            if what is None and out != answers[0]:
                what = "not the answer of %s threads" % threads[0]
            if what:
                bad.append("%d threads, %d rows, %d groups, %s: %s\n    %s" % (w, n, len(first), "; ".join(b[1] for b in by), sql, what))
    return done, bad


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--shell", required=True)
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--seconds", type=float, default=60)
    ap.add_argument("--threads", default="1,4,8")
    opts = ap.parse_args()
    threads = [int(x) for x in opts.threads.split(",")]
    since, seed, runs, wrong = time.time(), opts.seed, 0, 0
    while time.time() - since < opts.seconds:
        with tempfile.TemporaryDirectory() as dir:
            done, bad = one_table(random.Random(seed), os.path.abspath(opts.shell), dir, threads)
        runs += done
        wrong += len(bad)
        for b in bad:
            print("WRONG seed %d, %s" % (seed, b), flush=True)
        seed += 1
    print("%d runs, %d wrong, seeds %d to %d" % (runs, wrong, opts.seed, seed - 1))
    sys.exit(1 if wrong else 0)


if __name__ == "__main__":
    main()
