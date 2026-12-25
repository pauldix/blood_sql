#!/usr/bin/env python3
"""Compares count(DISTINCT x) of whole numbers with DataFusion, on random Parquet files.

    bench/distinct.py --shell target/bsql [--seed N] [--seconds N] [--most ROWS] [--work DIR]

x has any type of whole numbers, dates, times, timestamps or small decimals. Its values are close or far apart, different or
repeated, or change their kind on the way. 0, -1 and the least and greatest value of the type come early, late, or in one
row group only; nulls are none, some or all. Each query runs on 1, 4 and 8 threads and once with little memory. Exit
status 1: a difference.
"""
import argparse, json, os, random, subprocess, sys, tempfile, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.dont_write_bytecode = True
sys.path[:0] = [os.environ.get("BLOOD_SQL_REF", os.path.expanduser("~/blood_sql_ref")) + "/df_site"]
import datafusion  # noqa: E402
import numpy as np  # noqa: E402
import pyarrow as pa  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402

DAY_MS, DAY_NS = 86400000, 86400000000000
# The type, its integers, and the least and greatest value if they are not those of the integers.
TYPES = [(pa.int8(), "int8"), (pa.int16(), "int16"), (pa.int32(), "int32"), (pa.int64(), "int64"), (pa.uint8(), "uint8"),
         (pa.uint16(), "uint16"), (pa.uint32(), "uint32"), (pa.uint64(), "uint64"), (pa.date32(), "int32"),
         (pa.time32("ms"), "int32", 0, DAY_MS - 1), (pa.time64("ns"), "int64", 0, DAY_NS - 1), (pa.timestamp("ms"), "int64"),
         (pa.timestamp("us"), "int64"), (pa.timestamp("ns"), "int64"), (pa.timestamp("us", "UTC"), "int64"),
         (pa.decimal128(9, 2), "int64", 1 - 10**9, 10**9 - 1), (pa.decimal128(18, 3), "int64", 1 - 10**18, 10**18 - 1)]
WIDE = [t for t in TYPES if t[1] in ("int32", "int64", "uint32", "uint64")]
SIZES = [0, 1, 2, 300, 20000, 90000, 200000, 400000, 700000]


def values(r, g, n, lo, hi):
    """`n` numbers between `lo` and `hi`, as Python would add them: in 64 bits, wrapped into the range."""
    span = hi - lo + 1

    def kind():
        few = max(1, n // r.choice([1, 1, 2, 7, 100, 5000]))
        way = r.choice(["close", "far", "turns", "down", "far_turns", "sorted", "steps", "runs", "far_apart"])
        base = r.choice([0, 0, lo, hi - min(few, span - 1), r.randrange(lo, hi + 1)])
        if way == "close":
            return base, g.integers(0, few * 2, n, dtype=np.uint64)
        if way == "far":
            return lo, g.integers(0, span - 1, n, dtype=np.uint64, endpoint=True)
        if way == "turns":
            return base, np.arange(n, dtype=np.uint64) % np.uint64(few)
        if way == "down":
            return hi, np.uint64(0) - np.arange(n, dtype=np.uint64)
        if way == "far_turns":
            return lo, g.integers(0, span - 1, few, dtype=np.uint64, endpoint=True)[np.arange(n) % few]
        if way == "runs":
            # Each value several times in a row, and perhaps again later.
            each = r.choice([2, 5, 300])
            return lo, np.repeat(g.integers(0, span - 1, n // each + 1, dtype=np.uint64, endpoint=True), each)[:n]
        if way == "far_apart":
            # All different at first, and then all of them again.
            return lo, g.integers(0, span - 1, n // 2 + 1, dtype=np.uint64, endpoint=True)[np.arange(n) % (n // 2 + 1)]
        if way == "sorted":
            return lo, np.sort(g.integers(0, span - 1, n, dtype=np.uint64, endpoint=True))
        return base, np.arange(n, dtype=np.uint64) * np.uint64(r.choice([3, 64, 1000, 1000003]))

    def made():
        base, x = kind()
        x = (np.uint64(base % 2**64) + x) - np.uint64(lo % 2**64)
        return x if span == 2**64 else x % np.uint64(span)

    x = made()
    if n > 1 and r.random() < 0.4:
        at = r.randrange(n)
        x = np.concatenate([x[:at], made()[at:]])
    return x + np.uint64(lo % 2**64)


def table(r, g, n, group):
    kind = r.choice(TYPES if r.random() < 0.5 else WIDE)
    ints = np.dtype(kind[1])
    lo, hi = kind[2:] or (int(np.iinfo(ints).min), int(np.iinfo(ints).max))
    x = values(r, g, n, lo, hi)
    for v in {0, -1, lo, hi, 1, 63, 64}:
        if n == 0 or v < lo or v > hi or r.random() < 0.4:
            continue
        # The first rows, the last ones, somewhere, or a few in one row group.
        at = r.choice([r.randrange(min(n, 50)), n - 1 - r.randrange(min(n, 50)), r.randrange(n)])
        x[at:at + r.choice([1, 1, min(group, 20)])] = np.uint64(v % 2**64)
    x = x.astype(ints)
    p = r.choice([0, 0, 0, 0.001, 0.3, 1])
    nulls = g.random(n) < p if p else None
    if nulls is not None and p < 1 and n and r.random() < 0.3:
        nulls[:r.randrange(n)] = True
    if pa.types.is_decimal(kind[0]):
        wide = np.zeros((n, 2), dtype="int64")
        wide[:, 0], wide[:, 1] = x, x >> 63
        valid = None if nulls is None else pa.py_buffer(np.packbits(~nulls, bitorder="little").tobytes())
        column = pa.Array.from_buffers(kind[0], n, [valid, pa.py_buffer(wide.tobytes())])
    else:
        column = pa.array(x, type=pa.from_numpy_dtype(ints), mask=nulls).view(kind[0])
    # Sometimes groups in a row, as values are.
    other = pa.array(np.repeat(g.integers(-300, 300, n), r.choice([1, 1, 40]))[:n], type=pa.int64())
    return kind[0], pa.table({"id": pa.array(np.arange(n)), "x": column, "y": other})


def queries(r, n):
    where = r.choice(["", "", "", " WHERE id %% 3 <> 1", " WHERE id > %d" % (n // 2), " WHERE y > 0", " WHERE id < 0", " WHERE x IS NOT NULL"]).replace("%%", "%")
    by = r.choice(["y % 5", "y", "y * 1000 + id % 1000"])
    return ["SELECT count(DISTINCT x) AS a FROM t" + where, "SELECT count(DISTINCT x) AS a FROM t",
            "SELECT count(*) AS a, count(x) AS b FROM (SELECT x FROM t%s GROUP BY x) s" % where,
            "SELECT count(DISTINCT x) AS a, count(DISTINCT y) AS b, count(DISTINCT id) FILTER (WHERE y < 7) AS c, count(x) AS d FROM t" + where,
            "SELECT sum(a) AS a, max(a) AS b FROM (SELECT y %% 5 AS k, count(DISTINCT x) AS a FROM t%s GROUP BY y %% 5) s" % where,
            # Beside another function the values of each group are counted by the function itself.
            "SELECT sum(a) AS a, max(a) AS b, sum(c) AS c FROM (SELECT %s AS k, count(DISTINCT x) AS a, count(*) AS c FROM t%s GROUP BY %s) s" % (by, where, by)]


def ours(o, path, sqls, threads, little):
    text = "CREATE EXTERNAL TABLE t STORED AS PARQUET LOCATION '%s';\n" % path
    if little:
        text += "SET datafusion.runtime.memory_limit = '%s';\nSET datafusion.runtime.temp_directory = '%s';\nSET blood_sql.check_memory = true;\n" % (little, o.work)
    out = subprocess.run([o.shell, "--format", "json"], input=text + "".join(q + ";\n" for q in sqls), capture_output=True, text=True,
                         env=dict(os.environ, BLOOD_THREADS=str(threads)))
    rows = [json.loads(x) for x in out.stdout.splitlines() if x.startswith('{"a"')]
    return rows if len(rows) == len(sqls) else out.stderr.strip()[-300:] or "%d results" % len(rows)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--shell", required=True)
    ap.add_argument("--work", help="a directory for the files")
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--seconds", type=float, default=50)
    ap.add_argument("--most", type=int, default=10**9, help="rows of a file; builds with weakened hashes need the square of it")
    o = ap.parse_args()
    o.shell = os.path.abspath(o.shell)
    o.work = os.path.abspath(o.work or tempfile.mkdtemp())
    os.makedirs(o.work, exist_ok=True)
    end, cases, runs, bad, refused = time.time() + o.seconds, 0, 0, 0, 0
    while time.time() < end:
        seed = o.seed * 100000 + cases
        cases += 1
        r, g = random.Random(seed), np.random.default_rng(seed)
        n, group = r.choice([s for s in SIZES if s <= o.most]), r.choice([3000, 20000, 100000, 1000000])
        kind, t = table(r, g, n, group)
        path = os.path.join(o.work, "distinct%d.parquet" % seed)
        pq.write_table(t, path, row_group_size=group, use_dictionary=r.random() < 0.5, data_page_size=r.choice([2000, 100000, 1 << 20]))
        sqls = queries(r, n)
        cx = datafusion.SessionContext()
        cx.register_parquet("t", path)
        want = [cx.sql(q).to_pylist()[0] for q in sqls]
        wrong = False
        for threads, little in ((1, None), (4, None), (8, None), (r.choice([1, 8]), r.choice(["3M", "10M"]))):
            got = ours(o, path, sqls, threads, little)
            if little and isinstance(got, str) and "exhausted" in got:
                refused += 1
                continue
            runs += 1
            for q, a, b in zip(sqls, want, got if isinstance(got, list) else [got] * len(sqls)):
                if a != b:
                    wrong = True
                    print("seed %d, %s, %d rows, %d threads%s: %s\n    %s instead of %s" % (seed, kind, n, threads, ", " + little if little else "", q, b, a))
        bad += wrong
        if not wrong:
            os.remove(path)
    print("%d files, %d runs of 6 queries, %d refused with little memory, %d files with differences" % (cases, runs, refused, bad))
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
