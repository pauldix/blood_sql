#!/usr/bin/env python3
"""Checks that no aggregate is slower on many threads than on one.

    bench/scaling.py --shell target/bsql [--threads 8] [--runs 4] [--slack 1.1] [AGGREGATE]...

Groupings of a million rows: into 100 equal groups, and with 90 % of the rows in one group beside 100 or 100,000 small ones,
where a worker that has the large group alone keeps the others waiting. The times are the best of so many runs in one
process. Exit status 1 if a time on many threads is more than `slack` times that on one. On a busy machine, repeat what fails.
"""
import argparse, os, sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.dont_write_bytecode = True
sys.path[:0] = [HERE, os.environ.get("BLOOD_SQL_REF", os.path.expanduser("~/blood_sql_ref")) + "/df_site"]
import engines  # noqa: E402

ROWS = 1_000_000
SHAPES = {"equal": (100, 0.0), "large": (100, 0.9), "large, many": (100_000, 0.9)}
# `avg(x)` keeps the plan from making two groupings of a DISTINCT that is alone or beside a count or sum.
AGGREGATES = {
    "count": "count(*)", "avg": "avg(x)", "min_text": "min(t)",
    "count_distinct": "count(DISTINCT v), avg(x)", "count_distinct_text": "count(DISTINCT t), avg(x)", "sum_distinct": "sum(DISTINCT v), avg(x)",
    "count_distinct_alone": "count(DISTINCT v)", "median": "median(v)", "percentile": "percentile_cont(0.9) WITHIN GROUP (ORDER BY v)",
    "array_agg": "cardinality(array_agg(v))", "array_agg_ordered": "cardinality(array_agg(v ORDER BY v))",
    "string_agg": "length(string_agg(t, ','))", "string_agg_ordered": "length(string_agg(t, ',' ORDER BY v))",
    "nth_value": "nth_value(v, 5 ORDER BY v)", "first_value": "first_value(t ORDER BY v)",
    "approx_distinct": "approx_distinct(v)", "approx_median": "approx_median(v)",
}


def table(path, small, share):
    import numpy as np
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.parquet as pq
    g = np.random.default_rng(5)
    v = g.integers(0, ROWS * 3 // 4, ROWS)
    of = np.where(g.random(ROWS) < share, 0, g.integers(1, small + 1, ROWS))
    text = pc.binary_join_element_wise("k", pc.cast(pa.array(v), pa.string()), "")
    pq.write_table(pa.table({"g": of * 7, "v": v * 9_000_000_007, "t": text, "x": g.integers(0, 100, ROWS)}), path + ".new", row_group_size=125_000)
    os.replace(path + ".new", path)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("aggregate", nargs="*")
    p.add_argument("--shell", default=engines.CLI)
    p.add_argument("--threads", type=int, default=8)
    p.add_argument("--runs", type=int, default=4)
    p.add_argument("--slack", type=float, default=1.1)
    o = p.parse_args()
    engines.CLI = o.shell
    home = engines.DATA + "/scaling"
    os.makedirs(home, exist_ok=True)
    print("%-22s%s" % ("ms on 1 and %d threads" % o.threads, "".join("%26s" % s for s in SHAPES)))
    bad = []
    for name in o.aggregate or AGGREGATES:
        cells = []
        for shape, (small, share) in SHAPES.items():
            path = "%s/%d_%d.parquet" % (home, small, share * 100)
            if not os.path.exists(path):
                table(path, small, share)
            sql = "SELECT g, %s FROM h GROUP BY g ORDER BY g LIMIT 10" % AGGREGATES[name]
            runs = [engines.run("blood", ["CREATE EXTERNAL TABLE h STORED AS PARQUET LOCATION '%s'" % path], sql, t, o.runs) for t in (1, o.threads)]
            for r in runs:
                if r.error:
                    sys.exit("%s: %s" % (name, r.error))
            one, many = (min(r.ms) for r in runs)
            slow = many > one * o.slack
            if slow:
                bad.append("%s (%s)" % (name, shape))
            cells.append("%8.1f %7.1f %5.1fx%s" % (one, many, one / many, " !!" if slow else "   "))
        print("%-22s%s" % (name, "".join("%26s" % c for c in cells)), flush=True)
    print("slower on %d threads: %s" % (o.threads, ", ".join(bad) if bad else "none"))
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
