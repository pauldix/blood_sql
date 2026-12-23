#!/usr/bin/env python3
"""Times pyarrow and DuckDB decoding each column of a Parquet file, for docs/parquet.md.

  python3 -I scripts/parquet_bench_ref.py SITE DUCKDB THREADS FILE [REPEAT]

DuckDB is timed on an aggregate that has to decode the column (a sum, a filtered count, or the longest text) and does
little else. Best of REPEAT runs, in ms.
"""
import re
import subprocess
import sys
import time

sys.path.insert(0, sys.argv[1])
import pyarrow as pa  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402

duck, threads, path = sys.argv[2], int(sys.argv[3]), sys.argv[4]
repeat = int(sys.argv[5]) if len(sys.argv) > 5 else 3
pa.set_cpu_count(threads)


def arrow_ms(cols):
    best = 1e18
    for _ in range(repeat):
        t = time.perf_counter()
        f = pq.ParquetFile(path, memory_map=True)
        if len(cols) == 1 and threads > 1:
            # pyarrow only runs columns in parallel, so give it the row groups on threads.
            from concurrent.futures import ThreadPoolExecutor
            with ThreadPoolExecutor(threads) as ex:
                list(ex.map(lambda g: pq.ParquetFile(path, memory_map=True).read_row_group(g, columns=cols, use_threads=False), range(f.num_row_groups)))
        else:
            for g in range(f.num_row_groups):
                f.read_row_group(g, columns=cols, use_threads=threads > 1)
        best = min(best, time.perf_counter() - t)
    return best * 1e3


schema = pq.read_schema(path)


def agg(c):
    t = schema.field(c).type
    if pa.types.is_string(t) or pa.types.is_string_view(t):
        return "max(strlen(%s))" % c
    if pa.types.is_date(t):
        return "count(*) filter (where %s > date '1995-06-01')" % c
    return "sum(%s)" % c


def duck_ms(cols):
    q = "select %s from '%s';" % (", ".join(agg(c) for c in cols), path)
    sql = "set threads=%d; .timer on\n" % threads + (q + "\n") * repeat
    sql = sql.replace("; .timer", ";\n.timer")
    r = subprocess.run([duck, "-csv"], input=sql, capture_output=True, text=True)
    times = [float(x) for x in re.findall(r"real ([0-9.]+)", r.stdout + r.stderr)]
    return min(times) * 1e3 if times else float("nan")


print("column|pyarrow ms|duckdb ms")
for cols in [[c] for c in schema.names] + [schema.names]:
    print("%s|%.1f|%.1f" % (cols[0] if len(cols) == 1 else "all", arrow_ms(cols), duck_ms(cols)))
