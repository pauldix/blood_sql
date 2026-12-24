#!/usr/bin/env python3
"""Peak memory and time of queries under a memory limit, for docs/execution.md.

    scripts/heavy.sh python3 bench/memory.py [--threads 8] [--limits none,500M,100M] [--rounds 3] [--shell PATH] [NAME...]

Memory is the peak of RssAnon in /proc/PID/status, sampled: what the process allocated itself, without mapped files, which
the system can drop at any time. For DataFusion, which runs inside Python, the memory before the query is subtracted.
"""
import argparse
import json
import os
import re
import statistics
import subprocess
import sys
import time

DATA = os.path.expanduser(os.environ.get("BLOOD_SQL_BENCH_DATA", "~/blood_sql_ref/bench_data")) + "/h2o"
TABLES = [
    f"CREATE EXTERNAL TABLE large STORED AS PARQUET LOCATION '{DATA}/join_large.parquet'",
    f"CREATE EXTERNAL TABLE x STORED AS PARQUET LOCATION '{DATA}/join_x.parquet'",
    f"CREATE EXTERNAL TABLE g STORED AS PARQUET LOCATION '{DATA}/groupby.parquet'",
]
# Name, statements before the query, the query. All give one row, so that no result takes memory.
QUERIES = {
    "scan": ([], "SELECT sum(id2), sum(id3), sum(v2) FROM large"),
    "sort, running window": (
        [], "SELECT sum(r % 1000), sum(s % 1000) FROM (SELECT row_number() OVER (ORDER BY id3) AS r, "
        "sum(id2) OVER (ORDER BY id3 ROWS UNBOUNDED PRECEDING) AS s FROM large) t"),
    "window by partition": (
        [], "SELECT sum(r), count(*) FROM (SELECT row_number() OVER (PARTITION BY id2 ORDER BY id3) AS r FROM large) t"),
    "group by": ([], "SELECT count(*), sum(s) FROM (SELECT id3, sum(v2) AS s FROM large GROUP BY id3) t"),
    "group by, median": ([], "SELECT count(*), sum(m) FROM (SELECT id2, median(v2) AS m FROM large GROUP BY id2) t"),
    "hash join": ([], "SELECT count(*), sum(x.v1), sum(large.v2) FROM x JOIN large ON x.id3 = large.id3"),
    "sort-merge join": (
        ["SET datafusion.optimizer.prefer_hash_join = false"],
        "SELECT count(*), sum(x.v1), sum(large.v2) FROM x JOIN large ON x.id3 = large.id3"),
    "materialized CTE": (
        ["SET datafusion.sql_parser.dialect = 'PostgreSQL'"],
        "WITH c AS MATERIALIZED (SELECT id3, v2 FROM large) SELECT count(*), sum(a.v2) FROM "
        "(SELECT v2 FROM c WHERE id3 % 2 = 0 UNION ALL SELECT v2 FROM c WHERE id3 % 3 = 0) a"),
}
WORKER = """
import sys, time
sys.path.insert(0, sys.argv[1])
import datafusion
ctx = datafusion.SessionContext(datafusion.SessionConfig().with_target_partitions(int(sys.argv[2])))
*setup, last = sys.stdin.read().split(";\\n")
for s in setup: ctx.sql(s).collect()
print("ready", flush=True)
sys.stdin.close(); time.sleep(0.1)
t = time.perf_counter()
try: rows = [str(v) for b in ctx.sql(last).collect() for c in b.columns for v in c.to_pylist()]; print("ok", time.perf_counter() - t, *rows)
except Exception as e: print("error", time.perf_counter() - t, str(e).replace(chr(10), " ")[:200])
"""


def own(pid):
    try:
        with open(f"/proc/{pid}/status") as f:
            m = re.search(r"RssAnon:\s+(\d+) kB", f.read())
            return int(m.group(1)) / 1024 if m else 0
    except OSError:
        return 0


def watch(p, before=0.0):
    """The most memory until the process ends."""
    most = 0.0
    while p.poll() is None:
        most = max(most, own(p.pid))
        time.sleep(0.002)
    return max(0.0, most - before)


def ours(shell, threads, limit, setup, sql, scratch):
    lines = TABLES + ([f"SET datafusion.runtime.memory_limit = '{limit}'"] if limit != "none" else []) + setup
    path = os.path.join(scratch, "memory.sql")
    with open(path, "w") as f:
        f.write(";\n".join(lines + [sql]) + ";\n")
    t = time.perf_counter()
    p = subprocess.Popen([shell, "--format", "csv", "--file", path], env=dict(os.environ, BLOOD_THREADS=str(threads)),
                         stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    most = watch(p)
    out = p.stdout.read().split("\n")
    return p.returncode == 0, time.perf_counter() - t, most, out[1] if p.returncode == 0 else " ".join(out)[:200]


def theirs(site, threads, limit, setup, sql):
    lines = TABLES + ([f"SET datafusion.runtime.memory_limit = '{limit}'"] if limit != "none" else []) + setup
    p = subprocess.Popen([sys.executable, "-I", "-c", WORKER, site, str(threads)], stdin=subprocess.PIPE,
                         stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    p.stdin.write(";\n".join(lines + [sql]))
    p.stdin.close()
    p.stdout.readline()
    most = watch(p, own(p.pid))
    out = p.stdout.read().split(" ", 2)
    if len(out) < 3:
        return False, 0.0, most, "".join(out)
    return out[0] == "ok", float(out[1]), most, out[2].strip()


def main():
    a = argparse.ArgumentParser()
    a.add_argument("--threads", type=int, default=8)
    a.add_argument("--limits", default="none,500M,100M")
    a.add_argument("--rounds", type=int, default=3)
    a.add_argument("--shell", default=os.environ.get("BLOOD_SQL_CLI", "target/bsql"))
    a.add_argument("--site", default=os.path.expanduser("~/blood_sql_ref/df_site"))
    a.add_argument("--scratch", default="target")
    a.add_argument("--ours-only", action="store_true")
    a.add_argument("names", nargs="*")
    o = a.parse_args()
    print("| Query | Limit | Memory | Time | DataFusion memory | Time |\n|---|---|---|---|---|---|")
    for name, (setup, sql) in QUERIES.items():
        if o.names and name not in o.names:
            continue
        for limit in o.limits.split(","):
            cells = []
            for run in [lambda: ours(o.shell, o.threads, limit, setup, sql, o.scratch)] + (
                    [] if o.ours_only else [lambda: theirs(o.site, o.threads, limit, setup, sql)]):
                got = [run() for _ in range(o.rounds)]
                if all(g[0] for g in got):
                    cells += [f"{max(g[2] for g in got):.0f} MB", f"{statistics.median(g[1] for g in got):.2f} s"]
                else:
                    cells += ["error", next(g[3] for g in got if not g[0])[-110:]]
                print(name, limit, json.dumps(got[-1][3])[:120], file=sys.stderr, flush=True)
            print(f"| {name} | {limit} | " + " | ".join(cells) + " |", flush=True)


if __name__ == "__main__":
    main()
