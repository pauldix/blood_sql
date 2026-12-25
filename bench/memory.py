#!/usr/bin/env python3
"""Peak memory and time of queries under a memory limit, for docs/execution.md.

    scripts/heavy.sh python3 bench/memory.py [--threads 8] [--limits none,500M,100M] [--rounds 3] [--shell PATH] [NAME...]
    scripts/heavy.sh python3 bench/memory.py --check [--shell PATH]

`--check` needs no benchmark data: it makes a file, runs all queries under 50 MB with four threads, and fails if one takes
more than twice the limit and 20 MB for each thread, or gives another result than without a limit. Joins with many matches
must stay within that without a limit as well. It also reads several files under limits of open files, of address space and of data.

Memory is the peak of RssAnon in /proc/PID/status, sampled: what the process allocated itself, without mapped files, which
the system can drop at any time. For DataFusion, which runs inside Python, the memory before the query is subtracted.
"""
import argparse
import json
import os
import re
import resource
import shutil
import statistics
import subprocess
import sys
import time

DATA = os.path.expanduser(os.environ.get("BLOOD_SQL_BENCH_DATA", "~/blood_sql_ref/bench_data")) + "/h2o"


def tables(large, x):
    return [f"CREATE EXTERNAL TABLE {n} STORED AS PARQUET LOCATION '{p}'" for n, p in [("large", large), ("x", x)]]


TABLES = tables(DATA + "/join_large.parquet", DATA + "/join_x.parquet")
CHECK_ROWS = 6000000
CHECK_LIMIT, CHECK_THREADS, PER_THREAD = 50, 4, 20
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
# Joins whose rows have thousands of matches, about 200 million pairs. `--check` runs them without a limit too, and they may
# take no more memory then, as nobody has to keep the pairs.
SIDE = "(SELECT id2 % 2 AS k, id3 AS v FROM large WHERE id3 < 20000)"
MANY = {
    "join with many matches": ([], f"SELECT count(*), sum(a.v + b.v) FROM {SIDE} a JOIN {SIDE} b ON a.k = b.k"),
    "full join with a filter": (
        [], f"SELECT count(*), sum(a.v), sum(b.v) FROM {SIDE} a FULL JOIN {SIDE} b ON a.k = b.k AND a.v + b.v < 9000"),
    "semi join": ([], f"SELECT count(*), sum(v) FROM {SIDE} a WHERE EXISTS (SELECT 1 FROM {SIDE} b WHERE a.k = b.k)"),
    "anti join with a filter": (
        [], f"SELECT count(*), sum(v) FROM {SIDE} a WHERE NOT EXISTS (SELECT 1 FROM {SIDE} b WHERE a.k = b.k AND a.v + b.v < 9)"),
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
    lines = TABLES + ([f"SET datafusion.runtime.memory_limit = '{limit}'", "SET blood_sql.check_memory = true"] if limit != "none" else []) + setup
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


def same(a, b):
    """Sums of floats differ in the last digits, as the rows come in another order."""
    return all(x == y or abs(float(x) - float(y)) <= 1e-9 * abs(float(y)) for x, y in zip(a.split(","), b.split(",")))


def keeps_memory(shell, scratch):
    """Whether memory that a query frees serves the next one. The shell asks the C library for that, see pkg/cli/main.blood."""
    path = os.path.join(scratch, "memory_faults.sql")
    faults = []
    for times in (2, 6):
        with open(path, "w") as f:
            f.write(";\n".join(TABLES + [QUERIES["group by"][1]] * times) + ";\n")
        p = subprocess.Popen([shell, "--format", "csv", "--file", path], env=dict(os.environ, BLOOD_THREADS="1"),
                             stdout=subprocess.DEVNULL)
        _, status, used = os.wait4(p.pid, 0)
        p.returncode = status
        faults.append(used.ru_minflt)
    os.remove(path)
    each = (faults[1] - faults[0]) * os.sysconf("SC_PAGE_SIZE") / 4e6
    fine = each < 40
    print(f"{'ok  ' if fine else 'FAIL'} freed memory is used again: a repeated query takes {each:.0f} MB of new pages", flush=True)
    return fine


def limited(shell, threads, folder, sql, kind=None, limit=0, times=1):
    """The result of a query over the files of a folder, `None` if it fails, and the most maps of these files at a time."""
    p = subprocess.Popen([shell, "--format", "csv", "--repeat", str(times),
                          f"CREATE EXTERNAL TABLE t STORED AS PARQUET LOCATION '{folder}/'; {sql}"],
                         env=dict(os.environ, BLOOD_THREADS=str(threads)), stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                         text=True, preexec_fn=lambda: kind is not None and resource.setrlimit(kind, (limit, limit)))
    maps = 0
    while times > 1 and p.poll() is None:
        try:
            with open(f"/proc/{p.pid}/maps") as f:
                maps = max(maps, sum(folder in line for line in f))
        except OSError:
            pass
        time.sleep(0.0005)
    out = p.communicate()[0]
    return out if p.returncode == 0 else None, maps


def keeps_limits(shell, scratch, path, read):
    """Scans whose workers have maps of their own still run where the system allows only few files or little space.
    A shell that reads files instead of mapping them needs a descriptor for each file besides the usual three."""
    folder = os.path.abspath(os.path.join(scratch, "memory_limits"))
    shutil.rmtree(folder, ignore_errors=True)
    os.makedirs(folder)
    sql, threads, files = "SELECT count(*), sum(id3), sum(id2) FROM t", 12, 8
    for i in range(files):
        os.link(path, os.path.join(folder, f"{i}.parquet"))
    want, maps = limited(shell, threads, folder, sql, times=10)
    fine = want is not None and maps == (0 if read else files * threads)
    print(f"{'ok  ' if fine else 'FAIL'} maps of {files} files for {threads} workers: {maps}", flush=True)
    least = files + 3 if read else 4
    failed = [n for n in range(least, 24) if limited(shell, threads, folder, sql, resource.RLIMIT_NOFILE, n)[0] != want]
    print(f"{'FAIL' if failed else 'ok  '} from {least} to 23 open files" + (f": fails with {failed}" if failed else ""), flush=True)
    fine = fine and not failed
    # Below about 1250 MB it is chance whether this query runs, also if all workers share one map. A map for each worker takes
    # 3.1 GB, and only near that would too little be left for the rest, so the steps are small.
    failed = [n for n in range(1500, 5000, 50) if limited(shell, threads, folder, sql, resource.RLIMIT_AS, n << 20)[0] != want]
    print(f"{'FAIL' if failed else 'ok  '} from 1.5 to 5 GB of address space" + (f": fails with {failed} MB" if failed else ""), flush=True)
    fine = fine and not failed
    # `ulimit -d` counts memory that nobody has used yet. The padding of the heaps would take 64 MB for each thread.
    sql = "SELECT count(*), sum(n) FROM (SELECT id3 % 200000, count(*) AS n FROM t GROUP BY id3 % 200000)"
    want = limited(shell, 8, folder, sql)[0]
    failed = want is None or limited(shell, 8, folder, sql, resource.RLIMIT_DATA, 500 << 20)[0] != want
    print(f"{'FAIL' if failed else 'ok  '} 500 MB of data", flush=True)
    shutil.rmtree(folder)
    return fine and not failed


def check(shell, scratch, read):
    path = os.path.join(scratch, "memory_check.parquet")
    make = (f"COPY (SELECT (value * 7919) % {CHECK_ROWS} AS id3, value % 10007 AS id2, value * 0.5 AS v1, value * 0.25 AS v2 "
            f"FROM generate_series(1, {CHECK_ROWS})) TO '{path}' STORED AS PARQUET;")
    subprocess.run([shell, make], check=True, stdout=subprocess.DEVNULL)
    TABLES[:] = tables(path, path)
    allowed = 2 * CHECK_LIMIT + PER_THREAD * CHECK_THREADS
    bad = 0
    for name, (setup, sql) in (QUERIES | MANY).items():
        ok, _, free, want = ours(shell, CHECK_THREADS, "none", setup, sql, scratch)
        fits, _, most, got = ours(shell, CHECK_THREADS, f"{CHECK_LIMIT}M", setup, sql, scratch)
        fine = ok and most <= allowed and fits and same(got, want) and (name in QUERIES or free <= allowed)
        bad += not fine
        print(f"{'ok  ' if fine else 'FAIL'} {name}: {most:.0f} MB of {allowed} MB, without a limit {free:.0f} MB"
              + ("" if fine else f": {got} instead of {want}"), flush=True)
    bad += not keeps_memory(shell, scratch)
    bad += not keeps_limits(shell, scratch, path, read)
    os.remove(path)
    sys.exit(1 if bad else 0)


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
    a.add_argument("--check", action="store_true")
    a.add_argument("--read", action="store_true", help="the shell reads files and does not map them")
    o = a.parse_args()
    if o.check:
        check(o.shell, o.scratch, o.read)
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
