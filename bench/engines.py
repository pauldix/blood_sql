"""Runs a query in one of the engines, each time in a process of its own, and measures it."""
import json
import os
import re
import resource
import shutil
import subprocess
import sys
import tempfile
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
REF = os.environ.get("BLOOD_SQL_REF", os.path.expanduser("~/blood_sql_ref"))
DATA = os.environ.get("BENCH_DATA", REF + "/bench_data")
SITE = REF + "/df_site"
DUCKDB = REF + "/duckdb_cli/duckdb"
CLICKHOUSE = REF + "/clickhouse/clickhouse"
CLI = os.environ.get("BLOOD_SQL_CLI", os.path.join(HERE, "..", "target", "bench_cli"))
TEMP = os.environ.get("BENCH_TEMP", DATA + "/tmp")


class Run:
    """What came of a query: `error`, or times in ms (wall and CPU) of each run, rows, and peak memory in MB."""

    def __init__(self, error=None, ms=(), cpu_ms=None, rows=0, peak_mb=0):
        self.error, self.ms, self.cpu_ms, self.rows, self.peak_mb = error, list(ms), cpu_ms, rows, peak_mb


def private_mb(pid):
    """Memory of a process without mapped files."""
    try:
        with open("/proc/%d/status" % pid) as f:
            return int(re.search(r"RssAnon:\s+(\d+)", f.read()).group(1)) / 1024
    except (OSError, AttributeError):
        return 0


# Whether a process gets only as many cores as it has threads. Without that, ClickHouse uses up to five cores with
# max_threads = 1, because it reads and decodes files in threads that the setting does not count. The others keep to theirs.
pin = False
cores = 1
# Whether `blood` and `clickhouse` leave out the second process that they need to tell the CPU time.
plain = False
# Seconds between two looks at the memory of a process. A look costs a little time, and what comes and goes between two is missed.
look = 0.02
# The time that the last process took from its start to its end.
wall_ms = 0.0


def spawn(cmd, stdin, env, limit_mb, seconds):
    """Runs a process: (exit status, output, errors, peak MB, CPU seconds, reason if it was stopped)."""
    if pin and cores:
        cmd = ["taskset", "-c", "0-%d" % (cores - 1)] + cmd
    global wall_ms
    began = time.perf_counter()
    p = subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                         env=dict(os.environ, **env))
    state = {"peak": 0, "why": None, "done": False}
    end = time.time() + seconds

    def watch():
        while not state["done"]:
            now = private_mb(p.pid)
            state["peak"] = max(state["peak"], now)
            if now > limit_mb or time.time() > end:
                state["why"] = "more than %d MB" % limit_mb if now > limit_mb else "more than %d s" % seconds
                p.kill()
                return
            time.sleep(look)

    before = resource.getrusage(resource.RUSAGE_CHILDREN)
    t = threading.Thread(target=watch)
    t.start()
    out, err = p.communicate(stdin)
    wall_ms = (time.perf_counter() - began) * 1e3
    state["done"] = True
    t.join()
    after = resource.getrusage(resource.RUSAGE_CHILDREN)
    cpu = after.ru_utime - before.ru_utime + after.ru_stime - before.ru_stime
    return p.returncode, out, err, state["peak"], cpu, state["why"]


def run(engine, setup, sql, threads=8, repeat=1, out=None, limit_mb=4000, seconds=100, pool_mb=2000):
    """Runs `sql` `repeat` times after the statements `setup`. The first result goes to the file `out`.

    With 0 threads, the engine gets no setting for threads and memory, and all cores."""
    global cores
    cores = threads
    os.makedirs(TEMP, exist_ok=True)
    f = {"datafusion": datafusion, "blood": blood, "duckdb": duckdb, "clickhouse": clickhouse}[engine]
    return f(setup, sql.strip().rstrip(";"), threads, repeat, out, limit_mb, seconds, pool_mb)


def datafusion(setup, sql, threads, repeat, out, limit_mb, seconds, pool_mb):
    q = {"setup": ["SET " + x for x in settings] + setup, "sql": sql, "threads": threads, "repeat": repeat, "out": out, "memory": pool_mb << 20}
    code, o, e, peak, _, why = spawn([sys.executable, "-I", HERE + "/df_worker.py", SITE], json.dumps(q).encode(),
                                     {"TOKIO_WORKER_THREADS": str(threads)} if threads else {}, limit_mb, seconds)
    if why or code:
        return Run(why or "exit status %d: %s" % (code, e.decode(errors="replace")[-500:]), peak_mb=peak)
    r = json.loads(o)
    if "error" in r:
        return Run(r["error"], peak_mb=peak)
    # The first run finds everything cold, so that the others count, as in `blood`.
    cpu = r["cpu_ms"][1:] or r["cpu_ms"]
    return Run(None, r["ms"], sum(cpu) / len(cpu), r["rows"], peak)


def blood(setup, sql, threads, repeat, out, limit_mb, seconds, pool_mb):
    r = blood_script(setup, sql, threads, repeat, out, limit_mb, seconds)
    if not r.error and repeat > 1 and not plain:
        # Only the whole process can be measured. What it needs beyond one with a single run belongs to the later runs.
        one = blood_script(setup, sql, threads, 1, None, limit_mb, seconds)
        r.cpu_ms = max(r.cpu_ms * repeat - (one.cpu_ms or 0), 0.0) / (repeat - 1)
    return r


def blood_script(setup, sql, threads, repeat, out, limit_mb, seconds):
    text = "".join(s + ";\n" for s in setup) + sql + ";\n"
    fd, script = tempfile.mkstemp(suffix=".sql", dir=TEMP)
    with os.fdopen(fd, "w") as f:
        f.write(text)
    cmd = [CLI, "--timing", "--repeat", str(repeat), "--format", "arrow" if out else "none", "--file", script]
    try:
        code, o, e, peak, cpu, why = spawn(cmd, b"", {"BLOOD_THREADS": str(threads)} if threads else {}, limit_mb, seconds)
    finally:
        os.unlink(script)
    e = e.decode(errors="replace")
    if why or code:
        why = why or "\n".join(l for l in e.splitlines() if not re.match(r"[\d.]+ ms, ", l)) or "exit status %d" % code
        return Run(("trap: " if "blood trap" in why or code < 0 else "") + why, peak_mb=peak)
    if out:
        with open(out, "wb") as f:
            f.write(o)
    lines = re.findall(r"^([\d.]+) ms, (\d+) rows", e, re.M)[-repeat:]
    return Run(None, [float(x) for x, _ in lines], cpu * 1e3 / repeat, int(lines[-1][1]), peak)


def duckdb(setup, sql, threads, repeat, out, limit_mb, seconds, pool_mb):
    # It takes 80 % of the machine's memory by default, and does not see the limit of the process.
    lines = ["set threads=%d;" % threads, "set memory_limit='%dMB';" % (pool_mb or limit_mb * 8 // 10)] if threads else []
    lines += ["set temp_directory='%s';" % TEMP]
    for s in setup:
        m = EXTERNAL.match(s.strip())
        lines.append("create view %s as select * from read_parquet(%s, binary_as_string=true);" % m.groups() if m
                     else "" if re.match(r"\s*set ", s, re.I) else s + ";")
    if out:
        lines.append("copy (%s) to '%s' (format parquet);" % (sql, out))
    lines += [".mode trash", ".timer on 6"] + ([] if out else [sql + ";"] * repeat)
    code, o, e, peak, _, why = spawn([DUCKDB, "-batch", "-bail", "-no-agent"], "\n".join(lines).encode(), {}, limit_mb, seconds)
    if why or code:
        return Run(why or e.decode(errors="replace")[-500:], peak_mb=peak)
    times = re.findall(r"real ([\d.]+) user ([\d.]+) sys ([\d.]+)", (o + e).decode(errors="replace"))
    return Run(None, [float(r) * 1e3 for r, _, _ in times],
               min([(float(u) + float(s)) * 1e3 for _, u, s in times] or [0]), 0, peak)


EXTERNAL = re.compile(r"create external table (\w+) stored as parquet location ('[^']+')", re.I)


def clickhouse(setup, sql, threads, repeat, out, limit_mb, seconds, pool_mb):
    r = clickhouse_script(setup, sql, threads, repeat, out, limit_mb, seconds)
    if not r.error and repeat > 1 and not plain:
        # As in `blood`.
        one = clickhouse_script(setup, sql, threads, 1, None, limit_mb, seconds)
        r.cpu_ms = max(r.cpu_ms * repeat - (one.cpu_ms or 0), 0.0) / (repeat - 1)
    return r


def clickhouse_script(setup, sql, threads, repeat, out, limit_mb, seconds):
    lines = []
    for s in setup:
        m = EXTERNAL.match(s.strip())
        lines.append("CREATE TABLE %s ENGINE = File(Parquet, %s)" % m.groups() if m else "" if re.match(r"\s*set datafusion", s, re.I) else s)
    lines += ["%s INTO OUTFILE '%s' TRUNCATE FORMAT Parquet" % (sql, out) if out else sql + " FORMAT Null"] * (1 if out else repeat)
    fd, script = tempfile.mkstemp(suffix=".sql", dir=TEMP)
    with os.fdopen(fd, "w") as f:
        f.write("".join(s + ";\n" for s in lines if s))
    place = tempfile.mkdtemp(dir=TEMP)
    # It takes 90 % of the machine's memory by default, and does not see the limit of the process.
    cmd = [CLICKHOUSE, "local", "--path", place, "--time", "--queries-file", script] + clickhouse_settings
    if threads:
        cmd += ["--max_threads", str(threads), "--max_memory_usage", str(limit_mb * 9 // 10 << 20)]
    try:
        code, o, e, peak, cpu, why = spawn(cmd, b"", {}, limit_mb, seconds)
    finally:
        os.unlink(script)
        shutil.rmtree(place, ignore_errors=True)
    e = e.decode(errors="replace")
    if why or code:
        return Run(why or e[-700:] or "exit status %d" % code, peak_mb=peak)
    times = re.findall(r"^(\d+\.\d+)$", e, re.M)[-repeat:]
    return Run(None, [float(x) * 1e3 for x in times], cpu * 1e3 / repeat, 0, peak)


# What SQL says about outer joins and empty groups, where ClickHouse has another default.
clickhouse_settings = ["--join_use_nulls", "1"]

# Settings for DataFusion, such as `datafusion.optimizer.enable_window_topn = true`.
settings = []


def version(engine):
    """The version of a reference engine that `bench/setup.sh` installed."""
    if engine == "datafusion":
        return next(n for n in os.listdir(SITE) if re.match(r"datafusion-[\d.]+dist-info", n))[11:-10]
    cmd = [DUCKDB, "-version"] if engine == "duckdb" else [CLICKHOUSE, "local", "--version"]
    return re.search(r"\d+(\.\d+)+", subprocess.run(cmd, capture_output=True, text=True).stdout).group(0)


def split_sql(text):
    """The statements of a text without quoted semicolons other than in strings."""
    text = re.sub(r"--[^\n]*", "", text)
    return [s.strip() for s in re.findall(r"(?:[^;']|'(?:[^']|'')*')+", text) if s.strip()]


# Suites with the queries of another one, on more data: what changes in the paths of its tables.
LARGER = {"tpch_sf10": ("tpch", "/tpch_sf1/", "/tpch_sf10/"), "clickbench_10": ("clickbench", "/hits.parquet", "/hits_10/")}


def load(suite, name, engine=None):
    """The setup statements and the SQL of a query of `bench/queries`. Where the dialect of `engine` needs another text for
    the same meaning, there is a file of the same name in the directory SUITE/ENGINE."""
    suite, old, new = LARGER.get(suite, (suite, "", ""))
    d = os.path.join(HERE, "queries", suite)
    if new == "/hits_10/" and engine in ("duckdb", "clickhouse"):
        new += "*.parquet"

    def read(file):
        own = "%s/%s/%s" % (d, engine, file)
        with open(own if engine and os.path.exists(own) else "%s/%s" % (d, file)) as f:
            return split_sql(f.read().replace(old or "{data}", new or "{data}").replace("{data}", DATA))

    parts = read(name + ".sql")
    return read("_setup.sql") + parts[:-1], parts[-1]


def rewritten(suite, name, engine):
    """Whether a query has a text of its own for this engine."""
    return os.path.exists(os.path.join(HERE, "queries", LARGER.get(suite, (suite,))[0], engine, name + ".sql"))
