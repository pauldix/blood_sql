"""Runs a query in one of the engines, each time in a process of its own, and measures it."""
import json
import os
import re
import resource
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


def spawn(cmd, stdin, env, limit_mb, seconds):
    """Runs a process: (exit status, output, errors, peak MB, CPU seconds, reason if it was stopped)."""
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
            time.sleep(0.02)

    before = resource.getrusage(resource.RUSAGE_CHILDREN)
    t = threading.Thread(target=watch)
    t.start()
    out, err = p.communicate(stdin)
    state["done"] = True
    t.join()
    after = resource.getrusage(resource.RUSAGE_CHILDREN)
    cpu = after.ru_utime - before.ru_utime + after.ru_stime - before.ru_stime
    return p.returncode, out, err, state["peak"], cpu, state["why"]


def run(engine, setup, sql, threads=8, repeat=1, out=None, limit_mb=4000, seconds=100, pool_mb=2000):
    """Runs `sql` `repeat` times after the statements `setup`. The first result goes to the file `out`."""
    os.makedirs(TEMP, exist_ok=True)
    f = {"datafusion": datafusion, "blood": blood, "duckdb": duckdb}[engine]
    return f(setup, sql.strip().rstrip(";"), threads, repeat, out, limit_mb, seconds, pool_mb)


def datafusion(setup, sql, threads, repeat, out, limit_mb, seconds, pool_mb):
    q = {"setup": ["SET " + x for x in settings] + setup, "sql": sql, "threads": threads, "repeat": repeat, "out": out, "memory": pool_mb << 20}
    code, o, e, peak, _, why = spawn([sys.executable, "-I", HERE + "/df_worker.py", SITE], json.dumps(q).encode(),
                                     {"TOKIO_WORKER_THREADS": str(threads)}, limit_mb, seconds)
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
    if not r.error and repeat > 1:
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
        code, o, e, peak, cpu, why = spawn(cmd, b"", {"BLOOD_THREADS": str(threads)}, limit_mb, seconds)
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
    lines = ["set threads=%d;" % threads, "set memory_limit='%dMB';" % (pool_mb or 2000), "set temp_directory='%s';" % TEMP]
    for s in setup:
        m = re.match(r"create external table (\w+) stored as parquet location ('[^']+')", s.strip(), re.I)
        lines.append("create view %s as select * from read_parquet(%s, binary_as_string=true);" % m.groups() if m
                     else "" if re.match(r"\s*set ", s, re.I) else s + ";")
    if out:
        lines.append("copy (%s) to '%s' (format parquet);" % (sql, out))
    lines += [".mode trash", ".timer on"] + ([] if out else [sql + ";"] * repeat)
    code, o, e, peak, _, why = spawn([DUCKDB, "-batch", "-bail"], "\n".join(lines).encode(), {"AI_AGENT": ""}, limit_mb, seconds)
    if why or code:
        return Run(why or e.decode(errors="replace")[-500:], peak_mb=peak)
    times = re.findall(r"real ([\d.]+) user ([\d.]+) sys ([\d.]+)", (o + e).decode(errors="replace"))
    return Run(None, [float(r) * 1e3 for r, _, _ in times],
               min([(float(u) + float(s)) * 1e3 for _, u, s in times] or [0]), 0, peak)


# Settings for DataFusion, such as `datafusion.optimizer.enable_window_topn = true`.
settings = []


def split_sql(text):
    """The statements of a text without quoted semicolons other than in strings."""
    text = re.sub(r"--[^\n]*", "", text)
    return [s.strip() for s in re.findall(r"(?:[^;']|'(?:[^']|'')*')+", text) if s.strip()]


def load(suite, name):
    """The setup statements and the SQL of a query of `bench/queries`."""
    d = os.path.join(HERE, "queries", suite)
    with open(d + "/_setup.sql") as f:
        setup = split_sql(f.read().replace("{data}", DATA))
    with open("%s/%s.sql" % (d, name)) as f:
        parts = split_sql(f.read())
    return setup + parts[:-1], parts[-1]
