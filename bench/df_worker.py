"""Runs SQL in DataFusion: python3 -I df_worker.py SITE, with a JSON request on standard input.

Request: {"setup": [SQL], "sql": SQL, "threads": N, 0 for the default, "repeat": N, "out": path or null, "memory": bytes, 0 for no limit}
Answer: {"ms": [per run], "cpu_ms": [per run], "rows": N} or {"error": text}
"""
import json
import resource
import sys
import time

sys.path.insert(0, sys.argv[1])
import datafusion  # noqa: E402
import pyarrow as pa  # noqa: E402


def cpu():
    r = resource.getrusage(resource.RUSAGE_SELF)
    return r.ru_utime + r.ru_stime


def main():
    q = json.load(sys.stdin)
    runtime = datafusion.RuntimeEnvBuilder()
    runtime = runtime.with_fair_spill_pool(q["memory"]) if q["memory"] else runtime.with_unbounded_memory_pool()
    config = datafusion.SessionConfig()
    if q["threads"]:
        config = config.with_target_partitions(q["threads"])
    ctx = datafusion.SessionContext(config, runtime)
    try:
        for s in q["setup"]:
            ctx.sql(s).collect()
        ms, cpu_ms, rows = [], [], 0
        for i in range(q["repeat"]):
            c, t = cpu(), time.perf_counter()
            df = ctx.sql(q["sql"])
            batches = df.collect()
            spent, used = time.perf_counter() - t, cpu() - c
            rows = sum(b.num_rows for b in batches)
            if i == 0 and q["out"]:
                schema = batches[0].schema if batches else df.schema()
                with pa.OSFile(q["out"], "wb") as f, pa.ipc.new_stream(f, schema) as w:
                    for b in batches:
                        w.write_batch(b)
            # Freeing the result belongs to the run, as in `blood` and DuckDB; writing it does not.
            c, t = cpu(), time.perf_counter()
            del batches, df
            ms.append((spent + time.perf_counter() - t) * 1e3)
            cpu_ms.append((used + cpu() - c) * 1e3)
        print(json.dumps({"ms": ms, "cpu_ms": cpu_ms, "rows": rows}))
    except Exception as e:  # DataFusion's errors have no common base class.
        print(json.dumps({"error": str(e)}))


main()
