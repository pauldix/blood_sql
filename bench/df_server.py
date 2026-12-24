"""Answers batches of queries with DataFusion, for the fuzzer: python3 -I df_server.py SITE

One JSON request a line: {"setup": [SQL], "queries": [SQL], "outs": [path], "threads": N, "batch_size": N}.
One JSON answer a line: a list with null, or the text of the error, for each query. Results are Arrow streams.
A result of more than `MOST` bytes is an error: nobody wants to compare it, and it would fill memory and disk.
"""
import json
import sys

sys.path.insert(0, sys.argv[1])
import datafusion  # noqa: E402
import pyarrow as pa  # noqa: E402

MOST = 1 << 30

for line in sys.stdin:
    q = json.loads(line)
    config = datafusion.SessionConfig().with_target_partitions(q["threads"]).with_batch_size(q["batch_size"])
    ctx = datafusion.SessionContext(config, datafusion.RuntimeEnvBuilder().with_fair_spill_pool(1 << 30))
    answer = []
    for s in q["setup"]:
        ctx.sql(s).collect()
    for sql, out in zip(q["queries"], q["outs"]):
        try:
            df = ctx.sql(sql)
            batches, size = [], 0
            for b in df.execute_stream():
                batches.append(b.to_pyarrow())
                size += batches[-1].nbytes
                if size > MOST:
                    raise ValueError("too large to compare")
            schema = batches[0].schema if batches else df.schema()
            with pa.OSFile(out, "wb") as f, pa.ipc.new_stream(f, schema) as w:
                for b in batches:
                    w.write_batch(b)
            answer.append(None)
        except BaseException as e:  # A panic of the library is a BaseException.
            if isinstance(e, KeyboardInterrupt):
                raise
            answer.append(str(e) or repr(e))
    print(json.dumps(answer), flush=True)
