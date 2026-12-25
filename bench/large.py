#!/usr/bin/env python3
"""Checks results on large tables against DataFusion. Some errors only show there: two of 400,000 keys share 32 bits of their
hash, a table of groups is divided among workers, a sort goes to files.

  bench/large.py [PART | PART/QUERY]... [--seed N] [--size F] [--jobs N] [--shell PATH] [--out DIR] [--list]

Each query runs in processes of its own with 1 and 8 threads, each with 1 and 8 partitions and once more with 8 partitions and
little memory, so that most write rows to files. All rows of the result are compared with DataFusion's, as a bag, and the
order as well if the query asks for one. Nearly every query puts out the number of each row it used, so rows that got the
values of others are seen. The tables are in large_tables.py, the queries in large_queries.py.

Exit status 1 if anything differs. What differs is printed with the SQL and the settings, and kept in DIR
(default bench_data/large). "Resources exhausted" is allowed with little memory, and counted.

  --size F     so many times the usual number of rows (default 1)
  --jobs N     queries at the same time (default 3)
  --shell PATH the program to test (default: BLOOD_SQL_CLI)
  --list       print the names of the queries
"""
import argparse
import collections
import concurrent.futures as futures
import json
import os
import resource
import shutil
import sys
import time
import traceback

HERE = os.path.dirname(os.path.abspath(__file__))
if "BENCH_IN_SLOT" not in os.environ:
    os.environ["BENCH_IN_SLOT"] = "1"
    os.execv(HERE + "/../scripts/heavy.sh", ["heavy.sh", sys.executable, "-I", os.path.abspath(__file__)] + sys.argv[1:])

sys.dont_write_bytecode = True
sys.path[:0] = [HERE, os.environ.get("BLOOD_SQL_REF", os.path.expanduser("~/blood_sql_ref")) + "/df_site"]
import engines  # noqa: E402
import large_queries  # noqa: E402
import large_tables  # noqa: E402
import numpy as np  # noqa: E402
import pyarrow as pa  # noqa: E402
import results_cmp  # noqa: E402

# Name, threads, partitions, whether memory is limited.
CONFIGS = [("1 thread", 1, 1, False), ("1 thread, 8 partitions", 1, 8, False), ("8 threads, 1 partition", 8, 1, False),
           ("8 threads", 8, 8, False), ("1 thread, little memory", 1, 8, True), ("8 threads, little memory", 8, 8, True)]
SECONDS, MOST_MB = 120, 8000
# Views of sorted texts count whole buffers again and again, and the size of a result is limited.
PLAIN = "SET datafusion.execution.parquet.schema_force_view_types = false"


def ours(shell, statements, threads, out):
    """Runs the statements and puts the last result into the file `out`: (error or None, whether it wrote other files)."""
    with open(out + ".sql", "w") as f:
        f.write("".join(s + ";\n" for s in statements))
    before = resource.getrusage(resource.RUSAGE_CHILDREN).ru_oublock
    code, data, err, _, _, why = engines.spawn([shell, "--format", "arrow", "-f", out + ".sql"], b"", {"BLOOD_THREADS": str(threads)}, MOST_MB, SECONDS)
    wrote = resource.getrusage(resource.RUSAGE_CHILDREN).ru_oublock - before > 100
    if why or code != 0:
        return why or err.decode(errors="replace").strip()[:2000] or "exit status %d" % code, wrote
    buf, at = pa.BufferReader(data), 0
    while buf.tell() < len(data):
        at = buf.tell()
        for _ in pa.ipc.open_stream(buf):
            pass
    with open(out, "wb") as f:
        f.write(memoryview(data)[at:])
    return None, wrote


def digest(r):
    """Equal for two results that have the same rows, floats to the last bit."""
    scales = [t.scale if pa.types.is_decimal(t) else 0 for t in r.schema.types]
    floats = [i for i, t in enumerate(r.schema.types) if results_cmp.is_float(t)]
    rows = results_cmp.Rows(r, floats, scales)
    h = rows.h
    for f in rows.f:
        h = results_cmp.mix(h + (f + 0.0).view(np.uint64))  # No negative zeros.
    return len(h), int(h.sum()), int((h * h).sum()), [results_cmp.kind(t) for t in r.schema.types]


def compare(path, ref_path, q, known):
    a, b = results_cmp.Result(path), results_cmp.Result(ref_path)
    if not q.ordered:
        if ref_path not in known:
            known[ref_path] = digest(b)
        if digest(a) == known[ref_path]:
            return None
    return results_cmp.compare(a, b, q.ref or q.sql)[0]


class Reference:
    """DataFusion in a process of its own, for one worker."""
    one = None

    @classmethod
    def run(cls, setup, sql, out):
        import fuzz
        if cls.one is None:
            cls.one = fuzz.Reference(8, 8192)
        return cls.one.run(setup, [sql], [out])[0]


def check(job):
    """Runs one query in every configuration: a dictionary for the report."""
    part, q, shell, data, temp = job
    start, base = time.time(), "%s/%s-%s" % (temp, part, q.name)
    found, notes = [], collections.Counter()
    os.makedirs(base)
    try:
        tables = large_tables.create(data)
        known = {}
        ref = base + "/ref"
        why = Reference.run([PLAIN] + tables + [s.replace("{tmp}", base) for s in q.ref_setup], (q.ref or q.sql).replace("{tmp}", base), ref)
        if why:
            return {"part": part, "name": q.name, "found": [], "notes": {"DataFusion cannot": 1}, "why": why[:300], "seconds": time.time() - start}
        rows = results_cmp.Result(ref).rows
        for name, threads, partitions, limited in CONFIGS:
            tmp = "%s/%d-%d-%d" % (base, threads, partitions, limited)
            os.makedirs(tmp + "/spill")
            settings = ["SET datafusion.execution.target_partitions = %d" % partitions] + q.settings
            if limited:
                settings += ["SET datafusion.runtime.memory_limit = '%s'" % q.memory, "SET datafusion.runtime.temp_directory = '%s/spill'" % tmp,
                             "SET blood_sql.check_memory = true"]
            fill = lambda s: s.replace("{tmp}", tmp).replace("{base}", base)  # noqa: E731
            statements = settings + tables + [fill(s) for s in q.setup] + [fill(q.sql)]
            out = tmp + "/ours"
            bad, wrote = ours(shell, statements, threads, out)
            if bad and limited and "Resources exhausted" in bad:
                notes["refused"] += 1
                continue
            notes["rows"] += 0 if bad else rows
            notes["to files"] += limited and wrote
            if not bad:
                bad = compare(out, ref, q, known)
            if not bad and os.listdir(tmp + "/spill"):
                bad = "files stay in the temporary directory"
            if not bad and q.cross and threads == partitions and not limited:
                bad = Reference.run([PLAIN] + [fill(s) for s in q.cross[0]], fill(q.cross[1]), out + ".cross") or compare(out + ".cross", ref, q, known)
                bad = bad and "DataFusion reads our file differently: " + bad
            if bad:
                found.append((name, bad, statements))
            shutil.rmtree(tmp)
        return {"part": part, "name": q.name, "found": found, "notes": dict(notes), "seconds": time.time() - start}
    except Exception:
        return {"part": part, "name": q.name, "found": [("the check itself", traceback.format_exc(), [])], "notes": {}, "seconds": time.time() - start}
    finally:
        shutil.rmtree(base, ignore_errors=True)


def main():
    a = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    a.add_argument("what", nargs="*")
    a.add_argument("--seed", type=int, default=1)
    a.add_argument("--size", type=float, default=1)
    a.add_argument("--jobs", type=int, default=3)
    a.add_argument("--shell", default=engines.CLI)
    a.add_argument("--out", default=engines.DATA + "/large")
    a.add_argument("--list", action="store_true")
    o = a.parse_args()
    todo = [(part, q) for part, qs in large_queries.PARTS.items() for q in qs
            if not o.what or any(w == part or ("%s/%s" % (part, q.name)).startswith(w) and "/" in w for w in o.what)]
    if o.list:
        print("\n".join("%s/%s" % (p, q.name) for p, q in todo))
        return
    if not todo:
        raise SystemExit("no such part: " + " ".join(o.what))
    shell = os.path.abspath(o.shell)
    os.makedirs(o.out, exist_ok=True)
    start = time.time()
    data = large_tables.make(o.out, o.seed, o.size)
    print("tables: %.0f s, in %s" % (time.time() - start, data), flush=True)
    temp = "%s/run-%d" % (o.out, os.getpid())
    os.makedirs(temp)
    done, bad = collections.defaultdict(list), []
    start = time.time()
    try:
        with futures.ProcessPoolExecutor(o.jobs) as pool:
            for r in futures.as_completed([pool.submit(check, (p, q, shell, data, temp)) for p, q in todo]):
                r = r.result()
                done[r["part"]].append(r)
                if r.get("why"):
                    print("not checked: %s/%s: %s" % (r["part"], r["name"], r["why"]), flush=True)
                if r["found"]:
                    bad.append(r)
                    print("\nDIFFERENT %s/%s with %s" % (r["part"], r["name"], "; ".join(f[0] for f in r["found"])))
                    print("  " + r["found"][0][1].replace("\n", "\n  ")[:1500], flush=True)
                    with open("%s/%s-%s.json" % (o.out, r["part"], r["name"]), "w") as f:
                        json.dump({"shell": shell, "seed": o.seed, "size": o.size, "found": r["found"]}, f, indent=1)
    finally:
        shutil.rmtree(temp, ignore_errors=True)
    print("\n| Part | Queries | Different | Not checked | Rows compared | Little memory: to files | refused | Seconds of one job |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|")
    for part in large_queries.PARTS:
        rs = done.get(part, [])
        n = lambda k: sum(r["notes"].get(k, 0) for r in rs)  # noqa: E731
        if rs:
            print("| %s | %d | %d | %d | %.1f million | %d of %d | %d | %.0f |" % (
                part, len(rs), sum(bool(r["found"]) for r in rs), n("DataFusion cannot"), n("rows") / 1e6,
                n("to files"), 2 * len(rs), n("refused"), sum(r["seconds"] for r in rs)))
    print("\n%d queries, %d different, %.0f s with %d jobs, seed %d" % (len(todo), len(bad), time.time() - start, o.jobs, o.seed))
    slow = sorted((r for rs in done.values() for r in rs), key=lambda r: -r["seconds"])[:5]
    print("slowest: " + ", ".join("%s/%s %.0f s" % (r["part"], r["name"], r["seconds"]) for r in slow))
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
