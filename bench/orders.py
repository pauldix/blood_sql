#!/usr/bin/env python3
"""Checks queries over files that are sorted, with the order declared (WITH ORDER). The plan then leaves out sorts, and an operator
that does not keep the order it promises gives wrong rows without an error: groups twice, windows in pieces, a wrong order.

  bench/orders.py [--seconds N] [--seed N] [--jobs N] [--shell PATH] [--queries REGEX] [--out DIR]

The reference is DataFusion, over the same files without a declared order. If it cannot run a query, the reference is
blood_sql without a declared order. Each query first runs with the default settings on 1 and 8 threads. The remaining time goes
to rounds: 60 queries under random settings of the planner, with 1 to 16 partitions, 1 to 8 threads, one to three declared
keys, and little memory in some. "Resources exhausted" is allowed there, and counted. The tables and queries are in
orders_queries.py.

Exit status 1 if anything differs. For each difference the settings that do not matter are taken away, and a script that
stands alone is kept in DIR (default bench_data/orders).

  --seconds N      when to start no more rounds (default 120); the default settings are always checked for all queries
  --jobs N         processes at the same time (default 3)
  --shell PATH     the program to test (default: BLOOD_SQL_CLI)
  --queries REGEX  only the queries that contain this
"""
import argparse
import concurrent.futures as futures
import os
import random
import re
import shutil
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
if "BENCH_IN_SLOT" not in os.environ:
    os.environ["BENCH_IN_SLOT"] = "1"
    os.execv(HERE + "/../scripts/heavy.sh", ["heavy.sh", sys.executable, "-I", os.path.abspath(__file__)] + sys.argv[1:])

sys.dont_write_bytecode = True
sys.path[:0] = [HERE, os.environ.get("BLOOD_SQL_REF", os.path.expanduser("~/blood_sql_ref")) + "/df_site"]
import engines  # noqa: E402
import fuzz  # noqa: E402
import orders_queries as orders  # noqa: E402
import results_cmp  # noqa: E402

YES_NO = ["true", "false"]
SETTINGS = {
    "execution.target_partitions": ["1", "2", "4", "16"],
    "execution.batch_size": ["8192", "1000", "100"],
    "execution.split_file_groups_by_statistics": YES_NO,
    "execution.parquet.pushdown_filters": YES_NO,
    "execution.parquet.reorder_filters": YES_NO,
    "optimizer.enable_piecewise_merge_join": YES_NO,
    "optimizer.enable_round_robin_repartition": YES_NO,
    "optimizer.enable_sort_pushdown": YES_NO,
    "optimizer.enable_topk_aggregation": YES_NO,
    "optimizer.enable_window_limits": YES_NO,
    "optimizer.prefer_existing_sort": YES_NO,
    "optimizer.prefer_existing_union": YES_NO,
    "optimizer.prefer_hash_join": YES_NO,
    "optimizer.repartition_aggregations": YES_NO,
    "optimizer.repartition_file_min_size": ["0", "10485760"],
    "optimizer.repartition_file_scans": YES_NO,
    "optimizer.repartition_joins": YES_NO,
    "optimizer.repartition_sorts": YES_NO,
    "optimizer.repartition_windows": YES_NO,
}
MEMORY = "runtime.memory_limit"
# Queries of one process.
MANY = 60


class Way:
    """How a query runs: threads, settings and declared keys."""

    def __init__(self, threads, sets, keys):
        self.threads, self.sets, self.keys = threads, sets, keys

    def setup(self, data):
        return ["SET datafusion.%s = '%s'" % s for s in self.sets.items()] + orders.statements(data, self.keys)

    def __str__(self):
        return "%d threads, %s, %s" % (self.threads, "ordered by " + ", ".join(self.keys) if self.keys else "no declared order",
                                       ", ".join("%s = %s" % s for s in self.sets.items()) or "default settings")


def random_way(r):
    sets = {k: r.choice(v) for k, v in SETTINGS.items()}
    if r.random() < 0.3:
        sets[MEMORY] = r.choice(["3M", "8M", "15M", "30M"])
    return Way(r.choice([1, 2, 4, 8]), sets, r.choice(orders.KEYS[:1] + orders.KEYS))


def answers(way, data, queries, path):
    """Runs the queries of these numbers: for each the error, or None if its result is in PATH-NUMBER."""
    return fuzz.Blood(way.threads).run(way.setup(data), [orders.QUERIES[i] for i in queries], ["%s-%d" % (path, i) for i in queries])


def wrong(why, i, path, refs):
    if why:
        return why
    try:
        return results_cmp.compare(results_cmp.Result("%s-%d" % (path, i)), results_cmp.Result("%s/ref-%d" % (refs, i)), orders.QUERIES[i])[0]
    finally:
        os.remove("%s-%d" % (path, i))


def reference(queries, data, refs):
    """Writes the results to compare with. Gives what blood_sql cannot run at all, and what DataFusion cannot."""
    outs = ["%s/ref-%d" % (refs, i) for i in queries]
    df = fuzz.Reference(4, 8192)
    try:
        refused = [i for i, why in zip(queries, df.run(orders.statements(data), [orders.QUERIES[i] for i in queries], outs)) if why]
    finally:
        if df.p:
            df.p.kill()
            df.p.wait()
    bad = [(i, why) for i, why in zip(refused, answers(Way(4, {}, None), data, refused, refs + "/ref")) if why] if refused else []
    return bad, refused


def simplest(i, way, data, path, refs):
    """The way without the settings, declared keys and threads that the difference does not need."""
    def fails(w):
        why = wrong(answers(w, data, [i], path)[0], i, path, refs)
        return why and "Resources exhausted" not in why
    if not fails(way):
        return None
    for k in list(way.sets):
        w = Way(way.threads, {a: b for a, b in way.sets.items() if a != k}, way.keys)
        way = w if fails(w) else way
    for w in (Way(1, way.sets, way.keys), Way(way.threads, way.sets, None)):
        way = w if fails(w) else way
    return way


def run(job):
    """Compares some queries under one way: (compared, refused for memory, [(query, difference, way)])."""
    number, way, queries, data, refs, end = job
    if end and time.time() > end:
        return None
    path = "%s/%d" % (refs, number)
    found, refused = [], 0
    for i, why in zip(queries, answers(way, data, queries, path)):
        why = wrong(why, i, path, refs)
        if why and MEMORY in way.sets and "Resources exhausted" in why:
            refused += 1
        elif why:
            found.append((i, why, way))
    # The settings of a few are enough to see the cause.
    found = [(i, why, simplest(i, w, data, path, refs) if n < 3 else w, w) for n, (i, why, w) in enumerate(found)]
    return len(queries) - refused, refused, found


def main():
    a = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    a.add_argument("--seconds", type=float, default=120)
    a.add_argument("--seed", type=int, default=1)
    a.add_argument("--jobs", type=int, default=3)
    a.add_argument("--shell")
    a.add_argument("--queries")
    a.add_argument("--out", default=engines.DATA + "/orders")
    o = a.parse_args()
    if o.shell:
        engines.CLI = os.path.abspath(o.shell)
    if not os.access(engines.CLI, os.X_OK):
        raise SystemExit("no program to test at %s" % engines.CLI)
    start = time.time()
    out = os.path.abspath(o.out)
    data, refs = out + "/data", out + "/results"
    for folder in (data, refs):
        shutil.rmtree(folder, ignore_errors=True)
        os.makedirs(folder)
    orders.make(data, o.seed)
    queries = [i for i, s in enumerate(orders.QUERIES) if not o.queries or re.search(o.queries, s)]
    if not queries:
        raise SystemExit("no query contains that")
    r = random.Random(o.seed)
    pieces = lambda n: [queries[k:k + n] for k in range(0, len(queries), n)]  # noqa: E731
    compared = refused = 0
    found = {}
    with futures.ProcessPoolExecutor(o.jobs) as pool:
        made = list(pool.map(reference, pieces(MANY), [data] * len(queries), [refs] * len(queries)))
        broken, alone = [x for m in made for x in m[0]], [x for m in made for x in m[1]]
        for i, why in broken:
            print("no reference: %s\n  %s" % (orders.QUERIES[i], why))
        queries = [i for i in queries if i not in {i for i, _ in broken}]
        jobs = [(Way(t, {}, keys), p, 0) for keys in (None, orders.KEYS[0]) for t in (1, 8) for p in pieces(MANY)]
        # More rounds than any time allows.
        jobs += [(random_way(r), r.sample(queries, min(MANY, len(queries))), start + o.seconds) for _ in range(int(o.seconds) * o.jobs * 2)]
        tasks = [pool.submit(run, (n, way, qs, data, refs, end)) for n, (way, qs, end) in enumerate(jobs)]
        rounds = 0
        for t in futures.as_completed(tasks):
            if t.result() is None:
                continue
            rounds += 1
            n, m, bad = t.result()
            compared, refused = compared + n, refused + m
            for i, why, least, way in bad:
                found.setdefault(i, []).append((why, least, way))
    for i, l in sorted(found.items()):
        why, least, way = next((x for x in l if x[1]), l[0])
        name = "%s/%d.sql" % (out, i)
        with open(name, "w") as f:
            f.write("-- %s\n" % (least or way) + "".join(s + ";\n" for s in (least or way).setup(data) + [orders.QUERIES[i]]))
        print("DIFFERENT in %d rounds, as in %s\n  %s\n  %s%s\n  %s" % (
            len(l), name, orders.QUERIES[i], least or way, "" if least else " (not every time)", why.replace("\n", "\n  ")[:600]))
    print("\n%d queries, %d compared with ourselves because DataFusion refuses them" % (len(queries) + len(broken), len(alone)))
    print("%d rounds, %d comparisons, %d refused for memory, %d queries different, %.0f s with %d jobs, seed %d" % (
        rounds, compared, refused, len(found), time.time() - start, o.jobs, o.seed))
    shutil.rmtree(refs, ignore_errors=True)
    return 1 if found or broken else 0


if __name__ == "__main__":
    sys.exit(main())
