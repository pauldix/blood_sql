#!/usr/bin/env python3
"""Runs random queries on random small tables in blood_sql and DataFusion, and makes what differs small.

  bench/fuzz.py [--seed N] [--seconds N] [--queries N] [--out DIR] [--keep-going]
  bench/fuzz.py --replay FILE.json...

Every seed makes the same tables and queries. Tables have NULLs, repeated values, and 0 to 8000 rows; queries have
filters, joins, subqueries, aggregates, windows, set operations and sorts. The files differ in the size of row groups and
pages, dictionaries and bloom filters, and many are sorted by a column, so that bounds rule out parts of them.
DataFusion runs with one partition, a batch size of 8192 and without any pruning, so that its result comes from all rows;
blood_sql runs with 1 or 4 threads.

A difference is a wrong result, a trap, or an error where the other engine has none. It is made smaller, by query and by
rows, printed as SQL that stands alone, and kept in DIR (default bench_data/fuzz). Differences with the same smallest
form of the query, apart from names and literals, count as one. Exit status 1 if there were any.

  --mutate A=B     test the fuzzer itself: run DataFusion in place of blood_sql, with A replaced by B in the SQL
  --types          also report columns of another type
  --scans          only scans with filters, the kind of query that loses rows if a file is pruned wrongly
"""
import argparse
import json
import os
import random
import re
import select
import shutil
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
if "BENCH_IN_SLOT" not in os.environ:
    os.environ["BENCH_IN_SLOT"] = "1"
    os.execv(HERE + "/../scripts/heavy.sh", ["heavy.sh", sys.executable, "-I", os.path.abspath(__file__)] + sys.argv[1:])

sys.dont_write_bytecode = True
sys.path[:0] = [HERE, os.environ.get("BLOOD_SQL_REF", os.path.expanduser("~/blood_sql_ref")) + "/df_site"]
import engines  # noqa: E402
import fuzz_gen as gen  # noqa: E402
import pyarrow as pa  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402
import results_cmp  # noqa: E402

ARROW = {"int": pa.int64(), "small": pa.int32(), "float": pa.float64(), "dec": pa.decimal128(9, 2), "text": pa.string(),
         "bool": pa.bool_(), "date": pa.date32(), "ts": pa.timestamp("ns"), "tz": pa.timestamp("us", "UTC")}
BATCH = 25


class Reference:
    """A DataFusion process that answers batches of queries."""

    def __init__(self, threads, batch_size):
        self.threads, self.batch_size, self.p = threads, batch_size, None

    def run(self, setup, sqls, outs):
        if self.p is None or self.p.poll() is not None:
            self.p = subprocess.Popen([sys.executable, "-I", HERE + "/df_server.py", engines.SITE], stdin=subprocess.PIPE,
                                      stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True,
                                      env=dict(os.environ, TOKIO_WORKER_THREADS=str(self.threads)))
        self.p.stdin.write(json.dumps({"setup": setup, "queries": sqls, "outs": outs, "threads": self.threads,
                                       "batch_size": self.batch_size}) + "\n")
        self.p.stdin.flush()
        line = self.p.stdout.readline() if select.select([self.p.stdout], [], [], 60)[0] else None
        if line is None:
            self.p.kill()
        if line:
            return json.loads(line)
        self.p = None
        if len(sqls) == 1:
            return ["the reference crashed, or took more than 60 s"]
        return [self.run(setup, [s], [o])[0] for s, o in zip(sqls, outs)]


class Blood:
    """The command line shell. It stops at the first error, so what follows runs in another process."""

    def __init__(self, threads):
        self.threads = threads

    def run(self, setup, sqls, outs):
        answers = []
        while len(answers) < len(sqls):
            todo = sqls[len(answers):]
            text = "".join(s + ";\n" for s in setup + todo)
            path = outs[0] + ".sql"
            with open(path, "w") as f:
                f.write(text)
            code, out, err, _, _, why = engines.spawn([engines.CLI, "--timing", "--format", "arrow", "-f", path], b"",
                                                      {"BLOOD_THREADS": str(self.threads)}, 2000, 60)
            err = err.decode(errors="replace")
            done = len(re.findall(r"^[\d.]+ ms, \d+ rows$", err, re.M)) - len(setup)
            if done < 0:
                raise SystemExit("blood_sql cannot load the tables: " + (why or err))
            buf, n = pa.BufferReader(out), 0
            while n < done:
                t = pa.ipc.open_stream(buf).read_all()
                with pa.OSFile(outs[len(answers)], "wb") as f, pa.ipc.new_stream(f, t.schema) as w:
                    w.write_table(t)
                answers.append(None)
                n += 1
            if done < len(todo):
                text = "\n".join(l for l in err.splitlines() if not re.match(r"[\d.]+ ms, ", l))
                bad = "blood trap" in err or code not in (0, 1)
                answers.append(("trap: " if bad else "") + (why or text or "exit status %d" % code))
        return answers


class Mutant:
    """DataFusion with a bug, to test the fuzzer."""

    def __init__(self, change):
        self.a, _, self.b = change.partition("=>" if "=>" in change else "=")
        self.df = Reference(4, 100)

    def run(self, setup, sqls, outs):
        return self.df.run(setup, [s.replace(self.a, self.b) for s in sqls], outs)


class Case:
    """Tables on disk, and the queries over them."""

    def __init__(self, fuzz, tables, layout):
        self.fuzz, self.tables, self.layout = fuzz, tables, layout
        fuzz.count += 1
        self.dir = "%s/%d" % (fuzz.temp, fuzz.count)
        os.makedirs(self.dir)
        self.setup = ["SET datafusion.execution.time_zone = '%s'" % layout["zone"]]
        # The reference copies the files into memory first, so that it cannot rule out parts of them.
        self.ref_setup = list(self.setup)
        for name, (cols, rows) in tables.items():
            t = pa.table({c: pa.array([r[i] for r in rows], ARROW[k]) for i, (c, k) in enumerate(cols)})
            path = "%s/%s.parquet" % (self.dir, name)
            bloom = {c: {"ndv": layout["group"], "fpp": 0.05} for c, k in cols if k != "bool"} if layout["bloom"] else None
            pq.write_table(t, path, row_group_size=layout["group"], max_rows_per_page=layout["page"], write_page_index=layout["index"],
                           use_dictionary=layout["dictionary"], compression=layout["codec"], bloom_filter_options=bloom)
            self.setup.append("CREATE EXTERNAL TABLE %s STORED AS PARQUET LOCATION '%s'" % (name, path))
            self.ref_setup += ["CREATE EXTERNAL TABLE file_%s STORED AS PARQUET LOCATION '%s'" % (name, path),
                               "CREATE TABLE %s AS SELECT * FROM file_%s" % (name, name)]

    def close(self):
        for f in os.listdir(self.dir):
            os.unlink(os.path.join(self.dir, f))
        os.rmdir(self.dir)

    def differences(self, sqls):
        """For each query `None`, or (class of the difference, details). Counts errors of both engines."""
        outs = ["%s/%d" % (self.dir, i) for i in range(len(sqls))]
        ref = self.fuzz.ref.run(self.ref_setup, sqls, [o + ".ref" for o in outs])
        got = self.fuzz.ours.run(self.setup, sqls, [o + ".ours" for o in outs])
        found = []
        for sql, a, b, o in zip(sqls, ref, got, outs):
            self.fuzz.errors += a is not None and b is not None
            if b is not None and b.startswith("trap: "):
                found.append(("trap", b))
            elif a is not None and b is not None:
                found.append(None)
            elif b is not None:
                found.append(("error", b))
            elif a is not None:
                # Not all errors of DataFusion are intended.
                internal = re.search(r"crashed|panic|internal error|sanitycheckplan|not implemented|not supported|invalid comparison operation", a, re.I)
                self.fuzz.unchecked += internal is not None
                found.append(None if internal else ("no error", "the reference says: " + a))
            else:
                x, y = results_cmp.Result(o + ".ours"), results_cmp.Result(o + ".ref")
                wrong, note = results_cmp.compare(x, y, sql)
                if not wrong and self.fuzz.types and " is " in note:
                    wrong = "type: " + note
                found.append((("type" if wrong.startswith("type") else "wrong"), wrong) if wrong else None)
        for o in outs:
            for end in (".ref", ".ours"):
                if os.path.exists(o + end):
                    os.unlink(o + end)
        return found


def error_class(d):
    """Differences are alike if their classes are, and for errors also the start of the message."""
    return d and (d[0], re.sub(r"[\d'\"].*", "", d[1].split("\n")[0])[:40] if d[0] in ("error", "trap") else "")


class Fuzz:
    def __init__(self, opts):
        self.out = opts.out or engines.DATA + "/fuzz"
        self.temp = "%s/tmp_%d" % (self.out, os.getpid())
        os.makedirs(self.temp)
        self.count = self.errors = self.unchecked = 0
        self.types = opts.types
        self.ref = Reference(1, 8192)
        self.ours = Mutant(opts.mutate) if opts.mutate else Blood(opts.threads)

    def shrink(self, tables, layout, query, want, seconds=25):
        """The smallest query and tables found that still differ in the same way."""
        end, case = time.time() + seconds, Case(self, tables, layout)
        size = lambda q: len(q.sql())  # noqa: E731

        def shrink_query(q, case):
            tried = set()
            while time.time() < end:
                better = []
                for c in q.smaller():
                    try:
                        s = c.sql()
                    except IndexError:
                        continue
                    if size(c) < size(q) and s not in tried:
                        tried.add(s)
                        better.append(c)
                for at in range(0, len(better), BATCH):
                    ds = case.differences([c.sql() for c in better[at:at + BATCH]])
                    hits = [c for c, d in zip(better[at:], ds) if error_class(d) == error_class(want)]
                    if hits:
                        q = min(hits, key=size)
                        break
                    if time.time() > end:
                        return q
                else:
                    return q
            return q

        query = shrink_query(query, case)
        used = {n: t for n, t in tables.items() if re.search(r"\b%s AS\b" % n, query.sql())}
        for name in list(used):
            cols, rows = used[name]
            step = max(1, len(rows) // 2)
            while rows and time.time() < end:
                at, cut = 0, False
                while at < len(rows) and time.time() < end:
                    less = rows[:at] + rows[at + step:]
                    c = Case(self, {**used, name: (cols, less)}, layout)
                    if error_class(c.differences([query.sql()])[0]) == error_class(want):
                        rows, cut = less, True
                        used[name] = (cols, rows)
                    else:
                        at += step
                    c.close()
                if step == 1 and not cut:
                    break
                step = max(1, step // 2)
        case.close()
        # Columns that the query does not name say nothing.
        for name, (cols, rows) in used.items():
            keep = [i for i, (c, _) in enumerate(cols) if re.search(r"\.%s\b" % c, query.sql())] or [0]
            used[name] = ([cols[i] for i in keep], [[r[i] for i in keep] for r in rows])
        case = Case(self, used, layout)
        query = shrink_query(query, case)
        d = case.differences([query.sql()])[0]
        case.close()
        return used, query.sql(), d or want

    def finish(self):
        if self.ref.p:
            self.ref.p.kill()
        shutil.rmtree(self.temp, ignore_errors=True)


def as_sql(tables, sql):
    """The case as statements that need no files. The .json file also says how the files were written."""
    out = []
    for name, (cols, rows) in tables.items():
        heads = ", ".join("CAST(column%d AS %s) AS %s" % (i + 1, gen.TYPES[k], c) for i, (c, k) in enumerate(cols))
        body = ", ".join("(%s)" % ", ".join(gen.literal(k, v) for (_, k), v in zip(cols, r)) for r in rows[:50])
        if not rows:
            body, heads = "(%s)" % ", ".join("NULL" for _ in cols), heads + " "
        out.append("CREATE TABLE %s AS SELECT %s FROM (VALUES %s)%s;" % (name, heads, body, "" if rows else " WHERE false"))
        if len(rows) > 50:
            out.append("-- and %d more rows: use the .json file" % (len(rows) - 50))
    return "\n".join(out + [sql + ";"])


def shape(sql):
    """The query without names and literals."""
    s = re.sub(r"'(?:[^']|'')*'|\b\d+(?:\.\d+)?\b", "?", sql)
    return re.sub(r"\b[a-z]+\d+\b", "x", s)


def encode(v):
    return v if v is None or isinstance(v, (int, float, str, bool)) else str(v)


def decode(k, v):
    if v is None or k not in ("dec", "date", "ts", "tz"):
        return v
    return gen.D(v) if k == "dec" else gen.datetime.date.fromisoformat(v) if k == "date" else gen.datetime.datetime.fromisoformat(v)


def main():
    ap = argparse.ArgumentParser(usage=__doc__, add_help=False)
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--seconds", type=float, default=50)
    ap.add_argument("--queries", type=int, default=BATCH)
    ap.add_argument("--threads", type=int, default=4)
    ap.add_argument("--most", type=int, default=10)
    ap.add_argument("--out")
    ap.add_argument("--replay", nargs="+")
    ap.add_argument("--mutate")
    ap.add_argument("--types", action="store_true")
    ap.add_argument("--scans", action="store_true", help="only scans with filters, whose rows pruning may lose")
    ap.add_argument("--show", action="store_true", help="only print the queries of the seed")
    opts = ap.parse_args()
    if opts.show:
        r = random.Random(opts.seed)
        scans = opts.scans or opts.seed % 2 == 1
        tables, _ = gen.random_tables(r, scans), gen.random_layout(r)
        g = gen.Gen(r, tables)
        print("\n".join((g.scan_query() if scans else g.query()[0]).sql() for _ in range(opts.queries)))
        return 0
    f, start, seed, n = Fuzz(opts), time.time(), opts.seed, 0
    seen = {}
    try:
        if opts.replay:
            bad = 0
            for path in opts.replay:
                with open(path) as h:
                    j = json.load(h)
                tables = {k: ([tuple(c) for c in cols], [[decode(c[1], v) for c, v in zip(cols, r)] for r in rows]) for k, (cols, rows) in j["tables"].items()}
                if "threads" in j and not opts.mutate:
                    f.ours.threads = j["threads"]
                c = Case(f, tables, j.get("layout") or gen.LAYOUT)
                d = c.differences([j["sql"]])[0]
                c.close()
                bad += d is not None
                print("%s: %s" % (os.path.basename(path), "%s: %s" % d if d else "no difference"))
            return 1 if bad else 0
        while time.time() - start < opts.seconds and len(seen) < opts.most:
            r = random.Random(seed)
            scans = opts.scans or seed % 2 == 1  # Every other seed looks for rows that a scan loses.
            tables, layout = gen.random_tables(r, scans), gen.random_layout(r)
            g = gen.Gen(r, tables)
            qs = [g.scan_query() if scans else g.query()[0] for _ in range(opts.queries)]
            case = Case(f, tables, layout)
            ds = case.differences([q.sql() for q in qs])
            case.close()
            n += len(qs)
            for q, d in zip(qs, ds):
                if d is None or time.time() - start > opts.seconds * 1.5:
                    continue
                if d[0] == "error" and any(k[0] == error_class(d) for k in seen):
                    seen[next(k for k in seen if k[0] == error_class(d))] += 1
                    continue
                small, sql, d = f.shrink(tables, layout, q, d)
                key = (error_class(d), "" if d[0] == "error" else shape(sql))
                seen[key] = seen.get(key, 0) + 1
                if seen[key] > 1:
                    continue
                path = "%s/%d_%d" % (f.out, seed, len(seen))
                with open(path + ".sql", "w") as h:
                    h.write(as_sql(small, sql) + "\n")
                with open(path + ".json", "w") as h:
                    json.dump({"sql": sql, "threads": opts.threads, "layout": layout, "tables": {k: (c, [[encode(v) for v in r] for r in rows]) for k, (c, rows) in small.items()}}, h)
                print("== %s, seed %d, %s.sql\n%s\n    %s: %s\n    files: %s" % (
                    d[0], seed, path, as_sql(small, sql)[:3000], d[0], d[1][:1000], layout), flush=True)
            seed += 1
    finally:
        f.finish()
    print("%d queries, %d failed in both engines, %d only in the reference by an internal error, %d kinds of differences (%s); seeds %d to %d; %.0f s" % (
        n, f.errors, f.unchecked, len(seen), ", ".join("%s ×%d" % (k[0][0], c) for k, c in seen.items()) or "none", opts.seed, seed - 1, time.time() - start))
    return 1 if seen else 0


if __name__ == "__main__":
    sys.exit(main())
