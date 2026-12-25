#!/usr/bin/env python3
"""Runs random queries on random small tables in blood_sql and DataFusion, and makes what differs small.

  bench/fuzz.py [--seed N] [--seconds N] [--queries N] [--out DIR] [--keep-going]
  bench/fuzz.py --replay FILE.json...

Every seed makes the same tables and queries. Tables have NULLs, repeated values, and 0 to 8000 rows; queries have
filters, joins, subqueries, aggregates, windows, set operations and sorts. The files differ in the size of row groups and
pages, dictionaries and bloom filters, and many are sorted by a column, so that bounds rule out parts of them.
DataFusion runs with one partition, a batch size of 8192 and without any pruning, so that its result comes from all rows;
blood_sql runs with 1 or 4 threads. Both matter: with one, and with several if small files are split among them, conditions
run inside the scan, which then reads other columns only for the rows that are left.

A difference is a wrong result, a trap, an error where the other engine has none, or more than 2000 MB where DataFusion has
less than a quarter of that. It is made smaller, by query and by rows, printed as SQL that stands alone, and kept in DIR
(default bench_data/fuzz). Differences with the same smallest form of the query, apart from names and literals, count as
one. Exit status 1 if there were any.

  --mutate A=B     test the fuzzer itself: run DataFusion in place of blood_sql, with A replaced by B in the SQL
  --types          also report columns of another type
  --nested         only tables with structs, lists and maps, see fuzz_nested.py. Each query also runs over the same rows in
                   the memory of blood_sql, so that it is checked even where DataFusion refuses it
  --joins          only joins with many matches for a key, see fuzz_joins.py. Settings choose the kind of join and limit memory
  --spill          only joins with less memory than they want, so that most write their rows to files. DataFusion has no limit
  --groups         only groupings with many different keys over 270,000 rows and more, on 4 or 8 threads, see fuzz_groups.py
  --orders         only unions, groupings, windows, joins and limits over inputs that come sorted, see fuzz_orders.py
  --windows        only windows, most with frames that are odd or empty, see fuzz_windows.py
  --scans          only scans with filters, the kind of query that loses rows if a file is pruned wrongly
"""
import argparse
import collections
import json
import os
import random
import re
import resource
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
import fuzz_groups  # noqa: E402
import fuzz_joins  # noqa: E402
import fuzz_nested as nest  # noqa: E402
import fuzz_orders  # noqa: E402
import fuzz_windows  # noqa: E402
import pyarrow as pa  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402
import results_cmp  # noqa: E402

BATCH = 25
# A query that takes blood_sql more MB than this, and DataFusion less than a quarter of it, is reported.
MEMORY = 2000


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

    def peak(self, setup, sql, out):
        """The most MB that a process of its own has for the query, tables and Python included, and the error if there is one."""
        alone = Reference(self.threads, self.batch_size)
        why, mb = alone.run(setup, [sql], [out])[0], 0
        if alone.p:
            with open("/proc/%d/status" % alone.p.pid) as f:
                mb = int(re.search(r"VmHWM:\s+(\d+)", f.read()).group(1)) >> 10
            alone.p.kill()
            alone.p.wait()
        return mb, why


class Blood:
    """The command line shell. It stops at the first error, so what follows runs in another process."""

    def __init__(self, threads):
        self.threads = threads

    def join_memory(self, setup, sql):
        """How many bytes the largest join of the query holds."""
        _, out, _, _, _, _ = engines.spawn([engines.CLI, "--format", "json", "-f", "/dev/stdin"], "".join(s + ";\n" for s in setup + ["EXPLAIN ANALYZE " + sql]).encode(),
                                           {"BLOOD_THREADS": str(self.threads)}, MEMORY, 60)
        size = lambda name, line: max([int(float(n) * 1024 ** ["B", "KB", "MB", "GB"].index(u))  # noqa: E731
                                       for n, u in re.findall(name + r"=([\d.]+) (B|KB|MB|GB)\b", line)] or [0])
        most, lines = 0, out.decode(errors="replace").split("\\n")
        for i, line in enumerate(lines[:-1]):
            if "JoinExec" in line:
                # Merge joins and nested loops do not say it: take their first input.
                most = max(most, size("(?:build|peak)_mem_used", line) or size("output_bytes", lines[i + 1]))
        return most

    def run(self, setup, sqls, outs):
        answers = []
        while len(answers) < len(sqls):
            todo = sqls[len(answers):]
            text = "".join(s + ";\n" for s in setup + todo)
            path = outs[0] + ".sql"
            with open(path, "w") as f:
                f.write(text)
            check = ["--set", "blood_sql.check_memory=true"] if any("memory_limit" in s for s in setup) else []
            code, out, err, _, _, why = engines.spawn([engines.CLI, "--timing", *check, "--format", "arrow", "-f", path], b"",
                                                      {"BLOOD_THREADS": str(self.threads)}, MEMORY, 60)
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
        if any(nest.nested(kind) for cols, _ in tables.values() for _, kind in cols):
            # It loses rows whose keys have NULLs inside.
            self.ref_setup.append("SET datafusion.optimizer.enable_join_dynamic_filter_pushdown = false")
        if layout.get("split"):
            # Otherwise all partitions but one get their rows from an exchange, and conditions stay out of the scan.
            self.setup.append("SET datafusion.optimizer.repartition_file_min_size = 0")
        self.setup += layout.get("settings", [])
        # Nested columns are also read from our own memory, and from files that we have written.
        self.memory = self.broken = None
        if isinstance(fuzz.ours, Blood) and any(nest.nested(k) for cols, _ in tables.values() for _, k in cols):
            self.memory = list(self.setup)
        for name, (cols, rows) in tables.items():
            t = pa.table({c: pa.array([r[i] for r in rows], nest.arrow_type(k)) for i, (c, k) in enumerate(cols)})
            path = "%s/%s.parquet" % (self.dir, name)
            bloom = {c: {"ndv": layout["group"], "fpp": 0.05} for c, k in cols if k != "bool" and not nest.nested(k)} if layout["bloom"] else None
            pq.write_table(t, path, row_group_size=layout["group"], max_rows_per_page=layout["page"], write_page_index=layout["index"],
                           use_dictionary=layout["dictionary"], compression=layout["codec"], bloom_filter_options=bloom,
                           data_page_version=layout.get("version", "1.0"), write_batch_size=layout.get("batch"))
            ours = path
            if self.memory and layout.get("writer") == "ours" and isinstance(fuzz.ours, Blood):
                ours = "%s/%s_ours.parquet" % (self.dir, name)
                whole = "CREATE EXTERNAL TABLE from_%s STORED AS PARQUET LOCATION '%s'" % (name, path)
                why = fuzz.ours.run([whole], [copy_sql("from_" + name, ours, layout)], [ours + ".copy"])[0]
                self.broken = why and ("writer", why)
            order = ""
            if name in layout.get("sorted", {}) and isinstance(fuzz.ours, Blood):
                ours, order = self.sorted_files(name, cols, rows, layout)
            copied = name in layout.get("in_memory", [])
            self.setup.append("CREATE EXTERNAL TABLE %s STORED AS PARQUET %sLOCATION '%s'" % ("file_" * copied + name, order, ours))
            if copied:
                self.setup.append("CREATE TABLE %s AS SELECT * FROM file_%s" % (name, name))
            if self.memory:
                self.memory += ["CREATE EXTERNAL TABLE file_%s STORED AS PARQUET LOCATION '%s'" % (name, path),
                                "CREATE TABLE %s AS SELECT * FROM file_%s" % (name, name)]
            self.ref_setup += ["CREATE EXTERNAL TABLE file_%s STORED AS PARQUET LOCATION '%s'" % (name, path),
                               "CREATE TABLE %s AS SELECT * FROM file_%s" % (name, name)]

        if isinstance(fuzz.ours, Mutant) and any(nest.nested(k) for cols, _ in tables.values() for _, k in cols):
            self.setup = self.ref_setup  # DataFusion's scans fail on many nested columns, which is not what is tested.

    def sorted_files(self, name, cols, rows, layout):
        """The same rows in several files, each sorted, and what says so in the statement for the table."""
        by, files = layout["sorted"][name]
        names, keys = [c for c, _ in cols], []
        # A smaller table may not have all columns.
        while any(x.split(" ")[0] not in names for x in by):
            by = by[:-1]
        for x in by:
            c, _, how = x.partition(" ")
            down = how.startswith("DESC")
            keys.append((names.index(c), down, "FIRST" in how or down))
        rows = list(rows)
        for i, down, first in keys[::-1]:
            rows.sort(key=lambda x: (0, 0) if x[i] is None else (1, x[i]), reverse=down)
            rows.sort(key=lambda x: (x[i] is None) != first)
        at = "%s/%s_files" % (self.dir, name)
        os.makedirs(at)
        for k in range(files):
            some = [x for i, x in enumerate(rows) if (i * 7919 >> 3) % files == k]
            pq.write_table(pa.table({c: pa.array([x[i] for x in some], nest.arrow_type(t)) for i, (c, t) in enumerate(cols)}), "%s/%d.parquet" % (at, k), row_group_size=layout["group"])
        return at + "/", "WITH ORDER (%s) " % ", ".join(by) if by else ""

    def close(self):
        for name in self.layout.get("sorted", {}):
            shutil.rmtree("%s/%s_files" % (self.dir, name), ignore_errors=True)
        if os.path.isdir(self.dir + "/spill"):
            os.rmdir(self.dir + "/spill")
        for f in os.listdir(self.dir):
            os.unlink(os.path.join(self.dir, f))
        os.rmdir(self.dir)

    def limited(self, sqls, outs):
        """Our results with a memory limit for each query, which is a part of what its joins take without one."""
        got, f, spill = [], self.fuzz, self.dir + "/spill"
        os.makedirs(spill, exist_ok=True)
        for sql, out in zip(sqls, outs):
            wants = f.ours.join_memory(self.setup, sql)
            limit = max(64, int(wants * self.layout["share"]) >> 10)
            before = resource.getrusage(resource.RUSAGE_CHILDREN).ru_oublock
            got += f.ours.run(self.setup + ["SET datafusion.runtime.memory_limit = '%dK'" % limit, "SET datafusion.runtime.temp_directory = '%s'" % spill], [sql], [out])
            # Its other output goes to a pipe.
            wrote = resource.getrusage(resource.RUSAGE_CHILDREN).ru_oublock - before
            left = os.listdir(spill)
            for x in left:
                os.unlink(spill + "/" + x)
            if left and not (got[-1] or "").startswith("trap: "):
                got[-1] = "trap: %d files stay in the temporary directory" % len(left)
            f.limited += 1
            refused = got[-1] and "Resources exhausted" in got[-1]
            f.spilled += wrote > 0 and not refused
            if refused:
                with open(f.out + "/refused.txt", "a") as h:
                    h.write("%d KB of %d KB: %s | %s | %s\n" % (limit, wants >> 10, got[-1].replace("\n", " ")[:400], sql, self.setup))
        return got

    def differences(self, sqls):
        """For each query `None`, or (class of the difference, details). Counts errors of both engines."""
        if self.broken:
            return [self.broken] * len(sqls)
        outs = ["%s/%d" % (self.dir, i) for i in range(len(sqls))]
        ref = self.fuzz.ref.run(self.ref_setup, sqls, [o + ".ref" for o in outs])
        large = [i for i, a in enumerate(ref) if a == "too large to compare"]
        if large:
            # The others are compared without them.
            rest = [i for i in range(len(sqls)) if i not in large]
            some = dict(zip(rest, self.differences([sqls[i] for i in rest]))) if rest else {}
            self.fuzz.unchecked += len(large)
            return [some.get(i) for i in range(len(sqls))]
        ours = [o + ".ours" for o in outs]
        got = self.limited(sqls, ours) if "share" in self.layout and isinstance(self.fuzz.ours, Blood) else self.fuzz.ours.run(self.setup, sqls, ours)
        mem = self.fuzz.ours.run(self.memory, sqls, [o + ".memory" for o in outs]) if self.memory else None
        found = []
        for i, (sql, a, b, o) in enumerate(zip(sqls, ref, got, outs)):
            if mem and (a or b or mem[i]):
                d = self.scan_difference(sql, b, mem[i], o)
                if d:
                    found.append(d)
                    continue
            if b and "Resources exhausted" in b and ("share" in self.layout or any("memory_limit" in s for s in self.setup)):
                self.fuzz.exhausted += 1
                found.append(None)
                continue
            if a is not None and b is not None:
                self.fuzz.errors += 1
                self.fuzz.both["%s | %s" % (a[:200], b[:200])] += 1
            if b and "SanityCheckPlan" in b and "sorted" in self.layout:
                # DataFusion refuses the same plans, but not on one partition.
                self.fuzz.refused += 1
                found.append(None)
                continue
            if b == "trap: more than %d MB" % MEMORY:
                mb, why = self.fuzz.ref.peak(self.ref_setup, sql, o + ".ref")
                much = why is None and mb * 4 >= MEMORY
                self.fuzz.unchecked += much
                found.append(None if much else ("memory", b[6:] + ("; the reference says: " + why if why else ", the reference %d MB" % mb)))
            elif b is not None and b.startswith("trap: "):
                found.append(("trap", b))
            elif a is not None and b is not None:
                found.append(None)
            elif b is not None:
                found.append(("error", b))
            elif a is not None:
                # Not all errors of DataFusion are intended.
                internal = re.search(r"crashed|panic|internal error|to be ordered|sanitycheckplan|not implemented|not supported|invalid comparison operation", a, re.I)
                # Large windows with small batches take more than the memory that it has here.
                internal = internal or (self.fuzz.windows and "Resources exhausted" in a) or None
                internal = internal or mem  # What it does with nested values has more gaps; our two results agree.
                self.fuzz.unchecked += internal is not None
                found.append(None if internal else ("no error", "the reference says: " + a))
            else:
                x, y = results_cmp.Result(o + ".ours"), results_cmp.Result(o + ".ref")
                wrong, note = results_cmp.compare(x, y, sql)
                if wrong and wrong.startswith("order differs") and self.reference_unsorted(o, sql):
                    self.fuzz.unchecked, wrong = self.fuzz.unchecked + 1, None
                if not wrong and self.fuzz.types and " is " in note:
                    wrong = "type: " + note
                # Is it the scan, or what comes after it?
                d = self.scan_difference(sql, b, mem[i], o) if wrong and mem else None
                found.append(d or (("type" if wrong.startswith("type") else "wrong"), wrong) if wrong else None)
        for o in outs:
            for end in (".ref", ".ours", ".memory"):
                if os.path.exists(o + end):
                    os.unlink(o + end)
        return found

    def reference_unsorted(self, out, sql):
        """Whether our rows are those of DataFusion, sorted as the query asks, and only DataFusion's order is wrong: it takes a
        count over a frame of a few rows for one that only grows, and does not sort by it. With a LIMIT, which would then take
        other rows, its result without the limit is sorted and cut here."""
        keys = re.search(r" ORDER BY (\d+(?: DESC| ASC)?(?: NULLS (?:FIRST|LAST))?(?:, \d+(?: DESC| ASC)?(?: NULLS (?:FIRST|LAST))?)*)(?: LIMIT (\d+))?(?: OFFSET (\d+))?$", sql)
        if not keys:
            return False

        def rows(path):
            with pa.OSFile(path) as f:
                t = pa.ipc.open_stream(f).read_all()
            return list(zip(*[c.to_pylist() for c in t.columns])) if t.num_columns else []

        ours, ref = rows(out + ".ours"), rows(out + ".ref")
        if keys.group(2) or keys.group(3):
            if self.fuzz.ref.run(self.ref_setup, [sql[:keys.end(1)]], [out + ".ref"])[0]:
                return False
            ref = rows(out + ".ref")
        want = list(ref)
        for k in keys.group(1).split(", ")[::-1]:
            i, _, how = k.partition(" ")
            i, down = int(i) - 1, how.startswith("DESC")
            first = "FIRST" in how or down and "LAST" not in how
            want.sort(key=lambda x: (0, 0) if x[i] is None else (1, x[i]), reverse=down)
            want.sort(key=lambda x: (x[i] is None) != first)
        at = int(keys.group(3) or 0)
        # All columns are keys, or rows with equal keys could come in any order.
        # Its result without the limit may well be in order, so only ours is compared with what the query asks for.
        return ours == want[at:at + int(keys.group(2) or len(want))]

    def scan_difference(self, sql, file, memory, out):
        """What a scan of the files makes different from the same rows in memory. An error of both is for the comparison with DataFusion."""
        if (file is None) != (memory is None):
            return "scan error", "from %s: %s" % ("files" if file else "memory", file or memory)
        if file is None:
            wrong, _ = results_cmp.compare(results_cmp.Result(out + ".ours"), results_cmp.Result(out + ".memory"), sql)
            if wrong:
                return "scan", wrong.replace("reference", "from memory")
        return None


def copy_sql(table, path, layout):
    """The statement with which blood_sql writes a file like the one of `Case`."""
    o = {"max_row_group_size": layout["group"], "data_page_row_count_limit": layout["page"], "write_batch_size": layout["batch"],
         "dictionary_enabled": str(layout["dictionary"]).lower(), "writer_version": layout["version"],
         "compression": {"none": "uncompressed", "zstd": "zstd(3)"}.get(layout["codec"], layout["codec"]),
         "statistics_enabled": "page" if layout["index"] else "chunk", "bloom_filter_on_write": str(layout["bloom"]).lower()}
    return "COPY (SELECT * FROM %s) TO '%s' STORED AS PARQUET OPTIONS (%s)" % (table, path, ", ".join("'format.%s' '%s'" % x for x in o.items()))


def error_class(d):
    """Differences are alike if their classes are, and for errors also the start of the message."""
    return d and (d[0], re.sub(r"[\d'\"].*", "", d[1].split("\n")[0])[:40] if d[0] in ("error", "trap", "scan error", "writer") else "")


class Fuzz:
    def __init__(self, opts):
        self.out = opts.out or engines.DATA + "/fuzz"
        self.temp = "%s/tmp_%d" % (self.out, os.getpid())
        os.makedirs(self.temp)
        self.count = self.errors = self.unchecked = self.exhausted = self.limited = self.spilled = self.refused = 0
        self.both = collections.Counter()
        self.types, self.windows = opts.types, opts.windows
        self.ref = Reference(1, 8192)
        self.ours = Mutant(opts.mutate) if opts.mutate else Blood(opts.threads or 4)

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
        heads = ", ".join("CAST(column%d AS %s) AS %s" % (i + 1, nest.sql_type(k), c) for i, (c, k) in enumerate(cols))
        body = ", ".join("(%s)" % ", ".join(nest.literal(k, v) for (_, k), v in zip(cols, r)) for r in rows[:50])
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


def random_case(opts, seed):
    """Tables, how their files are written, and queries. The same for the same seed."""
    r = random.Random(seed)
    split = seed // 4 % 2 == 1  # Not from `r`, so that seeds keep their tables.
    if opts.nested:
        tables, layout = nest.random_tables(r), None
        layout = nest.random_layout(r, tables)
        layout["split"] = split
        g = nest.Gen(r, tables)
        return tables, layout, [g.nested_query()[0] for _ in range(opts.queries)]
    if opts.groups:
        tables, layout = fuzz_groups.random_tables(r), fuzz_groups.random_layout(r)
        layout["split"] = split
        g = fuzz_groups.Gen(r, tables)
        return tables, layout, [g.group_query() for _ in range(opts.queries)]
    if opts.orders:
        tables, layout = fuzz_orders.random_tables(r), fuzz_orders.random_layout(r)
        layout["split"] = split
        g = fuzz_orders.Gen(r, tables)
        return tables, layout, [g.ordered_query() for _ in range(opts.queries)]
    if opts.windows:
        tables, layout = fuzz_windows.random_tables(r), fuzz_windows.random_layout(r)
        layout["split"] = split
        g = fuzz_windows.Gen(r, tables)
        return tables, layout, [g.window_query() for _ in range(opts.queries)]
    if opts.spill:
        tables, layout = fuzz_joins.large_tables(r), fuzz_joins.spill_layout(r)
        layout["split"] = split
        g = fuzz_joins.Gen(r, tables)
        return tables, layout, [g.spill_query() for _ in range(opts.queries)]
    if opts.joins:
        tables, layout = fuzz_joins.random_tables(r), fuzz_joins.random_layout(r)
        layout["split"] = split
        g = fuzz_joins.Gen(r, tables)
        return tables, layout, [g.join_query() for _ in range(opts.queries)]
    scans = opts.scans or seed % 2 == 1  # Every other seed looks for rows that a scan loses.
    tables, layout = gen.random_tables(r, scans), gen.random_layout(r)
    layout["split"] = split
    g = gen.Gen(r, tables)
    return tables, layout, [g.scan_query() if scans else g.query()[0] for _ in range(opts.queries)]


def main():
    ap = argparse.ArgumentParser(usage=__doc__, add_help=False)
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--seconds", type=float, default=50)
    ap.add_argument("--queries", type=int, default=BATCH)
    ap.add_argument("--threads", type=int, help="of blood_sql; by default 1 or 4, as the seed says")
    ap.add_argument("--most", type=int, default=10)
    ap.add_argument("--out")
    ap.add_argument("--replay", nargs="+")
    ap.add_argument("--mutate")
    ap.add_argument("--types", action="store_true")
    ap.add_argument("--scans", action="store_true", help="only scans with filters, whose rows pruning may lose")
    ap.add_argument("--nested", action="store_true", help="only tables with nested columns")
    ap.add_argument("--joins", action="store_true", help="only joins with many matches for a key")
    ap.add_argument("--spill", action="store_true", help="only joins with less memory than they want")
    ap.add_argument("--groups", action="store_true", help="only groupings of many rows with many different keys")
    ap.add_argument("--orders", action="store_true", help="only queries whose plans rely on the order of rows")
    ap.add_argument("--windows", action="store_true", help="only windows, with odd frames")
    ap.add_argument("--show", action="store_true", help="only print the queries of the seed")
    opts = ap.parse_args()
    if opts.show:
        print("\n".join(q.sql() for q in random_case(opts, opts.seed)[2]))
        return 0
    f, start, seed, n = Fuzz(opts), time.time(), opts.seed, 0
    seen = {}
    try:
        if opts.replay:
            bad = 0
            for path in opts.replay:
                with open(path) as h:
                    j = json.load(h)
                tables = {k: ([(c, nest.freeze(t)) for c, t in cols], [[nest.decode(nest.freeze(c[1]), v, decode) for c, v in zip(cols, r)] for r in rows]) for k, (cols, rows) in j["tables"].items()}
                for k, count in j.get("repeat", {}).items():
                    tables[k] = nest.repeated(*tables[k], count)
                if "threads" in j and not opts.mutate:
                    f.ours.threads = j["threads"]
                c = Case(f, tables, j.get("layout") or gen.LAYOUT)
                d = c.differences([j["sql"]])[0]
                c.close()
                bad += d is not None
                print("%s: %s" % (os.path.basename(path), "%s: %s" % d if d else "no difference"))
            return 1 if bad else 0
        while time.time() - start < opts.seconds and len(seen) < opts.most:
            tables, layout, qs = random_case(opts, seed)
            f.ours.threads = opts.threads or ((4 if seed // 2 % 2 else 8) if opts.groups else 1 if seed // 2 % 2 else 4)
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
                errors, both = f.errors, f.both.copy()
                small, sql, d = f.shrink(tables, layout, q, d)
                f.errors, f.both = errors, both  # Many of the smaller queries are not valid.
                key = (error_class(d), "" if d[0] == "error" else shape(sql))
                seen[key] = seen.get(key, 0) + 1
                if seen[key] > 1:
                    continue
                path = "%s/%d_%d" % (f.out, seed, len(seen))
                with open(path + ".sql", "w") as h:
                    h.write(as_sql(small, sql) + "\n")
                with open(path + ".json", "w") as h:
                    json.dump({"sql": sql, "threads": f.ours.threads, "layout": layout, "tables": {k: (c, [[nest.encode(v, encode) for v in r] for r in rows]) for k, (c, rows) in small.items()}}, h)
                print("== %s, seed %d, %s.sql\n%s\n    %s: %s\n    files: %s, %d threads" % (
                    d[0], seed, path, as_sql(small, sql)[:3000], d[0], d[1][:1000], layout, f.ours.threads), flush=True)
            seed += 1
    finally:
        f.finish()
    print("%d queries, %d failed in both engines, %d only in the reference by an internal error, %s%s%d kinds of differences (%s); seeds %d to %d; %.0f s" % (
        n, f.errors, f.unchecked, "%d refused by the check of the plan, " % f.refused if opts.orders else "", "%d refused for the memory limit, " % f.exhausted + "%d wrote files, " % f.spilled * opts.spill if opts.joins or opts.spill else "", len(seen), ", ".join("%s ×%d" % (k[0][0], c) for k, c in seen.items()) or "none", opts.seed, seed - 1, time.time() - start))
    if f.errors * 20 > n:
        print("so many failed that something else may be wrong, most often with: " + f.both.most_common(1)[0][0].replace("\n", " "))
    return 1 if seen else 0


if __name__ == "__main__":
    sys.exit(main())
