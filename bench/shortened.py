#!/usr/bin/env python3
"""A file that becomes shorter while a query reads it has to give an error, or the answer of the whole file
or of the cut one, if the query was done with it or came after the cut.

    python3 bench/shortened.py --shell PATH [--cases N] [--seed N] [--threads 4,16] [--scratch DIR] [--map]

Each case is a new process with one query, and a file that is cut to some length after some time. This holds with
`blood_sql.map_files = false`, which the shell gets here. With --map files are mapped, as by default: then many cases end with
the signal SIGBUS, and they are only counted. The last lines say how often which error came.
"""
import argparse
import collections
import os
import random
import re
import shutil
import subprocess
import sys
import time

ROWS = 1500000
TABLE = ("SELECT value AS i, value % 1000 AS few, concat('text ', value % 5000) AS s, CAST(value * 7919 % 1000003 AS DOUBLE) / 8 AS d, "
         "CASE WHEN value % 10 > 0 THEN value * 31 % 65537 END AS n FROM generate_series(1, %d)")
KEY = "00112233445566778899aabbccddeeff"
KINDS = {
    "parquet": ("PARQUET", "", ""),
    "uncompressed": ("PARQUET", "SET datafusion.execution.parquet.compression = 'uncompressed'", ""),
    "small pages": ("PARQUET", "SET datafusion.execution.parquet.data_pagesize_limit = 4096; SET datafusion.execution.parquet.data_page_row_count_limit = 1000; "
                               "SET datafusion.execution.parquet.max_row_group_size = 100000; SET datafusion.execution.parquet.bloom_filter_on_write = true", ""),
    "encrypted": ("PARQUET", "", f"OPTIONS ('format.crypto.file_encryption.footer_key_as_hex' '{KEY}', 'format.crypto.file_decryption.footer_key_as_hex' '{KEY}')"),
    "csv": ("CSV", "", ""),
    "json": ("JSON", "", ""),
    "arrow": ("ARROW", "", ""),
}
QUERIES = ["SELECT count(*), sum(i), max(s), sum(d), sum(n) FROM t", "SELECT few, count(*), max(s) FROM t GROUP BY few ORDER BY few LIMIT 3",
           "SELECT i, s, n FROM t WHERE i = 777777", "SELECT s, d FROM t ORDER BY d DESC, i LIMIT 3", "SELECT count(*) FROM t WHERE s = 'text 77' AND n > 100"]


def words(text):
    """An error without its numbers and names, to count alike ones."""
    text = re.sub(r"/\S+", "FILE", next((x for x in text.split("\n") if "rror" in x), text.strip().split("\n")[-1]))
    return re.sub(r"\d+", "N", text)[:150]


def main():
    a = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    a.add_argument("--shell", default=os.environ.get("BLOOD_SQL_CLI", "target/bsql"))
    a.add_argument("--cases", type=int, default=600)
    a.add_argument("--seed", type=int, default=1)
    a.add_argument("--threads", type=lambda s: s.split(","), default=["4", "16"])
    a.add_argument("--scratch", default="target/shortened")
    a.add_argument("--map", action="store_true")
    o = a.parse_args()
    shell, top = [os.path.abspath(o.shell), "--set", "blood_sql.map_files=" + ("true" if o.map else "false"), "--format", "csv"], os.path.abspath(o.scratch)
    shutil.rmtree(top, ignore_errors=True)
    os.makedirs(top)
    r, tests = random.Random(o.seed), []

    def run(sql, threads="4"):
        return subprocess.run(shell + [sql], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, env=dict(os.environ, BLOOD_THREADS=threads))

    for name, (form, setup, options) in KINDS.items():
        whole, file = f"{top}/{name.replace(' ', '_')}.whole", f"{top}/{name.replace(' ', '_')}.{form.lower()}"
        rows = ROWS if form == "PARQUET" else ROWS // 5
        write = f"COPY ({TABLE.replace('%d', str(rows))}) TO '{whole}' STORED AS {form} {options}"
        done = run(setup + "; " + write if setup else write)
        if done.returncode:
            sys.exit(f"{name}: {done.stdout[-500:]}")
        shutil.copy(whole, file)
        for q in QUERIES:
            sql = f"CREATE EXTERNAL TABLE t STORED AS {form} LOCATION '{file}' {options}; {q}"
            begun = time.time()
            right = run(sql)
            if right.returncode:
                sys.exit(f"{name}: {right.stdout[-500:]}")
            seconds = time.time() - begun
            # A table is empty if its file is empty when the query begins.
            empty = run(sql.replace("TABLE t STORED", "TABLE all_rows STORED").replace(f"; {q}", f"; CREATE VIEW t AS SELECT * FROM all_rows WHERE false; {q}"))
            tests.append((name, whole, file, sql, (right.stdout, empty.stdout), seconds))
    ends, errors, bad = collections.defaultdict(collections.Counter), collections.Counter(), 0
    for k in range(o.cases):
        name, whole, file, sql, right, seconds = tests[k % len(tests)]
        threads, size = o.threads[k // len(tests) % len(o.threads)], os.path.getsize(whole)
        shutil.copy(whole, file)
        # Anywhere, in the pages at the front, and in what is written last.
        to = r.choice([r.randrange(size), r.randrange(min(size, 100000)), size - 1 - r.randrange(min(size, 20000)), size - 1 - r.randrange(min(size, 400000)), 0])
        p = subprocess.Popen(shell + [sql], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, env=dict(os.environ, BLOOD_THREADS=threads))
        time.sleep(r.random() * seconds * 1.1)
        os.truncate(file, to)
        got = p.communicate()[0]
        end = "error" if p.returncode == 1 else f"status {p.returncode}" if p.returncode else "right" if got == right[0] else "WRONG"
        if end == "WRONG" and (to == 0 and got == right[1] or run(sql).stdout == got):
            end = "of the cut file"
        ends[name + ", " + threads + " threads"][end] += 1
        if end == "error":
            errors[words(got)] += 1
        elif end not in ("right", "of the cut file") and not o.map:
            bad += 1
            print(f"FAIL {name}, {threads} threads, cut to {to} of {size}: {end}\n     {sql}\n     {got.strip()[-300:]}", flush=True)
    for name, c in ends.items():
        print(f"{name}: " + ", ".join(f"{n} {what}" for what, n in sorted(c.items())))
    for text, n in errors.most_common(40):
        print(f"{n:5} {text}")
    print(f"{'FAIL' if bad else 'ok  '} {o.cases} queries, {bad} ended without an error or with a wrong answer")
    if not bad:
        shutil.rmtree(top)
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
