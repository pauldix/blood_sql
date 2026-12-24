#!/usr/bin/env python3
"""Compares ALP pages with DataFusion's, in both directions. pyarrow does not know the encoding.

  python3 -I scripts/parquet_alp.py SITE TOOL

SITE is a directory that holds the packages datafusion (56 or later), pyarrow and numpy; TOOL is pkg/parquet_tool,
built. DataFusion and the tool each write the same floats in ALP with several settings. The tool must print the same
from DataFusion's files as from a file in PLAIN, and DataFusion must read the same bits from the tool's files.
"""
import os
import subprocess
import sys
import tempfile

sys.path.insert(0, sys.argv[1])
import datafusion  # noqa: E402
import numpy as np  # noqa: E402
import pyarrow as pa  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402

TOOL = os.path.abspath(sys.argv[2])
ROWS = 60000


def table():
    r = np.random.default_rng(7)
    n = ROWS
    columns = {
        "cents": np.round(r.uniform(-1000, 1000, n), 2),
        "rough": r.normal(size=n),
        "mixed": np.where(r.random(n) < 0.1, r.normal(size=n), np.round(r.uniform(0, 5, n), 3)),
        "whole": r.integers(-(10**12), 10**12, n).astype("f8"),
        "wide": np.round(r.uniform(-1, 1, n), 1) * 10.0 ** r.integers(-20, 20, n),
        "bits": r.integers(0, 2**64, n, dtype="u8").view("f8"),
        "same": np.full(n, 0.1),
        "zeros": np.where(r.random(n) < 0.5, 0.0, -0.0),
        "cents4": np.round(r.uniform(-1000, 1000, n), 2).astype("f4"),
        "rough4": r.normal(size=n).astype("f4"),
        "bits4": r.integers(0, 2**32, n, dtype="u4").view("f4"),
    }
    out = {}
    for name, x in columns.items():
        out[name] = pa.array(x)
        out[name + "_null"] = pa.array(x, mask=r.random(n) < 0.3)
    out["nothing"] = pa.nulls(n, pa.float64())
    return pa.table(out)


def dump(path, *how):
    return subprocess.run([TOOL, "dump", path, *how], check=True, capture_output=True).stdout


def same_bits(a, b):
    u = "u4" if pa.types.is_float32(a.type) else "u8"
    x, y = (c.drop_null().to_numpy().view(u) for c in (a, b))
    return a.is_null().equals(b.is_null()) and np.array_equal(x, y)


def main():
    failed = 0
    with tempfile.TemporaryDirectory() as d:
        plain = os.path.join(d, "plain.parquet")
        t = table()
        pq.write_table(t, plain, use_dictionary=False, compression="none")
        theirs = {
            "v1": "'format.dictionary_enabled' false",
            "v2": "'format.dictionary_enabled' false, 'format.writer_version' '2.0'",
            "small": "'format.dictionary_enabled' false, 'format.data_page_row_count_limit' 1500",
            "dictionary": "'format.dictionary_enabled' true",
        }
        ctx = datafusion.SessionContext()
        ctx.register_parquet("t", plain)
        for name, options in theirs.items():
            f = os.path.join(d, "theirs_%s.parquet" % name)
            ctx.sql("COPY (SELECT * FROM t) TO '%s' STORED AS PARQUET OPTIONS (%s, 'format.encoding' 'alp')" % (f, options)).collect()
            for how in (["8192"], ["777"], ["8192", "13"]):
                ok = dump(f, *how) == dump(plain, *how)
                failed += not ok
                print("read ", name, " ".join(how), "same" if ok else "DIFFERENT")
        ours = {
            "v1": ["dictionary=false"],
            "v2": ["dictionary=false", "version_2=true"],
            "small": ["dictionary=false", "data_page_rows=1500", "write_batch_size=100"],
            "dictionary": [],
        }
        for name, options in ours.items():
            f = os.path.join(d, "ours_%s.parquet" % name)
            subprocess.run([TOOL, "copy", plain, f, "encoding=alp", *options], check=True)
            one = datafusion.SessionContext(datafusion.SessionConfig().with_target_partitions(1))
            one.register_parquet("t", f)
            got = pa.Table.from_batches(one.sql("SELECT * FROM t").collect())
            bad = [c for c in t.column_names if not same_bits(t[c].combine_chunks(), got[c].combine_chunks())]
            failed += len(bad) > 0
            print("write", name, "DIFFERENT: " + ", ".join(bad) if bad else "same")
    return 1 if failed else 0


sys.exit(main())
