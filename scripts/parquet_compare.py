#!/usr/bin/env python3
"""Compares parquet_tool with pyarrow.

  python3 -I scripts/parquet_compare.py SITE TOOL read [--batch N] [--every N] [--keep] FILE...
  python3 -I scripts/parquet_compare.py SITE TOOL write [--set OPTION=VALUE]... [--duckdb CLI] FILE...

SITE is the directory that holds the pyarrow package. Every column of every file is printed by both and
compared line by line. Files that only one side can read are listed. With `write`, the tool first rewrites the
file, and pyarrow must read the same from the copy as from the original; so must the tool, and DuckDB must be
able to read all of it.
"""
import os
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor

sys.path.insert(0, sys.argv[1])
import pyarrow as pa  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402
import pyarrow.types as pt  # noqa: E402


def signed_hex(x, digits):
    return format(x & ((1 << (4 * digits)) - 1), "0%dx" % digits)


def lines(a):
    """The rows of an array as text, in the form of parquet_tool."""
    t = a.type
    if isinstance(t, pa.BaseExtensionType):
        return lines(a.storage)
    if pt.is_dictionary(t):
        return lines(a.dictionary_decode())
    if pt.is_null(t):
        return ["~"] * len(a)
    if pt.is_boolean(t):
        return ["~" if x is None else "t" if x else "f" for x in a.to_pylist()]
    if pt.is_floating(t):
        w = t.bit_width
        u = a.view({16: pa.uint16(), 32: pa.uint32(), 64: pa.uint64()}[w]).to_pylist()
        return ["~" if x is None else format(x, "0%dx" % (w // 4)) for x in u]
    if pt.is_integer(t):
        return ["~" if x is None else str(x) for x in a.to_pylist()]
    if pt.is_decimal(t):
        digits = 64 if t.bit_width == 256 else 32
        out = []
        for x in a.to_pylist():
            if x is None:
                out.append("~")
                continue
            sign, ds, exp = x.as_tuple()
            n = int("".join(map(str, ds)) or "0") * 10 ** (exp + t.scale)
            out.append(signed_hex(-n if sign else n, digits))
        return out
    if pt.is_interval(t):
        return ["~" if x is None else "%dm%dd%d" % (x.months, x.days, x.nanoseconds) for x in a.to_pylist()]
    if pt.is_temporal(t):
        return lines(a.view(pa.int32() if t.bit_width == 32 else pa.int64()))
    if pt.is_string(t) or pt.is_large_string(t):
        return lines(a.view(pa.large_binary() if pt.is_large_string(t) else pa.binary()))
    if pt.is_string_view(t):
        return lines(a.view(pa.binary_view()))
    if pt.is_binary(t) or pt.is_large_binary(t) or pt.is_fixed_size_binary(t) or pt.is_binary_view(t):
        return ["~" if x is None else "x" + x.hex() for x in a.to_pylist()]
    if pt.is_struct(t):
        cols = [lines(a.field(i)) for i in range(t.num_fields)]
        return ["{" + ",".join(c[i] for c in cols) + "}" if ok else "~" for i, ok in enumerate(a.is_valid().to_pylist())]
    if pt.is_map(t):
        ks, vs = lines(a.keys), lines(a.items)
        items = ["{%s,%s}" % kv for kv in zip(ks, vs)]
        base = a.offsets[0].as_py()
        off = [x - base for x in a.offsets.to_pylist()]
        return list_rows(a, items, off)
    if pt.is_fixed_size_list(t):
        items = lines(a.values)
        n = t.list_size
        return list_rows(a, items, [(i + a.offset) * n for i in range(len(a) + 1)])
    if pt.is_list(t) or pt.is_large_list(t):
        return list_rows(a, lines(a.values), a.offsets.to_pylist())
    raise NotImplementedError(str(t))


def list_rows(a, items, off):
    return ["[" + ",".join(items[off[i]:off[i + 1]]) + "]" if ok else "~" for i, ok in enumerate(a.is_valid().to_pylist())]


def reference(path, batch, every):
    f = pq.ParquetFile(path)
    out = []
    names = f.schema_arrow.names
    groups = [f.read_row_group(g) for g in range(f.num_row_groups)]
    for i, name in enumerate(names):
        out.append("# " + name)
        for g in groups:
            rows = []
            for c in g.column(i).chunks:
                rows += lines(c)
            out += rows[::every]
    return out


def show(s):
    return s if len(s) < 160 else s[:160] + "..."


def compare(tool, path, batch, every, keep):
    cmd = [tool, "dump", path, str(batch), str(every)] + (["keep"] if keep else [])
    p = subprocess.run(cmd, capture_output=True, timeout=600)
    err = p.stderr.decode("utf-8", "replace").strip()
    if p.returncode not in (0, 1):
        return "CRASH", "exit %d: %s" % (p.returncode, err[-300:])
    ours = None if p.returncode else p.stdout.decode("utf-8", "surrogateescape").splitlines()
    try:
        ref = reference(path, batch, every)
    except Exception as e:  # noqa: BLE001 - any failure of the reference is a result here
        why = "%s: %s" % (type(e).__name__, str(e).splitlines()[0] if str(e) else "")
        return ("both fail" if ours is None else "only ours reads"), "ours: %s | pyarrow: %s" % (err or "ok", why)
    if ours is None:
        return "ONLY PYARROW READS", err
    if ours == ref:
        return "same", "%d lines" % len(ref)
    for i, (x, y) in enumerate(zip(ours, ref)):
        if x != y:
            name = next((r for r in reversed(ref[:i + 1]) if r.startswith("# ")), "")
            return "DIFFERENT", "%s line %d\n    ours    %s\n    pyarrow %s" % (name, i, show(x), show(y))
    return "DIFFERENT", "%d lines, pyarrow has %d" % (len(ours), len(ref))


def rewrite(tool, path, sets, duck):
    with tempfile.TemporaryDirectory() as d:
        copy = os.path.join(d, "copy.parquet")
        p = subprocess.run([tool, "copy", path, copy] + sets, capture_output=True, timeout=600)
        err = p.stderr.decode("utf-8", "replace").strip()
        if p.returncode not in (0, 1):
            return "CRASH", "exit %d: %s" % (p.returncode, err[-300:])
        if p.returncode:
            return "not written", err
        try:
            before = reference(path, 0, 1)
        except Exception:  # noqa: BLE001
            before = None
        try:
            after = reference(copy, 0, 1)
        except Exception as e:  # noqa: BLE001
            return ("PYARROW CANNOT READ" if before is not None else "neither read"), "%s: %s" % (type(e).__name__, str(e).splitlines()[0])
        if before is not None and before != after:
            for i, (x, y) in enumerate(zip(before, after)):
                if x != y:
                    name = next((r for r in reversed(before[:i + 1]) if r.startswith("# ")), "")
                    return "DIFFERENT", "%s line %d\n    original %s\n    copy     %s" % (name, i, show(x), show(y))
            return "DIFFERENT", "%d lines, copy has %d" % (len(before), len(after))
        kind, what = compare(tool, copy, 1000, 1, False)
        if kind != "same":
            return "OURS " + kind.upper(), what
        if duck:
            q = "select count(*) from (select distinct * from '%s');" % copy
            r = subprocess.run([duck, "-csv", "-c", q], capture_output=True, text=True)
            if r.returncode:
                return "DUCKDB CANNOT READ", r.stderr.strip()[:300]
        return "same", what


def main():
    tool = sys.argv[2]
    args = sys.argv[4:]
    batch, every, keep, files = 8192, 1, False, []
    sets, duck = [], None
    while args:
        x = args.pop(0)
        if x == "--batch":
            batch = int(args.pop(0))
        elif x == "--every":
            every = int(args.pop(0))
        elif x == "--set":
            sets.append(args.pop(0))
        elif x == "--duckdb":
            duck = args.pop(0)
        elif x == "--keep":
            keep = True
        else:
            files.append(x)
    with ThreadPoolExecutor(4) as ex:
        if sys.argv[3] == "write":
            results = list(ex.map(lambda f: rewrite(tool, f, sets, duck), files))
        else:
            results = list(ex.map(lambda f: compare(tool, f, batch, every, keep), files))
    counts = {}
    for f, (kind, what) in zip(files, results):
        counts[kind] = counts.get(kind, 0) + 1
        if kind != "same":
            print("%s: %s\n  %s" % (f.split("parquet-testing/")[-1], kind, what))
    print(counts)
    return 1 if any(k.isupper() for k in counts) else 0


if __name__ == "__main__":
    sys.exit(main())
