#!/usr/bin/env python3
"""Reads damaged files with the shell. Each has to give an SQL error or a result, within limits on time and memory.

  bench/damage.py [parquet encrypted arrow csv json avro sql] [--seed N] [--cases N] [--jobs N] [--out DIR] [--check]
  bench/damage.py --replay FILE.sql...

A case is a small valid file with a few changes: cut off, bytes flipped, removed, added or copied, numbers replaced by
extreme ones, and changes that know the format, such as a wrong number in the footer of a Parquet file whose length is
right again, or another type in the schema of an Avro file. `sql` makes damaged and hostile statements instead of files.
A seed always makes the same cases.

What counts as a finding: a trap or a signal, more than 10 seconds, and more than 3 GB of memory. Findings with the same
place in the code are one, and its smallest file stays in DIR (default: damage/ in the temporary directory).
With --check, results of damaged files that differ from those of the intact file are compared with pyarrow's for Parquet and
Arrow, and with DataFusion's for the others; those that it refuses or reads differently are listed, for a person to look at.
An encrypted file tells of every change, so there a different result alone is listed.
Exit status 1 if there was a finding. The shell is target/bench_cli, or the one that BLOOD_SQL_CLI names.
"""
import argparse
import collections
import concurrent.futures
import glob
import json
import os
import random
import re
import resource
import subprocess
import sys
import tempfile
import time

HERE = os.path.dirname(os.path.abspath(__file__))
REF = os.environ.get("BLOOD_SQL_REF", os.path.expanduser("~/blood_sql_ref"))
CLI = os.environ.get("BLOOD_SQL_CLI", os.path.join(HERE, "..", "target", "bench_cli"))
sys.dont_write_bytecode = True
sys.path.insert(0, REF + "/df_site")
import pyarrow as pa  # noqa: E402
import pyarrow.csv  # noqa: E402
import pyarrow.ipc  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402

FORMATS = ["parquet", "encrypted", "arrow", "csv", "json", "avro", "sql"]
SECONDS, MEMORY = 10, 3 << 30
EXTREMES = [0, 1, 0x7F, 0x80, 0xFF, 0x7FFF, 0xFFFF, 0x7FFFFFFF, 0x80000000, 0xFFFFFFFF, 0x7FFFFFFFFFFFFFFF, 1 << 63, (1 << 64) - 1,
            1 << 40, (1 << 63) - 7, (1 << 31) - 7]


# ---------------------------------------------------------------- intact files

def tables(rng):
    """Small tables of many types, all with as many rows."""
    n = 60
    def col(make, nulls=0.2):
        return [None if rng.random() < nulls else make() for _ in range(n)]
    ints = lambda: rng.randrange(-1000, 1000)
    text = lambda: rng.choice(["", "a", "blood", "a longer text than twelve bytes", "\u00e4\u00f6\u00fc", "x" * 40])
    yield pa.table({"a": pa.array(range(n), pa.int64()), "b": pa.array(col(ints), pa.int32()), "c": pa.array(col(text)),
                    "d": pa.array(col(rng.random), pa.float64()), "e": pa.array(col(lambda: rng.random() < 0.5))})
    yield pa.table({"a": pa.array(range(n), pa.timestamp("us", "UTC")), "b": pa.array(col(ints), pa.date32()),
                    "c": pa.array(col(lambda: text().encode()), pa.binary()), "d": pa.array(col(rng.random), pa.float32()),
                    "e": pa.array(col(ints), pa.int64()).cast(pa.decimal128(30, 0)), "f": pa.array(col(ints), pa.int16())})
    yield pa.table({"a": pa.array(range(n), pa.uint32()), "b": pa.array(col(lambda: [text() for _ in range(rng.randrange(4))]), pa.list_(pa.string())),
                    "c": pa.array(col(lambda: {"x": ints(), "y": text()}), pa.struct([("x", pa.int64()), ("y", pa.string())])),
                    "d": pa.array(col(lambda: [(text(), ints())]), pa.map_(pa.string(), pa.int32()))})
    yield pa.table({"a": pa.array(col(text)).dictionary_encode(), "b": pa.array(range(n), pa.int64()),
                    "c": pa.array(col(lambda: b"0123456789abcdef"), pa.binary(16)), "d": pa.array(col(text), pa.large_string())})


def checkout(patterns, most=100_000):
    found = [p for q in patterns for p in glob.glob(REF + "/datafusion/" + q, recursive=True)]
    # The large map has 2 GB of text in 4 KB, so it takes too much memory without any damage.
    return [p for p in sorted(found) if os.path.isfile(p) and os.path.getsize(p) <= most and "large_string_map" not in p]


def intact(kind, temp):
    """Paths of the files to damage."""
    rng = random.Random(7)
    out = []
    def path():
        out.append("%s/intact_%d.%s" % (temp, len(out), kind))
        return out[-1]
    if kind == "parquet":
        plain = {0: {"a": "DELTA_BINARY_PACKED", "b": "DELTA_BINARY_PACKED", "c": "DELTA_BYTE_ARRAY", "d": "BYTE_STREAM_SPLIT", "e": "RLE"},
                 1: {"a": "DELTA_BINARY_PACKED", "c": "DELTA_LENGTH_BYTE_ARRAY", "d": "BYTE_STREAM_SPLIT"}}
        for i, t in enumerate(tables(rng)):
            for k, codec in enumerate(["none", "snappy", "gzip", "zstd", "brotli", "lz4"]):
                encodings = {"column_encoding": plain[i], "use_dictionary": False} if k == 0 and i in plain else {}
                pq.write_table(t, path(), compression=codec, data_page_version="2.0" if (i + k) % 2 else "1.0", row_group_size=30,
                               max_rows_per_page=10, write_page_index=k % 3 != 2, write_page_checksum=k % 2 == 0,
                               bloom_filter_options={"a": {"ndv": 30, "fpp": 0.05}} if i == 0 else None, **encodings)
        out += checkout(["parquet-testing/data/*.parquet", "datafusion/core/tests/data/**/*.parquet"])
    elif kind == "encrypted":
        # Nobody here reads AES_GCM_CTR_V1, so its file would only show one error.
        out += checkout(["parquet-testing/data/%s.parquet.encrypted" % x for x in ["uniform_encryption", "encrypt_columns_and_footer"]])
        for i, t in enumerate(tables(rng)):
            plain, made = "%s/plain_%d.parquet" % (temp, i), "%s/uniform_%d.encrypted" % (temp, i)
            pq.write_table(t, plain)
            sql = "copy (select * from '%s') to '%s' stored as parquet options ('format.crypto.file_encryption.%s' '%s')"
            subprocess.run([CLI, sql % (plain, made, KEYS[0][0], KEYS[0][1].hex())], check=True, stdout=subprocess.DEVNULL)
            out.append(made)
    elif kind == "arrow":
        for t in tables(rng):
            for codec in [None, "lz4", "zstd"]:
                for make in [pa.ipc.new_file, pa.ipc.new_stream]:
                    with make(path(), t.schema, options=pa.ipc.IpcWriteOptions(compression=codec)) as w:
                        w.write_table(t, max_chunksize=30)
        out += checkout(["testing/data/arrow-ipc-stream/integration/1.0.0-littleendian/*.arrow_file",
                         "testing/data/arrow-ipc-stream/integration/1.0.0-littleendian/*.stream",
                         "testing/data/arrow-ipc-stream/integration/2.0.0-compression/*.arrow_file"])
    elif kind == "csv":
        for i, t in enumerate(tables(rng)):
            if i < 2:
                pa.csv.write_csv(t.drop_columns(["c"]) if i else t, path())
        out += checkout(["datafusion/core/tests/data/*.csv"], 20_000)
    elif kind == "json":
        for i, t in enumerate(tables(rng)):
            with open(path(), "w") as f:
                for r in t.to_pylist():
                    f.write(json.dumps(r, default=str) + "\n")
        out += checkout(["datafusion/core/tests/data/*.json"], 20_000)
    elif kind == "avro":
        out += checkout(["testing/data/avro/*.avro"])
    return out


# ---------------------------------------------------------------- damage

def varint(x):
    out = bytearray()
    while x > 127:
        out.append(x & 127 | 128)
        x >>= 7
    return bytes(out + bytes([x]))


def damage_bytes(b, rng, lo=0, hi=None):
    """One change within b[lo:hi]."""
    lo, hi = max(lo, 0), len(b) if hi is None else hi
    if hi <= lo:
        return b
    at = rng.randrange(lo, hi)
    n = rng.choice([1, 1, 2, 4, 8, 16, 100])
    way = rng.randrange(9)
    if way == 0:
        return b[:at]
    if way in (1, 2):
        return b[:at] + bytes([b[at] ^ 1 << rng.randrange(8)]) + b[at + 1:]
    if way == 3:
        return b[:at] + bytes([rng.randrange(256)]) + b[at + 1:]
    if way in (4, 5):
        size = rng.choice([1, 2, 4, 4, 8, 8])
        at -= (at - lo) % size
        return b[:at] + (rng.choice(EXTREMES) % (1 << 8 * size)).to_bytes(size, "little") + b[at + size:]
    if way == 6:
        return b[:at] + b[at + n:]
    if way == 7:
        return b[:at] + rng.randbytes(n) + b[at:]
    other = rng.randrange(lo, hi)
    return b[:at] + b[other:other + n] + b[at + n:]


def damage_parquet(b, rng, others):
    """The footer matters most; half of the changes keep its length right."""
    size = int.from_bytes(b[-8:-4], "little") if len(b) > 12 else 0
    start = len(b) - 8 - size
    if start < 4 or size == 0 or rng.random() < 0.3:
        return damage_bytes(b, rng)
    body, footer = b[:start], b[start:-8]
    way = rng.random()
    if way < 0.1:
        o = rng.choice(others)
        with open(o, "rb") as f:
            x = f.read()
        k = int.from_bytes(x[-8:-4], "little")
        footer = x[-8 - k:-8]
    elif way < 0.6:
        at = rng.randrange(len(footer))
        footer = footer[:at] + varint(rng.choice(EXTREMES)) + footer[at + rng.randrange(1, 4):]
    else:
        footer = damage_bytes(footer, rng)
    return body + footer + len(footer).to_bytes(4, "little") + b"PAR1"


def damage_encrypted(b, rng, others):
    """Anywhere, or the last bytes: the length of the encrypted footer, and what says that it is one."""
    way = rng.random()
    if way < 0.2:
        return damage_bytes(b, rng, len(b) - 60)
    if way < 0.3:
        with open(rng.choice(others), "rb") as f:
            x = f.read()
        # Both files begin alike: earlier it would be all of the other one.
        if min(len(b), len(x)) > 64:
            at = rng.randrange(64, min(len(b), len(x)))
            return b[:at] + x[at:]
    return damage_bytes(b, rng)


def damage_arrow(b, rng, others):
    """Half of the changes are in the messages' metadata: near the start, or near the end of a file."""
    way = rng.random()
    if way < 0.25:
        return damage_bytes(b, rng, 0, min(len(b), 1500))
    if way < 0.5:
        return damage_bytes(b, rng, max(0, len(b) - 1500))
    return damage_bytes(b, rng)


def damage_avro(b, rng, others):
    """Sometimes change the schema, and keep its length right."""
    at = b.find(b"avro.schema")
    if at < 0 or rng.random() < 0.5:
        return damage_bytes(b, rng, 0, None if rng.random() < 0.5 else min(len(b), 1000))
    at += 11
    size = shift = 0
    while at < len(b):
        c = b[at]
        size |= (c & 127) << shift
        at, shift = at + 1, shift + 7
        if c < 128:
            break
    size >>= 1
    schema = b[at:at + size]
    types = [b'"int"', b'"long"', b'"string"', b'"bytes"', b'"boolean"', b'"double"', b'"float"', b'"null"', b'"fixed"', b'"enum"',
             b'"record"', b'"array"', b'"map"', b'"decimal"', b'"date"', b'"uuid"', b'"duration"', b'"timestamp-micros"']
    found = [m for m in re.finditer(rb'"[\w-]+"|\d+', schema)]
    if found and rng.random() < 0.7:
        m = rng.choice([m for m in found if m.group() in types or m.group().isdigit()] or found)
        new = str(rng.choice(EXTREMES + [-1])).encode() if m.group().isdigit() else rng.choice(types)
        schema = schema[:m.start()] + new + schema[m.end():]
    else:
        schema = damage_bytes(schema, rng)
    k = b.rfind(b"avro.schema", 0, at) + 11
    return b[:k] + varint(2 * len(schema)) + schema + b[at + size:]


def damage_text(b, rng, others):
    if rng.random() < 0.4 or not b:
        return damage_bytes(b, rng)
    at = rng.randrange(len(b))
    new = rng.choice([b'"', b'""', b"\n", b"\r", b",", b",,,,", b"\\", b"{", b"}", b"[", b"]", b":", b"\0", b"\xff", b"\xef\xbb\xbf", b"null",
                      b"1e999", b"-", b"99999999999999999999999999", b"1e-400", b"\\u0000", b"\\ud800", b"NaN", b"true", b"[" * 5000,
                      b'{"a":' * 3000, b"9" * 5000, b'"' * 999, b"0000-00-00", b"9999999-12-31", b"\t", b" "])
    return b[:at] + new + b[at + rng.choice([0, 0, 1, 5]):]


DAMAGE = {"parquet": damage_parquet, "encrypted": damage_encrypted, "arrow": damage_arrow, "avro": damage_avro, "csv": damage_text, "json": damage_text}

STATEMENTS = [
    "select a, sum(b) over (partition by a order by b rows between 1 preceding and current row) from (values (1, 2), (3, 4)) t(a, b)",
    "with recursive r as (select 1 as n union all select n + 1 from r where n < 5) select * from r where n in (1, 2, 3)",
    "select case when a > 1 then 'x' else cast(a as varchar) end, date '2020-01-31' + interval '1 month' from (values (1), (2)) t(a)",
    "select t.a, u.b from (values (1)) t(a) left join (values (1, 2.50)) u(a, b) on t.a = u.a order by 1 desc limit 3 offset 0",
    "select substr('hello', 2, 3), array_slice([1, 2, 3], 1, 2), round(1.2345, 2), 7 % 3, 1 << 2, regexp_replace('abc', 'b+', 'x')",
    "select approx_percentile_cont(0.5) within group (order by a), count(distinct a) from (values (1), (2)) t(a) group by a having count(*) > 0",
]
WORDS = ["select", "from", "(", ")", ",", "'", '"', "*", "0", "-", "null", "over", "group by", "9223372036854775807", "9223372036854775808", "-9223372036854775808",
         "1e400", "99999999999999999999999999999999999999999999", "0x", "''", "interval", "cast(", "as decimal(76, 76))", "::int", "::decimal(38, 38)", "[", "]", ";", "--", "/*",
         ".", "..", "$1", "?", "\u20ac", "\0", "in", "not", "between", "and", "limit", "offset", "repeat('x', 1000000000)", "generate_series(1, 9223372036854775807)", "lpad('a', 2147483647)"]


def deep(rng):
    """Statements that are deep or long."""
    n = rng.choice([40, 200, 2000, 20000])
    return rng.choice([
        lambda: "select " + "(" * n + "1" + ")" * n,
        lambda: "select " + "-" + " -" * n + "1",
        lambda: "select " + "not " * n + "true",
        lambda: "select " + "1+" * n + "1",
        lambda: "select " + "1 = 1 and " * n + "true",
        lambda: "select 'a'" + " || 'b'" * n,
        lambda: "select " + "[" * n + "1" + "]" * n,
        lambda: "select " + "abs(" * n + "1" + ")" * n,
        lambda: "select " + "case when true then " * n + "1" + " end" * n,
        lambda: "select * from " + "(select * from " * n + "(values (1)) t" + ") t" * n,
        lambda: "select 1" + " union all select 1" * min(n, 2000),
        lambda: "select 1 where 1 in (" + ",".join(map(str, range(n))) + ")",
        lambda: "select " + ",".join(["1 as c%d" % i for i in range(min(n, 5000))]),
        lambda: "values " + ",".join(["(%d)" % i for i in range(n)]),
        lambda: "select 1" + "::bigint" * n,
        lambda: "select " + "9" * n,
        lambda: "select '" + "x" * n * 50 + "'",
        lambda: "with " + ", ".join("t%d as (select * from %s)" % (i, "t%d" % (i - 1) if i else "(values (1)) x") for i in range(min(n, 200))) + " select * from t%d" % (min(n, 200) - 1),
        lambda: "select " + "/*" * n + "*/" * n + " 1",
        lambda: "select a" + "[1]" * n + " from (values ([1])) t(a)",
        lambda: "select 1 where " + "exists (select 1 where " * min(n, 2000) + "true" + ")" * min(n, 2000),
        lambda: "select 'a' like '" + "%a" * n + "'",
        lambda: "select regexp_like('aaaaaaaaaaaaaaaaaaaaaaaaaaaa', '" + "(a*)*" * min(n, 200) + "b')",
        lambda: "select regexp_like('a', '" + "(" * n + "a" + ")" * n + "')",
        lambda: "select regexp_like('a', 'a{%d}{%d}')" % (n, n),
        lambda: "select 1 from (values (1)) t(a)" + "".join(" join (values (1)) t%d(a) using (a)" % i for i in range(min(n, 200))),
        lambda: "select arrow_cast(null, '" + "List(" * n + "Int8" + ")" * n + "')",
    ])()


def damage_sql(rng):
    if rng.random() < 0.3:
        return deep(rng)
    s = rng.choice(STATEMENTS)
    for _ in range(rng.choice([1, 1, 2, 3])):
        parts = re.findall(r"\w+|\s+|.", s) or [""]
        at = rng.randrange(len(parts))
        way = rng.randrange(5)
        if way == 0:
            del parts[at]
        elif way == 1:
            parts.insert(at, " %s " % rng.choice(WORDS))
        elif way == 2:
            parts[at] = rng.choice(WORDS)
        elif way == 3:
            other = rng.randrange(len(parts))
            parts[at], parts[other] = parts[other], parts[at]
        else:
            parts = parts[:at]
        s = "".join(parts)
    return s


# ---------------------------------------------------------------- running

def columns(path, kind):
    """The names of the intact file's columns, as far as they are easy to know."""
    if kind == "parquet":
        return pq.read_schema(path).names
    if kind == "encrypted":
        return ["a", "b", "c", "d"] if "uniform_" in path and "encryption" not in path else ["double_field", "float_field", "int32_field", "ba_field"]
    if kind == "arrow":
        try:
            return pa.ipc.open_file(path).schema.names
        except pa.ArrowInvalid:
            return pa.ipc.open_stream(path).schema.names
    with open(path, "rb") as f:
        head = f.read(5000).decode("latin-1")
    if kind == "csv":
        return [x.strip('"') for x in re.split("[,|;]", head.splitlines()[0])]
    if kind == "json":
        return list(json.loads(head.splitlines()[0]))
    return re.findall(r'"name" ?: ?"(\w+)"', head)[1:]


KEYS = [("footer_key_as_hex", b"0123456789012345"), ("column_key_as_hex::double_field", b"1234567890123450"),
        ("column_key_as_hex::float_field", b"1234567890123451")]


def table_of(kind, path):
    if kind != "encrypted":
        return "create external table t stored as %s location '%s';\n" % (kind, path)
    keys = KEYS[:1] if "uniform" in path else KEYS
    options = ", ".join("'format.crypto.file_decryption.%s' '%s'" % (k, v.hex()) for k, v in keys)
    return "create external table t stored as parquet location '%s' options (%s);\n" % (path, options)


def everything_in(kind, path):
    """All that has to be right: a file with keys for columns does not encrypt the others."""
    return "select %s from t;\n" % ("*" if kind != "encrypted" or "uniform" in path else "double_field, float_field")


def script(rng, kind, path, names):
    """(SQL, whether it reads everything)"""
    s = table_of(kind, path)
    way = rng.random()
    if way < 0.6:
        return s + everything_in(kind, path), True
    c = '"%s"' % rng.choice(names)
    if way < 0.7:
        return s + "select count(*) from t;\n", False
    if way < 0.85:
        return s + "select * from t where %s %s;\n" % (c, rng.choice(["= 7", "> 20", "is null", "< 10 limit 3", "in (1, 59)"])), False
    return s + "select %s, count(*) from t group by %s order by %s limit 5;\nselect min(%s), max(%s) from t;\n" % (c, c, c, c, c), False


def limits():
    resource.setrlimit(resource.RLIMIT_AS, (MEMORY, MEMORY))
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))


def shell(sql_path, out_path):
    """Runs a script: (class, message, peak MB). The class is ok, error, trap, memory, hang or signal."""
    with open(out_path, "wb") as out, open(out_path + ".err", "wb") as err:
        p = subprocess.Popen([CLI, "--format", "arrow", "-f", sql_path], stdin=subprocess.DEVNULL, stdout=out, stderr=err,
                             preexec_fn=limits, env=dict(os.environ, BLOOD_THREADS="2"))
        end = time.time() + SECONDS
        while True:
            pid, status, used = os.wait4(p.pid, os.WNOHANG)
            if pid:
                break
            if time.time() > end:
                p.kill()
                _, status, used = os.wait4(p.pid, 0)
                p.returncode = -9
                return "hang", "more than %d s" % SECONDS, used.ru_maxrss // 1024
            time.sleep(0.002)
        p.returncode = code = os.waitstatus_to_exitcode(status)
    with open(out_path + ".err", "rb") as f:
        text = f.read(20000).decode(errors="replace")
    os.unlink(out_path + ".err")
    peak = used.ru_maxrss // 1024
    if code == 0:
        return "ok", "", peak
    if code == 1 and "blood trap" not in text:
        # An empty message, or one that blames the engine, is no answer for a user.
        return "error", text, peak
    if "out_of_memory" in text:
        return "memory", text, peak
    return ("trap" if "blood trap" in text else "signal"), text or "exit status %d" % code, peak


def place(what, text):
    """What makes two findings the same: the kind of trap and the innermost functions of the engine."""
    head = re.search(r"blood trap: (\w+)|(stack overflow)", text)
    frames = [re.sub(r"_[0-9a-f]{20,}$", "", f) for f in re.findall(r"#\d+ (\S+) \(", text)]
    frames = [f for f in frames if not re.match(r"std\.rt|__blood|std_", f)]
    return "%s %s in %s" % (what, (head.group(1) or head.group(2)) if head else text[:80], " < ".join(frames[:3]))


READER = r"""
import os, sys; sys.path.insert(0, sys.argv[1])
import pyarrow as pa, pyarrow.ipc, pyarrow.parquet as pq
def text(c):
    try: return [repr(x) for x in c.to_pylist()]
    except (ValueError, OverflowError): return [repr(x) for x in c.cast(pa.int64()).to_pylist()]
def shown(path):
    # The shell writes nothing at all for a table without columns.
    with open(path, "rb") as f: return pa.ipc.open_stream(f).read_all() if os.path.getsize(path) else pa.table({})
kind, path, ours = sys.argv[2:]
if kind == "sql":
    import datafusion
    c = datafusion.SessionContext()
    for s in open(path, encoding="utf-8").read().split(";\n"):
        if s.strip(): r = c.sql(s).to_arrow_table()
a = shown(ours)
if kind == "sql": b = r
elif kind == "same": b = shown(path)
elif kind == "parquet": b = pq.ParquetFile(path, page_checksum_verification=True).read()
else:
    try: b = pa.ipc.open_file(path).read_all()
    except pa.ArrowInvalid: b = pa.ipc.open_stream(path).read_all()
b.validate(full=True)
if a.num_columns != b.num_columns or a.num_rows != b.num_rows:
    print("differs: %d columns and %d rows, there %d and %d" % (a.num_columns, a.num_rows, b.num_columns, b.num_rows))
else:
    bad = [f.name for i, f in enumerate(b.schema) if text(a.column(i)) != text(b.column(i))]
    print("differs in " + ", ".join(bad) if bad else "equal")
"""


def compare(kind, path, ours):
    """What pyarrow says of a damaged file, in a process of its own because it can crash."""
    try:
        p = subprocess.run([sys.executable, "-I", "-c", READER, REF + "/df_site", kind, path, ours], capture_output=True, text=True, timeout=60)
    except subprocess.TimeoutExpired:
        return "no answer"
    return p.stdout.strip() or "refused: " + (p.stderr.strip().splitlines() or ["crash"])[-1][:200]


class Runner:
    def __init__(self, o, temp):
        self.o, self.temp = o, temp
        self.sources, self.names, self.whole = {}, {}, {}
        for kind in o.formats:
            if kind != "sql":
                self.sources[kind] = intact(kind, temp)
                for p in self.sources[kind]:
                    try:
                        self.names[p] = columns(p, kind) or ["a"]
                    except Exception:
                        self.names[p] = ["a"]

    def case(self, kind, i):
        """(kind, class, message, MB, files, note)"""
        rng = random.Random("%s %d %d" % (kind, self.o.seed, i))
        base = "%s/%s_%d_%d" % (self.temp, kind, self.o.seed, i)
        sql_path, note, everything, path = base + ".sql", "", False, None
        if kind == "sql":
            sql = damage_sql(rng)
        else:
            source = rng.choice(self.sources[kind])
            with open(source, "rb") as f:
                b = f.read()
            for _ in range(rng.choice([1, 1, 1, 2, 3])):
                b = DAMAGE[kind](b, rng, self.sources[kind])
            path = "%s%s.%s" % (base, "_uniform" if "uniform" in source else "", "parquet" if kind == "encrypted" else kind)
            with open(path, "wb") as f:
                f.write(b)
            sql, everything = script(rng, kind, path, self.names[source])
            sql = "-- made from %s\n" % os.path.basename(source) + sql
        with open(sql_path, "w", encoding="utf-8") as f:
            f.write(sql)
        what, text, peak = shell(sql_path, base + ".out")
        if what == "ok" and everything and self.o.check and kind != "sql":
            whole = "%s/whole_%s" % (self.temp, os.path.basename(source))
            if not os.path.exists(whole):
                with open(base + ".whole", "w") as f:
                    f.write(table_of(kind, source) + everything_in(kind, source))
                shell(base + ".whole", base + ".whole.out")
                os.replace(base + ".whole.out", whole)
                os.unlink(base + ".whole")
            if compare("same", whole, base + ".out") != "equal":
                if kind == "encrypted":
                    # A file without any bytes has no rows, for DataFusion too.
                    note = "differs from the intact file" if os.path.getsize(path) else ""
                else:
                    note = compare(kind if kind in ("parquet", "arrow") else "sql", path if kind in ("parquet", "arrow") else sql_path, base + ".out")
                note = "" if note == "equal" else note
        os.unlink(base + ".out")
        files = [f for f in (sql_path, path) if f]
        if what in ("ok", "error") and not note:
            for f in files:
                os.unlink(f)
            files = []
        return kind, what, text, peak, files, note


def main():
    a = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    a.add_argument("formats", nargs="*", metavar="FORMAT")
    a.add_argument("--seed", type=int, default=1)
    a.add_argument("--cases", type=int, default=1000, help="for each format")
    a.add_argument("--jobs", type=int, default=4)
    a.add_argument("--out", default=os.path.join(tempfile.gettempdir(), "damage"))
    a.add_argument("--check", action="store_true")
    a.add_argument("--errors", action="store_true", help="also print the kinds of errors")
    a.add_argument("--replay", nargs="+", metavar="FILE")
    o = a.parse_args()
    if set(o.formats) - set(FORMATS):
        a.error("formats are " + ", ".join(FORMATS))
    o.formats = o.formats or FORMATS
    os.makedirs(o.out, exist_ok=True)
    if o.replay:
        for p in o.replay:
            what, text, peak = shell(p, o.out + "/replay.out")
            print("%s: %s, %d MB\n%s" % (p, what, peak, text))
        return
    findings, counts, silent, errors = {}, collections.defaultdict(collections.Counter), [], collections.Counter()
    biggest = collections.Counter()
    with tempfile.TemporaryDirectory(dir=o.out) as temp:
        r = Runner(o, temp)
        with concurrent.futures.ThreadPoolExecutor(o.jobs) as pool:
            for kind, what, text, peak, files, note in pool.map(lambda x: r.case(*x), [(k, i) for k in o.formats for i in range(o.cases)]):
                counts[kind][what] += 1
                biggest[kind] = max(biggest[kind], peak)
                keep = None
                if what == "error":
                    errors[kind + ": " + re.sub(r"/\S+|\d+", "_", text.strip())[:160]] += 1
                elif what != "ok":
                    key = kind + ": " + place(what, text)
                    size = sum(os.path.getsize(f) for f in files)
                    if key not in findings or size < findings[key][1]:
                        keep = "finding_%d" % (list(findings).index(key) if key in findings else len(findings))
                        findings[key] = [findings.get(key, [0])[0], size, text, keep]
                    findings[key][0] += 1
                elif note:
                    counts[kind]["other rows"] += 1
                    keep = "rows_%d" % len(silent)
                    silent.append((kind, note, keep))
                for f in files:
                    if keep:
                        to = "%s/%s%s" % (o.out, keep, os.path.splitext(f)[1])
                        if f.endswith(".sql"):
                            with open(f, encoding="utf-8") as g:
                                s = g.read()
                            with open(to, "w", encoding="utf-8") as g:
                                g.write(s.replace(os.path.splitext(f)[0], "%s/%s" % (o.out, keep)))
                            os.unlink(f)
                        else:
                            os.replace(f, to)
                    else:
                        os.unlink(f)
    for key, (n, _, _, name) in sorted(findings.items(), key=lambda x: -x[1][0]):
        print("%5d  %s\n       %s/%s.sql" % (n, key, o.out, name))
    for kind, note, name in silent:
        print("rows   %s: %s   %s/%s.sql" % (kind, note, o.out, name))
    if o.errors:
        for e, n in errors.most_common():
            print("%5d  %s" % (n, e.replace("\n", " ")))
    for kind in o.formats:
        print("%-8s seed %d: %d cases, %s; at most %d MB" % (kind, o.seed, o.cases, ", ".join("%d %s" % (n, w) for w, n in counts[kind].most_common()), biggest[kind]))
    sys.exit(1 if findings else 0)


if __name__ == "__main__":
    main()
