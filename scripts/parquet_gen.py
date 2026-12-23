#!/usr/bin/env python3
"""Writes Parquet files that cover types, encodings, page versions and codecs, with pyarrow.

  python3 -I scripts/parquet_gen.py SITE OUT_DIR
"""
import decimal
import os
import random
import sys

sys.path.insert(0, sys.argv[1])
import pyarrow as pa  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402

out = sys.argv[2]
os.makedirs(out, exist_ok=True)
rnd = random.Random(7)
D = decimal.Decimal


def column(n, make, nulls):
    if nulls == 0:
        return [make(i) for i in range(n)]
    if nulls == 1:
        return [None] * n
    run, xs = 0, []
    # Runs of nulls and of values, so that both kinds of level runs occur.
    while len(xs) < n:
        k = rnd.choice([1, 1, 2, 3, 70, 700]) if nulls > 0.3 else rnd.choice([1, 2, 9])
        null = rnd.random() < nulls
        xs += [None if null else make(len(xs) + j) for j in range(k)]
        run += 1
    return xs[:n]


def text(k):
    return lambda i: "".join(rnd.choice("abcdefgh\u00e9\u4e2d") for _ in range(rnd.randrange(k)))


def dec(p, s):
    return lambda i: D(rnd.randrange(-10**p + 1, 10**p)).scaleb(-s)


decimal.getcontext().prec = 90
INT = {
    "i8": (pa.int8(), lambda i: rnd.randrange(-128, 128)),
    "i16": (pa.int16(), lambda i: rnd.randrange(-2**15, 2**15)),
    "i32": (pa.int32(), lambda i: rnd.randrange(-2**31, 2**31)),
    "i32seq": (pa.int32(), lambda i: i * 3),
    "i64": (pa.int64(), lambda i: rnd.randrange(-2**63, 2**63)),
    "i64small": (pa.int64(), lambda i: 10**12 + rnd.randrange(1000)),
    "u8": (pa.uint8(), lambda i: rnd.randrange(256)),
    "u16": (pa.uint16(), lambda i: rnd.randrange(2**16)),
    "u32": (pa.uint32(), lambda i: rnd.randrange(2**32)),
    "u64": (pa.uint64(), lambda i: rnd.randrange(2**64)),
    "date32": (pa.date32(), lambda i: rnd.randrange(-10000, 30000)),
    "time32s": (pa.time32("s"), lambda i: rnd.randrange(86400)),
    "time32ms": (pa.time32("ms"), lambda i: rnd.randrange(86400000)),
    "time64us": (pa.time64("us"), lambda i: rnd.randrange(86400 * 10**6)),
    "time64ns": (pa.time64("ns"), lambda i: rnd.randrange(86400 * 10**9)),
    "ts_s": (pa.timestamp("s"), lambda i: rnd.randrange(-10**9, 10**10)),
    "ts_ms": (pa.timestamp("ms", tz="UTC"), lambda i: rnd.randrange(-10**12, 10**13)),
    "ts_us": (pa.timestamp("us", tz="America/New_York"), lambda i: rnd.randrange(-10**15, 10**16)),
    "ts_ns": (pa.timestamp("ns"), lambda i: rnd.randrange(-10**18, 10**18)),
    "dur": (pa.duration("us"), lambda i: rnd.randrange(-10**12, 10**12)),
}
BYTES = {
    "str": (pa.string(), text(20)),
    "strlow": (pa.string(), lambda i: rnd.choice(["one", "two", "three", "", "a rather longer value than the others"])),
    "strsorted": (pa.string(), lambda i: "prefix/%08d" % i),
    "strlong": (pa.string(), lambda i: "xyz" * rnd.randrange(60)),
    "lstr": (pa.large_string(), text(9)),
    "bin": (pa.binary(), lambda i: rnd.randbytes(rnd.randrange(40))),
    "lbin": (pa.large_binary(), lambda i: rnd.randbytes(rnd.randrange(7))),
}
FIXED = {
    "fsb": (pa.binary(16), lambda i: rnd.randbytes(16)),
    "fsb3": (pa.binary(3), lambda i: rnd.randbytes(3)),
    "d9": (pa.decimal128(9, 2), dec(9, 2)),
    "d15": (pa.decimal128(15, 2), dec(15, 2)),
    "d38": (pa.decimal128(38, 10), dec(38, 10)),
    "d76": (pa.decimal256(76, 5), dec(76, 5)),
}
FLOAT = {
    "f32": (pa.float32(), lambda i: rnd.gauss(0, 1e6)),
    "f64": (pa.float64(), lambda i: rnd.gauss(0, 1e6)),
    "f64low": (pa.float64(), lambda i: rnd.randrange(50) / 4),
}
OTHER = {
    "bool": (pa.bool_(), lambda i: rnd.random() < 0.5),
    "boolrun": (pa.bool_(), lambda i: (i // 500) % 2 == 0),
    "nul": (pa.null(), lambda i: None),
}


def table(kinds, n, nulls):
    cols = {}
    for k, (t, make) in kinds.items():
        xs = column(n, make, nulls)
        try:
            a = pa.array(xs, type=t)
        except (pa.ArrowInvalid, pa.ArrowTypeError, TypeError):
            store = pa.int32() if t.bit_width == 32 else pa.int64()
            a = pa.array(xs, type=store).view(t)
        cols[k] = a
    if not nulls:
        return pa.table(list(cols.values()), schema=pa.schema([pa.field(k, a.type, nullable=a.null_count > 0) for k, a in cols.items()]))
    return pa.table(cols)


def nested(n):
    def ints():
        return None if rnd.random() < 0.1 else [None if rnd.random() < 0.2 else rnd.randrange(100) for _ in range(rnd.randrange(5))]

    def strs():
        return [None if rnd.random() < 0.2 else text(6)(0) for _ in range(rnd.randrange(4))]

    pt = pa.struct([("x", pa.int32()), ("y", pa.string())])
    rec = lambda: None if rnd.random() < 0.1 else {"x": rnd.choice([None, 1, 2]), "y": rnd.choice([None, "p", "qq"])}  # noqa: E731
    return pa.table({
        "li": pa.array([ints() for _ in range(n)], pa.list_(pa.int64())),
        "lli": pa.array([None if rnd.random() < 0.1 else [ints() for _ in range(rnd.randrange(4))] for _ in range(n)], pa.list_(pa.list_(pa.int64()))),
        "ls": pa.array([strs() for _ in range(n)], pa.large_list(pa.string())),
        "st": pa.array([rec() for _ in range(n)], pt),
        "lst": pa.array([None if rnd.random() < 0.1 else [rec() for _ in range(rnd.randrange(4))] for _ in range(n)], pa.list_(pt)),
        "stl": pa.array([None if rnd.random() < 0.1 else {"a": ints(), "b": rec(), "c": strs()} for _ in range(n)],
                        pa.struct([("a", pa.list_(pa.int32())), ("b", pt), ("c", pa.list_(pa.string()))])),
        "m": pa.array([None if rnd.random() < 0.1 else [(text(5)(0), rnd.choice([None, 1.5, 2.0])) for _ in range(rnd.randrange(4))] for _ in range(n)],
                      pa.map_(pa.string(), pa.float64())),
        "mm": pa.array([[(k, [(1, rec())]) for k in range(rnd.randrange(3))] for _ in range(n)], pa.map_(pa.int32(), pa.map_(pa.int64(), pt))),
        "big": pa.array([[rnd.randrange(9) for _ in range(rnd.choice([0, 1, 3000]) if i % 97 == 0 else 1)] for i in range(n)], pa.list_(pa.int32())),
        "after": pa.array(range(n)),
    })


count = 0


def write(name, t, **kw):
    global count
    count += 1
    pq.write_table(t, os.path.join(out, name + ".parquet"), **kw)


N = 5000
for nulls in (0, 0.15, 0.6, 1):
    tag = "n%d" % int(nulls * 100)
    ints, byts, fixed, floats, other = (table(k, N, nulls) for k in (INT, BYTES, FIXED, FLOAT, OTHER))
    for v in ("1.0", "2.0"):
        kw = dict(data_page_version=v, data_page_size=4000, row_group_size=3000, write_page_index=True)
        nod = dict(use_dictionary=False, **kw)
        for group, t in (("int", ints), ("bytes", byts), ("fixed", fixed), ("float", floats), ("other", other)):
            write("%s_%s_v%s_plain" % (group, tag, v[0]), t, **nod)
            write("%s_%s_v%s_dict" % (group, tag, v[0]), t, **kw)
        write("int_%s_v%s_delta" % (tag, v[0]), ints, column_encoding="DELTA_BINARY_PACKED", **nod)
        write("int_%s_v%s_bss" % (tag, v[0]), ints, column_encoding="BYTE_STREAM_SPLIT", **nod)
        write("float_%s_v%s_bss" % (tag, v[0]), floats, column_encoding="BYTE_STREAM_SPLIT", **nod)
        write("fixed_%s_v%s_bss" % (tag, v[0]), fixed, column_encoding="BYTE_STREAM_SPLIT", **nod)
        write("fixed_%s_v%s_dba" % (tag, v[0]), fixed, column_encoding="DELTA_BYTE_ARRAY", **nod)
        write("bytes_%s_v%s_dlba" % (tag, v[0]), byts, column_encoding="DELTA_LENGTH_BYTE_ARRAY", **nod)
        write("bytes_%s_v%s_dba" % (tag, v[0]), byts, column_encoding="DELTA_BYTE_ARRAY", **nod)
        write("other_%s_v%s_rle" % (tag, v[0]), other.select(["bool", "boolrun"]), column_encoding="RLE", **nod)
        # A small dictionary limit makes the writer fall back in the middle of the chunk.
        write("bytes_%s_v%s_fallback" % (tag, v[0]), byts, dictionary_pagesize_limit=3000, **kw)
        write("int_%s_v%s_fallback" % (tag, v[0]), ints, dictionary_pagesize_limit=3000, **kw)
        write("fixed_%s_v%s_dec_int" % (tag, v[0]), fixed.select(["d9", "d15", "d38"]), store_decimal_as_integer=True, **kw)
nest = nested(N)
mixed = table({**{k: INT[k] for k in ("i32", "i64small")}, **{k: BYTES[k] for k in ("str", "strlow")}}, N, 0.15)
for v in ("1.0", "2.0"):
    for codec in ("none", "snappy", "gzip", "zstd", "lz4", "brotli"):
        write("nested_v%s_%s" % (v[0], codec), nest, data_page_version=v, data_page_size=2000, row_group_size=2100, compression=codec)
        write("mixed_v%s_%s" % (v[0], codec), mixed, data_page_version=v, compression=codec)
        write("nested_v%s_%s_plain" % (v[0], codec), nest, data_page_version=v, data_page_size=900, compression=codec, use_dictionary=False)
write("dictionary_type", pa.table({
    "d": pa.array(column(N, BYTES["strlow"][1], 0.2)).dictionary_encode(),
    "di": pa.array(column(N, lambda i: rnd.randrange(9), 0.2)).dictionary_encode(),
}), data_page_size=3000)
write("dictionary_plain", pa.table({"d": pa.array(column(N, BYTES["strlow"][1], 0.2)).dictionary_encode()}), use_dictionary=False)
write("int96", table({k: INT[k] for k in ("ts_ns",)}, N, 0.1), use_deprecated_int96_timestamps=True)
# Arrow's Rust and Blood readers restore date64 from the Arrow schema; pyarrow returns date32.
write("date64", pa.table({"d": pa.array([i * 86400000 for i in range(N)], pa.date64())}))
write("half", pa.table({"h": pa.array([rnd.randrange(2**16) for _ in range(N)], pa.uint16()).view(pa.float16())}))
write("fsl", pa.table({"l": pa.array([[i, None, 3] for i in range(N)], pa.list_(pa.int32(), 3))}))
write("views", pa.table({"s": pa.array(column(N, text(30), 0.2), pa.string_view()), "b": pa.array(column(N, BYTES["bin"][1], 0.2), pa.binary_view())}))
write("empty", mixed.slice(0, 0))
write("one_row", nest.slice(0, 1))
write("checksum", mixed, write_page_checksum=True)
print(count, "files")
