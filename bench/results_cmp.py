"""Compares two query results as SQL defines them: as bags of rows, plus the order that the query asks for.

Rows are reduced to a hash of their exact columns and the values of their float columns, batch by batch, so results
of 10 million rows need little memory. Floats are compared with a tolerance, because the order of additions is open.
"""
import re
import zlib

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pyarrow.types as pt

REL, ABS = 1e-9, 1e-9
MIX = np.uint64(0x9E3779B97F4A7C15)
P = np.uint64(0x100000001B3)
P_INV = np.uint64(pow(0x100000001B3, -1, 1 << 64))
DEEP_SCALE = 10  # Decimals inside nested values are compared with so many digits.
NULL = np.uint64(0x5BD1E995AAAAAAAA)


class Result:
    """The rows of an Arrow stream, or of a Parquet file. Nothing is kept in memory."""

    def __init__(self, path):
        self.path = path
        if path.endswith(".parquet"):
            f = pq.ParquetFile(path, memory_map=True)
            self.schema, self.rows = f.schema_arrow, f.metadata.num_rows
        else:
            with pa.memory_map(path) as m:
                r = pa.ipc.open_stream(m)
                self.schema, self.rows = r.schema, sum(b.num_rows for b in r)

    def batches(self):
        if self.path.endswith(".parquet"):
            yield from pq.ParquetFile(self.path, memory_map=True).iter_batches(65536)
        else:
            with pa.memory_map(self.path) as m:
                for b in pa.ipc.open_stream(m):
                    for at in range(0, b.num_rows, 1 << 20):
                        yield b.slice(at, 1 << 20)

    def row(self, i):
        for b in self.batches():
            if i < b.num_rows:
                return tuple(c[i].as_py() for c in b.columns)
            i -= b.num_rows


def is_float(t):
    return pt.is_floating(t)


def hash_runs(data, off):
    """A hash of each run `data[off[i]:off[i + 1]]` of numbers, that depends on their order."""
    up = np.ones(len(data) + 1, np.uint64)
    np.multiply.accumulate(np.concatenate([up[:1], np.full(len(data), P)]), out=up)
    sums = np.concatenate([np.zeros(1, np.uint64), np.cumsum((data + np.uint64(1)) * up[:-1])])
    down = np.ones(len(data) + 1, np.uint64)
    np.multiply.accumulate(np.concatenate([down[:1], np.full(len(data), P_INV)]), out=down)
    s, e = off[:-1], off[1:]
    return (sums[e] - sums[s]) * down[s] + (e - s).astype(np.uint64) * MIX


def hash_bytes(a):
    """A hash of each text or binary value."""
    a = a.cast(pa.large_binary()) if not pt.is_large_binary(a.type) else a
    n = len(a)
    off = np.frombuffer(a.buffers()[1], np.int64, n + 1, a.offset * 8)
    lo, hi = int(off[0]), int(off[-1])
    data = np.frombuffer(a.buffers()[2], np.uint8, hi - lo, lo) if hi > lo else np.zeros(0, np.uint8)
    return hash_runs(data.astype(np.uint64), off - lo)


def hash_nested(a):
    """A hash of each struct, list or map: of the names and values of its fields, or of its items in their order."""
    t = a.type
    if pt.is_struct(t):
        h = np.zeros(len(a), np.uint64)
        for i in range(t.num_fields):
            h = mix(h * P + np.uint64(zlib.crc32(t.field(i).name.encode())) + hash_column(a.field(i), DEEP_SCALE))
        return h
    if pt.is_fixed_size_list(t):
        a = a.cast(pa.list_(t.value_type))
    off = np.asarray(a.offsets).astype(np.int64)
    lo, n = int(off[0]), int(off[-1] - off[0])
    if pt.is_map(t):
        keys, items = (hash_column(x.slice(lo, n), DEEP_SCALE) for x in (a.keys, a.items))
        return hash_runs(mix(mix(keys) + items), off - lo)
    return hash_runs(mix(hash_column(a.values.slice(lo, n), DEEP_SCALE)), off - lo)


def hash_float(a):
    """A hash of floats inside nested values, of about ten digits."""
    m, e = np.frexp(np.asarray(a.cast(pa.float64()).fill_null(0.0)))
    nan = np.isnan(m) | np.isinf(m)
    m = np.round(np.where(nan, 0.0, m) * 2.0**33).astype(np.int64)
    return mix(m.astype(np.uint64)) + np.where(m == 0, 0, e).astype(np.int64).astype(np.uint64) + nan * np.uint64(5)


def mix(h):
    h = (h ^ (h >> np.uint64(32))) * MIX
    return (h ^ (h >> np.uint64(29))) * P


def hash_column(a, scale):
    """A hash of each value. Values that are equal in SQL have the same hash, whatever their physical type."""
    t = a.type
    if pt.is_dictionary(t):
        a = a.dictionary_decode()
        t = a.type
    n = len(a)
    if pt.is_null(t):
        return np.full(n, NULL)
    valid = np.asarray(a.is_valid())
    if pt.is_string(t) or pt.is_binary(t) or pt.is_large_string(t) or pt.is_large_binary(t) or pt.is_string_view(t) \
            or pt.is_binary_view(t) or pt.is_fixed_size_binary(t):
        h = hash_bytes(a)
    elif pt.is_boolean(t) or pt.is_integer(t):
        a = a.fill_null(False if pt.is_boolean(t) else 0)
        h = np.asarray(a.cast(pa.uint8()) if pt.is_boolean(t) else a).astype(np.uint64)
    elif pt.is_decimal(t):
        if t.scale != scale or t.bit_width != 256:
            a = a.cast(pa.decimal256(76, scale))
        w = np.frombuffer(a.buffers()[1], np.uint64, 4 * n, a.offset * 32).reshape(n, 4)
        h = w[:, 0] + w[:, 1] * MIX
        # The high words of a null are arbitrary; those of a value follow from its sign up to 128 bits.
    elif pt.is_temporal(t) and not pt.is_interval(t):
        x = a.cast(pa.int32()).cast(pa.int64()) if t.bit_width == 32 else a.cast(pa.int64())
        # In nanoseconds, where overflow does no harm, so that dates equal timestamps at midnight.
        unit = 86400 * 10**9 if pt.is_date32(t) else 10**6 if pt.is_date64(t) else {"s": 10**9, "ms": 10**6, "us": 10**3, "ns": 1}[t.unit]
        h = np.asarray(x.fill_null(0)).astype(np.uint64) * np.uint64(unit)
    else:
        h = hash_float(a) if is_float(t) else hash_nested(a)
    return np.where(valid, h, NULL)


class Rows:
    """The digest of a result: a hash of the exact columns of each row, and its floats (NaN is kept, null is a mask)."""

    def __init__(self, r, floats, scales, only=None, slack={}):
        self.slack = [slack.get(i, 0.0) for i in floats]
        hs, fs = [], []
        with np.errstate(over="ignore"):
            for b in r.batches():
                h = np.zeros(b.num_rows, np.uint64)
                f = []
                for k, c in enumerate(b.columns):
                    if only is not None and k not in only:
                        continue
                    if k in floats:
                        null = np.asarray(c.is_null())
                        x = np.asarray(c.cast(pa.float64()).fill_null(0.0))
                        nan = np.isnan(x)
                        f.append(np.where(nan, 0.0, x))
                        h = mix(h + null * np.uint64(3) + nan * np.uint64(5))
                    else:
                        h = mix(h + hash_column(c, scales[k]))
                hs.append(h)
                fs.append(np.stack(f) if f else np.zeros((0, b.num_rows)))
        self.h = np.concatenate(hs) if hs else np.zeros(0, np.uint64)
        self.f = np.concatenate(fs, axis=1) if fs else np.zeros((len(floats), 0))

    def order(self):
        return np.lexsort(tuple(self.f[::-1]) + (self.h,))


def close(a, b, slack=0.0):
    """`slack` widens the tolerance; if negative, it is the whole tolerance, apart from what a double cannot hold."""
    with np.errstate(invalid="ignore"):
        if slack < 0:
            return np.abs(a - b) <= -slack + 4e-16 * np.abs(a)
        return (a == b) | (np.abs(a - b) <= np.maximum(max(ABS, slack), REL * np.maximum(np.abs(a), np.abs(b))))


def bag_difference(a, b, contained=False):
    """Rows of `a` without a partner in `b` and the other way round, as row numbers.

    With `contained`, only the first list is made, and `b` may have more rows."""
    oa, ob = a.order(), b.order()
    ha, hb = a.h[oa], b.h[ob]
    keys, na = np.unique(ha, return_counts=True)
    if not contained:
        keys = np.union1d(keys, hb)
    la, ra = np.searchsorted(ha, keys, "left"), np.searchsorted(ha, keys, "right")
    lb, rb = np.searchsorted(hb, keys, "left"), np.searchsorted(hb, keys, "right")
    same = (ra - la) == (rb - lb)
    # Hashes that are equally frequent on both sides pair up in sorted order, unless floats are nearly tied.
    pa_, pb_ = np.repeat(same, ra - la), np.repeat(same, rb - lb)
    if contained:
        inside = np.zeros(len(hb), bool)
        for l, r in zip(lb[same], rb[same]):
            inside[l:r] = True
        pb_ = inside
    ok = np.ones(int(pa_.sum()), bool)
    for x, y, w in zip(a.f, b.f, a.slack):
        ok &= close(x[oa[pa_]], y[ob[pb_]], w)
    todo = np.concatenate([np.flatnonzero(~same), np.searchsorted(keys, np.unique(ha[pa_][~ok]))])
    only_a, only_b = [], []
    for i in todo:
        xs, ys = oa[la[i]:ra[i]], list(ob[lb[i]:rb[i]])
        for x in xs:
            for j, y in enumerate(ys[:2000]):
                if all(close(f[x], g[y], w) for f, g, w in zip(a.f, b.f, a.slack)):
                    del ys[j]
                    break
            else:
                only_a.append(int(x))
        if not contained:
            only_b.extend(int(y) for y in ys)
        if len(only_a) + len(only_b) > 1000:
            break
    return only_a, only_b


TOKEN = re.compile(r"""\s+|--[^\n]*|/\*.*?\*/|'(?:[^']|'')*'|"(?:[^"]|"")*"|[A-Za-z_][\w$]*|\d[\w.]*|.""", re.S)


def clauses(sql):
    """The last ORDER BY and LIMIT/OFFSET of the outermost query: (keys or None, has limit, the SQL without the limit)."""
    toks = [t for t in TOKEN.findall(sql) if not t.startswith(("--", "/*"))]
    while toks and (toks[-1].isspace() or toks[-1] == ";"):
        toks.pop()
    depth, order, limit = 0, None, None
    for i, t in enumerate(toks):
        u = t.upper()
        depth += (t == "(") - (t == ")")
        if depth == 0:
            if u == "ORDER":
                order, limit = i, None
            elif u in ("UNION", "INTERSECT", "EXCEPT"):
                order = limit = None
            elif u in ("LIMIT", "OFFSET") and limit is None:
                limit = i
    end = limit if limit is not None else len(toks)
    keys = None
    if order is not None:
        keys, one, depth, skip = [], "", 0, 0
        body = [t for t in toks[order + 1:end] if not t.isspace()][1:]
        for t in body + [","]:
            depth += (t == "(") - (t == ")")
            if t == "," and depth == 0:
                keys.append(one.lower().replace('"', ""))
                one = ""
            elif depth == 0 and t.upper() in ("ASC", "DESC", "NULLS", "FIRST", "LAST"):
                continue
            else:
                one += t
    return keys, limit is not None, "".join(toks[:end])


def key_columns(keys, names):
    """The output columns of the leading sort keys. Stops at the first key that is not in the output."""
    names = [n.lower().replace('"', "").replace(" ", "") for n in names]
    short = [n.split(".")[-1] if re.fullmatch(r"[\w.]+", n) else n for n in names]
    out = []
    for k in keys or []:
        s = k.split(".")[-1] if re.fullmatch(r"[a-z_][\w.]*", k) else k
        if k.isdigit() and 0 < int(k) <= len(names):
            out.append(int(k) - 1)
        elif k in names:
            out.append(names.index(k))
        elif short.count(s) == 1:
            out.append(short.index(s))
        else:
            break
    return out


def show(r, rows, n=3):
    return "\n".join("      " + str(r.row(i))[:1000] for i in rows[:n])


def kind(t):
    """The SQL type behind an Arrow type, for the report of type differences."""
    if pt.is_dictionary(t):
        t = t.value_type
    if pt.is_string(t) or pt.is_large_string(t) or pt.is_string_view(t):
        return "text"
    if pt.is_binary(t) or pt.is_large_binary(t) or pt.is_binary_view(t):
        return "bytes"
    return str(t)


def compare(ours, ref, sql, unlimited=None, loose=False):
    """`compare_with`, but `avg` of a decimal may be one more in the last place: DataFusion cuts off digits up to
    version 56, which is the reference here, and rounds half up in 57, which we follow. The note names the columns."""
    wrong, note = compare_with(ours, ref, sql, unlimited, loose)
    if not wrong or not re.search(r"\bavg\s*\(", sql, re.I) or ours.rows != ref.rows or len(ours.schema) != len(ref.schema):
        return wrong, note
    off = [i for i in range(len(ref.schema)) if all(pt.is_decimal(r.schema.field(i).type) for r in (ours, ref))]
    if not off or compare_with(ours, ref, sql, unlimited, loose, off)[0]:
        return wrong, note
    for i in list(off):
        fewer = [c for c in off if c != i]
        if not compare_with(ours, ref, sql, unlimited, loose, fewer)[0]:
            off = fewer
    more = "avg(decimal) rounded up in column %s" % ", ".join(str(i + 1) for i in off)
    return None, "; ".join(x for x in (note, more) if x)


def compare_with(ours, ref, sql, unlimited=None, loose=False, off_by_one=()):
    """`None` if the results agree, else what is wrong. The second value is a note about types or unchecked order.

    With `loose`, decimals may be compared with floats, to the last digit of the decimal (DuckDB's averages).
    `unlimited` makes the reference result of the SQL without its LIMIT, which is needed where ties decide the rows.
    Decimals in the columns `off_by_one` may differ by one in the last place.
    """
    if len(ours.schema) != len(ref.schema):
        return "%d columns, not %d" % (len(ours.schema), len(ref.schema)), ""
    note = [
        "column %d is %s, not %s" % (i + 1, a.type, b.type)
        for i, (a, b) in enumerate(zip(ours.schema, ref.schema)) if kind(a.type) != kind(b.type)]
    n = len(ref.schema)
    floats = [i for i in range(n) if is_float(ours.schema.field(i).type) or is_float(ref.schema.field(i).type)]
    scales = [max([r.schema.field(i).type.scale for r in (ours, ref) if pt.is_decimal(r.schema.field(i).type)] or [0])
              for i in range(n)]
    mixed = [i for i in range(n) if pt.is_decimal(ours.schema.field(i).type) != pt.is_decimal(ref.schema.field(i).type)]
    if mixed and not loose:
        return "type: " + "; ".join(note), ""
    slack = {i: 1.01 * 10.0 ** -scales[i] for i in mixed}
    slack.update({i: -1.01 * 10.0 ** -scales[i] for i in off_by_one})
    floats = sorted(set(floats) | set(mixed) | set(off_by_one))
    if ours.rows != ref.rows:
        return "%d rows, not %d" % (ours.rows, ref.rows), "; ".join(note)
    keys, limited, bare = clauses(sql)
    cols = key_columns(keys, ref.schema.names)
    if keys and len(cols) < len(keys):
        note.append("order checked for %d of %d keys" % (len(cols), len(keys)))
    if cols:
        at = {c: j for j, c in enumerate(cols)}
        fl = [c for c in range(n) if c in at and c in floats]
        a, b = Rows(ours, fl, scales, at, slack), Rows(ref, fl, scales, at)
        bad = a.h != b.h
        for x, y, w in zip(a.f, b.f, a.slack):
            bad |= ~close(x, y, w)
        if bad.any():
            i = int(np.argmax(bad))
            return "order differs at row %d\n    ours\n%s\n    reference\n%s" % (i, show(ours, [i]), show(ref, [i])), "; ".join(note)
    a, b = Rows(ours, floats, scales, None, slack), Rows(ref, floats, scales)
    more, less = bag_difference(a, b)
    if not more and not less:
        return None, "; ".join(note)
    if limited and unlimited:
        full = unlimited(bare)
        if full is not None:
            stray, _ = bag_difference(a, Rows(full, floats, scales), contained=True)
            if not stray:
                return None, "; ".join(note + ["ties"])
            more = stray
    return "%s rows differ\n    only ours\n%s\n    only reference\n%s" % (
        len(more) if len(more) < 1000 else "1000 or more", show(ours, more), show(ref, less)), "; ".join(note)
