"""Tests of results_cmp.py: python3 -I bench/results_cmp_test.py"""
import decimal
import os
import random
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
sys.dont_write_bytecode = True
sys.path[:0] = [HERE, os.environ.get("BLOOD_SQL_REF", os.path.expanduser("~/blood_sql_ref")) + "/df_site"]
import pyarrow as pa  # noqa: E402
import results_cmp as rc  # noqa: E402

temp = tempfile.TemporaryDirectory()
count = 0


def res(table, size=1000):
    global count
    count += 1
    path = "%s/%d.arrow" % (temp.name, count)
    with pa.OSFile(path, "wb") as f, pa.ipc.new_stream(f, table.schema) as w:
        for b in table.to_batches(max_chunksize=size):
            w.write_batch(b)
    return rc.Result(path)


def same(a, b, sql="select 1", full=None, **kw):
    return rc.compare(res(a), res(b, 77), sql, (lambda _: res(full)) if full is not None else None, **kw)[0] is None


D = decimal.Decimal
rnd = random.Random(1)
n = 3000
none = lambda f: [None if rnd.random() < 0.1 else f() for _ in range(n)]  # noqa: E731
base = {
    "i": pa.array(none(lambda: rnd.randrange(5)), pa.int64()),
    "s": pa.array(none(lambda: rnd.choice(["", "a", "b", "ab", "ba", "é" * 9])), pa.string()),
    "d": pa.array(none(lambda: D(rnd.randrange(-10**9, 10**9)).scaleb(-2)), pa.decimal128(12, 2)),
    "f": pa.array(none(lambda: rnd.choice([0.1, -0.0, float("nan"), 1e300, 3.5])), pa.float64()),
    "b": pa.array(none(lambda: rnd.random() < 0.5), pa.bool_()),
    "t": pa.array(none(lambda: rnd.randrange(10**15)), pa.timestamp("us")),
    "l": pa.array(none(lambda: [1, None, rnd.randrange(3)]), pa.list_(pa.int64())),
}
t = pa.table(base)
order = list(range(n))
rnd.shuffle(order)
mixed = t.take(order)
assert same(t, t) and same(mixed, t)
# The same values in other physical types.
other = mixed
for k, ty in (("i", pa.int32()), ("s", pa.string_view()), ("d", pa.decimal128(20, 4))):
    c = other.schema.get_field_index(k)
    other = other.set_column(c, k, other[k].cast(ty))
assert same(other, t)
assert same(mixed.set_column(1, "s", mixed["s"].dictionary_encode()), t)
# One changed value in any column is found, and so are a doubled row, a missing one, and a null instead of a value.
for k in t.column_names:
    xs = mixed[k].to_pylist()
    at = next(i for i, x in enumerate(xs) if x is not None and x == x)
    for new in (None, {"i": 77, "s": "zz", "d": D("0.01"), "f": 3.5001, "b": not xs[at], "t": base["t"][5], "l": [1]}[k]):
        if new == xs[at]:
            continue
        ys = xs[:at] + [new.as_py() if isinstance(new, pa.Scalar) else new] + xs[at + 1:]
        bad = mixed.set_column(t.schema.get_field_index(k), k, pa.array(ys, t[k].type))
        assert not same(bad, t), (k, new)
assert not same(mixed.slice(1), t)
assert not same(pa.concat_tables([mixed.slice(1), mixed.slice(5, 1)]), t)
# "ab","c" is not "a","bc".
assert not same(pa.table({"a": ["ab"], "b": ["c"]}), pa.table({"a": ["a"], "b": ["bc"]}))
# Floats: small differences pass even where they change the order within equal keys; larger ones do not.
f = pa.table({"k": [1] * 4, "f": [1.0, 1.0 + 1e-13, 5.0, 7.0], "g": [2.0, 1.0, 0.0, 0.0]})
g = pa.table({"k": [1] * 4, "f": [1.0 + 2e-13, 1.0, 5.0, 7.0], "g": [2.0, 1.0, 0.0, 0.0]})
assert same(f, g) and not same(f, g.set_column(1, "f", pa.array([1.0, 1.0, 5.0, 7.00001])))
# Types: a float is not a decimal, unless asked.
x, y = pa.table({"a": [1.25]}), pa.table({"a": pa.array([D("1.2")], pa.decimal128(5, 1))})
assert not same(x, y) and same(x, y, loose=True) and not same(pa.table({"a": [1.45]}), y, loose=True)
# The last place of averages of decimals, and of nothing else.
big = pa.decimal128(20, 6)
two = lambda x, z: pa.table({"k": [1, 2], "a": pa.array([D(x), D("123456789.000001")], big), "s": pa.array([D(z), None], big)})  # noqa: E731
q = "select k, avg(a), sum(a) from t group by k"
assert same(two("123456789.000002", "5"), two("123456789.000001", "5"), q)
assert not same(two("123456789.000002", "5"), two("123456789.000001", "5"), "select k, sum(a) from t group by k")
assert not same(two("123456789.000003", "5"), two("123456789.000001", "5"), q)
note = rc.compare(res(two("0.000002", "5")), res(two("0.000001", "5")), q)[1]
assert note == "avg(decimal) rounded up in column 2", note
# Order.
up = pa.table({"k": [1, 1, 2, 3], "v": [1, 2, 3, 4]})
tie = pa.table({"k": [1, 1, 2, 3], "v": [2, 1, 3, 4]})
down = up.take([3, 2, 1, 0])
assert same(up, down) and not same(up, down, "select * from t order by k") and same(up, tie, "select * from t order by k")
assert not same(up, tie, "select k, v from t order by t.k, v desc limit 9")
assert same(up, down, "select * from (select * from t order by k limit 4) x")
# LIMIT with ties: rows may differ, but must come from the whole result, each as often as there.
full = pa.table({"k": [1, 1, 1, 2], "v": [1, 2, 3, 4]})
q = "select k, v from t order by k limit 2"
assert same(full.take([0, 1]), full.take([1, 2]), q, full)
assert not same(pa.table({"k": [1, 1], "v": [1, 9]}), full.take([1, 2]), q, full)
assert not same(full.take([0, 0]), full.take([1, 2]), q, full)
assert not same(full.take([0, 3]), full.take([0, 1]), q, full)
assert same(t.slice(0, 0), t.slice(0, 0)) and not same(t.slice(0, 1), t.slice(0, 0))
# Clauses.
assert rc.clauses("select a, (select 1 order by x limit 2) from t order by a desc nulls last, f(b, c) limit 10 offset 3;") \
    == (["a", "f(b,c)"], True, "select a, (select 1 order by x limit 2) from t order by a desc nulls last, f(b, c) ")
assert rc.clauses("select sum(a) over (order by b) from t")[0] is None
assert rc.key_columns(["count(*)", "x.a", "2", "zz"], ["A", "count(*)"]) == [1, 0, 1]
print("ok")
