"""Groupings with many different keys over 270,000 to 700,000 rows, for `fuzz.py --groups`.

An aggregation with that many groups divides them among partitions, and its workers stop to look up keys that hardly ever
repeat. So most keys come once or a few times, all over the table, in turns, one after the other, or only from some row on.
The groups are summed up by an outer query, which mixes the values of each group with its key, so that a value in the wrong
group is noticed. Some queries only count the different values of a column.
"""
import numpy as np

import fuzz_gen as gen
from fuzz_gen import E, Query


def keys(r, g, n):
    """`n` whole numbers, most of which are different."""
    few = max(1, n // r.choice([1, 1, 2, 5, 50]))
    way = r.choice(["random", "wide", "wide", "wide", "turns", "sorted", "runs", "late"])
    if way == "random":
        return g.integers(0, few * 2, n)
    if way == "wide":
        return g.integers(-2**60, 2**60, n)
    if way == "turns":
        return np.arange(n) % few
    if way == "sorted":
        return np.sort(g.integers(0, few * 3, n))
    if way == "runs":
        return g.permutation(n // 4 + 1).repeat(4)[:n]
    at = r.randrange(n)  # First few different keys, then many, or the other way round.
    k = np.concatenate([g.integers(0, 100, at), g.integers(0, n * 4, n - at)])
    return k if r.random() < 0.5 else k[::-1]


def column(r, kind, values):
    nulls = r.choice([0, 0, 0.001, 0.2])
    out = values.tolist()
    # What a table of keys could take for an empty slot: nowhere else, and then once, anywhere.
    for v in (0, -1, 2**63 - 1, -2**63):
        if r.random() < 0.5:
            out = [v + 12345 if x == v and x < 2**62 else x for x in out]
            out[r.randrange(len(out))] = v
    if kind == "text":
        long = r.random() < 0.3
        out = ["k%d" % v + ", which is longer than others" * long for v in out]
    elif kind == "float":
        out = [v / 4 for v in out]
    elif kind == "dec":
        out = [gen.D(v % 10**8).scaleb(-2) for v in out]
    return [None if nulls and r.random() < nulls else v for v in out] if nulls else out


def random_tables(r):
    n, g = r.choice([270000, 400000, 700000]), np.random.default_rng(r.randrange(2**31))
    kinds = ["int", r.choice(["int", "text"]), r.choice(["int", "text", "float", "dec"])]
    cols = [column(r, k, keys(r, g, n)) for k in kinds]
    cols += [column(r, "int", g.integers(-1000, 1000, n)), column(r, "text", g.integers(0, 5000, n))]
    names = [("id", "int")] + [("k%d" % i, k) for i, k in enumerate(kinds)] + [("v", "int"), ("p", "text")]
    return {"t0": (names, [list(x) for x in zip(range(n), *cols)])}


def random_layout(r):
    layout = gen.random_layout(r)
    layout["group"], layout["page"] = r.choice([20000, 100000, 1000000]), 20000
    layout["settings"] = ["SET datafusion.execution.target_partitions = %d" % r.choice([4, 8, 16])]
    if r.random() < 0.2:
        layout["settings"].append("SET datafusion.execution.batch_size = %d" % r.choice([500, 3000]))
    return layout


class Gen(gen.Gen):
    def counting_query(self):
        """Different values of all rows: of one column, which are only counted, or of several side by side."""
        r, q, a = self.r, Query(), self.alias()
        q.source = ("t0", a)
        some = ["%s.k0" % a, "%s.k1" % a, "%s.k2" % a, "%s.v" % a, "%s.id" % a, "(%s.k0 + 0)" % a]
        if r.random() < 0.6:
            q.items = [E("int", "count(DISTINCT %s)" % r.choice(some[:3] * 2 + some))]
        else:
            q.items = [E("int", "count(DISTINCT %s)%s" % (x, r.choice(["", "", " FILTER (WHERE %s.id %% 3 = 0)" % a]))) for x in r.sample(some, r.choice([1, 2, 3]))]
            if r.random() < 0.5:
                q.items.append(E("int", r.choice(["count(*)", "count(%s.k0)" % a, "max(%s.id)" % a, "sum(%s.v)" % a])))
        if r.random() < 0.5:
            q.where = [E("bool", r.choice(["%s.id %% 10 <> 3", "%s.v > 0", "%s.id > 100000", "%s.id < 0", "%s.k0 IS NOT NULL", "%s.k0 IS NULL"]) % a)]
        return q

    def group_query(self):
        if self.r.random() < 0.3:
            return self.counting_query()
        r, q, a, o = self.r, Query(), self.alias(), self.alias()
        kinds = dict(self.tables["t0"][0])
        by = r.sample(["k0", "k1", "k2"], r.choice([1, 1, 1, 2, 3]))
        q.source = ("t0", a)
        q.group = [E(kinds[k], "%s.%s" % (a, k)) for k in by]
        calls = [("int", "count(*)"), ("int", "sum(%s.v)" % a), ("int", "count(%s.v)" % a), ("int", "min(%s.id)" % a), ("int", "max(%s.id)" % a),
                 ("text", "min(%s.p)" % a), ("text", "max(%s.p)" % a), ("int", "sum(%s.v) FILTER (WHERE %s.id %% 3 = 0)" % (a, a)),
                 ("int", "count(DISTINCT %s.v)" % a)]
        mine = r.sample(calls, r.choice([0, 1, 1, 2, 3, 5]))
        q.items = q.group + [E(k, c) for k, c in mine]
        if r.random() < 0.3:
            q.where = [E("bool", r.choice(["%s.id %% 10 <> 3", "%s.v > 0", "%s.id > 100000", "%s.p IS NOT NULL"]) % a)]
        if r.random() < 0.15:
            q.having = [E("bool", "(count(*) %s %d)" % (r.choice(["=", ">"]), r.randrange(1, 3)))]
        if r.random() < 0.2:
            q.order, q.limit = True, r.choice([10, 1000])
            q.descending = [r.choice(["", " DESC", " NULLS FIRST"]) for _ in q.items]
            return q
        # A whole number for each output column.
        def number(i, kind):
            c = "%s.c%d" % (o, i)
            return {"int": "%s %% 100003" % c, "text": "(length(%s) * 7 + ascii(right(%s, 1)))" % (c, c)}.get(kind, "CAST(%s * 4 AS BIGINT)" % c)
        ns = ["coalesce(%s, %d)" % (number(i, e.kind), i + 5) for i, e in enumerate(q.items)]
        outer = Query()
        outer.source = (q, o)
        outer.items = [E("int", "count(*)")] + [E("int", "sum(%s)" % n) for n in ns]
        if len(ns) > 1:
            outer.items.append(E("int", "sum((%s) %% 10007)" % " + ".join("%d * %s" % (p, n) for p, n in zip([1, 31, 1009, 77, 5, 13, 211, 3], ns))))
        return outer
