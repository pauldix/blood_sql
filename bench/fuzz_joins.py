"""Joins with many matches for a key, for `fuzz.py --joins`.

The tables take their values from the same few, so that a key can have thousands of rows on both sides. The queries are
joins of every kind, with one to three keys and with filters over both sides that most pairs fail, `IN` and `EXISTS` and
their opposites, also where they are only a part of a condition, and joins below a `LIMIT`. The settings choose between hash
and merge joins, set the size of batches, divide the build side or not, and limit the memory.

With `--spill`, the tables are larger and have a wide text, and one key can have a large part of the rows of a table. The
`share` of the layout is how much of the memory that the joins of a query take without a limit they get.
"""
import datetime

import fuzz_gen as gen
from fuzz_gen import E, Query

KINDS = ["int", "int", "small", "text", "float", "dec", "date", "ts", "bool"]
JOINS = ["INNER", "INNER", "LEFT", "RIGHT", "FULL", "LEFT SEMI", "LEFT ANTI", "RIGHT SEMI", "RIGHT ANTI"]
# Pairs with equal keys in one query, at most.
MOST = 6000000


def random_tables(r):
    """Two or three tables with the same columns: `id`, which is unique, and some keys."""
    kinds = [r.choice(KINDS) for _ in range(r.randrange(1, 4))]
    pools = [[gen.random_value(r, k) for _ in range(r.choice([1, 2, 3, 10, 200]))] for k in kinds]
    out = {}
    for t in range(r.choice([2, 2, 3])):
        n = r.choice([0, 1, 7, 60, 300, 1000, 3000, 8000])
        nulls = [r.choice([0, 0, 0.01, 0.2, 1 if r.random() < 0.1 else 0.5]) for _ in kinds]
        rows = [[i] + [None if r.random() < p else r.choice(v) for p, v in zip(nulls, pools)] for i in range(n)]
        out["t%d" % t] = ([("id", "int")] + [("k%d" % i, k) for i, k in enumerate(kinds)], rows)
    return out


def random_layout(r):
    layout = gen.random_layout(r)
    s = ["SET datafusion.execution.target_partitions = %d" % r.choice([1, 3, 16])]
    if r.random() < 0.35:
        s.append("SET datafusion.optimizer.prefer_hash_join = false")
    if r.random() < 0.4:
        s.append("SET datafusion.execution.batch_size = %d" % r.choice([1, 7, 100, 1000]))
    if r.random() < 0.4:
        s += ["SET datafusion.optimizer.hash_join_single_partition_threshold%s = 0" % x for x in ("", "_rows")]
    if r.random() < 0.3:
        s.append("SET datafusion.runtime.memory_limit = '%s'" % r.choice(["50K", "150K", "500K", "2M"]))
    layout["settings"] = s
    return layout


def key_value(kind, i):
    """Value `i` of a kind that has many."""
    if kind == "text":
        return "key %d" % i + " and a text that is longer than the others" * (i % 5 == 0)
    if kind == "float":
        return i / 4 - 1000
    if kind == "dec":
        return gen.D(i * 3 - 5000).scaleb(-2)
    if kind == "date":
        return gen.DAY0 + datetime.timedelta(i % 30000)
    if kind == "ts":
        return datetime.datetime(2020, 1, 1) + datetime.timedelta(seconds=i * 1800)
    return i * 7919 - 10**6


def large_tables(r):
    """Tables like those of `random_tables` for joins that do not fit into memory. The column `p` is a wide text."""
    kinds = [r.choice(["int", "int", "text", "text", "float", "dec", "date", "ts"]) for _ in range(r.choice([1, 1, 2]))]
    n = r.choice([3000, 10000, 30000, 60000])
    many = [max(2, n // r.choice([1, 1, 2, 10])) for _ in kinds]
    out = {}
    for t in range(2):
        rows, width = max(100, int(n * r.choice([1, 1, 0.7, 0.2]))), r.choice([0, 10, 60, 200])
        nulls = [r.choice([0, 0, 0.02, 0.3]) for _ in kinds]
        hot = [r.choice([0, 0, 0.1, 0.4, 0.8]) for _ in kinds]
        values = [[key_value(k, i) for i in range(m)] for k, m in zip(kinds, many)]
        texts = [None, ""] + ["%d " % i + r.choice("abcdef") * r.randrange(2 * width + 1) for i in range(300)]
        out["t%d" % t] = ([("id", "int")] + [("k%d" % i, k) for i, k in enumerate(kinds)] + [("p", "text")], [
            [i] + [None if r.random() < p else v[0] if r.random() < h else r.choice(v) for p, h, v in zip(nulls, hot, values)] + [r.choice(texts)]
            for i in range(rows)])
    return out


def spill_layout(r):
    layout = gen.random_layout(r)
    layout["group"], layout["page"] = r.choice([5000, 20000, 100000]), r.choice([1000, 20000])
    s = ["SET datafusion.execution.target_partitions = %d" % r.choice([1, 3, 8])]
    if r.random() < 0.45:
        s.append("SET datafusion.optimizer.prefer_hash_join = false")
    if r.random() < 0.2:
        s.append("SET datafusion.execution.batch_size = %d" % r.choice([100, 1000]))
    if r.random() < 0.5:
        s += ["SET datafusion.optimizer.hash_join_single_partition_threshold%s = 0" % x for x in ("", "_rows")]
    layout["settings"], layout["share"] = s, r.choice([0.34, 0.5, 0.66])
    return layout


class Gen(gen.Gen):
    def spill_query(self):
        """A join that carries the wide texts, and little above it that needs memory."""
        r, q = self.r, Query()
        keys = [c for c, _ in self.tables["t0"][0][1:-1]]
        (a, t), (b, u) = r.choice([((self.alias(), "t0"), (self.alias(), "t1")), ((self.alias(), "t1"), (self.alias(), "t0"))])
        q.source = (t, a)
        for _ in range(20):
            cond, on, nulls = self.conditions(a, b, keys)
            pairs = self.pairs(t, u, on, nulls)
            if pairs <= MOST:
                break
        else:
            cond, pairs = [E("bool", "%s.id = %s.id" % (a, b))], len(self.tables[t][1])
        kind = r.choice(JOINS + ["mark"])
        if kind == "mark":
            sides = [a]
            c = E("bool", "(EXISTS (SELECT 1 FROM %s AS %s WHERE %s))" % (u, b, " AND ".join(x.sql() for x in cond)))
            q.where = [E("bool", "(", c, " OR ", E("bool", "%s.id %% 5 = 0" % a), ")")]
        else:
            q.joins.append([kind, u, b, cond])
            sides = [a] if kind.startswith("LEFT ") else [b] if kind.startswith("RIGHT ") else [a, b]
        style = r.random()
        if style < 0.12:
            q.items, q.limit = [E("int", "1")], r.choice([1, 100, 40000])
            outer = Query()
            outer.source, outer.items = (q, self.alias()), [E("int", "count(*)")]
            return outer
        if style < 0.35 and pairs < 150000:
            q.items = [E("int", "%s.id" % s) for s in sides] + [E("text", "%s.p" % s) for s in sides]
            return q
        q.items = [E("int", "count(*)")]
        for s in sides:
            q.items += [E("int", "sum(%s.id)" % s), E("int", "sum(length(%s.p))" % s), E("text", "max(%s.p)" % s), E("int", "count(%s.%s)" % (s, r.choice(keys)))]
        if len(sides) == 2:
            # Shows which rows were put together.
            q.items.append(E("int", "sum((%s.id * 31 + %s.id) %% 1009)" % tuple(sides)))
        return q

    def pairs(self, x, y, on, nulls):
        """How many pairs of rows of the tables `x` and `y` have equal values in the columns `on`, or nulls if `nulls`."""
        def counts(t):
            cols, rows = self.tables[t]
            at, n = [[c for c, _ in cols].index(c) for c in on], {}
            for row in rows:
                key = tuple(row[i] for i in at)
                if nulls or None not in key:
                    n[key] = n.get(key, 0) + 1
            return n
        a, b = counts(x), counts(y)
        return sum(n * b.get(k, 0) for k, n in a.items())

    def both_sides(self, a, b, keys):
        """A filter over the rows of both sides."""
        r = self.r
        n = r.choice([2, 7, 97, 1000, 100003])
        c = r.choice(keys)
        return r.choice([
            lambda: E("bool", "(%s.id + %s.id) %% %d = %d" % (a, b, n, r.randrange(n) if n < 5000 else r.randrange(3000))),
            lambda: E("bool", "%s.id %s %s.id" % (a, r.choice(["<", ">", "<>", "="]), b)),
            lambda: E("bool", "%s.id < %d" % (r.choice([a, b]), r.choice([0, 5, 100, 5000]))),
            lambda: E("bool", "%s.%s %s %s.%s" % (a, c, r.choice(["<", "<=", "<>"]), b, c)),
            lambda: E("bool", "%s.%s IS %sNULL" % (r.choice([a, b]), c, r.choice(["", "NOT "]))),
            lambda: E("bool", "false"),
        ])()

    def conditions(self, a, b, keys):
        """What joins the rows of `a` and `b`, and the columns that are compared."""
        r = self.r
        on = r.sample(keys, r.randrange(1, len(keys) + 1))
        same = " IS NOT DISTINCT FROM " if r.random() < 0.1 else " = "
        out = [E("bool", "%s.%s%s%s.%s" % (a, c, same, b, c)) for c in on]
        for _ in range(r.choice([0, 0, 1, 1, 2])):
            out.append(self.both_sides(a, b, keys))
        return out, on, same != " = "

    def subquery(self, a, t, keys, times):
        """A condition with a subquery on `a`, which has the rows of the table `t`, each about `times` times."""
        r, b, u = self.r, self.alias(), None
        for _ in range(20):
            u = r.choice(list(self.tables))
            cond, on, nulls = self.conditions(a, b, keys)
            # `NOT IN` compares a null with all rows.
            if times * self.pairs(t, u, on, nulls) <= MOST and times * self.pairs(t, u, on[1:], nulls) <= 4 * MOST:
                break
        else:
            return E("bool", "true")
        no = r.choice(["", "NOT "])
        where = lambda cs: "".join((" AND " if i else " WHERE ") + c.sql() for i, c in enumerate(cs))  # noqa: E731
        if r.random() < 0.4:
            return E("bool", "(%sEXISTS (SELECT 1 FROM %s AS %s%s))" % (no, u, b, where(cond)))
        # The first condition becomes the comparison of IN.
        return E("bool", "(%s.%s %sIN (SELECT %s.%s FROM %s AS %s%s))" % (a, on[0], no, b, on[0], u, b, where(cond[1:])))

    def chain_query(self):
        """Three or four tables joined by one key: a table with a condition that may leave nothing of it, others by joins of any
        kind, and above them one more, whose rows the first table's keys can rule out."""
        r, inner, q = self.r, Query(), Query()
        names = list(self.tables)
        keys = [c for c, _ in self.tables[names[0]][0][1:]]
        k = r.choice(keys)
        length = lambda t: len(self.tables[t][1])  # noqa: E731
        same = lambda x, y: E("bool", "%s.%s = %s.%s" % (x, k, y, k))  # noqa: E731
        a, t = self.alias(), r.choice(names)
        some = r.choice(["id < %d" % r.choice([0, 1, 5, 20, 100]), "id %% 7 = %d" % r.randrange(9), "%s IS NOT NULL" % k])
        inner.source, sides, size, base = ("(SELECT * FROM %s WHERE %s)" % (t, some), a), [a], length(t), {a: t}
        for _ in range(r.choice([1, 1, 2])):
            for _ in range(20):
                b, u, side = self.alias(), r.choice(names), r.choice(sides)
                more = size * self.pairs(base[side], u, [k], False) / max(1, length(base[side]))
                if more <= MOST / 10:
                    break
            else:
                break
            kind = r.choice(["INNER", "RIGHT SEMI"] + JOINS)
            cond = [same(side, b)] + [self.both_sides(side, b, keys)] * (r.random() < 0.15)
            inner.joins.append([kind, u, b, cond])
            base[b] = u
            size += more + length(u)
            sides = sides if kind.startswith("LEFT ") else [b] if kind.startswith("RIGHT ") else sides + [b]
        if r.random() < 0.2:
            side = r.choice(sides)
            c = self.subquery(side, base[side], keys, max(1, size / max(1, length(base[side]))))
            inner.where.append(E("bool", "(", c, " OR ", E("bool", "%s.id %% 5 = 0" % side), ")"))
        side = r.choice(sides)
        inner.items = [E("other", "%s.%s" % (side, k)), E("int", "%s.id" % r.choice(sides))]
        x, d = self.alias(), self.alias()
        kind = r.choice(["INNER", "INNER"] + JOINS)
        for _ in range(20):
            u = r.choice(names)
            if size * self.pairs(base[side], u, [k], False) / max(1, length(base[side])) <= MOST / 2:
                break
        else:
            return inner
        if r.random() < 0.5:
            q.source, q.joins, sides = (u, d), [[kind, inner, x, [E("bool", "%s.%s = %s.c0" % (d, k, x))]]], (d, x)
        else:
            q.source, q.joins, sides = (inner, x), [[kind, u, d, [E("bool", "%s.c0 = %s.%s" % (x, d, k))]]], (x, d)
        sides = sides[:1] if kind.startswith("LEFT ") else sides[1:] if kind.startswith("RIGHT ") else sides
        q.items = [E("int", "count(*)")]
        for z in sides:
            row, key = ("c1", "c0") if z == x else ("id", k)
            q.items += [E("int", "sum(%s.%s)" % (z, row)), E("int", "count(%s.%s)" % (z, key)), E("int", "min(%s.%s)" % (z, row))]
        if len(sides) == 2:
            q.items.append(E("int", "sum((%s.c1 * 31 + %s.id) %% 1009)" % (x, d)))
        return q

    def join_query(self):
        r, q = self.r, Query()
        if r.random() < 0.3:
            return self.chain_query()
        names = list(self.tables)
        keys = [c for c, _ in self.tables[names[0]][0][1:]]
        a, t = self.alias(), r.choice(names)
        q.source = (t, a)
        sides, size = [a], len(self.tables[t][1])
        if r.random() < 0.75:
            for _ in range(20):
                b, u = self.alias(), r.choice(names)
                cond, on, nulls = self.conditions(a, b, keys)
                pairs = self.pairs(t, u, on, nulls)
                if pairs <= MOST:
                    break
            else:
                b = None
            if b:
                kind = r.choice(JOINS)
                q.joins.append([kind, u, b, cond])
                size += pairs + len(self.tables[u][1])
                sides = [a] if kind.startswith("LEFT ") else [b] if kind.startswith("RIGHT ") else [a, b]
        if not q.joins or r.random() < 0.15:
            side = r.choice(sides)
            base = u if q.joins and side == b else t
            c = self.subquery(side, base, keys, max(1, size / max(1, len(self.tables[base][1]))))
            if r.random() < 0.4:
                c = E("bool", "(", c, " OR ", E("bool", "%s.id %% 5 = 0" % side), ")")
            q.where.append(c)
        elif r.random() < 0.2:
            q.where.append(E("bool", "%s.id %% 3 = 1" % r.choice(sides)))
        style = r.random()
        if style < 0.2:
            # Which rows a limit takes is open, but not how many.
            q.items, q.limit = [E("int", "1")], r.choice([0, 1, 100, 40000, 1000000])
            if r.random() < 0.3:
                q.offset = r.choice([1, 50, 33000])
            outer = Query()
            outer.source, outer.items = (q, self.alias()), [E("int", "count(*)")]
            return outer
        if style < 0.45 and size < 40000:
            q.items = [E("int", "%s.id" % s) for s in sides] + [E("other", "%s.%s" % (r.choice(sides), r.choice(keys)))]
            if r.random() < 0.4:
                q.order, q.limit = True, r.choice([None, 1, 10, 1000])
            return q
        if r.random() < 0.4:
            g = E("other", "%s.%s" % (r.choice(sides), r.choice(keys)))
            q.group, q.items = [g], [g]
        q.items.append(E("int", "count(*)"))
        for s in sides:
            q.items += [E("int", "sum(%s.id)" % s), E("int", "count(DISTINCT %s.id)" % s), E("int", "count(%s.%s)" % (s, r.choice(keys)))]
        return q
