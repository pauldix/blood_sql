"""Joins with many matches for a key, for `fuzz.py --joins`.

The tables take their values from the same few, so that a key can have thousands of rows on both sides. The queries are
joins of every kind, with one to three keys and with filters over both sides that most pairs fail, `IN` and `EXISTS` and
their opposites, also where they are only a part of a condition, and joins below a `LIMIT`. The settings choose between hash
and merge joins, set the size of batches, divide the build side or not, and limit the memory.
"""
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


class Gen(gen.Gen):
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

    def join_query(self):
        r, q = self.r, Query()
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
