"""Queries whose plans rely on the order of rows, for `fuzz.py --orders`.

The planner leaves out a sort if the rows come sorted: out of a window, another sort, a grouping of sorted rows, or files that
a table says are sorted. With several such inputs, as those of a UNION or many files, each is sorted by itself, and what
needs one order has to merge them. An order that is not there gives wrong windows, limits and joins, or rows out of order.
So these queries put unions, groupings, windows, joins, limits and sorts on top of each other, mostly by the same columns.
All columns are whole numbers. Windows and limits order by all columns, so rows that tie are the same.
"""
from fuzz_gen import E, Query


def random_tables(r):
    """Tables `t..`, and `s..`, whose files `Case` sorts."""
    out = {}
    for name in ["t0", "t1", "s0", "s1"]:
        n = r.choice([1, 2, 5, 60, 60, 500, 3000])
        wide = r.choice([2, 10, n, n, 1000])
        nulls = r.choice([0, 0, 0.1])
        value = lambda most: None if r.random() < nulls else r.randrange(most)  # noqa: E731
        out[name] = ([(c, "int") for c in ("id", "a", "b", "c")], [[i, value(wide), value(r.choice([3, 50])), value(1000)] for i in range(n)])
    return out


def random_layout(r):
    pick = lambda *xs: r.choice(xs)  # noqa: E731
    settings = {"execution.target_partitions": pick(1, 1, 2, 3, 4, 16), "optimizer.prefer_existing_sort": pick("true", "false"),
                "optimizer.repartition_aggregations": pick("true", "false"), "optimizer.repartition_windows": pick("true", "true", "false"),
                "optimizer.repartition_joins": pick("true", "true", "false"), "optimizer.repartition_sorts": pick("true", "true", "false"),
                "optimizer.prefer_hash_join": pick("true", "false"), "optimizer.enable_round_robin_repartition": pick("true", "true", "false"),
                "execution.batch_size": pick(8192, 8192, 100, 7)}
    if r.random() < 0.15:
        settings["runtime.memory_limit"] = pick("'2M'", "'20M'")
    orders = [["a"], ["a", "b"], ["a", "b", "c", "id"], ["b", "a"], ["id"], ["a DESC", "b"], ["a NULLS FIRST", "b NULLS FIRST"]]
    return {"group": pick(100, 1000, 10000), "page": pick(10, 300), "index": True, "dictionary": pick(True, False), "bloom": False, "codec": "none",
            "zone": "UTC", "in_memory": pick([], ["t0"], ["t0", "t1"]), "settings": ["SET datafusion.%s = %s" % x for x in settings.items()],
            "sorted": {name: (r.choice(orders), pick(1, 2, 3, 5)) for name in ("s0", "s1")}}


class Gen:
    def __init__(self, r, tables):
        self.r, self.tables, self.names = r, tables, 0

    def alias(self):
        self.names += 1
        return "x%d" % self.names

    def order(self, names):
        """All columns, mostly in their order and ascending."""
        r = self.r
        names = list(names)
        if r.random() < 0.15:
            r.shuffle(names)
        turn = r.random() < 0.15
        return ", ".join(n + (r.choice([" DESC", " NULLS FIRST", " DESC NULLS LAST"]) if turn and r.random() < 0.5 else "") for n in names)

    def over(self, q, names):
        """A window call, or another column."""
        r = self.r
        cut = r.choice([0, 0, 1, 1, 2]) if len(names) > 1 else 0
        cut = min(cut, len(names) - 1)
        x = r.choice(names)
        call = r.choice(["row_number()", "row_number()", "rank()", "dense_rank()", "count(*)", "sum(%s)" % x, "max(%s)" % x, "lag(%s)" % x, "lead(%s)" % x,
                         "first_value(%s)" % x, "last_value(%s)" % x])
        part = "PARTITION BY %s " % ", ".join(names[:cut]) if cut else ""
        frame = r.choice(["", " ROWS BETWEEN 2 PRECEDING AND CURRENT ROW"]) if call[:3] in ("sum", "max", "fir", "las") else ""  # Not for `count`: DataFusion believes that it only grows.
        return E("int", "%s OVER (%sORDER BY %s%s)" % (call, part, self.order(names[cut:]), frame))

    def stream(self, depth, width):
        """A query of `width` columns whose rows often come sorted by them."""
        r, q = self.r, Query()
        a = self.alias()
        if depth <= 0 or r.random() < 0.15:
            t = r.choice(list(self.tables))
            q.source = (t, a)
            names = ["%s.%s" % (a, c) for c in r.choice([["a", "b", "c", "id"], ["a", "b", "id", "c"], ["id", "a", "b", "c"], ["b", "a", "c", "id"]])]
            q.items = [E("int", n) for n in names[:width]]
            way = r.random()
            if way < 0.35:
                q.items[0] = E("int", "row_number() OVER (ORDER BY %s.%s, %s.id)" % (a, r.choice(["a", "b", "id"]), a))
            elif way < 0.45:
                q.items[r.randrange(width)] = E("int", str(r.randrange(3)))
            elif way < 0.6:
                q.order, q.limit = True, r.choice([None, 3, 1000])
            if r.random() < 0.2:
                q.where = [E("bool", "(%s.%s %s %d)" % (a, r.choice(["a", "b", "id"]), r.choice(["<", ">", "<>"]), r.choice([0, 1, 5, 50])))]
            return q
        way = r.choice(["union", "union", "union all", "union all", "group", "group", "group", "window", "window", "join", "limit", "distinct", "plain"])
        q.source = (self.stream(depth - 1, 3 if way in ("group", "window", "join") else width), a)
        names = ["%s.c%d" % (a, i) for i in range(len(q.source[0].items))]
        q.items = [E("int", n) for n in names[:width]]
        if way in ("union", "union all"):
            if r.random() < 0.5:
                q = q.source[0]
                if q.order or q.union:
                    q, inner = Query(), q
                    q.source = (inner, a)
                    q.items = [E("int", n) for n in names[:width]]
            other = self.stream(depth - 1, width)
            if other.order or other.union:
                inner, other, b = other, Query(), self.alias()
                other.source = (inner, b)
                other.items = [E("int", "%s.c%d" % (b, i)) for i in range(width)]
            q.union = (way.upper(), other)
        elif way == "group":
            keys = names[:r.choice([1, 1, 2, 3])][:width]
            x, rest = r.choice(names), names[len(keys):] or names
            calls = ["count(*)", "sum(%s)" % x, "min(%s)" % x, "max(%s)" % x, "count(DISTINCT %s)" % x,
                     "first_value(%s ORDER BY %s)" % (rest[-1], self.order(rest)), "last_value(%s ORDER BY %s)" % (rest[-1], self.order(rest))]
            q.group = [E("int", k) for k in keys]
            q.items = q.group + [E("int", r.choice(calls)) for _ in range(width - len(keys))]
        elif way == "window":
            q.items[r.randrange(width)] = self.over(q, names)
        elif way == "join":
            b = self.alias()
            on = [E("bool", "%s = %s.c%d" % (n, b, i)) for i, n in enumerate(names[:r.choice([1, 2, 2, 3])])]
            q.joins = [[r.choice(["INNER", "INNER", "LEFT", "RIGHT", "FULL", "LEFT SEMI", "LEFT ANTI"]), self.stream(depth - 1, 3), b, on]]
            if r.random() < 0.3 and q.joins[0][0][-4:] not in ("SEMI", "ANTI"):
                q.items[-1] = E("int", "%s.c%d" % (b, r.randrange(3)))
        elif way == "limit":
            q.order, q.limit = True, r.choice([1, 3, 20, 1000])
        elif way == "distinct":
            q.distinct = True
        return q

    def ordered_query(self):
        r = self.r
        q = self.stream(r.choice([1, 2, 2, 3, 3, 4]), r.choice([1, 2, 3]))
        if not q.order and r.random() < 0.8:
            q.order = True
            q.limit = r.choice([None, None, 1, 5, 100])
            if r.random() < 0.15:
                q.descending = [r.choice(["", " DESC", " NULLS FIRST"]) for _ in q.items]
        return q
