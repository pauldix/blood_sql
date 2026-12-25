"""Windows with odd frames, for `fuzz.py --windows`.

Frames are of ROWS, RANGE and GROUPS, before, around or after the row, often empty, with many ties and NULLs. Partitions are
one, some, one large among tiny ones, or a row each, and some have more than the 32,768 rows after which sums of floats are
made in pieces. Floats are multiples of 1/4, so that sums are exact in any order: what differs is a wrong frame and not
rounding. Some columns have infinite values and NaN. Calls that look at more than ties order by all columns.

If another call of the query needs the rows the other way round, DataFusion 56 turns a frame around. It then has to take
values out of a sum that otherwise only grows, and one infinite value makes all later sums NaN. So sums of such columns stand
alone in their query.
"""
import math

from fuzz_gen import E, Query


def random_tables(r):
    out = {}
    for name in ["t0", "t1", "t2"]:
        n = r.choice([0, 1, 2, 7, 60, 60, 500, 3000]) if name != "t2" else r.choice([500, 9000, 40000, 70000])
        way = r.choice(["one", "few", "few", "tiny", "large among tiny"])
        key = {"one": lambda: 1, "few": lambda: r.randrange(5), "tiny": lambda: r.randrange(n // 2 + 1),
               "large among tiny": lambda: 0 if r.random() < 0.9 else r.randrange(n // 9 + 2)}[way]
        ties, nulls, odd = r.choice([2, 10, n + 1, 4 * n + 1]), r.choice([0, 0.1, 0.1, 0.9, 1]), r.choice([0, 0, 0, 0.003])
        some = lambda v: None if r.random() < nulls else v  # noqa: E731
        real = lambda: r.choice([float("inf"), float("-inf"), float("nan")]) if r.random() < odd else r.choice([-0.0, r.randrange(-4000, 4000) / 4])  # noqa: E731
        gaps = r.choice([0, 0, 0.1])
        out[name] = ([("id", "int"), ("p", "int"), ("o", "int"), ("x", "float"), ("i", "int"), ("s", "text")], [
            [k, None if r.random() < gaps else key(), None if r.random() < gaps else r.randrange(ties), some(real()), some(r.randrange(-50, 1000)),
             some(r.choice(["", "a", "b", "abc", "a longer text, over 12 bytes"]))] for k in range(n)])
    return out


def random_layout(r):
    pick = lambda *xs: r.choice(xs)  # noqa: E731
    settings = {"execution.target_partitions": pick(1, 2, 4, 16), "execution.batch_size": pick(8192, 8192, 100)}
    if r.random() < 0.25:
        settings["runtime.memory_limit"] = pick("'4M'", "'20M'")
    return {"group": pick(100, 1000, 10000), "page": pick(10, 300), "index": True, "dictionary": pick(True, False), "bloom": False, "codec": "none",
            "zone": "UTC", "in_memory": pick([], ["t0"], ["t0", "t1", "t2"]), "settings": ["SET datafusion.%s = %s" % x for x in settings.items()]}


class Numbered(Query):
    """A query whose first column is the number of the row, also when it is made smaller: many rows of nothing but floats
    take very long to compare if they differ."""

    def smaller(self):
        return (q for q in super().smaller() if q.items[0].sql() == "a.id")


class Gen:
    def __init__(self, r, tables):
        self.r, self.tables, self.no_sums = r, tables, False

    def frame(self, sliding, ranges):
        """A frame, and whether it goes by ROWS."""
        r = self.r
        units = r.choice(["ROWS", "ROWS", "ROWS", "RANGE", "GROUPS"]) if ranges else "ROWS"
        far = lambda: r.choice([0, 1, 2, 3, 10, 100, 5000, 40000])  # noqa: E731
        a, b = far(), far()
        start = "UNBOUNDED PRECEDING"
        end = r.choice(["CURRENT ROW", "UNBOUNDED FOLLOWING", "%d FOLLOWING" % b, "%d PRECEDING" % b])
        if sliding:
            way = r.randrange(6)
            low, high = min(a, b), max(a, b)
            start, end = [("%d PRECEDING" % a, "CURRENT ROW"), ("%d PRECEDING" % a, "%d FOLLOWING" % b), ("%d PRECEDING" % high, "%d PRECEDING" % low),
                          ("%d FOLLOWING" % low, "%d FOLLOWING" % high), ("CURRENT ROW", "%d FOLLOWING" % b),
                          (r.choice(["CURRENT ROW", "%d PRECEDING" % a, "%d FOLLOWING" % a]), "UNBOUNDED FOLLOWING")][way]
        return " %s BETWEEN %s AND %s" % (units, start, end), units == "ROWS"

    def call(self):
        r = self.r
        kind, x = r.choice([("float", "a.x"), ("float", "a.x"), ("int", "a.i"), ("text", "a.s")])
        name = r.choice(["sum", "sum", "avg", "avg", "count", "min", "max", "first_value", "last_value", "nth_value", "row_number", "rank", "dense_rank",
                         "lag", "lead", "ntile"])
        if kind == "text" and name in ("sum", "avg"):
            kind, x = "float", "a.x"
        if self.no_sums and x == "a.x" and name in ("sum", "avg"):
            kind, x = "int", "a.i"
        part = "PARTITION BY %s " % r.choice(["a.p", "a.p", "a.p", "a.p, a.o", "a.id"]) if r.random() < 0.55 else ""
        turn = lambda: r.choice(["", "", " DESC", " NULLS FIRST", " DESC NULLS LAST"])  # noqa: E731
        if name in ("rank", "dense_rank"):
            return E("int", "%s() OVER (%sORDER BY a.o%s)" % (name, part, turn()))
        total = "ORDER BY a.o%s, a.id%s" % (turn(), turn())
        if name in ("row_number", "ntile", "lag", "lead"):
            args = {"row_number": "", "ntile": str(r.randrange(1, 9))}.get(name) if name in ("row_number", "ntile") else "%s, %d" % (x, r.choice([0, 1, 5, 5000]))
            return E("int" if args != x and name in ("row_number", "ntile") else kind, "%s(%s) OVER (%s%s)" % (name, args, part, total))
        frame, rows = self.frame(r.random() < 0.6, True)
        if not rows:
            total = "ORDER BY a.o%s" % turn()
            if name in ("first_value", "last_value", "nth_value"):  # Which of the ties is first is open.
                name = "max"
        if r.random() < 0.1 and name in ("sum", "avg", "count", "min", "max"):
            total = frame = ""
        args = x + (", %d" % r.choice([1, 2, 50]) if name == "nth_value" else "")
        some = " FILTER (WHERE %s)" % r.choice(["a.i > 500", "a.id % 3 = 0", "false", "a.s = 'a'"]) if name in ("sum", "avg", "count", "min", "max") and r.random() < 0.15 else ""
        return E("int" if name == "count" else "float" if name == "avg" else kind, "%s(%s)%s OVER (%s%s%s)" % (name, args, some, part, total, frame))

    def window_query(self):
        r, q = self.r, Numbered()
        q.source = (r.choice(["t0", "t1", "t2", "t2"]), "a")
        calls = r.choice([1, 1, 2, 3, 4])
        self.no_sums = calls > 1 and any(x is not None and not math.isfinite(x) for _, _, _, x, _, _ in self.tables[q.source[0]][1])
        q.items = [E("int", "a.id")] + [self.call() for _ in range(calls)]
        if r.random() < 0.2:
            q.where = [E("bool", r.choice(["a.i < 700", "a.p = 0", "a.id < 33000", "a.x IS NULL"]))]
        if r.random() < 0.1:
            q.order, q.limit = True, r.choice([1, 20, 1000])
        return q
