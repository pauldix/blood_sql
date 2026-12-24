"""Random tables and queries for fuzz.py. Queries are trees, so that they can be made smaller."""
import copy
import datetime
import decimal

D = decimal.Decimal
DAY0 = datetime.date(2024, 1, 1)
# SQL type of each kind of column.
TYPES = {"int": "BIGINT", "small": "INT", "float": "DOUBLE", "dec": "DECIMAL(9,2)", "text": "VARCHAR", "bool": "BOOLEAN",
         "date": "DATE", "ts": "TIMESTAMP", "tz": "TIMESTAMP WITH TIME ZONE"}
WORDS = ["", "a", "b", "ab", "abc", "B", "x_y", "50%", "a longer text, over 12 bytes", "é", " a "]


class E:
    """An expression: its kind, and its text with other expressions in it."""

    def __init__(self, kind, *parts):
        self.kind, self.parts = kind, list(parts)

    def sql(self):
        return "".join(p if isinstance(p, str) else p.sql() for p in self.parts)

    def smaller(self):
        """Simpler expressions of the same kind."""
        lit = LITERALS.get(self.kind)
        if lit and self.sql() != lit and (len(self.parts) > 1 or isinstance(self.parts[0], E)):
            yield E(self.kind, lit)
        for p in self.parts:
            if isinstance(p, E):
                yield from (x for x in p.walk() if x.kind == self.kind)
        for i, p in enumerate(self.parts):
            if isinstance(p, E):
                for s in p.smaller():
                    yield E(self.kind, *self.parts[:i], s, *self.parts[i + 1:])

    def walk(self):
        yield self
        for p in self.parts:
            if isinstance(p, E):
                yield from p.walk()


LITERALS = {"int": "1", "float": "CAST(0.5 AS DOUBLE)", "text": "'a'", "bool": "true", "dec": "CAST(1.25 AS DECIMAL(9,2))"}


class Query:
    def __init__(self):
        self.distinct = False
        self.items = []     # expressions
        self.source = None  # (table name or Query, alias)
        self.joins = []     # [kind, source, alias, [conditions]]
        self.where, self.group, self.having = [], [], []
        self.union = None   # (operator, Query)
        self.order, self.limit, self.offset = False, None, None
        self.descending = []

    def sql(self, top=True):
        src = lambda s, a: "%s AS %s" % (s if isinstance(s, str) else "(%s)" % s.sql(False), a)  # noqa: E731
        s = "SELECT " + "DISTINCT " * self.distinct + ", ".join("%s AS c%d" % (e.sql(), i) for i, e in enumerate(self.items))
        s += " FROM " + src(*self.source)
        for kind, t, a, on in self.joins:
            s += " %s JOIN %s" % (kind, src(t, a)) + (" ON " + " AND ".join(c.sql() for c in on) if on else "")
        for word, xs, sep in (("WHERE", self.where, " AND "), ("GROUP BY", self.group, ", "), ("HAVING", self.having, " AND ")):
            if xs:
                s += " %s %s" % (word, sep.join(x.sql() for x in xs))
        if self.union:
            s += " %s %s" % (self.union[0], self.union[1].sql(False))
        if self.order:
            s += " ORDER BY " + ", ".join(
                "%d%s" % (i + 1, self.descending[i] if i < len(self.descending) else "") for i in range(len(self.items)))
        if self.limit is not None:
            s += " LIMIT %d" % self.limit
        if self.offset:
            s += " OFFSET %d" % self.offset
        return s

    def smaller(self):
        """Simpler queries, the biggest steps first. Some are not valid, which the caller finds out."""
        def but(**kw):
            q = copy.copy(self)
            q.__dict__.update(kw)
            return q
        if self.union:
            yield but(union=None)
            yield but(items=self.union[1].items, **{k: v for k, v in self.union[1].__dict__.items() if k != "items"})
        for i in range(len(self.joins)):
            yield but(joins=self.joins[:i] + self.joins[i + 1:])
        for name in ("where", "having"):
            if len(getattr(self, name)) > 1:
                yield but(**{name: []})
        for i in range(len(self.items)):
            if len(self.items) > 1 and not self.union:
                e = self.items[i].sql()
                yield but(items=self.items[:i] + self.items[i + 1:], descending=self.descending[:i] + self.descending[i + 1:])
                yield but(items=self.items[:i] + self.items[i + 1:], descending=self.descending[:i] + self.descending[i + 1:],
                          group=[g for g in self.group if g.sql() != e])
        if self.distinct:
            yield but(distinct=False)
        if self.offset:
            yield but(offset=None)
        if self.limit is not None:
            yield but(limit=None, offset=None)
        if self.order:
            yield but(order=False, limit=None, offset=None)
        if any(self.descending):
            yield but(descending=[])
        for name in ("where", "having", "group"):
            xs = getattr(self, name)
            for i in range(len(xs)):
                yield but(**{name: xs[:i] + xs[i + 1:]})
        if not isinstance(self.source[0], str):
            for q in self.source[0].smaller():
                yield but(source=(q, self.source[1]))
        for i, (kind, t, a, on) in enumerate(self.joins):
            for k in range(len(on)):
                if len(on) > 1:
                    yield but(joins=self.joins[:i] + [[kind, t, a, on[:k] + on[k + 1:]]] + self.joins[i + 1:])
                for c in on[k].smaller():
                    yield but(joins=self.joins[:i] + [[kind, t, a, on[:k] + [c] + on[k + 1:]]] + self.joins[i + 1:])
            if not isinstance(t, str):
                for q in t.smaller():
                    yield but(joins=self.joins[:i] + [[kind, q, a, on]] + self.joins[i + 1:])
        for name in ("where", "having", "items"):
            xs = getattr(self, name)
            for i in range(len(xs)):
                for s in xs[i].smaller():
                    yield but(**{name: xs[:i] + [s] + xs[i + 1:]})
        for i, g in enumerate(self.group):
            for s in g.smaller():
                # A key and the items equal to it change together.
                yield but(group=self.group[:i] + [s] + self.group[i + 1:],
                          items=[s if x.sql() == g.sql() else x for x in self.items])
        if self.union:
            for q in self.union[1].smaller():
                if len(q.items) == len(self.items):
                    yield but(union=(self.union[0], q))


def random_value(r, kind):
    if kind in ("int", "small"):
        return r.choice([0, 1, 2, 3, -1, 7, r.randrange(-50, 50), r.randrange(-10**6, 10**6)])
    if kind == "float":
        return r.choice([0.0, 1.0, -0.5, 0.25, r.randrange(-400, 400) / 4])
    if kind == "dec":
        return D(r.choice([0, 100, -125, r.randrange(-10**6, 10**6)])).scaleb(-2)
    if kind == "text":
        return r.choice(WORDS)
    if kind == "bool":
        return r.random() < 0.5
    if kind == "date":
        return DAY0 + datetime.timedelta(r.randrange(-40, 400))
    if r.random() < 0.7:
        # Around the hour that New York skips, or the one that it repeats; as local times, or the same hours in UTC.
        t = r.choice([datetime.datetime(2024, 3, 10, 1), datetime.datetime(2024, 11, 3, 0)])
        t += datetime.timedelta(minutes=r.randrange(0, 13) * 15, hours=5 if kind == "tz" else 0)
    else:
        t = datetime.datetime(2024, 1, 1) + datetime.timedelta(seconds=r.randrange(0, 40) * 1800)
    return t.replace(tzinfo=datetime.timezone.utc) if kind == "tz" else t


LAYOUT = {"group": 1000, "page": 100, "index": True, "dictionary": True, "bloom": False, "codec": "snappy", "zone": "UTC"}


def random_layout(r):
    """How the files are written, and the time zone of the session."""
    return {"group": r.choice([100, 700, 1000, 3000, 10000]), "page": r.choice([10, 64, 300, 1500]), "index": r.random() < 0.8,
            "dictionary": r.random() < 0.6, "bloom": r.random() < 0.4, "codec": r.choice(["snappy", "zstd", "none"]),
            "zone": r.choice(["UTC", "-05:00"] + ["America/New_York"] * 4)}


def random_tables(r, scans=False):
    """{name: (columns [(name, kind)], rows)}. The first column, `id`, is unique and never null. For `scans`, more times."""
    out = {}
    for k in range(r.randrange(1, 4)):
        kinds = [r.choice(list(TYPES) + ["ts", "ts", "tz"] * scans) for _ in range(r.randrange(1, 4) if scans else r.randrange(2, 6))]
        cols = [("id", "int")] + [("%s%d" % (t[0] if t != "ts" else "ts", i), t) for i, t in enumerate(kinds)]
        n = r.choice([0, 1, 5, 20, 60, 60, 300, 3000, 8000])
        nulls = r.choice([0, 0.1, 0.1, 0.5])
        few = {c: [random_value(r, t) for _ in range(r.choice([2, 5, 1000]))] for c, t in cols}
        for c, t in cols:
            if t in ("ts", "tz") and r.random() < 0.6:
                # Within a few quarters of an hour, so that the bounds are close to the hour in question.
                few[c] = [random_value(r, t)]
                few[c] += [few[c][0] + datetime.timedelta(minutes=15 * r.randrange(0, 7)) for _ in range(r.randrange(2, 9))]
        rows = [[i] + [None if r.random() < nulls else r.choice(few[c]) for c, t in cols[1:]] for i in range(n)]
        if n > 5 and r.random() < 0.7:
            # Sorted by a column, or nearly, so that row groups and pages have different bounds.
            by, far = r.randrange(1, len(cols)), r.choice([0, 0, n // 10])
            last = r.random() < 0.5
            place = sorted(range(n), key=lambda i: ((rows[i][by] is None) == last, 0 if rows[i][by] is None else rows[i][by]))
            place = [i for _, i in sorted((at + (r.randrange(far) if far else 0), i) for at, i in enumerate(place))]
            if r.random() < 0.3:
                place.reverse()
            rows = [rows[i] for i in place]
        out["t%d" % k] = (cols, rows)
    return out


def literal(kind, v):
    if v is None:
        return "NULL"
    if kind in ("int", "small"):
        return str(v) if v >= 0 else "(%d)" % v
    if kind == "bool":
        return "true" if v else "false"
    if kind == "float":
        return "CAST(%s AS DOUBLE)" % v
    if kind == "text":
        return "'%s'" % v.replace("'", "''")
    if kind in ("ts", "tz"):
        return "%s '%s'" % (TYPES[kind], v.isoformat(" "))
    return "CAST('%s' AS %s)" % (v, TYPES[kind])


# Casts that keep the order, or not.
# DataFusion 56 reads `CAST(i AS BOOLEAN) > false` as `i > 0`, which is wrong for negative numbers, so that is left out.
CASTS = {"int": ["small", "float", "text", "dec"], "small": ["int", "float", "text"], "float": ["int", "dec"],
         "dec": ["int", "float", "text"], "date": ["ts", "text"], "ts": ["tz", "tz", "date", "text"], "tz": ["ts", "ts", "date"]}


class Gen:
    """Makes queries over some tables. `scope` lists the columns in reach: (SQL, kind)."""

    def __init__(self, r, tables):
        self.r, self.tables, self.names = r, tables, 0

    def alias(self):
        self.names += 1
        return "x%d" % self.names

    def expr(self, scope, kind, depth):
        r = self.r
        kind = "int" if kind == "small" else kind
        cols = [c for c, k in scope if k == kind or (kind == "int" and k == "small")]
        if depth <= 0 or r.random() < 0.25:
            if cols and r.random() < 0.85:
                return E(kind, r.choice(cols))
            return E(kind, literal(kind, random_value(r, kind)))
        e = lambda k: self.expr(scope, k, depth - 1)  # noqa: E731
        same = [
            lambda: E(kind, "CASE WHEN ", e("bool"), " THEN ", e(kind), " ELSE ", e(kind), " END"),
            lambda: E(kind, "CASE WHEN ", e("bool"), " THEN ", e(kind), " END"),
            lambda: E(kind, "coalesce(", e(kind), ", ", e(kind), ")"),
            lambda: E(kind, "nullif(", e(kind), ", ", e(kind), ")"),
        ]
        own = {
            "int": [
                lambda: E(kind, "(", e(kind), r.choice([" + ", " - "]), e(kind), ")"),
                lambda: E(kind, "(", e(kind), " * ", literal("int", r.randrange(-3, 4)), ")"),
                lambda: E(kind, "(", e(kind), r.choice([" / ", " % "]), str(r.randrange(1, 9)), ")"),
                lambda: E(kind, "abs(", e(kind), ")"),
                lambda: E(kind, "(- ", e(kind), ")"),
                lambda: E(kind, "CAST(length(", e("text"), ") AS BIGINT)"),
                lambda: E(kind, "CAST(extract(%s FROM " % r.choice(["year", "month", "day", "dow", "week", "quarter"]), e("date"), ") AS BIGINT)"),
                lambda: E(kind, "CAST(", e("bool"), " AS BIGINT)"),
            ],
            "float": [
                lambda: E(kind, "(", e(kind), r.choice([" + ", " - "]), e(kind), ")"),
                # Adding 0.0 makes -0.0 a 0.0. DataFusion does not order them alike with and without LIMIT.
                lambda: E(kind, "(", e(kind), " * ", literal(kind, r.choice([0.5, 2.0, -1.0])), " + 0.0)"),
                lambda: E(kind, "CAST(", e(r.choice(["int", "dec"])), " AS DOUBLE)"),
                lambda: E(kind, r.choice(["(abs(", "(floor(", "(ceil(", "(round("]), e(kind), ") + 0.0)"),
            ],
            "dec": [
                lambda: E(kind, "(", e(kind), r.choice([" + ", " - "]), e(kind), ")"),
                lambda: E(kind, "CAST(", e(kind), " * ", literal(kind, D(r.randrange(-300, 300)).scaleb(-2)), " AS DECIMAL(20,4))"),
                lambda: E(kind, "abs(", e(kind), ")"),
            ],
            "text": [
                lambda: E(kind, r.choice(["upper(", "lower(", "trim(", "reverse("]), e(kind), ")"),
                lambda: E(kind, "(", e(kind), " || ", e(kind), ")"),
                lambda: E(kind, "substr(", e(kind), ", %d, %d)" % (r.randrange(1, 4), r.randrange(0, 5))),
                lambda: E(kind, "replace(", e(kind), ", 'a', ", e(kind), ")"),
                lambda: E(kind, "CAST(", e(r.choice(["int", "date", "bool", "dec"])), " AS VARCHAR)"),
            ],
            "date": [
                lambda: E(kind, "CAST(", e(kind), " + INTERVAL '%d %s' AS DATE)" % (r.randrange(-3, 40), r.choice(["day", "month"]))),
                lambda: E(kind, "CAST(date_trunc('%s', " % r.choice(["month", "year", "week", "quarter"]), e(kind), ") AS DATE)"),
                lambda: E(kind, "CAST(", e("ts"), " AS DATE)"),
            ],
            "ts": [
                lambda: E(kind, "date_trunc('%s', " % r.choice(["hour", "day", "minute"]), e(kind), ")"),
                lambda: E(kind, "(", e(kind), " + INTERVAL '%d %s')" % (r.randrange(-5, 50), r.choice(["hour", "minute", "day"]))),
            ],
            "tz": [
                lambda: E(kind, "CAST(", e("ts"), " AS %s)" % TYPES["tz"]),
                lambda: E(kind, "(", e(kind), " + INTERVAL '%d %s')" % (r.randrange(-5, 50), r.choice(["hour", "minute", "day"]))),
            ],
            "bool": [lambda: self.pred(scope, depth)] * 6,
        }[kind]
        return r.choice(own * 2 + same)()

    def scan_query(self):
        """A plain scan of a table with conditions that bounds, bloom filters and dictionaries may decide, often a top-k."""
        r, q = self.r, Query()
        name, cols = self.table()
        q.source = (name, "x")
        scope = [("x." + c, k) for c, k in cols]
        rows = self.tables[name][1]
        values = {"x." + c: [row[i] for row in rows if row[i] is not None] for i, (c, _) in enumerate(cols)}
        q.where = [self.column_pred(scope, values) for _ in range(r.choice([0, 1, 1, 1, 2, 2, 3]))]
        if len(q.where) > 1 and r.random() < 0.2:
            q.where = [E("bool", "(", q.where[0], " OR ", q.where[1], ")")] + q.where[2:]
        style = r.random()
        if style < 0.35:
            q.items = [E("int", "count(*)")] + [E(k, "%s(%s)" % (r.choice(["min", "max", "count"]), c)) for c, k in scope if k != "bool" and r.random() < 0.4]
            if r.random() < 0.5:
                q.group = [E(k, c) for c, k in r.sample(scope, r.choice([1, 1, 2]))]
                q.items = q.group + q.items
        else:
            q.items = [E(k, c) for c, k in r.sample(scope, r.randrange(1, len(scope) + 1))]
            if style < 0.75:
                q.order = True
                q.descending = [r.choice(["", " DESC", " NULLS FIRST", " DESC NULLS LAST"]) for _ in q.items]
                q.limit = r.choice([None, 1, 3, 10, 100, 1000])
                q.offset = r.choice([None, None, None, 5]) if q.limit else None
        return q

    def column_pred(self, scope, values={}):
        """A comparison of a column with a constant, which bounds may decide; also after a cast, which may change the order.

        `values` are those of each column; the constant is often one of them, or next to it."""
        r = self.r
        times = [x for x in scope if x[1] in ("ts", "tz")]
        c, k = r.choice(times if times and r.random() < 0.3 else scope)
        if k == "other":
            return self.pred(scope, 0)
        x, op = c, r.choice([" = ", " <> ", " < ", " <= ", " > ", " >= "])
        to = r.choice(CASTS.get(k, [k]))
        if r.random() < 0.4 and to != k:
            x = "%s(%s AS %s)" % (r.choice(["CAST", "CAST", "TRY_CAST"]), c, TYPES[to])
        elif r.random() < 0.6 and to != k and {k, to} == {"ts", "tz"}:
            pass  # The comparison itself casts.
        else:
            to = k
        near = values.get(c) and r.random() < 0.8
        v = r.choice(values[c]) if near else random_value(r, k)
        if near and k in ("ts", "tz"):
            v += datetime.timedelta(minutes=r.choice([0, 0, -15, 15, 45]))
            if to != k and to in ("ts", "tz"):
                # The same moment for the zone of New York, in winter or in summer.
                hours = datetime.timedelta(hours=r.choice([4, 5]))
                v = (v + hours).replace(tzinfo=datetime.timezone.utc) if to == "tz" else (v - hours).replace(tzinfo=None)
        elif near and k in ("int", "small"):
            v += r.choice([0, 0, -1, 1])
        if r.random() < 0.1 and to == k:
            return E("bool", "(", c, r.choice([" IS NULL", " IS NOT NULL"]), ")")
        if r.random() < 0.15 and to == k:
            more = [r.choice(values[c]) if values.get(c) else random_value(r, k) for _ in range(r.randrange(4))]
            return E("bool", "(", c, r.choice([" IN (", " IN (", " NOT IN ("]), ", ".join(literal(k, x) for x in [v] + more), "))")
        if near and {k, to} == {"ts", "tz"}:
            pass
        elif to == "text" and k in ("int", "small", "date", "dec"):
            # Written like the values of the column.
            v = str(v)
        elif to != k:
            v = random_value(r, to)
        return E("bool", "(", x, op, literal(to, v), ")")

    def pred(self, scope, depth):
        r = self.r
        if scope and r.random() < 0.35:
            return self.column_pred(scope)
        kinds = sorted({k for _, k in scope if k != "bool"}) or ["int"]
        k = r.choice(kinds)
        k = "int" if k == "small" else k
        e = lambda k: self.expr(scope, k, depth - 1)  # noqa: E731
        lit = lambda: literal(k, random_value(r, k))  # noqa: E731
        forms = [
            lambda: E("bool", "(", e(k), r.choice([" = ", " <> ", " < ", " <= ", " > ", " >= "]), e(k), ")"),
            lambda: E("bool", "(", e(k), r.choice([" = ", " <> ", " < ", " <= ", " > ", " >= "]), lit(), ")"),
            lambda: E("bool", "(", e(k), r.choice([" IS NULL", " IS NOT NULL"]), ")"),
            lambda: E("bool", "(", e(k), r.choice([" IS DISTINCT FROM ", " IS NOT DISTINCT FROM "]), e(k), ")"),
            lambda: E("bool", "(", e(k), r.choice([" IN (", " NOT IN ("]), ", ".join(lit() for _ in range(r.randrange(1, 6))), "))"),
            lambda: E("bool", "(", e(k), r.choice([" BETWEEN ", " NOT BETWEEN "]), lit(), " AND ", lit(), ")"),
            lambda: E("bool", "(", e("text"), r.choice([" LIKE ", " NOT LIKE ", " ILIKE "]),
                      "'%s'" % r.choice(["a%", "%a", "%a%", "a_", "_", "%", "", "a%b", "%50\\%", "x\\_y"]), ")"),
        ]
        if depth > 0:
            forms += [
                lambda: E("bool", "(", e("bool"), r.choice([" AND ", " OR "]), e("bool"), ")"),
                lambda: E("bool", "(NOT ", e("bool"), ")"),
                lambda: E("bool", "(", e("bool"), r.choice([" IS TRUE", " IS NOT TRUE", " IS FALSE", " IS UNKNOWN"]), ")"),
            ]
        return r.choice(forms)()

    def table(self):
        name = self.r.choice(list(self.tables))
        return name, self.tables[name][0]

    def source(self, depth):
        """A table or a subquery, with its alias and the columns it brings; and columns that identify its rows."""
        a = self.alias()
        if depth > 0 and self.r.random() < 0.2:
            q, kinds = self.query(depth - 1)
            while all(k == "other" for k in kinds):
                q, kinds = self.query(depth - 1)
            return q, a, [("%s.c%d" % (a, i), k) for i, k in enumerate(kinds) if k != "other"], None
        name, cols = self.table()
        return name, a, [("%s.%s" % (a, c), k) for c, k in cols], ["%s.id" % a]

    def subquery_pred(self, scope):
        """IN or EXISTS with a subquery over a table."""
        r, a = self.r, self.alias()
        name, cols = self.table()
        inner = [("%s.%s" % (a, c), k) for c, k in cols]
        pairs = [(o, i) for o, k in scope for i, j in inner if k == j]
        if not pairs:
            return self.pred(scope, 1)
        o, i = r.choice(pairs)
        cond = self.pred(inner, 1)
        if r.random() < 0.5:
            return E("bool", "(", o, r.choice([" IN ", " NOT IN "]), "(SELECT ", i, " FROM %s AS %s WHERE " % (name, a), cond, "))")
        return E("bool", r.choice(["(EXISTS ", "(NOT EXISTS "]), "(SELECT 1 FROM %s AS %s WHERE %s = %s AND " % (name, a, i, o), cond, "))")

    def aggregate(self, scope):
        r = self.r
        k = r.choice(["int", "float", "dec", "text", "date", "bool", "ts", "tz"])
        x = self.expr(scope, k, 1)
        num = k in ("int", "float", "dec")
        forms = [("int", ["count(*)"]), ("int", ["count(", x, ")"]), ("int", ["count(DISTINCT ", x, ")"])]
        if k != "bool":
            forms += [(k, ["min(", x, ")"]), (k, ["max(", x, ")"])] * 2
        else:
            forms += [(k, ["bool_and(", x, ")"]), (k, ["bool_or(", x, ")"])]
        if num:
            forms += [("dec" if k == "dec" else k, ["sum(", x, ")"])] * 3 + [("other", ["avg(", x, ")"])] * 2
            forms += [("other", ["stddev(", x, ")"]), (k, ["sum(DISTINCT ", x, ")"])]
            if k != "dec":  # DataFusion 57 cuts what is between two decimals, as we do; 56 does it in another order.
                forms.append((k, ["median(", x, ")"]))
        kind, parts = r.choice(forms)
        if r.random() < 0.15:
            parts = parts + [" FILTER (WHERE ", self.pred(scope, 1), ")"]
        return E(kind, *parts), kind

    def window(self, scope, ids):
        r = self.r
        part = [c for c, _ in scope if r.random() < 0.25][:2]
        order = [r.choice(scope)[0]] if r.random() < 0.7 else []
        order = ["%s%s" % (c, r.choice(["", " DESC", " DESC NULLS LAST", " NULLS FIRST"])) for c in order]
        total = ", ".join(order + ids)
        over = "PARTITION BY %s " % ", ".join(part) if part else ""
        k = r.choice(["int", "float", "dec"])
        x = self.expr(scope, k, 1)
        frame = r.choice(["", " ROWS BETWEEN %d PRECEDING AND CURRENT ROW" % r.randrange(4), " ROWS BETWEEN 1 PRECEDING AND 2 FOLLOWING",
                          " ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING", " ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING"])
        kind, parts = r.choice([
            ("int", ["row_number()"]), ("int", ["rank()"]), ("int", ["dense_rank()"]), ("int", ["ntile(%d)" % r.randrange(1, 5)]),
            (k, ["lag(", x, ")"]), (k, ["lead(", x, ", 2)"]), (k, ["first_value(", x, ")"]), (k, ["last_value(", x, ")"]),
            (k, ["sum(", x, ")"]), (k, ["min(", x, ")"]), (k, ["max(", x, ")"]), ("int", ["count(", x, ")"]), ("other", ["avg(", x, ")"]),
        ])
        name = parts[0]
        if name in ("rank()", "dense_rank()") and order:
            return E(kind, *parts, " OVER (%sORDER BY %s)" % (over, ", ".join(order))), kind
        if name[:3] in ("row", "ran", "den", "nti", "lag", "lea"):
            frame = ""
        elif r.random() < 0.3:
            # Without ORDER BY the frame is the partition. With RANGE, ties are peers.
            if name[:5] in ("first", "last_"):
                return E(kind, *parts, " OVER (%sORDER BY %s)" % (over, total)), kind
            return E(kind, *parts, " OVER (%s%s)" % (over, "ORDER BY " + ", ".join(order) if order else "")), kind
        return E(kind, *parts, " OVER (%sORDER BY %s%s)" % (over, total, frame)), kind

    def join_factor(self, t, on):
        """About how many rows of the table `t` match each row before it."""
        if not isinstance(t, str):
            return 3000 if not on else 300
        cols, rows = self.tables[t]
        if not on or not rows:
            return max(1, len(rows))
        name = on[0].sql().split(" = ")[1].split(".")[1]
        at = [c for c, _ in cols].index(name)
        return max(1, len(rows) / len({r[at] for r in rows}))

    def query(self, depth=1):
        """A query and the kinds of its columns."""
        r, q = self.r, Query()
        t, a, scope, ids = self.source(depth)
        q.source = (t, a)
        size = max(1, len(self.tables[t][1]) if isinstance(t, str) else 3000)
        while len(q.joins) < 3 and r.random() < 0.35:
            t, a, more, more_ids = self.source(depth)
            kind = r.choice(["INNER", "INNER", "LEFT", "RIGHT", "FULL", "LEFT SEMI", "LEFT ANTI", "CROSS"])
            pairs = [(x, y) for x, k in scope for y, j in more if k == j and not x.endswith(".id")]
            pairs = pairs or [(x, y) for x, k in scope for y, j in more if k == j]
            on = [E("bool", "%s = %s" % r.choice(pairs)) for _ in range(r.choice([1, 1, 2]))] if pairs else []
            if on and r.random() < 0.25:
                on.append(self.pred(scope + more, 1))
            if not on or kind == "CROSS":
                kind, on = "CROSS", []
            # Joins on few different values grow fast.
            size *= self.join_factor(t, on)
            if size > 100000:
                break
            if not on:
                kind = "CROSS"
            q.joins.append([kind, t, a, on])
            if kind not in ("LEFT SEMI", "LEFT ANTI"):
                scope = scope + more
                ids = ids and more_ids and ids + more_ids
        if r.random() < 0.6:
            q.where = [self.pred(scope, 2) for _ in range(r.choice([1, 1, 2, 3]))]
        if r.random() < 0.15:
            q.where.append(self.subquery_pred(scope))
        kinds = []
        style = r.random()
        if style < 0.45:
            for _ in range(r.choice([0, 1, 1, 2, 3])):
                k = r.choice(scope)[1] if r.random() < 0.8 else r.choice(list(TYPES))
                k = "int" if k == "small" else k
                g = self.expr(scope, k if k != "other" else "int", r.choice([0, 0, 1]))
                if any(c in g.sql() for c, _ in scope):
                    q.group.append(g)
                    q.items.append(g)
                    kinds.append(k)
            for _ in range(r.randrange(1 if q.items else 1, 4)):
                e, k = self.aggregate(scope)
                q.items.append(e)
                kinds.append(k)
            if r.random() < 0.2:
                q.having = [E("bool", "(count(*) %s %d)" % (r.choice([">", "<=", "="]), r.randrange(4)))]
        else:
            for _ in range(r.randrange(1, 5)):
                if ids and style > 0.75 and r.random() < 0.6:
                    e, k = self.window(scope, ids)
                else:
                    k = r.choice(list(TYPES))
                    k = "int" if k == "small" else k
                    e = self.expr(scope, k, 2)
                q.items.append(e)
                kinds.append(k)
            q.distinct = r.random() < 0.15
        if depth > 0 and r.random() < 0.1 and "other" not in kinds:
            o = Query()
            t, a, scope2, _ = self.source(0)
            o.source = (t, a)
            o.items = [self.expr(scope2, k, 1) for k in kinds]
            q.union = (r.choice(["UNION ALL", "UNION", "INTERSECT", "EXCEPT"]), o)
        if r.random() < 0.35:
            q.order = True
            q.descending = [r.choice(["", " DESC", " NULLS FIRST", " DESC NULLS LAST"]) for _ in q.items]
            if r.random() < 0.6:
                q.limit = r.choice([0, 1, 3, 10, 100])
                q.offset = r.choice([None, None, 1, 5])
        return q, kinds
