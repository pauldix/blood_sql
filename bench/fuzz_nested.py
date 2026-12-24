"""Random tables with nested columns, and queries over them, for `fuzz.py --nested`.

A kind is the name of a scalar type, or ("struct", ((name, kind), ..)), ("list", kind) or ("map", "text", kind). Values are
dicts, lists and lists of pairs, with None at every level. Everything reaches the generator of plain queries as well:
a field such as `x.s0['a']` is a column like others there, with the values that it has.
"""
import pyarrow as pa

import fuzz_gen as gen
from fuzz_gen import E, Query

SCALARS = ["int", "int", "small", "text", "text", "text", "float", "bool", "date", "ts"]
KEYS = ["k0", "k1", "k2", "a longer key, over 12 bytes"]
ARROW = {"int": pa.int64(), "small": pa.int32(), "float": pa.float64(), "dec": pa.decimal128(9, 2), "text": pa.string(),
         "bool": pa.bool_(), "date": pa.date32(), "ts": pa.timestamp("ns"), "tz": pa.timestamp("us", "UTC")}
SCAN_BATCH = 8192  # `FILE_BATCH` of pkg/exec.
LONG = ["%s, then more of it; " % w * n for w, n in (("abc", 9), ("xyz", 40), ("q", 300))]  # Few "a", for replace().


def nested(kind):
    return not isinstance(kind, str)


def freeze(kind):
    """A kind as it comes from JSON, with tuples again."""
    return tuple(freeze(k) for k in kind) if isinstance(kind, (list, tuple)) else kind


def arrow_type(kind):
    if not nested(kind):
        return ARROW[kind]
    if kind[0] == "struct":
        return pa.struct([(n, arrow_type(k)) for n, k in kind[1]])
    return pa.list_(arrow_type(kind[1])) if kind[0] == "list" else pa.map_(arrow_type(kind[1]), arrow_type(kind[2]))


def sql_type(kind):
    if not nested(kind):
        return gen.TYPES[kind]
    if kind[0] == "struct":
        return "STRUCT<%s>" % ", ".join("%s %s" % (n, sql_type(k)) for n, k in kind[1])
    return sql_type(kind[1]) + "[]" if kind[0] == "list" else "MAP<%s, %s>" % (sql_type(kind[1]), sql_type(kind[2]))


def literal(kind, v):
    if not nested(kind) or v is None:
        return gen.literal(kind, v)
    if kind[0] == "struct":
        return "named_struct(%s)" % ", ".join("'%s', %s" % (n, literal(k, v[n])) for n, k in kind[1])
    if kind[0] == "list":
        return "make_array(%s)" % ", ".join(literal(kind[1], x) for x in v)
    return "MAP {%s}" % ", ".join("%s: %s" % (literal(kind[1], k), literal(kind[2], x)) for k, x in v)


def encode(v, scalar):
    if isinstance(v, dict):
        return {k: encode(x, scalar) for k, x in v.items()}
    return [encode(x, scalar) for x in v] if isinstance(v, (list, tuple)) else scalar(v)


def decode(kind, v, scalar):
    if not nested(kind) or v is None:
        return scalar(kind, v)
    if kind[0] == "struct":
        return {n: decode(k, v[n], scalar) for n, k in kind[1]}
    if kind[0] == "list":
        return [decode(kind[1], x, scalar) for x in v]
    return [(k, decode(kind[2], x, scalar)) for k, x in v]


def random_kind(r, depth):
    if depth == 0 or r.random() < 0.25:
        return r.choice(SCALARS)
    how = r.random()
    if how < 0.5:
        return ("struct", tuple((n, random_kind(r, depth - 1)) for n in "abcd"[:r.randrange(1, 5)]))
    return ("list", random_kind(r, depth - 1)) if how < 0.85 else ("map", "text", random_kind(r, depth - 1))


def random_value(r, kind, nulls, long, top=True):
    """`long`: the texts to use now and then."""
    if not top and r.random() < nulls:
        return None
    if not nested(kind):
        return r.choice(long) if kind == "text" and r.random() < 0.05 else gen.random_value(r, kind)
    if kind[0] == "struct":
        return {n: random_value(r, k, nulls, long, False) for n, k in kind[1]}
    n = r.choice([0, 0, 1, 1, 2, 3, r.randrange(12)])
    if kind[0] == "list":
        return [random_value(r, kind[1], nulls, long, False) for _ in range(n)]
    return [(k, random_value(r, kind[2], nulls, long, False)) for k in r.sample(KEYS, min(n, len(KEYS)))]


def random_layout(r, tables):
    """How the files are written: small pages and row groups, or, for many rows, some that are longer than a batch.

    Rows are passed over within a page, or by leaving out whole ones."""
    out = gen.random_layout(r)
    out["page"] = r.choice([5, 10, 64, 64, 300, 1500])
    if any(len(rows) > SCAN_BATCH for _, rows in tables.values()):
        out["group"] = r.choice([out["group"], 20000, 100000, 100000])
        # 20000 is the usual limit. A page that starts within a batch and ends some batches later is the hardest.
        out["page"] = r.choice([out["page"], 3000, 11000, 13500, 20000, 20000, 30000, 100000])
    out["version"] = r.choice(["1.0", "2.0"])
    out["writer"] = r.choice(["pyarrow", "pyarrow", "ours"])
    out["batch"] = r.choice([1, 7, 100])
    return out


def random_tables(r):
    out = {}
    for t in range(r.choice([1, 2, 2])):
        cols = [("id", "int"), ("i0", "int")]
        flat = r.random() < 0.35  # Structs only. Their rows are passed over in another way than lists.
        for i in range(r.randrange(1, 4)):
            k = "text"
            while not nested(k) or flat and ("list" in repr(k) or "map" in repr(k)):
                k = random_kind(r, 3)
            cols.append(("%s%d" % (k[0][0], i + 1), k))
        n = r.choice([0, 1, 5, 40, 300, 300, 2000, 5000])
        lists = max(repr(k).count("list") + repr(k).count("map") for _, k in cols)
        if lists == 0 or lists == 1 and r.random() < 0.3:
            # A scan reads so many rows at once, and passes over rows between two of its batches.
            n = r.choice([n, r.randrange(3 * SCAN_BATCH, 7 * SCAN_BATCH)])
        elif lists > 1:
            n = min(n, 300)
        rows = [[i, r.choice([None, 0, 1, 2, r.randrange(-50, 50)])] for i in range(n)]
        for at in range(2, len(cols)):
            name, k = cols[at]
            # A field with the number of the row: equal values would hide that rows come from the wrong place.
            count = n > SCAN_BATCH and k[0] == "struct" and r.random() < 0.7
            if count:
                cols[at] = name, ("struct", k[1] + (("n", "int"),))
            nulls, repeat = r.choice([0, 0.1, 0.1, 0.4]), r.choice([1, 1, 1, 20, 200])
            few = [random_value(r, k, nulls, LONG if n <= 300 else LONG[:2] if n <= SCAN_BATCH else LONG[:1]) for _ in range(r.choice([3, 50, 3000]))]
            v = None
            for i in range(n):
                # With `repeat` there are runs of equal values, and of nulls.
                if i % repeat == 0:
                    v = None if r.random() < nulls else r.choice(few)
                rows[i].append(dict(v, n=None if r.random() < nulls else i) if count and v is not None else v)
        if n > 5 and r.random() < 0.5:
            # By a field or a column, so that bounds rule out some of the rows.
            at = r.choice([p for i, (c, k) in enumerate(cols) for p in paths(c, k, lambda row, i=i: row[i]) if not nested(p[1])])
            key = [(at[2](row) is not None, at[2](row)) if at[2](row) is not None else (False, 0) for row in rows]
            rows = [rows[i] for i in sorted(range(n), key=lambda i: (key[i][0], key[i][1] if key[i][0] else 0))]
        out["t%d" % t] = (cols, rows)
    return out


def repeated(cols, rows, count):
    """A table of `count` rows, for kept cases: `rows` again and again, with the number of the row in `id` and in fields `n`."""
    out = []
    for i in range(count):
        row = [dict(v, n=i) if isinstance(v, dict) and v.get("n") is not None else v for v in rows[i % len(rows)]]
        out.append([i if c == "id" else v for (c, _), v in zip(cols, row)])
    return cols, out


def paths(sql, kind, get):
    """A column and all that is reached from it: (SQL, kind, the value for a row)."""
    yield sql, kind, get
    if not nested(kind):
        return
    if kind[0] == "struct":
        for n, k in kind[1]:
            yield from paths("%s['%s']" % (sql, n), k, lambda row, n=n: (get(row) or {}).get(n))
    elif kind[0] == "list":
        for i in (1, 2, -1):
            yield from paths("%s[%d]" % (sql, i), kind[1], lambda row, i=i: item(get(row), i))
    else:
        for key in KEYS[:2]:
            yield from paths("%s['%s']" % (sql, key), kind[2], lambda row, key=key: dict(get(row) or []).get(key))


def item(v, i):
    v = v or []
    i = i - 1 if i > 0 else len(v) + i
    return v[i] if 0 <= i < len(v) else None


def comparable(kind):
    """Whether values can be keys. Maps cannot."""
    return "'map'" not in repr(kind)


class Gen(gen.Gen):
    def reach(self, name, alias):
        """All paths of a table, and the values of the scalar ones."""
        cols, rows = self.tables[name]
        every = [p for i, (c, k) in enumerate(cols) for p in paths("%s.%s" % (alias, c), k, lambda row, i=i: row[i])]
        some = rows if len(rows) < 60 else self.r.sample(rows, 60)
        values = {s: [v for v in (get(row) for row in some) if v is not None and v not in LONG] for s, k, get in every if not nested(k)}
        return [(s, k) for s, k, _ in every], values

    def plain(self, scope):
        return [(s, k) for s, k in scope if not nested(k)]

    def nested_expr(self, scope, depth):
        """An expression around something nested: (E, kind); the kind is "other" if nothing may be built upon it."""
        r = self.r
        s, k = r.choice([x for x in scope if nested(x[1])] or [("make_array(1, NULL)", ("list", "int"))])
        x = E(k, s)
        forms = [lambda: (x, k)] * 5 + [lambda: (E("int", "CASE WHEN ", x, " IS NULL THEN 1 ELSE 0 END"), "int")]
        if depth > 0:
            same = [(s, k)] + [y for y in scope if y[1] == k]
            forms += [
                lambda: (E(k, "coalesce(", x, ", ", r.choice(same)[0], ")"), k),
                lambda: (E(k, "CASE WHEN ", self.pred(self.plain(scope), 1), " THEN ", x, " END"), k),
                lambda: self.made(scope),
            ]
        if k[0] == "list":
            forms += [lambda: self.list_call(scope, x, k)] * 8
        elif k[0] == "map":
            forms += [
                lambda: (E("int", "cardinality(", x, ")"), "other"),
                lambda: (E(("list", "text"), "map_keys(", x, ")"), ("list", "text")),
                lambda: (E(("list", k[2]), "map_values(", x, ")"), ("list", k[2])),
                lambda: (E("other", "map_extract(", x, ", '%s')" % r.choice(KEYS)), "other"),
            ]
        return r.choice(forms)()

    def made(self, scope):
        """A struct or a list of values that are read elsewhere."""
        r = self.r
        if r.random() < 0.5:
            parts = [r.choice(scope) for _ in range(r.randrange(1, 4))]
            k = ("struct", tuple(("abcd"[i], p[1]) for i, p in enumerate(parts)))
            return E(k, "named_struct(", ", ".join("'%s', %s" % ("abcd"[i], p[0]) for i, p in enumerate(parts)), ")"), k
        s, k = r.choice(scope)
        like = [p[0] for p in scope if p[1] == k]
        return E(("list", k), "make_array(", ", ".join([s] + [r.choice(like) for _ in range(r.randrange(3))]), ")"), ("list", k)

    def list_call(self, scope, x, k):
        r, one = self.r, k[1]
        forms = [
            (["cardinality(", x, ")"], "other"), (["array_length(", x, ")"], "other"), (["empty(", x, ")"], "bool"),
            (["array_slice(", x, ", %d, %d)" % (r.randrange(-3, 4), r.randrange(-3, 6))], k), (["array_reverse(", x, ")"], k),
            (["array_concat(", x, ", ", x, ")"], k), (["array_pop_back(", x, ")"], k), (["array_pop_front(", x, ")"], k),
            ([x, "[%d]" % r.randrange(1, 5)], one),
        ]
        if not nested(one):
            v = self.expr(self.plain(scope), one, 0)
            v = E(v.kind, "CAST(", v, " AS %s)" % gen.TYPES[one])
            forms += [(["array_has(", x, ", ", v, ")"], "bool"), (["array_position(", x, ", ", v, ")"], "other"),
                      (["array_append(", x, ", ", v, ")"], k), (["array_remove(", x, ", ", v, ")"], k),
                      (["array_sort(", x, ")"], k), (["array_distinct(", x, ")"], "bag"),
                      (["array_to_string(", x, ", '|')"], "text" if one == "text" else "other")] * 2
        elif one[0] == "list":
            forms += [(["flatten(", x, ")"], one)] * 3
        parts, kind = r.choice(forms)
        if kind == "bag":  # The order of the items is open.
            return E(k, "array_sort(", *parts, ")"), k
        return E(kind, *parts), kind

    def sparse(self, c, most):
        """A condition for few rows between which a scan has whole batches without any. `c` counts the rows, up to `most`."""
        r = self.r
        step = r.randrange(SCAN_BATCH, 5 * SCAN_BATCH // 2)
        v = r.randrange(max(most, 1))
        return E("bool", r.choice([
            "(%s %% %d = %d)" % (c, step, v % step), "(%s %% %d < %d)" % (c, step, r.randrange(1, 200)),
            "(%s IN (%s))" % (c, ", ".join(str(v + step * i) for i in range(-3, 4) if 0 <= v + step * i <= most)),
            "(%s IN (%s))" % (c, ", ".join(str(r.randrange(max(most, 1))) for _ in range(r.randrange(2, 7)))),
            "(%s < %d OR %s > %d)" % (c, r.randrange(700), c, most - r.randrange(SCAN_BATCH))]))

    def condition(self, scope, values):
        """A condition, most often on what bounds or dictionaries know."""
        r = self.r
        plain, how = self.plain(scope), r.random()
        ids = [s for s, k in scope if s.endswith(".id") and values.get(s)]
        if ids and how < 0.35:
            c = r.choice(ids)
            v = r.choice(values[c])
            return E("bool", r.choice([
                "(%s >= %d AND %s < %d)" % (c, v, c, v + r.choice([1, 3, 40, 700])), "(%s %% %d = %d)" % (c, r.choice([3, 50, 211]), r.randrange(3)),
                "(%s > %d)" % (c, v), "(%s < %d)" % (c, v), "(%s IN (%d, %d, %d))" % (c, v, v + 9, v + 333)]))
        if how < 0.75:
            return self.column_pred(plain, values)
        if how < 0.9:
            s, k = r.choice([x for x in scope if nested(x[1])] or scope)
            return E("bool", "(", s, r.choice([" IS NULL", " IS NOT NULL"]), ")")
        return self.pred(plain, 1)

    def items(self, scope, n):
        """Things to put out, and their kinds: whole columns and fields, and what functions make of them."""
        r, out = self.r, []
        for _ in range(n):
            how = r.random()
            if how < 0.35:
                s, k = r.choice([x for x in scope if nested(x[1]) and "[" not in x[0]] or scope)
                out.append((E(k, s), k))
            elif how < 0.6:
                s, k = r.choice(scope)
                out.append((E(k, s), k))
            elif how < 0.85:
                out.append(self.nested_expr(scope, 1))
            else:
                k = r.choice(["int", "text", "float", "bool"])
                out.append((self.expr(self.plain(scope), k, 1), k))
        return out

    def nested_query(self, depth=1):
        """A query and the kinds of its columns."""
        r, q = self.r, Query()
        name = r.choice(list(self.tables))
        a = self.alias()
        scope, values = self.reach(name, a)
        q.source = (name, a)
        if depth > 0 and r.random() < 0.15:
            inner, kinds = self.nested_query(0)
            inner.order, inner.limit, inner.offset = False, None, None
            q.source = (inner, a)
            scope = [(s, k) for i, k0 in enumerate(kinds) if k0 != "other" for s, k, _ in paths("%s.c%d" % (a, i), k0, None)]
            values = {}
            if not self.plain(scope):
                q.source = (name, a)
                scope, values = self.reach(name, a)
        size = max(1, len(self.tables[name][1]))
        if r.random() < 0.25:
            other, b = r.choice(list(self.tables)), self.alias()
            more, more_values = self.reach(other, b)
            pairs = [(x, y) for x, k in scope for y, j in more if k == j and comparable(k) and k != "bool"]
            near = [p for p in pairs if p[1] == b + ".id"]
            if pairs and size * len(self.tables[other][1]) < 200000 or near:
                on = [E("bool", "%s = %s" % r.choice(pairs if size * len(self.tables[other][1]) < 200000 else near))]
                kind = r.choice(["INNER", "INNER", "LEFT", "RIGHT", "FULL", "LEFT SEMI", "LEFT ANTI"])
                q.joins.append([kind, other, b, on])
                if kind not in ("LEFT SEMI", "LEFT ANTI"):
                    scope, values = scope + more, {**values, **more_values}
        q.where = [self.condition(scope, values) for _ in range(r.choice([0, 1, 1, 1, 2, 3]))]
        ids = [s for s, _ in scope if s.endswith(".id") and max(values.get(s) or [0]) > SCAN_BATCH]
        if ids and r.random() < 0.8:
            q.where = [self.sparse(r.choice(ids), len(self.tables[name][1]))] + q.where[:r.choice([0, 0, 0, 1])]
        if len(q.where) > 1 and r.random() < 0.25:
            q.where = [E("bool", "(", q.where[0], " OR ", q.where[1], ")")] + q.where[2:]
        how = r.random()
        if how < 0.2:
            keys = [x for x in scope if comparable(x[1])]
            q.group = [E(k, s) for s, k in r.sample(keys, min(len(keys), r.choice([0, 1, 1, 2])))]
            got = [(g, g.kind) for g in q.group] + [self.nested_aggregate(scope) for _ in range(r.randrange(1, 4))]
        elif how < 0.35:
            lists = [x for x in scope if nested(x[1]) and x[1][0] == "list"]
            got = self.items(scope, r.randrange(1, 3))
            for s, k in r.sample(lists, min(len(lists), r.choice([1, 1, 2]))):
                got.append((E(k[1], "unnest(", E(k, s), ")"), k[1]))
        else:
            got = self.items(scope, r.randrange(1, 5))
            if q.joins or r.random() < 0.7:
                ids = [(E("int", s), "int") for s, _ in scope if s.endswith(".id")]
                got = ids + got
            q.distinct = r.random() < 0.05 and all(comparable(k) for _, k in got)
        q.items = [e for e, _ in got]
        kinds = [k for _, k in got]
        if r.random() < 0.3 and all(comparable(k) for k in kinds):
            q.order = True
            q.descending = [r.choice(["", " DESC", " NULLS FIRST", " DESC NULLS LAST"]) for _ in q.items]
            q.limit = r.choice([None, 1, 3, 10, 100])
            q.offset = r.choice([None, None, 5]) if q.limit else None
        return q, kinds

    def nested_aggregate(self, scope):
        r = self.r
        s, k = r.choice(scope)
        ids = [c for c, _ in scope if c.endswith(".id")]
        if len(ids) < len({c.split(".")[0] for c, _ in scope}):
            ids = []  # A subquery without its row numbers: the order of the values is open.
        forms = [("int", "count(*)"), ("int", "count(%s)" % s)]
        if ids:
            order = ", ".join(ids)
            forms += [(("list", k), "array_agg(%s ORDER BY %s)" % (s, order)), (k, "first_value(%s ORDER BY %s)" % (s, order)),
                      (k, "last_value(%s ORDER BY %s)" % (s, order))]
        if comparable(k):
            forms.append(("int", "count(DISTINCT %s)" % s))
        if not nested(k) and k != "bool":
            forms += [(k, "min(%s)" % s), (k, "max(%s)" % s)] * 2
        kind, text = r.choice(forms)
        return E(kind, text), kind
