"""The queries of large.py, by part. See large_tables.py for the tables."""


class Q:
    """A query. `ref`: what DataFusion runs instead, with `ref_setup` before it. `setup` runs before ours. `memory`: the limit
    for the runs with little memory. `cross`: statements and a query with which DataFusion reads what we wrote."""

    def __init__(self, name, sql, ordered=False, settings=(), setup=(), ref=None, ref_setup=(), memory="40M", cross=None):
        self.name, self.sql, self.ordered, self.settings, self.setup = name, sql, ordered, list(settings), list(setup)
        self.ref, self.ref_setup, self.memory, self.cross = ref, list(ref_setup), memory, cross


MERGE = ["SET datafusion.optimizer.prefer_hash_join = false"]
# `AS MATERIALIZED` is only known in this dialect.
POSTGRES = ["SET datafusion.sql_parser.dialect = 'PostgreSQL'"]
KINDS = {"inner": "JOIN", "left": "LEFT JOIN", "right": "RIGHT JOIN", "full": "FULL JOIN"}
HALVES = {"semi": "LEFT SEMI JOIN", "anti": "LEFT ANTI JOIN", "right_semi": "RIGHT SEMI JOIN", "right_anti": "RIGHT ANTI JOIN"}


def join(name, on, kind="inner", left="a", right="b", more="", **kw):
    if kind in HALVES:
        side = "b" if kind.startswith("right") else "a"
        return Q(name, "SELECT {0}.id, {0}.t, {0}.w1 FROM {1} a {2} {3} b ON {4}".format(side, left, HALVES[kind], right, on), **kw)
    return Q(name, "SELECT a.id, b.id AS bid, a.t, b.w2, a.v + b.v AS v%s FROM %s a %s %s b ON %s" % (more, left, KINDS[kind], right, on), **kw)


def joins():
    out = []
    keys = {"text": "a.t = b.t", "long_text": "a.tl = b.tl", "near": "a.near = b.near", "null_text": "a.tn = b.tn", "wide": "a.w1 = b.w1",
            "two_wide": "a.w1 = b.w1 AND a.w2 = b.w2", "text_and_wide": "a.t = b.t AND a.w1 = b.w1", "null_wide": "a.wn = b.wn", "time": "a.at = b.at",
            "decimal": "a.dec = b.dec", "float": "a.f = b.f", "late": "a.u = b.u AND a.late = b.late", "day_and_number": "a.day = b.day AND a.u = b.u",
            "null_safe": "a.tn IS NOT DISTINCT FROM b.tn AND a.u = b.u"}
    out += [join(k, on) for k, on in keys.items()]
    for kind in ("left", "right", "full", "semi", "anti", "right_semi", "right_anti"):
        out.append(join("text_" + kind, "a.t = b.t", kind))
        out.append(join("null_two_" + kind, "a.wn = b.wn AND a.tn = b.tn", kind))
        out.append(join("filter_" + kind, "a.near = b.near AND a.v < b.v", kind))
    # The other table is the smaller one, and so the side that is kept.
    small, few = "(SELECT * FROM a WHERE v < -500)", "(SELECT * FROM b WHERE v < -500)"
    for kind in ("inner", "left", "right", "full", "anti", "right_anti"):
        out.append(join("small_left_" + kind, "a.tl = b.tl", kind, left=small))
        out.append(join("small_right_" + kind, "a.w1 = b.w1 AND a.w2 = b.w2", kind, right=few))
    out.append(join("skew", "a.skew = b.skew AND a.third = b.third"))
    out.append(Q("many_matches", "SELECT a.id, b.id AS bid FROM (SELECT * FROM a WHERE id % 20 = 0) a JOIN (SELECT * FROM b WHERE id % 20 = 0) b "
                 "ON a.c = b.c AND a.day = b.day"))
    out.append(Q("three", "SELECT a.id, b.id AS bid, s.id AS sid FROM a JOIN b ON a.t = b.t JOIN sorted s ON s.tl = b.tl AND s.w1 = a.w1"))
    out.append(Q("sum_of_big", "SELECT big.id, a.id AS aid, a.t FROM big JOIN a ON big.k = a.u WHERE big.few < 300"))
    out.append(Q("range", "SELECT a.id, d.id AS did FROM a JOIN (SELECT * FROM b WHERE id < 40) d ON a.u > d.u AND a.u < d.u + 5000"))
    return out


def merge_joins():
    out = []
    for kind in list(KINDS) + ["semi", "anti"]:
        out.append(join("text_" + kind, "a.t = b.t", kind, settings=MERGE, memory="60M"))
        out.append(join("null_two_" + kind, "a.wn = b.wn AND a.tn = b.tn", kind, settings=MERGE, memory="60M"))
        out.append(join("filter_" + kind, "a.near = b.near AND a.v < b.v", kind, settings=MERGE, memory="60M"))
    return out


# Values of a group, by which rows in the wrong group are seen.
STATES = "count(*) AS n, min(id) AS lo, max(id) AS hi, sum(v) AS s"


def groups():
    keys = {"text": "t", "long_text": "tl", "near": "near", "null_text": "tn", "wide": "w1", "two_wide": "w1, w2", "text_and_wide": "t, w1", "late": "u, late",
            "three": "third, late, c", "null_wide": "wn, late", "decimal": "dec", "float": "f", "time": "at, day", "day_text": "day, c", "skew": "skew",
            "bool": "yes, u % 1000", "nothing_new": "u, t, w1, dec, f"}
    out = [Q("by_" + k, "SELECT %s, %s FROM b GROUP BY %s" % (by, STATES, by)) for k, by in keys.items()]
    out += [Q("sorted_" + k, "SELECT %s, %s FROM sorted GROUP BY %s" % (keys[k], STATES, keys[k])) for k in ("text", "late", "two_wide", "near")]
    # The case of two whole numbers that no longer fit into one word at the last row.
    out.append(Q("late_last", "SELECT x, y, count(*) AS n, max(x) AS m FROM (SELECT u AS x, CASE WHEN u = 799999 THEN 1099511627776 ELSE 1 END AS y FROM a) GROUP BY x, y"))
    # Statistics of a file give the width of its columns away, but not of what is computed from them.
    hidden = "(SELECT id, v, c, third, CASE WHEN id %% 1000 = -1 THEN 0 ELSE u END AS x, CASE WHEN id = %d THEN 1099511627776 ELSE %s END AS y, CASE WHEN id < %d THEN 1 ELSE w1 END AS z FROM %s)"
    for name, at, small, wide, table in (("middle", 250_000, "1", 10**9, "a"), ("end", 599_990, "v", 10**9, "b"), ("again", 300_000, "third % 5", 400_000, "b"), ("start", 5, "third", 10, "sorted")):
        source = hidden % (at, small, wide, table)
        out.append(Q("hidden_" + name, "SELECT x, y, %s FROM %s GROUP BY x, y" % (STATES, source)))
        out.append(Q("hidden_three_" + name, "SELECT x, y, z, %s FROM %s GROUP BY x, y, z" % (STATES, source)))
    states = {
        "texts": "min(tl), max(tl), min(t), max(near), min(tn)", "average": "avg(v), avg(x), avg(dec), sum(x), sum(dec)", "distinct": "count(DISTINCT c), count(DISTINCT v), count(tn)",
        "median": "median(v), median(x)", "ordered": "first_value(t ORDER BY id), last_value(tl ORDER BY id), first_value(v ORDER BY v DESC, id)",
        "lists": "array_agg(t ORDER BY id), string_agg(c, ',' ORDER BY id)", "spread": "stddev(v), var_pop(v), corr(v, id)", "bits": "bit_xor(u), bit_or(v), bool_and(yes), bool_or(yes)",
        "filtered": "sum(v) FILTER (WHERE yes), max(t) FILTER (WHERE v > 0), count(*) FILTER (WHERE x > 1)", "times": "min(at), max(day), min(dec), max(f)",
    }
    for k, s in states.items():
        for by, name in (("near", "many"), ("third, late", "threes"), ("c", "few")):
            if not (k == "lists" and name == "few"):
                out.append(Q("%s_%s" % (k, name), "SELECT %s, %s FROM b GROUP BY %s" % (by, s, by)))
    out.append(Q("texts_all", "SELECT count(*), min(tl), max(tl), count(DISTINCT t), count(DISTINCT w1), sum(dec), median(u) FROM b"))
    # The estimates of the engines differ, but both must be near the truth.
    out.append(Q("estimate", "SELECT c, abs(CAST(approx_distinct(t) AS BIGINT) - count(DISTINCT t)) <= 0.05 * count(DISTINCT t) + 1 AS near FROM b GROUP BY c"))
    out.append(Q("sets", "SELECT c, day, yes, %s FROM b GROUP BY GROUPING SETS ((c, day), (yes), (day, yes), ())" % STATES))
    out.append(Q("rollup", "SELECT c, third, %s FROM b GROUP BY ROLLUP (c, third)" % STATES))
    out.append(Q("big_text", "SELECT t, %s FROM big GROUP BY t" % STATES))
    out.append(Q("big_wide", "SELECT w, few, %s FROM big WHERE few < 500 GROUP BY w, few" % STATES))
    out.append(Q("having", "SELECT near, %s FROM b GROUP BY near HAVING count(*) > 1" % STATES))
    out.append(Q("of_groups", "SELECT n, count(*), sum(s), min(t) FROM (SELECT t, %s FROM big GROUP BY t) GROUP BY n" % STATES))
    out.append(Q("of_join", "SELECT a.t, count(*) AS n, max(b.id) AS hi, sum(a.v) AS s FROM a JOIN b ON a.near = b.near GROUP BY a.t"))
    # Finished rows are moved into the result, so nobody else may still need them.
    grouped = "SELECT t, w1, %s FROM b GROUP BY t, w1" % STATES
    out.append(Q("twice_the_column", "SELECT t, n, t AS again, s, n AS n2, t AS third FROM (%s)" % grouped))
    for name, sql in (("cte_twice", "SELECT t, n, s FROM g UNION ALL SELECT t, hi, s FROM g"),
                      ("cte_and_join", "SELECT x.t, x.n, y.s, y.t AS t2 FROM g x JOIN g y ON x.t = y.t AND x.lo = y.hi")):
        # The reference does not know the word, which only says that `g` is computed once.
        out.append(Q(name, "WITH g AS MATERIALIZED (%s) %s" % (grouped, sql), settings=POSTGRES, ref="WITH g AS (%s) %s" % (grouped, sql)))
    out.append(Q("then_sorted", "SELECT t, s, t AS again, lo FROM (%s) ORDER BY s, lo" % grouped, ordered=True))
    out.append(Q("then_window", "SELECT t, lo, s, sum(s) OVER (PARTITION BY t ORDER BY lo) AS r, t AS again FROM (%s)" % grouped))
    out.append(Q("both_halves", "%s UNION ALL %s" % (grouped, grouped.replace("FROM b", "FROM a"))))
    return out


def limits():
    """Groups with a limit and no order: ours are the first ones that appear, and `id` is the number of the row."""
    keys = {"text": "t", "long_text": "tl", "null_text": "tn", "near": "near", "wide": "w1, w2", "null_wide": "wn, tn", "late": "u, late", "decimal": "dec, u",
            "float": "f", "null_float": "x", "time": "at, day", "skew": "skew", "number": "u", "few": "c", "few_two": "c, yes", "computed": "upper(t), v % 50"}
    out = []

    def first(name, what, of, limit):
        sql = "SELECT %%s FROM %s GROUP BY %s" % (of, ", ".join(str(i + 1) for i in range(what.count(",") + 1)) if "upper" in what else what)
        more = "sum(v) FILTER (WHERE yes), avg(x), min(tl), max(near), count(DISTINCT c)" if of == "b" else "max(few)"
        columns = "%s, %s, %s" % (what, "count(*) AS n, min(id) AS lo, max(id) AS hi" if of == "big" else STATES, more)
        out.append(Q(name, sql % columns + limit, ref="SELECT * FROM (%s ORDER BY min(id)%s)" % (sql % columns, limit)))

    for k, by in keys.items():
        for n in (10, 700):
            first("%s_%d" % (k, n), by, "b", " LIMIT %d%s" % (n, " OFFSET 7" if n > 10 else ""))
    first("big_text", "t", "big", " LIMIT 20")
    first("big_two", "t, few", "big", " LIMIT 8192")
    out.append(Q("distinct", "SELECT DISTINCT tl, c FROM b LIMIT 15", ref="SELECT tl, c FROM (SELECT tl, c, min(id) AS lo FROM b GROUP BY tl, c ORDER BY lo LIMIT 15)"))
    out.append(Q("having", "SELECT count(*), min(n) FROM (SELECT near, count(*) AS n FROM b GROUP BY near HAVING count(*) > 1 LIMIT 100)"))
    out.append(Q("condition", "SELECT count(*), min(n) FROM (SELECT near, count(*) AS n FROM b WHERE u % 50 < 2 GROUP BY near HAVING count(*) > 1 LIMIT 100)"))
    out.append(Q("joined", "SELECT a.id, g.n FROM a JOIN (SELECT t, count(*) AS n FROM b GROUP BY t LIMIT 1000) g ON a.t = g.t",
                 ref="SELECT a.id, g.n FROM a JOIN (SELECT t, count(*) AS n FROM b GROUP BY t ORDER BY min(id) LIMIT 1000) g ON a.t = g.t"))
    return out


def distinct():
    cols = {"text": "t", "long_text": "tl", "null_text": "tn", "wide": "w1, w2", "late": "u, late", "mixed": "t, w1, dec", "few": "c, day", "nulls": "wn, tn", "big": None}
    out = [Q(k, "SELECT DISTINCT %s FROM b" % c if c else "SELECT DISTINCT t, few FROM big", memory="12M") for k, c in cols.items()]
    out.append(Q("on", "SELECT DISTINCT ON (near) near, id, t FROM b ORDER BY near, id"))
    out.append(Q("counted", "SELECT count(*), count(DISTINCT t), count(DISTINCT near), sum(DISTINCT u) FROM b"))
    # One column of whole numbers alone is only counted. Its values: close, far apart, close only at first, repeated only later, or zero late.
    one = {"near": "near", "wide": "w1", "null_wide": "wn", "small": "v", "late": "CASE WHEN id < 100000 THEN u ELSE w1 END",
           "turns": "CASE WHEN id < 300000 THEN w1 ELSE (id % 5000) * 1000000007 END", "zero": "CASE WHEN id = 590000 THEN 0 ELSE w1 END"}
    out += [Q("count_" + k, "SELECT count(DISTINCT %s) FROM b" % x, memory="8M") for k, x in one.items()]
    # Few groups with many values each: all workers merge the sets together.
    more = "count(*) AS n, avg(v) AS a, min(id) AS lo"
    many = {"few": ("c", "count(DISTINCT w1)", "b"), "nulls": ("c, yes", "count(DISTINCT wn), count(DISTINCT tn)", "b"), "skew": ("skew", "count(DISTINCT u)", "b"),
            "two": ("day", "count(DISTINCT near), count(DISTINCT w2), count(DISTINCT v)", "a"), "sorted": ("third % 1000", "count(DISTINCT w1)", "sorted"),
            "filter": ("late", "count(DISTINCT w1) FILTER (WHERE v > 0), count(DISTINCT wn) FILTER (WHERE yes), sum(DISTINCT u)", "b"),
            "sets": ("GROUPING SETS ((c), (yes), ())", "count(DISTINCT w1), count(DISTINCT dec), count(DISTINCT at)", "b")}
    out += [Q("each_" + k, "SELECT %s%s, %s FROM %s GROUP BY %s" % ("" if k == "sets" else by + ", ", x, more, table, by)) for k, (by, x, table) in many.items()]
    # One large group beside many small ones.
    out.append(Q("each_large", "SELECT CASE WHEN id % 3 = 0 THEN u % 20000 ELSE -1 END AS g, count(DISTINCT w1), count(DISTINCT wn), min(t), " + more + " FROM b GROUP BY g"))
    # Aggregates that keep all values, sets of texts, and sums of sets go the same ways.
    # Not 0.9: DataFusion cuts the place between two values to a millionth, so its `percentile_cont` can be a little too low.
    keeps = {"median": "median(w1), median(v), percentile_cont(0.75) WITHIN GROUP (ORDER BY u), count(DISTINCT wn)",
             "sums": "sum(DISTINCT u), sum(DISTINCT -v), bit_xor(DISTINCT w1), avg(DISTINCT u)", "texts": "count(DISTINCT t), count(DISTINCT tn), count(DISTINCT w1), min(tl)",
             "lists": "md5(array_to_string(array_agg(u ORDER BY u), ',')), md5(array_to_string(array_agg(t ORDER BY v DESC, id), ',')), nth_value(w1, 5 ORDER BY w2, id)"}
    for k, x in keeps.items():
        out.append(Q("each_%s" % k, "SELECT c, yes, %s, %s FROM b GROUP BY c, yes" % (x, more)))
        out.append(Q("each_%s_large" % k, "SELECT CASE WHEN id % 3 = 0 THEN u % 90000 ELSE -1 END AS g, " + x + ", " + more + " FROM b GROUP BY g"))
        out.append(Q("each_%s_all" % k, "SELECT %s, %s FROM b" % (x, more)))
    out.append(Q("each_none", "SELECT count(DISTINCT w1), count(DISTINCT wn), count(DISTINCT CASE WHEN id < 0 THEN u END), %s FROM b" % more))
    out.append(Q("each_big", "SELECT few % 3, count(DISTINCT id), count(DISTINCT k), count(*) FROM big GROUP BY few % 3"))
    out.append(Q("count_big", "SELECT count(DISTINCT id), count(*) FROM big", memory="12M"))
    out.append(Q("count_groups", "SELECT count(*), count(x) FROM (SELECT wn AS x FROM b GROUP BY wn)", memory="8M"))
    return out


def sets():
    out = []
    for name, cols in (("text", "t"), ("nulls", "tn, wn"), ("wide", "w1, w2"), ("late", "u, late"), ("mixed", "tl, w1, day")):
        for op in ("UNION", "UNION ALL", "INTERSECT", "EXCEPT", "INTERSECT ALL", "EXCEPT ALL"):
            if op == "UNION ALL" and name != "nulls":
                continue
            out.append(Q("%s_%s" % (op.lower().replace(" ", "_"), name), "SELECT %s FROM a %s SELECT %s FROM b" % (cols, op, cols)))
    out.append(Q("except_other_way", "SELECT t, w1 FROM b EXCEPT SELECT t, w1 FROM a"))
    out.append(Q("three", "SELECT t FROM a INTERSECT SELECT t FROM b UNION SELECT t FROM big"))
    return out


def windows():
    f = "SELECT id, {} FROM b"
    calls = {
        "text": "max(id) OVER (PARTITION BY t), count(*) OVER (PARTITION BY t)", "near": "row_number() OVER (PARTITION BY near ORDER BY id), sum(v) OVER (PARTITION BY near)",
        "wide": "max(id) OVER (PARTITION BY w1, w2), min(t) OVER (PARTITION BY w1, w2)", "late": "min(id) OVER (PARTITION BY u, late)",
        "ranks": "rank() OVER (PARTITION BY c ORDER BY v), dense_rank() OVER (PARTITION BY c ORDER BY v), percent_rank() OVER (PARTITION BY c ORDER BY v)",
        "shift": "lag(t) OVER (PARTITION BY day ORDER BY id), lead(tl, 2) OVER (PARTITION BY day ORDER BY id)",
        "running": "sum(v) OVER (PARTITION BY c ORDER BY id), avg(v) OVER (PARTITION BY c ORDER BY id ROWS BETWEEN 5 PRECEDING AND 3 FOLLOWING)",
        "one_partition": "row_number() OVER (ORDER BY t), sum(v) OVER (ORDER BY t), max(tl) OVER (ORDER BY t ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING)",
        "all_rows": "sum(x) OVER (), count(*) OVER (), max(t) OVER ()", "values": "first_value(t) OVER (PARTITION BY third ORDER BY id), last_value(id) OVER (PARTITION BY third ORDER BY id)",
        "ranges": "sum(v) OVER (PARTITION BY c ORDER BY u RANGE BETWEEN 1000 PRECEDING AND CURRENT ROW)", "ntile": "ntile(7) OVER (PARTITION BY c ORDER BY id)",
        "two_orders": "row_number() OVER (PARTITION BY c ORDER BY v, id), row_number() OVER (PARTITION BY day ORDER BY t)",
        "nulls": "count(*) OVER (PARTITION BY tn), rank() OVER (PARTITION BY c ORDER BY x DESC NULLS LAST)",
    }
    out = [Q(k, f.format(c), memory="30M") for k, c in calls.items()]
    out.append(Q("top_of_each", "SELECT id, t, r FROM (SELECT id, t, row_number() OVER (PARTITION BY day ORDER BY v DESC, id) AS r FROM b) WHERE r <= 3"))
    out.append(Q("sorted_input", "SELECT id, sum(v) OVER (ORDER BY u), lag(t) OVER (ORDER BY u) FROM sorted", memory="30M"))
    out.append(Q("big", "SELECT id, row_number() OVER (PARTITION BY t ORDER BY id), sum(v) OVER (PARTITION BY t) FROM big WHERE few < 400", memory="30M"))
    return out


def sorts():
    keys = {"text": "t", "long_text": "tl DESC", "category": "c, v DESC, id", "nulls_first": "tn NULLS FIRST, id", "nulls_last": "x DESC NULLS LAST, id",
            "wide": "w1 DESC", "decimal": "dec", "day": "day DESC, c, id", "float": "f DESC", "bool": "yes, day, id", "two_texts": "near DESC, tl"}
    out = [Q(k, "SELECT id, t, w1, %s FROM b ORDER BY %s" % (", ".join("%s AS k%d" % (x.split()[0], i) for i, x in enumerate(by.split(","))),
                                                              ", ".join(["k%d%s" % (i, x.strip()[len(x.split()[0]):]) for i, x in enumerate(by.split(","))])), ordered=True)
           for k, by in keys.items()]
    for k, by in (("text", "t"), ("number", "v DESC, id"), ("nulls", "tn DESC NULLS LAST, id"), ("float", "x NULLS FIRST, id DESC"), ("two", "c DESC, tl")):
        for n in (10, 5000, 100000):
            out.append(Q("top_%d_%s" % (n, k), "SELECT * FROM (SELECT id, c, v, x, tn, t, tl FROM b ORDER BY %s LIMIT %d OFFSET 7) AS o" % (by, n)))
    out.append(Q("big", "SELECT id, t, x FROM big WHERE few < 600 ORDER BY t, id", ordered=True))
    out.append(Q("already_sorted", "SELECT id, u, t FROM sorted ORDER BY u", ordered=True))
    out.append(Q("of_groups", "SELECT t, count(*) AS n, sum(v) AS s FROM big GROUP BY t ORDER BY s DESC, t LIMIT 1000", ordered=True))
    out.append(Q("limit_of_join", "SELECT a.id, b.id AS bid, a.tl FROM a JOIN b ON a.t = b.t ORDER BY a.tl DESC LIMIT 3000"))
    return out


def recursion():
    return [
        Q("texts", "WITH RECURSIVE r AS (SELECT t, 0 AS i FROM b UNION SELECT t, i + 1 FROM r WHERE i < 2) SELECT t, i FROM r"),
        Q("wide", "WITH RECURSIVE r AS (SELECT w1, w2, 0 AS i FROM b UNION SELECT w1, w2, i + 1 FROM r WHERE i < 1) SELECT * FROM r"),
        Q("closure", "WITH RECURSIVE r AS (SELECT child, parent FROM edges UNION SELECT r.child, e.parent FROM r JOIN edges e ON r.parent = e.child) SELECT * FROM r"),
        Q("depth", "WITH RECURSIVE r AS (SELECT child, 0 AS depth FROM edges WHERE n < 5 UNION ALL SELECT e.child, r.depth + 1 FROM r JOIN edges e ON e.parent = r.child) "
          "SELECT child, depth FROM r"),
        Q("same_again", "WITH RECURSIVE r AS (SELECT near FROM b UNION SELECT near FROM r) SELECT near FROM r"),
        Q("counting", "WITH RECURSIVE r AS (SELECT 1 AS i UNION ALL SELECT i + 1 FROM r WHERE i < 500) SELECT count(*), sum(i), max(b.t) FROM r JOIN b ON b.u = r.i"),
    ]


def subqueries():
    some = "(SELECT * FROM b WHERE v > 0)"
    return [
        Q("in_text", "SELECT id, t FROM a WHERE t IN (SELECT t FROM %s)" % some),
        Q("in_nulls", "SELECT id, t FROM a WHERE tn IN (SELECT tn FROM b)"),
        Q("not_in", "SELECT id, t FROM a WHERE t NOT IN (SELECT t FROM %s)" % some),
        Q("not_in_wide", "SELECT id, w1 FROM a WHERE w1 NOT IN (SELECT w1 FROM b)"),
        Q("not_in_nulls", "SELECT id, t FROM a WHERE tn NOT IN (SELECT tn FROM b)"),
        Q("not_in_no_nulls", "SELECT id, tn FROM a WHERE tn NOT IN (SELECT tn FROM b WHERE tn IS NOT NULL)"),
        Q("not_in_correlated", "SELECT id, t FROM a WHERE v NOT IN (SELECT v FROM b WHERE b.near = a.near)"),
        Q("exists", "SELECT id, tl FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.tl = a.tl AND b.w1 = a.w1)"),
        Q("not_exists", "SELECT id, tl FROM a WHERE NOT EXISTS (SELECT 1 FROM b WHERE b.tl = a.tl AND b.v > a.v)"),
        Q("exists_or", "SELECT id, t FROM a WHERE v > 900 OR EXISTS (SELECT 1 FROM b WHERE b.t = a.t)"),
        Q("in_or", "SELECT id, t FROM a WHERE v > 900 OR w1 IN (SELECT w1 FROM b WHERE v < 0)"),
        Q("scalar", "SELECT id, (SELECT max(b.id) FROM b WHERE b.near = a.near) AS m FROM a"),
        Q("scalar_sum", "SELECT id FROM a WHERE v < (SELECT avg(b.v) FROM b WHERE b.third = a.third)"),
        Q("in_groups", "SELECT id, near FROM a WHERE near IN (SELECT near FROM b GROUP BY near HAVING count(*) > 1)"),
    ]


ALL = "id, u, t, tl, near, tn, w1, w2, wn, late, third, day, at, dec, f, c, skew, v, x, yes"
TYPES = ("id BIGINT, u BIGINT, t VARCHAR, tl VARCHAR, near VARCHAR, tn VARCHAR, w1 BIGINT, w2 BIGINT, wn BIGINT, late BIGINT, third BIGINT, day DATE, at TIMESTAMP, "
         "dec DECIMAL(21, 2), f DOUBLE, c VARCHAR, skew BIGINT, v BIGINT, x DOUBLE, yes BOOLEAN")


def files():
    out, table = [], "CREATE EXTERNAL TABLE back%s STORED AS %s LOCATION '%s'%s"

    def both(name, source, kind, end, typed="", copy="", read="", order=""):
        """We write and read back, DataFusion reads the same file; then it writes and we read."""
        write = "COPY (SELECT %s FROM %s%s) TO '{tmp}/x.%s' STORED AS %s%s" % (ALL, source, order, end, kind, copy)
        create, query, ref = table % (typed, kind, "{tmp}/x." + end, read), "SELECT %s FROM back" % ALL, "SELECT %s FROM %s" % (ALL, source)
        out.append(Q(name, query, setup=[write, create], ref=ref, cross=([create], query)))
        out.append(Q(name + "_of_datafusion", query, setup=[create.replace("{tmp}", "{base}")], ref=ref, ref_setup=[write]))

    both("parquet", "b", "PARQUET", "parquet")
    both("parquet_zstd", "a", "PARQUET", "parquet", copy=" OPTIONS (compression 'zstd(3)', max_row_group_size 70000)")
    both("parquet_plain", "b", "PARQUET", "parquet", copy=" OPTIONS (dictionary_enabled false, compression uncompressed, data_page_row_count_limit 3000)")
    both("parquet_sorted", "b", "PARQUET", "parquet", order=" ORDER BY tl")
    both("csv", "b", "CSV", "csv", typed=" (%s)" % TYPES, copy=" OPTIONS (format.has_header true)", read=" OPTIONS (format.has_header true)")
    both("json", "b", "JSON", "json", typed=" (%s)" % TYPES)
    back = [table % ("", "PARQUET", "{tmp}/x.parquet", "")]
    write = "COPY (SELECT * FROM a) TO '{tmp}/x.parquet' STORED AS PARQUET"
    for name, sql in (("pruned", "SELECT id, tl FROM %s WHERE u BETWEEN 333333 AND 555555 AND v > 0"), ("one_text", "SELECT id, w1 FROM %s WHERE t = 'k654321'"),
                      ("late_rows", "SELECT id, tn, dec, x FROM %s WHERE tl > 'equal beginning 000500000' AND x IS NOT NULL")):
        out.append(Q(name, sql % "back", setup=[write] + back, ref=sql % "a"))
    out.append(Q("many_files", "SELECT id, t, c FROM back", setup=["COPY (SELECT id, t, c FROM b) TO '{tmp}/parts/' STORED AS PARQUET PARTITIONED BY (c)",
                 "CREATE EXTERNAL TABLE back STORED AS PARQUET PARTITIONED BY (c) LOCATION '{tmp}/parts/'"], ref="SELECT id, t, c FROM b"))
    out.append(Q("table", "SELECT id, t, w1, tn, x FROM kept", setup=["CREATE TABLE kept AS SELECT * FROM b"], ref="SELECT id, t, w1, tn, x FROM b", memory="400M"))
    return out


def orders():
    """Plans without a sort where one is expected, because all inputs come sorted: files, windows and other sorts. Their rows have to be merged."""
    keep = ["SET datafusion.optimizer.prefer_existing_sort = true"]
    one = keep + ["SET datafusion.optimizer.repartition_aggregations = false"]
    write = ["COPY (SELECT c, day, id, u, v, t FROM b WHERE id % 5 = {0} ORDER BY c, day, id) TO '{{tmp}}/runs/{0}.parquet'".format(k) for k in range(5)]
    write.append("CREATE EXTERNAL TABLE runs STORED AS PARQUET WITH ORDER (c, day, id) LOCATION '{tmp}/runs/'")
    runs = {
        "window": ("SELECT id, row_number() OVER (PARTITION BY c ORDER BY day, id), sum(v) OVER (PARTITION BY c, day ORDER BY id) FROM runs", keep),
        "window_unordered": ("SELECT id, sum(v) OVER (PARTITION BY c) FROM runs", keep),
        "window_all": ("SELECT id, sum(v) OVER (ORDER BY c, day, id) FROM runs", keep),
        "groups": ("SELECT c, day, count(*), sum(v), min(t) FROM runs GROUP BY c, day ORDER BY c, day", one),
        "groups_twice": ("SELECT c, count(*), sum(n) FROM (SELECT c, day, count(*) AS n FROM runs GROUP BY c, day) GROUP BY c ORDER BY c", one),
        "distinct_calls": ("SELECT c, count(DISTINCT day), count(DISTINCT u) FROM runs GROUP BY c ORDER BY c", one),
        "limit": ("SELECT c, day, count(*) FROM runs GROUP BY c, day ORDER BY c, day LIMIT 700", one),
        "window_over_groups": ("SELECT c, day, n, sum(n) OVER (PARTITION BY c ORDER BY day) FROM (SELECT c, day, count(*) AS n FROM runs GROUP BY c, day)", one),
        "merge_join": ("SELECT x.id, row_number() OVER (PARTITION BY x.c ORDER BY x.day, x.id) FROM runs x JOIN runs y ON x.c = y.c AND x.day = y.day AND x.id = y.id", keep + MERGE),
        "union": ("SELECT c, day, sum(id) OVER (PARTITION BY c ORDER BY day, id) FROM (SELECT c, day, id FROM runs UNION ALL SELECT c, day, id + 1000000 FROM runs)", keep),
    }
    out = [Q("files_" + k, sql, "ORDER BY" in sql[-30:], settings, write, ref=sql.replace("FROM runs", "FROM b").replace("JOIN runs", "JOIN b")) for k, (sql, settings) in runs.items()]
    numbers = ["COPY (SELECT third, v, id FROM b WHERE id % 3 = {0} ORDER BY third, v, id) TO '{{tmp}}/numbers/{0}.parquet'".format(k) for k in range(3)]
    numbers.append("CREATE EXTERNAL TABLE numbers STORED AS PARQUET WITH ORDER (third, v, id) LOCATION '{tmp}/numbers/'")
    limited = "SELECT row_number() OVER (ORDER BY id) AS third, v, u AS id FROM b WHERE id < 100 UNION ALL SELECT * FROM (SELECT third, v, id FROM %s ORDER BY third, v, id LIMIT 5000) ORDER BY 1, 2, 3"
    out.append(Q("files_union_limit", limited % "numbers", True, ["SET datafusion.optimizer.repartition_sorts = false"], numbers, ref=limited % "b"))
    # Sorted by a window and by a sort. On several threads a second grouping by fewer keys is enough.
    two = "SELECT row_number() OVER (ORDER BY t) AS n, skew AS k FROM b UNION SELECT * FROM (SELECT third, v FROM a ORDER BY third, v LIMIT 200000)"
    out.append(Q("branches", two + " ORDER BY 1, 2", True))
    out.append(Q("branches_groups", "SELECT n, count(*) FROM (%s) GROUP BY n" % two))
    out.append(Q("branches_limit", "SELECT n, count(*), max(k) FROM (%s) GROUP BY n ORDER BY n LIMIT 1000" % two, True))
    out.append(Q("branches_window", "SELECT n, sum(n) OVER (ORDER BY n) FROM (SELECT DISTINCT n FROM (%s))" % two))
    return out


PARTS = {"joins": joins(), "merge_joins": merge_joins(), "groups": groups(), "distinct": distinct(), "limits": limits(), "sets": sets(), "windows": windows(), "sorts": sorts(),
         "recursion": recursion(), "subqueries": subqueries(), "files": files(), "orders": orders()}
