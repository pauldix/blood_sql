"""Tables whose files are sorted, and queries that can use that. For orders.py.

A table is a folder with one or more files, and each file is sorted by a, b, id. The first letter of a table's name says how:
c is CSV, n has nulls first, f falls, and all others rise with nulls last. `m` is a table in memory that was filled in order.
"""
import os
import random

import pyarrow as pa
import pyarrow.parquet as pq

SCHEMA = pa.schema([(c, pa.int64()) for c in ("id", "a", "b", "c", "v")])
TABLES = ["t", "u", "d", "big", "one", "nt", "nu", "none", "nbig", "ft", "fone", "ct", "cone", "cbig"]
# What is declared: all three keys, or fewer, so that the files hold more than the plan knows.
KEYS = [("a", "b", "id"), ("a", "b"), ("a",)]


def rising(x):
    return (x[1] is None, x[1] or 0), (x[2] is None, x[2] or 0), x[0]


def nulls_first(x):
    return (x[1] is not None, x[1] or 0), (x[2] is not None, x[2] or 0), x[0]


def falling(x):
    return (x[1] is not None, -(x[1] or 0)), (x[2] is not None, -(x[2] or 0)), -x[0]


def write(folder, name, rows, text=False):
    os.makedirs(folder, exist_ok=True)
    if text:
        with open("%s/%s.csv" % (folder, name), "w") as f:
            f.write("id,a,b,c,v\n" + "".join(",".join("" if v is None else str(v) for v in x) + "\n" for x in rows))
    else:
        columns = [pa.array(c, f.type) for c, f in zip(zip(*rows), SCHEMA)]
        pq.write_table(pa.table(columns, schema=SCHEMA), "%s/%s.parquet" % (folder, name), row_group_size=700)


def make(folder, seed):
    """Writes all tables below `folder`."""
    r = random.Random(seed)

    def table(name, files, n, keys, seconds, start, others, apart=False):
        for f in range(files):
            rows = []
            for i in range(n):
                a = None if not apart and r.random() < 0.03 else r.randrange(keys) + (f * keys if apart else 0)
                b = None if r.random() < 0.05 else r.randrange(seconds)
                rows.append((start + f * n + i, a, b, r.randrange(7), r.randrange(-50, 50)))
            for letter in ["", *others]:
                order = nulls_first if letter == "n" else falling if letter == "f" else rising
                write("%s/%s%s" % (folder, letter, name), "f%d" % f, sorted(rows, key=order), letter == "c")

    table("t", 5, 900, 40, 30, 0, "nfc")  # The files overlap.
    table("u", 3, 700, 40, 30, 100000, "n")
    table("d", 4, 800, 12, 40, 200000, "", apart=True)  # One file after the other.
    table("big", 4, 45000, 3000, 50, 300000, "nc")
    table("one", 1, 3000, 50, 20, 900000, "nfc")


def statements(folder, keys=None):
    """The statements that create the tables, with the order of the files declared if `keys` are given."""
    out = []
    for name in TABLES:
        text = name[0] == "c"
        how = "desc nulls first" if name[0] == "f" else "asc nulls first" if name[0] == "n" else "asc nulls last"
        out.append("CREATE EXTERNAL TABLE %s %sSTORED AS %s%s LOCATION '%s/%s/'%s" % (
            name, "(id bigint, a bigint, b bigint, c bigint, v bigint) " if text else "", "CSV" if text else "PARQUET",
            " WITH ORDER (%s)" % ", ".join("%s %s" % (k, how) for k in keys) if keys else "", folder, name,
            " OPTIONS ('format.has_header' 'true')" if text else ""))
    return out + ["CREATE TABLE m AS SELECT * FROM one ORDER BY a, b, id"]


QUERIES = []


def q(sql):
    """Adds a query. @x stands for the table x. Sort keys are in the output, else their order is not checked."""
    QUERIES.append(sql.replace("@", ""))


for x in ('t', 'd', 'one', 'big', 'm'):
    q(f"select a,b,id from @{x} order by a,b,id")
    q(f"select a,b,id,c from @{x} order by a,b,id limit 17")
    q(f"select a,b,id from @{x} order by a,b,id limit 9 offset 700")
    q(f"select a,b,id from @{x} order by a desc nulls first,b desc nulls first,id desc limit 13")
    q(f"select a,b,c,id from @{x} order by a,b,c,id")
    q(f"select a,c,id from @{x} order by a,c,id limit 50")
    q(f"select b,id from @{x} where a=3 order by b,id")
    q(f"select a,count(*),sum(v) from @{x} group by a")
    q(f"select a,count(*),sum(v),min(id) from @{x} group by a order by a")
    q(f"select a,count(*) from @{x} group by a order by a limit 6")
    q(f"select a,b,count(*),sum(v) from @{x} group by a,b order by a,b")
    q(f"select b,a,count(*),sum(v) from @{x} group by b,a order by b,a")
    q(f"select a,c,count(*),sum(v) from @{x} group by a,c order by a,c")
    q(f"select a,c,count(*),sum(v) from @{x} group by c,a order by a,c limit 11")
    q(f"select a,count(distinct c),count(distinct b) from @{x} group by a order by a")
    q(f"select a, n from (select a,count(*) n from @{x} group by a) q order by a,n")
    q(f"select a,k,count(*) from (select a,b,min(c) k from @{x} group by a,b) q group by a,k order by a,k")
    q(f"select a,sum(n) from (select a,b,count(*) n from @{x} group by a,b) q group by a order by a")
    q(f"select c,array_to_string(array_agg(id order by a,b,id),'-') from @{x} where id%5=0 group by c")
    q(f"select a,array_to_string(array_agg(id order by b,id),'-') from @{x} where id%5=0 group by a")
    q(f"select a,first_value(id order by b,id),last_value(id order by b,id),nth_value(id,2 order by b,id) from @{x} group by a")
    q(f"select c,first_value(id order by a,b,id),last_value(id order by a,b,id) from @{x} group by c")
    q(f"select c,first_value(id order by a desc nulls first,b desc nulls first,id desc),last_value(id order by a desc nulls first,b desc nulls first,id desc) from @{x} group by c")
    q(f"select first_value(id order by a,b,id),last_value(id order by a,b,id),count(*) from @{x}")
    q(f"select string_agg(cast(id as varchar),',' order by a,b,id) from @{x} where id%50=0")
    q(f"select a,c,array_to_string(array_agg(id order by b,id),'-') from @{x} where id%7=0 group by a,c")
    q(f"select id,row_number() over (partition by a order by b,id) from @{x}")
    q(f"select id,sum(v) over (partition by a order by b,id) from @{x}")
    q(f"select id,sum(v) over (partition by a) from @{x}")
    q(f"select id,sum(v) over (partition by a,b) from @{x}")
    q(f"select id,sum(v) over (partition by b,a order by id) from @{x}")
    q(f"select id,row_number() over (order by a,b,id) from @{x}")
    q(f"select id,sum(v) over (order by a,b,id) from @{x}")
    q(f"select id,sum(v) over (order by a,b,id rows between 3 preceding and 2 following) from @{x}")
    q(f"select id,rank() over (order by a),dense_rank() over (order by a,b),lag(id) over (order by a,b,id),lead(id,3) over (order by a,b,id) from @{x}")
    q(f"select id,sum(v) over (partition by c order by a,b,id) from @{x}")
    q(f"select id,sum(v) over (partition by c order by a,b,id rows between 2 preceding and 1 following) from @{x}")
    q(f"select id,count(*) over (partition by c order by a range between 2 preceding and current row) from @{x}")
    q(f"select id,sum(v) over (partition by a,c order by b,id rows between 2 preceding and 1 following) from @{x}")
    q(f"select id,sum(v) over (partition by c,a order by b,id),row_number() over (partition by a order by b,id) from @{x}")
    q(f"select id,first_value(id) over (partition by a order by b desc nulls first,id desc),last_value(id) over (partition by a order by b,id rows between current row and unbounded following) from @{x}")
    q(f"select a,b,id,sum(v) over (partition by a order by b,id) from @{x} order by a,b,id")
    q(f"select a,b,id,row_number() over (partition by c order by a,b,id) from @{x} order by a,b,id limit 40")
    q(f"select a,b,id,sum(v) over (partition by c order by a,b,id rows between 1 preceding and current row) s from @{x} order by a,b,id")
    q(f"select a,max(r) from (select a,row_number() over (partition by a order by b,id) r from @{x}) q group by a order by a")
    q(f"select a,id from (select a,id,row_number() over (partition by a order by b,id) r from @{x}) q where r<=2")
    q(f"select a,id from (select a,id,row_number() over (partition by c order by a,b,id) r from @{x}) q where r<=2")
    q(f"select distinct a,b from @{x} order by a,b")
    q(f"select distinct a from @{x} order by a limit 5")
    q(f"select distinct on (a) a,b,id from @{x} order by a,b,id")
    q(f"select a,b,id,e from (select a,b,id,unnest([c,v]) e from @{x} where id%3=0) q order by a,b,id,e")
    q(f"select a+1 k,sum(v) s from @{x} group by a+1 order by k,s")
    q(f"select a k,b,id from @{x} where c=2 order by k,b,id")
    q(f"select a,b,id from (select * from @{x} order by a,b,id limit 100) q order by a,b,id")
    q(f"select a,count(*) from (select * from @{x} order by a,b,id limit 1000) q group by a order by a")
    q(f"select k,a,b,id from (select 1 k,a,b,id from @{x} union all select 0 k,a,b,id from @{x}) q order by k,a,b,id")
    q(f"select a,k,b,id from (select 2 k,a,b,id from @{x} union all select 1 k,a,b,id from @{x}) q order by a,k,b,id")
    q(f"select k,id,row_number() over (partition by k order by a,b,id) from (select 1 k,a,b,id from @{x} union all select 0 k,a,b,id from @{x}) q")
    q(f"select k,a,count(*) from (select 1 k,a from @{x} union all select 0 k,a from @{x}) q group by k,a order by k,a")
    q(f"select k,b,id from (select 1 k,a,b,id from @{x} where a=3 union all select 0 k,a,b,id from @{x} where a=5) q order by k,b,id")
    q(f"select a,b,id from (select a,b,id from @{x} where a=5 union all select a,b,id from @{x} where a=3) q order by a,b,id")
for x,y in (('t', 'u'), ('d', 't'), ('one', 'u'), ('big', 'one')):
    q(f"select a,b,id from (select a,b,id from @{x} union all select a,b,id from @{y}) q order by a,b,id")
    q(f"select a,count(*),sum(v) from (select a,v from @{x} union all select a,v from @{y}) q group by a order by a")
    q(f"select id,row_number() over (partition by a order by b,id) from (select a,b,id from @{x} union all select a,b,id from @{y}) q")
    q(f"select a,array_to_string(array_agg(id order by b,id),'-') from (select a,b,id from @{x} where id%9=0 union all select a,b,id from @{y} where id%9=0) q group by a")
    for j in ('join', 'left join', 'right join', 'full join'):
        q(f"select x.id,y.id from @{x} x {j} @{y} y on x.a=y.a and x.b=y.b")
        q(f"select x.a,x.b,x.id,y.id from @{x} x {j} @{y} y on x.a=y.a and x.b=y.b order by 1,2,3,4")
        q(f"select x.a,count(*),sum(y.v) from @{x} x {j} @{y} y on x.a=y.a and x.b=y.b group by x.a order by 1")
        q(f"select y.a,count(*),sum(x.v) from @{x} x {j} @{y} y on x.a=y.a and x.b=y.b group by y.a order by 1")
        q(f"select x.id,y.id,row_number() over (partition by x.a order by x.b,x.id,y.id) from @{x} x {j} @{y} y on x.a=y.a and x.b=y.b")
        q(f"select x.id,y.id,sum(x.v) over (partition by y.a order by y.b,y.id,x.id rows between 2 preceding and current row) from @{x} x {j} @{y} y on x.a=y.a and x.b=y.b")
        q(f"select x.a,x.b,x.id from @{x} x {j} (select a,min(b) b from @{y} group by a) y on x.a=y.a order by 1,2,3")
        q(f"select x.a,x.b,x.id,z.id from @{x} x {j} @{y} y on x.a=y.a and x.b=y.b {j} @one z on x.a=z.a and x.b=z.b order by 1,2,3,4")
    for j in ('left semi join', 'left anti join', 'right semi join', 'right anti join'):
        s = 'x' if 'left' in j else 'y'
        q(f"select {s}.a,{s}.b,{s}.id from @{x} x {j} @{y} y on x.a=y.a and x.b=y.b order by 1,2,3")
        q(f"select {s}.a,count(*),sum({s}.v) from @{x} x {j} @{y} y on x.a=y.a and x.b=y.b group by {s}.a order by 1")
        q(f"select {s}.id,sum({s}.v) over (partition by {s}.a order by {s}.b,{s}.id) from @{x} x {j} @{y} y on x.a=y.a and x.b=y.b")
    q(f"select a,b,id from @{x} x where exists (select 1 from @{y} y where y.a=x.a and y.c>x.c) order by a,b,id")
    q(f"select a,b,id,(select max(v) from @{y} y where y.a=x.a) from @{x} x order by a,b,id")
    q(f"select x.a,x.b,x.id,y.a from @{x} x join (select distinct a from @{y} where a<4) y on x.a>y.a where x.id%5=0 order by 1,2,3,4")
    q(f"select x.a,x.b,x.id,y.a from (select distinct a from @{y} where a<4) y cross join @{x} x where x.id%5=0 order by 1,2,3,4")
    q(f"select x.a,count(*) from @{x} x cross join (select distinct a from @{y} where a<4) y group by x.a order by 1")
    q(f"select x.id,y.a,y.b from @{x} x asof join @{y} y match_condition (x.b>=y.b) on x.a=y.a")
    q(f"select a,b,id from @{x} where a in (select a from @{y} where c=1) order by a,b,id limit 30")
    q(f"with m as (select a,b,id,v from @{x}) select m.a,count(*),sum(n.v) from m join m n on m.a=n.a and m.b=n.b group by m.a order by m.a")
for x,y in (('big', 't'), ('big', 'u'), ('t', 'big')):
    for w in ('sum(x.v)', 'count(*)'):
        q(f"select x.a,{w} from @{x} x join @{y} y on x.a=y.a group by x.a order by x.a")
        q(f"select x.a,x.b,{w} from @{x} x left join @{y} y on x.a=y.a and x.c=y.c group by x.a,x.b order by x.a,x.b")
    q(f"select x.a,x.b,x.id,y.id from @{x} x join @{y} y on x.a=y.a and x.b=y.b order by 1,2,3,4")
    q(f"select x.a,x.b,x.id from @{x} x join (select distinct a from @{y}) y on x.a=y.a order by 1,2,3 limit 500")
    q(f"select x.id,sum(x.v) over (partition by x.a order by x.b,x.id) from @{x} x join (select distinct a from @{y}) y on x.a=y.a")
    q(f"select x.id,row_number() over (partition by x.a order by x.b,x.id) from @{x} x where x.a in (select a from @{y} where c=2)")
    q(f"select a,string_agg(cast(id as varchar),',' order by b,id) from (select x.a,x.b,x.id from @{x} x join (select distinct a from @{y}) y on x.a=y.a where x.id%11=0) q group by a")
    q(f"select x.a,x.b,x.id,y.a from @{x} x join (select distinct a from @{y} where a<3) y on x.a<y.a order by 1,2,3,4")
    q(f"select a,count(*),sum(s) from (select a,b,sum(v) s from @{x} group by a,b having count(*)>1) q group by a order by a")
    q(f"select a,c,sum(s) from (select a,c,b,sum(v) s from @{x} group by a,c,b) q group by a,c order by a,c")
    q(f"select a,b,n from (select a,b,count(*) n from @{x} group by a,b) q order by a,b,n limit 60")
    q(f"select a,b,row_number() over (partition by a order by b) from (select a,b from @{x} group by a,b) q")
    q(f"select a,b,sum(n) over (partition by a order by b rows between 1 preceding and current row) from (select a,b,count(*) n from @{x} group by a,b) q")
for x,y in (('nt', 'nu'), ('nbig', 'nt'), ('none', 'nu'), ('nt', 'none'), ('nt', 'nbig')):
    for op in ('>=', '>'):
        q(f"select x.id,y.a,y.b from @{x} x asof join @{y} y match_condition (x.b{op}y.b) on x.a=y.a")
        q(f"select x.a,x.b,x.id,y.b yb from @{x} x asof join @{y} y match_condition (x.b{op}y.b) on x.a=y.a order by x.a nulls first,x.b nulls first,x.id")
        q(f"select x.id,y.b,sum(x.v) over (partition by x.a order by x.b nulls first,x.id) from @{x} x asof join @{y} y match_condition (x.b{op}y.b) on x.a=y.a")
    q(f"select x.a,count(y.b),sum(y.b) from @{x} x asof join @{y} y match_condition (x.b>=y.b) on x.a=y.a group by x.a order by x.a nulls first")
    q(f"select x.id,y.b from @{x} x asof join @{y} y match_condition (x.b<=y.b) on x.a=y.a")
for x in ('ft', 'fone'):
    q(f"select a,b,id from @{x} order by a desc,b desc,id desc")
    q(f"select a,b,id from @{x} order by a nulls last,b nulls last,id limit 25")
    q(f"select a,count(*),sum(v) from @{x} group by a order by a desc")
    q(f"select id,sum(v) over (partition by a order by b desc,id desc) from @{x}")
    q(f"select id,sum(v) over (partition by a order by b nulls last,id) from @{x}")
    q(f"select a,string_agg(cast(id as varchar),',' order by b desc,id desc),first_value(id order by b nulls last,id) from @{x} where id%5=0 group by a")
for x in ('ct', 'cone', 'cbig'):
    q(f"select a,b,id from @{x} order by a,b,id")
    q(f"select a,b,id,c from @{x} order by a,b,id limit 40")
    q(f"select a,count(*),sum(v) from @{x} group by a order by a")
    q(f"select a,b,count(*),sum(v) from @{x} group by a,b order by a,b")
    q(f"select id,sum(v) over (partition by a order by b,id) from @{x}")
    q(f"select x.a,x.b,x.id,y.id from @{x} x join @cone y on x.a=y.a and x.b=y.b order by 1,2,3,4")
for x,y in (('one', 'one'), ('one', 't'), ('t', 'one'), ('big', 'one'), ('d', 'one')):
    q(f"select x.a,x.b,x.id,y.a,y.b,y.id from @{x} x join @{y} y on x.a=y.a where x.id%3=0 and y.id%7=0 order by 1,2,3,4,5,6")
    q(f"select x.a,x.b,x.id,y.a,y.b,y.id from @{x} x join @{y} y on x.a=y.a and x.c=y.c where y.id%3=0 order by 1,2,3,4,5,6")
    q(f"select y.a,y.b,y.id,x.a,x.b,x.id from @{x} x join @{y} y on x.a=y.a and x.c=y.c where y.id%3=0 order by 1,2,3,4,5,6")
    q(f"select x.id,y.id,row_number() over (partition by x.a order by x.b,x.id,y.b,y.id) from @{x} x join @{y} y on x.a=y.a where y.id%5=0 and x.id%3=0")
    q(f"select x.a,x.b,x.id from @{x} x where exists (select 1 from @{y} y where y.b<x.b and y.c=6) order by 1,2,3")
    q(f"select x.a,x.b,x.id from @{x} x where not exists (select 1 from @{y} y where y.a>x.a) order by 1,2,3")
for g in ('generate_series(1,50000)', 'generate_series(50000,1,-3)', 'range(0,70000,7)'):
    q(f"select value from {g} order by value desc limit 9")
    q(f"select value from {g} order by value")
    q(f"select value/10 k,count(*),sum(value) from {g} group by value/10 order by k")
    q(f"select value,sum(value) over (order by value rows between 2 preceding and current row) from {g}")
    q(f"select value%7 k,first_value(value order by value),last_value(value order by value) from {g} group by value%7")
# A branch of a union that a window has sorted, next to one with a constant.
for x in ('t', 'one', 'm'):
    for w in ('row_number() over (order by a,id)', 'sum(b) over (order by a,id)', 'rank() over (order by b)', 'count(*) over (partition by a)'):
        for u in ('union all', 'union'):
            for c in ('0', 'id'):
                both = f"(select {w} r,a from @{x} {u} select {c} r,a from @{x}) q"
                q(f"select r,a from {both} order by r,a")
                q(f"select r,count(*) n from {both} group by r order by r")
                q(f"select r,a,count(*) n from {both} group by r,a order by r,a")
                q(f"select r,a,row_number() over (partition by r order by a) k from {both} order by r,a,k")

# A limit that needs an order below something that needs another one, or none.
for x in ('t', 'd', 'one', 'big'):
    for first in ('a,b,id', 'a desc nulls first,b desc nulls first,id desc', 'c,id', 'b,id'):
        for n in ('20', '700', '5 offset 400'):
            some = f"(select a,b,c,id,v from @{x} order by {first} limit {n})"
            q(f"select id,k from (select id,1 k from {some} p union all select row_number() over (order by a,b,id) id,0 k from @one) q order by id,k")
            q(f"select id,k from (select id,1 k from {some} p union all select id,0 k from @u where c=2) q order by id,k")
            q(f"select a,count(*),sum(v) from (select a,v from {some} p union all select a,v from @u) q group by a order by a")
            q(f"select id,sum(v) over (partition by a order by b,id) from {some} p")
            q(f"select p.id,y.id from {some} p join @one y on p.a=y.a and p.b=y.b")
            q(f"select id from @{x} where id in (select id from {some} p) order by id")
