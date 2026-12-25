# Limits

A library must not end your program because of an SQL text, so everything that grows by recursion has a limit here, and
passing it is an error.
Beside each limit is what DataFusion 56.0.0 does (Python package, main thread, 8 MB of stack, 8 GB of memory).

## Long statements

A run of one kind of operator is not nested, no matter how long it is.

| Statement | blood_sql | DataFusion 56 |
|---|---|---|
| `a = 1 OR a = 2 OR ..`, the same with `AND` | no limit; 10,000 tested | 4,000 work; 10,000 crash |
| `a + 1 + 1 - 1 ..`, `a * 2 / 2 ..` | no limit; 10,000 tested | 4,000 work, in 50 s; 10,000 do not finish in 40 s or crash |
| `a \|\| 'x' \|\| ..` | no limit; 10,000 tested | 1,000 work; 10,000 crash |
| `a IN (1, 2, ..)` | no limit; 10,000 tested | 10,000 work |
| `SELECT .. UNION [ALL] SELECT ..` | no limit; 10,000 tested | 2,000 work; 4,000 crash |
| rows of `VALUES` | no limit; 100,000 tested | not tested |

With 10,000 operands each of these takes less than two seconds.
Results and the text of `EXPLAIN` are those of a left-deep chain: `+` of floats adds from left to right.

## Nested statements

| Statement | blood_sql | DataFusion 56 |
|---|---|---|
| parentheses, function calls, `CASE`, `NOT`, `-`, arrays | 46 or 47 | the same |
| subqueries, and `1 + (1 + (..` | 23 | the same |
| other chains, such as `1::int::int ..`, `a & b & ..` or `EXCEPT` | 400 | 4,000 casts work; 10,000 crash |
| types inside types, as in `INT[][]` | 63 | 10,000 crash |
| joins, CTEs, views and other steps that read each other | a plan of 300 steps | 300 joins, 1,000 views and 2,000 CTEs work; 500 joins, 10,000 views and 4,000 CTEs crash |

`SET datafusion.sql_parser.recursion_limit` changes the first two, in both engines; a much higher one can overflow the stack.

## The depth of plans

The last row is the setting `Session.max_plan_depth`, or `bsql --max-depth N`.
It counts the steps of a plan from its root to its deepest input: a join, filter, projection, aggregation, sort, window,
table alias or four operators inside each other in an expression are one step.
So is every `IN (SELECT ..)`, `EXISTS` and correlated subquery of a condition, also beside each other, because the optimizer
makes joins of them.
A query that reads a view usually adds two or three.
The check comes before the optimizer, because optimizing and running such a plan takes stack for every step.

A thread of Blood 0.0.21 has 8 MB of stack, and a program cannot choose another size.
We ran 39 kinds of nested plans on a main thread with 8 MB, also with a memory limit and with `EXPLAIN ANALYZE`: none
overflowed the stack at 500 steps.
You can raise the limit if your statements run on the main thread and it has more stack, by `ulimit -s` or
`std.os.raise_stack_limit`; without that, a plan that is too deep ends the program.

Some plans within the limit are slow to make.
In `FROM t |> WHERE x < 100 |> SELECT x + 1 AS x, y |> WHERE ..`, every condition moves down to the table and grows on
its way, so the work grows about with the cube of the length.
At the limit of 300 steps, which are 146 such pairs, it took 2 s, and 240 pairs took 10 s with a higher limit (release
build, one run on a busy machine); DataFusion took 4 s and 20 s.

## Files that change while a query reads them

- **A Parquet file that is replaced by rename**, at any time: a query sees one version of that file, the old or the new one.
  If a file changes between planning and reading, a query is planned again, up to 20 times.
  A statement that writes ends with an error instead, and so does `EXPLAIN ANALYZE`.
- **Several files**: nothing promises that all are of the same moment.
- **A file that is written in place** while a query reads it: nothing is promised.
  The answer can mix both contents, or be an error.
- **A file that gets shorter** while a query reads it can end the process with SIGBUS, because files are mapped into memory.
  `clickhouse local` 26.12.6.9 ends in the same way; DataFusion 56.0.0 and DuckDB 2.0.1 read files instead, and report an error.
  A setting that reads instead of mapping is planned, but does not exist yet.
- CSV, JSON, Arrow and Avro files are not checked for changes between planning and reading.

So replace files by rename, and never overwrite one that a query may read.

## The order that calls see

`array_agg` and `string_agg` without an `ORDER BY` in the call put the values in no certain order if there are several
threads: that of the rows for each worker, one worker after the other.
`first_value` and `last_value` then take the first or last value in that order.
SQL promises no order, and neither does DataFusion with several partitions.
An `ORDER BY` in the call fixes it, and so does a single thread.
