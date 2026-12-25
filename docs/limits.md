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
  `SET blood_sql.map_files = false` does the same here, see [below](#files-that-are-read-and-not-mapped).
- CSV, JSON, Arrow and Avro files are not checked for changes between planning and reading.

So replace files by rename, and never overwrite one that a query may read.

## The order that calls see

`array_agg` and `string_agg` without an `ORDER BY` in the call put the values in no certain order if there are several
threads: that of the rows for each worker, one worker after the other.
`first_value` and `last_value` then take the first or last value in that order.
SQL promises no order, and neither does DataFusion with several partitions.
An `ORDER BY` in the call fixes it, and so does a single thread.

## The last digits of sums of floats

A sum of floats depends on the order in which they are added.
In window calls, `sum` and `avg` of floats can differ from DataFusion in the last digits if a partition has more than 32,768
rows, because they are added up in pieces of that many rows.
Over the 10 million rows of the h2o window benchmark, the largest difference from adding them one by one was 2 parts in
10^13.
The result is the same for any number of threads, and with or without a memory limit.

## Files that are read and not mapped

With `SET blood_sql.map_files = false`, or `--set blood_sql.map_files=false` in the shell, files are read into buffers.
Then a file that gets shorter during a query is an error of that query, and the process goes on.
Use it if other programs write files in place, if files are on a network, or if the engine is part of a program that must
not end.

`bench/shortened.py` cuts a file at some moment of a query, on 4 and 16 threads, for Parquet (also encrypted, uncompressed,
and with small pages), CSV, JSON and Arrow files.
With reading, each of 2,800 queries ended with an error or with the right answer, for the whole file or for the shorter one.
With mapping, 76 of 300 ended the process with SIGBUS.

What it costs, as time of reading divided by time of mapping (25 December 2026, benchmark machine, files in the page cache):

| | 1 thread | 8 threads | first run in a new process, 1 thread | the same, 8 threads |
|---|---:|---:|---:|---:|
| TPC-H, 22 queries | 1.01 | 1.00 | 1.02 | 1.06 |
| ClickBench, 43 queries | 1.00 | 1.00 | 1.02 | 1.05 |

- **Parquet** is read in ranges: each column of each worker has a buffer of 256 KB, or of the size of its largest page.
  Pages that are skipped are mostly not read.
- **Open files**: a scan keeps its files open while it runs, so that it needs a descriptor for each, where mapping needs only one
  at a time.
  A scan of more than 128 files opens them again for each range.
  If one of them is replaced by another meanwhile, the statement is planned and run again, as for a mapped file that changed after
  planning, and after some tries it is an error.
  A scan of fewer files goes on with the old one.
- **CSV, JSON, Arrow and Avro** files are read whole into memory before the first row, and that memory is not part of
  `datafusion.runtime.memory_limit`.
  A mapped file needs none that the kernel cannot take back.
- **Where a file cannot be mapped**, it is read, whatever the setting says.
  We tried that with a limit of the address space (`ulimit -v`) below the size of the file.
- **Network file systems** need nothing else from us than local ones, but we have tested none.
  If the server goes away, a mapped file ends the process like one that got shorter, and one that is read is an error.
- **Pipes, sockets and devices** such as `/dev/stdin` are an error with both settings.
  The schema of a table and its rows are found in two passes, and a pipe has only one.
- **Object stores**: `parquet_io` asks a service for ranges (`RangeReader`, see [parquet.md](parquet.md)), which could fetch them
  from anywhere, but none exists for a store.

## Settings of our own

DataFusion has all settings of this engine but two, `blood_sql.map_files` and `blood_sql.check_memory`.
With the second, which is for tests, a query under a memory limit fails if an operator that has ended still counts against it.
`SET`, `RESET` and `SHOW` know them.
`SHOW ALL` and `information_schema.df_settings` leave them out, because they list the settings of DataFusion, and DataFusion's
own tests compare that list.
