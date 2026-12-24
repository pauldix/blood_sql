# Measuring blood_sql

`bench/` compares blood_sql with DataFusion on the same machine and files: time, CPU time, memory, and results.
A fast wrong answer counts as a failure, so every query is also checked.

## Setup

```sh
bench/setup.sh                                  # DataFusion, pyarrow, numpy (Python wheels) and DuckDB, pinned
bench/data.sh                                   # 1.8 GB of data, outside the repo
scripts/heavy.sh blood build pkg/cli --release -o target/bench_cli
```

The reference is DataFusion 56.0.0, the newest release, through its Python package.
The `.slt` tests come from a checkout of 57.0.0-dev, so a difference in behaviour between the two is possible.

## Comparing speed and results

```sh
bench/run.py tpch --save tpch                   # a suite: both engines, 1 and 8 threads
bench/run.py micro/join clickbench/q1           # queries whose names start so
bench/run.py tpch --check-only                  # only the results
```

| Suite | Data |
|---|---|
| `tpch` | TPC-H at SF 1, 22 queries |
| `clickbench` | one of the 100 parts of `hits` (1 million rows), 43 queries |
| `h2o_groupby`, `h2o_join` | the db-benchmark questions at 10 million rows |
| `h2o_window` | DataFusion's window variant of them; the results are large, so name single queries |
| `micro` | one operation a query on 10 million rows: filters, groups, LIKE, sorts, top-k, windows, joins |

- An invocation stops starting queries after 55 seconds (`--seconds`) and lists those it did not run.
  Time that is left goes to more rounds.
- The engines take turns, query by query, and each number is the best of all runs, because the machine is shared.
  The saved results contain the load average.
- `ratio` is our time divided by DataFusion's, so below 1 we are faster.
  `cpu ratio` is the same for CPU time, which suffers less from other work.
- With N threads, DataFusion gets N partitions and N runtime threads, and at most 2 GB for its operators.
- Either engine can be replaced by DuckDB with `--engines datafusion,duckdb`.

Results are compared as bags of rows (`bench/results_cmp.py`), with a relative tolerance of 1e-9 for floats.
The keys of the outermost `ORDER BY` must also agree row by row, as far as they are in the output.
Where a `LIMIT` cuts through ties, the rows may differ but must come from the result without the limit.

`bench/report.py NAME` sums up what `--save NAME` kept: queries per suite, geometric means, and which queries are missing.

## Searching for wrong results

```sh
bench/fuzz.py --seed 1 --seconds 50
bench/fuzz.py --replay CASE.json...
bench/fuzz.py --replay bench/fuzz_cases/*.json
```

The fuzzer runs random queries on random small tables in both engines, and makes every difference small, by query and
by rows, until it is a few lines of SQL.
It covers filters, joins, subqueries, aggregates, windows, set operations and sorts over integers, floats, decimals,
text, booleans, dates and timestamps with and without time zones, with NULLs.
Every other seed, and with `--scans` every seed, has only scans with filters, aggregates and `LIMIT`, over files that are
sorted or nearly so and have small row groups and pages, a page index and bloom filters.
Those look for rows that are lost because a part of a file was ruled out wrongly.
DataFusion copies the files into memory first, so that its results come from all rows.

A seed always makes the same tables and queries, and the output names the seeds that ran.
The binary is `target/bench_cli`, or the one that `BLOOD_SQL_CLI` names.
Each difference is kept as `SEED_N.sql`, which needs no files, and as `SEED_N.json`, which also says how the files were
written and can be replayed.
Once an error is fixed, its `.json` goes to `bench/fuzz_cases`, under a name that says what was wrong.
All of those must replay without a difference.
To test the fuzzer itself, `--mutate "LEFT JOIN=INNER JOIN"` puts a bug into DataFusion and compares that with the
original; `--mutate X=X` must find nothing.

### Differences where DataFusion 56 is wrong

The fuzzer reports these too, because it cannot know which engine is right.
Compare a new difference with this list first:

- `CASE WHEN false THEN x END` compared with a constant, or in `ILIKE` or `NOT IN`, is NULL, and yet a filter lets the
  row through.
- The output of a window function with a `ROWS` frame is taken for sorted when it is not.
  A final `ORDER BY` is then left out, or a `GROUP BY` with one partition returns a group twice.
- Rows with timestamps are lost when a cast to another time zone changes their order.
- `avg` and `median` of decimals round differently from 57.0.0-dev, which our tests follow.
- A comparison of `Decimal(38, 0)` with `Decimal(20, 0)` is refused.
- `-0.0` and `0.0` are different sort keys, which decides which rows a `LIMIT` keeps.
