# Measuring blood_sql

`bench/` compares blood_sql with DataFusion, DuckDB and ClickHouse on the same machine and files: time, CPU time, memory, and
results.
A fast wrong answer counts as a failure, so every query is also checked.

## Setup

```sh
bench/setup.sh                                  # DataFusion, pyarrow, numpy (Python wheels) DuckDB, ClickHouse, pinned
bench/data.sh                                   # 1.8 GB of data, outside the repo
scripts/heavy.sh blood build pkg/cli --release -o target/bench_cli
```

The reference is DataFusion 56.0.0, the newest release, through its Python package.
The `.slt` tests come from a checkout of 57.0.0-dev, so a difference in behaviour between the two is possible.

## Against DataFusion, DuckDB and ClickHouse

```sh
bench/versus.py run NAME tpch clickbench        # repeat until it says "complete"
bench/versus.py report NAME --queries           # tables; --publish writes bench/results/published
bench/ab.py SHELL_A SHELL_B clickbench/q18      # two builds of ours, optionally with --rival duckdb
```

Run these on a machine that does nothing else.
`bench/results/published/` has one table per suite and `meta.json` with versions, settings, commit and hardware.

### How it is measured

- A **round** is one process of each engine for one query and number of threads, right after each other.
  The order changes from round to round.
  A query gets 3 rounds, and up to 7 while a ratio is unclear: rounds more than 15 % apart, or on both sides of 1.
  Those of `h2o_window` get 3 in any case.
- A process runs the query 3 to 10 times (twice if we need more than 2 s), and all engines equally often.
  The time of a round is its best run, the CPU time the mean of all runs but the first.
  So files are in the page cache, and engines that compile or remember something may do so.
- A ratio is the median over the rounds of our time divided by the time of the rival: **below 1 we are faster**.
- Results are compared apart from the measurement, with `bench/versus.py check`, which may run on any machine.
- A process that needs more than 4000 MB (without mapped files) is stopped, and counts as failed.
  If the runs of a process together take more than 300 s, the engine gets one process with a single run instead, and the
  tables name it under `single run`.

| | blood_sql | DataFusion | DuckDB | ClickHouse |
|---|---|---|---|---|
| Version | the commit of the results | 56.0.0, Python package | 2.0.1, command line | 26.12.6.9, `clickhouse local` |
| Files | external tables | external tables | views on `read_parquet` | tables with the engine `File` |
| Threads | `BLOOD_THREADS` | `target_partitions`, runtime threads | `threads` | `max_threads` |
| Memory it knows of | none | none | 3200 MB, 80 % as by default | 3600 MB, 90 % as by default |
| Other settings | none | none, or the options below | none | `join_use_nulls = 1`, as SQL has it |
| Time is taken | by the shell, from parsing until the result is freed | around `ctx.sql(..).collect()` and freeing its result | by `.timer` | by `--time` |
| Result goes | nowhere, after it is complete | into Arrow batches | nowhere (`.mode trash`) | nowhere (`FORMAT Null`) |

- No time includes the start of a process.
  ClickHouse prints whole milliseconds, so ratios of queries of a few milliseconds are coarse.
  DuckDB prints them too by default, and did in the results below other than `h2o_window`; `.timer on 6` gives more digits.
- DataFusion is measured with its defaults and with three options: `enable_window_topn`, `pushdown_filters` and
  `reorder_filters`.
  Each suite counts from the configuration in which **DataFusion does better**.
- DuckDB and ClickHouse see neither the limit nor the size of another machine, so they are told the share of 4000 MB that
  they would take of a machine's memory by default.
- **Every process is pinned to as many cores as it has threads.**
  With `max_threads = 1` and all 16 cores, ClickHouse uses several of them, because it reads and decodes files in threads that
  the setting does not count.
  TPC-H q08 then takes 58 ms with 294 ms of CPU time; pinned to one core it takes 275 ms with 283 ms.
  With 8 threads it uses about ten cores in q01: 41 ms, and 55 ms when pinned.
  The times of the other three are the same with and without pinning.
  Pinning can cost an engine that starts more threads than it has cores, since they then take turns.
  That is why the larger data is also measured with `all`: 16 cores, not pinned, and no setting for threads or memory.

### Who keeps the footers of Parquet files

Our time of a round is the best of several runs in one process, so an engine that keeps the footer of a file reads it only in the
first.
By default three of the four do.
The times are those of `SELECT c1, c2 FROM t ORDER BY c4 LIMIT 5` on a file with 226 row groups of 105 columns, with one thread
of the build machine, in milliseconds.

| | Setting and default | First run | Later runs | First run, other setting | Later runs, other setting |
|---|---|---:|---:|---:|---:|
| blood_sql | `datafusion.runtime.metadata_cache_limit`, 50 MB | 7.2 | 2.8 | 21 | 10 |
| DataFusion 56.0.0 | `datafusion.runtime.metadata_cache_limit`, 50 MB | 4.5 | 2.3 | 14 | 11 |
| ClickHouse 26.12.6.9 | `use_parquet_metadata_cache`, on, 512 MB | 26 | 12 | 28 | 21 |
| DuckDB 2.0.1 | `parquet_metadata_cache`, **off** | 105 | 95 | 20 | 19 |

- We measure all of them with their defaults, so against DuckDB this is an advantage of configuration.
  It matters for wide files with many row groups, and little for those of our suites.
- The other setting is a limit of 0, or the opposite for ClickHouse and DuckDB.
- The first run of blood_sql and DataFusion comes after `CREATE EXTERNAL TABLE`, which has read the footer already.
- Queries that read nothing but a footer became slower by 10 to 20 µs when we began to keep footers.
  ClickBench q00 and q06 take 0.48 ms instead of 0.47 and 0.50 instead of 0.48, on the quiet machine with one thread.
  Longer queries became faster: q01 by 6 %, and on ten times the data most by 1 to 4 %.
  Planning with less work then took both to 0.32 and 0.34 ms ([what planning costs](execution.md#what-planning-costs)).

### What each clock includes

**Since 8c75414 the clock ends when the result of the run is computed and freed again, for blood_sql and DataFusion.**
DuckDB and ClickHouse keep no result.
Results up to b31fd57 were measured with other clocks:

| | Freeing the result, first run | Freeing the result, later runs | Printing the result | Closing files |
|---|---|---|---|---|
| blood_sql up to b31fd57, and until ed5de09 | no | that of the run before | no | yes |
| blood_sql from 8c75414 on | its own | its own | no | yes |
| DataFusion up to b31fd57, `bench/df_worker.py` | no | no | no | not looked at apart |
| DataFusion from 8c75414 on | its own | its own | no | not looked at apart |
| DuckDB, `.timer` | keeps none | keeps none | keeps none | yes |
| ClickHouse, `--time` | keeps none | keeps none | keeps none | not looked at, probably no |

- For blood_sql this was settled by a library that notes each reading of the clock and each large `free`, with `h2o_join` q01.
- For DataFusion it follows from the code of the worker.
  From 8c75414 on, the worker also drops its data frame inside the clock.
- The clock of DuckDB includes dropping the plan.
  The one of ClickHouse does not, because its last time stamp comes before.
- The shell of b31fd57 kept the result of a run until the next one had ended, so its peak memory had one result too many.

**This moves the times without any change of the engine**, so do not read it as one when you compare with b31fd57.
Eight threads, Graviton3, nothing else running, the new value divided by the old one, as a geometric mean:

| | Queries | Best run | First run | Peak memory |
|---|---|---:|---:|---:|
| blood_sql, `h2o_join` | q01 to q05 | 0.97 | 1.00 | 0.52 |
| blood_sql, `h2o_window` | q01 to q12 | 0.99 | 1.28 | 0.63 |
| DataFusion, `h2o_join` | q01 to q04 | 1.07 | 1.05 | not measured |
| DataFusion, `h2o_window` | q01 to q12 without q03 | 1.00 | 1.00 | not measured |

- For blood_sql the rows compare the shell before ed5de09 with that of 8c75414, both with the engine of 1cf85b7.
  So they contain the padding of the heaps as well ([below](#the-shell-keeps-freed-memory)), which came in between.
  In `h2o_join` q01 freeing the own result takes 4.0 ms of 65.5, and the padding saves 6.5.
- For DataFusion both clocks took the time of the same runs.
  Its q05 of `h2o_join` and q03 of `h2o_window` need more than 4000 MB here.
- 8c75414 itself is slower on one thread in two queries of `h2o_join`, q02 (474 to 773 ms) and q05 (1697 to 2047).
  We saw it only after measuring more than q01, and repaired it in df48a68 ([below](#the-shell-keeps-freed-memory)).

All changes together, b8e0dd9 against df48a68, on the same machine.
They contain two changes of the engine: windows and sorts free their input earlier (16fd93b), and `approx_distinct` merges
faster (07f9b5d).

| | Threads | Rounds | Best run | First run | Peak memory |
|---|---:|---:|---:|---:|---:|
| `h2o_join` | 1 | 2 | 1.00 | 1.01 | 0.52 |
| `h2o_join` | 8 | 2 | 0.97 | 1.01 | 0.52 |
| `h2o_window` q01 to q10 | 1 | 2 | 0.96 | 0.92 | 0.53 |
| `h2o_window` q01 to q10 | 8 | 2 | 0.95 | 1.24 | 0.61 |
| `tpch` | 1 | 1 | 1.00 | 0.99 | |
| `tpch` | 8 | 1 | 1.00 | 1.00 | |
| `clickbench` | 1 | 1 | 1.00 | 0.96 | |
| `clickbench` | 8 | 1 | 1.00 | 0.97 | |

In 160 pairs of query and threads, no best run is more than 0.9 ms slower, nor more than 3 % where it takes 10 ms or longer.
Besides the windows, some first runs took longer on eight threads: `tpch` q09 (54 to 63 ms) and q21 (43 to 50), in one round, and
`h2o_join` q05 (369 to 394).
Peak memory is left out where most queries need too little of it for a ratio.

`bench/versus.py process` measures without any clock of an engine: the time of a process with 21 runs, minus that of a
process with 11, divided by 10.
Until e2672bd it took 11 runs and one run.
That was wrong for large results: a process with 11 runs holds more memory at its end, which the kernel has to clear, and
this came out as time that each run spends outside the clock.
Milliseconds of `h2o_join` q01 on eight threads that lie outside the clock, medians of three rounds:

| | 11 less 1 run | 21 less 11 runs |
|---|---:|---:|
| blood_sql before ed5de09 | 7.35 | -0.23 |
| blood_sql at 8c75414 | 0.33 | -0.23 |
| DuckDB | -0.39 | 0.19 |
| ClickHouse | 1.29 | -1.20 |

DataFusion needed more than 4000 MB with that many runs.
So the 7 ms that we published for b31fd57 as time for freeing results were the end of the process.

### Where the texts differ

All engines get the queries of `bench/queries`, unless a rival cannot run one, or understands it differently.
Then there is another text with the same meaning in `SUITE/duckdb` or `SUITE/clickhouse`, whose first line says why.

| Query | Engine | Difference |
|---|---|---|
| `clickbench`, the view `hits` | both | the day number becomes a date by another expression |
| `clickbench` q18, q42 | both | other names for `to_timestamp_seconds` |
| `clickbench` q27, q28 | DuckDB | `strlen` counts the bytes of a text |
| `clickbench` q28 | ClickHouse | `.` in a regular expression matches line breaks by default there |
| `clickbench` q03 | ClickHouse | `avg` of BIGINT overflows, so it averages floats |
| `tpch` q06 | ClickHouse | `0.06 + 0.01` is a float below 0.07 there |
| `tpch` q08 | ClickHouse | a decimal divided by a decimal has only four digits, so it divides floats |
| `h2o_groupby` q06 | ClickHouse | `median` is an estimate for groups of more than 8192 rows; the exact one is used |

The results of all engines are compared with ours.
Averages of decimals are floats in DuckDB and ClickHouse, and count as equal if they agree to the last digit of ours.

### Results of df48a68

2026-12-25, AWS m7g.4xlarge (Graviton3, 16 cores, 64 GB), Ubuntu 22.04, nothing else running.
Each cell has the geometric mean of our time divided by the rival's, the same for CPU time in brackets, and the number of
queries in which we are slower.
DataFusion counts with the options in `clickbench`, `h2o_groupby` and `h2o_window`, and with its defaults in the others.
Whole processes were measured for `tpch` and `h2o_join` only.

<!-- results -->
| Suite | Threads | DataFusion | DuckDB | ClickHouse |
|---|---:|---:|---:|---:|
| `tpch` | 1 | 0.57 (0.57), 0 | 0.66 (0.66), 0 | 0.52 (0.50), 0 |
|  | 8 | 0.53 (0.52), 0 | 0.62 (0.63), 0 | 0.47 (0.48), 0 |
| `clickbench` | 1 | 0.74 (0.77), 6 | 0.51 (0.58), 0 | 0.76 (0.77), 16 |
|  | 8 | 0.34 (0.78), 0 | 0.26 (0.51), 0 | 0.47 (0.76), 1 |
| `h2o_groupby` | 1 | 0.62 (0.61), 3 | 0.55 (0.55), 0 | 0.48 (0.45), 2 |
|  | 8 | 0.61 (0.61), 2 | 0.55 (0.54), 0 | 0.52 (0.49), 2 |
| `h2o_join` | 1 | 0.70 (0.70), 0 | 0.56 (0.57), 0 | 0.49 (0.48), 0 |
|  | 8 | 0.55 (0.72), 0 of 3 | 0.50 (0.54), 0 | 0.43 (0.50), 0 |
| `h2o_window` | 1 | 0.23 (0.23), 0 of 28 | 0.11 (0.11), 0 | 0.10 (0.10), 0 |
|  | 8 | 0.23 (0.27), 0 of 28 | 0.11 (0.13), 0 | 0.11 (0.11), 0 |
| `micro` | 1 | 0.59 (0.57), 0 | 0.53 (0.57), 0 | 0.49 (0.54), 1 |
|  | 8 | 0.52 (0.53), 0 | 0.48 (0.53), 0 | 0.46 (0.53), 0 |
<!-- end of results -->

All results agree, and we failed in no query.
DataFusion with its defaults needs more than 4000 MB in `h2o_join` q05, on one thread and on eight, and in q01 on eight.
It also needs more than that in `h2o_window` q03, with and without the options.

First runs, our time divided by theirs, next to the same for the best runs; "longer" is the first run divided by the best one:

| Suite | Threads | Rival | Queries | First runs | Best runs | Longer, ours | Longer, theirs |
|---|---:|---|---:|---:|---:|---:|---:|
| tpch | 1 | datafusion | 22 | 0.60 | 0.57 | 1.10 | 1.04 |
| tpch | 1 | duckdb | 22 | 0.63 | 0.66 | 1.10 | 1.15 |
| tpch | 1 | clickhouse | 22 | 0.43 | 0.52 | 1.10 | 1.32 |
| tpch | 8 | datafusion | 22 | 0.55 | 0.53 | 1.19 | 1.14 |
| tpch | 8 | duckdb | 22 | 0.54 | 0.62 | 1.19 | 1.36 |
| tpch | 8 | clickhouse | 22 | 0.41 | 0.47 | 1.19 | 1.37 |
| clickbench | 1 | datafusion+ | 43 | 0.82 | 0.74 | 1.26 | 1.15 |
| clickbench | 1 | duckdb | 43 | 0.49 | 0.51 | 1.26 | 1.33 |
| clickbench | 1 | clickhouse | 43 | 0.61 | 0.76 | 1.26 | 1.57 |
| clickbench | 8 | datafusion+ | 43 | 0.43 | 0.34 | 1.48 | 1.15 |
| clickbench | 8 | duckdb | 43 | 0.29 | 0.26 | 1.48 | 1.35 |
| clickbench | 8 | clickhouse | 43 | 0.48 | 0.47 | 1.48 | 1.45 |
| h2o_join | 1 | datafusion | 5 | 1.12 | 0.70 | 1.62 | 1.01 |
| h2o_join | 1 | duckdb | 5 | 0.89 | 0.56 | 1.62 | 1.02 |
| h2o_join | 1 | clickhouse | 5 | 0.58 | 0.49 | 1.62 | 1.36 |
| h2o_join | 8 | datafusion | 3 | 0.77 | 0.55 | 1.66 | 1.18 |
| h2o_join | 8 | duckdb | 5 | 0.70 | 0.50 | 1.60 | 1.15 |
| h2o_join | 8 | clickhouse | 5 | 0.52 | 0.43 | 1.60 | 1.32 |
| h2o_window | 1 | datafusion+ | 28 | 0.26 | 0.23 | 1.14 | 1.01 |
| h2o_window | 1 | duckdb | 29 | 0.13 | 0.11 | 1.14 | 1.01 |
| h2o_window | 1 | clickhouse | 29 | 0.11 | 0.10 | 1.14 | 1.05 |
| h2o_window | 8 | datafusion+ | 28 | 0.30 | 0.23 | 1.41 | 1.05 |
| h2o_window | 8 | duckdb | 29 | 0.14 | 0.11 | 1.42 | 1.07 |
| h2o_window | 8 | clickhouse | 29 | 0.14 | 0.11 | 1.42 | 1.09 |

Whole processes, 21 runs less 11, which no clock of an engine touches:

| Suite | Threads | Rival | Queries | By clock | By process | ms outside, ours | ms outside, theirs |
|---|---:|---|---:|---:|---:|---:|---:|
| tpch | 1 | datafusion | 22 | 0.57 | 0.56 | -0.05 | 0.07 |
| tpch | 1 | duckdb | 22 | 0.66 | 0.65 | -0.05 | 0.17 |
| tpch | 1 | clickhouse | 22 | 0.52 | 0.52 | -0.05 | -0.09 |
| tpch | 8 | datafusion | 22 | 0.53 | 0.51 | 0.00 | 0.32 |
| tpch | 8 | duckdb | 22 | 0.62 | 0.61 | 0.00 | -0.06 |
| tpch | 8 | clickhouse | 22 | 0.47 | 0.47 | 0.00 | 0.60 |
| h2o_join | 1 | datafusion | 4 | 0.72 | 0.65 | -0.05 | 6.73 |
| h2o_join | 1 | duckdb | 5 | 0.56 | 0.57 | -0.27 | -1.39 |
| h2o_join | 1 | clickhouse | 5 | 0.49 | 0.50 | -0.27 | -6.97 |
| h2o_join | 8 | datafusion | 3 | 0.55 | 0.48 | -0.48 | 7.25 |
| h2o_join | 8 | duckdb | 5 | 0.50 | 0.48 | -0.80 | 1.25 |
| h2o_join | 8 | clickhouse | 5 | 0.43 | 0.43 | -0.80 | -0.70 |

Rivals are ahead mostly here, with our time divided by theirs on one and on eight threads:

| What | Queries | Against | 1 thread | 8 threads |
|---|---|---|---:|---:|
| the 10 most frequent of many groups | `clickbench` q18, q32, q33, q34 | ClickHouse | 1.3 | 1.06 in q18 |
| | `clickbench` q15, q16, q35 | ClickHouse | 1.1 to 1.2 | |
| | `clickbench` q18, q33 | DataFusion | 1.06, 1.03 | |
| `count(DISTINCT)` | `clickbench` q04, q05, q09 | ClickHouse | 1.5 | |
| | `clickbench` q05 | DataFusion | 1.08 | |
| 100,000 groups by a text | `h2o_groupby` q03, q07 | ClickHouse | 1.06, 1.03 | 1.14, 1.05 |
| | `h2o_groupby` q07 | DataFusion | 1.09 | 1.03 |
| `median` in groups | `h2o_groupby` q06 | DataFusion | 1.06 | |
| `LIKE` on long texts | `clickbench` q27, q20 | ClickHouse | 1.1 | |
| grouping by five keys | `clickbench` q39 | DataFusion | 1.06 | |

Left out are losses of 5 % or less that are not in a row with a larger one; without an entry we are ahead or level.
In the rows about frequent groups against ClickHouse, that engine computes only the groups that can be among the first ten.
With `query_plan_aggregation_bucket_top_k` and `enable_adaptive_aggregator` off it is slower than we are in these queries,
except in q15 and q35 with only the first of them off (q34 was not tried).

In q04 and q05 ClickHouse divides the values by their hash and counts each part in a table that fits into the cache.
With `optimize_uniq_exact_radix_partitioning` off it is slower than we are in both.
For texts, as in q05, its `count(DISTINCT)` keeps a SipHash of 128 bits and not the text, as its source says
(`AggregateFunctionUniq.h`), so that two texts with the same hash would count as one.
We compare the texts themselves whenever their hashes are equal.
How much of the difference that makes was not measured.

The same machine measured b31fd57 some hours earlier, with the same versions of the rivals.
Our time went down to these shares of that, and our peak memory to those in brackets:

| Threads | `tpch` | `clickbench` | `h2o_groupby` | `h2o_join` | `micro` |
|---:|---:|---:|---:|---:|---:|
| 1 | 1.00 (1.00) | 0.98 (1.01) | 1.00 (0.86) | 0.94 (0.53) | 0.99 (0.93) |
| 8 | 1.00 (0.98) | 0.93 (0.81) | 0.98 (0.90) | 0.97 (0.52) | 0.98 (0.95) |

Most of the fall in memory in `h2o_join` is the result that the shell held too long, and no progress of the engine.
The largest loss is `tpch` q18 on one thread, from 127 to 132 ms.
DataFusion's times in `h2o_join` went up by 1.03 on one thread and 1.07 on eight, because its clock now covers freeing the
result.
All other means of the rivals moved by less than 1 %.

## Comparing speed and results with one engine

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

- An invocation stops starting pairs after 55 seconds (`--seconds`) and lists the queries that need more.
  With `--save NAME` it goes on where the last one stopped, so repeat it until it says `complete`.
- A **pair** is one process of each engine right after each other, for one query and number of threads, with three runs in
  each process.
  Which engine goes first changes from pair to pair, because the machine is shared and its load changes within seconds.
  The time is the best of the runs, the CPU time the mean of all runs but the first.
- `ratio` is our time divided by DataFusion's, so below 1 we are faster, and `cpu ratio` is the same for CPU time.
  Both are the **median of the ratios of all pairs** of the query.
- Every query gets 3 pairs, and 7 if the result looks doubtful: a time ratio above 1.4 or below 0.3, or on one thread a
  time ratio that differs from the CPU ratio by more than a factor of 1.5.
  This holds for results in our favour as well.
  Queries of `h2o_window` get 3 pairs in any case, because one pair can take minutes.
- All pairs stay in `bench/results/NAME.json`, each with the load average at its start.
- With N threads, DataFusion gets N partitions and N runtime threads.
- Either engine can be replaced by DuckDB with `--engines datafusion,duckdb`.

Results are compared as bags of rows (`bench/results_cmp.py`), with a relative tolerance of 1e-9 for floats.
The keys of the outermost `ORDER BY` must also agree row by row, as far as they are in the output.
Where a `LIMIT` cuts through ties, the rows may differ but must come from the result without the limit.

`bench/report.py NAME` sums up what `--save NAME` kept: queries per suite, geometric means, in how many queries we are
slower, which queries are missing or still doubtful, and at which load the pairs ran.
`--queries` adds a table of all queries.

### Settings of both engines

| | blood_sql | DataFusion 56 |
|---|---|---|
| Program | `pkg/cli`, release build | the Python package, results collected into Arrow batches |
| Threads (N is 1 or 8) | N workers | N partitions, N runtime threads |
| Limit of the process | 4000 MB | 4000 MB |
| Limit of the operators | none | none; `--pool MB` sets one |
| Allocator | glibc; since the commit after 8db009d it keeps up to 1 GB of freed memory, and 2 GB since df48a68 (below) | mimalloc, as built into the package |
| Options | defaults | defaults, and the runs below with `--set` |

Both read the same files, and both see the text columns of `hits` as text (`binary_as_string`).

Some things that we always do are options in DataFusion 56 that are off by default, so a comparison with its defaults
can show a difference in settings instead of one in speed.
`bench/run.py --set "KEY = VALUE"` sets an option for DataFusion only.
These are the options that are off in 56 and could matter for the queries here:

| Option of DataFusion 56 | What we do | Measured with it |
|---|---|---|
| `optimizer.enable_window_topn` (on in 57) | always, as in 57 | `h2o_window` q13 to q29, `h2o_groupby` q08 |
| `execution.parquet.pushdown_filters`, `reorder_filters` | columns that no filter needs are only decoded for the rows that are left | `clickbench`, `tpch`, `micro`, `h2o_join`, `h2o_window` q13 to q29 |
| `optimizer.enable_piecewise_merge_join` | off as well | no |
| `optimizer.filter_null_join_keys` | off as well | no |
| `execution.hash_join_buffering_capacity` | off as well | no |

Until 2026-12-24 the runner gave DataFusion a memory pool of 2000 MB, while blood_sql had none.
In all suites that made two queries write to disk, `h2o_groupby` q10 and `h2o_window` q03, both on eight threads.
Without the pool, our ratio for q10 is 0.65 and not 0.25.

### The shell keeps freed memory

`pkg/cli` tells glibc to keep up to 2 GB of freed memory (`mallopt`, `M_TRIM_THRESHOLD` and `M_MMAP_THRESHOLD`), or a
sixteenth of the memory limit if there is one.
Otherwise large buffers go back to the kernel after each query, which clears their pages again for the next one.

**It was 1 GB until df48a68, and we raised it after seeing two queries of our own benchmark.**
`h2o_join` q02 and q05 free more than 1 GB at the end of a run on one thread.
Then all of it went back, and every run paid for new pages.
Before ed5de09 the result that was kept too long happened to prevent that.
With 2 GB, q02 takes 473 ms instead of 773, and q05 1705 instead of 2047.
2 GB is the most that `mallopt` takes.
A query that frees more than that at once should lose its pages after every run again; we have not measured one.

Since 366d8aa it also sets `M_TOP_PAD` to 128 MB, or a sixteenth of the memory limit if that is less.
Without it, the heaps of the threads (64 MB each) go back whenever they are empty.
That did not show while the shell held one result too many ([above](#what-each-clock-includes)).

- **It gives:** later runs of queries with large results.
  Eight threads, nothing else running, mean of the later runs with and without it, freeing outside the clock in both: `h2o_join`
  q01 61.5 and 68.0 ms, q02 69.0 and 77.7, q03 61.4 and 68.1, q04 73.0 and 73.5.
- **It costs:** first runs of `h2o_window` q02 to q12, which get 50 to 84 ms longer on eight threads, for example q02
  from 142 to 194 ms.
  That compares the shells before ed5de09 and at 8c75414.
  It is the padding and not the clock: on another, busy machine q02 took about 200 ms without the padding and 246 with it,
  whether freeing was inside the clock or not.
- **Open:** why first runs get longer.
  Padding of 16 to 64 MB helped the windows or the joins there, but no value helped both.
- **It is left out** where the system counts memory before anybody uses it: with `ulimit -d`, or if
  `/proc/sys/vm/overcommit_memory` is 2.
  Queries would fail there that need far less.
  `bench/memory.py --check` runs one under `ulimit -d`; a system with strict overcommit was not tried.

**Results that were published for 61bbf44 and before were measured without this setting, although we believed otherwise.**
Blood's runtime sets limits of its own, 64 MB and 32 MB, at the first large buffer of the process.
In 61bbf44 and later builds that came after ours and replaced it.
Since then the shell lets the runtime go first, and `bench/memory.py --check` fails if a repeated query needs new pages.
Our times on one thread were therefore too high for queries that build large tables.

CPU time in ms of a run, a build of a304c4d without the setting in force and one of the commit after 8db009d with it, at
a load of about 20:

| Query | Threads | Without | With | Ratio |
|---|---:|---:|---:|---:|
| clickbench/q18 | 1 | 120.6 | 83.6 | 0.69 |
| clickbench/q34 | 1 | 189.4 | 173.3 | 0.91 |
| tpch/q18 | 1 | 214.3 | 192.2 | 0.90 |
| h2o_groupby/q10 | 1 | 2265.1 | 1352.9 | 0.60 |
| clickbench/q12 | 1 | 31.6 | 31.6 | 1.00 |
| clickbench/q18 | 8 | 146.4 | 148.2 | 1.01 |
| clickbench/q34 | 8 | 264.2 | 264.8 | 1.00 |
| h2o_groupby/q10 | 8 | 3996.8 | 3953.4 | 0.99 |

So it matters on one thread, for queries that build large tables.
This is a setting of the program, not of the library: see [execution.md](execution.md#memory-that-the-c-library-keeps)
for programs that embed the engine.
DataFusion runs with the allocator that its Python package comes with.

### Huge pages: what they give, and why the shell does not ask for them

A process that runs one query spends much of its time on new pages of memory, which the kernel clears one by one.
Two settings of glibc reach nearly all buffers: `hugetlb=1` asks the kernel for pages of 2 MB, and `top_pad` makes the heaps
grow in large steps, without which there are few places for such pages.

```sh
GLIBC_TUNABLES=glibc.malloc.top_pad=67108864:glibc.malloc.hugetlb=1
```

Each cell is the geometric mean over the suite of the value with both settings divided by the value without them.
Measured at c38102f on a machine without other work, a Graviton3 with much free memory in one piece.
"Later" is the best of the later runs of a query in the same process.

| Suite | First run, 8 threads | 1 thread | Later, 8 threads | 1 thread | Peak memory, 8 threads | 1 thread |
|---|---:|---:|---:|---:|---:|---:|
| tpch | 0.89 | 0.92 | 0.99 | 0.99 | 1.43 | 1.12 |
| clickbench | 0.81 | 0.85 | 0.98 | 0.99 | 1.66 | 1.21 |
| h2o_groupby | 0.90 | 0.91 | 0.97 | 0.97 | 1.47 | 1.22 |
| h2o_join | 0.66 | 0.65 | 0.86 | 0.91 | 1.03 | 1.01 |

No later run was more than 0.4 % slower.
Queries that need less than 50 MB took up to 29 MB more.

**On a machine whose memory is in small pieces, the same settings can make first runs several times slower.**
Memory can get into that state when a machine runs for long; the one measured here had much of it in pieces of less than 2 MB.
The kernel then moves other pages around to make room for each large one, and mostly fails: on the machine of this table in
98 % of its attempts.
Milliseconds of first runs on eight threads, the median of nine and the slowest:

| Query | Without | With both settings |
|---|---:|---:|
| A `count(DISTINCT)` | 17, at most 22 | 85, at most 149 |
| A grouping of ClickBench | 23, at most 47 | 28, at most 194 |

So neither the engine nor the shell asks for huge pages, and all published results are measured without them.
Those who know their machine can: [how, and when not to](execution.md#large-pages).

The other engines with the same two settings from outside, on eight threads, with the same machine and meaning of the numbers:

| Engine | Suite | First run | Later | Peak memory |
|---|---|---:|---:|---:|
| DataFusion | h2o_join | 0.93 | 0.99 | 1.02 |
| DataFusion | clickbench | 1.00 | 1.00 | 1.14 |
| DuckDB | h2o_join | 0.98 | 1.00 | 1.33 |
| DuckDB | clickbench | 0.98 | 0.99 | 3.50 |
| ClickHouse | h2o_join | 1.00 | 1.00 | 0.98 |
| ClickHouse | clickbench | 0.99 | 1.00 | 1.00 |

They gain less, perhaps because they mostly do not use the allocator of glibc; that is a guess.

**Tried, not built: memory of our own.**
Blood has no way to give a `Vec` another allocator.
A C file that replaces `malloc` for the whole program can put large buffers into huge pages and keep the peak in bounds.
On the machine with memory in small pieces it had the same trouble: the median of the `count(DISTINCT)` was 50 ms and the
slowest run 417 ms.
Giving up after two pages that took longer than half a millisecond left 21 ms and 57 ms, which is still worse than nothing.
The branch `own-memory` has it, with the scripts.
What would help in Blood is an allocator that a program can choose for a `Vec`, and a `Vec` with a length whose items are not
written yet: today a buffer that is about to be filled is cleared first.

### Extra CPU on eight threads, and what was not done

On eight threads a query takes more CPU than on one, mostly because groups are built twice: by each worker, and again when
the workers' groups are merged by partition.
CPU time in ms of ClickBench q32, q14 and q30 before a304c4d, by step:

| Step | q32: 1 thread | 8 threads | q14: 1 | 8 | q30: 1 | 8 |
|---|---:|---:|---:|---:|---:|---:|
| Looking up keys and growing tables | 7 | 30 | 10 | 12 | 4 | 6 |
| Dividing groups into partitions | 37 | 42 | 0 | 5 | 0 | 4 |
| Merging partitions | 29 | 19 | 0 | 1 | 0 | 1 |
| Reading pages, shared by workers on eight threads | 2 | 2 | 10 | 13 | 11 | 13 |
| Planning, thread pool | 1 | 9 | 1 | 4 | 1 | 5 |
| Whole query | 96 | 133 | 32 | 50 | 32 | 49 |

In q32 nearly every row has a key of its own.
From a304c4d on, workers notice that sooner and stop looking keys up, which takes 0.76 of the CPU on eight threads.
In q14 and q30 no single step stands out.

**Idea, not built: group keys that refer to the text in the page instead of copying it.**
A key would be a page and a position, and the page would stay in memory as long as the table does and count for the limit.
The profile gives an upper limit for the gain, before the cost of following the references.
All copies of text after the scan take 10 % of the CPU of ClickBench q34 on one thread, and 21 % (q34) and 19 % (q18) on
eight.
On eight threads most of that is copying groups into partitions and into the merged table.
Partitions that refer to the workers' own tables would save that part without keeping any page.

**Tried, not built: decoding up to four Snappy pages at once in one loop.**
In a test in C it read number columns up to 18 % faster and most text no faster, for four page buffers of about 1 MB.

## Searching for wrong results

```sh
bench/fuzz.py --seed 1 --seconds 50
bench/fuzz.py --nested --seed 1 --seconds 50    # structs, lists and maps
bench/fuzz.py --orders --seed 1 --seconds 50    # plans that rely on the order of rows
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

With `--nested`, the tables have structs, lists and maps inside each other, with NULLs at every level, empty lists and
long texts (`bench/fuzz_nested.py`).
The queries read whole columns and fields, call `unnest` and the functions for arrays, and filter, join, group and sort by
fields.
Files are written by pyarrow or by our own `COPY`, with pages from 5 rows to several batches of a scan.
Every query also runs over the same rows in our own memory, because DataFusion refuses about one in fifteen of them.
A `scan` or `scan error` is a difference between our files and our memory, so it does not depend on DataFusion.
Whole nested values are compared.

A scan that passes over rows can only go wrong if a file has more rows than a batch, and if the condition runs inside the
scan, which takes one thread or `datafusion.optimizer.repartition_file_min_size = 0`.
So a third of the nested tables have structs only, most of them with 25,000 to 57,000 rows and with row numbers in a field,
and the queries on them want few rows that are far apart.

With `--joins`, the tables take their values from the same few, so that a key can have thousands of rows on both sides
(`bench/fuzz_joins.py`).
The queries are joins of every kind with one to three keys and with filters that most pairs fail, `IN`, `NOT IN` and
`EXISTS`, also inside `OR`, and joins below a `LIMIT`.
Settings choose merge joins, small batches, divided build sides and a memory limit.
A query that we refuse because of that limit is counted, but it is no difference.
On 557ddd1 this mode found within 750 queries that a join writes down all its pairs at once; dfe1abb changed that.

With `--spill`, the tables have up to 60,000 rows with a wide text, and one key can have most of the rows of a table.
Each join runs once without a limit, and then with a third to two thirds of the memory that it took.
So about nine of ten write rows to files, which the fuzzer sees from what the process writes, because hash joins do not
report it.
DataFusion has no limit.
Files that stay in the temporary directory are a finding too.
Refused queries are written to `refused.txt` with their limit; in a sample of them, either one key alone did not fit, or the
limit was the least that the fuzzer sets, 64 KB.
With an error put into the reading of the files, which left out rows of one part of 64, the first seed found it.

With `--groups`, the tables have 270,000 to 700,000 rows, most of them with keys that hardly ever repeat
(`bench/fuzz_groups.py`), and we use 4 or 8 threads.
Half of the queries have more than 262,144 groups and come to the point where our workers stop looking up keys.

With `--orders`, unions, groupings, windows, merge joins, limits and sorts lie on top of each other, over tables with
several files that are each sorted, over windows and over other sorts (`bench/fuzz_orders.py`).
The planner then leaves out sorts, and settings such as `prefer_existing_sort` and the number of partitions vary.
Before the errors of 2026-12-25 were repaired, it found four kinds of wrong results within 29 seeds.
If our rows are sorted as the query asks and those of DataFusion are not, that counts as an error of the reference.

A seed always makes the same tables and queries, and the output names the seeds that ran.
The binary is `target/bench_cli`, or the one that `BLOOD_SQL_CLI` names.
Each difference is kept as `SEED_N.sql`, which needs no files, and as `SEED_N.json`, which also says how the files were
written and can be replayed.
Once an error is fixed, its `.json` goes to `bench/fuzz_cases`, under a name that says what was wrong.
All of those must replay without a difference.
A query whose result in DataFusion is larger than 1 GB is not compared.
A case that needs many rows can say `"repeat": {"t0": 45000}`: its rows come again and again up to that number, with the
number of the row in `id` and in fields called `n`.
To test the fuzzer itself, `--mutate "LEFT JOIN=INNER JOIN"` puts a bug into DataFusion and compares that with the
original; `--mutate X=X` must find nothing.
`--nested` was tested with an error that had really been there: a scan lost its place in a page of a struct when it passed
over rows after it had read some.
With that error put back, four of seven runs of a minute found it: from the seeds 5000, 6000, 8000 and 9000, after 150, 75,
1600 and 1625 queries.
Those from 1, 7000 and 10000 did not, in 1875, 2150 and 2400 queries.
So it takes about 2500 queries, or two minutes, to find an error of this kind.
The error was on `main` from b3d44ad, the first scans of Parquet files (2026-12-24, 00:21), to the push that ended with
f493d56 (10:58).
That it was there at 06:37 was tried; that it began with b3d44ad is from reading the code.

Our process is stopped at 2000 MB.
Then DataFusion runs the query in a process of its own, and the case is a difference if that has less than 500 MB, or if
DataFusion refuses the query.

### Large tables

```sh
bench/large.py                        # everything
bench/large.py joins recursion        # some parts
bench/large.py groups/late_last --seed 2 --shell PATH
```

Some errors only show at size: two of 400,000 keys share 32 bits of their hash, or a table of groups is divided among
workers.
`bench/distinct.py --shell PATH` compares `count(DISTINCT x)` with DataFusion for all types of whole numbers, dates, times,
timestamps and small decimals.
0, -1 and the least and greatest value of the type come early, late or in one row group only, and each query runs on 1, 4 and
8 threads and with little memory.
It takes 50 seconds; run it after changes to `count_keys.blood` or `agg_set.blood`.

`bench/orders.py --shell PATH` checks 1,169 queries over files that are sorted, with the order declared, which lets the plan leave out
sorts.
The reference is DataFusion over the same files without the declaration.
Every query runs with the default settings on 1 and 8 threads, and samples run under random settings until two minutes are over.
Run it after changes to `pkg/phys`, or to an operator that is in the table of `docs/execution.md` about the order of rows.
On 2026-12-25 it found that 2008cad gave wrong rows for a union with a branch that a window had sorted, with
`prefer_existing_sort`, and without `repartition_aggregations`.

`bench/groups.py --shell PATH --against OLDER_PATH` times groupings by 1,000 to 4 million keys that come at random, sorted, in
cycles, with some very frequent, mostly in the second half of the file, or with several rows of a key in a row, and compares
each result with the right one.
How a worker groups depends on a guess of how many groups there will be, and a wrong guess costs time only between certain
numbers of groups: on 2026-12-25, 300,000 to 500,000 random keys took up to 1.5 times as long as needed, and no suite showed it.
Run it on a quiet machine after changes to `agg.blood`, `growth.blood` or `hashtable.blood`.

`bench/scaling.py --shell PATH` checks that no aggregate takes longer on 8 threads than on 1, for 17 aggregates, also with
one group that has 90 % of the rows.
It takes a minute, and until 2026-12-25 it would have found `median`, `array_agg`, `nth_value` and `sum(DISTINCT x)`.

`bench/decimals.py --shell PATH --work DIR` compares sums and products of decimals with exact arithmetic in Python, and
writes and reads the largest number of every precision. On 2026-12-25 it found that our Parquet writer cut off large
numbers of 19, 24, 36, 48, 60, 65 or 72 digits, since its first version.

`bench/large.py` runs 261 fixed queries over tables of 200,000 to 3 million rows, which are made from a seed, and compares
all rows of each result with DataFusion's.
Nearly every query puts out the numbers of the rows that it used, so a row with the values of another one is seen.
The keys are unique and nearly unique texts, texts with equal beginnings, wide integers, decimals, floats and times, with
and without NULLs.
Each query runs with 1 and 8 threads, each with 1 and 8 partitions and once more with little memory.
The tables are in `bench/large_tables.py` and the queries in `bench/large_queries.py`.

| Part | Queries | Seconds of one job | Queries that 89f360e gets wrong |
|---|---:|---:|---:|
| joins | 52 | 144 | 22 |
| merge_joins | 18 | 58 | 4 |
| groups | 68 | 179 | 4 |
| distinct | 11 | 39 | 0 |
| sets | 28 | 71 | 1 |
| windows | 17 | 34 | 0 |
| sorts | 30 | 119 | 1 |
| recursion | 6 | 13 | 4 |
| subqueries | 14 | 23 | 2 |
| files | 17 | 239 | 0 |

All of it took 308 s with three jobs on the shared machine (89f360e, seed 1).
In 89f360e, keys that share 32 bits of their hash were numbered in the wrong order; the last column was measured there.
`groups/lists_threes` was wrong in some runs only, on eight threads, so one run without a difference does not rule out an
error that depends on which worker is first.

With little memory, "Resources exhausted" is allowed and counted: that was 18 of 522 runs, 8 of them recursive queries.
378 of the 522 wrote rows to files.
Without a memory limit we run a planned merge join as a hash join, so `merge_joins` finds the same errors as `joins`.
Estimates such as `approx_distinct` are only checked to be within 5 % of the exact number.

With a memory limit, `large.py`, `fuzz.py`, `distinct.py` and `memory.py` set `blood_sql.check_memory`: a query then fails if an
operator has not given back what it took of the limit.
Until 2026-12-25 a grouping that wrote no files did not, and a query with several large ones could fail without need.
Shells from before do not know that setting.

### Differences where DataFusion 56 is wrong

The fuzzer reports these too, because it cannot know which engine is right.
Compare a new difference with this list first.
Each query below was run in DataFusion 56.0.0 by itself.

1. A condition that is never true is pushed below an aggregate without `GROUP BY`, which makes a row from no input.
   This returns one row instead of none:
   `SELECT a FROM (SELECT 1 AS a, count(*) AS n FROM (VALUES (5)) AS t(v)) WHERE a = 2`
2. The output of a window function is taken for sorted when it is not, and `ORDER BY` is left out.
   It ignores leading NULLs and the start of a new partition.
   This returns NULL, 5 instead of 5, NULL:
   `SELECT min(v) OVER (ORDER BY id) AS c FROM (VALUES (1, NULL), (2, 5)) AS t(id, v) ORDER BY c DESC NULLS LAST`
   This returns 1, 2, 1:
   `SELECT count(*) OVER (PARTITION BY g ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS c
   FROM (VALUES (1, 1), (2, 1), (3, 2)) AS t(id, g) ORDER BY c`
   A `GROUP BY` over such a column can return a group twice.
3. A filter that casts a timestamp column of a Parquet file to a time zone fails or loses rows if the cast changes the
   order, as in the hour that a change to daylight saving time skips.
   With `datafusion.execution.time_zone = 'America/New_York'` and a file whose column `ts` has 02:45 and 03:15 of
   2024-03-10, this fails with an internal error about the bounds of an interval:
   `SELECT ts FROM t WHERE CAST(ts AS TIMESTAMP WITH TIME ZONE) < TIMESTAMP WITH TIME ZONE '2024-03-10 07:30:00+00:00'`
   In a file with a page index, 122 rows were missing without an error.
   So the fuzzer lets DataFusion copy its files into memory first.
4. Sorting puts `-0.0` before `0.0`, but with a `LIMIT` a row with `-0.0` can be missing.
   With `u` as `SELECT * FROM (VALUES (0.0::DOUBLE, -0.5::DOUBLE), (0.0::DOUBLE, 0.0::DOUBLE)) AS t(a, f)`, the row
   `(-0.0, 0.0)` comes first without the limit and is not in the result with it:
   `SELECT a AS x, f AS y FROM u UNION ALL SELECT f * -1.0::DOUBLE, f FROM u ORDER BY 1, 2 LIMIT 2`
5. Comparing two decimals of different precision can be refused, here `Decimal128(20, 0) >= Decimal128(38, 0)`:
   `SELECT row_number() OVER (ORDER BY a) * 0 >= 1 AS c FROM (VALUES (1)) AS t(a)`
6. `ORDER BY a, b` sorts by `a` alone after a join with a side in which `a` is unique, although the join repeats its rows.
   With `t` as `SELECT * FROM (VALUES (1, 3), (1, 2)) AS t(a, b)`, this returns `b` as 3, 2:
   `SELECT x.a, t.b FROM t RIGHT JOIN (SELECT a FROM t GROUP BY a) AS x ON t.a = x.a GROUP BY x.a, t.b ORDER BY x.a, t.b`
7. DataFusion refuses some of its own plans with `SanityCheckPlan`, mostly with `UNION` and `ORDER BY`.
   With `e` as `SELECT * FROM (VALUES (1)) AS t(a) WHERE false`, this fails:
   `SELECT a AS x, a AS y FROM e UNION ALL SELECT abs(a), abs(a) FROM e ORDER BY 1, 2`
   The fuzzer does not report these any more.
8. The dynamic filter of a join drops rows if the key is a struct or a list with a NULL inside.
   With `t` as `CREATE TABLE t AS SELECT column1 AS id, named_struct('a', column2) AS s FROM (VALUES (1, NULL), (2, 7))`,
   this returns 1 instead of 1, 2:
   `SELECT x.id FROM t AS x LEFT SEMI JOIN t AS y ON x.s = y.s ORDER BY 1`
   With `datafusion.optimizer.enable_join_dynamic_filter_pushdown = false` it returns both, so `--nested` sets that.
9. A constant of an input that is always empty is not NULL after an outer join.
   With `e` as `SELECT * FROM (VALUES (1)) AS t(a) WHERE a > 1`, this returns one row instead of none:
   `SELECT r.n FROM (SELECT 1 AS c FROM e LIMIT 0) AS l RIGHT JOIN (SELECT count(*) AS n FROM e) AS r ON l.c = r.n
   WHERE l.c = 1`
10. Over a Parquet file, a join on an element of a list in a struct is refused, because a column is not found:
    `SELECT x.id FROM f AS x JOIN f AS y ON x.s['a'][2] = y.s['a'][2]`
11. With a side of an outer join that the optimizer finds to be empty, a condition on a field of its struct is refused,
    because a column is not found:
    `SELECT x.s, y.id FROM (SELECT s FROM f WHERE id < 3 AND id > 5) AS x RIGHT JOIN f AS y ON x.s['a'] = y.id
    WHERE x.s['b'] IS NULL`
12. A condition that is NULL after simplification can get lost above an aggregate, if another one stands beside it.
    With `f` as `CREATE TABLE f AS SELECT * FROM (VALUES (1)) AS t(a)`, this returns one row instead of none:
    `SELECT 1 AS x FROM (SELECT count(*) AS n FROM f) AS s
    WHERE n NOT IN (3, 4, 5, 6) AND CASE WHEN false THEN n END NOT IN (1, 2, 5, 6)`
13. `ORDER BY` can be left out of a plan with two joins, a constant from a subquery and `GROUP BY`; the cause is not known.
    With `t` as `SELECT column1 AS d, column2 AS s FROM (VALUES (1, 0), (1, -33))`, this returns 0 before -33:
    `SELECT x.s AS c0, CAST(z.c0 AS TIMESTAMP WITH TIME ZONE) AS c1 FROM t AS x JOIN t AS y ON x.s = x.s JOIN (SELECT 5 AS c0, d AS c2 FROM t) AS z ON x.d = z.c2 GROUP BY x.s, CAST(z.c0 AS TIMESTAMP WITH TIME ZONE) ORDER BY 1`
14. `ORDER BY` is left out above a window whose result the planner takes for one that only grows, but does not.
    With `t` as `SELECT * FROM (VALUES (1, 1, NULL), (1, 2, 5), (2, 1, 6)) AS v(a, b, x)`, a count over a sliding frame comes
    as 1, 2, 1, and a maximum that begins with NULL as NULL, 6, 6 instead of 6, 6, NULL:
    `SELECT count(*) OVER (PARTITION BY a ORDER BY b ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS n FROM t ORDER BY n`
    `SELECT max(x) OVER (ORDER BY b, a) AS m FROM t ORDER BY m`
15. A `row_number()` still counts as unique after an outer join has made it NULL, so sort keys after it are left out.
    With `t` as `SELECT * FROM (VALUES (1, 7), (2, 5), (3, 6)) AS v(a, b)`, this returns 7 instead of 5 for `b`:
    `SELECT n, b FROM (SELECT x.n, y.b FROM (SELECT row_number() OVER (ORDER BY a) AS n, a FROM t WHERE a > 5) AS x
    RIGHT JOIN t AS y ON x.a = y.a GROUP BY x.n, y.b) ORDER BY n, b LIMIT 1`

Sums and averages of floats over a frame that slides differ in the last digits, because both engines add and subtract, in
another order.
`ORDER BY` puts `-0.0` before `0.0`, but `=` takes them as equal, in both engines.
So after `ON f = g`, `ORDER BY g, i` can come out in the order of `f, i`, and rows with zeros of both signs in `g` are mixed.
Two more differences are a matter of rounding, and we follow 57.0.0-dev, as the tests do.
The average of the decimals 1, 0 and 1 is 0.666666 in 56, which cuts digits off, and 0.666667 here:
`SELECT avg(a) AS m FROM (VALUES (1::DECIMAL(9,2)), (0::DECIMAL(9,2)), (1::DECIMAL(9,2))) AS t(a)`
The median of two decimals is -4245.93 in 56 and -4245.92 here, for an exact value of -4245.925:
`SELECT median(a) AS m FROM (VALUES (-1.25::DECIMAL(9,2)), (-8490.60::DECIMAL(9,2))) AS t(a)`

### Long runs so far

| Date | Program | Queries | Refused by both | Kinds of differences | Our errors |
|---|---|---:|---:|---:|---:|
| 2026-12-24 | 74ed164 | 239950 | 260 | 24 | 4, now fixed |
| 2026-12-24 | f744102 | 440175 | 195 | 7 | 0 |
| 2026-12-24 | 61bbf44 | 194500 | 237 | 6 | 1, now fixed |
| 2026-12-24 | 557ddd1 | 700625 | 898 | 18 | 2, one fixed |
| 2026-12-24 | 557ddd1, `--nested` | 281300 | 49 | 3 | 1, now fixed |
| 2026-12-24 | dfe1abb, `--joins` | 115775 | 3 | 0 | 0 |
| 2026-12-24 | dfe1abb, `--spill` | 6360 | 0 | 0 | 0 |
| 2026-12-24 | 89f360e, `--groups` | 880 | 391 | 5 | 1, now fixed |
| 2026-12-24 | f12cd7a | 219025 | 118 | 2 | 0 |
| 2026-12-24 | f12cd7a, `--nested` | 76025 | 1 | 0 | 0 |
| 2026-12-24 | f12cd7a, `--joins` | 77650 | 0 | 0 | 0 |
| 2026-12-24 | f12cd7a, `--spill` | 7020 | 0 | 0 | 0 |
| 2026-12-24 | f12cd7a, `--groups` | 28320 | 0 | 0 | 0 |
| 2026-12-24 | f12cd7a with weak tags, all modes | 43605 | 124 | 3 | 1, now fixed |

A kind is the smallest query found, without its names and constants, so one error can give several.
Each kind was looked at:

- First run: 15 kinds came from the four errors of ours, which are now cases in `bench/fuzz_cases`.
  Seven are DataFusion's: one of number 1 above, three of number 3, one of number 4 and two of number 5.
  One is the rounding of the median, and one is a window over 14.9 million rows that needs more than the 2000 MB that the
  fuzzer allows.
- Second run: three are of number 1 and four of number 2.
- Third run: one of number 2, one of number 6, two of number 7 and the average of decimals.
  The error of ours was in the optimizer: a join that lost a side below another join kept its old columns (2cd02da).
- Fourth run: three of number 1, three of number 2, one of number 5, one of number 6, two of number 9 and four of rounding.
  Four are ours.
  Two are a trap in the optimizer, for a top-k by the `min` of a constant (56055db).
  Two are joins on keys that repeat a lot: all pairs of a batch are written down at once, 14.7 GB in one case where
  DataFusion needs 0.2 GB.
  The results are right.
- Nested run: one query was refused by DataFusion for number 10 and by us with `SanityCheckPlan`.
  The order was right, but the optimizer had lost what shows it.
  Two need more than 2000 MB, and DataFusion refuses both.
  Their results alone have 0.9 and 1.4 GB, and we take about four times that.
- Groupings on 89f360e: groups got the values of others, because two of their keys had the same 32 bits of hash (15ec8dc).
  Joins and recursive unions had the same error, but no mode had tables large enough for it.
- Runs on f12cd7a: one of number 2, and an `EXCEPT` for which DataFusion returns each row twice, although not in every
  setting.
- Weak tags (see "Hash table" in `execution.md`): both cuts of the hash.
  One is of number 6, and one is a `sum` over a join with an empty table, which is NULL here and 0.00 in DataFusion.
  The error of ours has nothing to do with the hash: a query with fields of a struct in the key of an outer join and in the
  filter above it was refused if the optimizer found that one side of the join is empty, because of an unknown column.
  It is fixed after f12cd7a.

With the memory limit of the joins, 1600 queries of `--joins` and 542 of `--spill` were refused on f12cd7a.
`bench/large.py` with the seeds 11 to 20 found no difference in its joins, groupings, `DISTINCT` and recursions there.

### Older runs

Before that, 173,400 nested queries ran on the commits 3322132 to 8d72bb3.
They found two errors of ours, now fixed: one in the optimizer (58ed0bd) and one in the top-k of a scan (8d72bb3).

A query that DataFusion refuses with an internal error, or as not implemented, counts as compared although only we have a
result; the first two runs did not count those.

## Files that change during a session

```sh
bench/replaced.py --shell PATH
```

A session remembers the statistics of Parquet files.
The script replaces files from outside between the queries of one session and compares its answers with those of a new one.
It has tables of all formats over a file, a link to it, a directory, a link to that, a directory with a link inside, and
partitions, and replaces files in place and by rename, once with the old time of modification.
Up to 40f38c8, statistics were kept by the state of a link and not of its file, so that `count(*)` and `min` of such a table
stayed what they were, and filters could leave out rows.

Last, it replaces a file all the time by rename while a session queries its table, and each answer has to be that of one version.
It does so for a table of one file, and for the last of 301 files, which are all listed long before that one is opened.
Before the plan knew the state of its files, some mixed `count(*)` of one version with the `sum` of the other.
[limits.md](limits.md#files-that-change-while-a-query-reads-them) says what holds for files that change during a query.

`bench/shortened.py --shell PATH` cuts a file while a query reads it, with `blood_sql.map_files = false`: the query has to end with
an error, or with the right answer if it was done with the file.
With `--map` it counts how many processes end with a signal, as they may.
`memory.py --check --read` and `replaced.py --others 100` are for a shell that reads: it has no maps, and needs a descriptor for each
file.

## Damaged files and hostile statements

```sh
bench/damage.py --seed 1 --cases 2000               # parquet, encrypted, arrow, csv, json, avro and sql
bench/damage.py parquet --check --errors
bench/damage.py --replay FINDING.sql...
```

The script changes small valid files: cut off, bytes flipped, numbers replaced by extreme ones, wrong metadata.
Each has to end in an SQL error or a result within 10 seconds and 3 GB.
A trap, a signal, a hang or more memory is a finding, and its file is kept.
`sql` makes statements that are nested deeply, have very long lists, or are cut off.
A damaged recursive query can really have no end, such as `n + 1` that became `n * + 1`.
With `--check`, results that differ from those of the intact file are compared with pyarrow's, those of CSV, JSON
and Avro files with DataFusion's.
Most of what that lists is no error: a flipped bit in a value of a file without checksums cannot be noticed, and pyarrow
also refuses values that do not fit their type.
Three differences to DataFusion in CSV files are known and wanted.
All three are in the inference of the schema; with the columns declared, both read the same rows.
DataFusion infers from pieces of the file, and what follows the last line break is a piece of its own:

- It refuses a file that ends in an open quote if it comes to that place, and so do we.
  But it counts every `"` that has no `\` before it, so it also refuses files that are whole: with an odd number of quotes
  inside unquoted fields, as in `5" pipe`, or in comments, or with `"x\"` where `\` is no escape.
- It refuses a file whose last byte is a `\`; we read it.
- Dates and timestamps, or timestamps with different numbers of digits after the second, become text if they are in different pieces.
  So the same file can have another type for want of its last line break.
  We take the finest of the types, as DataFusion does within a piece.

For `encrypted`, any difference from the intact file is a finding, because the encryption protects every byte.
