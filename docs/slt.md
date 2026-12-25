# The sqllogictest runner

`pkg/slt` runs DataFusion's test files (`datafusion/sqllogictest/test_files`, and with `--sqlite`
the sqlite corpus of `datafusion-testing`) and says for every record whether it passed.
It is a port of DataFusion's own runner and of version 0.29.1 of the `sqllogictest` crate.

## Running it

```
scripts/slt.sh                               # everything except the sqlite corpus
scripts/slt.sh aggregate array/              # files whose path contains one of these
scripts/slt.sh cte.slt:123 --show            # one query, with SQL, expected and actual result
scripts/slt.sh --save before                 # keep the results as `before`
scripts/slt.sh --compare before              # list what newly fails and newly passes since then
scripts/slt.sh --release                     # optimized: a build of minutes, for measuring time
```

`--engine`, `--jobs` (default 4), `--timeout` (seconds for each file, default 120), `--sqlite`,
`--no-tpch`, `--quiet`, `--list` and the rest are in `slt --help`.
`--set NAME=VALUE` sets an option before each file, such as `--set blood_sql.map_files=false`, with which files are read and not
mapped.
The exit status is 0 if every record passed, or with `--compare` if none newly fails.

A line filter leaves out other *queries*; statements still run, since they set up tables.
Records left out are `skipped`.

`--compare` looks only at files the new run covered, so a filtered run can be held against a full
one. A record that used to pass and is now failed, skipped or gone counts as newly failing.

### The sqlite corpus

`--sqlite` adds the files below `datafusion-testing/data/sqlite` to the others: 595 files with 5,778,448 records.
A filter that starts with `sqlite/` selects only from them.
Use an optimized build and run the corpus in parts, each saved under its own name:

```
scripts/slt.sh --release --sqlite --quiet --jobs 4 --timeout 900 --save sqlite-aggregates sqlite/random/aggregates
scripts/slt.sh --release --sqlite --quiet --jobs 4 --timeout 900 --save sqlite-expr sqlite/random/expr sqlite/random/groupby
scripts/slt.sh --release --sqlite --quiet --jobs 4 --timeout 900 --save sqlite-select sqlite/random/select
scripts/slt.sh --release --sqlite --quiet --jobs 4 --timeout 900 --save sqlite-index sqlite/index
scripts/slt.sh --release --sqlite --quiet --jobs 4 --timeout 900 --save sqlite-selects sqlite/select
```

The parts took between 7 and 47 minutes on a busy machine; `docs/slt-results.md` has the numbers.
The slowest index file needed 118 seconds, so the default limit of 120 seconds for each file is too close.
Results are written when a run ends, so a run that is stopped leaves none.

For a quick look, take one file of each directory below `sqlite/index` and `sqlite/random`, and `sqlite/select1.slt`.
The files of one directory are much alike, so failures come in groups.
A line filter saves less time than elsewhere, because all `INSERT`s of the file still run.

The index files fill tables with one `INSERT` for each row, so a table has as many batches as rows.
Builds before 9e5bf1e gave each of these batches to the thread pool; with them, set `BLOOD_THREADS=1`.

### Results

One TSV line per record in `target/slt/last.tsv`, or `target/slt/NAME.tsv` with `--save NAME`.
Tabs, line breaks and backslashes in a cell are written `\t`, `\n`, `\r`, `\\`.

| Column | Content |
|---|---|
| `file` | path below `test_files`, or below `datafusion-testing/data` |
| `config` | the `configMatrix` combination, `KEY=VALUE, ...`; empty without one |
| `line` | line of the record's header |
| `source` | for an included record, `PART < FILE:LINE` of the `include` |
| `kind` | `statement`, `query`, `error` (any record that expects an error), `explain`, `file` |
| `status` | `pass`, `fail`, `skipped` |
| `ms` | time taken |
| `reason` | why it did not pass; `loose` for a pass that shows nothing (see below) |
| `detail` | the first difference, the error, or the end of the log after a crash |

A record that did not run is never counted as passed:

- No process starts while less than `BLOOD_SQL_MIN_MB` (default 5000) of memory is available. The runner lets those
  that run end, waits, and goes on. After 10 minutes it gives up with status 75 and writes no results. The build goes
  through `scripts/heavy.sh`, so do not wrap `scripts/slt.sh` in it.
- Each file runs in its own process, once per `configMatrix` combination. The process first lists
  its records, then writes a line for each result, so a crash loses nothing. The record it was
  working on fails with reason `crash` or `timeout` and those after it fail as `not run`.
- `skipped` means the file says so (`skipif`, `onlyif`, `halt`) or a line filter does.
- A `file` row is a failure of the file as a whole: it does not parse, a matrix setting is refused,
  a setting is left changed, or the process died after its last record. It exists only when
  that happened.
- A pass is `loose` if the record would also pass with `--engine stub`, whose only answer is an error:
  its pattern accepts any error. Such records have their own column and are in no other number of the
  summary, but `--compare` still reports one that stops passing.
- `passed%` is of all records except the loose ones, including skipped ones, rounded down.

### Working tree

Files refer to data by paths relative to `datafusion/sqllogictest`, and write below
`test_files/scratch*`. Each process gets its own directory in `target/slt/work`, made of links to
the checkout, with an empty `test_files/scratch/STEM`. Nothing is written into the checkout, and
several runs do not disturb each other.

The `tpch` files need TPC-H data at scale factor 0.1 as `.tbl` files in `test_files/tpch/data`;
`tpchgen-cli --scale-factor 0.1 --format tbl --output-dir DIR` makes them.

## Plugging in an engine

The default engine is `blood`: package `engine`, through `pkg/slt/blood_engine.blood`.
`pkg/slt/test_context.blood` sets up the session of each file, and `pkg/slt/cells.blood` turns
columns into cells. `--engine stub` refuses every text.

`Engine` in `pkg/slt/engine.blood` has two operations: run a SQL text, and list all settings.
A layer that implements it is one session. `run_child` in `pkg/slt/main.blood` provides it; it knows
the file's path below `test_files` (`o.rel`), which decides what has to be registered (see below).

- Errors are the text of DataFusion's error display without the leading `DataFusion error: `, for
  example `Error during planning: ...` or `Arrow error: Divide by zero error`.
- A text with no result (DDL, `SET`) returns no columns and no rows.
- `INSERT` and `COPY` return one row with a `count` column, as in DataFusion.

Column types, one letter each:

| Letter | Types |
|---|---|
| `B` | Boolean |
| `I` | all integers |
| `R` | floats and decimals |
| `T` | Utf8, LargeUtf8, Utf8View, and dictionaries of those |
| `D` | Date32, Date64, Time32, Time64 |
| `P` | Timestamp |
| `?` | everything else, also dictionaries of other types |

Cells:

- NULL is `NULL`, an empty string is `(empty)`, a NUL character in a string is `\0`.
- Floats: `f64_cell` and `f32_cell` round the shortest decimal half to even at 12 places (15 in
  files below `spark/`), without exponent or trailing zeros; `NaN`, `Infinity`, `-Infinity`.
- Decimals keep all digits of their scale.
- A dictionary shows its value. Everything else is what Arrow's `ArrayFormatter` prints with
  DataFusion's default format options, where a NULL inside a nested value is `NULL`.

The runner itself splits a last cell with several lines into numbered lines (`01)`, `02)--`) and
replaces the working directory in paths by `WORKSPACE_ROOT`.

## How records are compared

- `query`: first the column types must match exactly, in number and letter. Then each row's cells,
  joined by one space and without trailing blanks, must equal the expected line. A `<slt:ignore>`
  in the expected text matches anything. In the sqlite corpus cells are trimmed on both sides, and
  the marker has no meaning.
- `rowsort` and `valuesort` sort the actual rows as text; the expected ones are not touched.
- Above `hash-threshold` values, the result is `N values hashing to MD5`.
- `statement ok` accepts rows. `statement count N` compares the number of rows.
- An error pattern on the header line is a regular expression that may match anywhere in
  `DataFusion error: ...`. An error below `----` must be equal, apart from blanks at the ends.
- `# configMatrix: KEY=V1,V2` runs the whole file once per value, and once per combination if there
  are several such lines, each starting with `SET KEY = 'V1'`.
- When every record passed, the settings must be as they were at the start.

## What the session of each file contains

Every file starts with a new session with these settings, from `src/test_context.rs`:

- `datafusion.execution.target_partitions` = 4, and
  `datafusion.execution.parquet.created_by` = `datafusion`; everything else has its default.
- No memory limit.
- Functions `counted_volatile(x)` (volatile) and `counted_immutable(x)` (immutable), which return
  their argument and count the rows they evaluate; `evaluations()` (volatile, Int64) returns the
  count since its last call and resets it.

Some files need more:

| File | Registered |
|---|---|
| `aggregate.slt` | table `approx_distinct_union_test(g Int32, u dense union {0: i Int32, 1: s Utf8})` |
| `arrow_field.slt`, `metadata.slt` | tables `table_with_metadata`, `larger_table`, `smaller_table`, with field and schema metadata |
| `async_udf.slt` | async function `async_abs` |
| `avro.slt` | table `alltypes_plain_multi_files`, two copies of `avro/alltypes_plain.avro`; the file runs only with the Avro feature |
| `cte.slt` | schema `strict_schema` with table `orders(order_id Int32 not null)` holding 1, 2; looking up any other table in it panics, which proves that CTE names are not looked up |
| `dictionary_struct.slt` | tables `dict_struct_table(dict_struct, plain_struct)` and `dict_struct_nullable(ds)`, 5 rows each, dictionaries of structs |
| `dynamic_file.slt` | file names as table names: `SELECT * FROM 'file.csv'` |
| `information_schema_columns.slt` | table `my_catalog.my_schema.table_with_many_types`, see below |
| `information_schema_table_types.slt` | table `datafusion.public.temp` of type `LOCAL TEMPORARY` |
| `joins.slt` | `table_with_many_types`; function `example(f64, f64) -> f64`, the sum; table `test_partition_table` |
| `map.slt` | empty table `table_with_map(int_field Int64, map_field Map(Int64, Int64))` |
| `parquet_missing_bounds.slt` | Parquet table `missing_bounds` |
| `range_partitioning.slt` | the range partitioned tables below |
| `range_sorted_time_bin_agg.slt` | `range_sorted_time_bin`, `range_sorted_day_bin` |
| `sort_pushdown.slt` | tables with their own plan nodes, see below |
| `sql_extension_types.slt` | a type planner with Arrow's canonical extension types |
| `statistics_registry.slt` | a statistics provider that estimates a hash join as left rows times right rows, inexact |
| `union_function.slt` | table `union_table(union_column)`, a sparse union {3: int Int32, 1: string Utf8} with type ids 3, 1, 3, 3, 1, 3 |

The source is in `src/test_context.rs` and `src/test_context/` of the checkout; the tables here
leave out values that only the source should define.

`table_with_many_types`, one row (`!` is NOT NULL): `int32_col` Int32! 1, `float64_col` Float64 1.0,
`utf8_col` Utf8 `foo`, `large_utf8_col` LargeUtf8! `bar`, `binary_col` Binary! `foo`,
`large_binary_col` LargeBinary! `foo`, `timestamp_nanos` Timestamp(ns)! 123.

`test_partition_table`: a directory of CSV files with `c1` UInt32, `c2` UInt64, `c3` Boolean, all
NOT NULL; rows `0, i, i % 2 == 0` for i from 0 to 10.

`missing_bounds`: a required binary UTF-8 column `a`. Row group 1 holds `a`, `b` and has column
statistics; row group 2 holds two values of 8192 times `z` and has none.

### `sort_pushdown.slt`

`custom_negated_projection`, `custom_reordered_projection`, `custom_filtered_input`,
`custom_ordered_limit`, `custom_projected_limit` and `custom_offset_limit` wrap built-in plans in a
node shown as `Custom` and the wrapped node's text.
`exact_sort_source` and `exact_sort_fetch_source` have columns `group_id`, `value` (Int32) and four
partitions; partition i holds (0, i), (0, i+4), (1, i+8), (1, i+12). They are shown as
`ExactSortSource` and, for the second, `ExactSortSource: fetch=N`.

The two sources are table sources (`docs/table-sources.md`).
`blood_sql` has no plan nodes from outside the engine, and a table source supplies rows, not a node around a plan.
So `pkg/slt/sort_tables.blood` registers the `custom_*` tables as views with the same rows: the queries are tested, and
the 6 `EXPLAIN` records that name nodes such as `CustomFilterExec` fail.

### `statistics_registry.slt`

DataFusion's runner registers a `StatisticsRegistry` with a provider that is written in Rust: it takes the
product of the rows of both inputs as its estimate for a hash join.
`blood_sql` cannot be given such a provider, so the `EXPLAIN` records in lines 82, 105 and 125 fail.

### `range_partitioning.slt`

Columns `range_key`, `non_range_key`, `value`, all Int32 NOT NULL. Tables are directories of Parquet
files `part-I.parquet`, one per partition, in `test_files/scratch_range_partitioning/TABLE`, and
declare range partitioning ascending, nulls first. A row below is (range_key, non_range_key, value).

| Table | Split points | Partitions |
|---|---|---|
| `range_partitioned` | 10, 20, 30 | (1,1,10) (5,2,50) / (10,1,100) (15,2,150) / (20,1,200) (25,2,250) / (30,1,300) (35,2,350) |
| `range_partitioned_shifted` | 15, 20, 30 | (1,1,10) (5,2,50) (10,1,100) / (15,2,150) / (20,1,200) (25,2,250) / (30,1,300) (35,2,350) |
| `range_partitioned_narrow` | 10, 20 | (1,1,10) (5,2,50) / (10,1,100) (15,2,150) / the other four |
| `range_partitioned_sparse` | 10, 20, 30 | (5,2,50) (8,3,80) / (10,1,100) / (20,1,200) / (30,1,300) (40,4,400) |
| `range_partitioned_composite` | on (range_key, non_range_key): (10,1), (20,1), (30,1) | (1,1,10) (10,0,90) / (10,1,100) (10,1,101) (20,0,190) / (20,1,200) (30,0,290) / (30,1,300) (35,2,350) |

`unbounded_range_like` and `unbounded_range_like_shifted` are unbounded streams with the rows and
split points of the first two. `sampled_range_partitioned` is a bounded stream with three partitions,
(1,1,10) (10,1,100) / (20,1,200) (30,1,300) / (40,1,400) (50,1,500), and samples 10, 20, 30, 40, 50.

### `range_sorted_time_bin_agg.slt`

Also Parquet directories in `scratch_range_partitioning`; all columns NOT NULL. Times are on
2024-01-01 unless a date is given.

- `range_sorted_time_bin`: `key`, `col1` to `col4` Utf8, `timestamp` Timestamp(ns), `value` Int64;
  split at 01:00:00, sorted by `key, timestamp`. `col1`, `col2`, `col3` are always x, y, z.
  Partition 0, as key col4 time value: k1 a 00:00:10 1, k1 a 00:00:40 2, k1 b 00:01:10 99,
  k2 a 00:30:00 3, k2 a 00:30:30 4.
  Partition 1: k1 a 01:00:10 10, k1 a 01:00:40 20, k2 a 01:30:00 30, k2 a 01:45:00 5.
- `range_sorted_day_bin`: `timestamp`, `value`; split at 2024-01-02, sorted by `timestamp`.
  Partition 0: 23:00 1, 23:30 2. Partition 1: 2024-01-02 00:00 10, 00:30 20.

## How the runner is checked

- `scripts/slt_selftest.sh` runs the files in `pkg/slt/testdata` with an engine whose SQL says what
  to return (`pkg/slt/scripted.blood`). A comment above each record says how it must end: right
  answers, wrong values, types, order, row counts and errors, a crash, a hang, a changed setting.
  It also checks totals, `--compare` and line filters.
- `scripts/slt_oracle.sh` holds the runner against the Rust crate (`tools/slt-oracle`): the parsed
  records of every test file including the sqlite corpus, the verdicts on the hand-made files,
  300,000 floats as cells, and the error patterns matched against each other.
- `pkg/slt/slt_tests.blood` has unit tests.

Differences from the Rust runner that remain: records after `halt` are listed as skipped instead of
being left out, and `include ./x` shows as `x` in paths.
