# Architecture

blood_sql is a SQL parser and vectorized query engine in Blood.
It reads Parquet, Arrow, CSV, JSON and Avro, and returns Arrow record batches.
Its SQL behaviour follows Apache DataFusion, because DataFusion's sqllogictest suite is our acceptance test.
Its API does not.

## Pipeline

    SQL text -> tokens -> AST -> LogicalPlan -> optimized LogicalPlan -> PhysicalPlan -> pipelines -> batches

`EXPLAIN` tests compare plan text, so logical plan nodes, optimizer rules, physical operator names and
their one-line displays mirror DataFusion's. The physical plan is a real plan: the executor lowers that
same tree into pipelines. Exchange-style nodes (`RepartitionExec`, `CoalescePartitionsExec`) are in the plan because
the tests compare its text; the executor skips them, since it divides the work among threads itself.

## Packages (workspace members under `pkg/`)

| Package | Namespace | Holds | Depends on |
|---|---|---|---|
| `col` | `col` | `DataType`, `Field`, `Schema`, `Column`, `Batch`, `Scalar`, bitmaps, `I128`/`I256`, builders, value formatting, basic kernels (take, filter, concat, slice, hash, compare) | `cal` |
| `cal` | `cal` | calendar dates, time zones (table embedded), reading and writing of dates, times, timestamps and intervals as arrow-rs and chrono do it | std |
| `sqlparse` | `sqlparse` | lexer, AST, parser, dialects, AST to SQL text | std |
| `expr` | `expr` | logical `Expr`, `LogicalPlan`, `SqlError`, function signatures, coercion rules, display | `col`, `sqlparse` |
| `func` | `func` | scalar, aggregate, window and table functions; cast and arithmetic kernels | `col`, `expr` |
| `plan` | `plan` | AST to LogicalPlan | `expr`, `func` |
| `opt` | `opt` | analyzer and logical optimizer: LogicalPlan to LogicalPlan, one file per rule | `expr`, `func` |
| `phys` | `phys` | PhysicalPlan, physical planner and rules, display | `plan` |
| `exec` | `exec` | pipelines, operators, sorts, joins, aggregation, windows | `phys`, `func` |
| `parquet_io`, `ipc_io`, `text_io` | same | Parquet, Arrow IPC, CSV/JSON readers and writers | `col` |
| `avro_io` | same | Avro reader | `col`, `text_io` |
| `plan_text` | same | Plans written as text, for tests | `expr`, `col` |
| `opt_tool` | same | Runs optimizer rules on plans from DataFusion's tests and compares the results | `opt`, `plan_text` |
| `text_tool` | `text_tool.main` | command line tool to check and measure `text_io`, `ipc_io` and `avro_io` | these |
| `engine` | `engine` | session, catalog, config, DDL/DML, COPY, information_schema | all above |
| `slt` | `slt` | sqllogictest runner | `engine` |
| `cli` | `cli_main` | command line shell | `engine` |

## Columns

Blood has no implicit sharing: every buffer has one owner. The design uses that instead of fighting it.

- A `Column` is `{ data_type, len, nulls: Option<Bits>, data: ColumnData }`.
  `ColumnData` is an enum over *physical* layouts (typed `Vec<i64>` and so on), not Arrow logical types:
  Utf8, LargeUtf8 and Utf8View share one string layout; List, LargeList and ListView share one list
  layout; dates, times and timestamps use their integer layout. The logical type is only a tag, so a
  kernel is written once per physical layout. Arrow layouts are produced at the output boundary.
- `Bits` is a bitmap in `Vec<u64>` words. `nulls: .None` means no nulls, and kernels must have a fast path for it.
- `Datum` is a `Scalar` or a `Column`. Kernels take `Datum` so a constant is never expanded.
- Hot loops read `[T]` slices and write `mut [T]` slices sized up front.
  Writing through a slice autovectorizes; `push` in a loop does not (measured: 235 ns against 1355 ns
  for adding 2048 `i64`).
- Tables and join build sides are owned once and borrowed by worker threads inside a task scope.
- An expression that is only a column reference must not copy the column: evaluation returns a
  borrow or an index into the batch.

## Execution

Morsel-driven: a pipeline is a source, a chain of streaming operators and a sink. Workers take morsels
from the source and push batches through the chain; each has its own local state, merged at the sink.
Operators are enum variants, not closures. Output keeps morsel order wherever SQL or a test can observe it.
Default batch size is 8192 rows.

Decimals of up to 38 digits are stored in 128 bits, wider ones in 256. When both sides have at most 18 digits, common
operations compute in `i64`.

## Errors

`SqlError` carries DataFusion's error category and message, since `query error` tests match the text.

## Tests

`slt` runs DataFusion's `.slt` files from a checkout pinned in `scripts/fetch_reference.sh`.
It reports pass counts for four kinds of record: statements, queries, expected errors, and `EXPLAIN`.
Do not special-case a test: no test names, file names or expected output in engine code.

The optimizer's rules are compared with DataFusion's one by one.
`pkg/opt_tool/cases.txt` has the plans that DataFusion's unit tests give to each rule, and the results with their
schemas; `blood test pkg/opt_tool` runs them all.
To work on a rule, build the tool and let it show the differences:

    scripts/heavy.sh blood build opt_tool.main --dev -o target/opt_tool
    target/opt_tool pkg/opt_tool/cases.txt push_down_limit -v

`tools/plan-dump/run.sh` makes the file from DataFusion's sources.
The same patched sources write the plans around every rule while any SQL runs, when `RULE_DUMP` names a file.
