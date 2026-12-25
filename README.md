# blood_sql

A SQL parser and vectorized query engine written in [Blood](https://github.com/anomalyco/blood).
It reads Parquet, Arrow IPC, CSV, JSON (one object per line) and Avro files, and returns Arrow record batches.
Use it as a library inside a Blood program, or through the shell `bsql`.

It is early work: interfaces change without notice, and there is no release yet.
SQL behaves as in [Apache DataFusion](https://github.com/apache/datafusion), error texts and `EXPLAIN` included.

## What works

DataFusion's own sqllogictest files are the acceptance test.
Of their records, without the sqlite corpus, this many pass (2026-12-24):

| Kind | Passed | Total |
|---|---|---|
| queries | 16,034 | 16,040 |
| statements | 14,522 | 14,539 |
| expected errors | 1,748 | 1,748 |
| `EXPLAIN` | 2,705 | 2,749 |

[docs/slt-results.md](docs/slt-results.md) has the history and the reasons for what fails.
165 of the expected errors only show that something failed, not that the message is right.
Most of the failing `EXPLAIN` records compare metrics.
All of the sqlite corpus passes: 5,778,446 records, and 2 more that it marks as not for DataFusion.
Those files use small tables. `bench/large.py` compares 261 queries on tables of up to 3 million rows with DataFusion, and
random queries are compared as well; see [docs/benchmarks.md](docs/benchmarks.md).

What to know before you use it:

- **No server, no transactions, no indexes.** `INSERT`, `UPDATE` and `DELETE` work on tables in memory; `INSERT` and
  `COPY` also write files.
- **Local files only**, no object stores.
- **Running out of memory ends the process.** `SET datafusion.runtime.memory_limit = '2G'` makes sorts, aggregations and
  joins write to disk or fail with an error instead, but does not count every allocation.
- **Statements can be very long, but not very deep.** 10,000 conditions joined by `OR` work. Parentheses, `CASE` and
  subqueries inside each other have the limits of DataFusion, and a plan may have 300 steps on top of each other, such as
  joins; more is an error unless you raise the limit. See [docs/limits.md](docs/limits.md).
- **Damaged files** give an error where the file shows the damage; Parquet page checksums are checked if there are any.
  A changed value in a file without checksums cannot be noticed.
- **Speed:** [pauldix.github.io/blood_sql](https://pauldix.github.io/blood_sql/) compares it with DataFusion, DuckDB and ClickHouse, query by query,
  and explains the design. [docs/benchmarks.md](docs/benchmarks.md) has the method.

## Build

You need Blood 0.0.21, which its installer puts into `~/.blood`, and Clang: `BLOOD_CC` names it, and 21.1.8 is the only version that
we use.
We work on Linux arm64; nobody has tried another platform.

```sh
blood build cli_main.main -o target/bsql          # optimized, takes minutes
blood build cli_main.main --dev -o target/bsql    # quick to rebuild, slow to run
```

## The shell

```sh
target/bsql "select count(*) from 'data/orders.parquet'"
target/bsql --format csv -f report.sql > report.csv
target/bsql                                       # asks for statements; end each with a semicolon
```

A table's name can be the path of a file or directory.
For options, declared columns or partitions, create the table:

```sql
create external table logs stored as csv location 'logs/' options ('format.delimiter' ';');
copy (select * from logs where status = 500) to 'errors.parquet';
```

`bsql --help` lists the options.

## The library

[examples/quickstart](examples/quickstart/quickstart.blood) is a complete program that a test runs.
In short:

```blood
let db = engine.Database.new()?
db.register_file("orders", "data/orders.parquet")?
db.register_batches("names", schema, batches)?
let result = db.sql("select n.name, count(*) from orders o join names n on o.id = n.id group by n.name")?
for b in result.batches { .. }                    // b.columns[0].value(row), or a col.Formatter
std.sys.Fs.write("result.arrow", result.arrow_ipc(false)?)?
```

A program that runs many large queries can be faster if the C library keeps freed memory, as `bsql` has it do:
see [docs/execution.md](docs/execution.md#memory-that-the-c-library-keeps).

Queries need a thread pool: `provide { std.tasks.PoolTasks } { .. }`.
To write encrypted Parquet files, call `db.sql_encrypting`, which also needs `std.sys.Random`.
Errors are `expr.SqlError`, with a variant for each kind, and print as text.

Blood gives fetched packages no access to files or threads by default, so your `package.blood` has to grant it:

```blood
Package {
    name: "app"
    entry: "app.main"
    toolchain: "0.0.21"
    deps: [
        Dep {
            name: "engine"
            source: .Git { url: "URL OF THIS REPOSITORY", branch: "main", path: "pkg/engine" }
            caps: [.Clock, .Fs, .Random, .Scheduler]
        }
        // `expr` for errors, `col` for columns: the same source with path "pkg/expr" and "pkg/col", without `caps`.
    ]
    grants: [
        Grant { via: ["engine", "exec"], caps: [.Fs, .Random, .Scheduler] }
        Grant { via: ["engine", "parquet_io"], caps: [.Random, .Scheduler] }
    ]
}
```

Then run `blood pkg lock`.

## Tests

```sh
blood test pkg/sqlparse/parse_tests.blood         # name files: a package also runs the tests of all that use it
blood test examples/quickstart/quickstart_tests.blood
scripts/fetch_reference.sh                        # DataFusion's test files, into ~/blood_sql_ref
scripts/slt.sh aggregate                          # the files whose names contain this; without a name, all
bench/setup.sh && bench/damage.py                 # damaged files and hostile SQL, see docs/benchmarks.md
```

## Where to read on

- [docs/architecture.md](docs/architecture.md): the packages and the way from SQL text to rows
- [docs/execution.md](docs/execution.md), [docs/col.md](docs/col.md), [docs/functions.md](docs/functions.md),
  [docs/aggregates.md](docs/aggregates.md), [docs/parquet.md](docs/parquet.md): the parts
- [docs/limits.md](docs/limits.md): how long and how deep statements can be
- [docs/table-sources.md](docs/table-sources.md): tables whose rows come from your program
- [docs/slt.md](docs/slt.md): the test runner
- [AGENTS.md](AGENTS.md) and [docs/blood-notes.md](docs/blood-notes.md): for working on blood_sql itself

## License

Apache License 2.0.
Parts are ported from DataFusion, sqlparser-rs and arrow-rs; see [NOTICE](NOTICE).
