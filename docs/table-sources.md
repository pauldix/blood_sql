# Tables from your program

A program that uses `blood_sql` can supply tables itself: rows from a buffer, a service or a storage format that the
engine does not know.
It says what the table is like, and gives the rows piece by piece when a query asks for them.
Built-in tables do not go through any of this.

Programs that use `engine.Database` call `db.session.register_source(..)` and
`db.session.sql_with_sources(mut db.registry, text)`.

## An example

A table `ticks` with one partition per sensor.
Each partition is ordered by time, and the source can leave out columns and stop early.

```blood
struct Sensors { schema: col.Schema, series: Vec<col.Batch> }

layer SensorRows(data: view Sensors): exec.TableSources {
    fn read(table: str, scan: u64, partition: u64, ask: phys.SourceScan, piece: u64) -> Option<col.Batch> fails { expr.SqlError } {
        if piece > 0 { return .None }
        let all: view col.Batch = data.series[partition]
        let n: u64 = std.num.min(ask.fetch ?? all.len, all.len)
        let columns: Vec<col.Column> = match ask.projection {
            .Some(some) => [all.columns[i].slice(0, n) for i in some]
            .None => [c.slice(0, n) for c in all.columns]
        }
        .Some(col.Batch.new(columns, n))
    }
}

fn first_ticks(mut s: engine.Session, mut registry: expr.Registry, data: Sensors) -> engine.QueryResult
    needs { std.tasks.Tasks, std.sys.Fs, std.sys.Clock } fails { expr.SqlError } {
    let by_time = phys.SortKey { expr: phys.PhysExpr.col(data.schema, 0), options: phys.SortOptions { descending: false, nulls_first: false } }
    s.register_source(expr.TableRef.bare("ticks"), phys.SourceTable {
        name: "SensorScan", schema: data.schema.clone(), partitions: data.series.len(), projects: true, limit: .Exact, orderings: [[by_time]]
    })?
    provide { SensorRows(data) } { s.sql_with_sources(mut registry, "SELECT time FROM ticks ORDER BY time LIMIT 5")? }
}
```

The test "a program supplies a table" in `pkg/engine/sources_tests.blood` runs this example.
Statements about such tables go through `sql_with_sources`, `EXPLAIN` too: it needs the layer.
`sql` is for sessions without them, and fails with "no table source is provided" when such a table is read.

`EXPLAIN` shows the name that the table gives itself, and what the plan hands over to it:

```text
SortPreservingMergeExec: [time@0 ASC NULLS LAST], fetch=5
  SensorScan: projection=[time], fetch=5
```

## What a table declares

`phys.SourceTable` has the name, the schema and the number of partitions, and these if you know them:

| Field | Meaning | If you leave it out |
|---|---|---|
| `statistics` | rows, and bounds of the columns; `Exact` values can answer a query without reading | the planner guesses |
| `orderings` | orders that the rows of every partition have | the engine sorts |
| `partitioning` | how the rows are divided over the partitions | the engine divides them again for joins and groups |
| `infinite` | the rows never end | the table is finite |
| `projects` | the source can give only some of the columns | it always gives all |
| `limit` | the source can stop after some rows of each partition | the engine stops |
| `orders` | orders that the source can give its rows in when asked | the engine sorts |

Conditions are the second operation of the service, because a session cannot hold functions.
`filter` gives a function that gets one condition and says whether the source can apply it.
Conditions name columns by their position in the table's schema.
The layer has to get the function from an ordinary function, because Blood 0.0.21 takes `.Some(f)` in a layer for a
closure and refuses it:

```blood
priv fn sensor_filter() -> Option<fn(phys.PhysExpr) -> phys.Answer> { .Some(knows_condition) }

layer SensorRows(data: view Sensors): exec.TableSources {
    fn read(..) -> .. { .. }
    fn filter(table: str) -> Option<fn(phys.PhysExpr) -> phys.Answer> { sensor_filter() }
}
```

`limit` and the function answer `No`, `Inexact` or `Exact`.
After `Exact` the engine does not check again.
After `Inexact` the source may use what it is told to read less, and the engine applies it once more.

**What you declare has to be true.**
The engine checks the number, types and lengths of the columns, nulls in columns that are not nullable, and that a
source with an exact limit gives no more rows than were asked for.
It does not check orders, statistics or conditions, because that would cost as much as doing the work.
A wrong one gives wrong results.

## What a source gives

`read` gets the whole name of the table (`catalog.schema.table`), a partition, what the scan asks for, and the number
of the piece: 0, 1, 2 and so on until the answer is `.None`.
Pieces of a partition come in order.
`scan` tells apart the places in a query that read the same table, which can ask for different rows.

`phys.SourceScan` holds the columns, the conditions, the order and the limit, only as far as the source said that it
can apply them.
Apply them in this sequence: conditions, order, limit, columns.

## Limits

- The engine collects the pieces before the rest of the query runs.
  All pieces of a query together must fit into `datafusion.runtime.memory_limit`, if it is set.
- An infinite source needs a limit that reaches it.
  A query that wants all of its rows is an error.
- Conditions that only become known while a query runs, such as the keys of the other side of a join, are not handed
  over.
- Tables from sources cannot be written to.
- A source supplies tables, not plan nodes with inputs of their own.
