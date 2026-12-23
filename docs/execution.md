# Physical plans and execution

## For the engine: running a query

    let tables = phys.Tables { items: [..] }          // one phys.TableInfo per table in the logical plan
    let plan = phys.plan(logical, phys.PlanContext { registry, config, options, tables })?
    let batches = exec.collect(plan, exec.ExecContext { registry, config, options, tables: [..] })?
    // the columns are plan.schema

- `phys.TableInfo` (`pkg/phys/source.blood`) is plain data: schema, statistics, known orders, constraints, and
  what sort of table it is. `Memory` lists the rows and bytes of each batch, `Files` lists the files (already
  listed, with partition values and, if collected, statistics), `Function` has the constant arguments.
  `id` is `expr.TableSource.id`.
- `exec.ExecContext.tables` lends the rows of the tables in memory, by the same id.
  `information_schema` and other tables that the engine makes up are `Streaming`: build a `MemTable` for them.
- Files are opened by `FilePart.path` when the scan runs.
- `phys.PhysOptions` has the `datafusion.execution`, `optimizer`, `explain` and `runtime` options that
  `expr.PlanConfig` does not.
- `INSERT`, `COPY`: the plan is a `DataSink` over the query. Run `collect` on its input, then write.
  `MemDelete` and `MemUpdate` have the predicates and assignments; `exec.eval` evaluates them.
- `collect` needs `std.tasks.Tasks` and `std.sys.Fs`: provide `std.tasks.PoolTasks`.

## Plan types

`phys.PhysExpr` and `phys.PhysicalPlan` have the shape of `expr.Expr` and `expr.LogicalPlan`: a kind or node plus
a flat list of children. The comments on the variants of `PhysNode` say what the inputs are and which columns come
out.

## Which plan nodes run

The contract between `phys` and `exec`. Keep it current: ask before planning a node that is not listed as running.

| Node | State |
|---|---|
| `Scan` of `Memory` and `Values`, `Projection`, `Filter`, `Sort` (also with `fetch`), `GlobalLimit`, `Aggregate` with modes `Single`, `Partial` and `Final`, `PlaceholderRow`, `CrossJoin`, `Union`, `RecursiveQuery`, `WorkTable` | runs, tested |
| `HashJoin`, `NestedLoopJoin`, `SortMergeJoin` | run; tested for all join types but mark joins; `null_aware` tested for `HashJoin` with one key |
| `Aggregate` with grouping sets, `Empty`, `Scan` of `Streaming`, `CoalescePartitions`, `SortPreservingMerge`, `Repartition`, `LocalLimit`, `OutputRequirement`, `Buffer`, `Cooperative`, `PartialSort`, `SymmetricHashJoin`, `PiecewiseMergeJoin`, `Interleave`, `Unnest`, `MaterializedCte`, `MaterializedCteScan`, `ScalarSubquery`, `AsyncFunc`, `Explain`, `WindowAgg`, `BoundedWindowAgg` | written, no test yet |
| `Scan` of `Function` | integers only, no test yet |
| `Scan` of `Files`, `PartitionedTopK`, `AsOfJoin` | not implemented |
| `DataSink`, `MemDelete`, `MemUpdate`, `Analyze` | the engine's |

Things that a planner should know:

- The executor has one ordered stream of rows and divides the work itself. Partition counts in a plan change
  what `EXPLAIN` shows, not how it runs.
- A `Final` aggregation above a `Partial` one, with only exchanges or sorts between them, runs as one.
- `Aggregate.limit`, `dynamic_filter` and `DynamicFilter` expressions are ignored: a limit must still be above.
- Workers cannot read the registry, whose function pointers are not `Shareable`. What evaluation needs is in the
  expression: `PhysKind.ScalarFn.code`.
