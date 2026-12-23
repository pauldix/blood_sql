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
