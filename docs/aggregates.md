# Aggregates and window functions at run time

Package `func` evaluates both. The definitions (names, signatures, result types, state columns) are in the
registry, as for scalar functions; this page is about computing. Status is at the end.

## Accumulators

`func.Accumulator` (`pkg/func/accumulator.blood`) holds the state of **one aggregate call for all groups**,
in flat typed vectors indexed by group id. The executor owns the hash table that turns group keys into ids
`0, 1, 2, ..`; an accumulator never sees keys.

```blood
let a = func.Accumulator.new(func.AggSpec {
    code: d.code                          // expr.AggregateDef.code
    name: call_name                       // AggExpr.name: used in error messages
    arg_fields, return_field              // as planned
    distinct, ignore_nulls
    order_fields, order                   // the ORDER BY inside the call
    constants                             // arguments that are constants, for functions with parameters
})?
for each batch {
    a.update(func.AggInput { args, to: rows, groups: .Ids(ids), filter }, n_groups)?
}
a.seal()?
let result = a.evaluate(0, a.len())?
```

| Call | Does |
|---|---|
| `update(input, n_groups)` | Adds rows `from..to` of the argument columns. `n_groups` is the number of groups after this batch. |
| `merge(states, groups, n_groups)` | Adds partial results: the columns that `state` made, one row per group of the other side, and the group here that each belongs to. |
| `resize(n_groups)` | Makes groups that have no rows. |
| `seal()` | Does work that needs all rows (sorting, `DISTINCT`). Required before `evaluate` and `state`. Updating may go on after it. |
| `evaluate(from, to)` | Results of groups `from..to`. Reads only: call it for ranges of 8192 groups, from several threads if you like. |
| `state(from, to)` | The partial results of those groups, one column per field of `AggregateDef.state_fields`. Reads only. |
| `drop_first(n)` | Forgets groups `0..n` and renumbers the rest, for input sorted by a group key. |
| `clear()` | Forgets all groups. |
| `retract(input)` | Takes rows out again. Only if `can_retract()`. Window evaluation uses it; the executor need not. |
| `size()` | About how many bytes are in use, collected values included. Cheap enough to ask after every batch. |

Rules for `update`:

- `args` are the function's arguments, then the `ORDER BY` keys. Constants may be scalars; they cost
  nothing for `count(1)`.
- **Without `GROUP BY` pass `.One`**, with `n_groups` 1. It has its own loops, several times as fast as ids
  that are all 0. If there may be no input at all, call `resize(1)` so that there is a row to evaluate.
- With `.Ids(ids)`, `ids[i]` is the group of row `i` of the argument columns, also when `from` is not 0.
- Every group that is new in a batch must have a row in that batch, even if the filter drops the row. That
  is what a hash table gives. It lets accumulators skip "has this group had a value" while no nulls appear.
- `filter` is a bitmap with 1 for the rows to use: `column.true_rows()` of the boolean column.
- `count(*)` arrives as `count(1)`. `args` may also be empty.
- `avg` also accepts `Int32`, `Int64` and `UInt64` columns although the plan casts them to `Float64`. The
  lowering may therefore skip a cast from one of those to `Float64` that is the whole argument.

Partial and final plans: the partial side calls `update`, `seal`, `state`; the final side `merge`, `seal`,
`evaluate`. For per-thread states do the same without materializing batches: keep one accumulator per thread,
then for each other thread's `a` call `main.merge(a.state(from, to), .Ids(map[from..to]), n)`, where `map`
gives the group in `main` of each group of `a`.

`DISTINCT`, `ORDER BY` inside the call and `IGNORE NULLS` are the accumulator's business. The executor only
passes the flags and the extra key columns:

- `distinct`: rows are deduplicated per group, and the state column is a list of the distinct values.
- `order`: the accumulator keeps the rows and sorts them per group in `seal`.
- `first_value` and `last_value` keep only the best row per group. With `source_ordered`, `last_value` takes the last
  of the rows with equal keys, as DataFusion does when the input is already sorted.
- `reversed`: the planner turned the call around; `order` is the order of the rows, and the result is that of the call
  as written.
- `order_is_arg`: false if the first sort key is not the first argument, which `array_agg` and `string_agg` refuse
  together with `DISTINCT`.
- `corr`, `covar_*` and `regr_*` refuse `DISTINCT` here, as in DataFusion, where an optimizer rule turns a query
  whose only distinct arguments are the same into two aggregations. `AggregateDef` says so with
  `DistinctHandling.Unsupported`.

The estimates of `approx_percentile_cont` and `approx_median` change a little when a digest is merged, even into an
empty one, and with the way in which rows are divided into batches and partitions.
`AggSpec.depends_on_split` tells for which calls that is so; `approx_top_k` is the third.
For them the executor divides the input of a partial aggregation into `target_partitions` parts, a morsel to each in
turn, and a single aggregation runs in one part, so that the result does not depend on which worker is free first.

## Inside

`Accumulator` has an enum, `AggState`, with one variant per state layout. Each call matches on it once and
then runs a loop over slices. Blood cannot change an enum's payload in place, so `update` moves the variant
out, updates it and moves it back, which costs a few hundred bytes of copying per batch.

- `agg_ops.blood`: the loops (`agg_fold_one`, `agg_fold_ids`, `agg_sum_f64`), written once for all types and
  operations. The operation is a constant argument of an `@inline(always)` function.
- `agg_state.blood`: `AggMask` joins nulls and filter into one bitmap, and is `All` when every row counts;
  `AggSeen` knows which groups have a value; `AggPrim` is one value per group; `AggSumCount` keeps a sum and
  its count side by side, so that a group costs one cache miss.
- `min` and `max` of floats keep integers that order as `total_cmp` does.
- `agg_moments.blood`: variance, covariance, correlation and regression, one struct of sums per group.
- `agg_pick.blood`: one row per group, for `first_value`, `last_value`, `any_value`, and `min` and `max` of
  nested types. Picked rows are copied together now and then, so that old batches can be dropped.
- `agg_buffer.blood`: all rows, for `array_agg`, `string_agg`, `nth_value`, `median` and `percentile_cont`.
  Batches are kept as columns, and `seal` makes one permutation of rows for all groups.
- `agg_set.blood`: the hash set of (group, value) behind `DISTINCT`. `sum(DISTINCT x)` and the like feed new
  values to the plain function in `seal`.
- `agg_hll.blood`, `agg_digest.blood`, `agg_topk.blood`: the approximate functions. They give DataFusion's
  estimates, because they use its hash (`agg_sketch_hash.blood`) and its algorithms. The estimates of the
  t-digests also depend on how rows are cut into batches: 8192 rows, as there.

## Window functions

`pkg/func/window_eval.blood`. Evaluation is over a **whole sorted input at once**, with any number of
partitions, so that many small partitions cost no more than one large one.

```blood
// Once per distinct (PARTITION BY, ORDER BY): where partitions and peer groups begin.
let layout = func.WindowLayout.new(partition_columns, order_columns, order_options, rows)
// Per call: one column with `rows` rows, in input order.
let c = func.eval_window(func.WindowSpec {
    call: .Function { code: d.code }        // or .Aggregate(AggSpec), as for accumulators
    name, return_field, ignore_nulls
    frame                                   // expr.WindowFrame
}, layout, func.WindowInput { args, filter })?
```

- The input must be sorted by `PARTITION BY`, then `ORDER BY`, and be one batch. To work in parallel, or to
  bound memory, cut the input between partitions and call it for each piece.
- `args` are the function's arguments; constants (`lag(x, 2, 0)`, `ntile(4)`, `nth_value(x, 3)`) as scalars.
- Ranking functions ignore the frame. `first_value`, `last_value`, `nth_value` and aggregates use it.
- Aggregates over a frame that only grows are running aggregates. When its start moves too, `sum`, `count`,
  `avg`, variance and the like take rows out again, and `min` and `max` keep a queue of candidates.
- `array_agg`, `median`, `percentile_cont`, `bit_xor` and `DISTINCT` calls write out the rows of each frame and
  aggregate them as one group per frame, about 200,000 rows at a time. Over a frame that only grows, `DISTINCT`
  is a filter instead: only the first row of a value in its partition counts.
- Functions that DataFusion cannot evaluate over a sliding frame fail with its message.

## Status

Every aggregate and window function of DataFusion is there. `sum(x + 1)` is not rewritten to
`sum(x) + count(x)`: that is a rule of DataFusion's optimizer, not of the function.
