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
| `Scan` of `Memory`, `Values` and `Files` (Parquet, CSV, JSON, Arrow), `Projection`, `Filter`, `Sort` (also with `fetch`), `GlobalLimit`, `Aggregate` with modes `Single`, `Partial` and `Final`, `PlaceholderRow`, `CrossJoin`, `Union`, `RecursiveQuery`, `WorkTable`, `AsOfJoin`, `PartitionedTopK`, `MaterializedCte`, `MaterializedCteScan`, `ScalarSubquery`, `SortPreservingMerge`, `Aggregate` with grouping sets | runs, tested |
| `HashJoin`, `NestedLoopJoin`, `SortMergeJoin` | run; tested for all join types (mark joins only as `HashJoin`); `null_aware` tested for `HashJoin` with one key |
| `Empty`, `Scan` of `Streaming`, `CoalescePartitions`, `Repartition`, `LocalLimit`, `OutputRequirement`, `Buffer`, `Cooperative`, `PartialSort`, `SymmetricHashJoin`, `PiecewiseMergeJoin`, `Interleave`, `AsyncFunc`, `Explain` | written, no test yet |
| `WindowAgg`, `BoundedWindowAgg`, `Unnest` | run, tested |
| `Scan` of `Function` | integers only, no test yet |
| `DataSink`, `MemDelete`, `MemUpdate`, `Analyze` | the engine's |

Things that a planner should know:

- The executor has one ordered stream of rows and divides the work itself. Partition counts in a plan change
  what `EXPLAIN` shows, not how it runs.
- A `Final` aggregation above a `Partial` one, with only exchanges or sorts between them, runs as one.
- A `fetch` or `limit` of a node with several partitions is a hint: the executor may leave it out, as the limit that
  counts is above. That of a node with one partition is exact. A scan of files applies its limit to each group.
- `HashJoin.dynamic_filter` works for scans of files on the probe side. The dynamic filters of aggregates and of sorts
  with a limit are ignored, and so is `Aggregate.limit`: a limit must still be above. (A top-k above a scan, and `min`
  and `max` of all rows, find their own way, see Files and "Dynamic filters".)
- `FileScan.reverse_rows` turns the rows of each Parquet file around. `reverse_row_groups` alone, and `reorder_by`, only
  change which row groups are read first.
- Workers cannot read the registry, whose function pointers are not `Shareable`. What evaluation needs is in the
  expression: `PhysKind.ScalarFn.code`.

## How execution works

`run.blood` walks the plan from the sink towards the source.
A streaming node (`Filter`, `Projection`, the probe side of a join) adds an `Op` to a list.
A node that needs all its input first is run on its own and becomes a source.
At a source, `run_source` in `pipeline.blood` starts the workers: each takes the next **morsel** from an atomic
counter, pushes its rows through the ops as a `Chunk`, and into the sink's part of its own `Local`.
There are no locks per batch; only an ordered `LIMIT` takes one per morsel.

- **Order.** Morsels are numbered in source order, and output is tagged with the number, so results come back in
  the order a single thread would give.
  With a limit, workers stop as soon as the finished morsels at the front have enough rows.
  With `datafusion.execution.batch_size` below its default of 8192, a table in memory is then read in pieces of that size,
  so that fewer rows are read in vain.
  The first error by morsel number is the one reported.
- **Chunks** (`chunk.blood`) borrow the columns of the source and own the computed ones.
  Choosing columns copies references only.
- **Lifetimes.** A build side lives in the stack frame of its join and is lent to the workers.
  Workers get an `EvalCx`, not the `Env`: they must not see the registry, which is not `Shareable`.

A `CASE` whose result is a number, a date or the like leaves every row in its place, and masks say which branch a row takes
(`cases.blood`).
Conditions that cannot fail, columns, constants and arithmetic on floats are computed for all rows, which costs less than
moving some of them together and back.
Everything else is evaluated only for the rows that reach it, so `CASE WHEN x <> 0 THEN 1 / x END` never divides by zero.

### Hash table

`GroupTable` (`hashtable.blood`) numbers distinct keys; aggregation, joins, `UNION` and recursive queries use it.
It works a batch at a time on a flat open-addressing table.
Integer keys, and several fixed-width keys that pack into 64 bits, sit in the slot itself.
In a table for grouping such keys are not hashed while their range is at most 16 times the number of groups: the key minus
the least key is then a position in an array, as in the joins.
Keys that lie close together only in places get a page of the array for each block of 4096 keys (`pages.blood`).
Columns of 64 bits that do not fit together get fewer bits each, because whole numbers are rarely large.
A join measures its build side for that, and probe rows with larger values match nothing.
Grouping guesses equal shares, and goes over to unpacked keys at the first value that does not fit.
Then keys of up to 96 bits still sit in their slot, 16 bytes with the number of the group (`pair_keys.blood`).
That lasts until a null comes, or until a worker with 8,192 groups expects more than a third as many groups as rows: large
slots pay only if keys repeat.
Other keys have a 32-bit hash tag and the group number in the slot, and are compared a column at a time, only
where the tags agree.
New groups get their numbers in the order of the rows, always, and joins, aggregations and recursive queries rely on it.
That was once wrong for a key with the tag of another one. By chance that happens in 1 of 100 tables with 10,000 keys, and
in most tables with more than 100,000.

Rows with the key of the row before are not looked up (`key_runs.blood`).
In the table of clickbench, `UserID` is that of the row before in 80 % of the rows, and q08, q15 and q35 took 15 to 20 % less
time.
That is decided for each chunk: at most half of its rows may begin a run, and mostly the first 1,024 already tell.
This is for whole numbers; numbers that stand for texts are among them.

**Weak tags.** Code that takes keys with equal hashes for equal, or that relies on how rarely that happens, is found by
builds that keep few bits of each hash:

- `HASH_KEPT` in `pkg/col/hash.blood` set to `0xf000_000f_0000_0000` leaves 16 tags and 16 parts for keys that are hashed by
  column: texts, floats, and several wide columns.
- The result of `hash_mix` cut to `0xf000_000f_0000_00ff` does the same for packed keys, pages of keys and `count(DISTINCT)`.

Neither is committed: change the line, build `cli_main.main` and `slt.main` to files with other names, and put it back.
Unit tests, test files, all modes of the fuzzer and `bench/large.py --size 0.01` then have to give the same as always.
Only these fail, and by design:

- Tests of the hash itself, in `pkg/col` and one in `hashtable_tests.blood`.
- What runs out of time, as work grows with the square of the number of keys: three tests of `pkg/exec` need more than 30
  seconds, and `cte.slt:2159`, `aggregate_memory_spill.slt:493` and query 5 of TPC-H more than the 120 for a file.
- `ordered_aggregate_spill.slt:128`, whose limit then lacks 3 KB.
- Random queries over many keys, which can run out of the fuzzer's 60 seconds in the same way.

### Aggregation

Every worker groups its rows in a table of at most 262,144 groups (`ExecContext.local_groups`).
A worker with more moves its partial states to 64 partitions by hash and starts again.
At the end, one worker merges the tables if they have at most 8192 groups together.
Otherwise all are partitioned, and the partitions are merged in parallel.
If nobody needs the order of the groups, the worker that merges a partition also sends its results through the next steps into
the sink (`onward.blood`), and takes the partition's groups from the workers' last tables, which nobody copies before.
If few groups have sets of many distinct values, one worker merges everything but these sets.
The pairs of group and value in all sets are divided by hash, and the parts are merged in parallel (`merge_sets.blood`).
For aggregates that keep all values, as `median` does, each worker brings its values into the order of the groups.
Then the groups are cut into parts with about as many values each, and a part takes its values from all workers.
With more groups that only happens if one of them has so many of the values that it would keep a worker busy to the end.
Partitions by a single whole number go by the hash of its block, so that a partition's keys stay close together.
A worker that finds hardly any repeated keys stops looking them up and only partitions.
A lone worker does so only if it expects more than 524,288 groups, since one table for fewer costs up to 45 % less.
It knows what part of its source is read (`Local.part`) and how the number of groups has grown so far (`growth.blood`).
Keys at random give ever fewer new groups: 262,144 after 620,000 of 4 million rows mean 300,000 at the end.
Sorted keys go on in proportion, and if some keys are frequent, the number grows like a power of the number of rows.
It gives the table the size for so many at once, and looks again with each chunk, so that a wrong guess ends where it shows.
A sample of the keys, chosen by their hashes, shows it when they repeat later on, and then it starts again
(`key_sample.blood`).
The sample also tells how many groups a partition will have, so that its table has the right size from the start.
Without a memory limit it adds the rows of each chunk directly to the open parts of the partitions, so that each value is
copied once on the way (`scatter.blood`).
If most rows of a partition came that way, a bitmap of their hashes tells which of them are surely alone, for equal keys have
equal hashes.
Those are results as they are, and only the others go through a hash table (`single_rows.blood`).
A lone worker does not partition as long as its table needs no hashing, nor if a key is text, unless hardly any key repeats
and there are many.
`count(DISTINCT x)` of all rows counts the groups of an aggregation by `x`.
For whole numbers and without a memory limit, workers then only collect the numbers (`count_keys.blood`): close ones in a
bitmap, others in a table of keys alone, or, if hardly any repeat, only in the partitions.
A bitmap of hashes, as above, tells for the first 32,768 far keys whether they repeat, and at the end which keys of a
partition are surely alone.
The groups of several grouping sets come set by set for each chunk of rows.

If the input arrives as one stream ordered by the group keys, or by some of them, equal ones are neighbours
(`clusters.blood`).
A run of rows with equal ordered keys that begins and ends inside a chunk is complete, so the worker makes the results of
its groups right away.
Without other group keys the runs are the groups, and no hash table is needed.
Only the first and the last run of each chunk go to the table as above.
At the end both kinds of groups are put in the order of the input.
A limit above stops the input as soon as enough groups are finished.
Runs of the ordered keys that are longer than a chunk gain nothing, except with a memory limit of less than 64 MB for each
worker: then one worker does it all in the order of the input, and all groups are finished when the ordered keys change.

A plan says for each partition in which order its rows come, but here all partitions are one stream, one after the other.
So a node that merges sorted partitions may only be left out if the rows surely come as one sorted stream
(`is_one_stream`): out of a sort, a merge or a scan of one partition, through nodes that keep the order.
A union of sorted inputs is none, nor is a table of several sorted files.
Otherwise a final aggregation whose groups come sorted runs apart from its partial one, with the merge or the sort of the plan
in between, and a window sorts the rows of all partitions together.
Until 2026-12-25 these merges were left out, which gave groups twice and wrong windows.

#### Who relies on the order of rows

An error here gives wrong rows and no message, so whoever adds an operator adds a line, and runs `bench/orders.py`.

| Operator | What it needs or promises | What guarantees it |
|---|---|---|
| Windows, all modes | Rows sorted by the partition and order keys, as far as the plan says | `is_one_stream`; else the rows are sorted again |
| Sorted grouping, `clusters.blood` | Groups that lie together | `is_one_stream`; else groups are found by hashing, and sorted if the plan promises that |
| `SortPreservingMerge`, `PartialSort` | One sorted result | They sort all rows, and are left out only over one stream that is sorted by the same keys |
| Sort-merge join | Nothing without a memory limit: it runs as a hash join, and its rows follow the streamed side | With a limit, `merge_counted` tests whether the inputs are sorted, and sorts them if not |
| Hash join | Its rows follow the probe side, and rows of the build side with equal keys keep their order | Pieces keep their numbers, also if sides are swapped, builds run ahead or pages are kept. With a memory limit it is not divided into files if the probe side is sorted; it ends with an error then |
| ASOF join | The right side sorted by the keys and the match value. The left side only streams | The plan asks for one sorted partition, so a sort or a merge is below. Which of several right rows with the same match value is taken is open |
| Nested loop, cross, symmetric hash and full joins | They promise no order. Piecewise merge joins run as nested loops | |
| Union | It gives its inputs one after the other, so it is never one sorted stream | A merge above sorts |
| Limit, top-k | The first rows of one stream | A top-k sorts by itself; a limit stands above a merge or a sort |
| `first_value`, `last_value`, `nth_value`, `array_agg`, `string_agg` with `ORDER BY` | Nothing | They sort by themselves. The order of the input only decides which of equal keys `last_value` takes |
| `INSERT INTO` a table `WITH ORDER`, `COPY` | Files that are sorted | The plan asks for one sorted partition, as for ASOF joins |
| `Repartition` with `preserve_order` | Sorted partitions | It sorts if it makes one partition of several that are sorted. Else it does nothing, and its rows are one sorted stream only if those of its input are |

With a limit above and no order, the groups can be chosen before any worker starts (`known_groups.blood`).
They are the first ones that appear in the first rows of the input, just those that a limit takes of the whole result.
The aggregation then reads the input again from its start and keeps only rows of these groups, so their results are complete.
The scan gets their keys like those of a join's build side, see below, and does not decode the other columns of most rows.
This needs an input of at least 65,536 rows that is only a scan without a condition, at most 8192 groups, and no node in
between that drops rows, such as the filter of a `HAVING`.
If the first rows have too few groups, all groups are made as ever.

### Joins

The left input is the build side.
A single key of whole numbers whose range is at most 16 times the number of rows needs no hash table: the key minus the
least key is a position in an array (`dense.blood`).
Otherwise there is a hash table.
From 50,000 build rows on all workers index them (`build.blood`): each lists the rows of its blocks by part, and then the
parts are made at the same time.
The parts are ranges of key values for an array or a bitmap, and 16 hash tables otherwise.
Keys that fit into
64 bits are looked up in all 16 in one loop, others by first dividing the probe rows.
Rows with equal keys are a range in one array; with unique keys the array is left out.
A probe row can match any number of build rows, so pairs are never made all at once (`pairs.blood`).
A worker keeps for each row of a probe chunk which group of build rows it meets, makes at most 32,768 pairs, sends the
joined rows on, and continues where it stopped, also in the middle of the matches of one row.
A limit above can stop it after any piece.
Semi, anti and mark joins make no pairs.
If they have a filter, those that ask about probe rows try the first match of each row, and then more and more for the
rows where none has passed; those that ask about build rows leave out the ones already marked.
An inner join puts out a text or whole-number key that is a column on both sides once for both, taken from the probe side.

The matches of a large build side are all over it, so that every column of every output row waits for memory, and a text
waits twice, for its offset and for its bytes.
So the build columns that an inner or outer join puts out can lie side by side instead (`packed.blood`): one word for a number,
one or two for a text of up to 15 bytes, at most 64 bytes for a row. Then a match waits once.
This is done if at least one text column can be copied, the copy has at least 4 MB, and the plan expects at least half as many
output rows as build rows.
A smaller copy is made only if the plan expects at least 16 output rows for each build row, so that its cost does not count.
That build side is in the cache anyway, but its short texts are then put out as words and not byte by byte.
One more row, of zeros, stands for build rows that an outer join does not find.
The copy is made straight from the batches of the build side and takes the place of the columns, so it needs no more memory.
Keys, columns that the join's filter reads, and columns with a longer text stay as they are, and with a memory limit all do.
On h2o_join q05, with 10 million rows on both sides, that saves a third of the time on one thread and 40 % on eight.
Numbers alone gain nothing: two or three of them took 0 to 12 % longer at almost every size from 100,000 to 9 million rows.

Matches of build rows are marked in a bitmap per worker, and the rows that depend on them come after the last probe
row. A sort-merge join runs as a hash join that probes with the side whose order it keeps.

An `ASOF JOIN` indexes the right side by its keys and streams the left side. The planner sorts both sides so that the
right rows a left row may match come first in their group; the last of them, found by binary search, is the nearest.

#### Dynamic filters

The build side is complete before the probe side opens its files. So a scan there can leave out rows without a match
(`dynamic.blood`), in three steps that each cost more and drop more:

1. The least and the greatest key, or a list of all keys if there are at most 20, become ordinary conditions of the
   scan. They also rule out row groups by their bounds.
2. Rows that pass are looked up in the join's own index, before any other column is decoded. For a single whole number
   whose range is at most 256 times the number of rows, or below eight million, there is a bitmap instead, which stays in
   the cache.
   A hash table of few whole numbers gets 16 slots for each, up to 4096 (`GroupTable.spread`): in a table that is half full,
   it is a matter of luck whether a missing key meets another one, and the processor often guesses wrong.
   If that keeps more than three quarters of the first 16,384 rows of a piece, the rest of the piece goes without.
   With a bitmap, the least and the greatest key of step 1 only rule out row groups and pages: comparing each row with them
   as well would find nothing more.
3. The join looks at all rows that are left as if there were no filter, so a filter never decides a result.

If the join is the first step after the scan of a Parquet file, the scan does the lookup of the join itself
(`early.blood`): it reads the keys, notes which build rows each row meets, and reads the other columns only for rows that
the join needs.
A text key in a dictionary is looked up once for each value of the dictionary.
Then step 2 is only done if there is a bitmap, and for keys in an array and for texts the bounds of step 1 only rule out
row groups and pages.
Scans that count rows for `EXPLAIN ANALYZE` or that run backwards leave the lookup to the join.

Only keys that are plain columns of the same type on both sides are used: another expression could fail for a row that
the plan drops before the join. Joins for `NOT IN` pass on nothing, because there a null in the probe side counts.

The build side of a join can be filtered too (`ahead.blood`).
In `part JOIN lineitem ON p = lp JOIN partsupp ON lp = ps` with a condition on `part`, the upper join builds on all of
`partsupp`, although it is only ever asked for the chosen parts.
So if the build side of a join has at least 100,000 rows and no condition, the executor looks down the probe side for a join on
the same key whose build side is smaller and has a condition.
That build side runs first, its keys filter the scan of the upper one, and the lower join finds it finished.
This is not done with a memory limit, nor for `EXPLAIN ANALYZE`, which counts the rows of each step as DataFusion does.

The planner says which scans take a filter, as `EXPLAIN` must show the same plan as DataFusion.
The executor finds more of them (`find_scans`): a join key that is only passed on by the nodes in between, an equal key of
another join, or a key that is grouped by. It finds a scan by the number of its node, so a plan must be numbered
(`PhysicalPlan.number_nodes`, which `phys.optimize` calls).

An aggregation without groups that has only `min` and `max` of plain columns tells the scan the best values so far
(`extremes.blood`).
The scan begins with the row groups that have the best bounds, and leaves out row groups and pages that have a better
value for none of the aggregates.
Bounds of floats are not used, as they leave NaN out.
If the file is sorted by the column, a few pages are enough: `SELECT min(ts) FROM t WHERE host = 7` over 20 million rows
took 39 ms on eight threads before, and 1.8 ms now (DataFusion 75 ms).
If the values lie anywhere, it costs up to 4 ms of waiting for the first rows, which one worker reads alone.
No benchmark query gains: the statistics of the files answer the two with such an aggregation, clickbench q06 and micro
minmax_text, without a scan.

#### Semi joins that begin on the right

`k IN (SELECT k .. GROUP BY k HAVING ..)` builds on the outer rows by the plan, and these can be the join of the largest
tables. If the right side is an aggregation, the left side has no filter, and it reads tables of a similar size, the
right side runs first (`semi.blood`). If it has at most half as many rows as the largest table on the left, the
join builds on it, and its keys filter the scans of the left side. The order of the rows stays that of the left side.

`RightSemi` and `RightAnti` joins give rows of the right side but build on the left one.
If the planner expects the right side to have less than a quarter of the rows of the left side, and the left side has
at least 100,000, the right side runs first in the same way.
Not with a memory limit, as the right side would be held in memory.

### Counting runs

`collect_measured` runs a plan node by node as it is printed, and gives the rows and batches of each for
`EXPLAIN ANALYZE` (`metrics.blood`). A `Final` aggregation then does not take its `Partial` one over, filters do not run
inside scans, and the executor adds no filters of its own.
Every node has the time that workers and the query's thread spent in it, without its inputs, and the bytes of its rows.
Other counts depend on the node: what it wrote to disk, how many rows of a hash join found a match, and so on.
`NodeMetrics` lists them.

### Memory limit

With `datafusion.runtime.memory_limit` the workers share a `MemoryPool` (`spill.blood`).
After each chunk an aggregation takes what its groups have grown by, and what it takes to enlarge the table soon.
If that is over the limit, a table by key with few groups far apart first becomes a hash table, which is smaller.
If that does not help, the worker writes its partial states to an Arrow file, with one batch per partition, and starts
again.
At the end all workers write the rest, and each merges one partition at a time, as many together as fit.
Their results go on right away.
Without a limit, keys that are close together come into the same partition, which saves hashing.
With one, the partitions come from a hash of the keys, because otherwise a few groups with much state can all be in one.
The query fails with "Resources exhausted" if one partition does not fit, or if an aggregation has no keys.
A hash join keeps its build side while the rows take no more than half of the limit and its table fits as well
(`join_files.blood`).
Otherwise both sides go to a file each, divided into 64 parts by a hash of their keys, and the parts are joined one
after the other.
That changes the order of the rows, so it is not done if the plan says that the probe side is sorted, and `NOT IN`
cannot be divided at all: these joins fail if the build side does not fit, and so does any join with one part that is
too large.
DataFusion does not write hash joins to disk.
A materialized CTE that takes more than half of the limit goes to one file, which every reference reads.
A sort takes, after each chunk, the size of its rows and 48 bytes for each, which is what sorting them needs besides.
If that is over the limit, the worker sorts its rows in small parts and keeps those runs in memory (`runs.blood`), where
they take less than half of what was counted.
A worker whose runs fill its part of the limit merges them into one run in a file.
If no worker had to, the runs are merged in memory, provided that the sorted copy fits as well.
A worker may always have a small share, all shares together a quarter of the limit, so that nobody writes tiny files
because the others have taken everything.
Runs in files are merged a chunk of each at a time, as many together as fit, and if that is not all, into a new run.
The query fails if not even two chunks fit.
A nested-loop join whose left side does not fit writes both sides to a file each (`spool.blood`).
It then reads as much of one side as fits, compares it with the whole other file, and goes on with the next part.
That one side is the left one, or the right one if the join type puts out right rows by whether they matched.
A full join does both, one after the other.
A sort-merge join keeps the keys and the columns that its filter needs (`late.blood`).
The other columns of each batch of the build side go to a file of their own if they take more than half of the limit, and
output rows fetch them from there.
If the keys do not fit either, or not together with their hash table, they go to one file, and the probe side to another
unless it fits (`merge_files.blood`).
Both are sorted by the keys, so the join works piece by piece: some build rows, as many as a quarter of the limit has room
for, and the probe rows whose keys lie between theirs.
Rows with equal keys are never divided, so the rows of one key must fit.
The order of the probe side stays.
If only the partitions of an input are sorted, and not all its rows, both inputs run again with a sort above them.
A window node keeps its sorted input in memory while that takes no more than half of the limit (`window_files.blood`).
Otherwise the input is one sorted file, which is read piece by piece, and each piece is evaluated and sent on.
With `PARTITION BY` a piece is some whole partitions.
Without it, a piece can be any range if every call can do with that, as ranks, running counts and sums of whole
numbers, `lag`, `lead` and frames of nearby rows can.
Running totals, the first row and the rows that frames look back to are carried from piece to piece.
All other calls must see their partition whole: if it does not fit, the query fails with "Resources exhausted" for
`WindowAggExec`.
DataFusion does not count the memory of windows, so it runs such a query beyond its limit.
The keys of a sort-merge join and the hash table on them are counted apart, and may take as much as the limit again, or 1 MB
if the limit is less.
The kept rows of `PartitionedTopK`, the rows of a recursive query and the build side of an `ASOF` join count too, and
the query fails if they do not fit.
Not counted are the rows of the final result, the results of windows and aggregations on their way to the next operator,
the rows of a `LIMIT`, the at most 100,000 rows of a sort with a `LIMIT`, and the chunks that workers have in hand.
An operator that reads its input back from files and finds no memory first asks the one that gets its rows to write
what it has kept to a file (`Run.give_back`).

| Operator | What does not fit |
|---|---|
| Aggregation with keys, sort | goes to files |
| Hash join | goes to files, unless the probe side is sorted or for `NOT IN` |
| Nested-loop and cross join | goes to files |
| Sort-merge join | goes to files, but the rows of one key must fit |
| Window | goes to files, but one partition must fit if a call needs all of it |
| Materialized CTE | goes to a file |
| Aggregation without keys, `PartitionedTopK`, recursive query, `ASOF` join | ends the query |

What the process takes is more than the limit by what is not counted, about 4 MB for each worker that reads Parquet,
and by freed memory that the C library keeps.
The shell asks for the latter, as it makes large queries faster, and has it keep up to 1 GB, or with a limit a sixteenth
of that, at least 1 MB.
The table shows the peak of `RssAnon`, which has no mapped files in it, on eight threads with 10 million rows
(`bench/memory.py`; median time of three to five runs on a busy machine).
At 500 MB the rows of the sorts and windows fit once they are sorted, so nothing is written to files.
DataFusion does not count the memory of windows, and its aggregations take much more than they count.

| Query | Limit | Memory | Time | DataFusion 56: memory | Time |
|---|---|---|---|---|---|
| scan | none | 31 MB | 0.07 s | 223 MB | 0.09 s |
| sort, running window | none | 743 MB | 0.42 s | 438 MB | 3.16 s |
| | 500 MB | 600 MB | 1.00 s | 436 MB | 3.80 s |
| | 100 MB | 190 MB | 1.48 s | error | |
| window by partition | none | 606 MB | 0.42 s | 596 MB | 1.03 s |
| | 500 MB | 662 MB | 0.97 s | 589 MB | 1.26 s |
| | 100 MB | 187 MB | 1.34 s | error | |
| group by, 10 million groups | none | 491 MB | 0.27 s | 932 MB | 1.00 s |
| | 500 MB | 488 MB | 0.25 s | 964 MB | 1.38 s |
| | 100 MB | 225 MB | 0.68 s | 580 MB | 0.81 s |
| median by group | none | 577 MB | 0.28 s | 520 MB | 0.25 s |
| | 500 MB | 368 MB | 0.21 s | 522 MB | 0.18 s |
| | 100 MB | 276 MB | 0.28 s | 524 MB | 0.61 s |
| hash join | none | 519 MB | 0.48 s | 902 MB | 1.29 s |
| | 500 MB | 519 MB | 0.67 s | error | |
| | 100 MB | 161 MB | 1.28 s | error | |
| sort-merge join | none | 829 MB | 0.91 s | 918 MB | 1.55 s |
| | 500 MB | 827 MB | 2.15 s | 898 MB | 1.70 s |
| | 100 MB | 266 MB | 3.86 s | error | |
| materialized CTE, read twice | none | 176 MB | 0.09 s | 373 MB | 0.39 s |
| | 500 MB | 176 MB | 0.09 s | 391 MB | 0.09 s |
| | 100 MB | 85 MB | 0.38 s | 421 MB | 0.13 s |

`bench/memory.py --check` makes its own data, runs these queries under 50 MB with four threads, and fails if one takes
more than twice the limit and 20 MB for each thread.
Joins with 200 million pairs must stay within that without a limit too.
It also fails if a repeated query needs new pages instead of the memory that the query before it freed.
Last, it reads eight files with few open files (`ulimit -n`) and with little address space (`ulimit -v`).

Without a limit nothing is counted.
Files with spilled rows are not synced to the disk, as nobody reads them after the query.
Files that `COPY` and `INSERT` write are.

### Memory that the C library keeps

glibc gives large buffers back to the kernel, which clears their pages again when the next query needs them.
For queries that build large tables on one thread that is up to 40 % of the CPU time
([benchmarks.md](benchmarks.md#the-shell-keeps-freed-memory)).
The engine does not change this, because it is a setting of the whole process.
A program that embeds the engine can do so in two ways, both only with glibc:

- From outside, without a change to the program, through the environment.
  Blood's runtime leaves such settings alone.

  ```sh
  GLIBC_TUNABLES=glibc.malloc.trim_threshold=1073741824:glibc.malloc.mmap_threshold=1073741824 program
  ```

- From inside with `mallopt`, as `keep_freed_memory` in `pkg/cli/main.blood` does.
  Call it at the start, before there are other threads, and allocate a buffer of 1 MB first.
  Blood's runtime sets its own limits at the first large buffer, and would otherwise replace yours.
  The package needs `ffi: Ffi { symbols: ["mallopt"] }`.
  The shell also sets `M_TOP_PAD`, which has a price: see [benchmarks.md](benchmarks.md#the-shell-keeps-freed-memory).

The process then holds up to that much memory that no query uses.
The limit on memory does not count it, so with a limit choose a small part of it.

### Large pages

With glibc 2.35 or later, a program that embeds the engine, and the shell too, can use pages of 2 MB instead of 4 KB:

```sh
GLIBC_TUNABLES=glibc.malloc.top_pad=67108864:glibc.malloc.hugetlb=1 program
```

- **What it gives:** the first run of a query in a process took 0.65 to 0.92 of the time in our suites, and joins that are
  repeated 0.86 to 0.91.
  Other queries that are repeated gain 1 to 3 %.
- **What it costs:** up to two thirds more memory on eight threads and a fifth on one, on average over a suite.
  The limit on memory does not see that.
- **When not to use it:** on a machine that has run for long or has little free memory.
  If the kernel finds no 2 MB in one piece, it moves other pages around first, and queries can take several times as long.
  `/proc/buddyinfo` counts the free pieces of each size, from 4 KB in the first column, each twice as large as the one before:
  the tenth column has those of 2 MB.
  On the machine where it went wrong, that column and those behind it had less than ten.
  Growing numbers for `compact_fail` in `/proc/vmstat` are a bad sign.
- It does something only if `/sys/kernel/mm/transparent_hugepage/enabled` says `madvise`.

If a program sets `GLIBC_TUNABLES` for both reasons, all settings go into the one variable, with colons between them.
The numbers are in [benchmarks.md](benchmarks.md#huge-pages-what-they-give-and-why-the-shell-does-not-ask-for-them).

### Scalar subqueries and materialized CTEs

A `ScalarSubquery` node runs its subqueries once, before the plan that uses their values.
They may read materialized CTEs that are defined inside that plan, and such a CTE may use the value of a subquery.
So `subquery.blood` first runs the subqueries that read no CTE, then each CTE that a subquery needs, in the order of
definition, followed by the subqueries that have all they read. The plan itself finds those CTEs done.

### Sorting

Rows are sorted by a 64-bit prefix of the first key.
Rows with equal prefixes get the next eight bytes of the key, or the next key, as their new prefix and are sorted
again (`ties.blood`), until fewer than 20 are left, whose keys are compared.
From 8192 rows with equal prefixes on, all workers do that, each for some groups of such rows.
Position decides last, so sorting is stable. Prefixes are sorted with a radix sort that skips bytes all rows share.
Large inputs are first divided by prefix, at bounds from a sample, so that workers sort parts with nothing to merge.
A top-k keeps the best rows per worker and drops rows by prefix before it copies them.
For the first ranks of each partition (`PartitionedTopK`) each worker keeps the best prefixes per partition and drops
rows that come after all of them (`ranks.blood`).
At the end the workers share these prefixes and drop more, and only the rows that are left are sorted.

### Files

`files.blood` maps each file and cuts it into pieces: rows of a Parquet row group, or 4 MB of whole lines of text, or an
Arrow record batch.
A lone worker reads 131,072 to 262,143 rows of a row group in one piece, or all of a smaller one.
With several workers there are two pieces for each, counted over the row groups that are left.
None is cut below 16,384 rows, or below 256 kB of the wanted columns if that takes more rows: to wake a worker for less costs
more than it gives.
Rows that pass a condition are often close together: ClickBench q39 finds all of them in two of three row groups, which
were two pieces before.
On the build machine ClickBench takes 0.79 of the time before on 8 threads and 0.74 on 16, with 5 and 13 % more CPU time.

Workers in the same row group wait for each other if one of them decompresses a page that all need.
Therefore the first page headers of the columns are looked at.
If the dictionaries and one page of each column have more than 8 bytes for each row of the row group and more than a third of
all its bytes, or more than 48 bytes for each row, there is only one piece for each worker, and the row group stays whole if
that makes fewer than four.
These limits come from measurements of our own files, TPC-H as DuckDB writes it and the hits of ClickBench.
DuckDB writes files like that, with a single page for each column of a row group.
In TPC-H q11, 80 % of the work is decompression, and with two pieces for each of 8 workers it took 1.3 times as long.

A worker keeps its column readers and decoded dictionaries for the next piece of the same row group.
For another row group it makes new readers, which take over the buffers of the old ones.
Pages and dictionaries that several pieces of a row group need are decompressed once and shared (`parquet_io/shared.blood`).
Readers of flat columns look values up where the dictionary is shared.
A reader whose dictionary has lost its place to something else loads a copy for itself.
Readers of nested columns always have a copy.
A page goes when the readers together have read all of its rows, and its buffer serves the next page that is opened.
Pages that some reader passed over stay until something else takes their place.
There are twice as many places for pages as workers times columns, at least 64 and at most 2048, and as many for dictionaries.
A page has one place where it can be, and a dictionary four: its readers come back to it for each batch, so two of them must not
chase each other out of one place.
If a page loses its place while it is read, its reader decompresses it again for itself.
Shared pages and dictionaries take up to about 128 MB, which are not part of the memory limit.
Only very wide scans come near that: with 420 columns and eight threads, the peak was 40 to 160 MB higher than with 64 places.

A query can also read a column in more than one scan, for example in a self join or in a subquery over a table of the query.
Before it starts, `again.blood` counts in the plan how many scans read each column of each file.
If it is more than one, the decompressed pages of the column stay in memory until the last of these scans is done
(`parquet_io/kept.blood`):

- A column is kept as a whole or not at all.
  That is decided before its first page is read, from the sizes in the footer.
  At SF 10 of TPC-H the large columns do not fit, and are read as before.
- Kept columns take at most 96 MB, and together with the shared pages of the current scan at most 128 MB.
- Columns that hardly got smaller are left out, because their pages are read where they are in the file.
- No scan waits for another one.
  Two readers that need the same page at the same moment both decompress it, and the first to finish leaves it for the rest.
- The pages are for the file that the query opened first.
  A scan that finds another one under the same path, or one that changed within the last second, reads it for itself.
- What is left when the query ends goes with it, also after an error or a `LIMIT`.
- With a memory limit nothing is kept, nor for `EXPLAIN ANALYZE`.

When a map is closed, the kernel has to forget every page of it that was touched, which takes one thread 3 to 5 ms for the
195 MB of `lineitem`.
All others would have to wait for that, so a scan that reads much gives each worker a map of its own (`maps.blood`).
A worker without further work gives its pages back at once with `madvise(MADV_DONTNEED)`, side by side with the others, and
closing the empty maps takes no time.
Nobody else reads from that map, and a late reader would only fault its pages in again.
All maps of a file come from the same open file, so a file that is replaced under its path in the middle of a query does no
harm: all workers go on with the one whose footer was read.
All workers share one map for each file, as in any other scan, if the system refuses another map or another open file, or if
the address space is limited (`ulimit -v`).
That is done for Parquet with several workers, at most 8 files, and at least 4 MB to read and 1 MB for each worker.
Resident memory does not grow, because each page is mapped by the worker that reads it.

On eight threads of the build machine a sum over 16, 78 and 160 MB took 0.9, 0.7 and 0.6 of the time, with the same CPU time.

With `blood_sql.map_files = false`, or where a file cannot be mapped, files are read (`ranges.blood`): Parquet in ranges and the others
whole.
A reader of a column has a window of the file (`parquet_io/window.blood`).
It gets 256 KB at a time while pages are small, and otherwise a page with the header behind it.
A page whose bytes are needed while it is open, because it is not compressed, takes the buffer of the window with it, so that it is
not copied again.
The files stay open during the scan if they are at most 128.
Otherwise they are opened for each range.
Footers are always read and never mapped.
What reading costs is in [limits.md](limits.md#files-that-are-read-and-not-mapped).

Other ways were measured and dropped:

- Reading pages with `pread` instead, as it was tried before the setting existed: 1 to 3 % less time on eight threads, 2 % more on one.
- A map for each piece, closed by the worker that read it: 3 to 19 % more on eight threads.
- A map for each worker, and all call `munmap` at the same time: no gain, in a C program, because `munmap` locks the address
  space of the process and `madvise` does not.
- Closing them when the result is there, while the next query runs: 41 runs of a query in one process took 4 to 7 % less time,
  but a single query ends no sooner, and as files stay mapped until its end, its resident memory grew by up to 84 %.

`bench/unmap.c` compares the ways for a file of 2.2 GB (`lineitem` of SF 10) of which a quarter is read, as in TPC-H q06.
Milliseconds until the map is closed, and CPU time with 16 threads:

| | 1 thread | 8 threads | 16 threads | CPU |
|---|---:|---:|---:|---:|
| one `munmap` | 103 | 32 to 37 | 30 to 32 | 115 |
| `madvise` after each piece | 126 | 45 | 39 | 540 |
| `pread` | 117 | 15 | 8 | 123 |
| one map, `madvise` by all threads at the end | 105 | 15 | 8 | 110 |

Parts of the same file share its footer, what its bounds and bloom filters say about its row groups (`OpenFile.alive`), and
for a top-k or for `min` and `max` the order in which to read them (`OpenFile.ranks`).
There are as many parts as threads, and the footer of a file with 226 row groups of 105 columns takes 0.5 ms to copy.

Reading that footer takes 6 ms, on one thread, so the session keeps the footers it has read (`footers.blood`).
`CREATE EXTERNAL TABLE`, the planner and the scan all need it, so even the first query of a session gains.

- A footer counts for the state of the file that it was read from: device, inode, length, and the times of modification and
  change in nanoseconds.
  A scan compares that with the file that it has opened, not with what the path leads to.
- A file that changed less than a second ago is read again, because its next change could get the same time.
- `datafusion.runtime.metadata_cache_limit` bounds their memory, 50 MB as in DataFusion; 0 keeps none.
  The footers that no statement has used for the longest make room for others, but never those of the current statement.
- Nothing is kept of encrypted files.
- Text options change the types of columns, so a footer read with other options gets its schema made again.

The plan knows the state of each file that its statistics and byte ranges belong to (`FilePart.state`).
If the scan opens a file in another state, a query is planned again, up to 20 times.
A statement that writes, and `EXPLAIN ANALYZE`, end with an error instead.

On eight threads of the build machine, a top 5 of the file above takes 2.1 ms instead of 11.5, and 10 instead of 24 as the first
query of a session.
The queries of our suites hardly change, because their footers are small.

A filter directly above a Parquet scan runs inside it, from the cheapest means to the dearest:

1. Row groups are ruled out by their bounds and bloom filters, and then pages by theirs (`prune.blood`, `file_pages.blood`).
   Pages of different columns end at different rows, so their marks are combined for cells of up to 1024 rows. Rows in other
   cells are not read at all, or not put out.
   Bounds of floats leave out NaN, which sorts before or after all numbers, so they rule out only `=`.
2. Conditions on fixed-width columns go before those on text.
   A condition that could fail stays in its place, and no other one passes it.
3. The columns of the first condition are decoded, and each later column only for the rows that are left.
   Columns that nothing reads after a condition are dropped there.
   A condition on one text column is decided once for each value of the dictionary (`codes.blood`), and the column's
   values are not looked up at all if nothing else reads them.
4. If the rows go straight into a top-k, its first key is read before the other columns.
   Row groups whose best row may be the best of all come first: the one with the greatest maximum for a falling order, and
   those with nulls if nulls come first.
   So the limit is soon as tight as it gets, and few rows need their other columns.
   Rows, and whole pages and row groups, that come after the rows it has are left out.
   One worker reads the first 8192 rows before the others begin, so that all of them know a limit from the start.

Snappy stores numbers that do not compress as they are, 64 KB at a time.
A page of such numbers is not decompressed: its values are read where they are in the file (`parquet_io/strips.blood`).

Text keys of an aggregation above a scan stay in dictionary codes.
Each combination of codes in a batch is looked up in the hash table once, so grouping by a few short texts costs about
as much as grouping by a small number.
A lone text key keeps its codes even if the dictionary has more values than the batch has rows: the scan gives each
dictionary a number (`col.DictData.id`), and each worker looks up a value once for all batches with that number.
If texts are grouped by together with other keys, or there are too many combinations, each worker numbers the texts and
groups by the numbers (`numbers.blood`).
They mostly fit into 64 bits with the other keys, and the texts come back when the groups leave the worker.
With a memory limit that is left out, as the texts could not be written to disk.

### Windows

The input of a window node is sorted by `PARTITION BY` and `ORDER BY` (`windows.blood`).
If the sort is right below, only the order of the rows is made.
It is cut between partitions into ranges, and each worker puts the rows of its ranges together and evaluates them, so that
the rows are copied once.

If there is no `PARTITION BY` and every call is an aggregate over all rows, as in `sum(x) OVER ()`, the rows stay in their
batches, and each batch gets a column with the one value.
Only the columns that the calls read are put together, so that a sum of floats is rounded as it is for one batch.

Workers share a partition that is a large part of the rows, as the only one without `PARTITION BY` always is
(`window_share.blood`).
How depends on the call:

- Frames of some rows before and after their own, up to 4096: each range comes with those rows around it.
- `row_number`, `rank`, `dense_rank`, `count` and sums of whole numbers from the first row on: what came before a range is
  added at the end.
  Ranges do not divide rows with equal sort keys.
- `first_value` from the first row on is the same everywhere.
- Sums and averages of floats and of 64-bit whole numbers, with any other frame of `ROWS` or `RANGE`: see below.
- Every other call is evaluated by one worker, several calls by several.

A sum of floats depends on the order of adding, and with a frame that moves, rounding errors go from row to row.
It must not depend on the number of workers, on batches, or on whether the rows went to a file.
So a partition is cut into pieces of 32,768 rows, counted from its first row, by one worker as well as by many
(`pkg/func/window_roll.blood`):

- If all frames begin with the partition, each piece is added up by itself, and what the pieces before have comes on top.
  A piece starts with exactly the value of the row before it, so a running sum of numbers that are not negative never falls.
- If the start of the frame moves, the first sum of a piece is made anew, from the sums of blocks of 4096 rows.
- If a partition has infinite values or NaN, or sums that could become infinite, it is one piece.

Aggregates over whole partitions are added up in one of two ways, and the size of the partition decides which.

### Not done yet

`DISTINCT ON` needs no operator: the optimizer turns it into `first_value` with an order.

ClickBench q31 on eight threads takes 17.6 ms since 4853fc7, and took 16.6 before; the cause is not known.
No worker has as many groups there as it needs to stop looking up keys.
Tried without effect: that the calling thread, and not the merging one, frees the parts that other workers made.

For `GROUP BY ... ORDER BY count(*) DESC LIMIT k` all groups are formed, although most cannot be among the first `k`.
ClickHouse leaves such groups out (settings `enable_adaptive_aggregator` and `query_plan_aggregation_bucket_top_k`), and without
that it is slower than we are on ClickBench q16, q18 and q32 on one thread.
The branch `top-counts` does the same and halves the time of q32 on one thread, but it is unfinished: q16 is slower there, as are
five queries on eight threads, and it does nothing with a memory limit.
Its `docs/top_counts.md` has the design, the numbers and the traps.

The time of a large self join on eight threads scatters, and the cause is open.
The query is TPC-H `lineitem` at SF 1 joined with itself on `l_orderkey` and `l_suppkey`, where the line number of one side is
below that of the other:

```sql
SELECT count(*), sum(a.l_quantity) FROM lineitem a JOIN lineitem b
ON a.l_orderkey = b.l_orderkey AND a.l_suppkey = b.l_suppkey WHERE a.l_linenumber < b.l_linenumber;
```

On the benchmark machine the same shell compared with itself gave ratios from 0.77 to 1.37 at about 107 ms, with equal CPU time.

- The pages kept between scans are not the cause: the scatter is there without them.
- Fewer arenas of glibc (`MALLOC_ARENA_MAX=1` or `2`) did not end it, on a machine with other load, so that is only a hint.
- Not looked at yet: the maps that each worker has of the files, and how the workers divide the build of the hash table.

### Known differences

SQL leaves open which of several equal rows `ORDER BY .. LIMIT` keeps, and in what order.
DataFusion gives what the binary heap of its top-k leaves behind; ours gives the first ones of the input, in its order.
The records `limit.slt:891` and `918`, `window.slt:4618` and `4637`, and `clickbench_extended.slt:66` depend on that.
Copying it would mean one heap for all rows instead of one per worker.

A few records of `EXPLAIN ANALYZE` show how DataFusion works through data that does not fit into memory:

- `nested_loop_join_spill.slt:297`, `312`, `343` and `356` count the batches of its passes over the right side.
- `nested_loop_join_spill.slt:154` and `sort_merge_join_spill.slt:252` expect a spill where our rows fit.
- `cte_materialized.slt:459` expects a CTE to be written to two files, where ours has one.
- `ordered_aggregate_spill.slt:155` expects the first step of an aggregation not to spill, where a run of our groups with
  texts is just too large for the limit.

Others show how DataFusion reads Parquet files. We count what our scan does, which is something else here:

- `push_down_filter_parquet.slt:804`, `870`, `883`, `956`, `1005` and `1112`, and `parquet_struct_field_pruning.slt:119`:
  DataFusion judges pages only by conditions on a single column, and takes what a join says about several keys as one
  condition. We judge pages by each key, and by an `OR` over several columns.
  For the same reason `1112` leaves out a row that DataFusion passes on.
- `push_down_filter_parquet.slt:385` expects bloom filters to rule out a row group that our list of a join's keys has
  ruled out by its bounds, so that we read less.
- `push_down_filter_parquet.slt:197` and `1069`, and `dynamic_row_group_pruning.slt:324`: we decode a column once and keep
  it, so our `predicate_cache` counts are all rows that were decoded, and those of them that were put out.
- `push_down_filter_parquet.slt:735`, `870` and `883` also count batches: ours do not end where a partition ends.

In `explain_analyze.slt` (`132`, `318`, `339`, `361`, `379`, `400`, `437`, `451`, `476`, `538`, `550`),
`output_bytes` and the memory of joins are what DataFusion's buffers have room for. Ours is what the rows take.

`statistics_registry.slt:82`, `105` and `125` need a source of statistics that DataFusion's test runner registers.

### Speed

`exec_bench [ROWS] [NAME]` (in `pkg/exec_bench`, build with `--release`) times whole operators over tables in memory.
Build and time it through `scripts/heavy.sh`. For one core, also pin it with `taskset -c N`: it shows work that leaks to
other threads.

The first number of a join is by CPU time, so it can be measured on a busy machine; several cores cannot.

One core, 10 million rows of two 64-bit integers, in million rows per second (24 December 2026):

| Case | Rate |
|---|---|
| `sum`, `count` by 10, 1,000, 100,000 and 6.3 million groups | 261, 226, 67, 11 |
| sort by one random integer | 17 |
| first 100 by one random integer | 617 |

Joins with one match for each probe row, then `sum`, in million build and probe rows per second of CPU time.
DuckDB 2.0.1 runs the same query on one thread, on the same machine:

| Build rows | Keys next to each other | DuckDB | Keys far apart | DuckDB |
|---|---|---|---|---|
| 1,000 | 309 | 238 | 113 | 87 |
| 100,000 | 177 | 180 | 82 | 38 |
| 1 million | 99 | 110 | 38 | 19 |
| 10 million | 49 | 18 | 20 | 18 |

### What planning costs

The shortest queries spend nearly all of their time in planning, and how much depends on the width of the tables.
`SELECT 1` takes about 0.03 ms, and `SELECT COUNT(*)` over the 105 columns of ClickBench about 0.33 ms, of which 0.01 ms is
running the plan (one thread of the build machine).

- A rule of the optimizer walks only through the parts of a plan that have a node it looks at: `Rule.looks_at`.
  After a rule, the schemas of its nodes are compared, and nodes above a change get new ones.
- `LogicalPlan.recompute_schema` first looks whether the schema is still the right one, and then keeps it.
- Plans own their schemas, so to copy a plan copies the names and types of all columns.
  These copies take about 0.08 ms of the 0.33.
  Plans that share their schemas would save most of that, but `expr`, `plan`, `opt` and `phys` would have to change.
- No plan is kept for a text that comes again.
  That would make benchmarks look better, which repeat their queries, and help few programs.
