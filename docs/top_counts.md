# The groups with the most rows, without forming the others

This branch is unfinished and not meant for main as it is.
It is about `GROUP BY ... ORDER BY count(*) DESC LIMIT k`: most groups can't be among the first `k`, and the engine need not
form them.
The idea is from ClickHouse, by what its log and its settings `enable_adaptive_aggregator`,
`adaptive_aggregator_freeze_threshold` and `query_plan_aggregation_bucket_top_k` say; its source was not used.
The code is in `pkg/exec/top_counts.blood`, with calls in `agg.blood`, `run.blood`, `pipeline.blood` and `scatter.blood`.

## How it works

1. A worker whose table has 16,384 groups may freeze it: from then on the table takes no new keys and stays in the cache.
   It does so if it expects at least 65,536 groups and not too many rows for each.
2. Rows with a key in the table are added up as ever.
   A filter of 32 KB tells for most others that their key isn't there.
   Those rows are put aside as they are, texts as codes of their dictionary, with half of the hash of the key.
3. At the end the groups in the tables of all workers give a bound: the `k`-th of them.
4. The rows put aside are divided by hash into 64 partitions, and each partition counts its rows in small counters, which
   several keys can share.
   A group can't have more rows than its counter says, so rows whose counter does not reach the bound are dropped.
   Up to four rounds divide the rows that are left in other ways.
5. The few rows that are left are grouped as usual.
6. If the bound drops less than 15 of 16 rows of the first partition, this partition is grouped first, which gives a better
   bound for the rest.

A worker that put too many rows aside, by number or by bytes, groups them and goes on as usual (`thaw`).

Groups with equal counts come in the order in which they first appeared, on any number of threads.
So a counter that reaches the bound exactly is dropped only if all its rows come later than the `k`-th group.
The way without freezing keeps to the same order, for every top k of this shape; `ORDER BY` with a limit above 100,000 is a
full sort and does not.
On main the order of equal counts depends on the partitions and can differ between runs.

It applies if the only sort key is `count(*)`, or the count of a column that is declared without nulls, descending, with
nothing but projections in between, and no `DISTINCT`, `FILTER`, grouping sets or memory limit.

## Numbers

ClickBench, a million rows, least of 30 runs in ms on a shared machine that scatters by several per cent.
"Before" is b8e0dd9.
ClickHouse 26.12.6.9 was measured earlier on the same machine, on 1 thread only.

| Query | 1 thread, before | 1 thread, now | ClickHouse | 8 threads, before | 8 threads, now |
|---|---:|---:|---:|---:|---:|
| q32 | 57.8 | 27.3 | 47 | 16.4 | 12.5 |
| q18 | 79.4 | 50.5 | 61 | 22.5 | 19.3 |
| q33 | 138.9 | 117.7 | 109 | 34.2 | 33.6 |
| q34 | 138.7 | 117.0 | | 34.2 | 33.7 |
| q31 | 27.4 | 25.7 | 40 | 9.9 | 11.1 |
| q15 | 15.2 | 14.8 | 13 | 5.1 | 6.0 |
| q35 | 15.3 | 15.2 | 14 | 5.8 | 6.7 |
| q12 | 24.4 | 25.0 | | 8.6 | 9.6 |
| **q16** | 48.2 | **58.3** | 46 | 12.4 | 14.1 |

Peak memory on 1 thread: q18 116 to 64 MB, q32 76 to 60 MB, q33 143 to 146 MB, q16 60 to 74 MB.

`bench/groups.py --top 10 --rows 1000000` times the bad cases.
In the last run on a calm machine, two steps before the end, none of the 42 was more than 3 % slower, and keys that hardly
repeat took half the time.
`hot_late` takes up to twice the memory (15 to 31 MB) and 27 to 47 % less time.

## What is wrong or missing

1. **q16 is 20 % slower on 1 thread.**
   It took 40 ms before the commit that brought the limit in bytes (`bytes_aside`) and the better bound of step 6, and 60 ms since.
   The limit is the likely cause, so that the worker gives up and has done the work in vain, but that is a guess.
2. **On 8 threads q12, q15, q16, q31 and q35 lose 12 to 18 %.**
   The cause is not measured for this version.
   Groups carry the position of their first row through dividing and merging, and their results are not sent on by who merges a
   partition (`onward.blood`), which main does since 1e1f7bf.
   Only the last candidates need an exact position.
3. **With a memory limit it is off.** Rows put aside are neither counted nor written to files.
4. **It has not been through the checks for main**: neither the suite, nor `bench/large.py`, `bench/memory.py` or the fuzzer.
   There are no unit tests.
5. Not measured: more than a million rows, the benchmark machine, and the bad cases on 8 threads.

## What was checked

`bench/top_counts.py` makes random tables and queries of this shape and computes the answer with numpy, with the order of equal
counts, for 1, 4 and 8 threads.
It is not a mode of `bench/fuzz.py`.
On the last version it found no wrong answer up to a limit of 100,000, in 378 runs of the normal build, 864 of a build with
small constants (`FROZEN_GROUPS` 64, `LEAST_GROUPS` 200, `FROZEN_TRIAL` 4096, `PROBED_ROWS` 1000, `LATEST_GROUPS` 100000), and
432 of one that also has weak hashes.
Without the small constants, small tables hardly ever get to the new code on several threads.
Of six errors put into an earlier version on purpose, it found five.
The sixth, `<` for `<=` at the `k`-th group itself, changes no result: with one more row that group reaches the limit anyway.

## Traps

- **One key must not have two hashes.**
  Then its rows are in two counters, each looks too small, and a group that belongs to the first is dropped without any error.
  It happened twice in the first version: the hash of the table takes whatever lies under a null, and texts were first hashed
  as numbers and later as texts.
  So everything here uses `col.hash_columns` on the keys themselves, and texts lose their numbers when the table freezes.
- `scatter` uses the worker's accumulators for single rows and wants them empty.
- After the first partition was grouped, the number of a group is no longer the order in which it appeared.
  Rows of one chunk are then grouped in two steps, so they need their place in the chunk (`AggLocal.places`).
- On ClickBench the users of the first 200,000 rows never come back (q15), so a frozen table is of no use there.
