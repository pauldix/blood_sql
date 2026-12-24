# Test results

Pass counts of DataFusion's test files, without the sqlite corpus: `scripts/slt.sh --save NAME`.
Newest first.

## 2026-12-24: tables from programs, metrics of Parquet scans, struct fields in bounds (2b73fe9)

A build without optimizations, while other work kept the machine busy.

| Kind | Passed | Total | Loose |
|---|---|---|---|
| statement | 14522 | 14539 | 0 |
| query | 16032 | 16040 | 0 |
| error | 1747 | 1748 | 165 |
| explain | 2641 | 2749 | 0 |

17 statements and 1 query are skipped: they are for Postgres only.
What still fails:

| Records | Files | Reason | Package |
|---|---|---|---|
| 56 explain | `push_down_filter_parquet`, `parquet_nested_schema_pruning`, `parquet_mixed_predicate_pruning`, `parquet_struct_field_pruning`, `dynamic_row_group_pruning`, .. | Parquet scans: conditions that rule out fewer row groups and pages than DataFusion's, leaves of structs that are read although nobody needs them, bytes and rows that are derived from footers | `exec`, `parquet_io` |
| 25 explain | `aggregate_memory_spill`, `ordered_aggregate_spill`, `nested_loop_join_spill`, `nested_loop_join_existence`, .. | files, rows and passes of operators that write to disk; `docs/execution.md` names the known differences | `exec` |
| 14 explain | `explain_analyze`, `joins` | sizes of buffers with DataFusion's reserved space, and times for each aggregate | none, `exec` |
| 6 explain | `sort_pushdown` | names plan nodes of DataFusion's runner; see `docs/slt.md` | none |
| 3 explain | `statistics_registry` | an estimate that DataFusion's runner supplies with code of its own | none |
| 4 explain | `join_limit_pushdown`, `sort_merge_join_batches`, `window` | batches and rows that are read before a limit stops the join, and batches that a window gives | `exec` |
| 5 query | `limit`, `window`, `clickbench_extended` | rows with equal sort keys below a `LIMIT` come in another order | `exec` |
| 2 query, 1 error | `encrypted_parquet` | the options for encryption are refused | `engine` |

## 2026-12-24: Avro files, asynchronous functions, metrics of every node (78eeaea)

A build without optimizations, while other work kept the machine busy.

| Kind | Passed | Total | Loose |
|---|---|---|---|
| statement | 14521 | 14539 | 0 |
| query | 16027 | 16040 | 0 |
| error | 1745 | 1748 | 165 |
| explain | 2551 | 2749 | 0 |

17 statements and 1 query are skipped: they are for Postgres only.
What still fails:

| Records | Files | Reason | Package |
|---|---|---|---|
| 144 explain | `explain_analyze`, `parquet_nested_schema_pruning`, `push_down_filter_parquet`, `sort_merge_join_spill`, .. | metrics that are not measured, or measure something else: pruning and bytes of Parquet scans (41), final values of dynamic filters, joins that write to disk, sizes of buffers | `exec`, `parquet_io` |
| 23 explain | `push_down_filter_regression`, `aggregate_memory_spill`, `repartition_scan`, .. | another physical plan | `phys` |
| 20 explain | `parquet_mixed_predicate_pruning`, `parquet_max_row_group_bytes`, `statistics_registry` | other statistics | `phys`, `parquet_io` |
| 11 explain | `sort_pushdown` | names plan nodes of DataFusion's runner; see `docs/slt.md` | none |
| 6 query | `limit`, `window`, `clickbench_extended`, `sort_pushdown_exact_reverse` | rows with equal sort keys below a `LIMIT` come in another order | `exec` |
| 2 query, 1 statement | `copy` | the Parquet encoding ALP does not exist | `parquet_io` |
| 2 query, 1 error | `encrypted_parquet` | Parquet encryption does not exist, and its options are refused | `parquet_io` |
| 1 query | `aggregate` | `approx_percentile_cont` over small batches is slightly off | `agg` |
| 1 query | `volatile_evaluations` | the second half of a volatile `BETWEEN` is evaluated for too many rows | `exec` |
| 2 error | `metadata`, `string/string_literal` | DataFusion fails where the query runs here | none |

## 2026-12-24: the whole sqlite corpus

The 595 files of `--sqlite`, run in parts by an optimized build of 426c8ff with 4 jobs, while other work kept all
16 cores of the machine busy. `docs/slt.md` says how to run them.

| Part | Files | Passed | Total | Failed | Skipped | Wall s | CPU s |
|---|---|---|---|---|---|---|---|
| `random/aggregates` | 130 | 1,292,348 | 1,292,350 | 0 | 2 | 1149 | 867 |
| `random/expr`, `random/groupby` | 134 | 1,333,702 | 1,333,704 | 2 | 0 | 413 | 656 |
| `random/select` | 127 | 1,244,323 | 1,244,323 | 0 | 0 | 836 | 841 |
| `index` | 199 | 1,894,763 | 1,897,365 | 2,602 | 0 | 2798 | 2089 |
| `select1` to `select5` | 5 | 10,690 | 10,706 | 16 | 0 | - | - |
| all | 595 | 5,775,826 | 5,778,448 | 2,620 | 2 | | |

- No query returned wrong rows.
- 2,618 failures are `CREATE INDEX`, which has to fail and did, but with another message than DataFusion's.
  dbc70ae corrects the message.
- 2 failures are queries that stopped with "Divide by zero error".
- The 2 skipped records are marked `skipif Datafusion` in the corpus.
- The corpus was not run again as a whole. 6 of the 595 files were, with the unoptimized build of 6f71c9a: all their
  44,981 records pass, among them 56 of the 2,620 that had failed, including both divisions.
- `index` ran with `BLOOD_THREADS=1`, see `docs/slt.md`. `select1` to `select5` ran as part of samples, so they have
  no time of their own.
- No process took more than 619 MB of memory.

## 2026-12-24: CREATE TABLE, CREATE EXTERNAL TABLE, INSERT and the other statements; string functions

| Kind | Passed | Total | Loose |
|---|---|---|---|
| statement | 11561 | 14539 | 0 |
| query | 10898 | 16040 | 0 |
| error | 1296 | 1748 | 165 |
| explain | 1629 | 2749 | 0 |

## 2026-12-24: SET, SHOW, EXPLAIN, DROP, EXECUTE, information_schema

`CREATE TABLE` and `INSERT` still do not run.
The runner was built without optimizations and ran while the machine was busy.

| Kind | Passed | Total | Loose |
|---|---|---|---|
| statement | 2792 | 14539 | 0 |
| query | 3268 | 16040 | 0 |
| error | 703 | 1748 | 165 |
| explain | 102 | 2749 | 0 |

## 2026-12-24: queries run (149a481)

Queries are planned, optimized and executed.
Of the other statements none runs yet, not even `CREATE TABLE`, so most queries have no tables to read.

| Kind | Passed | Total | Loose |
|---|---|---|---|
| statement | 3 | 14539 | 0 |
| query | 2308 | 16040 | 0 |
| error | 499 | 1750 | 163 |
| explain | 0 | 2749 | 0 |
| file | 0 | 77 | 0 |

Why queries fail:

| Records | Files | Reason |
|---|---|---|
| 7325 | 257 | the table is missing, because the statement that creates it did not run |
| 2678 | | the function is not registered or not implemented |
| 2513 | 16 | not run: the file is repeated for several settings and `SET` does not work |
| 725 | 75 | the text is `EXPLAIN`, `SHOW`, `EXECUTE`, .. |
| 128 | 14 | the engine does not know the work table of a recursive query |
| 101 | 14 | wrong result |
| 94 | 4 | the parser refuses the text |
| 86 | 7 | a rewrite needs a function that is not registered |
| 43 | 5 | a lambda argument is not in scope |
| 27 | 1 | table functions want literals before constants are folded |

## 2026-12-23: the runner calls package `engine`

SQL is not parsed or planned yet, so every text fails with `SQL planning` as not implemented.

| Kind | Passed | Total | Loose |
|---|---|---|---|
| statement | 0 | 14539 | 0 |
| query | 0 | 16040 | 0 |
| error | 0 | 1748 | 165 |
| explain | 0 | 2749 | 0 |

Loose records pass with any engine, because their pattern accepts any error.
They are in neither of the other columns; see [slt.md](slt.md).
