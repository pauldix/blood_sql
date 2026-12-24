# Test results

Pass counts of DataFusion's test files, without the sqlite corpus: `scripts/slt.sh --save NAME`.
Newest first.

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
