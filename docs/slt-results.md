# Test results

Pass counts of DataFusion's test files, without the sqlite corpus: `scripts/slt.sh --save NAME`.
Newest first.

## 2026-12-23: the runner calls package `engine`

SQL is not parsed or planned yet, so every text fails with `SQL planning` as not implemented.

| Kind | Passed | Total |
|---|---|---|
| statement | 0 | 14539 |
| query | 0 | 16040 |
| error | 165 | 1913 |
| explain | 0 | 2749 |

The 165 are not real passes: the pattern of those records accepts any error.
Take them off when reading later numbers for `error`, or compare with a run of `--engine stub`.
