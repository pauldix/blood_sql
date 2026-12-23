# Test results

Pass counts of DataFusion's test files, without the sqlite corpus: `scripts/slt.sh --save NAME`.
Newest first.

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
