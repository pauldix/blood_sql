# The `col` package

Columns, scalars, wide integers, and the kernels that every other package needs.
Read the rules at the top of `column.blood` first: above all, `Column.nulls` is the whole truth about nulls,
for every type, dictionaries and unions included.

## Types

| Type | Notes |
|---|---|
| `DataType`, `Field`, `Schema` | `"$dt"` prints what `arrow_typeof` prints. `dt.layout()` gives the physical layout |
| `Column` | `{ data_type, len, nulls, data: ColumnData }`. Build with `Column.new(type, nulls, data)`, which checks lengths |
| `Scalar` / `Value` | a value with / without its type |
| `Datum`, `Arg` | `Datum` is what an expression returns (`Scalar`, `Column`, or `Input(i)`, a column of the batch). Kernels take `Arg`, a borrow: `d.arg(batch.columns)` |
| `Batch` | columns and a row count; the schema lives with whoever produces the batches |
| `Bits` | bitmap: `filled`, `from_bools`, `pack(n) { i => .. }`, `get`, `set`, `push`, `count`, `and`, `or`, `and_not`, `not`, `slice`, `append`, `take`, `filter`, `indices` |
| `I128`, `I256` | `wrapping_*`, `overflowing_*`, `checked_*`, `pow10(n)`, `to_f64`, `from_f64`, `push_decimal`; `parse_decimal(text, precision, scale)` |

## Kernels (all layouts)

    c.take(rows)  c.take_or_null(rows)  c.filter(bits)  c.slice(from, len)    // the same four on Batch, but take_or_null
    concat(type, [view Column])?   concat_batches(schema, [Batch])?   c.flatten()       // flatten: no dictionary or runs
    compare(CmpOp.Lt, a, b, len)?       // Args in, boolean column out; also IS [NOT] DISTINCT FROM
    a.cmp_rows(i, b, j, SortOptions { descending, nulls_first })   a.cmp_values(i, b, j)   a.eq_rows(i, b, j)   a.is_same_row(i, b, j)
    a.eq_pairs(rows_a, b, rows_b, mut same)     // verify hash table hits a column at a time
    hash_columns([view Column], mut hashes)     c.hash_into(mut hashes)     c.digests()
    select(type, mask, a, b)?   is_null(a, len)   is_not_null(a, len)   c.true_rows()?
    c.scalar(i)  c.value(i)  s.to_column(n)?  s.cmp(t)?  s == t  s.hash()  Scalar.null(type)  Column.new_null(type, n)

Floats have two orders, both as DataFusion has them:

- Sorting (`cmp_rows`, `Scalar.sort_cmp`, `f64_sort_key`): IEEE 754's total order, which is NaN with the sign bit,
  -inf, .., -0.0, 0.0, .., inf, other NaN. It serves ORDER BY, windows and the order inside aggregates.
- Values (`compare`, `cmp_values`, `eq_rows`, `eq_pairs`, `Scalar.cmp`, hashes, `f64_compare_key`): the same, but
  -0.0 equals 0.0. It serves operators, GROUP BY, DISTINCT and joins.

In both, NaN equals only NaN with the same bits. `is_same_row` and `==` of scalars and columns tell the zeros apart,
since they ask whether one value can stand for the other.
The key functions map floats to integers in that order, with `f32` variants.
A binary search with `cmp_values` over rows that `cmp_rows` sorted works, because the second order refines the first.
Bounds in Parquet files leave NaN out, so on floats they can rule out only `=`.

## Growing a column

`Builder.new(type, capacity)`, then `push_null`, `push_int`, `push_str`, ..., `push_value`, `push_scalar`,
`push_from(column, i)`, `append(column, from, len)`, and `finish()`.
Each push looks up the layout. In a hot loop fill a `Vec` instead and wrap it:

    let v: Vec<i64> = Vec.filled(n, 0)
    let out: [i64] = v.slice_mut(0, n)
    for i in 0..n { out[i] = xs[i] + ys[i] }
    Column.new(.Int64, union_nulls(a.nulls, b.nulls), .I64(move v))

## Values as text

`Formatter` writes values exactly as arrow-rs 60.2.0's `ArrayFormatter` does, nested ones included.
Keep one for a whole column, since it remembers the time zone. Zones and dates come from `cal`.

    let f: Formatter = Formatter.new(FormatOptions.new())   // DataFusion's defaults: "NULL", durations in words
    f.push(mut out, column, i)?                             // fails { cal.Error }; arrow_message(e) has Arrow's prefix
    f.push_or_error(mut out, column, i)   f.text(column, i) // a failure becomes "ERROR: Cast error: ..."
    push_f64(mut out, x)   push_f32(mut out, x)   push_f16(mut out, x)

The `datafusion.format.*` patterns for dates and times are not supported.
The `.slt` runner rounds floats and decimals and writes `(empty)` by its own rules; those are not here.

## Speed

`blood bench -k col.`: batches of 8192 rows in cache, one thread, on a 16-core Arm Neoverse V1 (2026-12-23).
The machine was busy with other builds, but the 95th percentile was within 5% of the median, except for
`hash_columns` with nulls (18%).

| Kernel | ns per row |
|---|---|
| `take`, i64 / with 10% nulls / text of 4 to 15 bytes | 0.61 / 1.75 / 4.3 |
| `filter`, i64, keeping 10% / 50% / 98% | 0.18 / 0.82 / 1.30 |
| `filter`, text, keeping 50% | 2.3 |
| `hash_columns`, i64 / with nulls / text | 1.3 / 1.8 / 4.2 (each further i64 column: 1.1) |
| `compare` with a constant, i64 `<` / f64 `<` / text `=` | 0.21 / 0.68 / 1.3 |
| `compare` of two columns, i64 `<` | 0.28 |
| `eq_pairs`, i64 / with nulls / text | 1.1 / 2.3 / 7.8 |

Slow paths, one dispatch per row: `cmp_rows` and `eq_rows` everywhere, `compare` and `eq_pairs` on nested types and on
`I256` and intervals, `eq_pairs` on floats, and every `Builder.push_*`.
