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
    a.cmp_rows(i, b, j, SortOptions { descending, nulls_first })   a.eq_rows(i, b, j)
    a.eq_pairs(rows_a, b, rows_b, mut same)     // verify hash table hits a column at a time
    hash_columns([view Column], mut hashes)     c.hash_into(mut hashes)     c.digests()
    select(type, mask, a, b)?   is_null(a, len)   is_not_null(a, len)   c.true_rows()?
    c.scalar(i)  c.value(i)  s.to_column(n)?  s.cmp(t)?  s == t  s.hash()  Scalar.null(type)  Column.new_null(type, n)

Float order everywhere: NaN equals NaN and is the greatest, `-0.0 == 0.0`. `f64_key` maps floats to integers in that
order, which is handy for sort keys.

## Growing a column

`Builder.new(type, capacity)`, then `push_null`, `push_int`, `push_str`, ..., `push_value`, `push_scalar`,
`push_from(column, i)`, `append(column, from, len)`, and `finish()`.
Each push looks up the layout. In a hot loop fill a `Vec` instead and wrap it:

    let v: Vec<i64> = Vec.filled(n, 0)
    let out: [i64] = v.slice_mut(0, n)
    for i in 0..n { out[i] = xs[i] + ys[i] }
    Column.new(.Int64, union_nulls(a.nulls, b.nulls), .I64(move v))
