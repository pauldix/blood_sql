# The `col` package

The types are final enough to build on: `types.blood`, `column.blood`, `int_types.blood`, `error.blood`.
Read the rules at the top of `column.blood` first, above all that `Column.nulls` is the whole truth about nulls.

## Being written now, with these names

    // bits.blood
    Bits.filled(len, value) -> Bits        b.get(i)  b.set(i, value)  b.count() -> u64 (ones)
    b.and(c)  b.or(c)  b.not()  b.slice(from, len)
    // i128.blood, i256.blood (the same names on both)
    a.wrapping_add(b)  sub  mul  neg       a.checked_add(b) fails { Error }  sub mul div rem neg
    a.cmp(b)  a < b    I128.pow10(n)       I128.from_f64(x)  a.to_f64()  a.to_i64() -> Option<i64>
    I128.parse_decimal(text, scale)        a.push_decimal(mut out, scale)
    // kernels: each works on every layout
    c.take([u32])  c.take_opt(rows: [u32], valid: Option<Bits>)  c.filter(Bits)  c.slice(from, len)
    concat([view Column])  select(mask: Bits, a: Arg, b: Arg, len)
    c.eq_rows(i, d, j)  c.cmp_rows(i, d, j)  SortOptions { descending, nulls_first }
    hash_columns(columns, mut hashes: [u64])
    // scalars and text
    c.scalar(i) -> Scalar   s.to_column(n) -> Column   c.push_value(mut out, i)   "$data_type"
    // builders
    Builder.new(data_type, capacity)  push_null  push_int  push_str  push_scalar  push_from(column, i)  finish
