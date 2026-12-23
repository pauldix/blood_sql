# The `parquet_io` package

Reads and writes Parquet files as `col` columns.
The package does no I/O: it reads from a byte slice (usually a mapped file) and writes to a byte vector.

## Reading

```blood
let f: parquet_io.ParquetFile = parquet_io.open(bytes, parquet_io.SchemaOptions {})?
let s: parquet_io.Source = f.source(bytes)          // Copy: a borrow of the bytes and of the parsed footer
let r: parquet_io.ColumnReader = parquet_io.ColumnReader.new(s, group, column, parquet_io.ReadOptions {})?
while r.rows_left > 0 {
    let c: col.Column = r.read(s, std.num.min(8192, r.rows_left))?
}
```

`ParquetFile` owns its data, so it can be cached apart from the mapped bytes.
A `Source` can be used by any number of threads at once; each thread has readers of its own.
A reader covers one top-level column of one row group, so work can be split by row group, by column or both.

| What | How |
|---|---|
| Schema | `f.schema.schema` (`col.Schema`); `f.schema.nodes[i]` is top-level column `i`, with `first_leaf` and `leaf_count` |
| Row groups | `f.meta.row_groups[g]`: `num_rows`, `columns[leaf]` (sizes, encodings, statistics), `sorting` |
| Several columns together | `RowGroupReader.new(s, g, columns, opts)?`, then `next(s, n)?` gives `Option<col.Batch>` |
| Late materialization | `r.read_selected(s, n, rows)?` passes over the next `n` rows and returns those listed; `r.skip(s, n)?` returns none |
| Dictionary codes | `r.read_codes(s, n)?` gives `Option<Codes>`, with `r.dictionary(s)` for the values while `dictionary_id` stays the same |
| Small dictionaries | `ReadOptions { keep_dictionaries: true }` returns `Dictionary(UInt32, _)` columns where the dictionary is no larger than the batch |
| Pruning row groups | `f.group_bounds(leaf)?`: `min`, `max` and `null_count` as columns with one row for each row group; null means unknown |
| Pruning pages | `s.page_rows(g, leaf)?` (first row of each page) and `s.page_bounds(g, leaf)?` |
| Bloom filters | `s.bloom_filter(g, leaf)?`, `f.bloom_hashes(leaf, values)?`, `Bloom.may_contain(hash)` |

Skipped rows are cheap: a page in which no row is wanted is not even decompressed.
This makes pruning by the page index a matter of calling `skip` for the pages that cannot match.

Bounds may be shortened text, so they answer `min` and `max` queries only where `Bounds.exact` is set.

`SchemaOptions` holds DataFusion's reading options: `view_types` (`schema_force_view_types`, on),
`binary_as_string`, `int96_unit` (`coerce_int96`) and `skip_arrow_schema`.
`narrow_decimals` reads decimals of at most 18 digits that are stored as integers as `Decimal64`.

A malformed file gives an `Error`, never a trap.

## Writing

```blood
let w: parquet_io.ParquetWriter = parquet_io.ParquetWriter.new(move schema, parquet_io.WriteOptions {})?
for b in move batches {
    w.write(move b)?                 // encodes full row groups, columns in parallel
    store(w.take_bytes())
}
w.finish()?
store(w.take_bytes())
```

The writer needs the `std.tasks.Tasks` service.
To encode several row groups at once, call `WritePlan.encode_group` from several tasks and pass the results
to `append_group` in order.

`WriteOptions` has the settings of `datafusion.execution.parquet.*`, with the same defaults;
`columns` overrides them for single columns, and `parse_compression`, `parse_encoding` and `parse_stats_level`
read the values as DataFusion spells them.
