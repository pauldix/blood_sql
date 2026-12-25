# The `parquet_io` package

Reads and writes Parquet files as `col` columns.
The package does no I/O: it reads from a byte slice (usually a mapped file) or asks a service for ranges of the file, and
writes to a byte vector.

## Reading

```blood
let f: parquet_io.ParquetFile = parquet_io.open(bytes, parquet_io.SchemaOptions {})?
let s: parquet_io.Source = f.source(bytes)          // Copy: a borrow of the bytes and of the parsed footer
let r: parquet_io.ColumnReader = parquet_io.ColumnReader.new(s, group, column, parquet_io.ReadOptions {})?
while r.rows_left > 0 {
    let c: col.Column = r.read(s, std.num.min(8192, r.rows_left))?
}
```

To read a file in ranges, provide a layer of `parquet_io.RangeReader`, whose `read(file, at, len, into)` appends bytes of the file
with the number `file`.
Open the file with `open_ranges(ranges, ..)` and make the source with `f.source_of(ranges)`, where `ranges` has that number and
the length of the file.
Everything else is the same.
With a byte slice, provide `parquet_io.NoRanges`.
`exec/ranges.blood` has the layer for open files.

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
Columns of a row group are encoded in parallel, so the slowest column limits the speed.
`WriteOptions.parallel_groups` collects and encodes several row groups at once
(`maximum_parallel_row_group_writers`), at the price of memory.
A caller with tasks of its own can call `WritePlan.encode_group` in each and pass the results to `append_group`
in order.

`WriteOptions` has the settings of `datafusion.execution.parquet.*`, with the same defaults;
`columns` overrides them for single columns, and `parse_compression`, `parse_encoding` and `parse_stats_level`
read the values as DataFusion spells them.

## Coverage

| Area | Supported |
|---|---|
| Types | All physical, logical and converted types, INT96, FLOAT16, decimals in all four storages, UUID; types restored from `ARROW:schema` |
| Nesting | Structs, maps, lists of any depth, and the legacy two-level lists |
| Encodings | PLAIN, dictionaries, RLE, BIT_PACKED, DELTA_BINARY_PACKED, DELTA_LENGTH_BYTE_ARRAY, DELTA_BYTE_ARRAY, BYTE_STREAM_SPLIT, ALP; pages V1 and V2 |
| Codecs | Snappy, gzip, zstd, brotli, LZ4 (Hadoop framing) and LZ4_RAW, reading and writing |
| Pruning | Statistics, page indexes, bloom filters, reading and writing |

## Encryption

`pkg/parquet_io/crypt.blood` has Parquet modular encryption with AES-GCM from `std.crypto`: one key for all or keys for
columns, encrypted or signed footers, and prefixes that identify a file.

* Reading: `open_locked` with `ReadKeys`.
  A wrong key, a changed byte, and a part that was moved to another place are errors, and no data is returned.
  With keys, a file that is not encrypted is an error too, because somebody may have put it there; arrow-rs reads it.
  A column whose key is missing fails when it is read; the other columns can be read.
* Writing: `ParquetWriter.encrypting` with `WriteOptions.encryption`.
  `ParquetWriter.new` refuses keys.
  If only some columns have keys, the others are not encrypted, as the format says.
* Nonces start at a random number for each file and count up.
  A key seals at most 2^32 parts of one file; nothing counts its uses over many files.
* SQL has DataFusion's options `format.crypto.file_encryption.*` and `format.crypto.file_decryption.*`, for `COPY`
  and `CREATE EXTERNAL TABLE`.
  A table with keys for reading only refuses `INSERT`, so that no unencrypted file gets among its files.
  Encryption factories (`factory_id`) do not exist.
* `Session.sql_encrypting` and `Database.sql_encrypting` can write encrypted files, and need `std.sys.Random`.
  The other functions that run statements read encrypted files, and fail when they should write one.
* `EXPLAIN` shows `***` for keys, and no error contains one.
  Types that hold keys do not derive `Show`.
* Page checksums are not written for encrypted pages, and not checked: the tag of each part covers more.
* `AES_GCM_CTR_V1` is an error, as in arrow-rs, because its pages have no tag, so that changed data would not be noticed.
  It could be read without a cipher of our own: the key stream starts with the tag of an empty message, and goes on
  with that of GCM.

## Missing

* The encryption algorithm `AES_GCM_CTR_V1`; see above.
  Bloom filters of encrypted columns are neither written nor used.
* LZO, column chunks in other files, and the variant, geometry and geography types as more than
  their storage.
* Writing unions and run-end encoded columns, size statistics, and content-defined chunks.
* Levels for zstd: Blood's encoder has only one, so the level is accepted and ignored.
  The brotli encoder is a fast one, and ignores its level too.

## Validation

`scripts/parquet_encryption.py` compares encrypted files with pyarrow in both directions, and reads those of
parquet-testing.
`scripts/parquet_compare.py` compares every value with pyarrow, and `scripts/parquet_gen.py` writes 214 files over
types, null rates, encodings, page versions and codecs.
Both scripts explain their arguments; `pkg/parquet_tool` is the program they drive.

* **Reading:** the generated files, the files in `parquet-testing` and those in the DataFusion checkout read the same
  as with pyarrow, with several batch sizes and row selections.
  The exceptions:
  * Two files have wrong page checksums, which the tool checks (`ReadOptions.check_crc`) and pyarrow by default
    does not.
  * One has nulls in a required column, and neither side reads it.
  * Two only we read.
  * Date64 columns keep their type here, while pyarrow returns days.
  * One INT96 time in `int96_from_spark.parquet` is too late for nanoseconds.
    It overflows to the same value as in DataFusion, and to another one in pyarrow.
* **Bad files:** all of `bad_data` gives errors.
  `parquet_tool fuzz` damages bytes of a file and decodes it, together with its indexes and bloom filters.
  Several million rounds gave no trap.
  A round's damage depends on seed plus round number, so give separate runs seeds that are further apart than the
  number of rounds; with seeds 1, 2, 3 they repeat each other.
* **Writing:** copies of all those files read the same in pyarrow and in this reader.
  The generated files were copied with the default settings and two others, and a subset of 58 with ten more
  (codecs, encodings, tiny pages, small dictionaries, checksums, no statistics).
  DuckDB also read the copies made with the default settings and those of the subset without errors.
  Two files are not copied: the broken one, and `large_string_map.brotli.parquet`, whose text needs a page over
  2 GiB.
  DuckDB does not read BYTE_STREAM_SPLIT for fixed-length types, and pyarrow does not read dictionary types from
  DELTA text encodings, so those have only been checked with the other one.
* **ALP:** pyarrow does not know it, so `scripts/parquet_alp.py` compares with the Python package of DataFusion 56:
  each side reads the other's files with the same bits, including NaNs and -0.0.

## Speed

TPC-H `lineitem` at SF 1 (6,001,215 rows, 205 MB, snappy, written by DuckDB), on a Graviton 3 with 16 cores, in ms.
Each number is the best of 6 to 15 runs, taken in turns, because other work kept the machine busy (load about 40);
expect the 8-thread numbers to be better on a quiet one.
"Codes" returns small dictionaries as codes (`keep_dictionaries`).
DuckDB has no way to only decode, so it runs a cheap aggregate over the column, and its times include that; it
reports times in whole ms.
GB/s counts the decoded columns in memory.

| Column | Type | ours 1T | codes 1T | pyarrow 1T | DuckDB 1T | ours 8T | pyarrow 8T | DuckDB 8T | Mrows/s 1T | GB/s 1T | GB/s 8T |
|---|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| l_orderkey | Int64 | 19.5 | 19.4 | 39.2 | 45.0 | 3.0 | 27.0 | 10.0 | 308 | 2.5 | 15.8 |
| l_partkey | Int64 | 43.8 | 43.9 | 53.2 | 58.0 | 7.0 | 41.0 | 13.0 | 137 | 1.1 | 6.9 |
| l_suppkey | Int64 | 8.6 | 8.5 | 17.4 | 21.0 | 1.2 | 42.3 | 8.0 | 696 | 5.6 | 38.4 |
| l_linenumber | Int64 | 9.4 | 8.1 | 13.5 | 16.0 | 1.5 | 44.0 | 6.0 | 636 | 5.1 | 32.4 |
| l_quantity | Decimal128(15, 2) | 6.1 | 4.4 | 14.4 | 15.0 | 1.0 | 32.4 | 6.0 | 984 | 15.7 | 97.0 |
| l_extendedprice | Decimal128(15, 2) | 42.1 | 42.1 | 57.1 | 59.0 | 6.1 | 30.1 | 12.0 | 142 | 2.3 | 15.8 |
| l_discount | Decimal128(15, 2) | 6.3 | 4.6 | 14.7 | 14.0 | 1.0 | 24.2 | 5.0 | 947 | 15.2 | 96.1 |
| l_tax | Decimal128(15, 2) | 6.3 | 4.6 | 14.7 | 14.0 | 1.2 | 21.3 | 5.0 | 945 | 15.1 | 81.4 |
| l_returnflag | Utf8View | 25.2 | 7.0 | 129.2 | 13.0 | 4.5 | 32.7 | 5.0 | 238 | 2.1 | 11.9 |
| l_linestatus | Utf8View | 27.1 | 8.9 | 127.6 | 14.0 | 4.1 | 33.3 | 4.0 | 221 | 2.0 | 13.1 |
| l_shipdate | Date32 | 5.4 | 4.3 | 12.8 | 31.0 | 0.8 | 22.0 | 8.0 | 1111 | 4.5 | 28.6 |
| l_commitdate | Date32 | 5.4 | 4.3 | 13.0 | 31.0 | 1.0 | 22.0 | 9.0 | 1115 | 4.5 | 24.0 |
| l_receiptdate | Date32 | 5.4 | 4.3 | 13.4 | 31.0 | 0.8 | 24.6 | 8.0 | 1120 | 4.5 | 30.4 |
| l_shipinstruct | Utf8View | 38.8 | 5.7 | 158.8 | 12.0 | 5.7 | 37.6 | 5.0 | 155 | 3.1 | 21.0 |
| l_shipmode | Utf8View | 23.8 | 4.9 | 138.9 | 12.0 | 3.4 | 35.4 | 4.0 | 252 | 3.1 | 21.5 |
| l_comment | Utf8View | 226.6 | 226.9 | 226.0 | 147.0 | 33.7 | 46.1 | 26.0 | 26 | 0.9 | 6.1 |
| all columns | | 504.4 | 406.4 | 995.9 | 595.0 | 67.7 | 271.8 | 92.0 | 12 | 2.3 | 17.1 |

All columns of the same file with other codecs:

| Codec | ours 1T | pyarrow 1T | DuckDB 1T | ours 8T | pyarrow 8T | DuckDB 8T |
|---|--:|--:|--:|--:|--:|--:|
| none | 234 | 755 | 380 | 31 | 182 | 70 |
| zstd | 581 | 1087 | 719 | 79 | 305 | 110 |

DuckDB is faster on text.
It keeps dictionary text as codes, which is what the "codes" column measures here, and it decodes `l_comment` in
two thirds of the time; there, snappy takes most of ours.

Since these measurements, a dictionary whose texts have at most 15 bytes gives them out as two whole words each
(`short_texts.blood`), once twice as many texts are wanted as it has.
Ten million texts of 3 to 7 bytes then take a quarter to a third less time on one thread.
PLAIN texts of which only some rows are wanted are copied without a jump for each row, if that is at least every eighth
(`copy_picked_text`): with half of the rows wanted, a query for one such column takes 15 % less time.

There are two snappy decoders: the library's, and one of our own (`unsnap.blood`) that hardly has branches.
Which one is faster depends on the data.
Ours takes 20 to 35 % less time for URLs, titles, search phrases and comments, but up to 20 % more where elements repeat in
regular ways, as in some number columns.
Neither the ratio of a page's sizes nor the lengths, distances and order of its first elements tell which one it will be.
A scan therefore times both on pages of each column (`snap_race.blood`).
Plain text goes to ours and everything else to the library, unless the other one took at least a tenth less time.
Both refuse the same damaged data, so the choice never changes a result.

Unpacked MB per second on one core of a Graviton 3, for pages of real files.
"C++" is Google's Snappy 1.3.1 for this processor, whose decoding loop ours follows:

| Pages | C++, clang 22 | C++, gcc 11 | Blood's library | `unsnap` |
|---|--:|--:|--:|--:|
| ClickBench `URL` | 2973 | 1866 | 1927 | 2879 |
| ClickBench `Title` | 2291 | 1597 | 1412 | 2247 |
| ClickBench `SearchPhrase` | 1841 | 1352 | 1089 | 1786 |
| TPC-H `l_comment` | 1763 | 1395 | 1128 | 1759 |
| TPC-H `o_comment` | 1980 | 1609 | 1266 | 1975 |
| TPC-H `l_extendedprice` | 1197 | 1113 | 1264 | 1190 |
| TPC-H `l_orderkey` | 2496 | 2357 | 2713 | 2272 |

A copy that needs no branch between literals and earlier output is what makes the difference.
Two elements for each check of the ends, and taking the tag after a copy from bytes that are already loaded, were slower.

Nullable and nested columns (2,000,000 rows, uncompressed, one thread):

| Column | ours | pyarrow |
|---|--:|--:|
| Int64, 10% null | 5.0 | 9.2 |
| Decimal128, 50% null | 3.4 | 11.7 |
| Dictionary text, 10% null | 11.2 | 48.1 |
| Plain text, 10% null | 26.2 | 41.9 |
| Date32, 10% null | 5.6 | 10.7 |
| List(Int64) | 31.0 | 28.6 |
| Struct(Decimal128, text) | 23.8 | 54.6 |

Writing the first 1,048,576 rows, all columns, from memory to memory (DuckDB: to `/dev/null`):

| Codec | ours 1T | pyarrow 1T | DuckDB 1T | ours 8T | ours 8T, 8 groups | DuckDB 8T |
|---|--:|--:|--:|--:|--:|--:|
| none | 182 | 368 | 460 | 58 | 33 | 119 |
| snappy | 298 | 453 | 561 | 129 | 51 | 113 |
| zstd | 470 | 554 | 765 | 220 | 100 | 157 |

DuckDB writes row groups of 122,880 rows, so "8 groups" (`row_group_rows=131072`, `parallel_groups=8`) is the one to
compare it with.
With a single group, `l_comment` alone takes most of the time.
pyarrow writes with one thread.

To repeat the measurements:

```sh
blood build pkg/parquet_tool -o pt
BLOOD_THREADS=1 ./pt bench lineitem.parquet 5            # add "keep" for codes, "only=COLUMN" for one column
BLOOD_THREADS=8 ./pt bench-write lineitem.parquet 5 compression=snappy
python3 -I scripts/parquet_bench_ref.py SITE DUCKDB THREADS lineitem.parquet
```
