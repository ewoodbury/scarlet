# Scarlet input/output formats

A reference for JVM hosts that read or write CSV, NDJSON, and Parquet through Scarlet: the public
entry points, the options each takes, the type mappings, the resource behavior, the errors a host
can see, and a minimal example per format. Everything here is grounded in the current `main` tree;
file and line citations name the code.

## How a host depends on the I/O modules

The umbrella artifact `"com.ewoodbury" %% "scarlet"` brings in the API, SQL, and execution modules
and has no sources of its own; its POM depends on exactly those three
(`build.sbt:301-311`). It excludes the I/O modules. A host that reads or writes files adds the
modules it needs itself:

- `"com.ewoodbury" %% "scarlet-io"` — the CSV and NDJSON readers and writers
  (`build.sbt:202-210`).
- `"com.ewoodbury" %% "scarlet-parquet"` — the Parquet reader and writer, deliberately not a
  dependency of core, api, or sql (`build.sbt:212-224`).

Both depend only on `scarlet-api` and `scarlet-core` (`build.sbt:210`, `build.sbt:224`), so a host
can take the file I/O without pulling the execution engine's runtime into its dependency graph.
The repository publishes no remote registry: hosts resolve these artifacts after a local publish
(`sbt publishLocal`) while the version stays `0.1.0-SNAPSHOT`.

## CSV

The streaming CSV reader and writer live in `com.ewoodbury.scarlet.io` (`CsvReader.scala`,
`CsvWriter.scala`). Chunked reads go straight into typed column arrays with RFC 4180 quoting and
no dependency beyond the JDK
(`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/CsvReader.scala:11-30`).

### Entry points

`CsvReader` (`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/CsvReader.scala:31`):

| Method | Signature | Notes |
| --- | --- | --- |
| `read` | `(path: Path, schema: Vector[ColumnField], numPartitions: Int = 1, delimiter: Char = ',', hasHeader: Boolean = true, projection: Option[Vector[String]] = None): DistCollection[WideRow]` | path form; carries the defaults (`CsvReader.scala:36-42`) |
| `read` | `(in: InputStream, schema, numPartitions, delimiter, hasHeader, projection): DistCollection[WideRow]` | stream form; reads `in` to the end and closes it (`CsvReader.scala:47-55`) |
| `batches` | `(path, schema, chunkRows: Int = 4096, delimiter = ',', hasHeader = true, projection = None): CsvBatches` | path form of the larger-than-heap iterator (`CsvReader.scala:78-86`) |
| `batches` | `(in: InputStream, schema, chunkRows, delimiter, hasHeader, projection): CsvBatches` | stream form; the iterator closes `in` at the end of the stream or on `close` (`CsvReader.scala:91-99`) |
| `infer` | `(path: Path, delimiter: Char = ',', sampleRows: Int = 1000): Vector[ColumnField]` | path form; the first record is the header and supplies the names (`CsvReader.scala:125-130`) |
| `infer` | `(in: InputStream, delimiter, sampleRows): Vector[ColumnField]` | stream form; infers and closes `in` (`CsvReader.scala:133-143`) |

`read` materializes the file's columns into a `DistCollection[WideRow]` split into the requested
contiguous partitions; a file source is built when the collection is built. `batches` is the
larger-than-heap path: an `AutoCloseable` iterator of column chunks holding at most `chunkRows`
rows plus the parse buffers
(`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/CsvReader.scala:14-18`).

`CsvWriter` (`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/CsvWriter.scala:21`):

| Method | Signature | Notes |
| --- | --- | --- |
| `write` | `(collection: DistCollection[WideRow], path: Path, delimiter: Char = ',', includeHeader: Boolean = true): Unit` | path form; closes the output stream (`CsvWriter.scala:23-32`) |
| `write` | `(collection: DistCollection[WideRow], out: OutputStream, delimiter: Char, includeHeader: Boolean): Unit` | stream form; writes and flushes, `out` stays open — the caller owns it (`CsvWriter.scala:37-45`) |

The writer collects the collection in partition order and writes record by record through a
buffered UTF-8 writer, so memory stays bounded while the file grows. Quoting is minimal and RFC
4180: a field is quoted only when it holds the delimiter, a quote, a carriage return, or a line
feed, and an embedded quote doubles. A null writes the empty field, which reads back as a null.
Decimals write their plain scaled string; `Float64` and `Float32` write their shortest
round-trip form, and a non-finite value is refused — CSV has no token for it. Rows end with LF. An
empty collection writes nothing, header included, because the schema is only known from the rows
(`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/CsvWriter.scala:11-20`).

The delimiter must be a single ASCII character and cannot be a quote, CR, or LF
(`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/TextCodec.scala:24-32`).

### Schema inference

`infer` reads the header record for names and samples up to `sampleRows` data records to guess each
column's kind. The rule, per column over the non-empty sample values: all parse as `Int32` ->
`Int32`; else all as `Int64` -> `Int64`; else all `true`/`false` -> `Bool`; else all a strict
number shape -> `Float64`; else `Utf8`. A column with no present value is `Utf8`. Inference never
produces `Float32` or `Decimal`; pass an explicit schema for those
(`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/CsvReader.scala:19-23`).

### Batch iterator

`CsvBatches` is a public class extending `Iterator[Vector[WideInput]] with AutoCloseable`
(`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/CsvBatches.scala:19-24`). Each `next`
yields one `WideInput` per projected column — a column chunk with the schema's names — and the
iterator closes the underlying stream at the end of the stream and on `close`, so a failed chunk
read never leaks the file handle; after `close` it refuses further reads
(`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/CsvBatches.scala:14-16`). A `WideInput`
carries a public `name` and `length`
(`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/WideColumns.scala:85-88`); feed a
chunk to `DistCollection.ofColumns(chunk, numPartitions)`
(`modules/scarlet-api/src/main/scala/com/ewoodbury/scarlet/api/DistCollection.scala:633`) to run
actions on it.

## NDJSON

The streaming NDJSON reader and writer parse one JSON object per line straight into typed column
arrays, no dependency beyond the JDK
(`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/NdjsonReader.scala:11-24`).

### Entry points

`NdjsonReader` (`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/NdjsonReader.scala:25`):

| Method | Signature | Notes |
| --- | --- | --- |
| `read` | `(path: Path, schema: Vector[ColumnField], numPartitions: Int = 1, projection: Option[Vector[String]] = None): DistCollection[WideRow]` | path form (`NdjsonReader.scala:27-33`) |
| `read` | `(in: InputStream, schema, numPartitions, projection): DistCollection[WideRow]` | stream form; reads `in` to the end and closes it (`NdjsonReader.scala:36-44`) |
| `batches` | `(path, schema, chunkRows: Int = 4096, projection = None): NdjsonBatches` | path form of the larger-than-heap iterator (`NdjsonReader.scala:67-73`) |
| `batches` | `(in: InputStream, schema, chunkRows, projection): NdjsonBatches` | stream form; the iterator closes `in` at the end of the stream or on `close` (`NdjsonReader.scala:78-84`) |

The schema is explicit; there is no header and no inference. A missing key or a JSON `null` is a
null; a nested object or array under a projected key is refused with a clear message; unknown keys
are ignored. Blank lines are skipped; every other line must be exactly one JSON object
(`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/NdjsonReader.scala:11-24`, nested
refusal at `NdjsonReader.scala:20`). A
projection keeps its own column order. `NdjsonBatches` has the same shape as `CsvBatches`: a
public `Iterator[Vector[WideInput]] with AutoCloseable`
(`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/NdjsonBatches.scala:18-24`), closing
its stream at the end of the file and on `close` (`NdjsonBatches.scala:13-15`).

`NdjsonWriter` (`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/NdjsonWriter.scala:19`):

| Method | Signature | Notes |
| --- | --- | --- |
| `write` | `(collection: DistCollection[WideRow], path: Path): Unit` | path form; closes the output stream (`NdjsonWriter.scala:21-27`) |
| `write` | `(collection: DistCollection[WideRow], out: OutputStream): Unit` | stream form; writes and flushes, `out` stays open — the caller owns it (`NdjsonWriter.scala:29-36`) |

Keys are the row's field names in order, escaped as JSON strings; a null writes `null`, which
reads back as a null. Decimals write their plain scaled number; `Float64` and `Float32` write their
shortest round-trip form, and a non-finite value is refused — JSON has no token for it. An empty
collection writes nothing
(`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/NdjsonWriter.scala:11-18`).

## Parquet

The Parquet reader and writer live in `com.ewoodbury.scarlet.parquet`. The reader maps a file's
flat schema onto a declared `ColumnField` schema positionally: column count, names, and kinds must
agree, decimals down to precision and scale
(`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetReader.scala:10-21`).

### Entry points

`ParquetReader` (`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetReader.scala:23`) —
path forms only; the reader opens the file with a `RandomAccessFile`
(`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetReader.scala:77-79`):

| Method | Signature | Notes |
| --- | --- | --- |
| `read` | `(path: Path, schema: Vector[ColumnField], numPartitions: Int = 1, projection: Option[Vector[String]] = None, filter: Option[RowGroupFilter] = None): DistCollection[WideRow]` | materializes the whole file (`ParquetReader.scala:25-31`) |
| `batches` | `(path: Path, schema: Vector[ColumnField], projection: Option[Vector[String]] = None): ParquetBatches` | one column batch per row group, in file order; memory stays bounded by the largest row group (`ParquetReader.scala:61-67`) |

It reads uncompressed files with PLAIN or RLE_DICTIONARY values and v1 data pages. Compressed
files, v2 pages, dictionary-encoded files with other encodings, nested schemas, and DATE,
TIMESTAMP, or INT96 columns are refused by name
(`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetReader.scala:10-21`).
Dictionary-encoded FIXED decimals are read: the reader's dictionary path handles the FIXED case
with the leaf's type length and a named bounds check
(`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetFileReader.scala:148`,
`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetFileReader.scala:195-201`,
`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/PlainCodecs.scala:160-161`) —
the behavior merged with assignment 128 (#993).

`ParquetBatches` is a public `Iterator[Vector[WideInput]] with AutoCloseable`, one entry per
projected column per row group
(`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetBatches.scala:14-19`);
it closes the file at the end of the file and on `close`, and a decode failure closes it too
(`ParquetBatches.scala:8-11`).

### Row-group filter pushdown

`RowGroupFilter` (`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetFormat.scala:194-215`)
is a public predicate for `read` (`batches` takes no filter): `IntRange(column, low, high)` keeps a group only
when its integer-like column can hold a value in `[low, high]`, and `NotNull(column)` keeps a group
only when its column is not entirely null. The constructors are `RowGroupFilter.between(column,
low, high)` and `RowGroupFilter.notNull(column)`
(`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetFormat.scala:217-226`).
Skipping happens strictly from row-group statistics — `ColumnStatistics(name, numRows, nullCount,
min, max)` with `allNull`
(`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetFormat.scala:178-189`) —
so a filter never changes the result: a group is read whenever the file does not prove it empty
(`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetFormat.scala:191-193`).
Min/max statistics exist for integer-like columns (Int32, Int64, or a decimal, compared as
unscaled longs); absent values mean "the file does not say", never zero
(`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetFormat.scala:173-177`).

### Writer

`ParquetWriter` (`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetWriter.scala:27`):

| Method | Signature | Notes |
| --- | --- | --- |
| `write` | `(collection: DistCollection[WideRow], path: Path, rowGroupRows: Int = 65536): Unit` | path form; closes the output stream (`ParquetWriter.scala:29-37`) |
| `write` | `(collection: DistCollection[WideRow], out: OutputStream, rowGroupRows: Int): Unit` | stream form; writes and flushes, `out` stays open — the caller owns it (`ParquetWriter.scala:42-49`) |

The writer collects the rows in partition order and writes an uncompressed, PLAIN-encoded file
with every column OPTIONAL, definition levels RLE-encoded, one data page per column per row group,
and per-column statistics — null count everywhere, min/max for the ordered integer-like and text
kinds; float and boolean columns carry no bound. Memory holds the collected rows and the assembled
file, which is the writer's documented bound
(`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetWriter.scala:14-26`).
The schema comes from the collection's first row, so an empty collection is refused, and rows must
agree on their schema (`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetWriter.scala:47-59`).
Decimals ride INT32 up to precision 9 and INT64 above it; precision above 18 is refused
(`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetWriter.scala:22-25`).

## Type mappings

### Text formats (CSV and NDJSON)

Both text formats share one kind set, dispatched through the same column builders
(`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/FieldConverter.scala:27-96`):

| `ColumnKind` | CSV reading | CSV writing | NDJSON |
| --- | --- | --- | --- |
| `Int32` | strict Int32 grammar | plain integer | JSON number |
| `Int64` | strict Int64 grammar | plain integer | JSON number |
| `Float32` | strict float grammar, one string per value for the JDK parser | shortest round-trip form | JSON number |
| `Float64` | strict double grammar | shortest round-trip form | JSON number |
| `Bool` | `true`/`false` only | `true`/`false` | JSON boolean |
| `Utf8` | raw field text | minimally quoted field | JSON string |
| `Decimal(precision, scale)` | plain scaled decimal | plain scaled string | JSON number |

An empty CSV field is a null for every kind
(`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/CsvReader.scala:25-26`); a missing
NDJSON key or a JSON `null` is a null. Inference never produces `Float32` or `Decimal` — pass an
explicit schema for those
(`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/CsvReader.scala:20-24`). A `NaN` or
infinite float is refused by both text writers with a `row R, column C: ... has no CSV form` /
`... has no JSON form` message
(`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/CsvWriter.scala:85-96`,
`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/NdjsonWriter.scala:63-74`).

### Parquet

The reader maps a leaf's physical type, conversion, and logical annotation onto one `ColumnKind`,
or refuses it by name (`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetFormat.scala:103-135`):

| File leaf | `ColumnKind` |
| --- | --- |
| `BOOLEAN` | `Bool` |
| `INT32` (with `INT(8)`, `INT(16)`, `INT(32)`, or an `INTEGER` annotation) | `Int32` |
| `INT64` (with `INT(64)` or an `INTEGER` annotation) | `Int64` |
| `FLOAT` | `Float32` |
| `DOUBLE` | `Float64` |
| `BYTE_ARRAY` with a `UTF8` conversion or `STRING` annotation | `Utf8` |
| `INT32`/`INT64`/`FIXED_LEN_BYTE_ARRAY` with a `DECIMAL` annotation | `Decimal(precision, scale)` |

Refused by name, each an `IllegalArgumentException`
(`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetFormat.scala:107-134`):
`DATE` (INT32 with a date annotation), `TIMESTAMP` (INT64 with a timestamp annotation),
`FIXED_LEN_BYTE_ARRAY` without a decimal annotation, `BYTE_ARRAY` without a UTF8 or STRING
annotation, the deprecated `INT96`, and any other physical type. A decimal leaf is validated:
scale present and within precision, INT32 decimals up to precision 9, INT64 and FIXED decimals up
to precision 18, and a FIXED length between the digits the precision needs and 8 bytes
(`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetFormat.scala:140-168`).

The writer writes every supported kind: INT32 up to precision 9, INT64 above it and up to
precision 18 for decimals, FLOAT, DOUBLE, BOOLEAN, BYTE_ARRAY with a UTF8 annotation for text, and
PLAIN values for all of them
(`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetWriter.scala:105-132`).

## Resource behavior

- **Reader streams.** The stream passed to any `read` or `infer` entry point is closed when the
  read finishes or fails, including a failed schema check
  (`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/CsvReader.scala:25`,
  `modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/CsvReader.scala:210`).
- **Batch iterators.** A `batches` iterator closes its stream at the end of the stream and on
  `close`; an early `close` refuses further reads
  (`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/CsvBatches.scala:14-16`,
  `modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/NdjsonBatches.scala:14-17`,
  `modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetBatches.scala:14-18`).
  A failed chunk read closes the iterator itself, so the file handle never leaks.
- **Writer streams.** The path form of every writer closes its output stream; the
  `OutputStream` form writes and flushes but leaves the stream open — the caller owns it
  (`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/CsvWriter.scala:33-35`,
  `modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/NdjsonWriter.scala:29`,
  `modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetWriter.scala:40-41`).
- **Bounded memory.** CSV and NDJSON `batches` hold at most `chunkRows` rows plus the parse
  buffers; Parquet `batches` holds one row group at a time. The writers collect their collection
  driver-side before writing (that is their documented bound), then stream the file out record by
  record or page by page.

## Errors a host can see

Parse and validation failures are `IllegalArgumentException`s with messages that name the record,
line, or column:

- CSV: `line N: record has X fields, the schema has Y`, `line N: unterminated quoted field`,
  `line N: unexpected text after the closing quote`
  (`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/CsvScanner.scala:50-52`,
  `modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/CsvScanner.scala:88`,
  `modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/CsvScanner.scala:132`); a malformed
  value is `'$value' is not true or false` or `not a number`
  (`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/FieldConverter.scala:82`,
  `modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/FieldConverter.scala:121`); header
  problems are `the header record is empty` or `the file has no header record to infer from`
  (`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/CsvReader.scala:149-151`).
- NDJSON: `line N: <message>` (`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/NdjsonParser.scala:267`);
  a nested value under a projected key is refused with a clear message
  (`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/NdjsonReader.scala:20`).
- Projection and schema: `projection column 'X' is not in the schema`, `a schema needs at least
  one column`, `schema column names must be unique`
  (`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/ColumnBuilders.scala:181-193`,
  `modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/NdjsonSchema.scala:21-31`).
- Parquet: the refused types named above, plus structural errors — `the file ends inside a page
  header`, `the page header exceeds the read window`, `v2 data pages are not supported`
  (`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetFileReader.scala:112-128`) —
  and positional schema mismatches — `the file has N columns, the schema declares M`, `column 'X'
  is KIND in the file, the schema expects KIND`
  (`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetReader.scala:82-96`).
- Iterator and cursor misuse: `the batch iterator is closed` (`IllegalStateException`) and
  `no more batches` (`NoSuchElementException`)
  (`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/CsvBatches.scala:30`,
  `modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/CsvBatches.scala:35`).
- An `IOException` from the underlying stream propagates; a failed chunk read closes the iterator
  first (`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/CsvBatches.scala:52-58`).

## Examples

Minimal public-API usage per format, in the style of the `externaluser` suites.

### CSV

```scala
import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.WideInput
import com.ewoodbury.scarlet.io.{CsvReader, CsvWriter}

// Infer a schema from the header and a sample, then read the file.
val schema = CsvReader.infer(path)
val rows = CsvReader.read(path, schema).collect()

// Write a collection back; the path form closes the file.
val original = DistCollection.ofColumns(
  Vector(
    WideInput.ints("id", Array(1, 2)),
    WideInput.nullableStrings("name", Array("ada", "bob, \"x\""), Array(true, true)),
  ),
  1,
)
CsvWriter.write(original, path)

// Stream a large file in chunks; the iterator closes the stream.
val iterator = CsvReader.batches(path, schema, chunkRows = 1024)
try iterator.foreach { chunk =>
  val _ = DistCollection.ofColumns(chunk, 1).count()
}
finally iterator.close()
```

### NDJSON

```scala
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}
import com.ewoodbury.scarlet.io.{NdjsonReader, NdjsonWriter}

val schema = Vector(
  ColumnField("id", ColumnKind.Int32),
  ColumnField("name", ColumnKind.Utf8),
)
// Explicit schema only: no header, no inference.
val rows = NdjsonReader.read(path, schema)
NdjsonWriter.write(rows, path)
```

### Parquet

```scala
import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind, WideInput}
import com.ewoodbury.scarlet.parquet.{ParquetReader, ParquetWriter, RowGroupFilter}

val schema = Vector(ColumnField("id", ColumnKind.Int32))
val collection = DistCollection.ofColumns(Vector(WideInput.ints("id", (1 to 10).toArray)), 1)
ParquetWriter.write(collection, path, rowGroupRows = 4)

// Read the whole file, skipping row groups the statistics prove empty.
val all = ParquetReader.read(path, schema, filter = Some(RowGroupFilter.between("id", 5, 10)))

// Or stream one row group at a time.
val iterator = ParquetReader.batches(path, schema)
try iterator.foreach { chunk =>
  val _ = DistCollection.ofColumns(chunk, 1).count()
}
finally iterator.close()
```
