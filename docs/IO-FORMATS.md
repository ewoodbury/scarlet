# Scarlet input/output formats

A reference for JVM hosts that read or write CSV, NDJSON, and Parquet through Scarlet: the public
entry points, the options each takes, the type mappings, the resource behavior, the errors a host
can see, and a minimal example per format. Everything here is grounded in the current `main` tree;
file and line citations name the code.

## How a host depends on the I/O modules

The umbrella artifact `"com.ewoodbury" %% "scarlet"` brings in the API, SQL, and execution modules
and has no sources of its own; its POM depends on exactly those three
(`build.sbt:494-504`). It excludes the I/O modules. A host that reads or writes files adds the
modules it needs itself:

- `"com.ewoodbury" %% "scarlet-io"` — the CSV and NDJSON readers and writers
  (`build.sbt:338-357`).
- `"com.ewoodbury" %% "scarlet-parquet"` — the Parquet reader and writer, deliberately not a
  dependency of core, api, or sql (`build.sbt:359-378`).

Both depend only on `scarlet-api` and `scarlet-core` (`build.sbt:357`, `build.sbt:378`), so a host
can take the file I/O without pulling the execution engine's runtime into its dependency graph.
The repository publishes no remote registry: hosts resolve these artifacts after a local publish
(`sbt publishLocal`) while the version stays `0.1.0-SNAPSHOT`.

## CSV

The streaming CSV reader and writer live in `com.ewoodbury.scarlet.io` (`CsvReader.scala`,
`CsvWriter.scala`). Chunked reads go straight into typed column arrays with RFC 4180 quoting and
no dependency beyond the JDK
(`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/CsvReader.scala:10-31`).

### Entry points

`CsvReader` (`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/CsvReader.scala:32`):

| Method | Signature | Notes |
| --- | --- | --- |
| `read` | `(path: Path, schema: Vector[ColumnField], delimiter: Char = ',', hasHeader: Boolean = true, projection: Option[Vector[String]] = None): Dataset[Row]` | path form; carries the defaults (`CsvReader.scala:39-46`) |
| `read` | `(in: InputStream, schema: Vector[ColumnField]): Dataset[Row]` | stream form; one partition, comma separator, a header row, every column; reads `in` to the end and closes it (`CsvReader.scala:52`) |
| `batches` | `(path, schema, chunkRows: Int = 4096, delimiter = ',', hasHeader = true, projection = None): Iterator[Vector[Column]] & AutoCloseable` | path form of the larger-than-heap iterator (`CsvReader.scala:120-128`) |
| `batches` | `(in: InputStream, schema, chunkRows, delimiter, hasHeader, projection): Iterator[Vector[Column]] & AutoCloseable` | stream form; the iterator closes `in` at the end of the stream or on `close` (`CsvReader.scala:133-142`) |
| `infer` | `(path: Path, delimiter: Char = ',', sampleRows: Int = 1000): Vector[ColumnField]` | path form; the first record is the header and supplies the names (`CsvReader.scala:126-131`) |
| `infer` | `(in: InputStream, delimiter, sampleRows): Vector[ColumnField]` | stream form; infers and closes `in` (`CsvReader.scala:133-144`) |

`read` materializes the file's columns into a `Dataset[Row]` in one partition; a file source is built when the collection is built. `batches` is the
larger-than-heap path: an `AutoCloseable` iterator of column chunks holding at most `chunkRows`
rows plus the parse buffers
(`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/CsvReader.scala:14-18`).

`CsvWriter` (`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/CsvWriter.scala:23`):

| Method | Signature | Notes |
| --- | --- | --- |
| `write` | `(collection: Dataset[Row], path: Path, delimiter: Char = ',', includeHeader: Boolean = true): Unit` | path form; closes the output stream (`CsvWriter.scala:25-34`) |
| `write` | `(collection: Dataset[Row], out: OutputStream, delimiter: Char, includeHeader: Boolean): Unit` | stream form; writes and flushes, `out` stays open — the caller owns it (`CsvWriter.scala:36-65`) |

The writer collects the collection in partition order and writes record by record through a
buffered UTF-8 writer, so memory stays bounded while the file grows. Quoting is minimal and RFC
4180: a field is quoted only when it holds the delimiter, a quote, a carriage return, or a line
feed, and an embedded quote doubles. A null writes the empty field, which reads back as a null.
Decimals write their plain scaled string; `Float64` and `Float32` write their shortest
round-trip form, and a non-finite value is refused — CSV has no token for it. `Date` writes
`YYYY-MM-DD` and `Timestamp` writes `YYYY-MM-DDTHH:MM:SS[.ffffff]`, the fraction only when
non-zero as exactly six digits; a year outside 0001..9999 is refused. Rows end with LF. An empty
collection writes nothing, header included, because the schema is only known from the rows
(`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/CsvWriter.scala:10-21`;
`TemporalCodec.scala:6-14`, `:45-69`, `:82-86`).

The delimiter must be a single ASCII character and cannot be a quote, CR, or LF
(`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/TextCodec.scala:24-32`).

### Schema inference

`infer` reads the header record for names and samples up to `sampleRows` data records to guess each
column's kind. The rule, per column over the non-empty sample values: all parse as `Int32` ->
`Int32`; else all as `Int64` -> `Int64`; else all `true`/`false` -> `Bool`; else all a strict
number shape -> `Float64`; else `Utf8`. A column with no present value is `Utf8`. Inference never
produces `Float32`, `Decimal`, `Date`, or `Timestamp`; pass an explicit schema for those
(`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/CsvReader.scala:19-24`).

### Batch iterator

`batches` returns an `Iterator[Vector[Column]] & AutoCloseable`. Each `next`
yields one `Column` per projected column — a column chunk with the schema's names — and the
iterator closes the underlying stream at the end of the stream and on `close`, so a failed chunk
read never leaks the file handle; after `close` it refuses further reads
(`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/CsvReader.scala:120-142`). A `Column`
exposes its `name` publicly
(`modules/scarlet-api/src/main/scala/com/ewoodbury/scarlet/api/Column.scala:13-18`); feed a
chunk to `Dataset.fromColumns(chunk)`
(`modules/scarlet-api/src/main/scala/com/ewoodbury/scarlet/api/Dataset.scala:292-293`) to run
actions on it.

## NDJSON

The streaming NDJSON reader and writer parse one JSON object per line straight into typed column
arrays, no dependency beyond the JDK
(`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/NdjsonReader.scala:10-24`).

### Entry points

`NdjsonReader` (`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/NdjsonReader.scala:25`):

| Method | Signature | Notes |
| --- | --- | --- |
| `read` | `(path: Path, schema: Vector[ColumnField], projection: Option[Vector[String]] = None): Dataset[Row]` | path form, one partition (`NdjsonReader.scala:36-40`) |
| `read` | `(in: InputStream, schema: Vector[ColumnField]): Dataset[Row]` | stream form, one partition and every column; reads `in` to the end and closes it (`NdjsonReader.scala:44`) |
| `batches` | `(path, schema, chunkRows: Int = 4096, projection = None): Iterator[Vector[Column]] & AutoCloseable` | path form of the larger-than-heap iterator (`NdjsonReader.scala:99-107`) |
| `batches` | `(in: InputStream, schema, chunkRows, projection): Iterator[Vector[Column]] & AutoCloseable` | stream form; the iterator closes `in` at the end of the stream or on `close` (`NdjsonReader.scala:110-117`) |

The schema is explicit; there is no header and no inference. A missing key or a JSON `null` is a
null; a nested object or array under a projected key is refused with a clear message; unknown keys
are ignored. Blank lines are skipped; every other line must be exactly one JSON object
(`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/NdjsonReader.scala:19-23`, nested
refusal at `NdjsonReader.scala:20`). A
projection keeps its own column order. The `batches` iterator has the same shape as the CSV
one: an `Iterator[Vector[Column]] & AutoCloseable`
(`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/NdjsonReader.scala:99-117`), closing
its stream at the end of the file and on `close`.

`NdjsonWriter` (`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/NdjsonWriter.scala:21`):

| Method | Signature | Notes |
| --- | --- | --- |
| `write` | `(collection: Dataset[Row], path: Path): Unit` | path form; closes the output stream (`NdjsonWriter.scala:23-29`) |
| `write` | `(collection: Dataset[Row], out: OutputStream): Unit` | stream form; writes and flushes, `out` stays open — the caller owns it (`NdjsonWriter.scala:32-48`) |

Keys are the row's field names in order, escaped as JSON strings; a null writes `null`, which
reads back as a null. Decimals write their plain scaled number; `Float64` and `Float32` write their
shortest round-trip form, and a non-finite value is refused — JSON has no token for it. `Date`
writes its `YYYY-MM-DD` JSON string and `Timestamp` its
`YYYY-MM-DDTHH:MM:SS[.ffffff]` JSON string, the fraction only when non-zero; a year outside
0001..9999 is refused. An empty collection writes nothing
(`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/NdjsonWriter.scala:10-20`;
`TemporalCodec.scala:6-14`, `:45-69`, `:82-86`).

## Parquet

The Parquet reader and writer live in `com.ewoodbury.scarlet.parquet`. The reader maps a file's
flat schema onto a declared `ColumnField` schema positionally: column count, names, and kinds must
agree, decimals down to precision and scale
(`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetReader.scala:9-23`).

### Entry points

`ParquetReader` (`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetReader.scala:24`) —
path forms only; the reader opens the file with a `RandomAccessFile`
(`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetReader.scala:103-105`):

| Method | Signature | Notes |
| --- | --- | --- |
| `read` | `(path: Path, schema: Vector[ColumnField], projection: Option[Vector[String]] = None, filter: Option[RowGroupFilter] = None): Dataset[Row]` | materializes the whole file in one partition (`ParquetReader.scala:26-30`) |
| `batches` | `(path: Path, schema: Vector[ColumnField], projection: Option[Vector[String]] = None): Iterator[Vector[Column]] & AutoCloseable` | one column batch per row group, in file order; memory stays bounded by the largest row group (`ParquetReader.scala:45-51`) |

It reads files compressed with UNCOMPRESSED, SNAPPY, or ZSTD, with v1 and v2 data pages. The
encodings are PLAIN, the dictionary encodings, RLE for booleans, the three delta encodings and
BYTE_STREAM_SPLIT. A TIMESTAMP(NANOS) or INT96 value must be a whole number of microseconds.

Structs, lists and maps at any depth up to 64 read as `ColumnKind.Struct`, `ColumnKind.List` and
`ColumnKind.Map`, with the list layouts of old writers. A query can select them, filter other
columns next to them, sort by other columns, count them, test them for null, and join rows that
carry them, and SQL reads inside them ([SQL-REFERENCE.md](SQL-REFERENCE.md#structs-lists-and-maps)).
It cannot yet compare them or group by them, and says so. A file with such a column loses page skipping, not row-group skipping. A query that uses only `s.a`, one field of the elements of a list, or the size of a list reads only the columns of the file that it needs for that.

A TIME column, a decimal of more than 18 digits, and a codec not named here cannot be read. The
file still opens, and a query that uses such a column fails with the reason. A bare `BYTE_ARRAY`
leaf reads as `Binary` and a `FIXED_LEN_BYTE_ARRAY(16)` leaf reads as `Uuid`, whether bare or
annotated with the logical UUID type; a DATE leaf reads as days since 1970-01-01 and a TIMESTAMP
leaf as microseconds, with MILLIS scaled by an exact x1000
(`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetReader.scala:9-23`).
The reader also exposes `source(path, fields): TableSource`, a lazy scan over the file that honors
projection and limit (`ParquetReader.scala:33-37`).

`source(path)`, `source(paths)` and `schema(path)` need no declared schema. In Java these are
`Parquet.scan(path)`, `Parquet.scan(paths)` and `Parquet.columns(path)`.

- A folder means all files below it that end in `.parquet`, sorted by their path. Files and folders
  whose names start with `_` or `.` are skipped, and links to other folders are not followed.
- The first file gives the column names, kinds and order. Every other file must have the same names
  and kinds, in any order. A file that differs is refused, with both file names and the column.
- The list of files is made once, when the source is made. A file that is gone when a query runs
  fails the query, and a file that is added later needs a new source.
- A folder without such files, a partition folder such as `day=2026-01-01`, and a file with a column
  that the reader does not map are refused by name. There are no wildcards.

Dictionary-encoded FIXED decimals are read: the reader's dictionary path handles the FIXED case
with the leaf's type length and a named bounds check
(`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetFileReader.scala:148`,
`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetFileReader.scala:195-201`,
`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/PlainCodecs.scala:160-161`) —
the behavior merged with assignment 128 (#993).

`batches` returns an `Iterator[Vector[Column]] & AutoCloseable`, one entry per
projected column per row group
(`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetReader.scala:45-51`);
it closes the file at the end of the file and on `close`, and a decode failure closes it too.

### Row-group filter pushdown

`RowGroupFilter` (`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetFormat.scala:26-64`)
is a public predicate for `read` (`batches` takes no filter): `IntRange(column, low, high)` keeps a group only
when its integer-like column can hold a value in `[low, high]`, and `NotNull(column)` keeps a group
only when its column is not entirely null. The constructors are `RowGroupFilter.between(column,
low, high)` and `RowGroupFilter.notNull(column)`
(`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetFormat.scala:52-57`).
Skipping happens strictly from row-group statistics — `ColumnStatistics(name, numRows, nullCount,
min, max)` with `allNull`
(`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetFormat.scala:10-19`) —
so a filter never changes the result: a group is read whenever the file does not prove it empty
(`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetFormat.scala:22-25`).
Min/max statistics exist for integer-like columns (Int32, Int64, or a decimal, compared as
unscaled longs); absent values mean "the file does not say", never zero
(`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetFormat.scala:5-8`).

### Writer

`ParquetWriter` (`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetWriter.scala:28`):

| Method | Signature | Notes |
| --- | --- | --- |
| `write` | `(collection: Dataset[Row], path: Path, rowGroupRows: Int = 65536, compression: ParquetCompression = Uncompressed): Unit` | path form; writes to a temporary sibling file and renames it into place only on success (`ParquetWriter.scala:42-66`) |
| `write` | `(collection: Dataset[Row], out: OutputStream, rowGroupRows: Int): Unit` | stream form; uncompressed, writes and flushes, `out` stays open — the caller owns it (`ParquetWriter.scala:69-75`) |
| `write` | `(collection: Dataset[Row], out: OutputStream, rowGroupRows: Int, compression: ParquetCompression): Unit` | stream form with a codec; writes and flushes, `out` stays open (`ParquetWriter.scala:82-90`) |

`ParquetCompression` is `Uncompressed`, `Snappy`, or `Zstd`
(`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetCompression.scala:10-16`).
The writer collects the rows in partition order and writes every column OPTIONAL, definition
levels RLE-encoded, with per-column statistics — null count everywhere, min/max for the ordered
integer-like and text kinds; float and boolean columns carry no bound. A row group of at most
20000 rows is one data page; a low-cardinality integer, decimal, text, or binary chunk also gets
one PLAIN dictionary page and an `RLE_DICTIONARY` data page when that encoding is smaller than
PLAIN, and each chunk records a ColumnIndex and an OffsetIndex. Floats and booleans stay PLAIN.
Rows are written one row group at a time, so memory holds one group plus its page buffers
(`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetWriter.scala:13-27`).
The schema comes from the collection's first row, so an empty collection is refused, and rows must
agree on their schema (`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetWriter.scala:30-40`,
`:134`). Decimals ride INT32 up to precision 9 INT64 up to precision 18, and 16 bytes
above it. The reader refuses a decimal above precision 18, so cast a sum to `decimal(18, s)` to
read it back. Dates ride INT32 day counts annotated DATE and timestamps INT64 micros annotated TIMESTAMP_MICROS, without a time zone.
Binary columns write bare `BYTE_ARRAY` values and UUID columns write
`FIXED_LEN_BYTE_ARRAY(16)` values annotated with the logical UUID type; `Time` columns are refused
by name (`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetWriter.scala:30-40`).

Structs, lists and maps are written with the standard three-level list and map layouts, so DuckDB
and PyArrow read them back (`LeafWrite.scala`, `TestParquetNestedWrite`). Every field and element is
optional and every map key is required. Each leaf inside them has its own statistics.

## Type mappings

### Text formats (CSV and NDJSON)

Both text formats share one kind set, dispatched through the same column builders
(`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/FieldConverter.scala:25-132`):

| `ColumnKind` | CSV reading | CSV writing | NDJSON |
| --- | --- | --- | --- |
| `Int32` | strict Int32 grammar | plain integer | JSON number |
| `Int64` | strict Int64 grammar | plain integer | JSON number |
| `Float32` | strict float grammar, one string per value for the JDK parser | shortest round-trip form | JSON number |
| `Float64` | strict double grammar | shortest round-trip form | JSON number |
| `Bool` | `true`/`false` only | `true`/`false` | JSON boolean |
| `Utf8` | raw field text | minimally quoted field | JSON string |
| `Decimal(precision, scale)` | plain scaled decimal | plain scaled string | JSON number |
| `Date` | `YYYY-MM-DD` (`TemporalCodec.day`) | `YYYY-MM-DD` | JSON string |
| `Timestamp` | `YYYY-MM-DDTHH:MM:SS[.ffffff]`, optional 1-6 digit fraction, `T` or space separator (`TemporalCodec.micros`) | `YYYY-MM-DDTHH:MM:SS[.ffffff]`, fraction only when non-zero as six digits | JSON string |

The CSV reader dispatches `Date` and `Timestamp` through `FieldConverter.projected`
(`FieldConverter.scala:107-132`) to `TemporalCodec.day` and `TemporalCodec.micros`
(`TemporalCodec.scala:23-43`); a timestamp string with no clock is midnight (`TemporalCodec.scala:28-31`).

An empty CSV field is a null for every kind
(`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/CsvReader.scala:26`); a missing
NDJSON key or a JSON `null` is a null. Inference never produces `Float32`, `Decimal`, `Date`, or
`Timestamp` — pass an explicit schema for those
(`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/CsvReader.scala:19-24`). A `NaN` or
infinite float is refused by both text writers with a `row R, column C: ... has no CSV form` /
`... has no JSON form` message
(`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/CsvWriter.scala:101-111`,
`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/NdjsonWriter.scala:81-91`). The same
`has no CSV form` / `has no JSON form` wrapper names the row and column for a temporal year
outside 0001..9999 (`CsvWriter.scala:91-99`, `NdjsonWriter.scala:71-79`;
`TemporalCodec.scala:82-86`). NDJSON reads and writes temporal values only as JSON strings; a
number for a `Date` or `Timestamp` column is refused as `column 'x' is Date, found a number` or
the Timestamp equivalent (`NdjsonParser.scala:97-99`, `:117-138`, `:173-174`). Malformed text
reports the line, column, and a capped preview (`FieldConverter.scala:149-169`;
`NdjsonParser.scala:157-171`).

### Parquet

The reader maps a leaf's physical type, conversion, and logical annotation onto one `ColumnKind`,
or refuses it by name (`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/internal/ParquetFormat.scala:130-182`):

| File leaf | `ColumnKind` |
| --- | --- |
| `BOOLEAN` | `Bool` |
| `INT32` (with `INT(8)`, `INT(16)`, `INT(32)`, or an `INTEGER` annotation) | `Int32` |
| `INT64` (with `INT(64)` or an `INTEGER` annotation) | `Int64` |
| `FLOAT` | `Float32` |
| `DOUBLE` | `Float64` |
| `BYTE_ARRAY` with a `UTF8` conversion or `STRING` annotation | `Utf8` |
| `INT32`/`INT64`/`FIXED_LEN_BYTE_ARRAY` with a `DECIMAL` annotation | `Decimal(precision, scale)` |
| `INT32` with a `DATE` conversion or logical `DATE` annotation | `Date` (days since 1970-01-01) |
| `INT64` with a `TIMESTAMP_MILLIS`/`TIMESTAMP_MICROS` conversion, or logical `TIMESTAMP` with a MILLIS/MICROS unit | `Timestamp` (microseconds; MILLIS scales by exact x1000) |
| `BYTE_ARRAY` bare (no conversion or annotation) | `Binary` |
| `FIXED_LEN_BYTE_ARRAY(16)` bare or annotated with the logical UUID type | `Uuid` |

Refused by name, each an `IllegalArgumentException`
(`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/internal/ParquetFormat.scala:130-182`):
`TIMESTAMP(NANOS)`, a logical `TIMESTAMP` without a readable unit, `TIME` in either converted or
logical form, `FIXED_LEN_BYTE_ARRAY` without a decimal annotation or a length other than 16,
`BYTE_ARRAY` without a UTF8 or STRING annotation, the deprecated `INT96`,
and any other physical type. A decimal leaf is validated: scale present and within precision,
INT32 decimals up to precision 9, INT64 and FIXED decimals up to precision 18, and a FIXED length
between the digits the precision needs and 8 bytes
(`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/internal/ParquetFormat.scala:189-215`).
A MILLIS timestamp whose x1000 leaves the microsecond `Long` range is refused, never wrapped
(`ColumnBuffers.scala:58-81`).

The writer writes every supported kind: INT32 up to precision 9, INT64 above it and up to
precision 18 for decimals, FLOAT, DOUBLE, BOOLEAN, BYTE_ARRAY with a UTF8 annotation for text,
bare BYTE_ARRAY for binary, FIXED_LEN_BYTE_ARRAY(16) annotated UUID for UUIDs, INT32 annotated
DATE for dates, and INT64 annotated TIMESTAMP_MICROS for timestamps, with PLAIN or dictionary
values as described above (`ParquetWriter.scala:13-40`). DATE and TIMESTAMP
chunks carry min/max statistics like the other ordered integer-like kinds
(`ParquetWriter.scala:133-144`). `Time` columns are refused by name.

## Resource behavior

- **Reader streams.** The stream passed to any `read` or `infer` entry point is closed when the
  read finishes or fails, including a failed schema check
  (`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/CsvReader.scala:26-28`, `:67-71`,
  `:242-246`; `modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/NdjsonReader.scala:22-23`,
  `:132-136`).
- **Batch iterators.** A `batches` iterator closes its stream at the end of the stream and on
  `close`; an early `close` refuses further reads
  (`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/internal/CsvBatches.scala:13-16`,
  `modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/internal/NdjsonBatches.scala:12-15`,
  `modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/internal/ParquetBatches.scala:9-14`).
  A failed chunk read closes the iterator itself, so the file handle never leaks.
- **Writer streams.** The path form of every writer closes its output stream; the
  `OutputStream` form writes and flushes but leaves the stream open — the caller owns it
  (`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/CsvWriter.scala:25-34`,
  `modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/NdjsonWriter.scala:23-29`,
  `modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetWriter.scala:30-38`).
- **Bounded memory.** CSV and NDJSON `batches` hold at most `chunkRows` rows plus the parse
  buffers; Parquet `batches` holds one row group at a time. The Parquet writer writes one row
  group at a time and the CSV and NDJSON writers write record by record, so memory stays bounded
  while the file grows.

## Errors a host can see

Parse and validation failures are `IllegalArgumentException`s with messages that name the record,
line, or column:

- CSV: `line N: record has X fields, the schema has Y`, `line N: unterminated quoted field`,
  `line N: unexpected text after the closing quote`
  (`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/CsvScanner.scala:49-52`,
  `modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/CsvScanner.scala:88`,
  `modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/CsvScanner.scala:132-134`); a malformed
  value is `'$value' is not true or false` or `not a number`
  (`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/FieldConverter.scala:82`,
  `modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/FieldConverter.scala:147`); header
  problems are `the header record is empty` or `the file has no header record to infer from`
  (`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/CsvReader.scala:148-152`).
- NDJSON: `line N: <message>` (`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/NdjsonParser.scala:286-287`);
  a nested value under a projected key is refused with a clear message
  (`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/NdjsonReader.scala:20`).
- Projection and schema: `projection column 'X' is not in the schema`, `a schema needs at least
  one column`, `schema column names must be unique`
  (`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/ColumnBuilders.scala:221-233`,
  `modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/NdjsonSchema.scala:20-31`).
- Parquet: the refused types named above, plus structural errors — `the file ends inside a page
  header`, `the page header exceeds the read window`, `v2 data pages are not supported`
  (`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetFileReader.scala:117-133`) —
  and positional schema mismatches — `the file has N columns, the schema declares M`, `column 'X'
  is KIND in the file, the schema expects KIND`
  (`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetReader.scala:108-124`).
- Iterator and cursor misuse: `the batch iterator is closed` (`IllegalStateException`) and
  `no more batches` (`NoSuchElementException`)
  (`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/internal/ChunkedBatches.scala:21`,
  `:27`; `modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/internal/ParquetBatches.scala:43`,
  `:48`).
- An `IOException` from the underlying stream propagates; a failed chunk read closes the iterator
  first (`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/internal/CsvBatches.scala:32-38`).

## Examples

Minimal public-API usage per format, in the style of the `externaluser` suites.

### CSV

```scala
import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.io.{CsvReader, CsvWriter}

// Infer a schema from the header and a sample, then read the file.
val schema = CsvReader.infer(path)
val rows = CsvReader.read(path, schema).collect()

// Write a collection back; the path form closes the file.
val original = Dataset.fromColumns(
  Vector(
    Column.int32("id", Array(1, 2)),
    Column.nullableUtf8("name", Array("ada", "bob, \"x\""), Array(true, true)),
  ))
CsvWriter.write(original, path)

// Stream a large file in chunks; the iterator closes the stream.
val iterator = CsvReader.batches(path, schema, chunkRows = 1024)
try iterator.foreach { chunk =>
  val _ = Dataset.fromColumns(chunk).count()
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
import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}
import com.ewoodbury.scarlet.parquet.{ParquetReader, ParquetWriter, RowGroupFilter}

val schema = Vector(ColumnField("id", ColumnKind.Int32))
val collection = Dataset.fromColumns(Vector(Column.int32("id", (1 to 10).toArray)))
ParquetWriter.write(collection, path, rowGroupRows = 4)

// Read the whole file, skipping row groups the statistics prove empty.
val all = ParquetReader.read(path, schema, filter = Some(RowGroupFilter.between("id", 5, 10)))

// Or stream one row group at a time.
val iterator = ParquetReader.batches(path, schema)
try iterator.foreach { chunk =>
  val _ = Dataset.fromColumns(chunk).count()
}
finally iterator.close()
```
