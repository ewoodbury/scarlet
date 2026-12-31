# Changelog

All notable changes to Scarlet are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

The version is `0.1.0-SNAPSHOT`; nothing is tagged or published yet. The
historical internal PR log is kept separately in
[`docs/CHANGELOG-INTERNAL.md`](docs/CHANGELOG-INTERNAL.md).

### Added

- Scarlet is a single-node data processing engine for Scala 3: lazy immutable
  `Dataset`s, shuffle-based wide transformations, vectorized column kernels,
  and SQL over the same plans. Scala and SQL build the same relational plans;
  plans the columnar planner accepts run vectorized, and the rest run on a row
  fallback instead of failing.
- Typed key-value `Dataset[(K, V)]` collections: lazy `filter`, `map`, and
  `reduceByKey`, pair joins, group aggregates, and the `collect`, `sum`, and
  `count` actions, built from ordinary collections.
- Table API: `Dataset.fromColumns` with `Column` factories builds tables of
  typed rows (`Row` of typed cells), scanned, filtered, joined on one int or
  long key, grouped by one column or a key and measure list, and projected.
- Public columnar results: `collectColumns` returns `Vector[ColumnarBatch]`
  and `openColumns` streams the same batches through an `AutoCloseable`
  `ColumnarCursor`.
- SQL: `Sql.run` converts a `SELECT` into the same table plans as the Scala
  API — joins on numbers, dates, or text and on one or several columns (inner,
  left, right, and full), grouping, windows, CTEs, set operations, and parameters via
  `Sql.prepare`. Scalar aggregates come back as `QueryResult.Value` holding
  `Option[Long]` (`None` is SQL NULL).
- `QueryOptions` bounds one query with memory limits, spill caps, a timeout,
  and cooperative cancellation on `collect`, `count`, and the SQL entry
  points, without changing process defaults.
- Public `explain()` for typed, table, and SQL plans, plus measured
  `collectMeasured` and `countMeasured` actions returning per-run
  `ExecutionMetrics`.
- `ScarletEngine`: an isolated execution service with its own runtime and
  configuration; the process-wide service remains the default.
- Optional `scarlet-io` module (not in the umbrella artifact): streaming CSV
  and NDJSON readers and writers with projection, schema inference, and
  `AutoCloseable` batches. NDJSON numeric conversion errors name the line and
  the column; CSV rejects text or whitespace after a closing quote; NDJSON
  strips one leading UTF-8 BOM.
- Optional streaming Parquet module (`scarlet-parquet`, not in the umbrella
  artifact): a zero-third-party-dependency reader and writer with
  UNCOMPRESSED, SNAPPY, or ZSTD compression, PLAIN and dictionary-encoded
  values, projection pushdown, and row-group statistics filtering.
- Parquet without a schema: `ParquetReader.source(path)` and `schema(path)`, and
  Java's `Parquet.scan(path)` and `Parquet.columns(path)`, take the columns from
  a file, a list of files, or all `.parquet` files below a folder.
- Umbrella artifact `"com.ewoodbury" %% "scarlet"` bringing in the API, SQL,
  and execution modules; JDK 17 bytecode.

- **Breaking change:** a sum of a `decimal(p, s)` column is a `decimal(38, s)`, as in DuckDB, and
  no longer refuses a 19th digit. A value of more than 18 digits is the new `Cell.WideDecimal`
  with a `BigInteger`. `ColumnarBatch.decimals` and Java's `ColumnView.decimals` read any decimal
  column as `BigDecimal`. Input columns keep the limit of 18 digits.

### Changed

- SQL `/` is a double for whole numbers and decimals, as in DuckDB: `7 / 2` is
  `3.5` and no longer `3`. `//` divides whole numbers and drops the fraction. A
  float divided by zero is an infinity or `NaN` and no longer an error.
- `reduceByKey(_ + _)` infers the key and value types from the collection
  before the combine function runs, so `map` and `filter` resolve from any
  package.
- The `Optimize` rewrite rules (filter pushdown under projects, joins, groups,
  and computes; literal folding; always-true filter removal) now run over
  every Scala table transformation.
- Typed aggregates — count, countByKey, min/maxByKey, countSumByKey, and
  join-then-sum — run on the same wide and SQL operators as their SQL twins.
- String outer joins are 3.5x–4.6x faster than before, at 1.18x–1.54x of the
  numeric outer joins at 100k rows.
- The logging stack is dropped: scala-logging, log4j, and disruptor are
  removed and the engine logs through the JDK `System.Logger`. JSqlParser
  5.3 is now the only runtime library dependency.

### Deprecated

- None.

### Removed

- Renamed: `DistCollection` is now `Dataset`, `WideRow` is now `Row`, and
  `WideInput` is now `Column`; the old names are gone. `numPartitions` is
  gone with them.

### Fixed

- `QueryResult.Value`'s result is now `Option[Long]` (`None` is SQL NULL), and
  Java `scalarValue()` throws `IllegalStateException` when the scalar is
  NULL. Lone `sum`, `min`, and `max` over empty input or an all-null column
  now return NULL instead of 0 (or a refusal for a join measure).
- `CONTRIBUTING.md` and `SECURITY.md` added; the README gained a sourced
  performance section.

### Security

- None.

### Known limitations

- **Spill is opt-in.** `spillEnabled` defaults to `false`; disk spill exists
  and is tested, but a query does not spill unless it is turned on.
- **Single node, no cost-based optimization.** Scarlet runs one JVM; join
  strategy is chosen by hint (shuffle-hash, broadcast, or sort-merge).
  Cost-based join reordering and a full ClickBench/TPC-H benchmark push are
  post-0.1.0.
