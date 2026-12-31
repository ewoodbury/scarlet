# Changelog

## 0.1.0 (unreleased)

The version is `0.1.0-SNAPSHOT` and no publishing destination has been chosen; nothing is
tagged or published.

### What the engine is

- Scarlet is a single-node data processing engine for Scala 3, inspired by Spark's execution
  model: lazy immutable datasets, shuffle-based wide transformations, vectorized column
  kernels, and SQL over the same plans. (PR #955, merged as `03dec9fc`.)
- One relational tree (`Rel`), one physical columnar planner/executor for the shapes it accepts,
  and a row fallback (`RowBoundary` and the row stage engine) for plans it refuses, including
  arbitrary Scala lambdas: the typed and wide Scala API and the SQL frontend all build `Plan`
  trees that go through the one rewrite engine, and refused plans run on rows instead of failing.
  (PR #953, merged; described in PR #955, merged as `03dec9fc`.)
- JVM good-citizen lifecycle and spill cleanup: caller-owned pools can wrap the local task
  scheduler, worker and shutdown behavior is pinned, and spill files are cleaned up after success
  and failure. (PR #974, merged as `a1c1a9b3`.)

### Public API

- **Breaking change:** `QueryResult.Value.result` is now `Option[Long]` (`None` is SQL NULL).
  Java `scalarValue()` throws `IllegalStateException` when the scalar is NULL. Lone `sum`,
  `min`, and `max` over empty input or an all-null column now return NULL instead of 0 (or a
  refusal for a join measure).
- Typed `DistCollection[(K, V)]`: lazy `filter`, `map`, `reduceByKey`, pair joins, group
  aggregates, and the `collect`/`sum` actions, built from ordinary collections. (Merged;
  documented by PR #955, merged as `03dec9fc`.)
- `reduceByKey(_ + _)` infers the key and value types — the collection's `A =:= (K, V)`
  evidence is taken before the combine function — and `ElemKind` is public, so `map`/`filter`
  resolve from any package: the README Purchases example compiles and runs from outside
  `com.ewoodbury.scarlet`, pinned by `externaluser.TestExternalUser`. (PR #954, merged.)
- Wide-row API: `DistCollection.ofColumns` with `WideInput` column builders; scan, filter, and
  project wide rows (PR #431, merged), join wide rows on one int or long key (PR #434,
  merged), group by one column (PR #436, merged) or by a key and measure list (PR #472,
  merged).
- SQL: `Sql.run` converts a SELECT into the wide builders (PR #447, merged), covering a string
  compare, one join, and a short group (PR #450), int/long sort with limit (PR #451),
  string-key groups (PR #452), and distinct counts (PR #453), all merged; the group-by and
  `count(*)` quickstarts are documented by PR #955, merged as `03dec9fc`.
- `QueryOptions` bounds one query with memory limits, spill caps, a timeout, and cooperative
  cancellation on `collect`, `count`, and the SQL entry points without changing process
  defaults. (PR #977, merged as `7f02bda1`.)
- Public `explain()` for typed, wide, and SQL plans plus measured `collectMeasured` and
  `countMeasured` actions returning per-run `ExecutionMetrics`. (PR #978, merged as `3308a34f`.)
- Public API surface narrowed to the documented and SPI closure: public top-level declarations
  went from 315 to 91, with `ShuffleId`, `PartitionId`, and `BroadcastId` kept public for the SPI
  traits. (PR #976, merged as `876a731d`.)
- Optional `scarlet-io` module (not in the umbrella artifact) adds streaming CSV and NDJSON
  readers and writers with projection, schema inference, and `AutoCloseable` batches. (PR #979,
  merged as `0976b791`.)
- Optional streaming Parquet module (`scarlet-parquet`, not in the umbrella artifact): a
  zero-third-party-dependency streaming reader and writer for uncompressed PLAIN data — a PLAIN
  writer, a reader for PLAIN and RLE_DICTIONARY v1 pages, projection pushdown, and row-group
  statistics filtering. (PR #983, merged as `4562c323`.)
- Public columnar results: `collectColumns` returns `Vector[ColumnarBatch]` and `openColumns`
  streams the same batches through an `AutoCloseable` `ColumnarCursor` for wide-row collections,
  and the owned `WideInput` builders take the caller's arrays without copying under their
  no-mutation contract. (PR #984, merged as `5e834b2b`.)
- `scarlet-io` edge cases: NDJSON numeric conversion errors name the line and the column
  (`line 3, column 'id': ...`), CSV rejects text or whitespace after a closing quote, and
  NDJSON strips one leading UTF-8 BOM. (PR #985, merged as `96fe08b4`.)

- **Breaking change:** a sum of a `decimal(p, s)` column is a `decimal(38, s)`, as in DuckDB, and
  no longer refuses a 19th digit. A value of more than 18 digits is the new `Cell.WideDecimal`
  with a `BigInteger`. `ColumnarBatch.decimals` and Java's `ColumnView.decimals` read any decimal
  column as `BigDecimal`. Input columns keep the limit of 18 digits.

### Performance

- Dictionary work inside `DictUtf8Column.Words` moved from a `HashMap` to a primitive
  open-addressing table. (PR #927, merged.)
- Boxed `sameElements` dictionary comparison replaced with a primitive element-wise loop.
  (PR #928, merged.)
- `StringHash.hashDictionary` takes the `Array.tabulate` boxing out with a plain loop.
  (PR #930, merged.)
- Repeated dictionary comparisons in one exchange are answered once from a per-exchange
  identity memo. (PR #931, merged.)
- The `Optimize` rewrite rules run over every Scala wide transformation: filter pushdown under
  projects, joins, groups, and computes, literal folding, and always-true filter removal.
  (PR #953, merged.)
- Typed aggregates — count, countByKey, min/maxByKey, countSumByKey, and join-then-sum — now
  run on the same wide and SQL operators as their SQL twins, with the duplicated typed kernels
  deleted. (PRs #938–#952, merged.)
- String outer joins are 3.5x–4.6x faster, at 1.18x–1.54x of the numeric outer joins at 100k
  rows: primitive open-addressing arrays replace the boxed `HashMap[String, Integer]` string
  pair path. (PR #958, merged as `adf0b50d`.)

### Dependencies

- The logging stack is dropped: scala-logging, log4j (api, core, slf4j2-impl), and disruptor
  are removed and the engine logs through the JDK `System.Logger`. (PR #957, merged as `97344ea9`.)
- After that cleanup, JSqlParser 5.3 is the only runtime library dependency; ScalaTest and
  DuckDB JDBC stay test-only. (PR #957, merged as `97344ea9`.)

### Build and packaging

- 0.1.0 publish metadata: MIT license, homepage/scm/developers POM fields, early-semver
  versioning, `META-INF/LICENSE` in the published binary and source jars, and `scarlet-tests`
  excluded from publishing. (PR #954, merged.)
- An umbrella artifact: `"com.ewoodbury" %% "scarlet"` brings in the API, SQL, and execution
  modules. (PR #956, merged as `13d4563c`.)
- JDK 17 bytecode: `-release:17` in the common settings, so jars built on CI's JDK 25 carry
  JDK 17 classfiles (major version 61). (PR #956, merged as `13d4563c`.)
- `CONTRIBUTING.md` and `SECURITY.md` added, the README gained a sourced performance section,
  and the stale `AGENTS.md` wart line was fixed. (PR #975, merged as `28659b35`.)
- The Dec 19 merges #974–#980 recorded in `CHANGELOG.md`, and the architecture, execution, and
  physical-v2 docs synced with `main`. (PR #982, merged as `5188413d`.)
- `DistCollection.scala` split into package-private traits and helpers to bring it under the
  1,200-line cap with no public API change. (PR #980, merged as `db398def`.)

### Known limitations

- **Spill is opt-in.** `spillEnabled` defaults to `false`; disk spill exists and is tested —
  spilled int column batches (PR #97), a grouped sum that does not fit its budget (PR #98),
  and a join build that does not fit its budget (PR #99, all merged) — but a query does not
  spill unless it is turned on.
- **A generic `map` or `filter` on a `WideRow` collection loses the schema.** `compute` and
  `sortColumn` then throw at plan-build time; the other wide calls — filter, project, limit,
  join, group, distinct, set operations, and window — still build and run on the row path and
  return correct rows.
- **String outer joins were slower than numeric ones; the gap is now narrowed.** PR #958
  (merged) reports the gap narrowed to 1.18x–1.54x of the numeric outer joins at 100k rows —
  3.5x–4.6x faster than before. The README's former 4.1x–6.4x Known-limitations entry was
  dropped in #955 after that merge, so the README no longer lists this limitation. This
  entry does not claim Done-means condition 3 is met.
- **Single node, no cost-based optimization.** Scarlet runs one JVM; join strategy is chosen
  by hint (shuffle-hash, broadcast, or sort-merge); cost-based join reordering and a full
  ClickBench/TPC-H benchmark push are post-0.1.0.
