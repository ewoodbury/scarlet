# Changelog

## 0.1.0 (unreleased)

The version is `0.1.0-SNAPSHOT` and no publishing destination has been chosen; nothing is
tagged or published.

### What the engine is

- Scarlet is a single-node data processing engine for Scala 3, inspired by Spark's execution
  model: lazy immutable datasets, shuffle-based wide transformations, vectorized column
  kernels, and SQL over the same plans. (PR #955, merged as `03dec9fc`.)
- One relational tree (`Rel`), one planner, one runner: the typed and wide Scala API and the
  SQL frontend all build `Plan` trees that go through the one rewrite engine, and plans the
  columnar path does not accept run on the row path instead of failing. (PR #953, merged;
  described in PR #955, merged as `03dec9fc`.)

### Public API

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
