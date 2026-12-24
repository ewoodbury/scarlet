# Release polish handoff: `0.1.0`

Baseline: `origin/main` `1276a9b0` (#1193, 2026-12-24). This is a handoff, not a scope
change. It records what is decided, what is deliberately deferred, and the polish work
that should land before the first tag. It adds no API.

## Decisions recorded

- **Positioning.** Scarlet is an embeddable, pure-JVM, single-node columnar query engine.
  Not "the DuckDB of the JVM", a database, a Spark accelerator, or a query server.
- **JDK floor.** JDK 17 (`-release:17`); CI on JDK 25. Do not raise the floor for
  performance reasons.
- **Scala floor.** `3.9.0` LTS (`build.sbt:4`), with `3.10.1` checked. Do not publish
  on `3.10.x` first: older compilers cannot read newer TASTy.
- **No Vector API.** Measured slower than the scalar loop on JDK 17 (4.95 vs 2.61
  ns/row, `docs/CROSS-ENGINE.md:682`; `docs/BENCHMARKS.md:659-702`). It is still
  incubator-only and would need `--add-modules jdk.incubator.vector` on the JDK 17
  compile. Revisit only after a fresh scalar-vs-vector measurement on the target JDK.
- **Formats.** Parquet (Snappy/Zstd via pure-Java `io.airlift:aircompressor` 2.0.3,
  `scarlet-parquet` only), CSV, NDJSON, JDBC `ResultSet` sources. No Avro, ORC,
  Arrow IPC, or Iceberg for `0.1.0`.

## Type scope: what is in, what is out, and why

### Flat types are complete

`ColumnKind` (`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/WideSchema.scala:25-27`)
is `Int32, Int64, Float64, Bool, Utf8, Float32, Date, Timestamp, Time, Binary, Uuid,
Decimal(precision, scale)`. `Date` is days since epoch; `Timestamp` is microseconds
since epoch **with no zone**; `Time` is microseconds since midnight. `Binary` and
`Uuid` compare for equality/membership only; ordering, sort, and group/join keys
refuse both by name. The earlier `TYPE-COVERAGE-DESIGN.md` is stale (it predates
#1055/#1073/#1092); `COLUMN-KINDS.md` is also stale in the same way (it still says
`TIME`, `BINARY`, and `UUID` are not kinds). Fix both in the polish pass.

### Nested row / array: do not add for `0.1.0`

This is not a missing kind; it is a different storage model. `LogicalType` states
"Nested values are not in this set" and `WideSchema` states "There is no nested row
and no array column". Adding it touches, at once:

- `ColumnKind`/`Cell`/`LogicalType` (recursive types, not flat cases),
- `ColumnarBatch` accessors and `WideColumn` storage (offsets + validity per level),
- every kernel gate (compare, group, join, sort, distinct, window),
- spill layout (new version, nested encoding),
- Parquet (nested schemas are currently refused by name), NDJSON (nested JSON is
  refused), CSV (no representation),
- SQL (no `STRUCT`/`ARRAY` literals, functions, or unnest).

Value in context: real for Parquet files written by Spark/DuckDB with structs or
lists, and for JSON-shaped data. Cost: a multi-assignment project with a new
physical model, not a polish item. The correct `0.1.0` behavior is the current one:
refuse by name. Post-`0.1.0`, scope it as its own design (start with read-only
Parquet nested schemas; do not promise SQL over nested values first).

### Interval / time zone: do not add for `0.1.0`

- **Interval** is not a kind. SQL month/day intervals fold onto `Date` only
  (`SqlDate.scala:172-207`); everything else is refused as unsupported. A real
  `INTERVAL` kind needs a representation decision (months vs days vs micros are not
  interchangeable), arithmetic, and SQL semantics. Value is mostly SQL ergonomics;
  the fold covers the common `DATE 'x' + INTERVAL n DAY/MONTH` case. Keep the fold,
  document the refusal, revisit after `0.1.0` if SQL users ask.
- **Time zone** is deliberately absent: `Timestamp` is zone-less micros, and JDBC
  `TIMESTAMP_WITH_TIMEZONE` is read as UTC microseconds (`scarlet-io/.../Jdbc.scala:22`).
  A zoned type needs `ZoneId`/DST handling in literals, casts, `extract`, and
  Parquet `TIMESTAMP` annotations. Value is real for multi-region data, but the
  zone-less contract is coherent and documented. Do not half-add it: a `TIMESTAMPTZ`
  that silently drops zones is worse than a refusal. Post-`0.1.0` only, as a
  separate design with an explicit UTC-normalization story.

## Kotlin: not a marketed consumer for `0.1.0`

Kotlin support today is a section of `docs/JAVA-KOTLIN-EMBEDDING.md` written against
stale names (`JavaEngine`/`JavaCursor` instead of `ScarletEngine`/`Cursor`). There is
no Kotlin module, no Kotlin consumer test, and no Kotlin-specific API. The Java
facade is usable from Kotlin (JVM interop, `AutoCloseable.use`, `MutableMap`), but
"usable" is not "verified".

Recommendation: **do not market Kotlin**. Market Scala 3 first, Java second. Before
any Kotlin claim, land one Kotlin consumer test (compile a small Kotlin file against
the published Java facade and run it in CI) and fix the doc names. That is a
half-day item; a Kotlin-first facade is not on the table.

## Performance: where the DuckDB gap still sits

The published board (`docs/CROSS-ENGINE.md`, commit `22e90dc`, 2026-11-17) is
**stale** — 137 commits of perf work have landed since, including the dictionary
intern, join-scatter, and Parquet decode work in #1185–#1193. Do not quote it in
release material until it is re-run. On that board the gaps were:

| Query (1e7) | Behind DuckDB |
| --- | --- |
| filter + distinct | 6.40x (309.6 MB alloc) |
| filter + topn | 5.10x |
| filter + twogroup | 3.99x |
| filter + join agg | 1.19x |

Missing optimizations, in priority order (all kernel work, none native):

1. **Distinct / dedupe allocation and hashing.** 309.6 MB at 1e7 is the largest
   allocation outlier. Dictionary-code dedupe (recent work helps) and a tighter
   distinct hash set are the first targets.
2. **Top-n bounded heap.** Keep a bounded heap for `ORDER BY ... LIMIT` and stop
   the scan at a bare `LIMIT` (partially landed in #1096); verify the residual gap
   after re-benchmarking.
3. **Two-key group (`twogroup`) exchange.** Pair-key hashing and scatter cost;
   recent #1187/#1189 work is in this area — re-measure before adding more.
4. **Re-run the cross-engine board** on the release candidate with the same
   protocol (pinned DuckDB 2.0.0, warmup, kept-window rule) and publish the new
   numbers, including the allocation column. Keep it a harness, not a CI gate.
5. **Do not chase the gap with Vector API or JNI.** Both are measured or
   structurally wrong for the pure-JVM story (see above).

Perf rule for the polish window: no new perf claim without a run executed on the
release candidate; record the commit, the box, and the protocol in the doc.

## Polish checklist before the tag

### Must land

1. **Publishing.** Choose the destination, add `publishTo`, publish metadata
   (license, homepage/scm/developers POM fields — partly in `CHANGELOG.md:91`),
   and cut `0.1.0` (not `-SNAPSHOT`). Verify with a consumer build against the
   published artifact, not `publishLocal`.
2. **Public-surface freeze.** `docs/PUBLIC-SURFACE.md` and `docs/BINARY-COMPATIBILITY.md`
   are the contract; re-run the surface audit once and freeze it. No MiMa yet —
   state that plainly in the release notes; `0.1.x` patch discipline is policy,
   not a gate.
3. **Doc sync (stale docs found in this check).**
   - `docs/OBSERVABILITY.md`: still says "no public metrics listener" — the
     `QueryMetricsListeners` / Java `MetricsListeners` and the six JFR events
     (#1078) are merged.
   - `docs/TABLE-SOURCES.md`: still describes pre-#1083 materializing scans;
     streaming scans and predicate pushdown are merged.
   - `docs/COLUMN-KINDS.md` and `docs/TYPE-COVERAGE-DESIGN.md`: `TIME`, `BINARY`,
     `UUID` are kinds now.
   - `docs/JAVA-KOTLIN-EMBEDDING.md`: stale `JavaEngine`/`JavaCursor` names.
   - `README.md`: still leads with the 2026-11-17 scoreboard; re-point it at the
     re-run board or drop the numbers.
4. **Release notes.** State the residuals explicitly: the static facade is still
   process-global (`EngineConfig.set`, `ScarletRuntime.set`, process-wide metrics
   listeners) — engines isolate, the static facade does not; `Timestamp` is
   zone-less; `Binary`/`Uuid` have no ordering or group/join keys; nested types,
   interval, and time zones are refused by name.

### Should land

5. **Kotlin consumer test** (above) if Kotlin is to be mentioned at all; otherwise
   delete the Kotlin section and say "Java API, usable from Kotlin".
6. **JDK 17 smoke in CI** on the release candidate (the build compiles on 17 but
   gates run on 25; confirm the published jars run on 17).
7. **Spill/memory-limit behavior** in the release notes: spill is opt-in
   (`spillEnabled` default `false`); `QueryOptions.memoryLimitBytes` throws
   `MemoryLimitExceededException` rather than spilling unless spill is enabled.

### Explicitly deferred (do not pull forward)

- Nested row / array, interval kind, `TIMESTAMPTZ`, Avro/ORC/Arrow/Iceberg,
  JDBC driver, streaming scans beyond `TableSource`, cost model, second Java
  facade, Vector API, JNI/native code.

## Suggested order

1. Freeze surface + doc sync (items 2–3) — no behavior changes.
2. Re-run the cross-engine board; fix only the top distinct/topn allocation item
   if it is a small, measured win.
3. Publishing + consumer verification (item 1).
4. Tag `0.1.0`, then open the nested-types design as a separate post-release track.
