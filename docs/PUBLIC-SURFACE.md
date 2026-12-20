# Public surface notes

Notes only — no visibility change, no code change. Baseline: `origin/main` `1219dfd5` (#988).
Every claim cites the file (and line) checked at that baseline. Recommendations are marked
**PROPOSAL**; nothing here decides an API change.

This document records, per the "Public surface hygiene" item of the external JVM-embedding audit:
the current public Scala surface per module, a classification of every public `scarlet-core` type,
hygiene recommendations, the suppression inventory, and the file-length position. It reconciles
with `docs/BINARY-COMPATIBILITY.md` (which records 78 public top-level type names) and with the
audit's counts (489 `@SuppressWarnings` in main; 131 / 126 for the two largest warts).

## 1. Method and counting units

Three counts exist for "the public surface", and they differ because they count different units.
All three are recorded here so a reader can reconcile any pair.

1. **Scala-level public top-level type names — 78.** A source scan of
   `modules/*/src/main/scala` for non-`private` top-level declarations:

   ```sh
   find modules/<m>/src/main/scala -name "*.scala" -print0 |
     xargs -0 grep -H -n -E "^(trait|class|object|enum|case class|case object|final class|
       final case class|final sealed|sealed trait|sealed abstract|abstract class|final object|
       given |extension)" |
     grep -v private
   ```

   deduplicated per module by name (a `class Foo` and its `object Foo` companion collapse to one
   name). Result: `scarlet-api` 1, `scarlet-core` 60, `scarlet-runtime` 6, `scarlet-execution` 1,
   `scarlet-columnar` 0 (fully `private[scarlet]`), `scarlet-sql` 2, `scarlet-io` 4,
   `scarlet-parquet` 4 — **78 type names**. This is the count in `docs/BINARY-COMPATIBILITY.md`.
2. **JVM-public class files — 566.** `javap -public` over the same compiled classes (top-level
   class files, inner classes excluded) sees 566 types, because `private[scarlet]` is JVM-public.
   Recorded in `docs/BINARY-COMPATIBILITY.md` as the JVM-visibility evidence; the Scala-level count
   is the one that matters for embedders.
3. **#976's "315 to 91 public top-level declarations"** counts *declarations*, not names: a class
   and its companion object are two declarations but one name, and `given`/`extension` clauses and
   nested types are counted differently again. The difference between 91 (#976, declarations) and
   78 (this scan, names) is mostly that unit difference plus the types #976's scan window covered.

The per-module name lists: api — `DistCollection`; core — the 60 of §2; runtime — `BroadcastService`,
`Partitioner`, `RunnableTask`, `ScarletRuntime`, `ShuffleService`, `TaskScheduler`; execution —
`ExecutionModuleInit`; io — `CsvReader`, `CsvWriter`, `NdjsonReader`, `NdjsonWriter`; parquet —
`ColumnStatistics`, `ParquetReader`, `ParquetWriter`, `RowGroupFilter`; sql — `Sql`, `SqlResult`.

## 2. Classification of the 60 public `scarlet-core` types

Categories per `docs/BINARY-COMPATIBILITY.md`: **(a)** needed by a public `DistCollection`, SQL,
io, or parquet signature (the signature is named); **(b)** SPI meant for outside implementation;
**(c)** implementation-facing and not needed by any public signature. Two evidence notes: some (a)
types are *transitively* in a public signature (a public case class carries them as a field); a few
types are not in any signature but are part of the observable error contract (they are thrown
through public actions) — those are classified (a) with the throw site named. `Partition` is dual
((a) and (b)); it is listed under (a) and cross-noted.

### 2.1 Category (a) — needed by a public signature or the observable contract (45)

Via the `DistCollection` class surface and its mixed-in traits
(`modules/scarlet-api/.../DistCollection.scala` and the trait files beside it):

| Type | Evidence (public signature or construction site) |
| --- | --- |
| `Cell` | writer signatures: `CsvWriter.scala`, `NdjsonWriter.scala`, `ParquetWriter.scala` take cells/`WideRow`; `DistCollection.scala` surface via `WideRow` |
| `ColumnarBatch` | `DistCollectionActions.scala` (`collectColumns`), `DistCollectionColumnar.scala` |
| `ColumnarCursor` | `DistCollectionActions.scala` (`openColumns`, `AutoCloseable` cursor) |
| `ColumnCompare` | `DistCollection.scala` filter/compare signatures (constructs `ColumnCompare(op, literal)`) |
| `ColumnExpr` | `DistCollection.scala` expression API |
| `ColumnField` | io/parquet readers and writers (`CsvReader.scala`, `NdjsonReader.scala`, `ParquetReader.scala`, `ParquetWriter.scala`), `DistCollectionJoins.scala`, `DistCollectionSorts.scala`, `GroupPlan.scala`, `DistCollectionColumnar.scala` |
| `ColumnKind` | io/parquet signatures (`CsvReader.scala`, `ParquetReader.scala`, `ParquetWriter.scala`), `DistCollectionJoins.scala`, `DistCollectionSorts.scala`, `GroupPlan.scala` |
| `ColumnLiteral` | transitive: field of the public `ColumnCompare` (`WideSchema.scala:91`), which embedders construct |
| `CompareOp` | transitive: field of the public `ColumnCompare` (`WideSchema.scala:91`) |
| `ColumnPick` | `DistCollection.scala:361`, `:369` (`ColumnPick.Key`/`ColumnPick.Value` in key/value filter slots) |
| `ElemKind` | implicit parameter of `map`/`filter`: `DistCollection.scala:31`, `:38` |
| `Expr` | `DistCollection.scala` expression ADT |
| `Measure` | `DistCollection.scala`, `DistCollectionJoins.scala`, `GroupPlan.scala` measure API |
| `Measured` | `DistCollectionActions.scala` — return type of measured actions; `Measured[+A](result: A, metrics: ExecutionMetrics)` (`Measured.scala:8`) |
| `ExecutionMetrics` | transitive: field of the public `Measured` (`Measured.scala:8`) |
| `CancellationToken` | transitive: field of the public `QueryOptions` — `cancellation: Option[CancellationToken] = None` (`QueryOptions.scala:45`) |
| `QueryOptions` | `DistCollectionActions.scala`, `Sql.scala` options-aware entry points |
| `Plan` | `SumOf.apply(plan: Plan[A]): R` (`DistCollection.scala:527`), the companion factories, `Sql.scala`, `NdjsonReader.scala`, `GroupPlan.scala` |
| `Rel` | `DistCollection.scala`, `DistCollectionJoins.scala`, `DistCollectionSorts.scala`, `GroupPlan.scala` |
| `ScarletConf` | the configuration entry point embedders call: `object ScarletConf` `get`/`set` (`ScarletConf.scala:176-190`); not in a `DistCollection` signature, but the public conf API (34 direct `ScarletConf.get` reads in main sources consult it) |
| `SortKey` | sort signatures: `DistCollectionSorts.scala:21-22` (`SortKey(ordinal, descending)`) |
| `SortKind` | sort signatures: `DistCollectionSorts.scala:61`, `:66` (`SortKind.IntKey`, `SortKind.IntValueDesc` through `TypedSort.plan`) |
| `WideColumns` | `DistCollection.scala`, `DistCollectionColumnar.scala`, `DistCollectionSource.scala` |
| `WideInput` | `DistCollection.scala`, `DistCollectionSource.scala`, `NdjsonReader.scala` (owned builders) |
| `WideRow` | the wide-row exchange type — all 16 public surface files across api/sql/io/parquet |
| `WindowCall` | window signatures: `DistCollection.scala:288`, `:295` (`calls: Vector[WindowCall]`) |
| `WindowFrame` | window signatures: `DistCollection.scala:290`, `:296` (`frame: WindowFrame`, `WindowFrame.default(keys)`) |
| `WindowFn` | transitive: field of the public `WindowCall` — `WindowCall(fn: WindowFn, name: String)` (`WindowFn.scala:82`) |
| `WindowBound` | transitive: fields of the public `WindowFrame` — `WindowFrame(units: WindowUnits, start: WindowBound, end: WindowBound)` (`WindowFrame.scala:21`) |
| `WindowUnits` | transitive: field of the public `WindowFrame` (`WindowFrame.scala:21`) |
| `JoinKey` | join signatures: `DistCollectionJoins.scala:66-67` (`JoinKey(leftOrdinal)`) |
| `JoinPlace` | join signatures: `DistCollectionJoins.scala:83`, `:99`, `:115`, `:133`, `:148` (`JoinPlace.Inner/Left/Right/Full`) |
| `JoinHint` | join signatures: `DistCollectionJoins.scala:149` (`Some(JoinHint.ShuffleHash)`) |
| `Schema` | join schema agreement: `DistCollectionJoins.scala:214` (`Schema(...)`) |
| `BoolArrays`, `DoubleArrays`, `FloatArrays`, `IntArrays`, `IntPairArrays`, `LongArrays`, `LongPairArrays`, `StringArrays` | typed column source construction: `DistCollection.scala` + `DistCollectionSource.scala` (e.g. the kv pair source at `DistCollectionSource.scala:72-94` uses `IntPairArrays`/`LongPairArrays`) |
| `Partition` | `DistCollection.scala`, `DistCollectionColumnar.scala`, `DistCollectionSource.scala`; **dual (b)**: also named by the runtime SPI — `TaskScheduler.scala:3` imports it |
| `MemoryLimitExceededException` | observable error contract, not a signature: thrown through public actions (`MemoryAccount.scala`, `QueryContext.scala` in scarlet-execution); embedders catch it |
| `MorselPoolClosed` | observable error contract: thrown when a morsel pool is closed (`MorselScheduler.scala` in scarlet-columnar) |

### 2.2 Category (b) — SPI meant for outside implementation (6 + the `Partition` dual)

| Type | Evidence (SPI signature) |
| --- | --- |
| `ExecutionService` | the service SPI trait (`ExecutionService.scala:7`); outside services register through it; api reaches it only via `private def service` (`DistCollection.scala:546`) and the reflective loader (`DistCollectionService.scala`) |
| `BroadcastId` | `BroadcastService.broadcast(data): BroadcastId` (`BroadcastService.scala:13`), `getBroadcast(id: BroadcastId)` (`:18`) |
| `ShuffleId` | `ShuffleService.write(...): ShuffleId` (`ShuffleService.scala:29`), `readValues(id: ShuffleId, ...)` (`:50`) |
| `PartitionId` | `ShuffleService.ShuffleData(partitionedData: Map[PartitionId, ...])` (`ShuffleService.scala:9`), `readValues` (`:50`) |
| `RetryPolicy` | task-submit SPI signature: `retryPolicy: RetryPolicy` (`TaskScheduler.scala:40`) |
| `NonRetryable` | the retry contract's marker: "failures that `RetryPolicy` must never retry" (`NonRetryable.scala:6`); the retry path consults it (`TaskExecutionWrapper.scala`, `ColumnarFallback.scala`) |
| `MorselExecutor` | component SPI: `RuntimeComponents(..., morsels: MorselExecutor = MorselExecutors.compatibility)` (`ScarletRuntime.scala`) |

(`DistCollection.SumOf` is the api-side SPI — `DistCollection.scala:526-527` — and is counted
under `scarlet-api`, not core.)

### 2.3 Category (c) — implementation-facing, not needed by any public signature (8)

| Type | Evidence |
| --- | --- |
| `AggKind` | plan-internal aggregate enum; referenced only inside scarlet-execution (`ColumnUse.scala`, `GroupByKeyCount.scala`, `PhysicalOp.scala`, `PhysicalPlanner.scala`); no public surface file names it |
| `ElemKindLowPriority` | implicit-summoning priority for `ElemKind`; mechanics only |
| `JobScope` | thread-local job tagging carried by `WorkerLocals` snapshots (`WorkerLocals.scala:34-35`); the audit names it; no public signature |
| `LikeMatch` | text-match mechanics: `CompareOp.text` returns `Boolean` and never exposes `LikeMatch` (`WideSchema.scala:52-53`); used inside `WideText.scala` |
| `MorselExecutors` | process-global compatibility factory holder (`MorselExecutors.scala`); the audit names it; wiring, not API |
| `TextRule` | text ordering mechanics: `CompareOp.text` calls `TextRule.compare` (`WideSchema.scala:46-49`); the rule itself is an implementation detail of Utf8 ordering |
| `TextTrim` | text helper used by the same comparison path |
| `WorkerLocals` | the scheduler snapshot mechanism (`WorkerLocals.scala:30-41`); the audit names it; schedulers use it, embedders do not |

The audit's named examples — `Plan`, `Rel`, `Expr`, `JobScope`, `WorkerLocals`, `MorselExecutors`,
`RetryPolicy` — split as follows: `JobScope`, `WorkerLocals`, `MorselExecutors` are (c) as the
audit expects; `RetryPolicy` is (b) (an SPI signature names it, `TaskScheduler.scala:40`); and
`Plan`, `Rel`, `Expr` are (a) — public signatures *do* name them (`SumOf.apply(plan: Plan[A])`
`DistCollection.scala:527`; joins/sorts/windows take `Measure`/`JoinKey`/`Rel`-based types), so
the audit's concern for those three is about how much of the plan model the surface leans on, not
about hiding types that are not in any signature.

## 3. Recommendations (all PROPOSAL)

Compatibility frame (`docs/BINARY-COMPATIBILITY.md`): nothing is published yet, so visibility
*can* still move within 0.1.x under the minor-release rules; narrowing a public type is a
breaking change for any outside exhaustive consumer, and documenting a type as internal is free.

1. **PROPOSAL — document, do not narrow, the (c) types the audit names** (`JobScope`,
   `WorkerLocals`, `MorselExecutors`): scaladoc marked as internal wiring. Narrowing them later
   (a minor bump) stays possible because nothing is published; documenting now costs nothing and
   steers embedders away.
2. **PROPOSAL — `ElemKindLowPriority` can become `private[core]`**: it is implicit-summoning
   mechanics with no signature role (§2.3). No public consumer can name it today without reaching
   into summoning internals.
3. **PROPOSAL — `Plan`/`Rel`/`Expr`/`Measure` stay public but get a documented "plan model"
   section**: they are genuinely in signatures (§2.1), so the hygiene move is documentation of
   what is stable versus what follows the engine, not visibility change. The audit's underlying
   concern (surface accretion through the plan model) is real; `docs/BINARY-COMPATIBILITY.md`
   already requires the public surface to grow deliberately.
4. **PROPOSAL — `MorselExecutors.compatibility` gets a deprecation note** when the engine
   lifecycle work lands (a per-engine runtime reduces the need for a process-global
   compatibility pool); removal follows the deprecation-before-removal rule (one minor version).
5. **PROPOSAL — the observable-exception trio (`MemoryLimitExceededException`,
   `MorselPoolClosed`, `NonRetryable`) gets a documented error-contract list** in scaladoc: they
   are (a)/(b) by behavior, not by signature, and a list is the only way embedders find them.
6. **PROPOSAL — `TextRule`/`TextTrim`/`LikeMatch` stay public but documented as comparison
   mechanics**: `TextRule.compare` *is* the documented Utf8 ordering rule (`WideSchema.scala:11-12`
   states "String order is JVM `compareTo`"), so hiding it would undercut the documented rule; the
   other two are mechanics.
7. **No proposal to move any (a) type**: every (a) type is named by a public signature or the
   observable contract (§2.1); moving one breaks a signature, which `docs/BINARY-COMPATIBILITY.md`
   reserves for minor releases.

## 4. Suppression inventory (audit's 489 / 131 / 126)

Command (per module and per wart), at `1219dfd5`:

```sh
git grep -c "@SuppressWarnings" origin/main -- modules/<m>/src/main   # per module
git grep -h "wartremover.warts.<Wart>" origin/main -- modules/*/src/main | wc -l   # per wart
```

Per module (`@SuppressWarnings` annotations in main sources):

| Module | Count |
| --- | ---: |
| scarlet-columnar | 252 |
| scarlet-execution | 172 |
| scarlet-core | 40 |
| scarlet-parquet | 21 |
| scarlet-io | 16 |
| scarlet-runtime | 6 |
| scarlet-api | 3 |
| scarlet-sql | 0 |
| **total** | **510** |

Per wart (lines naming the wart; one annotation may name several): Var 257, AsInstanceOf 131,
Any 126, Null 112, Equals 56, DefaultArguments 2.

**Reconciliation with the audit's 489 / 131 / 126:** the audit's per-wart figures match exactly
(AsInstanceOf 131, Any 126). The total is 510 now versus the audit's 489 because the audit ran
before #983: `scarlet-parquet` (added by #983, merged as `4562c323`) contributes exactly 21
suppressions, and 489 + 21 = 510. No code change is proposed here; this is the inventory the
assignment asks for.

## 5. File lengths (`wc -l`, main sources)

- `DistCollection.scala` is **648 lines** against the 1,200 cap (`checkFileLength`,
  `build.sbt:60`) — it dropped under 900 after the #980 split (`docs/CLEANUP.md` records the
  drop).
- Main files over 1,000 lines (only four):

| Lines | File |
| ---: | --- |
| 1063 | `modules/scarlet-columnar/.../SpillStore.scala` |
| 1053 | `modules/scarlet-columnar/.../HashAggregate.scala` |
| 1024 | `modules/scarlet-columnar/.../ColumnKernel.scala` |
| 1018 | `modules/scarlet-columnar/.../Selection.scala` |

All four are under the 1,200 cap; `docs/CLEANUP.md` tracks the over-900 remainder list.