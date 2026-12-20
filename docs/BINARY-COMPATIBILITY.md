# Binary compatibility

This is the binary-compatibility policy for the 0.1.x series. It records what the project aims to
keep and what it has not decided yet. Nothing here is enforced by tooling yet — see
"Checking compatibility by hand" for the current process.

## Nothing is published yet

The version is `0.1.0-SNAPSHOT` (`build.sbt`), there is no `publishTo`, no tag, and no published
artifact. No compatibility promise can yet be broken or kept. This document states the policy that
takes effect at the first `0.1.0` release.

## What `early-semver` means for 0.x

`build.sbt` declares `ThisBuild / versionScheme := Some("early-semver")`. Under sbt's early
semver scheme the minor version is the compatibility axis below 1.0:

- a patch bump (`0.1.0` → `0.1.1`) keeps source and binary compatibility of the public API;
- a minor bump (`0.1.x` → `0.2.0`) is where a breaking change may land, with a `CHANGELOG.md`
  entry and — where feasible — the deprecation path below.

## The public surface

A source scan of `modules/*/src/main/scala` for public (non-`private`) top-level type
declarations finds 78 type names across the published modules: `scarlet-api` 1, `scarlet-core`
60, `scarlet-runtime` 6, `scarlet-execution` 1, `scarlet-columnar` 0, `scarlet-sql` 2,
`scarlet-io` 4, `scarlet-parquet` 4 — plus the nested `DistCollection.SumOf`. Companion objects
and nested members are not counted. `scarlet-columnar` is fully `private[scarlet]`: no top-level
type in it is public. (`javap -public` over the same compiled classes sees 566 types, because
`private[scarlet]` is JVM-public; the Scala-level count is the one that matters for embedders.)
#976 narrowed the public surface — recorded as 315 to 91 public top-level declarations — and kept
`ShuffleId`, `PartitionId`, and `BroadcastId` public for outside SPI implementations.

Three categories:

- **(a) Supported user API.** `DistCollection`; `Sql` and `SqlResult`; the `scarlet-io` and
  `scarlet-parquet` readers and writers; the core value and options types an embedder passes and
  receives: `ScarletConf`, `QueryOptions`, `ExecutionMetrics`, `Measured`, `WideRow`,
  `WideColumns`, `WideInput`, `Cell`, `ColumnField`, `ColumnKind`, `ElemKind`, the expression,
  join, sort, aggregate, text, and window types, the typed column builders, `CancellationToken`,
  `RetryPolicy`, and the public exceptions. Also `ColumnarBatch` and `ColumnarCursor`, the public
  columnar result path since #984 — `collectColumns` returns `Vector[ColumnarBatch]` and
  `openColumns` returns a `ColumnarCursor`
  (`modules/scarlet-api/src/main/scala/com/ewoodbury/scarlet/api/DistCollectionActions.scala:35`,
  `:44`, `:51`) — and `ScarletRuntime`, the process-default runtime facade object
  (`ScarletRuntime.get` and `.set`, `ScarletRuntime.scala:73`, `:78`), not an SPI trait.
- **(b) SPI traits meant for outside implementation.** `ExecutionService` (core);
  `TaskScheduler`, `ShuffleService`, `Partitioner`, `BroadcastService`, and `RunnableTask`
  (runtime); `DistCollection.SumOf` (api); and the public IDs `ShuffleId`, `PartitionId`, and
  `BroadcastId` that the SPI signatures name.
- **(c) Public but implementation-facing.** `Plan`, `Rel`, `Expr`, `Partition`, `JobScope`,
  `WorkerLocals`, `MorselExecutor`, `MorselExecutors`, `ExecutionModuleInit`, and the rest of the
  `scarlet-core` types: public because the plan model and the module wiring are exposed, but not a
  stable embedder surface.

The aim within 0.1.x: patch releases keep categories (a) and (b) source- and binary-compatible;
category (c) types follow the minor-release rules. Whether (c) deserves any stronger guarantee is
an open point below.

## Rules for SPI traits (category b)

The SPI traits carry abstract methods (`ExecutionService`, `TaskScheduler`, `ShuffleService`,
`Partitioner`, `BroadcastService`, `DistCollection.SumOf.apply`). Outside implementers compile
against them, so:

- **Adding an abstract method is breaking.** It breaks every outside implementer at compile time
  and at runtime (their shipped class lacks the method). Never do this within 0.1.x.
- Prefer a **default method** with a conservative default, or a **new trait** that extends the old
  one and adds the method.
- Changing an existing abstract or default method's signature is breaking; add a new method and
  deprecate the old one instead.
- Adding a default method is source- and binary-compatible for implementers, but it is a
  behavioral decision: the default runs for existing implementations. Choose it deliberately.

## Rules for case classes, enums, and sealed traits

- **Case classes.** Adding, removing, reordering, or retyping a constructor parameter changes
  `apply`/`unapply`/`copy` and the `Product` arity — a binary break for external callers and a
  source break for pattern matchers, even when the parameter has a default. #980 kept the
  `DistCollection` case-class shape identical for exactly this reason. Within 0.1.x, do not change
  the shape of a category (a) or (b) case class; add companion helpers or new methods instead. A
  field that is truly needed lands in a minor release with a `CHANGELOG.md` entry.
- **Enums.** Adding a case compiles for non-exhaustive matches but breaks exhaustive external
  matches, a source break. Treat the cases of public enums as stable within 0.1.x; removing or
  renaming one is breaking.
- **Sealed traits.** Adding a subclass is fine for the producer side but breaks external
  exhaustive matches. This matters mainly where a sealed type is user-facing; the plan model is
  category (c) and follows the minor rules.

## Deprecation before removal

Any removal from categories (a) or (b) is preceded by at least one minor version in which the
member is `@deprecated` with a removal note and a `CHANGELOG.md` entry. Removal happens in a minor
version, never in a patch.

## Checking compatibility by hand (until MiMa is added)

There is no MiMa or other binary-compatibility plugin yet — deliberately deferred (open point
below). Until one is added, a contributor checks a change by hand:

```sh
sbt ";scarlet-api/package; scarlet-core/package; scarlet-runtime/package"  # per touched module
javap -public -classpath <old-jar> <fully.qualified.Class>                  # and the new jar
```

Run it for every category (a) and (b) type before and after the change and diff the output. A
removed or retyped public member, a changed access flag, or a new abstract member is breaking and
needs a minor-version decision. The same diff catches public-surface accretion; the public surface
should only grow deliberately.

## Open points (not decided yet)

- Whether category (c) types receive any guarantee beyond the minor-release rules.
- When, and for which modules, MiMa or an equivalent gate is added.
- The exact guarantee set fixed at the first `0.1.0` release; until then nothing is promised.
