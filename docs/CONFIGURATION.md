# Scarlet configuration reference

A field-by-field reference for JVM hosts: every `ScarletConf` field on `origin/main`, its type,
default, and what it controls; the construction-time validation; how a host sets configuration
today; and the environment inputs that affect the defaults. Every claim cites the code
(`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/ScarletConf.scala` unless another
path is named).

`ScarletConf` is one immutable case class
(`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/ScarletConf.scala:9-139`). A host
builds it with named arguments, and the process-wide active instance is what the engine reads.

## Fields

| Field | Type | Default | Controls |
| --- | --- | --- | --- |
| `defaultShufflePartitions` | `Int` | `4` | Number of partitions to use for shuffle outputs when not otherwise specified (`:10-11`) |
| `threadPoolSize` | `Int` | `4` | Size of the thread pool backing the local `TaskScheduler` (`:12-13`) |
| `sortSamplePerPartition` | `Int` | `20` | Approximate samples per logical partition to estimate sort key distribution (`:14-15`) |
| `sortMaxSample` | `Int` | `20000` | Cap on total number of samples to bound driver memory (`:16-17`) |
| `broadcastJoinThreshold` | `Long` | `1000` | Size threshold (in number of records) below which broadcast-hash join is preferred (`:18-19`) |
| `broadcastBuildBudgetBytes` | `Long` | `67108864` (64 MiB) | Byte budget for the broadcast join's build table only, not the rest of the query; the check runs after that input is evaluated, an estimate above the budget throws `IllegalStateException` and does not fall back to the row path, and a full outer join's matched-row bitmaps are allocated beside the table and are not part of this budget (`:20-26`) |
| `enableSortMergeJoin` | `Boolean` | `true` | Whether to enable sort-merge join for large datasets; if false, always uses shuffle-hash join (`:27-31`) |
| `maxTaskRetries` | `Int` | `3` | Maximum number of retries for failed tasks (`:34-35`) |
| `baseRetryDelayMs` | `Long` | `1000` | Base delay between retries in milliseconds (exponential backoff) (`:36-37`) |
| `maxRetryDelayMs` | `Long` | `30000` | Maximum backoff delay to prevent excessive waits (`:38-39`) |
| `columnarExecution` | `Boolean` | `true` | When true, `Int` and `(Int, Int)` plans run on the columnar kernels (`:40-41`) |
| `optimize` | `Boolean` | `true` | When true, the bound `Rel` is simplified before the wide plan is rebuilt; SQL always rebuilds that plan from `Rel`, and the rewrite pushes a filter under a project and drops an unused inner project column (`:42-47`) |
| `columnarBatchSize` | `Int` | `8192` | Rows per morsel on the columnar path (`:48-49`) |
| `spillEnabled` | `Boolean` | `false` | When true, a grouped-sum bucket, an int/long/string `reduceByKey` bucket, an int/long/string `countByKey` bucket, an inner broadcast build, an int/long/string shuffle-hash build bucket, a sort-merge partition, or an int/long/string-pair sort whose estimate exceeds `spillBudgetBytes` is spilled; off by default, so each stays in memory; outer hash and broadcast joins do not read this flag, an int outer sort-merge does and writes runs, the long and string variants read the flag and throw when the estimate is over budget without writing, and spilled buckets and exchanges follow the per-kernel rules in the field's scaladoc (`:50-73`). SQL and DataFrame groups, sorts, inner and left joins, `DISTINCT`, set operations and windows spill too; see [SPILL-AND-NULLS.md](SPILL-AND-NULLS.md) |
| `spillBudgetBytes` | `Long` | `67108864` (64 MiB) | Byte budget for one grouped-sum bucket, one int/long/string `reduceByKey` bucket, one int/long/string `countByKey` bucket, one inner-join build table, one int/long/string shuffle-hash build bucket, the sorted sides of one sort-merge partition, and the sorted input of one int/long/string-pair sort; the per-kernel over-budget behavior (partition, sub-partition, throw, or write runs) is in the field's scaladoc (`:74-106`) |
| `spillDirectory` | `String` | `""` | Directory for spill files; empty selects the spill store default, `java.io.tmpdir/scarlet-spill`, which is outside the repository (`:107-111`, `modules/scarlet-columnar/src/main/scala/com/ewoodbury/scarlet/columnar/SpillStore.scala:262-264`). Containers and machines must not share it: each deletes the files of the other |
| `spillMaxFiles` | `Int` | `1024` | Exclusive cap on files one spill store may publish; the default is the same cap as the spill store, a store may publish at most one file fewer than this, and a spilled join caps its partition count at one less than this, one file per partition (`:112-117`) |
| `spillMaxBytes` | `Long` | `8589934592` (8 GiB) | Exclusive cap on bytes one spill store may publish; the default is the same cap as the spill store (`:118-122`). Not a cap for the query or the process |
| `spillFanIn` | `Int` | `8` | Fan-in of a spilled sort-merge or spilled int/long/string-pair sort: at most this many sorted runs are merged at once, a side or sort with more runs is merged in passes until one run remains, and a value below 2 is rejected at construction because a pass would not shrink the runs (`:123-131`) |
| `traceLowering` | `Boolean` | `false` | When true, a lowering that returns `None` prints one stderr line naming the plan node, its kind, and the lowering; off by default, and the process starts with this on only when `SCARLET_TRACE_LOWERING=1`; `lower` reads the flag once and does not build the line when it is false (`:132-138`) |

The three task retry fields feed the derived `retryPolicy`
(`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/ScarletConf.scala:168-173`):
`RetryPolicy.ExponentialBackoff(maxRetries = maxTaskRetries, baseDelay = baseRetryDelayMs
millis, maxDelay = maxRetryDelayMs millis)`.

## Validation

Construction runs fourteen `require`s
(`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/ScarletConf.scala:141-166`), each
throwing an `IllegalArgumentException` with the message shown:

| Field | Accepted range | Message on violation |
| --- | --- | --- |
| `spillFanIn` | `>= 2` | `spillFanIn must be >= 2, got $spillFanIn` (`:141`) |
| `defaultShufflePartitions` | `> 0` | `defaultShufflePartitions must be > 0, got $defaultShufflePartitions` (`:142-145`) |
| `threadPoolSize` | `> 0` | `threadPoolSize must be > 0, got $threadPoolSize` (`:146`) |
| `sortSamplePerPartition` | `> 0` | `sortSamplePerPartition must be > 0, got $sortSamplePerPartition` (`:147-150`) |
| `sortMaxSample` | `> 0` | `sortMaxSample must be > 0, got $sortMaxSample` (`:151`) |
| `columnarBatchSize` | `> 0` | `columnarBatchSize must be > 0, got $columnarBatchSize` (`:152`) |
| `spillMaxFiles` | `> 0` | `spillMaxFiles must be > 0, got $spillMaxFiles` (`:153`) |
| `spillMaxBytes` | `> 0` | `spillMaxBytes must be > 0, got $spillMaxBytes` (`:154`) |
| `broadcastJoinThreshold` | `>= 0` | `broadcastJoinThreshold must be >= 0, got $broadcastJoinThreshold` (`:155-158`) |
| `broadcastBuildBudgetBytes` | `>= 0` | `broadcastBuildBudgetBytes must be >= 0, got $broadcastBuildBudgetBytes` (`:159-162`) |
| `maxTaskRetries` | `>= 0` | `maxTaskRetries must be >= 0, got $maxTaskRetries` (`:163`) |
| `baseRetryDelayMs` | `>= 0` | `baseRetryDelayMs must be >= 0, got $baseRetryDelayMs` (`:164`) |
| `maxRetryDelayMs` | `>= 0` | `maxRetryDelayMs must be >= 0, got $maxRetryDelayMs` (`:165`) |
| `spillBudgetBytes` | `>= 0` | `spillBudgetBytes must be >= 0, got $spillBudgetBytes` (`:166`) |

Six fields accept zero: `broadcastJoinThreshold` (no record count is ever below a zero threshold,
so broadcast join is never preferred), `broadcastBuildBudgetBytes` (a zero budget throws for any
non-empty build table, `modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/RunJoin.scala:203-208`),
`maxTaskRetries` (a failed task is never retried), and `spillBudgetBytes` (every over-zero
estimate is over budget). `baseRetryDelayMs` and `maxRetryDelayMs` also accept zero at
construction, but the derived `retryPolicy` requires a positive `baseDelay`
(`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/RetryPolicy.scala:57`), so
`baseRetryDelayMs = 0` fails later with `IllegalArgumentException: baseDelay must be positive`
when a query builds its retry policy, and `maxRetryDelayMs = 0` fails the
`maxDelay >= baseDelay` check below unless the base delay is zero too. The other eight reject zero, and `spillFanIn` rejects everything below 2.
`spillDirectory` accepts any string, empty included; empty is the documented way to take the spill
store default.

One cross-field constraint lives outside the case class: the derived `retryPolicy` builds
`RetryPolicy.ExponentialBackoff`, which requires `maxDelay >= baseDelay`
(`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/RetryPolicy.scala:58`). A conf
with `maxRetryDelayMs < baseRetryDelayMs` passes construction and fails when a query builds its
retry policy (`modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/QueryContext.scala:156`),
with `IllegalArgumentException: maxDelay must be >= baseDelay`.

## Setting configuration today

`ScarletConf.get` returns the active configuration and `ScarletConf.set` overrides it at runtime
(`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/ScarletConf.scala:200-205`). Both
are process-wide: outside a `ScarletEngine` action, the active instance is one `@volatile` field
read by every engine component, so `set` changes the configuration for every static-facade query
in the JVM from that point on. A host that runs two workloads with different settings in one JVM
through the static facade has to serialize `set` calls around the queries that need each
configuration. Assignment 118 (#994) added `com.ewoodbury.scarlet.api.ScarletEngine`, a
closeable engine that owns one immutable `ScarletConf`: while an engine action runs,
`ScarletConf.get` on the calling thread and on that action's pool workers returns the engine's
conf, and the process conf is left untouched. This section describes the process-wide static
facade.

`QueryOptions` bounds one query — memory limit, per-query spill caps, timeout, cancellation
(`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/QueryOptions.scala:5-56`) — but it
never mutates `ScarletConf` for other queries
(`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/QueryOptions.scala:10-13`).

## Memory for all queries of a process

All queries of a JVM share one memory pool. It is half of the heap unless the system property
`scarlet.memory.limit` says otherwise: a share of the heap such as `-Dscarlet.memory.limit=60%`,
or a size such as `-Dscarlet.memory.limit=4g`. It is read once, when the first query starts.

- A new query waits up to 10 seconds while the pool is full, then fails.
- A running query that needs more than is left fails at once.
- Both failures are a `MemoryLimitExceededException` whose message names the pool and the setting.
- A scan starts fewer workers when the pool has no room for the pages of all of them.

`QueryOptions` can limit one query further. The pool counts the arrays that Scarlet tracks, not
the whole heap.

## Environment and defaults

- `SCARLET_TRACE_LOWERING` is the only environment variable that affects the configuration. The
  process starts with `traceLowering` on exactly when
  `SCARLET_TRACE_LOWERING=1` (`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/ScarletConf.scala:184-188`):
  `traceEnabled` accepts only the string `"1"`, and the process-wide instance is built with
  `traceLowering = traceEnabled(sys.env.get("SCARLET_TRACE_LOWERING"))`. Any other value, and an
  unset variable, leave the flag at its `false` default.
- `spillDirectory` defaults to the empty string, which selects the spill store default
  `java.io.tmpdir/scarlet-spill`, outside the repository
  (`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/ScarletConf.scala:107-111`,
  `modules/scarlet-columnar/src/main/scala/com/ewoodbury/scarlet/columnar/SpillStore.scala:262-264`).
- `spillEnabled` defaults to `false`
  (`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/ScarletConf.scala:73`), so spill
  work is opt-in.
- Every other default is the case-class default in the table above; there is no file, system
  property, or service loader that overrides `ScarletConf`.

## Example

Building a configuration with public APIs only, installing it, and restoring the defaults:

```scala
import com.ewoodbury.scarlet.core.ScarletConf

val conf = ScarletConf(
  defaultShufflePartitions = 8,
  threadPoolSize = 4,
  spillEnabled = true,
  spillBudgetBytes = 32L * 1024L * 1024L,
)

// Process-wide: every query from here on reads this configuration.
ScarletConf.set(conf)

// ... run queries ...

// Restore the defaults (still process-wide).
ScarletConf.set(ScarletConf())
```

A zero or negative value in one of the validated fields fails at construction with the
`IllegalArgumentException` named in the validation table, before anything runs.
