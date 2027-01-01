# Scarlet configuration reference

How a host configures an engine and a query on the current main. There is no
configuration class to build or install: an engine is created with defaults,
and per-query bounds are passed with `QueryOptions`. Everything else is an
internal default that a host cannot change.

## Creating an engine

The Scala API creates an engine over the default configuration:

```scala
import com.ewoodbury.scarlet.api.ScarletEngine

val engine = ScarletEngine.create()
```

`ScarletEngine.create()` owns its thread pool. `ScarletEngine.create(executor)`
borrows a caller-supplied `ExecutorService` for row tasks; the pool keeps
running after `engine.close()`. There is no overload that takes thread counts,
partition counts, or spill settings.

The Java API is the same shape:

```java
import com.ewoodbury.scarlet.javaapi.ScarletEngine;

ScarletEngine engine = ScarletEngine.create();
```

The SQL engine adds an optional user-function bundle:

```scala
Sql.run(...)               // one-shot, default engine
Engine.create()            // Java SQL engine, default configuration
Engine.create(functions)   // Java SQL engine with SqlFunctions
```

Neither engine exposes a settings object. `create` always uses the internal
defaults listed under [Internal defaults](#internal-defaults).

## Bounding one query: `QueryOptions`

`QueryOptions` bounds a single action and never mutates configuration for
other queries. All five fields default to `None`, which keeps the default
behavior: no limit, no timeout, no cancellation.

Scala:

```scala
import com.ewoodbury.scarlet.core.QueryOptions
import scala.concurrent.duration.DurationInt

val options = QueryOptions(
  memoryLimitBytes = Some(64L * 1024 * 1024),
  timeout = Some(30.seconds),
  maxInputRows = Some(1_000_000),
  maxResultRows = Some(10_000),
)

// Pass to an action overload that takes options, or bind for one block:
QueryOptions.using(options) {
  engine.collect(table)
}
```

Java, via a builder:

```java
QueryOptions options = QueryOptions.builder()
    .memoryLimitBytes(64L * 1024 * 1024)
    .timeout(Duration.ofSeconds(30))
    .maxInputRows(1_000_000)
    .maxResultRows(10_000)
    .build();
```

| Field | Effect |
| --- | --- |
| `memoryLimitBytes` | Bounds the accounted working set (groups, sorts, live column batches). Exceeding it fails with `MemoryLimitExceededException`. It is not a hard heap cap. |
| `timeout` | Fails the action once the deadline passes, at a checkpoint. |
| `cancellation` | A `CancellationToken` checked at checkpoints. |
| `maxInputRows` | Bounds the leaf source rows of the action. |
| `maxResultRows` | Bounds the rows an action returns. Scalar aggregates are exempt. |

## Memory for all queries of a process

All queries of a JVM share one memory pool. It is half of the heap unless the
system property `scarlet.memory.limit` says otherwise: a share of the heap
such as `-Dscarlet.memory.limit=60%`, or a size such as
`-Dscarlet.memory.limit=4g`. It is read once, when the first query starts.

- A new query waits up to 10 seconds while the pool is full, then fails.
- A running query that needs more than is left fails at once.
- Both failures are a `MemoryLimitExceededException` whose message names the
  pool and the setting.
- A scan starts fewer workers when the pool has no room for the pages of all
  of them.

`QueryOptions` can limit one query further. The pool counts the arrays that
Scarlet tracks, not the whole heap.

## Environment and defaults

`SCARLET_TRACE_LOWERING=1` is the only environment variable that affects the
configuration. The process starts with the lowering trace on exactly when the
variable is `1`; any other value, and an unset variable, leave it off. The
flag prints one stderr line per lowering that returns `None`, naming the plan
node, its kind, and the lowering.

Every other default is fixed in the internal configuration below. There is no
file, system property, or service loader that overrides them.

## Internal defaults

The runtime defaults live in `EngineConfig`, a `private[scarlet]` case class
in `modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/internal/EngineConfig.scala`.
It is not public API: no constructor, getter, or setter is exposed, and hosts
cannot change any of these values. They are listed here so a host can tell
what the defaults do, not so it can set them.

| Field | Default | Controls |
| --- | --- | --- |
| `defaultPartitions` | `4` | Number of partitions to use for outputs when not otherwise specified. |
| `threadPoolSize` | `4` | Size of the thread pool backing the local `TaskScheduler`. |
| `sortSamplePerPartition` | `20` | Approximate samples per logical partition to estimate sort key distribution. |
| `sortMaxSample` | `20000` | Cap on total number of samples to bound driver memory. |
| `broadcastJoinThreshold` | `1000` | Size threshold (in records) below which broadcast-hash join is preferred. |
| `broadcastBuildBudgetBytes` | `64 MiB` | Byte budget for a broadcast join's build table only; an estimate above it throws and does not fall back to the row path. |
| `enableSortMergeJoin` | `true` | Whether sort-merge join is enabled for large datasets. |
| `maxTaskRetries` | `3` | Maximum number of retries for failed tasks. |
| `baseRetryDelayMs` | `1000` | Base delay between retries, exponential backoff. |
| `maxRetryDelayMs` | `30000` | Maximum backoff delay. |
| `columnarExecution` | `true` | When true, `Int` and `(Int, Int)` plans run on the columnar kernels. |
| `optimize` | `true` | When true, the bound relation is simplified before the wide plan is rebuilt. |
| `columnarBatchSize` | `8192` | Rows per morsel on the columnar path. |
| `spillEnabled` | `true` | When true, an over-budget bucket or build spills to disk instead of staying in memory. Spill is on by default; `EngineOptions(spill = None)` or `-Dscarlet.spill=false` turns it off. |
| `spillBudgetBytes` | `64 MiB` | Byte budget for one bucket, build table, or sorted side before spill or sub-partitioning. |
| `spillDirectory` | `""` | Empty selects the spill store default, `java.io.tmpdir/scarlet-spill`, outside the repository. |
| `spillMaxFiles` | `1024` | Exclusive cap on files one spill store may publish. |
| `spillMaxBytes` | `8 GiB` | Exclusive cap on bytes one spill store may publish. Not a cap for the query or the process. |
| `spillFanIn` | `8` | Fan-in of a spilled sort-merge or pair sort: at most this many sorted runs are merged at once. |
| `traceLowering` | `false` | When true, a lowering that returns `None` prints one stderr line. On only when `SCARLET_TRACE_LOWERING=1`. |

The three retry fields feed a derived exponential-backoff retry policy
(`maxRetries = 3`, base delay 1000 ms, maximum delay 30000 ms).

See [SPILL-AND-NULLS.md](SPILL-AND-NULLS.md) for what spills and when, and
[CROSS-ENGINE.md](CROSS-ENGINE.md) for the benchmark protocol.
