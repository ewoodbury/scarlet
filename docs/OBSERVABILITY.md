# Scarlet observability reference

What a JVM host can observe today from one Scarlet action: the log lines Scarlet emits through the
JDK's `System.Logger`, what is deliberately not logged, and the per-action metrics the public
measured actions return. Every claim cites the code on `origin/main`. Docs only: this document
describes current behavior; it adds no metrics and no log events.

## Logging mechanism

`ScarletLogger`
(`modules/scarlet-runtime/src/main/scala/com/ewoodbury/scarlet/runtime/ScarletLogger.scala`)
wraps `java.lang.System.Logger`, so the library carries no logging dependency and needs no
backend: a host routes Scarlet's lines with whatever `System.Logger` backend it installs
(`modules/scarlet-runtime/src/main/scala/com/ewoodbury/scarlet/runtime/ScarletLogger.scala:3-7`).
The class is `private[scarlet]`; a host never holds a logger instance, only configures the backend.
Messages are by-name, so a disabled level never builds the message string
(`modules/scarlet-runtime/src/main/scala/com/ewoodbury/scarlet/runtime/ScarletLogger.scala:4-5`).
The levels Scarlet uses are DEBUG, INFO, WARNING, and ERROR
(`modules/scarlet-runtime/src/main/scala/com/ewoodbury/scarlet/runtime/ScarletLogger.scala:11-22`).
The default JUL console handler prints INFO and above
(`modules/scarlet-runtime/src/main/scala/com/ewoodbury/scarlet/runtime/ScarletLogger.scala:6`).

There are no console prints anywhere in the main sources: no `println`, no `System.err`, no
`printStackTrace`. Every line goes through `ScarletLogger.named(name)`, which is
`System.getLogger(name)` (`modules/scarlet-runtime/src/main/scala/com/ewoodbury/scarlet/runtime/ScarletLogger.scala:27-28`).

### Logger names

Set levels per name with your `System.Logger` backend. The twelve names used in the main sources:

| Logger name | Source |
| --- | --- |
| `com.ewoodbury.scarlet.execution.DefaultExecutionService` | `modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/DefaultExecutionService.scala:36` |
| `com.ewoodbury.scarlet.execution.DAGScheduler` | `modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/DAGScheduler.scala:13` |
| `com.ewoodbury.scarlet.execution.StageExecutor` | `modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/StageExecutor.scala:27` |
| `com.ewoodbury.scarlet.execution.StageGraphValidation` | `modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/StageGraphValidation.scala:16` |
| `com.ewoodbury.scarlet.execution.LoweringTrace` | `modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/LoweringTrace.scala:22` |
| `com.ewoodbury.scarlet.execution.ExecutionPlanner` | `modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/ExecutionPlanner.scala:149` |
| `com.ewoodbury.scarlet.execution.ShuffleHandler` | `modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/ShuffleHandler.scala:12` |
| `com.ewoodbury.scarlet.execution.JoinExecutor` | `modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/JoinExecutor.scala:17` |
| `com.ewoodbury.scarlet.execution.Task` | `modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/Task.scala:18` |
| `com.ewoodbury.scarlet.execution.WideGroupSpill` | `modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/WideGroupSpill.scala:29` |
| `com.ewoodbury.scarlet.runtime.TaskExecutionWrapper` | `modules/scarlet-runtime/src/main/scala/com/ewoodbury/scarlet/runtime/TaskExecutionWrapper.scala:17` |
| `com.ewoodbury.scarlet.runtime.local.LocalTaskScheduler` | `modules/scarlet-runtime/src/main/scala/com/ewoodbury/scarlet/runtime/local/LocalTaskScheduler.scala:46` |

## INFO lines

All four INFO lines come from `DefaultExecutionService`, and all carry the job id
(`query.jobId.toLong`). A host sees them on the
`com.ewoodbury.scarlet.execution.DefaultExecutionService` logger.

| Line | When | Source |
| --- | --- | --- |
| `DefaultExecutionService: query job=<jobId> failed by cancellation` | A public action fails with `CancellationException` (the query was cancelled through its cancellation token) | `modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/DefaultExecutionService.scala:63-69` |
| `DefaultExecutionService: query job=<jobId> failed by timeout` | A public action fails with `TimeoutException` | `modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/DefaultExecutionService.scala:70-71` |
| `DefaultExecutionService: query job=<jobId> published <files> spill file(s), <bytes> byte(s)` | The action's sink counted published spill files; emitted only when the count is above zero, at the end of the action | `modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/DefaultExecutionService.scala:73-89` |
| `DefaultExecutionService: query job=<jobId> row fallback; columnar lowering declined node=<planNode>` | The plan runs on rows: the columnar lowering declined the plan node named in the line | `modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/DefaultExecutionService.scala:639-644` |

The spill line was added by assignment 116 (#991). A public compatibility run binds its own
counting sink for the run, so the line appears for public actions even when a host installed no
counting sink
(`modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/DefaultExecutionService.scala:41-56`).

## WARNING and ERROR lines

| Line | Level | When | Carries id | Source |
| --- | --- | --- | --- | --- |
| `lowering refused node=<node> kind=<kind> lowering=<lowering>` | WARNING | `traceLowering` is on and a lowering returns `None`; one line per plan that stays empty; the fallback form is `lowering refused node=<node> kind=none lowering=PhysicalPlanner` | no | `modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/LoweringTrace.scala:37`, `:96-103` |
| `Stage <id> has no input partitions` | WARNING | A stage was scheduled with no input partitions | no | `modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/StageExecutor.scala:75` |
| `Warning: Stage ID sequence has gaps. Missing IDs: <ids>` | WARNING | Stage graph validation finds a gap in the stage id sequence | no | `modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/StageGraphValidation.scala:186-190` |
| `group spill splitCount capped at <cap> files (wanted <wanted>)` | WARNING | A wide group spill wanted more split files than the cap allows | no | `modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/WideGroupSpill.scala:431` |
| `Task <taskId> failed on attempt <attempt>` | WARNING | A task attempt failed; the throwable travels with the line | no | `modules/scarlet-runtime/src/main/scala/com/ewoodbury/scarlet/runtime/TaskExecutionWrapper.scala:53` |
| `Task <taskId> failed permanently after <attempt> attempts` | ERROR | The retry policy will not retry again; the original exception is rethrown | no | `modules/scarlet-runtime/src/main/scala/com/ewoodbury/scarlet/runtime/TaskExecutionWrapper.scala:63` |

The `LoweringTrace` WARNING fires only when the active conf's `traceLowering` flag is on
(`modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/LoweringTrace.scala:92-94`);
`PhysicalPlanner.lower` calls `traced` only then, and every other call returns before a string is
built. The default JUL console handler shows WARNING, so the line appears with the flag on even
without a host backend
(`modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/LoweringTrace.scala:7-11`).
A speculative `None` that a later arm recovers is dropped: the trace logs one line only when the
whole plan stays empty
(`modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/LoweringTrace.scala:12-15`).
`QueryExplain` captures the same line without logging and without the flag
(`modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/LoweringTrace.scala:17-19`).

## DEBUG lines

Visible only when a host enables DEBUG on the logger. They trace scheduling and task execution and
carry no job id:

- `LocalTaskScheduler`: `LocalTaskScheduler: submitting <n> tasks with parallelism=<p> and maxRetries=<r>`,
  `LocalTaskScheduler: submitting <n> tasks with explicit retry policy (maxRetries=<r>)`, and
  `LocalTaskScheduler: all tasks completed` (logged on success and on failure)
  (`modules/scarlet-runtime/src/main/scala/com/ewoodbury/scarlet/runtime/local/LocalTaskScheduler.scala:58-76`).
- `TaskExecutionWrapper`: `Executing task <taskId> (attempt <n>)`,
  `Task <taskId> succeeded on attempt <n>`, and
  `Retrying task <taskId> in <ms>ms (attempt <a>/<total>)`
  (`modules/scarlet-runtime/src/main/scala/com/ewoodbury/scarlet/runtime/TaskExecutionWrapper.scala:46-59`).
- `DAGScheduler`: four lines tracing multi-stage execution start, stage-graph build, and completion
  (`modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/DAGScheduler.scala:54-62`).
- `Task`: one line per task kind on its partition, e.g.
  `[<thread>] StageTask on partition`
  (`modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/Task.scala:58`, `:72`,
  `:96`, `:124`, `:153`, `:185`, `:217`, `:253`).
- `StageExecutor`: `Using join strategy: <strategy> for stage <id>` and `Using <operation> for
  stage <id>` (`modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/StageExecutor.scala:218`,
  `:243`).
- `ExecutionPlanner`: `ExecutionPlanner: executing stage <id>` and `Shuffle write for stage <id>:
  <reason>` (`modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/ExecutionPlanner.scala:164`,
  `:201`).
- `ShuffleHandler` (four lines: `:88`, `:184`, `:243`, `:278`) and `JoinExecutor` (`:44`): debug
  lines tracing shuffle and join work
  (`modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/ShuffleHandler.scala:88`,
  `modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/JoinExecutor.scala:44`).

## What is not logged

- **General action failures.** `noteQueryFailure` handles `CancellationException` and
  `TimeoutException` only; any other failure rethrows with no line
  (`modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/DefaultExecutionService.scala:64-72`).
- **Columnar kernel refusals.** The `scarlet-columnar` module has no logger at all. A kernel
  decline throws `ColumnarFallback`, which `Executor` and `RunAction` catch and turn into `None`
  without logging (`modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/Executor.scala:79`,
  `:85`, `:92`, `:99`, `:105`, `:129`, `:137`). The row-plan fallback (`runRow`) logs the one INFO
  row-fallback line above, but the other fallback routes — the decoded row paths of `RowBoundary`,
  `mapValuesDecoded`, `rowSet`, and `joinedSumRows`
  (`modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/DefaultExecutionService.scala:110-176`) —
  have no log line. A host watching for fallbacks sees the INFO line only when the plan itself
  reruns on the row path.
- **Queries that do not spill.** The spill line fires only when the action's sink counted published
  spill files above zero
  (`modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/DefaultExecutionService.scala:83-89`).
- **Query start and end.** No line marks a successful query's start or completion at INFO or above.

## Execution metrics

`ExecutionMetrics`
(`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/ExecutionMetrics.scala`) is what
one measured action ran and published. The counters come from the action's own query-scoped metrics
sink, so two concurrent measured actions never mix numbers, and from the query's memory account at
the end of the action, before the job releases
(`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/ExecutionMetrics.scala:5-22`).

| Field | Type | Meaning |
| --- | --- | --- |
| `wallTime` | `FiniteDuration` | Covers the action itself, not context setup or job release (`:10`) |
| `outputRows` | `Option[Long]` | The number of result rows where the action returns rows, and `None` where it returns a scalar (a count) (`:11-12`) |
| `peakAccountedBytes` | `Long` | The peak the query's `MemoryAccount` accounted: the group, sort, and live column-batch working sets that reserved. Not a heap measurement; does not count driver-side collections or unreserved buffers (`:13-15`) |
| `spillFileCount` | `Long` | The spill files the query published; zero when the query never spilled (`:16-17`) |
| `spillByteCount` | `Long` | The spill bytes the query published; zero when the query never spilled (`:16-17`) |
| `publishedBatches` | `Long` | The number of column batches the query published; a row-only run publishes none (`:18-19`) |
| `columnarPath` | `Boolean` | The path the planner chose for the plan the action ran: `true` when the columnar lowering accepted it, `false` when the plan runs on rows. The same decision `explain` reports, not a trace of kernels that ran after a mid-execution fallback (`:20-22`) |

Two public actions return metrics, both on `DistCollection` and both returning
`Measured(result, metrics)` (`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/Measured.scala:8`):

- `collectMeasured(): Measured[Iterable[A]]`
  (`modules/scarlet-api/src/main/scala/com/ewoodbury/scarlet/api/DistCollectionActions.scala:86`)
- `countMeasured(): Measured[Long]`
  (`modules/scarlet-api/src/main/scala/com/ewoodbury/scarlet/api/DistCollectionActions.scala:93`)

There is no public metrics listener: metrics arrive only as the return value of those two actions,
pulled per action. Assignment 119 adds a listener later; it is not merged, so this document
describes the pull-only behavior.

## QueryOptions

`QueryOptions`
(`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/QueryOptions.scala:29-45`) bounds
one action and never mutates `ScarletConf` for other queries
(`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/QueryOptions.scala:10-13`). Of its
fields, these are the ones a host observes through limits, cancellation, or the log lines above:

| Field | Type | Observation |
| --- | --- | --- |
| `memoryLimitBytes` | `Option[Long]` | A reservation over the limit fails the query with `MemoryLimitExceededException`, which names the limit and the observed bytes (`:15-20`, `:30-31`). Not a log line; the exception is the signal |
| `spillMaxFiles` | `Option[Int]` | Per-query exclusive cap on files one spill store may publish; `None` uses the process conf (`:22-24`, `:32-35`). Affects the spill line's file count |
| `spillMaxBytes` | `Option[Long]` | Per-query exclusive cap on bytes one spill store may publish; `None` uses the process conf (`:36-39`). Affects the spill line's byte count |
| `timeout` | `Option[FiniteDuration]` | Fires the query's cancellation token when it elapses; the query fails at its next checkpoint with `java.util.concurrent.TimeoutException` (`:24-26`, `:40-41`). The host sees the timeout INFO line and the `TimeoutException` |
| `cancellation` | `Option[CancellationToken]` | A token another thread cancels to stop the query at its next checkpoint (`:42-45`). The host sees the cancellation INFO line and the `CancellationException` |

Cancellation is cooperative: checkpoints sit at query start, task attempts, and morsel dispatches,
so a single long user function cannot be preempted
(`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/QueryOptions.scala:26-27`). The
timeout and cancellation lines are the two INFO failure lines above; both fire at a checkpoint,
never mid-function.

A host can bind options for any block with `QueryOptions.using(options)(body)`; public entry points
call it, and pool workers inherit the bound options through `WorkerLocals`
(`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/QueryOptions.scala:10-13`,
`:66-75`). `QueryOptions.default` keeps today's behavior: no limit, no caps, no timeout, no
cancellation (`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/QueryOptions.scala:60-61`).
