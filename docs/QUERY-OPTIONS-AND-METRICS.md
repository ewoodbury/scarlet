# Query options, metrics, and listener reference

How a JVM host bounds one query, reads per-run metrics, and observes query events through the
public listener SPI. Every claim cites the code on `origin/main` (`d1c9a47b`); docs only, this
document adds no API. Citations without a module prefix are relative to
`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/` (`QueryOptions.scala`,
`CancellationToken.scala`, `QueryWatchdog.scala`, `ExecutionMetrics.scala`, `Measured.scala`,
`QueryMetricsListener.scala`, `WorkerLocals.scala`, `MemoryLimitExceededException.scala`,
`RetryPolicy.scala`, `NonRetryable.scala`) or
`modules/scarlet-api/src/main/scala/com/ewoodbury/scarlet/api/` (`DistCollectionActions.scala`,
`RetainedQueryOptions.scala`, `ScarletEngine.scala`), as named. Other files are
`modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/`
(`DefaultExecutionService.scala`, `QueryContext.scala`, `MemoryAccount.scala`),
`modules/scarlet-sql/src/main/scala/com/ewoodbury/scarlet/sql/Sql.scala`,
`modules/scarlet-runtime/src/main/scala/com/ewoodbury/scarlet/runtime/TaskExecutionWrapper.scala`,
and `modules/scarlet-columnar/src/main/scala/com/ewoodbury/scarlet/columnar/`
(`SpillStore.scala`, `MorselScheduler.scala`).

## QueryOptions and CancellationToken

`QueryOptions` is an immutable case class of per-query bounds (`QueryOptions.scala:29-45`). Every
field defaults to `None`, so `QueryOptions()` and `QueryOptions.default` keep the process
behavior (`QueryOptions.scala:60-61`). Options are per query and never mutate `ScarletConf` for
other queries (`QueryOptions.scala:10-13`).

| Field | Type | Default | Validation | Effect | Source |
| --- | --- | --- | --- | --- | --- |
| `memoryLimitBytes` | `Option[Long]` | `None` | must be `> 0` | Bounds the query's accounted working set in `MemoryAccount` (group, sort, and live column-batch reservations), not the heap; a reservation over it throws `MemoryLimitExceededException` | `QueryOptions.scala:30-31`, `:47-50`; `QueryContext.scala:131-141`; `MemoryAccount.scala:18-21`, `:47-62` |
| `spillMaxFiles` | `Option[Int]` | `None` | must be `> 0` | Per-query exclusive cap on files one spill store may publish; replaces the process cap for stores opened while the options are bound on the calling thread; `None` uses the process conf | `QueryOptions.scala:32-35`, `:51`; `SpillStore.scala:339-350` |
| `spillMaxBytes` | `Option[Long]` | `None` | must be `> 0` | Per-query exclusive cap on bytes one spill store may publish; same replacement rule | `QueryOptions.scala:36-39`, `:52`; `SpillStore.scala:339-350` |
| `timeout` | `Option[FiniteDuration]` | `None` | `toNanos > 0` | Schedules the query's cancellation token to fire with `TimeoutException`; a timeout-only query gets an internal token; the query fails at its next checkpoint | `QueryOptions.scala:40-41`, `:53-56`; `QueryContext.scala:98-115`, `:201-210`; `QueryWatchdog.scala:27-35` |
| `cancellation` | `Option[CancellationToken]` | `None` | none | A token another thread can cancel; the query fails at its next checkpoint with `CancellationException` | `QueryOptions.scala:42-45`; `CancellationToken.scala:22-56` |

The validation failures are `IllegalArgumentException` from `require`, with messages
`memoryLimitBytes must be > 0, got <value>`, `spillMaxFiles must be > 0, got <value>`,
`spillMaxBytes must be > 0, got <value>`, and `timeout must be a positive duration, got <value>`
(`QueryOptions.scala:47-56`).

### Binding, nesting, and workers

`QueryOptions.using(options)(body)` binds `options` as the current thread's options and restores
the previous binding in `finally`, so it restores on return, throw, or cancellation
(`QueryOptions.scala:66-75`). Nesting is safe: an inner `using` wins for its own body and the
outer binding returns afterwards (`QueryOptions.scala:66-70`; pinned by
`modules/scarlet-tests/src/test/scala/com/ewoodbury/scarlet/execution/TestQueryOptions.scala:60-82`).
`QueryOptions.current` returns the bound options, or `QueryOptions.default` when none are bound
(`QueryOptions.scala:63-64`, `:77-78`).

The bound options reach pool workers through `WorkerLocals`. `WorkerLocals.snapshot()` captures
`QueryOptions.current` (along with `JobScope` and the engine conf override), and
`WorkerLocals.using(captured)(body)` re-binds those options around the worker body and restores
afterwards (`WorkerLocals.scala:36-53`). The externaluser pin shows a worker observing the token
passed on the submitting thread (`TestQueryOptions.scala:284-293`).

### Cancellation, timeout, and retryability

`CancellationToken.cancel()` may be called from any thread; the first call wins and records a
`java.util.concurrent.CancellationException("query cancelled")` (`CancellationToken.scala:24-28`).
`isCancelled`, `throwIfCancelled()`, and `firedCause` expose the recorded failure
(`CancellationToken.scala:42-56`). A `QueryOptions.timeout` fires the same token with a
`TimeoutException`; the timeout-only internal token is attached to the effective options so task
and morsel checkpoints see it (`CancellationToken.scala:34-40`, `:69-72`;
`QueryContext.scala:98-115`). The shared `QueryWatchdog` is one daemon thread with
remove-on-cancel scheduling, and each `QueryContext.run` cancels its watchdog handle in `finally`
(`QueryWatchdog.scala:7-35`; `QueryContext.scala:309-335`). The first cancel or timeout wins;
every later checkpoint throws the same recorded failure (`CancellationToken.scala:19-20`).

Cancellation is cooperative. `QueryContext.run` checks the token before the body and once more
after it returns, releasing the job on every path (`QueryContext.scala:309-335`). Task attempts
check before running (`TaskExecutionWrapper.scala:41-45`), and morsel dispatch/morsel checkpoints
call `CancellationToken.checkCurrent()` (`MorselScheduler.scala:156`, `:170`, `:265`). A single
long user function is not preempted (`QueryOptions.scala:26-27`; `CancellationToken.scala:15-17`).

`CancellationException` is permanent for `RetryPolicy` and is never retried
(`RetryPolicy.scala:111-121`). The query timeout failure is a `TimeoutException` mixed with
`NonRetryable` (`CancellationToken.scala:69-72`), and `RetryPolicy` treats any `NonRetryable`
failure as permanent before checking transient types (`RetryPolicy.scala:71-75`, `:111-127`).
`MemoryLimitExceededException` extends `IllegalArgumentException` with `NonRetryable`, exposes
`limitBytes` and `observedBytes`, and its message names the observed bytes and limit
(`MemoryLimitExceededException.scala:10-14`); a refused reservation leaves the account's used and
high-water values unchanged (`MemoryAccount.scala:53-62`). A plan using more accounted memory than
the limit can still spill data out of the account when spill is enabled
(`MemoryLimitExceededException.scala:7-8`).

## Entry points and SQL options retention

### DistCollection actions

`DistCollection` has explicit `QueryOptions` overloads for exactly four actions:
`collect(options)`, `collectColumns(options)`, `count(options)`, and `openColumns(options)`
(`DistCollectionActions.scala:36-37`, `:52-53`, `:86-87`, `:68-69`). They bind the given options
directly with `QueryOptions.using(options)` and do not look up retained options, so they override
any retained options (`DistCollectionActions.scala:17-20`, `:36-37`, `:52-53`, `:86-87`,
`:68-69`).

The other actions have no explicit-options overload. No-options actions call
`withRetainedOptions`, which looks up options retained for this exact plan instance and wraps the
action body in `QueryOptions.using(retained)` when found (`DistCollectionActions.scala:17-20`).
The actions that honor retained options are `collect` (`:28-29`), `collectColumns` (`:45-46`),
`openColumns` (`:61-62`), `count` (`:82-83`), `collectMeasured` (`:103-104`), `countMeasured`
(`:110-111`), `sum` (`:118-119`), `groupedSum` (`:131-132`), `take` (`:137-138`), `first` (via
`take`, `:143-144`), `reduce` and `fold` and `foreach` (via `collect`, `:150-151`, `:157`,
`:178`), and `aggregate` (`:164-172`). `explain()` does not look up retained options and executes
nothing (`DistCollectionActions.scala:95-96`).

A host can bind options around any action without an explicit overload with
`QueryOptions.using(options)(...)` (`QueryOptions.scala:66-75`). For a no-options action on a
collection that carries retained options, `withRetainedOptions` re-binds the retained options
inside the outer binding; the outer binding applies when no retained options are attached. Use
one of the four explicit overloads to override retained options. `collectMeasured` and
`countMeasured` have no explicit options overload; their options come from retained SQL options
or from a surrounding `QueryOptions.using` when no retained attachment exists
(`DistCollectionActions.scala:17-20`, `:103-111`).

### ScarletEngine

`ScarletEngine` binds its conf and runtime around the collection action via `scoped`
(`ScarletEngine.scala:153-156`). Its explicit `QueryOptions` overloads are `collect(collection,
options)`, `collectColumns(collection, options)`, `count(collection, options)`, and
`openColumns(collection, options)` (`ScarletEngine.scala:101-103`, `:112-116`, `:133-135`,
`:123-127`); each calls the matching collection action under `scoped`. The remaining engine
actions delegate to the collection actions under `scoped` and therefore inherit the collection's
retained-options behavior: `collect`, `collectColumns`, `openColumns`, `count`, `explain`,
`collectMeasured`, and `countMeasured` (`ScarletEngine.scala:97-147`). `explain`,
`collectMeasured`, and `countMeasured` have no explicit options overload on the engine
(`ScarletEngine.scala:137-147`). `scoped` itself only overrides `ScarletConf` and the runtime,
not `QueryOptions` (`ScarletEngine.scala:155`); `QueryOptions` remain per action or per
`QueryOptions.using` binding.

### SQL options retention

`SqlResult` has two cases: `Value(result: Long, plan: Plan[WideRow])` and `Rows(rows:
DistCollection[WideRow])` (`Sql.scala:6-9`). The four `Sql.run` overloads and the two `Sql.explain`
overloads are (`Sql.scala:19-86`):

- `Sql.run(statement, tables)` binds without per-query options and attaches nothing
  (`Sql.scala:19-21`).
- `Sql.run(statement, tables, options)` wraps the bind (and any scalar aggregate computed during
  it) in `QueryOptions.using(options)` (`Sql.scala:44-50`). For a `Rows` result it attaches
  `options` to `rows.plan` with `RetainedQueryOptions.attach`; a `Value` result is computed under
  the options and has no later rows to retain them (`Sql.scala:51-55`).
- `Sql.run(engine, statement, tables)` is `engine.scoped(run(statement, tables))`
  (`Sql.scala:28-33`).
- `Sql.run(engine, statement, tables, options)` is
  `engine.scoped(run(statement, tables, options))`, so it both uses the engine's conf/runtime and
  retains the options on a row result (`Sql.scala:61-67`).
- `Sql.explain` and `Sql.explain(engine, ...)` plan without executing and take no options; the
  plan's path is unchanged by options (`Sql.scala:69-86`).

`RetainedQueryOptions` is a `private[scarlet]` identity-keyed attachment map
(`RetainedQueryOptions.scala:21-34`). Its contract is:

- The key is the exact plan instance's identity, not structural equality, so two equal plans from
  two runs keep separate attachments (`RetainedQueryOptions.scala:14-18`, `:49-73`).
- The key holds the plan weakly with a `ReferenceQueue`; the attachment is expunged when the plan
  is collected, never while the plan is still reachable (`RetainedQueryOptions.scala:23-42`,
  `:65-69`). The externaluser suite pins that retained options survive `System.gc()` while the
  returned collection is reachable (`MetricsExternal.scala:240-244`).
- A later transformation builds a new plan and does not retain the options; a no-options run on a
  different plan is unaffected (`RetainedQueryOptions.scala:18-19`;
  `MetricsExternal.scala:90-99`).
- No-options actions on the returned rows run under the retained options; an explicit action
  overload (`collect(QueryOptions())`, `count(QueryOptions())`, `openColumns(QueryOptions())`)
  overrides them (`MetricsExternal.scala:85-88`; `Sql.scala:36-42`).
- `explain()` executes nothing and does not use options (`Sql.scala:41-42`, `:72-74`;
  `DistCollectionActions.scala:95-96`).

## ExecutionMetrics

`ExecutionMetrics` is the immutable record returned inside `Measured(result, metrics)` by
`collectMeasured()` and `countMeasured()` (`ExecutionMetrics.scala:33-44`; `Measured.scala:8`).
Each measured action runs in its own `QueryContext.of(..., QueryOptions.current)` with its own
dedicated `CountingSink`, so concurrent measured actions never mix counters
(`DefaultExecutionService.scala:328-376`; `QueryContext.scala:143-153`). The fields are:

| Field | Type | Default | Meaning | Source |
| --- | --- | --- | --- | --- |
| `wallTime` | `FiniteDuration` | none | Time the action body ran; excludes context setup and job release | `ExecutionMetrics.scala:10`; `DefaultExecutionService.scala:328-333`, `:363` |
| `outputRows` | `Option[Long]` | none | Result row count for `collectMeasured`; `None` for scalar `countMeasured` | `ExecutionMetrics.scala:11-12`; `DefaultExecutionService.scala:332`, `:339`, `:364` |
| `peakAccountedBytes` | `Long` | none | High-water mark of the query's `MemoryAccount`: group, sort, and live column-batch working sets that reserved; not a heap measurement and not driver-side or unreserved buffers | `ExecutionMetrics.scala:13-15`; `MemoryAccount.scala:10-21`, `:32-34`; `DefaultExecutionService.scala:365` |
| `spillFileCount` | `Long` | none | Spill files the query published; zero when it never spilled | `ExecutionMetrics.scala:16-17`; `DefaultExecutionService.scala:366` |
| `spillByteCount` | `Long` | none | Spill bytes the query published; zero when it never spilled | `ExecutionMetrics.scala:16-17`; `DefaultExecutionService.scala:367` |
| `publishedBatches` | `Long` | none | Column batches the query published; a row-only run publishes none | `ExecutionMetrics.scala:18-19`; `DefaultExecutionService.scala:368` |
| `columnarPath` | `Boolean` | none | Planner's choice: `true` when columnar lowering accepted the plan, `false` when it runs on rows; the same decision `explain` reports, not a trace of mid-run fallbacks | `ExecutionMetrics.scala:20-22`; `DefaultExecutionService.scala:355`, `:369` |
| `queryId` | `String` | `""` | The run's query id in decimal, matching listener events; `""` only when metrics are built without a query context | `ExecutionMetrics.scala:23-25`, `:41`; `QueryContext.scala:155-156`; `DefaultExecutionService.scala:352`, `:370` |
| `inputRows` | `Long` | `-1L` | Rows in the plan's leaf source partitions when the run started, summed across all sources (a join counts both sides); `-1` when not counted | `ExecutionMetrics.scala:26-28`, `:42`; `DefaultExecutionService.scala:111-129`, `:356`, `:371` |
| `fallbackCount` | `Int` | `0` | Columnar kernels that refused at run time and the run fell back to rows. A planner decline, including `columnarExecution = false`, contributes zero | `ExecutionMetrics.scala:29-31`, `:43`; `QueryContext.scala:158-170`; `DefaultExecutionService.scala:98-104`, `:372` |

`inputRows` reads the source partition sizes when the run starts; for a non-materialized source
partition that read iterates the partition, as the spill estimates do
(`DefaultExecutionService.scala:111-129`). `fallbackCount` is incremented by
`QueryContext.noteFallback`, which also emits the public `onFallback` listener event, and only
when the planner had accepted the plan (`QueryContext.scala:167-170`;
`DefaultExecutionService.scala:98-104`).

Both measured actions are on `DistCollection`: `collectMeasured(): Measured[Iterable[A]]` and
`countMeasured(): Measured[Long]` (`DistCollectionActions.scala:98-111`). They have no explicit
`QueryOptions` overload; they honor retained SQL options through `withRetainedOptions` and a
surrounding `QueryOptions.using` when no retained options are attached
(`DistCollectionActions.scala:103-111`). `ScarletEngine.collectMeasured(collection)` and
`countMeasured(collection)` delegate to those actions under the engine
(`ScarletEngine.scala:141-147`). The externaluser suite pins `queryId`, `inputRows`, `outputRows`,
`fallbackCount`, spill counts, and the listener's `onSpill` call (`MetricsExternal.scala:101-218`).

## Public listener SPI

`QueryMetricsListener` has four methods, each with a default no-op, so a host overrides only the
events it needs (`QueryMetricsListener.scala:19-41`):

| Method | When it fires | Meaning | Source |
| --- | --- | --- | --- |
| `onQueryStart(queryId: String)` | Every public action that runs | One action started under `queryId` | `QueryMetricsListener.scala:21-22`; `DefaultExecutionService.scala:41-43`, `:352` |
| `onQueryEnd(queryId: String, metrics: ExecutionMetrics)` | Measured actions only (`collectMeasured`, `countMeasured`) | One measured action finished, with its full `ExecutionMetrics`, before the result is returned | `QueryMetricsListener.scala:24-28`; `DefaultExecutionService.scala:362-374` |
| `onSpill(queryId: String, bytes: Long)` | Any action that published spill files | One call per action that spilled; `bytes` is everything that action's spill store published | `QueryMetricsListener.scala:30-34`; `DefaultExecutionService.scala:75-91`, `:361` |
| `onFallback(queryId: String, reason: String)` | A columnar kernel refused at run time and the query fell back to rows | `reason` names the refused plan node. A plan the planner routed to rows from the start does not fire it | `QueryMetricsListener.scala:36-41`; `QueryContext.scala:167-170`; `DefaultExecutionService.scala:98-104` |

An unmeasured action reports its start, spill, and fallback events but no end event; only the
measured actions build the full metrics value (`QueryMetricsListener.scala:9-12`). A plan the
planner routed to rows from the start has `columnarPath = false`, contributes zero to
`fallbackCount`, and does not fire `onFallback`. A runtime kernel refusal increments
`fallbackCount` and fires `onFallback` (`QueryMetricsListener.scala:37-39`;
`ExecutionMetrics.scala:20-31`; `DefaultExecutionService.scala:98-104`).
`DistCollection(Seq(1, 2, 3), 2).map(_.toString).collectMeasured()` and the null-pair `flatMap`
of `Seq(Option((1, 2)), None)` report `fallbackCount = 0` and `columnarPath = false`, and that
flatMap fires no `onFallback` (`MetricsExternal.scala:116-129`, `:155-162`). The same zero holds
when `columnarExecution` is false (`MetricsExternal.scala:131-138`). A one-partition `filter`
over `Seq[Any](1, "a", 3)` is a runtime kernel refusal: `fallbackCount = 1`,
`columnarPath = true`, and one `onFallback` (`MetricsExternal.scala:164-185`).
`fallbackCount = 0` does not prove the plan ran on columns; `columnarPath` is the planner
decision.

`explain()` and `Sql.explain` execute nothing, so they emit no
events.

The same `queryId` identifies the start, end, spill, fallback, and measured metrics of one run
(`QueryMetricsListener.scala:21-41`; `ExecutionMetrics.scala:23-25`). A failed action may have
emitted start (and fallback) events; `onQueryEnd` is sent only when a measured action completes
and builds its metrics (`DefaultExecutionService.scala:351-380`).

Listeners register on the process-wide `QueryMetricsListeners` object:
`QueryMetricsListeners.register(listener)` and `QueryMetricsListeners.unregister(listener)`
(`QueryMetricsListener.scala:43-61`). Registration is thread-safe (`CopyOnWriteArrayList`,
`:50`) and may happen while queries run; a listener sees events from registration until
unregistration, including events raised on other threads (`:43-46`). Registering the same instance
twice registers it once (`addIfAbsent`, `:55-57`); unregistering an absent listener does nothing
(`:59-61`). The externaluser suite pins unregister stopping events (`MetricsExternal.scala:232-238`).

Events arrive synchronously on the thread of the action that produced them; the engine waits for
each listener, so implementations must be thread-safe and must not block
(`QueryMetricsListener.scala:9-14`). A listener exception is caught per listener and logged at
`WARNING` by the `com.ewoodbury.scarlet.core.QueryMetricsListeners` logger with the message
`a QueryMetricsListener failed: <class>: <message>`; it reaches neither the other listeners nor
the query (`QueryMetricsListener.scala:52-53`, `:75-89`). The externaluser suite pins that a
throwing listener does not fail a query (`MetricsExternal.scala:220-230`). The internal
`MetricsSink` remains internal; `QueryMetricsListener` is the public push surface
(`QueryMetricsListener.scala:16-17`).

## Examples

Both examples use only public APIs on `origin/main` (`5314d25e`) and were compiled and run
against the built modules.

### Retained SQL options, override, and timeout-only options

```scala
import java.util.concurrent.CancellationException
import scala.concurrent.duration.*
import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

object RetainedSqlOptionsExample:
  def main(args: Array[String]): Unit =
    val sales = DistCollection.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3)),
        WideInput.ints("amount", Array(10, 20, 30)),
      ),
      2,
    )
    val token = CancellationToken()
    token.cancel()
    val rows = Sql.run(
      "select id, amount from sales",
      Map("sales" -> sales),
      QueryOptions(cancellation = Some(token)),
    ) match
      case SqlResult.Rows(value) => value
      case SqlResult.Value(result, _) => throw new AssertionError(s"expected rows, got $result")
    try
      val _ = rows.collect()
      throw new AssertionError("retained cancelled options did not fire")
    catch case _: CancellationException => ()
    // An explicit action option overrides the retained one.
    val all = rows.collect(QueryOptions()).toSeq
    assert(all.size == 3)
    // A transformation creates a new plan and does not retain the options.
    val grouped = rows.groupColumns(0, 1)
    assert(grouped.collect().nonEmpty)
    // A timeout-only QueryOptions binds an internal token for checkpoints.
    val timed = QueryOptions(timeout = Some(30.seconds))
    assert(sales.collect(timed).size == 3)
```

### Registering a listener and reading measured metrics

```scala
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.duration.*
import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*

object MetricsListenerExample:
  def main(args: Array[String]): Unit =
    val orders = DistCollection.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3)),
        WideInput.ints("amount", Array(10, 20, 30)),
      ),
      2,
    )
    final class CountingListener extends QueryMetricsListener:
      private val starts = new AtomicInteger(0)
      private val ends = new AtomicInteger(0)
      def startCount: Int = starts.get()
      def endCount: Int = ends.get()
      override def onQueryStart(queryId: String): Unit = starts.incrementAndGet()
      override def onQueryEnd(queryId: String, metrics: ExecutionMetrics): Unit =
        val _ = ends.incrementAndGet()
    val listener = new CountingListener
    QueryMetricsListeners.register(listener)
    try
      val options = QueryOptions(
        memoryLimitBytes = Some(1L << 20),
        timeout = Some(30.seconds),
      )
      val measured = QueryOptions.using(options)(orders.collectMeasured())
      assert(measured.result.size == 3)
      assert(measured.metrics.outputRows == Some(3L))
      assert(measured.metrics.queryId.nonEmpty)
      assert(measured.metrics.columnarPath)
      assert(listener.startCount >= 1 && listener.endCount >= 1)
      val counted = orders.countMeasured()
      assert(counted.result == 3L)
      assert(counted.metrics.outputRows.isEmpty)
      val noisy = new QueryMetricsListener:
        override def onQueryStart(queryId: String): Unit =
          throw new IllegalStateException("listener failure")
      QueryMetricsListeners.register(noisy)
      try
        val again = orders.collectMeasured()
        assert(again.result.size == 3)
      finally QueryMetricsListeners.unregister(noisy)
    finally QueryMetricsListeners.unregister(listener)
```
