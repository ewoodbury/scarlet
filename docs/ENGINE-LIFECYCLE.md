# Scarlet engine lifecycle reference

How a JVM host uses `ScarletEngine`: what an engine is and what it owns, how it is created, its
public members, how its conf reaches the calling thread and the pool workers without touching the
process globals, and what `close` does. Every claim cites the code on `origin/main` (`fb36602e`);
docs only, this document adds no API. Citations name the file; `ScarletEngine.scala`,
`DistCollectionService.scala`, and `DistCollectionActions.scala` are in
`modules/scarlet-api/src/main/scala/com/ewoodbury/scarlet/api/`, `Sql.scala` in
`modules/scarlet-sql/src/main/scala/com/ewoodbury/scarlet/sql/`, `ScarletConf.scala`,
`WorkerLocals.scala`, and `MorselExecutors.scala` in
`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/`, `ScarletRuntime.scala` and
`local/LocalTaskScheduler.scala` in
`modules/scarlet-runtime/src/main/scala/com/ewoodbury/scarlet/runtime/`,
`ScarletEngineRuntime.scala` and `ExecutionModuleInit.scala` in
`modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/`, and
`MorselScheduler.scala` in `modules/scarlet-columnar/src/main/scala/com/ewoodbury/scarlet/columnar/`.

## What an engine is

An engine is an isolated, closeable runtime: one immutable `ScarletConf` plus its own runtime
components (row scheduler, shuffle, partitioner, broadcast, morsel pool), so two engines with
different settings run concurrently in one JVM without racing on the process globals
(`ScarletEngine.scala:8-13`). The factories build the same collections the `DistCollection`
companion builds — creating a collection runs nothing (`ScarletEngine.scala:14-15`). Actions run
a collection under the engine's conf and runtime on the calling thread, without writing the
process `ScarletConf`, the process `ScarletRuntime`, or the `ExecutionService` registry; the
action's pool workers inherit both through the worker snapshot
(`ScarletEngine.scala:15-18`). A collection created by an engine also runs through the static
facade at any time — the facade keeps its process-wide behavior (`ScarletEngine.scala:18-19`).
`close` stops admitting actions and is idempotent. An action already inside `scoped` finishes;
`close` does not wait for it. Owned pools shut down when the last in-flight action leaves. A pool
the host supplied keeps running. An action that has not entered fails with `IllegalStateException`
(`ScarletEngine.scala:21-26`, `:164-191`).

## Creating an engine

Two factories (`ScarletEngine.scala:211-220`):

| Factory | What it does | Source |
| --- | --- | --- |
| `ScarletEngine(conf)` | Creates an engine over `conf`; it owns its row scheduler and morsel pool | `ScarletEngine.scala:211-213` |
| `ScarletEngine(conf, executor)` | Creates an engine that borrows `executor`: row tasks run on the host pool and it keeps running when the engine closes | `ScarletEngine.scala:215-220` |

Creation loads the execution module first: `DistCollectionService.ensureModuleLoaded()` runs the
module load unconditionally, at most once — the action path skips the load when a service is
already registered, but an engine needs the load even then, because the engine runtime factory is
installed by the same initialization (`ScarletEngine.scala:222-223`;
`DistCollectionService.scala:51-56`). `ExecutionModuleInit.initialize` installs the factory
(`ScarletEngine.registerEngineRuntime(ScarletEngineRuntime.create)`,
`ExecutionModuleInit.scala:19-23`). When the execution module is not on the classpath, creation
fails with `cannot create a ScarletEngine: the execution module is not on the classpath
(scarlet-execution installs the engine runtime)` (`ScarletEngine.scala:227-230`).

### What the engine owns

`ScarletEngineRuntime.create` (`modules/scarlet-execution/.../ScarletEngineRuntime.scala:15-44`)
builds the owned runtime:

- **Row scheduler** — owned: `new LocalTaskScheduler(conf.threadPoolSize, namePrefix =
  "scarlet-engine-task-")`, sized from the engine's conf (`ScarletEngineRuntime.scala:29-30`).
  Borrowed: `LocalTaskScheduler.wrap(pool)` (`ScarletEngineRuntime.scala:27-28`), a scheduler
  around the host pool that never takes that pool down (`LocalTaskScheduler.scala:151-159`).
- **Local services** — a `LocalShuffleService`, a `HashPartitioner`, and a
  `LocalBroadcastService` (`ScarletEngineRuntime.scala:31-35`).
- **Morsel pool** — `MorselExecutors.create(conf.threadPoolSize)`: an owned instance, sized from
  the engine's conf (`ScarletEngineRuntime.scala:36`). The columnar module registers the factory
  (`MorselScheduler.scala:294`, `:299`); owned instances can be shut down and their workers are
  daemon threads named `scarlet-morsel-$id` by default (`MorselScheduler.scala:28-29`, `:71-93`).

The engine's `scoped` runs `body` on the calling thread with these components as the thread's
runtime override (`ScarletEngineRuntime.scala:38-40`; `ScarletRuntime.scala:87-100`).

## Public members

| Member | What it is | Source |
| --- | --- | --- |
| `conf: ScarletConf` | The engine's immutable configuration | `ScarletEngine.scala:29-30` |
| `isClosed: Boolean` | True once `close` has run; actions after that fail | `ScarletEngine.scala:39-40` |
| `apply(data, numPartitions)`, `ofInts`, `ofLongs`, `ofBools`, `ofStrings`, `ofDoubles`, `ofFloats`, `ofIntPairs`, `ofColumns`, `ofLongPairs` | Collection factories, each "Like" the `DistCollection` companion's; creating runs nothing | `ScarletEngine.scala:44-93` |
| `collect(collection)` / `collect(collection, options)` | Like `DistCollection.collect`, under the engine | `ScarletEngine.scala:97-103` |
| `collectColumns(collection)` / `collectColumns(collection, options)` | Like `DistCollection.collectColumns`, under the engine; explicit options override options retained from SQL | `ScarletEngine.scala:105-116` |
| `openColumns(collection)` / `openColumns(collection, options)` | Like `DistCollection.openColumns`, under the engine | `ScarletEngine.scala:118-127` |
| `count(collection)` / `count(collection, options)` | Like `DistCollection.count`, under the engine | `ScarletEngine.scala:129-135` |
| `explain(collection)` | Like `DistCollection.explain`, planned under the engine's conf | `ScarletEngine.scala:137-139` |
| `collectMeasured(collection)`, `countMeasured(collection)` | Like the `DistCollection` measured actions, under the engine | `ScarletEngine.scala:141-147` |
| `scoped(body)` | Runs `body` on the calling thread under the engine's conf and runtime | `ScarletEngine.scala:149-156` |
| `close()` | Stops admitting actions; idempotent; an in-flight action finishes; owned pools shut down when it leaves; a host-supplied pool keeps running | `ScarletEngine.scala:158-169` |

The options overloads that exist are `collect`, `collectColumns`, `count`, and `openColumns`
(`ScarletEngine.scala:101-103`, `:112-116`, `:133-135`, `:123-127`); `explain`,
`collectMeasured`, and `countMeasured` have no options overload on the engine. The columnar
actions keep the `=:= WideRow` evidence of the collection actions (`ScarletEngine.scala:108`,
`:115`, `:118`, `:125`).

### SQL under an engine

The SQL entry points take an engine as their first argument (`Sql.scala`, added by assignment 118):

| Entry | What it does | Source |
| --- | --- | --- |
| `Sql.run(engine, statement, tables)` | Binds — and a scalar aggregate computes — under the engine's conf and runtime | `Sql.scala:23-33` |
| `Sql.run(engine, statement, tables, options)` | The same under per-query options; the row result retains them | `Sql.scala:57-67` |
| `Sql.explain(engine, statement, tables)` | Planned under the engine's conf; executes nothing | `Sql.scala:80-86` |

Each is exactly `engine.scoped(...)` around the static call (`Sql.scala:33`, `:67`, `:86`), and
`engine.scoped` is the entry point the SQL code uses (`ScarletEngine.scala:149-152`). A `Rows`
result from an engine overload runs its later action through the static facade unless the caller
runs it under `engine.scoped` or an engine action such as `engine.collect(rows)`
(`Sql.scala:25-26`); `docs/SQL-REFERENCE.md` covers the SQL surface itself.

## Isolation

An engine action reaches the calling thread and its pool workers through two thread-scoped
overrides, and writes no process global:

- **Conf.** `scoped` wraps the body in `ScarletConf.withOverride(conf)` (`ScarletEngine.scala:155`).
  `withOverride` sets a thread-local override, runs `body`, and restores the previous state
  (`ScarletConf.scala:207-218`). `ScarletConf.get` returns this thread's engine override when one
  is set, else the process conf (`ScarletConf.scala:196-200`), so the direct `ScarletConf.get`
  reads across the modules see the engine conf on the calling thread (`ScarletConf.scala:190-193`).
- **Workers.** `WorkerLocals.snapshot` captures the thread-scoped engine override
  (`Option(ScarletConf.currentOverride)`, `WorkerLocals.scala:36-42`,
  `ScarletConf.scala:235-236`), and `WorkerLocals.using` reinstalls it around the worker body
  (`WorkerLocals.scala:44-53`) — the snapshot "carries ... the thread-scoped `ScarletConf` engine
  override so a ScarletEngine's conf reaches its workers" (`WorkerLocals.scala:11-19`). The
  runtime module registers the companion hook that captures the thread's `ScarletRuntime` override
  the same way (`ScarletRuntime.scala:40-51`).
- **Runtime.** `scoped` also wraps the body in the engine runtime's `scoped`, which is
  `ScarletRuntime.withForCurrentThread(components)` (`ScarletEngineRuntime.scala:38-40`): the
  engine's components serve the call on the submitting thread — and, through the worker snapshot,
  its pool workers — without touching the process global (`ScarletRuntime.scala:87-100`).

What is never written by an engine action: the process `ScarletConf` (the `current` field and its
`set`, `ScarletConf.scala:187-188`, `:202-205`), the process `ScarletRuntime` (the `current` field
and its `set`, `ScarletRuntime.scala:73-78`), and the `ExecutionService` registry
(`ScarletEngine.scala:15-18`). The externaluser suite pins the first: a spilling engine reports
its spill in its own measured metrics while `ScarletConf.get` stays the process conf
(`modules/scarlet-tests/src/test/scala/externaluser/EngineExternal.scala:71-105`), and two
engines with different confs run concurrently and return correct results
(`EngineExternal.scala:37-69`). A collection built by an engine also runs through the static facade
at any time (`ScarletEngine.scala:18-19`; `EngineExternal.scala:219-232`).

## Closing

- **Idempotent.** `close` stops admitting actions with one `compareAndSet`; a second call does
  nothing (`ScarletEngine.scala:164-169`).
- **An in-flight action finishes.** `close` does not wait. An action already inside `scoped`
  finishes on the pools, including when `close` is called from that action or from one of its
  workers, so the call cannot deadlock (`ScarletEngine.scala:21-26`, `:158-163`). The suite pins
  that the in-flight `collect` returns its rows and the next action throws
  `IllegalStateException` (`EngineExternal.scala:144-169`), and that `close` from inside the
  action returns and the action finishes (`EngineExternal.scala:193-203`).
- **Owned pools shut down when the last in-flight action leaves.** If nothing is in flight,
  `close` shuts them down immediately (`ScarletEngine.scala:165-169`, `:178-186`).
  `ScarletEngineRuntime.close` is `RuntimeComponents.close` (`ScarletEngineRuntime.scala:42`).
  That shuts the scheduler down unless it is the process-default scheduler, and closes the morsel
  executor unless it is the compatibility default (`ScarletRuntime.scala:62-69`). The engine's
  components are both owned (`ScarletEngineRuntime.scala:27-36`), so both stop. The owned row
  scheduler stops accepting tasks and waits up to 30 seconds for workers to exit, then cancels
  queued work (`LocalTaskScheduler.scala:104-131`); the morsel pool stops and fails live
  dispatches with `MorselPoolClosed`, counting their latches down so a blocked `map` returns
  instead of hanging (`MorselScheduler.scala:125-143`).
- **A borrowed host pool keeps running.** A scheduler wrapped around a caller-provided pool never
  touches that pool (`LocalTaskScheduler.scala:112-113`, `:149-154`); the suite pins that the host
  pool is still usable after `engine.close()` (`EngineExternal.scala:206-217`).
- **A racing action fails closed.** Admission is `enter` (`ScarletEngine.scala:171-176`). An
  action that has not entered, and every later action, throws `IllegalStateException` with
  `this ScarletEngine is closed; an action cannot run after close` (`ScarletEngine.scala:188-191`).
  The failure is that exception, not `RejectedExecutionException`
  (`EngineExternal.scala:126`, `:162-165`, `:172-190`).
- **Close is isolated.** Closing one engine leaves the other engines and the static facade working
  (`EngineExternal.scala:120-129`).
- **If `close` is never called**, as the code shows: the engine's row scheduler and morsel pool
  are both created with daemon workers by default — "Daemon workers by default, so a missed
  shutdown cannot pin the host JVM" (`LocalTaskScheduler.scala:34-36`; the morsel factory uses
  `daemon = true`, `MorselScheduler.scala:73`, `:294`) — so a missed close cannot keep the JVM
  alive. `close` is what stops admission, and the owned pools stop when the last in-flight action
  leaves (`ScarletEngine.scala:164-186`).

## Examples

Short examples using only the public APIs on `origin/main`, in the style of the `externaluser`
suites. Both compile and run against the built modules (Scala 3.10.1, Homebrew JDK 17).

### Two engines, try/finally close

```scala
import com.ewoodbury.scarlet.api.{DistCollection, ScarletEngine}
import com.ewoodbury.scarlet.core.ScarletConf

object EngineLifecycleConcurrent:
  def main(args: Array[String]): Unit =
    // Two engines with different confs live side by side in one JVM.
    val small = ScarletEngine(ScarletConf(threadPoolSize = 2, columnarBatchSize = 4))
    val large = ScarletEngine(ScarletConf(threadPoolSize = 3, columnarBatchSize = 512))
    val data = DistCollection.ofInts(Array.tabulate(64)(identity), 4)
    try
      // Each action runs under this engine's conf and runtime on the calling thread.
      println(small.count(data)) // 64
      println(large.collect(data).toSeq.sorted == (0 until 64).toSeq)
      // Collections are plain collections: the static facade runs them too.
      println(data.collect().size)
    finally
      small.close()
      large.close()
```

### A borrowed host pool

```scala
import java.util.concurrent.Executors

import com.ewoodbury.scarlet.api.{DistCollection, ScarletEngine}
import com.ewoodbury.scarlet.core.ScarletConf

object EngineLifecycleBorrowed:
  def main(args: Array[String]): Unit =
    val pool = Executors.newFixedThreadPool(2)
    // The engine borrows the host pool: row tasks run there, and close leaves it running.
    val engine = ScarletEngine(ScarletConf(threadPoolSize = 2), pool)
    try
      println(engine.count(DistCollection(Seq(1, 2, 3, 4), 2))) // 4
    finally
      engine.close()
    // After close the host pool is still running; the host owns it and shuts it down.
    println(s"pool still running after close: ${!pool.isShutdown}")
    pool.shutdownNow()
```
