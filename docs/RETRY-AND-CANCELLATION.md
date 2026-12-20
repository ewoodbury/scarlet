# Retry, cancellation, and timeout

How a host retries a Scarlet call, and how a query stops. Checked on `origin/main`
(`13a9d039`), which contains the classified failures from #1009. This document adds no API.
Public exception names are in [ERROR-CONTRACT.md](ERROR-CONTRACT.md). Option binding and
metrics are in [QUERY-OPTIONS-AND-METRICS.md](QUERY-OPTIONS-AND-METRICS.md).

## RetryPolicy

`RetryPolicy`
(`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/RetryPolicy.scala:18-29`)
has three members: `shouldRetry(attempt, exception)` (`:23`), `delayBeforeRetry(attempt)`
(`:26`), and `maxRetries` (`:29`).

`ExponentialBackoff` (`:49-75`) is the implementation:

| Field | Default | Rejected with |
| --- | --- | --- |
| `maxRetries: Int` | — | `"maxRetries must be non-negative"` when `< 0` (`:56`) |
| `baseDelay: FiniteDuration` | — | `"baseDelay must be positive"` when not `> Duration.Zero` (`:57`) |
| `maxDelay: FiniteDuration` | — | `"maxDelay must be >= baseDelay"` (`:58`) |
| `retryableExceptions: Set[Class[?]]` | `Set.empty` | no require (`:53`) |

`shouldRetry` is `attempt <= maxRetries && isRetryable(exception)` (`:60-61`). The task
wrapper starts at attempt 1 and adds one after a retryable failure (`TaskExecutionWrapper.scala:39`,
`:61`), so `maxRetries = 3` retries three times and refuses attempt 4. `delayBeforeRetry` is
`baseDelay * 2^(attempt - 1)`, capped at `maxDelay`, as a millisecond `FiniteDuration`
(`RetryPolicy.scala:63-68`).

An empty `retryableExceptions` retries only `IOException`, `UncheckedIOException`, and
`TimeoutException`. It does not retry every exception (`:44-47`, `:71-75`). A non-empty set
replaces that list: the failure must not be permanent, and a listed class must match the
throwable, a suppressed throwable, or a cause (`:72-74`). `forExceptions(maxRetries, baseDelay,
maxDelay)(classes*)` builds that set (`:96-99`). Listing only `IllegalArgumentException` does
not also retry `IOException`.

`RetryPolicy.default` is `ExponentialBackoff(3, 1.second, 30.seconds)` with the empty set
(`:87-90`). `RetryPolicy.NoRetry` is `ExponentialBackoff(0, 1.millis, 1.millis)` (`:81-82`).

`isPermanent` and `isTransient` walk the throwable, then each suppressed throwable, then the
cause (`:102-109`, `:144-145`). The walk stops at null, at a cycle kept in an identity set, or
past depth 64 (`:130`, `:138-146`).

## Permanent and transient

`isRetryable` checks `isPermanent` first (`:72`), so a listed class does not retry a permanent
failure.

Permanent roots (`:111-121`) are `NonRetryable`, `InterruptedException`, `CancellationException`,
`ClassCastException`, `ClosedChannelException` (covers `AsynchronousCloseException`), and
`FileSystemException` (covers `NoSuchFileException`, `AccessDeniedException`, and a full disk).
The last two extend `IOException`. They are still permanent.

Transient roots (`:123-128`) are `TimeoutException`, `UncheckedIOException`, and `IOException`.
`isTransient` is false when any link is permanent (`:108-109`).

`ScarletException` extends `NonRetryable` (`ScarletException.scala:26`). So do
`ScarletUserException` (`:34`), `ScarletUnsupportedException` (`:42`),
`ScarletResourceException` (`:51`), and `ScarletCancelledException` (`:61`). A policy that
lists `IllegalArgumentException` does not retry `ScarletUserFailure` or
`ScarletUnsupportedFailure` (`:64-71`). A plain `IllegalArgumentException` still retries when
listed. A plain `TimeoutException` stays retryable. The query timeout does not:
`CancellationToken.QueryTimeoutException` is private, extends `TimeoutException`, and mixes in
`NonRetryable` and `ScarletCancelledException` (`CancellationToken.scala:69-73`). Catch it as
`TimeoutException` or `ScarletCancelledException`. The message is `query timed out after Nms`.

`cancel()` records `ScarletCancellationException`, a `CancellationException` with message
`query cancelled` (`ScarletException.scala:77-79`, `CancellationToken.scala:27-28`). A
closed-kernel refusal stays a private `RuntimeException` with `NonRetryable`, not a
`ScarletException` (`ScarletException.scala:23-24`).

## What the engine retries

Task retries come from `ScarletConf.retryPolicy` (`ScarletConf.scala:168-173`), not from a
`RetryPolicy` the host built:

| Field | Default | Conf check |
| --- | --- | --- |
| `maxTaskRetries` | `3` (`:35`) | `>= 0`, `"maxTaskRetries must be >= 0, got …"` (`:163`) |
| `baseRetryDelayMs` | `1000` (`:37`) | `>= 0`, `"baseRetryDelayMs must be >= 0, got …"` (`:164`) |
| `maxRetryDelayMs` | `30000` (`:39`) | `>= 0`, `"maxRetryDelayMs must be >= 0, got …"` (`:165`) |

The built policy leaves `retryableExceptions` empty, so a task retries only a built-in
transient. No conf field adds exception classes. `baseRetryDelayMs = 0` passes the conf check
and then fails while building the policy, with `"baseDelay must be positive"`. A max delay
below the base delay fails with `"maxDelay must be >= baseDelay"`.

`QueryContext.retryPolicy` is `conf.retryPolicy` (`QueryContext.scala:172-173`). Row stages
pass it to `submitWithRetry` (`StageExecutor.scala:168`, `:332`; `JoinExecutor.scala:110`,
`:218`). `LocalTaskScheduler.submit` reads `ScarletConf.get.retryPolicy` at submission
(`LocalTaskScheduler.scala:56-63`). Both run `TaskExecutionWrapper.executeWithRetry`
(`TaskExecutionWrapper.scala:35-65`). Each attempt calls `CancellationToken.checkCurrent()`
before `task.run()` (`:45`). A fired token throws there and is not retried (`:42-44`). A
`NonFatal` task failure is retried or rethrown (`:51-65`). A `ScarletConf` passed to
`ScarletEngine` changes these three numbers for later submissions. It does not install a host
exception list.

A host that wants another list loops around the public action with its own `RetryPolicy`.

## Cancellation and timeout

`CancellationToken` (`CancellationToken.scala:22-56`) is cooperative. `cancel()` records the
cancellation on the first CAS (`:27-28`). `isCancelled` is true after that or after a timeout
(`:42-43`). `throwIfCancelled()` throws the recorded failure (`:50-53`). The first cancel or
timeout wins (`:19-20`). `fireTimeout` is what the watchdog calls (`:34-40`).

`QueryOptions.timeout` defaults to `None` (`QueryOptions.scala:41`). A set duration must have
`toNanos > 0`, or construction reports `timeout must be a positive duration, got …`
(`:53-56`). `QueryOptions.cancellation` defaults to `None` (`:45`). Binding and which actions
take options are in [QUERY-OPTIONS-AND-METRICS.md](QUERY-OPTIONS-AND-METRICS.md).

A timeout with no token gets a token for the run, so later checkpoints see the fire
(`QueryContext.scala:102-115`). `startWatchdog` schedules it (`:207-210`). `run` checks the
token before the body (`:315`) and after a successful body (`:329`), and cancels the watchdog
in `finally` (`:310`, `:335`). A fired token produces no result.

`QueryWatchdog` is one daemon thread, `scarlet-query-timeout`, created on first use, with
remove-on-cancel (`QueryWatchdog.scala:7-25`). `schedule` fires `token.fireTimeout(after)`
and returns a handle that cancels a still-pending fire (`:32-35`).

`CancellationToken.checkCurrent()` (`:65-67`) throws when the thread's options are not the
default and their token has fired. Checkpoints are a task attempt
(`TaskExecutionWrapper.scala:45`), morsel dispatch (`MorselScheduler.scala:156`), each
caller-thread morsel (`:170`), each stolen morsel (`:265`), and a table scan before the read
and before each batch (`TableScanRun.scala:95`, `:116`). A cancel after the last checkpoint
does not stop work already past it. A cancel before the first fails before any work. One long
user function is not preempted (`CancellationToken.scala:15-17`).

A failed public action logs one INFO line (`DefaultExecutionService.scala:64-73`):
`DefaultExecutionService: query job=N failed by cancellation` for a `CancellationException`,
or `… failed by timeout` for a `TimeoutException`, including the private query timeout. The
console prints INFO (`ScarletLogger.scala:6`).

`JavaCancellation.create()`, `cancel()`, and `isCancelled()` wrap one token
(`JavaCancellation.scala:11-25`). `isCancelled()` is also true after a timeout.
`JavaQueryOptions.builder().cancellation(...)` and `.timeout(duration)` store that token and
`duration.toNanos` (`JavaQueryOptions.scala:59-66`, `:72-84`, `:87-88`).

## Example

This object lives outside `com.ewoodbury.scarlet`. It was compiled with Scala 3.10.1 against
the umbrella `scarlet` classpath and run on Homebrew JDK 17.0.16. `maxTaskRetries = 0` keeps
this process off the engine backoff. `hostRetry` is only the host loop. The token is cancelled
before `collect`, so the action fails at the first checkpoint.

```scala
package com.example

import java.io.IOException
import java.util.concurrent.{CancellationException, TimeoutException}

import scala.concurrent.duration.*

import com.ewoodbury.scarlet.api.{DistCollection, ScarletEngine}
import com.ewoodbury.scarlet.core.*

/** Host-side retry and cancellation, outside `com.ewoodbury.scarlet`. */
object RetryCancelExample:
  def main(args: Array[String]): Unit =
    val listed =
      RetryPolicy.forExceptions(2, 10.millis, 40.millis)(classOf[IllegalArgumentException])
    println(s"listed maxRetries=${listed.maxRetries}")
    println(s"listed delay1=${listed.delayBeforeRetry(1).toMillis}")
    println(s"listed delay2=${listed.delayBeforeRetry(2).toMillis}")
    println(s"listed delay3=${listed.delayBeforeRetry(3).toMillis}")
    println(s"listed io=${listed.shouldRetry(1, new IOException("reset"))}")
    println(s"plain IAE=${listed.shouldRetry(1, new IllegalArgumentException("plain"))}")
    println(s"user failure=${listed.shouldRetry(1, new ScarletUserFailure("bad input"))}")
    println(
      s"unsupported=${listed.shouldRetry(1, new ScarletUnsupportedFailure("not supported"))}",
    )
    println(s"cancel=${listed.shouldRetry(1, new ScarletCancellationException("query cancelled"))}")
    val open = RetryPolicy.default
    println(s"default maxRetries=${open.maxRetries}")
    println(s"default delay1=${open.delayBeforeRetry(1).toMillis}")
    println(s"default timeout=${open.shouldRetry(1, new TimeoutException("net"))}")
    println(s"default io=${open.shouldRetry(1, new IOException("reset"))}")
    println(s"default iae=${open.shouldRetry(1, new IllegalArgumentException("plain"))}")
    println(s"default attempt4 io=${open.shouldRetry(4, new IOException("reset"))}")
    val process = ScarletConf().retryPolicy
    println(s"process maxRetries=${process.maxRetries}")
    println(s"process io=${process.shouldRetry(1, new IOException("reset"))}")
    println(s"process iae=${process.shouldRetry(1, new IllegalArgumentException("plain"))}")

    val engine = ScarletEngine(
      ScarletConf(maxTaskRetries = 0, baseRetryDelayMs = 1L, maxRetryDelayMs = 1L),
    )
    try
      val token = CancellationToken()
      token.cancel()
      val rows = DistCollection(Seq(1, 2, 3), 1)
      try
        val result =
          hostRetry(listed)(engine.collect(rows, QueryOptions(cancellation = Some(token))))
        println(s"unexpected $result")
      catch
        case failed: ScarletCancellationException =>
          println(s"caught ${failed.getClass.getName}")
          println(s"message=${failed.getMessage}")
          println(s"cancellation=${failed.isInstanceOf[CancellationException]}")
          println(s"cancelled=${failed.isInstanceOf[ScarletCancelledException]}")
          println(s"nonRetryable=${failed.isInstanceOf[NonRetryable]}")
          println(s"host retries=${listed.shouldRetry(1, failed)}")
          println(s"token cancelled=${token.isCancelled}")
    finally engine.close()
    println("retry-cancel-example-ok")

  /** A host-owned loop. The engine does not install this policy on its task retries. */
  def hostRetry[A](policy: RetryPolicy)(body: => A): A =
    var attempt = 1
    var outcome: Option[A] = None
    while outcome.isEmpty do
      try outcome = Some(body)
      catch
        case failed: Exception =>
          if !policy.shouldRetry(attempt, failed) then throw failed
          Thread.sleep(policy.delayBeforeRetry(attempt).toMillis)
          attempt += 1
    outcome.getOrElse(throw new IllegalStateException("host retry exited without a result"))
```

Stdout:

```text
listed maxRetries=2
listed delay1=10
listed delay2=20
listed delay3=40
listed io=false
plain IAE=true
user failure=false
unsupported=false
cancel=false
default maxRetries=3
default delay1=1000
default timeout=true
default io=true
default iae=false
default attempt4 io=false
process maxRetries=3
process io=true
process iae=false
caught com.ewoodbury.scarlet.core.ScarletCancellationException
message=query cancelled
cancellation=true
cancelled=true
nonRetryable=true
host retries=false
token cancelled=true
retry-cancel-example-ok
```

Stderr from that run:

```text
Dec 20, 2026 12:56:23 PM com.ewoodbury.scarlet.runtime.ScarletLogger log
INFO: DefaultExecutionService: query job=1 failed by cancellation
```
