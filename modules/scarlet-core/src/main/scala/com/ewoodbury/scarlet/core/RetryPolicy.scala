package com.ewoodbury.scarlet.core

import java.io.{IOException, UncheckedIOException}
import java.util.concurrent.{CancellationException, RejectedExecutionException, TimeoutException}

import scala.annotation.tailrec
import scala.concurrent.duration.{Duration, FiniteDuration}

/**
 * Defines policies for retrying failed operations with exponential backoff and configurable
 * retryable exceptions. Only transient failures are retried. Permanent failures (cancellation, a
 * closed morsel pool, a columnar decline or closed-kernel refusal, a user [[ClassCastException]],
 * and interrupts) are never retried, even when listed in `retryableExceptions`.
 */
sealed trait RetryPolicy {

  /**
   * Determines if a failed operation should be retried based on attempt count and exception type
   */
  def shouldRetry(attempt: Int, exception: Throwable): Boolean

  /** Calculates the delay before the next retry attempt */
  def delayBeforeRetry(attempt: Int): FiniteDuration

  /** Maximum number of retry attempts allowed */
  def maxRetries: Int
}

object RetryPolicy {

  /**
   * Class names of control exceptions defined outside this module. Named here so core does not
   * depend on the columnar types.
   */
  private val PermanentClassNames: Set[String] = Set(
    "com.ewoodbury.scarlet.columnar.ColumnarFallback",
    "com.ewoodbury.scarlet.columnar.ClosedKernelRefusal",
  )

  private val ClosedPoolMessage: String = "morsel pool closed"

  /**
   * Implements exponential backoff retry policy with configurable retryable exceptions.
   *
   * @param maxRetries
   *   Maximum number of retry attempts
   * @param baseDelay
   *   Base delay between retries
   * @param maxDelay
   *   Maximum delay cap to prevent excessive waits
   * @param retryableExceptions
   *   Exception classes to retry, excluding permanent failures. If empty, only built-in transients
   *   ([[java.io.IOException]], [[java.io.UncheckedIOException]], and
   *   [[java.util.concurrent.TimeoutException]]) are retried. The previous empty-set meaning
   *   (retry every exception) no longer applies.
   */
  final case class ExponentialBackoff(
      maxRetries: Int,
      baseDelay: FiniteDuration,
      maxDelay: FiniteDuration,
      retryableExceptions: Set[Class[_]] = Set.empty,
  ) extends RetryPolicy {

    require(maxRetries >= 0, "maxRetries must be non-negative")
    require(baseDelay > Duration.Zero, "baseDelay must be positive")
    require(maxDelay >= baseDelay, "maxDelay must be >= baseDelay")

    override def shouldRetry(attempt: Int, exception: Throwable): Boolean =
      attempt <= maxRetries && isRetryable(exception)

    override def delayBeforeRetry(attempt: Int): FiniteDuration = {
      val exponentialDelay = baseDelay * math.pow(2, attempt - 1).toLong
      FiniteDuration(
        math.min(exponentialDelay.toMillis, maxDelay.toMillis),
        scala.concurrent.duration.MILLISECONDS,
      )
    }

    private def isRetryable(exception: Throwable): Boolean =
      !isPermanent(exception) && (
        if retryableExceptions.isEmpty then isTransient(exception)
        else retryableExceptions.exists(cls => existsInChain(exception)(cls.isInstance))
      )
  }

  /**
   * Creates a retry policy with no retries - operations fail immediately on first failure.
   */
  val NoRetry: RetryPolicy =
    ExponentialBackoff(0, FiniteDuration(1, "ms"), FiniteDuration(1, "ms"))

  /**
   * Creates a default retry policy with reasonable defaults for production use.
   */
  def default: RetryPolicy = ExponentialBackoff(
    maxRetries = 3,
    baseDelay = FiniteDuration(1, "second"),
    maxDelay = FiniteDuration(30, "seconds"),
  )

  /**
   * Creates a retry policy that only retries specific exception types.
   */
  def forExceptions(maxRetries: Int, baseDelay: FiniteDuration, maxDelay: FiniteDuration)(
      exceptions: Class[_]*,
  ): RetryPolicy =
    ExponentialBackoff(maxRetries, baseDelay, maxDelay, exceptions.toSet)

  /** True when `exception` or a cause is a permanent, non-retryable failure. */
  def isPermanent(exception: Throwable): Boolean =
    existsInChain(exception)(permanentRoot)

  /**
   * True when `exception` or a cause is a built-in transient and none of the chain is permanent.
   */
  def isTransient(exception: Throwable): Boolean =
    !isPermanent(exception) && existsInChain(exception)(transientRoot)

  private def permanentRoot(exception: Throwable): Boolean =
    exception match
      case _: InterruptedException => true
      case _: CancellationException => true
      case _: ClassCastException => true
      case rejected: RejectedExecutionException =>
        Option(rejected.getMessage).exists(_.contains(ClosedPoolMessage))
      case other => PermanentClassNames.contains(other.getClass.getName)

  private def transientRoot(exception: Throwable): Boolean =
    exception match
      case _: TimeoutException => true
      case _: UncheckedIOException => true
      case _: IOException => true
      case _ => false

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Null",
      "org.wartremover.warts.Equals",
    ),
  )
  private def existsInChain(exception: Throwable)(pred: Throwable => Boolean): Boolean =
    @tailrec
    def loop(current: Throwable, seen: Set[Int]): Boolean =
      if current == null then false
      else
        val id = System.identityHashCode(current)
        if seen.contains(id) then false
        else if pred(current) then true
        else loop(current.getCause, seen + id)
    loop(exception, Set.empty)
}
