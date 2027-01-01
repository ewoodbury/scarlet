package com.ewoodbury.scarlet.core

import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicReference

import scala.concurrent.duration.FiniteDuration

/**
 * A cooperative cancellation token for one query. Call [[cancel]] from any thread; the query stops
 * at its next checkpoint — a task attempt or a morsel dispatch — with
 * [[java.util.concurrent.CancellationException]]. A [[QueryOptions.timeout]] that elapses fires
 * the same token with [[java.util.concurrent.TimeoutException]]. Both failures are permanent for
 * `RetryPolicy`, so a cancelled or timed-out task is never retried.
 *
 * Cancellation is cooperative: a single long user function cannot be preempted. A token that fires
 * after the query's last checkpoint does not stop anything already past it, and one that fires
 * before the query's first checkpoint fails it before any work starts.
 *
 * The fired failure is recorded once; the first [[cancel]] or timeout wins, and every later
 * checkpoint throws that same failure.
 */
@SuppressWarnings(Array("org.wartremover.warts.Null", "org.wartremover.warts.Equals"))
final class CancellationToken:

  private val fired = new AtomicReference[Throwable]()

  /** Cancels the query this token guards; the first call wins. */
  def cancel(): Unit =
    val failure = new ScarletCancellationException("query cancelled")
    val _ = fired.compareAndSet(null, failure)

  /**
   * Records that the query timeout elapsed; true when this call fired the timeout and a later one
   * did not. The timeout watchdog calls this.
   */
  private[scarlet] def fireTimeout(after: FiniteDuration): Boolean =
    val failure =
      new CancellationToken.QueryTimeoutException(s"query timed out after ${after.toMillis}ms")
    fired.compareAndSet(null, failure)

  /** True once this token has fired, by [[cancel]] or by a timeout. */
  def isCancelled: Boolean = fired.get() != null

  /**
   * Throws the fired failure, or returns while the token has not fired. Checkpoints call this; the
   * thrown [[java.util.concurrent.CancellationException]] or
   * [[java.util.concurrent.TimeoutException]] is never retried.
   */
  def throwIfCancelled(): Unit =
    val failure = fired.get()
    if failure != null then throw failure

  /** The failure this token fires, or None while it has not fired. */
  def firedCause: Option[Throwable] =
    val failure = fired.get()
    if failure == null then None else Some(failure)

object CancellationToken:

  /**
   * The checkpoint hook: throws when the options bound on this thread carry a fired token. While
   * no options are bound this reads the thread-local default and returns, so the default path
   * costs one read per checkpoint.
   */
  private[scarlet] def checkCurrent(): Unit =
    val options = QueryOptions.current
    if options ne QueryOptions.default then options.cancellation.foreach(_.throwIfCancelled())

  /** Query timeout failure: a [[java.util.concurrent.TimeoutException]] that is never retried. */
  private final class QueryTimeoutException(message: String)
      extends TimeoutException(message)
      with NonRetryable
      with ScarletCancelledException
