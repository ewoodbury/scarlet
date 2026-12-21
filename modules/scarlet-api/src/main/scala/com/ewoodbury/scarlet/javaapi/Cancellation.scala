package com.ewoodbury.scarlet.javaapi

import com.ewoodbury.scarlet.core.CancellationToken

/**
 * A Java handle on one query's cooperative cancellation token. Call [[cancel]] from any thread;
 * the query stops at its next checkpoint — a task attempt or a morsel dispatch — with
 * `java.util.concurrent.CancellationException`. Cancellation is cooperative: a single long user
 * function cannot be preempted. Give the handle to [[QueryOptions.Builder.cancellation]].
 */
final class Cancellation private[javaapi] (private val token: CancellationToken):

  /** Cancels the query this handle guards; the first call wins. */
  def cancel(): Unit =
    token.cancel()

  /** True once this handle or a timeout has fired. */
  def isCancelled(): Boolean =
    token.isCancelled

object Cancellation:

  /**
   * Internal bridge for javaapi subpackages. A Scala read of `token` from this companion would
   * emit a public accessor, so this reads the private field directly.
   */
  private[javaapi] object Access:
    private val tokenField: java.lang.reflect.Field =
      val found = classOf[Cancellation].getDeclaredField("token")
      found.setAccessible(true)
      found

    def token(handle: Cancellation): CancellationToken =
      tokenField.get(handle) match
        case found: CancellationToken => found
        case _ => throw new IllegalStateException("a Cancellation is missing its token")

  /** Creates an uncancelled handle for one query. */
  def create(): Cancellation =
    new Cancellation(CancellationToken())
