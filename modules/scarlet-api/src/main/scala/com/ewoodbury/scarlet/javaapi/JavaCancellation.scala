package com.ewoodbury.scarlet.javaapi

import com.ewoodbury.scarlet.core.CancellationToken

/**
 * A Java handle on one query's cooperative cancellation token. Call [[cancel]] from any thread;
 * the query stops at its next checkpoint — a task attempt or a morsel dispatch — with
 * `java.util.concurrent.CancellationException`. Cancellation is cooperative: a single long user
 * function cannot be preempted. Give the handle to [[JavaQueryOptions.Builder.cancellation]].
 */
final class JavaCancellation private[javaapi] (private[javaapi] val token: CancellationToken):

  /** Cancels the query this handle guards; the first call wins. */
  def cancel(): Unit =
    token.cancel()

  /** True once this handle or a timeout has fired. */
  def isCancelled(): Boolean =
    token.isCancelled

object JavaCancellation:

  /** Creates an uncancelled handle for one query. */
  def create(): JavaCancellation =
    new JavaCancellation(CancellationToken())
