package com.ewoodbury.scarlet.javaapi

import com.ewoodbury.scarlet.core.CancellationToken

/**
 * A Java handle on one query's cooperative cancellation token. Call [[cancel]] from any thread;
 * the query stops at its next checkpoint — a task attempt or a morsel dispatch — with
 * `java.util.concurrent.CancellationException`. Cancellation is cooperative: a single long user
 * function cannot be preempted. Give the handle to [[QueryOptions.Builder.cancellation]].
 */
final class Cancellation private[javaapi] (token: CancellationToken):

  Cancellation.Access.register(this, token)

  /** Cancels the query this handle guards; the first call wins. */
  def cancel(): Unit =
    token.cancel()

  /** True once this handle or a timeout has fired. */
  def isCancelled(): Boolean =
    token.isCancelled

object Cancellation:

  /** Internal bridge for javaapi subpackages; keeps the Scala field off the public class. */
  private[javaapi] object Access:
    private val values =
      java.util.Collections.synchronizedMap(
        new java.util.WeakHashMap[Cancellation, CancellationToken](),
      )

    def register(handle: Cancellation, token: CancellationToken): Unit =
      val _ = values.put(handle, token)

    def token(handle: Cancellation): CancellationToken =
      Option(values.get(handle))
        .getOrElse(throw new IllegalStateException("a Cancellation is missing its token"))

  /** Creates an uncancelled handle for one query. */
  def create(): Cancellation =
    new Cancellation(CancellationToken())
