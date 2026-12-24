package com.ewoodbury.scarlet.javaapi

import java.lang.invoke.MethodHandles

import com.ewoodbury.scarlet.core.CancellationToken
import com.ewoodbury.scarlet.javaapi.internal.CancellationHandles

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
  CancellationHandles.install(MethodHandles.lookup())

  /** Creates an uncancelled handle for one query. */
  def create(): Cancellation =
    new Cancellation(CancellationToken())
