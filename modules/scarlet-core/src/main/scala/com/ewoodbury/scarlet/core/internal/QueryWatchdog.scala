package com.ewoodbury.scarlet.core.internal

import java.util.concurrent.{ScheduledExecutorService, ScheduledThreadPoolExecutor, TimeUnit}

import scala.concurrent.duration.FiniteDuration

import com.ewoodbury.scarlet.core.CancellationToken

/**
 * Fires query timeouts on one shared daemon thread. The pool is created on first use; its thread
 * is a daemon, so a missed cancel cannot pin the host JVM, and cancelled tasks are removed from
 * the queue on cancel so completed queries do not retain tokens until their deadline. The fire
 * itself is idempotent: the first cancel or timeout on a token wins.
 */
private[scarlet] object QueryWatchdog:

  private lazy val pool: ScheduledExecutorService =
    val executor = new ScheduledThreadPoolExecutor(
      1,
      (runnable: Runnable) => {
        val thread = new Thread(runnable, "scarlet-query-timeout")
        thread.setDaemon(true)
        thread
      },
    )
    executor.setRemoveOnCancelPolicy(true)
    executor

  /**
   * Fires `token` after `after` and returns a handle that cancels the pending fire. Call the
   * handle when the query finishes; cancelling an already-fired or already-cancelled schedule is a
   * no-op.
   */
  def schedule(token: CancellationToken, after: FiniteDuration): () => Unit =
    val task: Runnable = () => { val _ = token.fireTimeout(after) }
    val future = pool.schedule(task, after.toNanos, TimeUnit.NANOSECONDS)
    () => { val _ = future.cancel(false) }
