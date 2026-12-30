package com.ewoodbury.scarlet.runtime.local

import java.util.concurrent.*
import java.util.concurrent.atomic.AtomicInteger

import scala.jdk.CollectionConverters.*

import com.ewoodbury.scarlet.core.internal.{EngineConfig, Partition, RetryPolicy, WorkerLocals}
import com.ewoodbury.scarlet.runtime.api.{RunnableTask, TaskScheduler}
import com.ewoodbury.scarlet.runtime.{ScarletLogger, TaskExecutionWrapper}

/**
 * Local implementation of the task scheduler.
 *
 * Tasks run on a fixed pool of `parallelism` threads. Each submission collects `Future`s in input
 * order and waits on them in that order. Normal submission reads the retry policy from
 * [[com.ewoodbury.scarlet.core.internal.EngineConfig]] at submission time, so configuration
 * changes apply to subsequent submissions; an explicit policy override is available through
 * `submitWithRetry`.
 *
 * A thread-local runtime set on the submitting thread is installed on each worker for the body of
 * that task, then restored. [[shutdown]] stops accepting work and waits for the workers to exit.
 * After the wait times out, leftover queued tasks are cancelled so a blocked [[submit]] fails
 * instead of hanging. A worker that shuts the same pool down does not wait for itself.
 *
 * [[LocalTaskScheduler.wrap]] builds the same scheduler over a pool the caller provides and keeps:
 * that scheduler never shuts the caller's pool down.
 */
private[scarlet] final class LocalTaskScheduler private (
    parallelism: Int,
    pool: ExecutorService,
    ownsPool: Boolean,
) extends TaskScheduler:

  /**
   * Builds the owned fixed pool. Daemon workers by default, so a missed [[shutdown]] cannot pin
   * the host JVM.
   */
  def this(parallelism: Int, daemon: Boolean = true, namePrefix: String = "scarlet-task-") =
    this(
      parallelism,
      LocalTaskScheduler.fixedPool(parallelism, daemon, namePrefix),
      ownsPool = true,
    )

  private val logger =
    ScarletLogger.named("com.ewoodbury.scarlet.runtime.local.LocalTaskScheduler")

  private val onPool = new ThreadLocal[java.lang.Boolean]:
    override def initialValue(): java.lang.Boolean = java.lang.Boolean.FALSE

  /**
   * Submits tasks and evaluates them in parallel, respecting the configured parallelism. Failed
   * tasks are retried according to the retry policy derived from the active
   * [[com.ewoodbury.scarlet.core.internal.EngineConfig]].
   */
  def submit[A, B](tasks: Seq[RunnableTask[A, B]]): Seq[Partition[B]] =
    val retryPolicy = EngineConfig.get.retryPolicy
    submitWithPolicy(
      tasks,
      retryPolicy,
      s"submitting ${tasks.length} tasks with parallelism=$parallelism " +
        s"and maxRetries=${retryPolicy.maxRetries}",
    )

  /**
   * Submits tasks with an explicit retry policy that overrides the configured one.
   */
  def submitWithRetry[A, B](
      tasks: Seq[RunnableTask[A, B]],
      policy: RetryPolicy,
  ): Seq[Partition[B]] =
    submitWithPolicy(
      tasks,
      policy,
      s"submitting ${tasks.length} tasks with explicit retry policy (maxRetries=${policy.maxRetries})",
    )

  /**
   * Runs the tasks one after another on the calling thread, with the same retries and checkpoints
   * as on the pool. The thread has the query's locals already. A pool the host gave takes every
   * task, because the host chose where work runs, and so does a pool that is shut down, which
   * refuses them. An interrupted caller gets the exception that waiting for the pool gives it.
   */
  override def submitFew[A, B](
      tasks: Seq[RunnableTask[A, B]],
      policy: RetryPolicy,
  ): Seq[Partition[B]] =
    if !ownsPool || pool.isShutdown then submitWithRetry(tasks, policy)
    else if Thread.currentThread().isInterrupted then
      throw new InterruptedException("the thread of the query was interrupted")
    else
      val wrapper = TaskExecutionWrapper.withRetryPolicy(policy)
      tasks.toVector.map(task => wrapper.executeWithRetry(task))

  private def submitWithPolicy[A, B](
      tasks: Seq[RunnableTask[A, B]],
      policy: RetryPolicy,
      detail: String,
  ): Seq[Partition[B]] = {
    logger.debug(s"LocalTaskScheduler: $detail")
    // Logged on success and on failure.
    try executeWithWrapper(tasks, TaskExecutionWrapper.withRetryPolicy(policy))
    finally logger.debug("LocalTaskScheduler: all tasks completed")
  }

  /**
   * Execute tasks with the given wrapper, preserving input order in the results and bounding
   * concurrency at `parallelism`.
   */
  private def executeWithWrapper[A, B](
      tasks: Seq[RunnableTask[A, B]],
      wrapper: TaskExecutionWrapper,
  ): Seq[Partition[B]] = {
    val captured = WorkerLocals.snapshot()
    val futures: Seq[Future[Partition[B]]] = tasks.toVector.map { task =>
      pool.submit(new Callable[Partition[B]] {
        def call(): Partition[B] =
          onPool.set(java.lang.Boolean.TRUE)
          try
            WorkerLocals.using(captured) {
              wrapper.executeWithRetry(task)
            }
          finally onPool.set(java.lang.Boolean.FALSE)
      })
    }
    futures.map(future => LocalTaskScheduler.await(future))
  }

  /**
   * Stops accepting tasks and waits for workers to exit. A scheduler wrapped around a
   * caller-provided pool leaves that pool running.
   */
  def shutdown(): Unit = shutdown(30, TimeUnit.SECONDS)

  /**
   * Stops accepting tasks and waits up to `timeout` for workers to exit. After that, queued work
   * is cancelled so a blocked [[submit]] fails rather than hanging. A call from a worker of this
   * pool shuts the pool down and returns without waiting for itself. A scheduler wrapped around a
   * caller-provided pool ([[LocalTaskScheduler.wrap]]) never touches that pool.
   */
  private[scarlet] def shutdown(timeout: Long, unit: TimeUnit): Unit =
    if ownsPool then
      if onPool.get().booleanValue then pool.shutdown()
      else
        pool.shutdown()
        val finished =
          try pool.awaitTermination(timeout, unit)
          catch
            case _: InterruptedException =>
              Thread.currentThread().interrupt()
              false
        if !finished then
          pool.shutdownNow().asScala.foreach {
            case future: RunnableFuture[?] =>
              val _ = future.cancel(false)
            case _ => ()
          }

private[scarlet] object LocalTaskScheduler:
  private val threadIds = new AtomicInteger(0)

  // The process-wide compatibility scheduler uses daemon workers so they do not keep the JVM
  // alive. An owned instance may use non-daemon workers so a missed [[shutdown]] is visible.
  private def fixedPool(parallelism: Int, daemon: Boolean, namePrefix: String): ExecutorService =
    Executors.newFixedThreadPool(
      parallelism,
      (runnable: Runnable) => {
        val thread =
          new Thread(runnable, s"$namePrefix${LocalTaskScheduler.threadIds.incrementAndGet()}")
        thread.setDaemon(daemon)
        thread
      },
    )

  /**
   * Builds a scheduler over a pool the caller provides and keeps. The scheduler never shuts that
   * pool down, so closing the [[com.ewoodbury.scarlet.runtime.ScarletRuntime.RuntimeComponents]]
   * around it leaves the host's pool running. `parallelism` appears in log lines only.
   */
  private[scarlet] def wrap(pool: ExecutorService): LocalTaskScheduler =
    new LocalTaskScheduler(
      Runtime.getRuntime.availableProcessors,
      pool,
      ownsPool = false,
    )

  private def await[B](future: Future[Partition[B]]): Partition[B] =
    try future.get()
    catch {
      case execution: ExecutionException =>
        throw Option(execution.getCause).getOrElse(execution)
      case interrupted: InterruptedException =>
        Thread.currentThread().interrupt()
        throw interrupted
    }
