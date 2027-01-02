package com.ewoodbury.scarlet.runtime

import scala.concurrent.duration.FiniteDuration
import scala.util.control.NonFatal

import com.ewoodbury.scarlet.core.CancellationToken
import com.ewoodbury.scarlet.core.internal.{Partition, RetryPolicy}
import com.ewoodbury.scarlet.runtime.api.RunnableTask

/**
 * Wrapper that executes tasks with retry logic. Handles transient failures with exponential
 * backoff and propagates permanent failures to the caller.
 */
private[scarlet] class TaskExecutionWrapper private (
    retryPolicy: RetryPolicy,
) {

  private val logger = ScarletLogger.named("com.ewoodbury.scarlet.runtime.TaskExecutionWrapper")

  /**
   * Execute a task with retry logic. Each attempt starts at a cancellation checkpoint: a query
   * whose cancellation token has fired fails this task without running or retrying it.
   *
   * @param task
   *   The task to execute
   * @param taskId
   *   Identifier for the task used in logging
   * @tparam A
   *   Input type
   * @tparam B
   *   Output type
   * @return
   *   The partition result, or throws when the policy stops retrying
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def executeWithRetry[A, B](
      task: RunnableTask[A, B],
      taskId: String = "unknown",
  ): Partition[B] = {
    var attempt = 1
    var result: Option[Partition[B]] = None
    while (result.isEmpty) {
      // A cancelled or timed-out query fails here, before the attempt: the thrown
      // CancellationException or TimeoutException is permanent for the policy, so the task is
      // never retried.
      CancellationToken.checkCurrent()
      logger.debug(s"Executing task $taskId (attempt $attempt)")
      try {
        val partition = task.run()
        logger.debug(s"Task $taskId succeeded on attempt $attempt")
        result = Some(partition)
      } catch {
        case exception if NonFatal(exception) =>
          logger.warn(s"Task $taskId failed on attempt $attempt", exception)
          if (retryPolicy.shouldRetry(attempt, exception)) {
            val delay = retryPolicy.delayBeforeRetry(attempt)
            logger.debug(
              s"Retrying task $taskId in ${delay.toMillis}ms " +
                s"(attempt ${attempt + 1}/${retryPolicy.maxRetries + 1})",
            )
            TaskExecutionWrapper.sleep(delay)
            attempt += 1
          } else {
            logger.error(s"Task $taskId failed permanently after $attempt attempts", exception)
            throw exception
          }
      }
    }
    result match {
      case Some(partition) => partition
      case None =>
        throw new IllegalStateException("retry loop exited without a result")
    }
  }
}

private[scarlet] object TaskExecutionWrapper {

  /**
   * Create a task execution wrapper with the given retry policy.
   */
  def withRetryPolicy(retryPolicy: RetryPolicy): TaskExecutionWrapper =
    new TaskExecutionWrapper(retryPolicy)

  /**
   * Create a default TaskExecutionWrapper using the default retry policy.
   */
  def default: TaskExecutionWrapper =
    withRetryPolicy(RetryPolicy.default)

  /**
   * Create a TaskExecutionWrapper with no retries.
   */
  def noRetries: TaskExecutionWrapper =
    withRetryPolicy(RetryPolicy.NoRetry)

  /** `Thread.sleep` clears the interrupt flag. Put it back so the caller still observes it. */
  @SuppressWarnings(Array("org.wartremover.warts.ThreadSleep"))
  private def sleep(delay: FiniteDuration): Unit =
    try Thread.sleep(delay.toMillis)
    catch {
      case interrupted: InterruptedException =>
        Thread.currentThread().interrupt()
        throw interrupted
    }
}
