package com.ewoodbury.scarlet.core.internal

/**
 * Thread-local job id used to tag shuffle, broadcast, and spill writes so a job can release only
 * its own data. [[using]] nests: the previous id is restored when the body returns, throws, or is
 * cancelled. Pool workers inherit the submitter's id through
 * [[com.ewoodbury.scarlet.core.internal.WorkerLocals]].
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Null",
    "org.wartremover.warts.Equals",
  ),
)
private[scarlet] object JobScope:
  private val currentJob: ThreadLocal[java.lang.Long] = new ThreadLocal[java.lang.Long]()

  def current: Option[Long] =
    val value = currentJob.get()
    if value == null then None else Some(value.longValue)

  def using[A](jobId: Long)(body: => A): A = restore(Some(jobId))(body)

  /** Restores `jobId` for the body, including `None` to clear a stale worker-local id. */
  private[core] def restore[A](jobId: Option[Long])(body: => A): A =
    val previous = currentJob.get()
    jobId match
      case Some(id) => currentJob.set(java.lang.Long.valueOf(id))
      case None => currentJob.remove()
    try body
    finally
      if previous == null then currentJob.remove()
      else currentJob.set(previous)
