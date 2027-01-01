package com.ewoodbury.scarlet.core.internal

import java.util.concurrent.atomic.AtomicLong

import com.ewoodbury.scarlet.core.ScarletResourceException

/**
 * One shared disk reservation for all spill stores of one engine. Every store reserves bytes from
 * it before writing and returns them when its file is deleted. The shared cap allows a total up to
 * and including `maxBytes`.
 */
private[scarlet] final class SpillBudget(val maxBytes: Long):
  private val used = new AtomicLong(0L)

  def usedBytes: Long = used.get()

  /** Reserves `bytes`; false when `bytes` is positive and would pass the cap. */
  def reserve(bytes: Long): Boolean =
    @scala.annotation.tailrec
    def loop(): Boolean =
      val current = used.get()
      if current > maxBytes || bytes > maxBytes - current then false
      else if used.compareAndSet(current, current + bytes) then true
      else loop()
    if bytes <= 0L then true
    else loop()

  def release(bytes: Long): Unit =
    if bytes > 0L then
      val _ = used.addAndGet(-bytes)

/**
 * A spill cap refusal. It is still an `IllegalStateException` (the pre-existing cap type) and a
 * [[com.ewoodbury.scarlet.core.ScarletResourceException]], so a host can catch the resource
 * category. The message names the setting and the cap.
 */
private[scarlet] final class SpillLimitExceededException(
    val limitBytes: Long,
    val observedBytes: Long,
    message: String,
) extends IllegalStateException(message)
    with ScarletResourceException

private[scarlet] object SpillLimitExceededException:

  def maxBytes(limit: Long, observed: Long): SpillLimitExceededException =
    new SpillLimitExceededException(
      limit,
      observed,
      s"spill maxBytes cap is $limit (SpillOptions.maxBytes, EngineOptions.spill); " +
        s"observed $observed bytes",
    )

private[scarlet] object EngineOptionsAccess:

  /**
   * Builds the internal configuration for a public [[com.ewoodbury.scarlet.core.EngineOptions]].
   */
  def config(options: com.ewoodbury.scarlet.core.EngineOptions): EngineConfig =
    val base = EngineConfig(threadPoolSize = options.threads)
    options.spill match
      case None => base.copy(spillEnabled = false)
      case Some(spill) =>
        base.copy(
          spillEnabled = true,
          // A query writes to disk when memory is short, not at the small size that tests and the
          // internal default use.
          spillBudgetBytes = math.max(MemoryLimit.configured / 2L, base.spillBudgetBytes / 64L),
          spillMaxBytes = spill.maxBytes,
          spillDirectory = spill.directory.toString,
          spillBudget = Some(new SpillBudget(spill.maxBytes)),
        )
