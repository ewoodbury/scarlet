package com.ewoodbury.scarlet.execution

import java.util.concurrent.atomic.AtomicLong

import com.ewoodbury.scarlet.core.MemoryLimitExceededException

/**
 * One query-scoped memory account for shuffle, group, and sort working sets.
 *
 * Spill is decided here: a reservation is refused (and the operator may spill) only when
 * [[enabled]] is true and `used + estimate` is over [[budgetBytes]]. [[enabled]] follows
 * [[com.ewoodbury.scarlet.core.ScarletConf.spillEnabled]], which stays false by default, so the
 * default path never spills. Reservations are still tracked so a later operator on the same query
 * sees the live working set.
 *
 * When [[memoryLimitBytes]] is set, a reservation that takes the accounted working set over the
 * limit fails the query with [[com.ewoodbury.scarlet.core.MemoryLimitExceededException]], which
 * names the limit and the observed bytes. The limit bounds only what this account tracks, not the
 * heap; the account is reset when the job is released.
 */
private[scarlet] final class MemoryAccount(
    budgetOf: () => Long,
    enabledOf: () => Boolean,
    limitOf: () => Option[Long],
):

  private val used = new AtomicLong(0L)
  private val high = new AtomicLong(0L)

  def usedBytes: Long = used.get()

  def highWaterBytes: Long = high.get()

  def budgetBytes: Long = math.max(budgetOf(), 0L)

  def enabled: Boolean = enabledOf()

  /** The query memory limit in bytes, when the query set one. */
  def memoryLimitBytes: Option[Long] = limitOf()

  /** True when spill is on and adding `estimate` would pass the budget. */
  def shouldSpill(estimate: Long): Boolean =
    enabled && usedBytes + math.max(estimate, 0L) > budgetBytes

  def reserve(bytes: Long): Long =
    val add = math.max(bytes, 0L)
    val now = used.addAndGet(add)
    val _ = high.updateAndGet(current => if now > current then now else current)
    limitOf() match
      case Some(limit) if now > limit =>
        throw new MemoryLimitExceededException(limit, now)
      case _ => now

  def release(bytes: Long): Long =
    val sub = math.max(bytes, 0L)
    used.updateAndGet(current => if current > sub then current - sub else 0L)

  def reset(): Unit =
    used.set(0L)
    high.set(0L)

  def withReservation[A](bytes: Long)(body: => A): A =
    val _ = reserve(bytes)
    try body
    finally
      val _ = release(bytes)
