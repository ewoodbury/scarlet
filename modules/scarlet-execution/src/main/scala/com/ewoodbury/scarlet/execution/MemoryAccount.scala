package com.ewoodbury.scarlet.execution

import java.util.concurrent.atomic.AtomicLong

/**
 * One query-scoped memory account for shuffle, group, and sort working sets.
 *
 * Spill is decided here: a reservation is refused (and the operator may spill) only when
 * [[enabled]] is true and `used + estimate` is over [[budgetBytes]]. [[enabled]] follows
 * [[com.ewoodbury.scarlet.core.ScarletConf.spillEnabled]], which stays false by default, so the
 * default path never spills. Reservations are still tracked so a later operator on the same query
 * sees the live working set.
 */
private[scarlet] final class MemoryAccount(budgetOf: () => Long, enabledOf: () => Boolean):

  private val used = new AtomicLong(0L)
  private val high = new AtomicLong(0L)

  def usedBytes: Long = used.get()

  def highWaterBytes: Long = high.get()

  def budgetBytes: Long = math.max(budgetOf(), 0L)

  def enabled: Boolean = enabledOf()

  /** True when spill is on and adding `estimate` would pass the budget. */
  def shouldSpill(estimate: Long): Boolean =
    enabled && usedBytes + math.max(estimate, 0L) > budgetBytes

  def reserve(bytes: Long): Long =
    val add = math.max(bytes, 0L)
    val now = used.addAndGet(add)
    val _ = high.updateAndGet(current => if now > current then now else current)
    now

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
