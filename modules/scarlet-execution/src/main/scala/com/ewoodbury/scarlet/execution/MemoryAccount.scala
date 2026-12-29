package com.ewoodbury.scarlet.execution

import java.util.IdentityHashMap
import java.util.concurrent.atomic.AtomicLong

import scala.annotation.tailrec

import com.ewoodbury.scarlet.columnar.internal.{ColumnBatch, HeldBytes}
import com.ewoodbury.scarlet.core.MemoryLimitExceededException
import com.ewoodbury.scarlet.core.internal.MemoryScope

/**
 * One query-scoped memory account for shuffle, group, and sort working sets.
 *
 * Spill is decided here: a reservation is refused (and the operator may spill) only when
 * [[enabled]] is true and `used + estimate` is over [[budgetBytes]]. [[enabled]] follows
 * [[com.ewoodbury.scarlet.core.internal.EngineConfig.spillEnabled]], which stays false by default,
 * so the default path never spills. Reservations are still tracked so a later operator on the same
 * query sees the live working set.
 *
 * When [[memoryLimitBytes]] is set, a reservation that takes the accounted working set over the
 * limit fails the query with [[com.ewoodbury.scarlet.core.MemoryLimitExceededException]], which
 * names the limit and the observed bytes. The limit bounds only what this account tracks, not the
 * heap; the account is reset when the job is released.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
private[scarlet] final class MemoryAccount(
    budgetOf: () => Long,
    enabledOf: () => Boolean,
    limitOf: () => Option[Long],
) extends MemoryScope:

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
    enabled && saturatingAdd(usedBytes, math.max(estimate, 0L)) > budgetBytes

  def reserve(bytes: Long): Long =
    val add = math.max(bytes, 0L)
    val next = reserveLoop(used.get(), add)
    val _ = high.updateAndGet(water => if next > water then next else water)
    next

  // A reservation refused by the limit leaves `used` and `highWater` exactly as they were: the
  // limit check runs before the compare-and-set, and the exception still names the would-be total.
  @tailrec
  private def reserveLoop(current: Long, add: Long): Long =
    val next = saturatingAdd(current, add)
    limitOf() match
      case Some(limit) if next > limit => throw new MemoryLimitExceededException(limit, next)
      case _ =>
        if used.compareAndSet(current, next) then next
        else reserveLoop(used.get(), add)

  def release(bytes: Long): Long =
    val sub = math.max(bytes, 0L)
    used.updateAndGet(current => if current > sub then current - sub else 0L)

  def reset(): Unit =
    holds.synchronized(holds.clear())
    used.set(0L)
    high.set(0L)

  // The arrays some operator holds, with how many hold each. Guarded by itself.
  private val holds = new IdentityHashMap[AnyRef, MemoryAccount.Held]

  /**
   * Runs `body` with the arrays of `batches` reserved at their real size. An array that is held
   * already, by an operator above this one or by another batch, is not reserved again.
   */
  def holding[A](batches: Iterator[ColumnBatch])(body: => A): A =
    val arrays = new IdentityHashMap[AnyRef, java.lang.Long]
    batches.foreach(
      HeldBytes.visit(_, (array, bytes) => { val _ = arrays.put(array, Long.box(bytes)) }),
    )
    take(arrays)
    try body
    finally drop(arrays)

  private def take(arrays: IdentityHashMap[AnyRef, java.lang.Long]): Unit =
    holds.synchronized {
      var fresh = 0L
      arrays.forEach((array, bytes) => if !holds.containsKey(array) then fresh += bytes.longValue)
      // This throws when the limit refuses it, before anything is written down.
      val _ = reserve(fresh)
      arrays.forEach { (array, bytes) =>
        val held = holds.computeIfAbsent(array, _ => new MemoryAccount.Held(bytes.longValue))
        held.holders += 1
      }
    }

  private def drop(arrays: IdentityHashMap[AnyRef, java.lang.Long]): Unit =
    holds.synchronized {
      var freed = 0L
      arrays.forEach { (array, _) =>
        val held = holds.get(array)
        // Nothing is left after a reset.
        if held ne null then
          held.holders -= 1
          if held.holders == 0 then
            val _ = holds.remove(array)
            freed += held.bytes
      }
      val _ = release(freed)
    }

  /** Sums two non-negative byte counts, clamping at Long.MaxValue instead of wrapping. */
  private def saturatingAdd(left: Long, right: Long): Long =
    val sum = left + right
    if sum < 0 then Long.MaxValue else sum

  def withReservation[A](bytes: Long)(body: => A): A =
    val _ = reserve(bytes)
    try body
    finally
      val _ = release(bytes)

private[scarlet] object MemoryAccount:

  /** One array that is held: what it was reserved for, and by how many. */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private final class Held(val bytes: Long):
    var holders: Int = 0
