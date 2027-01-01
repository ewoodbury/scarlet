package com.ewoodbury.scarlet.execution

import java.util.IdentityHashMap
import java.util.concurrent.atomic.AtomicLong

import scala.annotation.tailrec

import com.ewoodbury.scarlet.columnar.internal.{ColumnBatch, HeldBytes}
import com.ewoodbury.scarlet.core.MemoryLimitExceededException
import com.ewoodbury.scarlet.core.internal.{HeapArrays, MemoryScope, WideArrays, WideColumns}

/**
 * One query-scoped memory account for shuffle, group, and sort working sets.
 *
 * Spill is decided here: a reservation is refused (and the operator may spill) only when
 * [[enabled]] is true and `used + estimate` is over [[budgetBytes]]. [[enabled]] follows
 * [[com.ewoodbury.scarlet.core.internal.EngineConfig.spillEnabled]], which defaults to true, so
 * the default path spills when a reservation would pass the budget. Reservations are still tracked
 * so a later operator on the same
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

  // The part of `used` that its owners can write to disk.
  private val spillable = new AtomicLong(0L)

  /**
   * Reserves `bytes` that their owner can write to disk instead. False when they and all others
   * like them do not fit the spill budget, or when they would take the last quarter of the query's
   * limit or of the pool, which is left for what cannot be written out.
   */
  def tryReserve(bytes: Long): Boolean =
    fitsSpillable(bytes) && {
      try
        reserveSpillable(bytes)
        true
      catch case _: MemoryLimitExceededException => false
    }

  /** Whether [[tryReserve]] would take `bytes` now. */
  def fitsSpillable(bytes: Long): Boolean =
    saturatingAdd(spillable.get(), bytes) <= budgetBytes && bytes <= free - limit / 4L

  /** Reserves `bytes` that count as spillable, past the spill budget too. */
  def reserveSpillable(bytes: Long): Unit =
    val _ = reserve(bytes)
    val _ = spillable.addAndGet(bytes)

  /**
   * Counts `bytes` as spillable no longer. They stay reserved, and [[release]] gives them back.
   */
  def pin(bytes: Long): Unit =
    val _ = spillable.addAndGet(-bytes)

  def releaseSpillable(bytes: Long): Unit =
    val _ = spillable.addAndGet(-bytes)
    val _ = release(bytes)

  /** Less than this is not worth a file. */
  def leastSpill: Long = math.min(MemoryAccount.LeastSpill, budgetBytes / 16L)

  /**
   * Rows that were written once stay whole from here on, however small the budget is. Each file
   * costs time and a slot of the cap on files, so an owner goes over a tiny budget by up to this.
   */
  def leastPart: Long = math.max(leastSpill, MemoryAccount.LeastPart)

  def reserve(bytes: Long): Long =
    val add = math.max(bytes, 0L)
    val next = reserveLoop(used.get(), add)
    val _ = high.updateAndGet(water => if next > water then next else water)
    next

  // A reservation that a limit refuses leaves `used` and `highWater` exactly as they were: the
  // checks run before the compare-and-set, and the exception still names the would-be total.
  @tailrec
  private def reserveLoop(current: Long, add: Long): Long =
    val next = saturatingAdd(current, add)
    limitOf() match
      case Some(limit) if next > limit => throw new MemoryLimitExceededException(limit, next)
      case _ =>
        if next > granted then draw(next)
        if used.compareAndSet(current, next) then
          // Another thread may have given back what was drawn just now.
          if next > granted then redraw(add)
          next
        else reserveLoop(used.get(), add)

  def release(bytes: Long): Long =
    val sub = math.max(bytes, 0L)
    val left = used.updateAndGet(current => if current > sub then current - sub else 0L)
    if granted - left > MemoryAccount.Slack then giveBack()
    left

  // What the query holds of `pool`: at least `used`, while it runs. Written under `drawing`.
  @volatile private var granted = 0L
  private var pool = Option.empty[MemoryPool]
  // What the query keeps until it ends, whatever it uses.
  private var least = 0L
  private val drawing = new Object

  /**
   * Takes what the query reserves from `shared` until [[reset]]. It waits for room to start,
   * unless it runs `inside` another query. `check` throws when the query was cancelled meanwhile.
   */
  def attach(shared: MemoryPool, inside: Boolean, check: () => Unit): Unit =
    val first =
      if inside then
        shared.join()
        0L
      else shared.enter(check)
    drawing.synchronized {
      pool = Some(shared)
      least = first
      granted = first
    }

  def limit: Long =
    val pooled = drawing.synchronized(pool.fold(Long.MaxValue)(_.capacity))
    math.min(limitOf().getOrElse(Long.MaxValue), pooled)

  def free: Long =
    val pooled = drawing.synchronized {
      pool.fold(Long.MaxValue)(shared => shared.capacity - shared.usedBytes + granted - usedBytes)
    }
    math.min(limitOf().fold(Long.MaxValue)(_ - usedBytes), pooled)

  private def redraw(added: Long): Unit =
    try draw(used.get())
    catch
      case refused: MemoryLimitExceededException =>
        val _ = release(added)
        throw refused

  private def draw(next: Long): Unit = drawing.synchronized {
    pool.foreach { shared =>
      if next > granted then granted += shared.take(next - granted, MemoryPool.Step, granted)
    }
  }

  private def giveBack(): Unit = drawing.synchronized {
    pool.foreach { shared =>
      val before = granted
      val keep = math.max(used.get() + MemoryPool.Step, least)
      if before > keep then
        // A reservation that is made now either sees the lower number, and draws again, or is
        // already in `used`, and is left its share.
        granted = keep
        granted = math.min(before, math.max(keep, used.get() + MemoryPool.Step))
        if before > granted then shared.give(before - granted)
    }
  }

  def reset(): Unit =
    holds.synchronized(holds.clear())
    used.set(0L)
    spillable.set(0L)
    high.set(0L)
    drawing.synchronized {
      pool.foreach(_.leave(granted))
      pool = None
      least = 0L
      granted = 0L
    }

  // The batches and arrays some operator holds, with how many hold each. Guarded by itself.
  private val holds = new IdentityHashMap[AnyRef, MemoryAccount.Held]

  /**
   * Holds batches that come one at a time, until each is dropped or all are at [[Holder.close]].
   * It counts arrays as [[holding]] does. Threads may share it.
   */
  final class Holder extends AutoCloseable:
    private val mine = new IdentityHashMap[AnyRef, Array[MemoryAccount.Held]]

    /** Reserves the arrays of `batch`, or throws, with nothing held of it. */
    def add(batch: ColumnBatch | WideColumns): Unit = holds.synchronized {
      if !mine.containsKey(batch) then
        val _ = mine.put(batch, take(Vector(batch)))
    }

    def drop(batch: ColumnBatch | WideColumns): Unit = holds.synchronized {
      Option(mine.remove(batch)).foreach(held => release(let(held)))
    }

    def close(): Unit = holds.synchronized {
      mine.values.forEach(held => { val _ = release(let(held)) })
      mine.clear()
    }

  def holder[A](body: Holder => A): A =
    val own = new Holder
    try body(own)
    finally own.close()

  /**
   * Runs `body` with the arrays of `batches` reserved at their real size. An array that is held
   * already, by an operator above this one or by another batch, is not reserved again. The arrays
   * of a batch that is held already are not even looked at.
   */
  def holding[A](batches: Iterator[ColumnBatch | WideColumns])(body: => A): A =
    val held = take(batches.toVector)
    try body
    finally
      val _ = holds.synchronized(release(let(held)))

  private def visit(batch: ColumnBatch | WideColumns, out: HeapArrays): Unit = batch match
    case encoded: ColumnBatch => HeldBytes.visit(encoded, out)
    case decoded: WideColumns => WideArrays.visit(decoded, out)

  private def take(batches: Vector[ColumnBatch | WideColumns]): Array[MemoryAccount.Held] =
    holds.synchronized {
      var fresh = 0L
      val taken = batches.iterator.map { batch =>
        val known = holds.get(batch)
        val whole = if known eq null then new MemoryAccount.Held(batch, 0L) else known
        if known eq null then
          val _ = holds.put(batch, whole)
          visit(
            batch,
            (array, bytes) =>
              val before = holds.get(array)
              val held = if before eq null then new MemoryAccount.Held(array, bytes) else before
              if before eq null then
                val _ = holds.put(array, held)
                fresh += bytes
              held.holders += 1
              whole.arrays = new MemoryAccount.Link(held, whole.arrays),
          )
        whole.holders += 1
        whole
      }.toArray
      try
        val _ = reserve(fresh)
      catch
        case refused: MemoryLimitExceededException =>
          val _ = let(taken)
          throw refused
      taken
    }

  /** Lets go of `batches`, and gives the bytes of the arrays that nobody holds after it. */
  private def let(batches: Array[MemoryAccount.Held]): Long =
    var freed = 0L
    batches.foreach { whole =>
      if gone(whole) then
        var link = whole.arrays
        while link ne null do
          if gone(link.held) then freed += link.held.bytes
          link = link.next
    }
    freed

  /** One holder fewer. True for the last one, but not after a [[reset]], which kept nothing. */
  private def gone(held: MemoryAccount.Held): Boolean =
    held.holders -= 1
    held.holders == 0 && (holds.get(held.of) eq held) && (holds.remove(held.of) ne null)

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

  /** What a query may keep of the pool beyond what it uses. */
  private val Slack = 4L * MemoryPool.Step

  private val LeastSpill = 1L << 20

  private val LeastPart = 32L << 10

  /** An array that is held, with its bytes, or a batch, with the arrays it has. */
  @SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
  private final class Held(val of: AnyRef, val bytes: Long):
    var holders: Int = 0
    var arrays: Link = null

  private final class Link(val held: Held, val next: Link)
