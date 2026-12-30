package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.MemoryLimitExceededException

/**
 * What one owner has reserved for rows that it can write to disk. All owners of a query together
 * stay within the spill budget, whatever else the query holds: finished groups, for one, take
 * memory that writing more rows out would not free. One thread uses it.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[execution] final class SpillReservation(memory: MemoryAccount) extends AutoCloseable:
  private var held = 0L
  private var pinned = 0L

  /** Reserves `bytes` in all. False, with nothing changed, when the owner should write instead. */
  def fits(bytes: Long): Boolean =
    if bytes > held && !memory.tryReserve(bytes - held) then false
    else
      if bytes < held then memory.releaseSpillable(held - bytes)
      held = bytes
      true

  /**
   * [[fits]], but an owner with less than is worth a file goes on past the spill budget. It writes
   * that little too when the query or the pool has no room for it. Every worker may have such an
   * owner, so under a small limit it is less: together they leave room for what cannot be written.
   */
  def fitsOrLittle(bytes: Long): Boolean =
    fits(bytes) || bytes <= math.min(memory.leastSpill, memory.limit / 64L) && {
      try
        set(bytes)
        true
      catch case _: MemoryLimitExceededException => false
    }

  /** Reserves `bytes` in all, past the spill budget too. Throws when a limit refuses them. */
  def set(bytes: Long): Unit =
    if bytes > held then memory.reserveSpillable(bytes - held)
    else if bytes < held then memory.releaseSpillable(held - bytes)
    held = bytes

  /**
   * Keeps what is reserved until [[close]], for rows that stay in memory from here on. They leave
   * the spill budget to those that can still be written.
   */
  def pin(): Unit =
    memory.pin(held)
    pinned += held
    held = 0L

  def close(): Unit =
    set(0L)
    val _ = memory.release(pinned)
    pinned = 0L
