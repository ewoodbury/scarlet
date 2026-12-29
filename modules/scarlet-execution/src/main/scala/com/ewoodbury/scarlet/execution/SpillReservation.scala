package com.ewoodbury.scarlet.execution

/**
 * What one owner has reserved for rows that it can write to disk. All owners of a query together
 * stay within the spill budget, whatever else the query holds: finished groups, for one, take
 * memory that writing more rows out would not free. One thread uses it.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[execution] final class SpillReservation(memory: MemoryAccount) extends AutoCloseable:
  private var held = 0L

  /** Reserves `bytes` in all. False, with nothing changed, when the owner should write instead. */
  def fits(bytes: Long): Boolean =
    if bytes > held && !memory.tryReserve(bytes - held) then false
    else
      if bytes < held then memory.releaseSpillable(held - bytes)
      held = bytes
      true

  /** Reserves `bytes` in all, past the spill budget too. Throws when a limit refuses them. */
  def set(bytes: Long): Unit =
    if bytes > held then memory.reserveSpillable(bytes - held)
    else if bytes < held then memory.releaseSpillable(held - bytes)
    held = bytes

  def close(): Unit = set(0L)
