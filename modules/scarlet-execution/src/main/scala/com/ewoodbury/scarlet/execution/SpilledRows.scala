package com.ewoodbury.scarlet.execution

import scala.collection.mutable.ArrayBuffer

import com.ewoodbury.scarlet.columnar.internal.{ColumnBatch, HeldBytes}

/**
 * What a spilled operator gives. It cannot be written out again, so it stays reserved until the
 * operator is done. One thread uses it.
 */
@SuppressWarnings(
  Array("org.wartremover.warts.Var", "org.wartremover.warts.MutableDataStructures"),
)
private[execution] final class SpilledRows(query: QueryContext) extends AutoCloseable:
  private val made = new ArrayBuffer[ColumnBatch]
  private val bytes = new HeldBytes
  private var reserved = 0L

  def add(batch: ColumnBatch): Unit =
    made += batch
    bytes.add(batch)
    val _ = query.memory.reserve(bytes.total - reserved)
    reserved = bytes.total

  def batches: Vector[ColumnBatch] = made.toVector

  def close(): Unit =
    val _ = query.memory.release(reserved)
    reserved = 0L

private[execution] object SpilledRows:

  /**
   * Runs `inMemory` with `estimate` bytes reserved, or `spilled` when spilling is on and they do
   * not fit. Too little for a file stays in memory while the query has room for it.
   */
  def orSpill[A](estimate: Long, query: QueryContext)(inMemory: => A)(spilled: => A): A =
    if !query.memory.enabled then query.memory.withReservation(estimate)(inMemory)
    else
      val own = new SpillReservation(query.memory)
      try if own.fitsOrLittle(estimate) then inMemory else spilled
      finally own.close()
