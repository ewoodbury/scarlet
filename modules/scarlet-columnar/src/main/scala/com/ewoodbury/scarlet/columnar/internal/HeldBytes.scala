package com.ewoodbury.scarlet.columnar.internal

import java.util.IdentityHashMap

import com.ewoodbury.scarlet.core.internal.HeapArrays

/**
 * The heap bytes of the batches added so far. An array that several columns or batches share, such
 * as one dictionary for all chunks of a row group, counts once. One thread uses it.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
private[scarlet] final class HeldBytes extends HeapArrays:
  private val seen = new IdentityHashMap[AnyRef, AnyRef]
  private var sum = 0L

  def total: Long = sum

  def add(batch: ColumnBatch): Unit = HeldBytes.visit(batch, this)

  def clear(): Unit =
    seen.clear()
    sum = 0L

  def held(array: AnyRef, bytes: Long): Unit =
    if seen.put(array, array) eq null then sum += bytes

private[scarlet] object HeldBytes:

  def of(batches: Iterator[ColumnBatch]): Long =
    val held = new HeldBytes
    batches.foreach(held.add)
    held.total

  def visit(batch: ColumnBatch, out: HeapArrays): Unit =
    batch.columns.foreach(visit(_, out))

  /** Names every array of `column`. The few small objects around the arrays are left out. */
  def visit(column: Column, out: HeapArrays): Unit =
    column match
      case c: Int32Column =>
        ints(c.values, out)
        c.absence.foreach(absent => longs(absent.words, out))
      case c: Int64Column =>
        longs(c.values, out)
        c.absence.foreach(absent => longs(absent.words, out))
      case c: Float64Column => out.held(c.values, HeapArrays.bytes(c.values.length, 8))
      case c: Float32Column => out.held(c.values, HeapArrays.bytes(c.values.length, 4))
      case c: BoolColumn => bytes(c.values, out)
      case c: DictUtf8Column =>
        ints(c.codes, out)
        c.texts.visit(out)
        c.hashStore.visit(out)
      case c: DecimalColumn => longs(c.values, out)
      case c: DateColumn => ints(c.values, out)
      case c: TimestampColumn => longs(c.values, out)
      case c: TimeColumn => longs(c.values, out)
      case c: BinaryColumn =>
        ints(c.offsets, out)
        bytes(c.bytes, out)
      case c: UuidColumn =>
        longs(c.msbs, out)
        longs(c.lssbs, out)
    longs(column.validity.words, out)

  private def ints(values: Array[Int], out: HeapArrays): Unit =
    out.held(values, HeapArrays.bytes(values.length, 4))

  private def longs(values: Array[Long], out: HeapArrays): Unit =
    out.held(values, HeapArrays.bytes(values.length, 8))

  private def bytes(values: Array[Byte], out: HeapArrays): Unit =
    out.held(values, HeapArrays.bytes(values.length, 1))
