package com.ewoodbury.scarlet.columnar.internal

import java.util.IdentityHashMap

import com.ewoodbury.scarlet.core.internal.HeapArrays

/**
 * The heap bytes of the batches added so far. An array that several columns or batches share, such
 * as one dictionary for all chunks of a row group, counts once. One thread uses it.
 *
 * An array of `elsewhere` does not count, because its owner has reserved it. One that such an
 * owner made since then counts here, if no other thread has counted it, until this is dropped.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
private[scarlet] final class HeldBytes(elsewhere: HeldBytes.Arrays = HeldBytes.none)
    extends HeapArrays:
  private val seen = new IdentityHashMap[AnyRef, AnyRef]
  private var sum = 0L
  private var late = 0L

  def total: Long = sum + late

  def add(batch: ColumnBatch): Unit = HeldBytes.visit(batch, this)

  def clear(): Unit =
    seen.clear()
    sum = 0L

  def held(array: AnyRef, bytes: Long): Unit =
    if !elsewhere.has(array) && (seen.put(array, array) eq null) then sum += bytes

  override def within(owner: AnyRef)(arrays: HeapArrays => Unit): Unit =
    if elsewhere.has(owner) then
      arrays((array, bytes) => if elsewhere.claim(array) then late += bytes)
    else arrays(this)

private[scarlet] object HeldBytes:

  /** The arrays that something held at one time, with the owners of arrays that are made late. */
  final class Arrays private[HeldBytes] (arrays: IdentityHashMap[AnyRef, AnyRef]):
    private val later = new IdentityHashMap[AnyRef, AnyRef]

    def has(array: AnyRef): Boolean = !arrays.isEmpty && arrays.containsKey(array)

    /** True for the first caller that names an array which was made later. */
    private[HeldBytes] def claim(array: AnyRef): Boolean =
      !has(array) && later.synchronized(later.put(array, array) eq null)

  val none: Arrays = new Arrays(new IdentityHashMap[AnyRef, AnyRef])

  /** Every array of `batches`. */
  def arrays(batches: Iterator[ColumnBatch]): Arrays =
    val found = new IdentityHashMap[AnyRef, AnyRef]
    val all = new HeapArrays:
      def held(array: AnyRef, bytes: Long): Unit = { val _ = found.put(array, array) }
      override def within(owner: AnyRef)(arrays: HeapArrays => Unit): Unit =
        held(owner, 0L)
        arrays(this)
    batches.foreach(visit(_, all))
    new Arrays(found)

  def of(batches: Iterator[ColumnBatch]): Long =
    val held = new HeldBytes
    batches.foreach(held.add)
    held.total

  /** What a copy of the rows takes, which goes on using the same texts. */
  def ofRows(batches: Iterator[ColumnBatch]): Long =
    val held = new HeldBytes
    batches.flatMap(_.columns).foreach {
      case c: DictUtf8Column =>
        ints(c.codes, held)
        longs(c.validity.words, held)
      case other => visit(other, held)
    }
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
        out.within(c.texts)(c.texts.visit)
        out.within(c.hashStore)(c.hashStore.visit)
      case c: DecimalColumn =>
        longs(c.lows, out)
        if c.isWide then longs(c.highs, out)
      case c: DateColumn => ints(c.values, out)
      case c: TimestampColumn => longs(c.values, out)
      case c: TimeColumn => longs(c.values, out)
      case c: BinaryColumn =>
        ints(c.offsets, out)
        bytes(c.bytes, out)
      case c: UuidColumn =>
        longs(c.msbs, out)
        longs(c.lssbs, out)
      case c: NestedColumn =>
        ints(c.offsets, out)
        c.children.foreach(visit(_, out))
    longs(column.validity.words, out)

  private def ints(values: Array[Int], out: HeapArrays): Unit =
    out.held(values, HeapArrays.bytes(values.length, 4))

  private def longs(values: Array[Long], out: HeapArrays): Unit =
    out.held(values, HeapArrays.bytes(values.length, 8))

  private def bytes(values: Array[Byte], out: HeapArrays): Unit =
    out.held(values, HeapArrays.bytes(values.length, 1))
