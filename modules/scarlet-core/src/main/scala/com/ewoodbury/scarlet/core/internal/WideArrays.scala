package com.ewoodbury.scarlet.core.internal

import java.util.IdentityHashMap

import com.ewoodbury.scarlet.core.BinaryBytes

/** The heap arrays of columns as a scan decodes them. */
@SuppressWarnings(Array("org.wartremover.warts.Null", "org.wartremover.warts.Var"))
private[scarlet] object WideArrays:

  /** What the arrays of one decoded batch take. An array that two columns share counts once. */
  def bytes(batch: Vector[WideInput]): Long =
    val seen = new IdentityHashMap[AnyRef, AnyRef]
    var sum = 0L
    batch.foreach(input =>
      visit(
        input.toColumn,
        (array, bytes) => if seen.put(array, array) eq null then sum += bytes,
      ),
    )
    sum

  /** Names the arrays of the columns that were read. */
  def visit(table: WideColumns, out: HeapArrays): Unit =
    table.read.foreach(_.foreach(visit(_, out)))

  /**
   * Names every array of `column`. Strings with no dictionary are counted when a scan made them.
   * Others are left out until the batch is encoded, because their owner may hold them for longer
   * than the query does.
   */
  def visit(column: WideColumn, out: HeapArrays): Unit =
    val present = column match
      case c: WideInt32 => put(c.values, c.values.length, 4, c.present, out)
      case c: WideInt64 => put(c.values, c.values.length, 8, c.present, out)
      case c: WideFloat64 => put(c.values, c.values.length, 8, c.present, out)
      case c: WideFloat32 => put(c.values, c.values.length, 4, c.present, out)
      case c: WideBool => put(c.values, c.values.length, 1, c.present, out)
      case c: WideDate => put(c.values, c.values.length, 4, c.present, out)
      case c: WideTimestamp => put(c.values, c.values.length, 8, c.present, out)
      case c: WideTime => put(c.values, c.values.length, 8, c.present, out)
      case c: WideInt128 =>
        out.held(c.highs, HeapArrays.bytes(c.highs.length, 8))
        put(c.lows, c.lows.length, 8, c.present, out)
      case c: WideUuid =>
        out.held(c.msbs, HeapArrays.bytes(c.msbs.length, 8))
        put(c.lssbs, c.lssbs.length, 8, c.present, out)
      case c: WideNested =>
        out.held(c.offsets, HeapArrays.bytes(c.offsets.length, 4))
        c.children.foreach(visit(_, out))
        c.present
      case c: WideBinary =>
        val slots = HeapArrays.bytes(c.values.length, HeapArrays.Reference)
        out.held(c.values, slots + binaryBytes(c.values))
        c.present
      case c: WideUtf8 =>
        c.coded.foreach { view =>
          out.held(view.codes, HeapArrays.bytes(view.codes.length, 4))
          view.texts.visit(out)
          view.hashes.visit(out)
        }
        val strings = c.held
        out.held(strings, HeapArrays.bytes(strings.length, HeapArrays.Reference) + c.textBytes)
        c.present
    out.held(present, HeapArrays.bytes(present.length, 1))

  private def put(
      values: AnyRef,
      length: Int,
      width: Int,
      present: Array[Boolean],
      out: HeapArrays,
  ): Array[Boolean] =
    out.held(values, HeapArrays.bytes(length, width))
    present

  private def binaryBytes(values: Array[BinaryBytes]): Long =
    var sum = 0L
    var row = 0
    while row < values.length do
      val length = values(row).length
      if length > 0 then sum += HeapArrays.Object + HeapArrays.bytes(length, 1)
      row += 1
    sum
