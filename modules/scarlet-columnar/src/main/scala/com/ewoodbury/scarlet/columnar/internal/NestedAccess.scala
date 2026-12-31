package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.ColumnField
import com.ewoodbury.scarlet.core.internal.{ColumnExpr, CompareOp}

/**
 * Reads inside structs, lists and maps.
 *
 * Each result is a column of its own with one slot for each row. Nothing here fails for a place or
 * a key that is not there, so a query may run these before a filter.
 */
@SuppressWarnings(Array("org.wartremover.warts.SeqApply", "org.wartremover.warts.Var"))
private[scarlet] object NestedAccess:

  /**
   * Field `place` of a struct, without a copy. Each reader and each kernel that makes a struct
   * leaves the fields of a null struct null.
   */
  def field(column: Column, place: Int, length: Int): Column =
    val held = nested(column).children(place)
    if held.length == length then held else ColumnBatches.childSlice(held, 0, length)

  /** The number of elements of a list, or of entries of a map. */
  def size(column: Column, length: Int): Column =
    val source = nested(column)
    val out = new Array[Long](length)
    var row = 0
    while row < length do
      if source.isValid(row) then out(row) = (source.offsets(row + 1) - source.offsets(row)).toLong
      row += 1
    Int64Column.of(out, Validity.pack(length, source.isValid), length)

  /** The element at the 1-based place in `index`, or from the end when that is negative. */
  def element(column: Column, index: Column, length: Int): Column =
    val source = nested(column)
    val place: Int => Long = index match
      case places: Int32Column => row => places.values(row).toLong
      case places: Int64Column => row => places.values(row)
      case other => throw new IllegalArgumentException(s"unexpected index $other")
    val rows = Array.fill(length)(-1)
    var row = 0
    while row < length do
      if source.isValid(row) && index.isValid(row) then
        val from = source.offsets(row)
        val count = (source.offsets(row + 1) - from).toLong
        val at = place(row)
        if at >= 1L && at <= count then rows(row) = from + (at - 1L).toInt
        else if at < 0L && at >= -count then rows(row) = from + (count + at).toInt
      row += 1
    pick(source.children(0), rows)

  /** The value of `key`. The last one counts when a file has the same key twice. */
  def lookup(column: Column, key: Column, length: Int): Column =
    val source = nested(column)
    val rows = Array.fill(length)(-1)
    equalTo(source, key, length)((row, element) => rows(row) = element)
    pick(source.children(1), rows)

  /** Whether an element of the list equals `value`. Nothing is in an empty list, not even null. */
  def hasElement(column: Column, value: Column, length: Int): Column =
    val source = nested(column)
    val out = new Array[Byte](length)
    equalTo(source, value, length)((row, _) => out(row) = 1.toByte)
    def known(row: Int): Boolean =
      source.isValid(row) &&
        (value.isValid(row) || source.offsets(row) == source.offsets(row + 1))
    BoolColumn.of(out, Validity.pack(length, known), length)

  /**
   * One row for each element of the list `column` in rows `[from, until)`: the columns `keep` of
   * its row, then the element. A row without elements gives none, or a null one with `outer`.
   */
  def unnest(
      batch: ColumnBatch,
      column: Int,
      keep: Vector[Int],
      outer: Boolean,
      from: Int,
      until: Int,
  ): ColumnBatch =
    val source = nested(batch.columns(column))
    def count(row: Int): Int =
      if source.isValid(row) then source.offsets(row + 1) - source.offsets(row) else 0
    var total = 0
    var row = from
    while row < until do
      val held = count(row)
      total = Math.addExact(total, if held == 0 && outer then 1 else held)
      row += 1
    val rows = new Array[Int](total)
    val elements = new Array[Int](total)
    var next = 0
    row = from
    while row < until do
      val held = count(row)
      if held == 0 && outer then
        rows(next) = row
        elements(next) = -1
        next += 1
      else
        val first = source.offsets(row)
        var at = 0
        while at < held do
          rows(next) = row
          elements(next) = first + at
          next += 1
          at += 1
      row += 1
    val kept = keep.map(at => ColumnBatches.gather(batch.columns(at), rows, total, total))
    val columns = kept :+ pick(source.children(0), elements)
    new ColumnBatch(columns.map(_.logicalType), columns, total)

  /**
   * Calls `found` for each element of the first child that equals the row's `wanted`, in order.
   * The wanted value is repeated beside each element, so that the kernel of `=` compares them.
   */
  private def equalTo(source: NestedColumn, wanted: Column, length: Int)(
      found: (Int, Int) => Unit,
  ): Unit =
    val from = source.offsets(0)
    val count = source.offsets(length) - from
    if count > 0 then
      val rowOf = new Array[Int](count)
      var row = 0
      while row < length do
        java.util.Arrays.fill(
          rowOf,
          source.offsets(row) - from,
          source.offsets(row + 1) - from,
          row,
        )
        row += 1
      val whole = from == 0 && source.children(0).length == count
      val held =
        if whole then source.children(0)
        else ColumnBatches.childSlice(source.children(0), from, count)
      val sides = Vector(held, ColumnBatches.gather(wanted, rowOf, count, count))
      val fields = Vector(
        ColumnField("held", WideExpr.kindOf(held)),
        ColumnField("wanted", WideExpr.kindOf(wanted)),
      )
      val batch = new ColumnBatch(sides.map(_.logicalType), sides, count)
      val (_, compared) =
        WideExpr.append(batch, fields, ColumnExpr.Compare(CompareOp.Eq, 0, 1), "same")
      compared.columns(2) match
        case same: BoolColumn =>
          var at = 0
          while at < count do
            if same.isValid(at) && same.values(at) != 0 then found(rowOf(at), from + at)
            at += 1
        case other => throw new IllegalStateException(s"a comparison gave $other")

  /** Rows `rows` of `child`, where -1 is a null. */
  private def pick(child: Column, rows: Array[Int]): Column =
    val present = rows.filter(_ >= 0)
    val taken = ColumnBatches.gather(child, present, present.length, present.length)
    if present.length == rows.length then taken
    else
      // One null row after the taken ones stands for every row without a value.
      val none = new AbsentColumns(1).ofKind(WideExpr.kindOf(child), 1)
      val padded = ColumnBatches.childConcat(Vector(taken, none), present.length + 1)
      val places = new Array[Int](rows.length)
      var next = 0
      var row = 0
      while row < rows.length do
        if rows(row) >= 0 then
          places(row) = next
          next += 1
        else places(row) = present.length
        row += 1
      ColumnBatches.gather(padded, places, rows.length, rows.length)

  private def nested(column: Column): NestedColumn = column match
    case held: NestedColumn => held
    case other => throw new IllegalArgumentException(s"$other is not a struct, list or map")
