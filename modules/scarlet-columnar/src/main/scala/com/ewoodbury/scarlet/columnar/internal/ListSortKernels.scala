package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.ColumnKind

/**
 * The list sort and distinct functions: `list_sort`, `list_reverse_sort`, `list_distinct`,
 * `list_unique`, and `list_grade_up`.
 *
 * Every kernel works on offsets and child columns in batch loops. A row's segment is sorted by a
 * stable merge sort over child indexes, so ties keep their input order and no `Cell` is built per
 * row. Null elements sort first or last in either direction, as the caller asks. Elements of
 * nested kinds are refused by the binder, so the comparator only sees scalar columns.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.SeqApply"))
private[scarlet] object ListSortKernels:

  def sort(
      kind: ColumnKind.List,
      input: Column,
      descending: Boolean,
      nullsFirst: Boolean,
      length: Int,
  ): Column =
    val source = nested(input)
    val child = source.children(0)
    var index = Vector.empty[Int]
    val offsets = new Array[Int](length + 1)
    val present = new Array[Boolean](length)
    var row = 0
    while row < length do
      present(row) = source.isValid(row)
      if present(row) then
        val from = source.offsets(row)
        val until = source.offsets(row + 1)
        if until > from then
          val segment = Array.tabulate(until - from)(at => from + at)
          stableSort(child, segment, descending, nullsFirst)
          var slot = 0
          while slot < segment.length do
            index = index :+ segment(slot)
            slot += 1
      offsets(row + 1) = index.size
      row += 1
    build(kind, offsets, child, index, present, length)

  /** The distinct non-null elements, in reverse first-occurrence order, as DuckDB gives them. */
  def distinct(kind: ColumnKind.List, input: Column, length: Int): Column =
    val source = nested(input)
    val child = source.children(0)
    var index = Vector.empty[Int]
    val offsets = new Array[Int](length + 1)
    val present = new Array[Boolean](length)
    var row = 0
    while row < length do
      present(row) = source.isValid(row)
      if present(row) then
        var kept = Vector.empty[Int]
        var slot = source.offsets(row)
        while slot < source.offsets(row + 1) do
          if child.isValid(slot) && !kept.exists(other => compare(child, slot, other) == 0) then
            kept = kept :+ slot
          slot += 1
        var back = kept.size - 1
        while back >= 0 do
          index = index :+ kept(back)
          back -= 1
      offsets(row + 1) = index.size
      row += 1
    build(kind, offsets, child, index, present, length)

  def unique(input: Column, length: Int): Column =
    val source = nested(input)
    val child = source.children(0)
    val counts = new Array[Long](length)
    val present = new Array[Boolean](length)
    var row = 0
    while row < length do
      present(row) = source.isValid(row)
      if present(row) then
        var kept = Vector.empty[Int]
        var slot = source.offsets(row)
        while slot < source.offsets(row + 1) do
          if child.isValid(slot) && !kept.exists(other => compare(child, slot, other) == 0) then
            kept = kept :+ slot
          slot += 1
        counts(row) = kept.size.toLong
      row += 1
    Int64Column.of(counts, Validity.pack(length, present), length)

  def gradeUp(input: Column, length: Int): Column =
    val source = nested(input)
    val child = source.children(0)
    var ranks = Vector.empty[Long]
    val offsets = new Array[Int](length + 1)
    val present = new Array[Boolean](length)
    var row = 0
    while row < length do
      present(row) = source.isValid(row)
      if present(row) then
        val from = source.offsets(row)
        val until = source.offsets(row + 1)
        if until > from then
          val segment = Array.tabulate(until - from)(at => from + at)
          stableSort(child, segment, descending = false, nullsFirst = false)
          val bySlot = new Array[Int](until - from)
          var slot = 0
          while slot < segment.length do
            bySlot(segment(slot) - from) = slot + 1
            slot += 1
          var at = from
          while at < until do
            ranks = ranks :+ bySlot(at - from).toLong
            at += 1
      offsets(row + 1) = ranks.size
      row += 1
    val childColumn =
      if ranks.isEmpty then AbsentColumns.atLeast(0).ofKind(ColumnKind.Int64, 0)
      else Int64Column.of(ranks.toArray, Validity.allValid(ranks.size), ranks.size)
    NestedColumn.repeated(
      ColumnKind.List(ColumnKind.Int64),
      offsets,
      Vector(childColumn),
      Validity.pack(length, present),
      length,
    )

  /** A stable merge sort of child indexes, by value with nulls placed as asked. */
  private def stableSort(
      child: Column,
      segment: Array[Int],
      descending: Boolean,
      nullsFirst: Boolean,
  ): Unit =
    if segment.length > 1 then
      val scratch = new Array[Int](segment.length)
      mergeSort(child, segment, scratch, 0, segment.length, descending, nullsFirst)

  private def mergeSort(
      child: Column,
      segment: Array[Int],
      scratch: Array[Int],
      from: Int,
      until: Int,
      descending: Boolean,
      nullsFirst: Boolean,
  ): Unit =
    if until - from > 1 then
      val mid = (from + until) >>> 1
      mergeSort(child, segment, scratch, from, mid, descending, nullsFirst)
      mergeSort(child, segment, scratch, mid, until, descending, nullsFirst)
      var left = from
      var right = mid
      var at = from
      while left < mid || right < until do
        if right >= until || left < mid && !after(
            child,
            segment(left),
            segment(right),
            descending,
            nullsFirst,
          )
        then
          scratch(at) = segment(left)
          left += 1
        else
          scratch(at) = segment(right)
          right += 1
        at += 1
      var slot = from
      while slot < until do
        segment(slot) = scratch(slot)
        slot += 1

  /** Whether `left` sorts after `right`. Equal values keep input order (the merge takes left). */
  private def after(
      child: Column,
      left: Int,
      right: Int,
      descending: Boolean,
      nullsFirst: Boolean,
  ): Boolean =
    val leftValid = child.isValid(left)
    val rightValid = child.isValid(right)
    if !leftValid || !rightValid then
      if leftValid == rightValid then false
      else if !leftValid then !nullsFirst
      else nullsFirst
    else
      val found = compare(child, left, right)
      if descending then found < 0 else found > 0

  /** The value order of two present child slots. */
  private def compare(child: Column, left: Int, right: Int): Int = child match
    case values: Int32Column => values.values(left).compareTo(values.values(right))
    case values: Int64Column => java.lang.Long.compare(values.values(left), values.values(right))
    case values: Float32Column =>
      java.lang.Float.compare(values.values(left), values.values(right))
    case values: Float64Column =>
      java.lang.Double.compare(values.values(left), values.values(right))
    case values: BoolColumn => values.values(left).compareTo(values.values(right))
    case texts: DictUtf8Column => texts.texts.compare(texts.codes(left), texts.codes(right))
    case values: DateColumn => values.values(left).compareTo(values.values(right))
    case values: TimestampColumn =>
      java.lang.Long.compare(values.values(left), values.values(right))
    case values: TimeColumn => java.lang.Long.compare(values.values(left), values.values(right))
    case values: DecimalColumn => values.bigAt(left).compareTo(values.bigAt(right))
    case bytes: BinaryColumn => binaryCompare(bytes, left, right)
    case uuids: UuidColumn =>
      val msb = java.lang.Long.compareUnsigned(uuids.msbs(left), uuids.msbs(right))
      if msb != 0 then msb
      else java.lang.Long.compareUnsigned(uuids.lssbs(left), uuids.lssbs(right))
    case other => throw new IllegalArgumentException(s"$other is not sortable")

  private def binaryCompare(column: BinaryColumn, left: Int, right: Int): Int =
    var a = column.offsets(left)
    var b = column.offsets(right)
    val aEnd = column.offsets(left + 1)
    val bEnd = column.offsets(right + 1)
    while a < aEnd && b < bEnd do
      val found = java.lang.Byte.compareUnsigned(column.bytes(a), column.bytes(b))
      if found != 0 then return found
      a += 1
      b += 1
    java.lang.Integer.compare(aEnd - a, bEnd - b)

  private def nested(column: Column): NestedColumn = column match
    case held: NestedColumn => held
    case other => throw new IllegalArgumentException(s"$other is not a list")

  private def build(
      kind: ColumnKind.List,
      offsets: Array[Int],
      child: Column,
      index: Vector[Int],
      present: Array[Boolean],
      length: Int,
  ): Column =
    val gathered =
      if index.isEmpty then AbsentColumns.atLeast(0).ofKind(kind.element, 0)
      else ColumnBatches.gather(child, index.toArray, index.size, index.size)
    NestedColumn.repeated(kind, offsets, Vector(gathered), Validity.pack(length, present), length)
