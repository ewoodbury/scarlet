package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.ColumnField
import com.ewoodbury.scarlet.core.internal.{ColumnExpr, CompareOp}

/**
 * The search functions over list columns: `list_position`, `list_has_any`, `list_has_all`, and
 * `list_intersect`.
 *
 * Every comparison runs once over a gathered batch of element pairs, so the kernels work on
 * offsets and child columns in batch loops. A null element never equals anything; a null needle in
 * `list_position` matches the first null element, and null elements in the second list of
 * `list_has_all` are satisfied by nothing to check.
 */
@SuppressWarnings(Array("org.wartremover.warts.SeqApply", "org.wartremover.warts.Var"))
private[scarlet] object ListSearch:

  /** The first place, counting from 1, of an element equal to `value`; null when there is none. */
  def position(list: Column, value: Column, length: Int): Column =
    val source = nested(list)
    val child = source.children(0)
    val out = new Array[Int](length)
    val present = new Array[Boolean](length)
    var row = 0
    while row < length do
      if source.isValid(row) then
        val from = source.offsets(row)
        val until = source.offsets(row + 1)
        if !value.isValid(row) then
          var at = from
          while at < until && present(row) == false do
            if !child.isValid(at) then
              out(row) = at - from + 1
              present(row) = true
            at += 1
        else if until > from then
          val slots = new Array[Int](until - from)
          var at = from
          while at < until do
            slots(at - from) = at
            at += 1
          val same = equal(child, slots, value, Array.fill(slots.length)(row))
          var place = 0
          while place < same.length && present(row) == false do
            if same(place) then
              out(row) = place + 1
              present(row) = true
            place += 1
      row += 1
    Int32Column.of(out, Validity.pack(length, present), length)

  /** Whether some element of the first list equals some element of the second. */
  def hasAny(left: Column, right: Column, length: Int): Column =
    val leftSource = nested(left)
    val rightSource = nested(right)
    val found = cross(leftSource, rightSource, length) match
      case (_, _, rowOf, same) =>
        val out = new Array[Boolean](length)
        var slot = 0
        while slot < same.length do
          if same(slot) then out(rowOf(slot)) = true
          slot += 1
        out
    BoolColumn.of(
      found.map(value => if value then 1.toByte else 0.toByte),
      Validity.pack(length, row => leftSource.isValid(row) && rightSource.isValid(row)),
      length,
    )

  /** Whether every element of the second list is an element of the first. */
  def hasAll(left: Column, right: Column, length: Int): Column =
    val leftSource = nested(left)
    val rightSource = nested(right)
    val (_, rightIdx, _, same) = cross(leftSource, rightSource, length)
    val seen = new Array[Boolean](rightSource.children(0).length)
    var slot = 0
    while slot < same.length do
      if same(slot) then seen(rightIdx(slot)) = true
      slot += 1
    val rightChild = rightSource.children(0)
    val out = new Array[Byte](length)
    val present = new Array[Boolean](length)
    var row = 0
    while row < length do
      present(row) = leftSource.isValid(row) && rightSource.isValid(row)
      if present(row) then
        var ok = true
        var at = rightSource.offsets(row)
        while at < rightSource.offsets(row + 1) && ok do
          if rightChild.isValid(at) && !seen(at) then ok = false
          at += 1
        out(row) = if ok then 1.toByte else 0.toByte
      row += 1
    BoolColumn.of(out, Validity.pack(length, present), length)

  /** The distinct elements of the first list that are also in the second, in first-list order. */
  def intersect(left: Column, right: Column, length: Int): Column =
    val leftSource = nested(left)
    val rightSource = nested(right)
    val child = leftSource.children(0)
    var kept = Vector.empty[Int]
    val offsets = new Array[Int](length + 1)
    var row = 0
    while row < length do
      if leftSource.isValid(row) then
        val from = leftSource.offsets(row)
        val until = leftSource.offsets(row + 1)
        if rightSource.isValid(row) && until > from &&
          rightSource.offsets(row + 1) > rightSource.offsets(row)
        then
          val pairs =
            (from until until).flatMap(a =>
              rightSource.offsets(row) until rightSource.offsets(row + 1) map (b => (a, b)),
            )
          val leftIdx = pairs.map(_._1).toArray
          val rightIdx = pairs.map(_._2).toArray
          val same = equal(child, leftIdx, rightSource.children(0), rightIdx)
          val inBoth = new Array[Boolean](until - from)
          var slot = 0
          while slot < pairs.size do
            if same(slot) then inBoth(pairs(slot)._1 - from) = true
            slot += 1
          var keptHere = Vector.empty[Int]
          var place2 = 0
          while place2 < until - from do
            val candidate = from + place2
            if inBoth(place2) && child.isValid(candidate) &&
              !keptHere.exists(other => equal(child, Array(candidate), child, Array(other))(0))
            then keptHere = keptHere :+ candidate
            place2 += 1
          kept = kept ++ keptHere
      offsets(row + 1) = kept.size
      row += 1
    val gathered =
      if kept.isEmpty then AbsentColumns.atLeast(0).ofKind(WideExpr.kindOf(child), 0)
      else ColumnBatches.gather(child, kept.toArray, kept.size, kept.size)
    leftSource.kind match
      case kind: com.ewoodbury.scarlet.core.ColumnKind.List =>
        NestedColumn.repeated(kind, offsets, Vector(gathered), leftSource.validity, length)
      case other => throw new IllegalArgumentException(s"$other is not a list")

  /** Every element pair of a row, with the row. */
  private def cross(
      left: NestedColumn,
      right: NestedColumn,
      length: Int,
  ): (Array[Int], Array[Int], Array[Int], Array[Boolean]) =
    var total = 0
    var row = 0
    while row < length do
      if left.isValid(row) && right.isValid(row) then
        total +=
          (left.offsets(row + 1) - left.offsets(row)) * (right.offsets(row + 1) - right.offsets(
            row,
          ))
      row += 1
    val leftIdx = new Array[Int](total)
    val rightIdx = new Array[Int](total)
    val rowOf = new Array[Int](total)
    var slot = 0
    row = 0
    while row < length do
      var a = left.offsets(row)
      while a < left.offsets(row + 1) do
        var b = right.offsets(row)
        while b < right.offsets(row + 1) do
          leftIdx(slot) = a
          rightIdx(slot) = b
          rowOf(slot) = row
          slot += 1
          b += 1
        a += 1
      row += 1
    val same = equal(left.children(0), leftIdx, right.children(0), rightIdx)
    (leftIdx, rightIdx, rowOf, same)

  /** Whether each pair of gathered elements is equal, by one batch comparison. */
  private def equal(
      left: Column,
      leftIdx: Array[Int],
      right: Column,
      rightIdx: Array[Int],
  ): Array[Boolean] =
    if leftIdx.isEmpty then Array.emptyBooleanArray
    else
      val fields = Vector(
        ColumnField("left", WideExpr.kindOf(left)),
        ColumnField("right", WideExpr.kindOf(right)),
      )
      val batch = new ColumnBatch(
        Vector(left.logicalType, right.logicalType),
        Vector(
          ColumnBatches.gather(left, leftIdx, leftIdx.length, leftIdx.length),
          ColumnBatches.gather(right, rightIdx, rightIdx.length, rightIdx.length),
        ),
        leftIdx.length,
      )
      val (_, compared) =
        WideExpr.append(batch, fields, ColumnExpr.Compare(CompareOp.Eq, 0, 1), "same")
      compared.columns(2) match
        case same: BoolColumn =>
          Array.tabulate(same.length)(at => same.isValid(at) && same.values(at) != 0)
        case other => throw new IllegalStateException(s"a comparison gave $other")

  private def nested(column: Column): NestedColumn = column match
    case held: NestedColumn => held
    case other => throw new IllegalArgumentException(s"$other is not a list")
