package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.*

/**
 * In-memory sort and limit of wide rows. This is the row fold for
 * [[com.ewoodbury.scarlet.columnar.WideOrder]].
 *
 * A null orders after every present value, in both directions, and stays null. A descending key
 * flips present values and still puts nulls last. A null does not order as zero or as empty. The
 * last key keeps input order, and a descending key does not reverse that order. A second key may
 * descend. Three or more keys compare in order and keep that same tie. String order is
 * [[TextRule.compare]]. Each result is one partition.
 */
private[execution] object WideOrderRows:

  def sort(op: Plan.WideSortOp): Seq[Partition[WideRow]] =
    val parts = ExecutionService.get.executePartitions(op.source)
    val rows = parts.flatMap(_.data).toVector
    val fields = schema(op.source, rows)
    sortRows(rows, op.keys, fields)

  private[execution] def sortRows(
      rows: Vector[WideRow],
      keys: Vector[(Int, Boolean)],
      fields: Vector[ColumnField],
  ): Seq[Partition[WideRow]] =
    keys match
      case Vector((ordinal, descending)) =>
        Seq(Partition(orderedKind(rows, ordinal, descending, kindAt(fields, ordinal))))
      case Vector((ordinal, descending), (second, secondDescending)) =>
        val kind = kindAt(fields, ordinal)
        val secondKind = kindAt(fields, second)
        Seq(
          Partition(
            orderedPair(rows, ordinal, descending, kind, second, secondDescending, secondKind),
          ),
        )
      case other if other.size > 2 =>
        val kinds = other.map((ordinal, _) => kindAt(fields, ordinal))
        Seq(Partition(orderedKeys(rows, other, kinds)))
      case other =>
        throw new IllegalArgumentException(s"sort of ${other.size} keys is not supported")

  def limit(op: Plan.WideLimitOp): Seq[Partition[WideRow]] =
    val parts = ExecutionService.get.executePartitions(op.source)
    val rows = parts.iterator.flatMap(_.data.iterator).toVector
    limitRows(rows, op.count, op.skip)

  private[execution] def limitRows(
      rows: Vector[WideRow],
      count: Int,
      skip: Int,
  ): Seq[Partition[WideRow]] =
    require(count >= 0, "limit must not be negative")
    require(skip >= 0, "offset must not be negative")
    Seq(Partition(rows.iterator.drop(skip).take(count).toVector))

  private def orderedKind(
      rows: Vector[WideRow],
      ordinal: Int,
      descending: Boolean,
      kind: ColumnKind,
  ): Vector[WideRow] = kind match
    case ColumnKind.Int32 | ColumnKind.Int64 => ordered(rows, ordinal, descending)
    case ColumnKind.Utf8 => orderedText(rows, ordinal, descending)
    case ColumnKind.Float64 => orderedDouble(rows, ordinal, descending)
    case ColumnKind.Decimal(_, _) => orderedDecimal(rows, ordinal, descending)
    case other => throw new IllegalArgumentException(s"sort column $ordinal is $other")

  private def ordered(
      rows: Vector[WideRow],
      ordinal: Int,
      descending: Boolean,
  ): Vector[WideRow] =
    val values = if descending then Ordering.Long.reverse else Ordering.Long
    val ordering = Ordering.Tuple3(Ordering.Boolean, values, Ordering.Int)
    rows.zipWithIndex
      .sortBy((row, index) => (absent(row, ordinal), keyOf(row, ordinal), index))(ordering)
      .map((row, _) => row)

  private val doubleAscending: Ordering[Double] =
    Ordering.fromLessThan((left, right) => java.lang.Double.compare(left, right) < 0)

  private val doubleDescending: Ordering[Double] =
    Ordering.fromLessThan((left, right) => java.lang.Double.compare(right, left) < 0)

  private def orderedDouble(
      rows: Vector[WideRow],
      ordinal: Int,
      descending: Boolean,
  ): Vector[WideRow] =
    val values = if descending then doubleDescending else doubleAscending
    val ordering = Ordering.Tuple3(Ordering.Boolean, values, Ordering.Int)
    rows.zipWithIndex
      .sortBy((row, index) => (absent(row, ordinal), doubleKey(row, ordinal), index))(ordering)
      .map((row, _) => row)

  private val textAscending: Ordering[String] =
    Ordering.fromLessThan((left, right) => TextRule.compare(left, right) < 0)

  private val textDescending: Ordering[String] =
    Ordering.fromLessThan((left, right) => TextRule.compare(right, left) < 0)

  private def orderedText(
      rows: Vector[WideRow],
      ordinal: Int,
      descending: Boolean,
  ): Vector[WideRow] =
    val values = if descending then textDescending else textAscending
    val ordering = Ordering.Tuple3(Ordering.Boolean, values, Ordering.Int)
    rows.zipWithIndex
      .sortBy((row, index) => (absent(row, ordinal), textKey(row, ordinal), index))(ordering)
      .map((row, _) => row)

  private def orderedPair(
      rows: Vector[WideRow],
      ordinal: Int,
      descending: Boolean,
      kind: ColumnKind,
      second: Int,
      secondDescending: Boolean,
      secondKind: ColumnKind,
  ): Vector[WideRow] =
    rows.zipWithIndex
      .sortWith { case ((left, leftAt), (right, rightAt)) =>
        val primary = cellOrder(left, right, ordinal, descending, kind)
        if primary != 0 then primary < 0
        else
          val next = cellOrder(left, right, second, secondDescending, secondKind)
          if next != 0 then next < 0 else leftAt < rightAt
      }
      .map((row, _) => row)

  /** Later keys apply while earlier keys tie. Input order is the last key. */
  private def orderedKeys(
      rows: Vector[WideRow],
      keys: Vector[(Int, Boolean)],
      kinds: Vector[ColumnKind],
  ): Vector[WideRow] =
    rows.zipWithIndex
      .sortWith { case ((left, leftAt), (right, rightAt)) =>
        val compared = keys.zip(kinds).foldLeft(0) { (state, key) =>
          if state != 0 then state
          else
            val ((ordinal, descending), kind) = key
            keyOrder(left, right, ordinal, descending, kind)
        }
        if compared != 0 then compared < 0 else leftAt < rightAt
      }
      .map((row, _) => row)

  private def keyOrder(
      left: WideRow,
      right: WideRow,
      ordinal: Int,
      descending: Boolean,
      kind: ColumnKind,
  ): Int =
    val rank = absentRank(left, right, ordinal)
    if rank != 0 then rank
    else
      kind match
        case ColumnKind.Float64 =>
          val compared =
            java.lang.Double.compare(doubleKey(left, ordinal), doubleKey(right, ordinal))
          if descending then -compared else compared
        case _ => cellOrder(left, right, ordinal, descending, kind)

  private def cellOrder(
      left: WideRow,
      right: WideRow,
      ordinal: Int,
      descending: Boolean,
      kind: ColumnKind,
  ): Int =
    val rank = absentRank(left, right, ordinal)
    if rank != 0 then rank
    else
      val compared = kind match
        case ColumnKind.Int32 | ColumnKind.Int64 =>
          java.lang.Long.compare(keyOf(left, ordinal), keyOf(right, ordinal))
        case ColumnKind.Utf8 =>
          TextRule.compare(textKey(left, ordinal), textKey(right, ordinal))
        case ColumnKind.Float64 =>
          java.lang.Double.compare(doubleKey(left, ordinal), doubleKey(right, ordinal))
        case ColumnKind.Decimal(_, _) =>
          val leftKey = decimalKey(left, ordinal)
          val rightKey = decimalKey(right, ordinal)
          DecimalRules.compare(leftKey._1, leftKey._2, rightKey._1, rightKey._2)
        case other =>
          throw new IllegalArgumentException(s"sort column $ordinal is $other")
      if descending then -compared else compared

  private def kindAt(fields: Vector[ColumnField], ordinal: Int): ColumnKind =
    fields.lift(ordinal).map(_.kind).getOrElse {
      throw new IllegalArgumentException(s"column $ordinal outside width ${fields.size}")
    }

  private val decimalAscending: Ordering[(Long, Int)] =
    Ordering.fromLessThan { (left, right) =>
      DecimalRules.compare(left._1, left._2, right._1, right._2) < 0
    }

  private val decimalDescending: Ordering[(Long, Int)] =
    Ordering.fromLessThan { (left, right) =>
      DecimalRules.compare(right._1, right._2, left._1, left._2) < 0
    }

  private def orderedDecimal(
      rows: Vector[WideRow],
      ordinal: Int,
      descending: Boolean,
  ): Vector[WideRow] =
    val values = if descending then decimalDescending else decimalAscending
    val ordering = Ordering.Tuple3(Ordering.Boolean, values, Ordering.Int)
    rows.zipWithIndex
      .sortBy((row, index) => (absent(row, ordinal), decimalKey(row, ordinal), index))(ordering)
      .map((row, _) => row)

  /** True when this cell is null. A missing ordinal is not a null key. */
  private def absent(row: WideRow, ordinal: Int): Boolean = row.cells.lift(ordinal) match
    case Some(Cell.Null) => true
    case Some(_) => false
    case None =>
      throw new IllegalArgumentException(s"column $ordinal outside width ${row.cells.size}")

  /** A null sorts after a present value in both directions. Two nulls tie. */
  private def absentRank(left: WideRow, right: WideRow, ordinal: Int): Int =
    val leftAbsent = absent(left, ordinal)
    val rightAbsent = absent(right, ordinal)
    if leftAbsent == rightAbsent then 0
    else if leftAbsent then 1
    else -1

  private def decimalKey(row: WideRow, ordinal: Int): (Long, Int) = row.cells.lift(ordinal) match
    case Some(Cell.Decimal(_, scale, value)) => (value, scale)
    case Some(Cell.Null) => (0L, 0)
    case Some(other) =>
      throw new IllegalArgumentException(s"sort cell is $other")
    case None =>
      throw new IllegalArgumentException(s"column $ordinal outside width ${row.cells.size}")

  private def doubleKey(row: WideRow, ordinal: Int): Double = row.cells.lift(ordinal) match
    case Some(Cell.Float64(value)) => value
    case Some(Cell.Null) => 0.0
    case Some(other) =>
      throw new IllegalArgumentException(s"sort cell is $other")
    case None =>
      throw new IllegalArgumentException(s"column $ordinal outside width ${row.cells.size}")

  private def textKey(row: WideRow, ordinal: Int): String = row.cells.lift(ordinal) match
    case Some(Cell.Utf8(value)) => value
    case Some(Cell.Null) => ""
    case Some(other) =>
      throw new IllegalArgumentException(s"sort cell is $other")
    case None =>
      throw new IllegalArgumentException(s"column $ordinal outside width ${row.cells.size}")

  private def keyOf(row: WideRow, ordinal: Int): Long =
    row.cells.lift(ordinal) match
      case Some(Cell.Int32(value)) => value.toLong
      case Some(Cell.Int64(value)) => value
      case Some(Cell.Null) => 0L
      case Some(other) =>
        throw new IllegalArgumentException(s"sort cell is $other")
      case None =>
        throw new IllegalArgumentException(s"column $ordinal outside width ${row.cells.size}")

  private def schema(plan: Plan[WideRow], rows: Vector[WideRow]): Vector[ColumnField] =
    WideFields.known(plan).orElse(rows.headOption.map(_.fields)).getOrElse {
      throw new IllegalArgumentException("wide sort has no schema")
    }
