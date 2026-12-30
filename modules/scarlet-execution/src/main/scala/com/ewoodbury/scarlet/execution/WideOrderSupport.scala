package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.BinaryKey
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{DecimalRules, Partition, ScarletFailure, TextRule}

/**
 * Numbered-row sort helpers used by [[WideOrderSpill]].
 */
@SuppressWarnings(Array("org.wartremover.warts.Any", "org.wartremover.warts.AsInstanceOf"))
private[execution] object WideOrderSupport:

  private[execution] def compareRows(
      left: Row,
      right: Row,
      keys: Vector[(Int, Boolean)],
      fields: Vector[ColumnField],
  ): Int =
    keys.foldLeft(0) { (state, key) =>
      if state != 0 then state
      else
        val (ordinal, descending) = key
        keyOrder(left, right, ordinal, descending, kindAt(fields, ordinal))
    }

  private[execution] def packed(
      rows: Vector[Row],
      fields: Vector[ColumnField],
  ): Seq[Partition[Row]] =
    WidePack.columnsOf(rows, fields)

  private[execution] def packed(
      rows: Iterator[Row],
      fields: Vector[ColumnField],
  ): Seq[Partition[Row]] =
    if fields.nonEmpty && WidePack.unique(fields) then
      val columns = WidePack.toColumns(rows, fields)
      if columns.length == 0 then WidePack.empty(fields) else Seq(Partition(columns))
    else packed(rows.toVector, fields)

  private[execution] def sortRows(
      rows: Vector[Row],
      keys: Vector[(Int, Boolean)],
      fields: Vector[ColumnField],
  ): Vector[Row] =
    checkWorkingSet(rows.size)
    keys match
      case Vector((ordinal, descending)) =>
        orderedKind(rows, ordinal, descending, kindAt(fields, ordinal))
      case Vector((ordinal, descending), (second, secondDescending)) =>
        val kind = kindAt(fields, ordinal)
        val secondKind = kindAt(fields, second)
        orderedPair(rows, ordinal, descending, kind, second, secondDescending, secondKind)
      case other if other.size > 2 =>
        val kinds = other.map((ordinal, _) => kindAt(fields, ordinal))
        orderedKeys(rows, other, kinds)
      case other =>
        throw ScarletFailure.unsupported(s"sort of ${other.size} keys is not supported")

  /**
   * Refuses a sorted working set that exceeds `memoryLimitBytes`. Each helper copies the rows once
   * with `zipWithIndex` and again into the sorted result, so the estimate prices two copies at 32
   * bytes a row. The query's `MemoryAccount` is not visible on every thread that sorts (the spill
   * fallback runs on worker threads that carry only the options), so the bound is enforced against
   * [[QueryOptions.current]] here, not shared with the query account. An empty input estimates
   * zero and succeeds under any limit. No limit keeps today's behavior.
   */
  private def checkWorkingSet(records: Int): Unit =
    MemoryLimitCheck.check(records.toLong * 32L * 2L)

  private def orderedKind(
      rows: Vector[Row],
      ordinal: Int,
      descending: Boolean,
      kind: ColumnKind,
  ): Vector[Row] = kind match
    case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Date | ColumnKind.Timestamp |
        ColumnKind.Time =>
      ordered(rows, ordinal, descending)
    case ColumnKind.Utf8 => orderedText(rows, ordinal, descending)
    case ColumnKind.Bool => orderedBool(rows, ordinal, descending)
    case ColumnKind.Float64 => orderedDouble(rows, ordinal, descending)
    case ColumnKind.Decimal(_, _) => orderedDecimal(rows, ordinal, descending)
    case ColumnKind.Binary => orderedBinary(rows, ordinal, descending)
    case ColumnKind.Uuid => orderedUuid(rows, ordinal, descending)
    case other => throw new IllegalArgumentException(s"sort column $ordinal is $other")

  private def ordered(
      rows: Vector[Row],
      ordinal: Int,
      descending: Boolean,
  ): Vector[Row] =
    val values = if descending then Ordering.Long.reverse else Ordering.Long
    val ordering = Ordering.Tuple3(using Ordering.Boolean, values, Ordering.Int)
    rows.zipWithIndex
      .sortBy((row, index) => (absent(row, ordinal), keyOf(row, ordinal), index))(using ordering)
      .map((row, _) => row)

  private val doubleAscending: Ordering[Double] =
    Ordering.fromLessThan((left, right) => java.lang.Double.compare(left, right) < 0)

  private val doubleDescending: Ordering[Double] =
    Ordering.fromLessThan((left, right) => java.lang.Double.compare(right, left) < 0)

  private def orderedBool(
      rows: Vector[Row],
      ordinal: Int,
      descending: Boolean,
  ): Vector[Row] =
    val values = if descending then Ordering.Boolean.reverse else Ordering.Boolean
    val ordering = Ordering.Tuple3(using Ordering.Boolean, values, Ordering.Int)
    rows.zipWithIndex
      .sortBy((row, index) => (absent(row, ordinal), boolKey(row, ordinal), index))(using
        ordering,
      )
      .map((row, _) => row)

  private def orderedDouble(
      rows: Vector[Row],
      ordinal: Int,
      descending: Boolean,
  ): Vector[Row] =
    val values = if descending then doubleDescending else doubleAscending
    val ordering = Ordering.Tuple3(using Ordering.Boolean, values, Ordering.Int)
    rows.zipWithIndex
      .sortBy((row, index) => (absent(row, ordinal), doubleKey(row, ordinal), index))(using
        ordering,
      )
      .map((row, _) => row)

  private val textAscending: Ordering[String] =
    Ordering.fromLessThan((left, right) => TextRule.compare(left, right) < 0)

  private val textDescending: Ordering[String] =
    Ordering.fromLessThan((left, right) => TextRule.compare(right, left) < 0)

  private def orderedText(
      rows: Vector[Row],
      ordinal: Int,
      descending: Boolean,
  ): Vector[Row] =
    val values = if descending then textDescending else textAscending
    val ordering = Ordering.Tuple3(using Ordering.Boolean, values, Ordering.Int)
    rows.zipWithIndex
      .sortBy((row, index) => (absent(row, ordinal), textKey(row, ordinal), index))(using ordering)
      .map((row, _) => row)

  private def orderedBinary(
      rows: Vector[Row],
      ordinal: Int,
      descending: Boolean,
  ): Vector[Row] =
    rows.zipWithIndex
      .sortWith { case ((left, leftAt), (right, rightAt)) =>
        val rank = absentRank(left, right, ordinal)
        if rank != 0 then rank < 0
        else
          val compared =
            BinaryKey.compareBytes(binaryKey(left, ordinal), binaryKey(right, ordinal))
          val directed = if descending then -compared else compared
          if directed != 0 then directed < 0 else leftAt < rightAt
      }
      .map((row, _) => row)

  private def orderedUuid(
      rows: Vector[Row],
      ordinal: Int,
      descending: Boolean,
  ): Vector[Row] =
    rows.zipWithIndex
      .sortWith { case ((left, leftAt), (right, rightAt)) =>
        val rank = absentRank(left, right, ordinal)
        if rank != 0 then rank < 0
        else
          val (leftMsb, leftLsb) = uuidKey(left, ordinal)
          val (rightMsb, rightLsb) = uuidKey(right, ordinal)
          val compared = BinaryKey.compareUuid(leftMsb, leftLsb, rightMsb, rightLsb)
          val directed = if descending then -compared else compared
          if directed != 0 then directed < 0 else leftAt < rightAt
      }
      .map((row, _) => row)

  private def orderedPair(
      rows: Vector[Row],
      ordinal: Int,
      descending: Boolean,
      kind: ColumnKind,
      second: Int,
      secondDescending: Boolean,
      secondKind: ColumnKind,
  ): Vector[Row] =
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
      rows: Vector[Row],
      keys: Vector[(Int, Boolean)],
      kinds: Vector[ColumnKind],
  ): Vector[Row] =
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
      left: Row,
      right: Row,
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
      left: Row,
      right: Row,
      ordinal: Int,
      descending: Boolean,
      kind: ColumnKind,
  ): Int =
    val rank = absentRank(left, right, ordinal)
    if rank != 0 then rank
    else
      val compared = kind match
        case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Date | ColumnKind.Timestamp |
            ColumnKind.Time =>
          java.lang.Long.compare(keyOf(left, ordinal), keyOf(right, ordinal))
        case ColumnKind.Bool =>
          java.lang.Boolean.compare(boolKey(left, ordinal), boolKey(right, ordinal))
        case ColumnKind.Utf8 =>
          TextRule.compare(textKey(left, ordinal), textKey(right, ordinal))
        case ColumnKind.Float64 =>
          java.lang.Double.compare(doubleKey(left, ordinal), doubleKey(right, ordinal))
        case ColumnKind.Decimal(_, _) =>
          val leftKey = decimalKey(left, ordinal)
          val rightKey = decimalKey(right, ordinal)
          DecimalRules.compare(leftKey._1, leftKey._2, rightKey._1, rightKey._2)
        case ColumnKind.Binary =>
          BinaryKey.compareBytes(binaryKey(left, ordinal), binaryKey(right, ordinal))
        case ColumnKind.Uuid =>
          val (leftMsb, leftLsb) = uuidKey(left, ordinal)
          val (rightMsb, rightLsb) = uuidKey(right, ordinal)
          BinaryKey.compareUuid(leftMsb, leftLsb, rightMsb, rightLsb)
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
      rows: Vector[Row],
      ordinal: Int,
      descending: Boolean,
  ): Vector[Row] =
    val values = if descending then decimalDescending else decimalAscending
    val ordering = Ordering.Tuple3(using Ordering.Boolean, values, Ordering.Int)
    rows.zipWithIndex
      .sortBy((row, index) => (absent(row, ordinal), decimalKey(row, ordinal), index))(using
        ordering,
      )
      .map((row, _) => row)

  /** True when this cell is null. A missing ordinal is not a null key. */
  private def absent(row: Row, ordinal: Int): Boolean = row.cells.lift(ordinal) match
    case Some(Cell.Null) => true
    case Some(_) => false
    case None =>
      throw new IllegalArgumentException(s"column $ordinal outside width ${row.cells.size}")

  /** A null sorts after a present value in both directions. Two nulls tie. */
  private def absentRank(left: Row, right: Row, ordinal: Int): Int =
    val leftAbsent = absent(left, ordinal)
    val rightAbsent = absent(right, ordinal)
    if leftAbsent == rightAbsent then 0
    else if leftAbsent then 1
    else -1

  private def boolKey(row: Row, ordinal: Int): Boolean = row.cells.lift(ordinal) match
    case Some(Cell.Bool(value)) => value
    case Some(Cell.Null) => false
    case Some(other) =>
      throw new IllegalArgumentException(s"sort cell is $other")
    case None =>
      throw new IllegalArgumentException(s"column $ordinal outside width ${row.cells.size}")

  private def decimalKey(row: Row, ordinal: Int): (Long, Int) = row.cells.lift(ordinal) match
    case Some(Cell.Decimal(_, scale, value)) => (value, scale)
    case Some(Cell.Null) => (0L, 0)
    case Some(other) =>
      throw new IllegalArgumentException(s"sort cell is $other")
    case None =>
      throw new IllegalArgumentException(s"column $ordinal outside width ${row.cells.size}")

  private def doubleKey(row: Row, ordinal: Int): Double = row.cells.lift(ordinal) match
    case Some(Cell.Float64(value)) => value
    case Some(Cell.Null) => 0.0
    case Some(other) =>
      throw new IllegalArgumentException(s"sort cell is $other")
    case None =>
      throw new IllegalArgumentException(s"column $ordinal outside width ${row.cells.size}")

  private def binaryKey(row: Row, ordinal: Int): BinaryBytes = row.cells.lift(ordinal) match
    case Some(Cell.Binary(value)) => value
    case Some(Cell.Null) => BinaryBytes.empty
    case Some(other) =>
      throw new IllegalArgumentException(s"sort cell is $other")
    case None =>
      throw new IllegalArgumentException(s"column $ordinal outside width ${row.cells.size}")

  private def uuidKey(row: Row, ordinal: Int): (Long, Long) = row.cells.lift(ordinal) match
    case Some(Cell.Uuid(msb, lsb)) => (msb, lsb)
    case Some(Cell.Null) => (0L, 0L)
    case Some(other) =>
      throw new IllegalArgumentException(s"sort cell is $other")
    case None =>
      throw new IllegalArgumentException(s"column $ordinal outside width ${row.cells.size}")

  private def textKey(row: Row, ordinal: Int): String = row.cells.lift(ordinal) match
    case Some(Cell.Utf8(value)) => value
    case Some(Cell.Null) => ""
    case Some(other) =>
      throw new IllegalArgumentException(s"sort cell is $other")
    case None =>
      throw new IllegalArgumentException(s"column $ordinal outside width ${row.cells.size}")

  private def keyOf(row: Row, ordinal: Int): Long =
    row.cells.lift(ordinal) match
      case Some(Cell.Int32(value)) => value.toLong
      case Some(Cell.Int64(value)) => value
      case Some(Cell.Date(days)) => days.toLong
      case Some(Cell.Timestamp(micros)) => micros
      case Some(Cell.Time(micros)) => micros
      case Some(Cell.Null) => 0L
      case Some(other) =>
        throw new IllegalArgumentException(s"sort cell is $other")
      case None =>
        throw new IllegalArgumentException(s"column $ordinal outside width ${row.cells.size}")
