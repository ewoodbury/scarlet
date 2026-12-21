package com.ewoodbury.scarlet.core

import scala.collection.mutable

/**
 * Group a key list and a measure list in first-seen order.
 *
 * A null key drops the row for other key kinds; a key list with a binary or uuid key keeps one
 * null group. Empty keys are one group, and an empty input still emits it: the count is zero and a
 * sum or extremum that saw nothing is null. A null measure increments count and is skipped by sum,
 * min, and max. A sum that never sees a value is null. Present counts non-null values and is zero
 * when none were present. Distinct skips nulls, counts an empty string, and is zero when every
 * value was null. Int sums widen to long. Long sums wrap. A decimal sum keeps the source scale,
 * skips nulls, is null when nothing was present, and refuses a 19th digit. A decimal min or max
 * keeps the source precision and scale, skips nulls, and is null when nothing was present. Present
 * counts a non-null decimal. A decimal group key or distinct value is the canonical scaled long,
 * so equal values at different scales are one group. A binary or uuid distinct value compares by
 * bytes or both halves. This is the fold for shapes the one-key and two-key kernels do not run.
 */
private[scarlet] object GroupList:

  @SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
  def fold(
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
      rows: Iterable[Vector[Cell]],
  ): Vector[Vector[Cell]] =
    val groups = mutable.LinkedHashMap.empty[Key, Acc]
    if keys.isEmpty then groups.update(Key.empty, new Acc(measures.size))
    rows.foreach { row =>
      keyOf(row, keys, fields) match
        case None => ()
        case Some(key) =>
          val acc = groups.getOrElseUpdate(key, new Acc(measures.size))
          acc.count += 1L
          measures.zipWithIndex.foreach { (measure, index) =>
            note(acc, index, measure, cellAt(row, ordinalOf(measure)), fields)
          }
    }
    groups.iterator.map { (key, acc) =>
      key.display ++ Vector(Cell.Int64(acc.count)) ++ measures.zipWithIndex.map {
        (measure, index) =>
          value(acc, index, measure, fields)
      }
    }.toVector

  private def keyOf(
      row: Vector[Cell],
      keys: Vector[Int],
      fields: Vector[ColumnField],
  ): Option[Key] =
    val keepNull = keys.exists { ordinal =>
      fields.lift(ordinal).exists { field =>
        field.kind == ColumnKind.Binary || field.kind == ColumnKind.Uuid
      }
    }
    val parts = keys.map { ordinal =>
      if !groupKey(fields, ordinal) then
        throw new IllegalArgumentException(s"columns $keys of ${fields.map(_.kind)} do not group")
      cellAt(row, ordinal) match
        case Cell.Null => if keepNull then Some((Cell.Null, Cell.Null)) else None
        case cell @ (Cell.Int32(_) | Cell.Int64(_) | Cell.Utf8(_) | Cell.Date(_) |
            Cell.Timestamp(_) | Cell.Time(_) | Cell.Binary(_) | Cell.Uuid(_, _)) =>
          Some((cell, cell))
        case cell @ Cell.Decimal(_, scale, value) =>
          Some((cell, DecimalRules.keyCell(value, scale)))
        case other =>
          throw new IllegalArgumentException(
            s"group key $other is not int, long, string, decimal, date, timestamp, time, " +
              "binary, or uuid",
          )
    }
    if parts.exists(_.isEmpty) then None
    else
      val pairs = parts.flatten
      Some(Key(pairs.map(_._1), pairs.map(_._2)))

  /**
   * First-seen display cells are the output key. Equality and hash use the canonical identity so
   * equal decimals at different scales are one group.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.Any"))
  private final class Key(val display: Vector[Cell], val identity: Vector[Cell]):
    override def equals(other: Any): Boolean = other match
      case that: Key => identity == that.identity
      case _ => false

    override def hashCode: Int = identity.hashCode

  private object Key:
    val empty: Key = Key(Vector.empty, Vector.empty)

  private def groupKey(fields: Vector[ColumnField], ordinal: Int): Boolean =
    fields.lift(ordinal).exists { field =>
      field.kind match
        case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Utf8 | ColumnKind.Decimal(_, _) |
            ColumnKind.Date | ColumnKind.Timestamp | ColumnKind.Time | ColumnKind.Binary |
            ColumnKind.Uuid =>
          true
        case _ => false
    }

  private def note(
      acc: Acc,
      index: Int,
      measure: Measure,
      cell: Cell,
      fields: Vector[ColumnField],
  ): Unit =
    measure match
      case Measure.Sum(_) => addSum(acc, index, cell)
      case Measure.Min(_) => addMin(acc, index, cell)
      case Measure.Max(_) => addMax(acc, index, cell)
      case Measure.Distinct(_) => addDistinct(acc, index, cell, fields, measure)
      case Measure.Present(_) => addPresent(acc, index, cell, fields, measure)

  private def addSum(acc: Acc, index: Int, cell: Cell): Unit = cell match
    case Cell.Null => ()
    case Cell.Int32(value) => acc.addLong(index, value.toLong)
    case Cell.Int64(value) => acc.addLong(index, value)
    case Cell.Float64(value) => acc.addDouble(index, value)
    case Cell.Float32(value) => acc.addDouble(index, value.toDouble)
    case Cell.Decimal(_, _, value) => acc.addDecimal(index, value)
    case other => throw new IllegalArgumentException(s"measure $other does not aggregate")

  private def addMin(acc: Acc, index: Int, cell: Cell): Unit = cell match
    case Cell.Null => ()
    case Cell.Int32(value) => acc.minInt(index, value)
    case Cell.Int64(value) => acc.minLong(index, value)
    case Cell.Float64(value) => acc.minDouble(index, value)
    case Cell.Float32(value) => acc.minFloat(index, value)
    case Cell.Utf8(value) => acc.minText(index, value)
    case Cell.Decimal(_, _, value) => acc.minLong(index, value)
    case Cell.Date(value) => acc.minInt(index, value)
    case Cell.Timestamp(value) => acc.minLong(index, value)
    case Cell.Time(value) => acc.minLong(index, value)
    case other => throw new IllegalArgumentException(s"measure $other does not aggregate")

  private def addMax(acc: Acc, index: Int, cell: Cell): Unit = cell match
    case Cell.Null => ()
    case Cell.Int32(value) => acc.maxInt(index, value)
    case Cell.Int64(value) => acc.maxLong(index, value)
    case Cell.Float64(value) => acc.maxDouble(index, value)
    case Cell.Float32(value) => acc.maxFloat(index, value)
    case Cell.Utf8(value) => acc.maxText(index, value)
    case Cell.Decimal(_, _, value) => acc.maxLong(index, value)
    case Cell.Date(value) => acc.maxInt(index, value)
    case Cell.Timestamp(value) => acc.maxLong(index, value)
    case Cell.Time(value) => acc.maxLong(index, value)
    case other => throw new IllegalArgumentException(s"measure $other does not aggregate")

  private def addDistinct(
      acc: Acc,
      index: Int,
      cell: Cell,
      fields: Vector[ColumnField],
      measure: Measure,
  ): Unit = cell match
    case Cell.Null => ()
    case Cell.Int32(_) | Cell.Int64(_) | Cell.Utf8(_) | Cell.Date(_) | Cell.Timestamp(_) |
        Cell.Time(_) | Cell.Binary(_) | Cell.Uuid(_, _) =>
      acc.noteDistinct(index, cell)
    case Cell.Decimal(_, scale, value) =>
      acc.noteDistinct(index, DecimalRules.keyCell(value, scale))
    case _ =>
      val kind = fieldKind(fields, measure)
      throw new IllegalArgumentException(s"distinct of $kind is not supported")

  private def addPresent(
      acc: Acc,
      index: Int,
      cell: Cell,
      fields: Vector[ColumnField],
      measure: Measure,
  ): Unit = cell match
    case Cell.Null => ()
    case Cell.Int32(_) | Cell.Int64(_) | Cell.Float64(_) | Cell.Float32(_) | Cell.Utf8(_) |
        Cell.Decimal(_, _, _) | Cell.Date(_) | Cell.Timestamp(_) | Cell.Time(_) | Cell.Binary(_) |
        Cell.Uuid(_, _) =>
      acc.addPresent(index)
    case _ =>
      val kind = fieldKind(fields, measure)
      throw new IllegalArgumentException(s"count of $kind is not supported")

  private def value(acc: Acc, index: Int, measure: Measure, fields: Vector[ColumnField]): Cell =
    val kind = fieldKind(fields, measure)
    measure match
      case Measure.Sum(_) => acc.sum(index, kind)
      case Measure.Min(_) => acc.min(index, kind)
      case Measure.Max(_) => acc.max(index, kind)
      case Measure.Distinct(_) => Cell.Int64(acc.distinctCount(index))
      case Measure.Present(_) => Cell.Int64(acc.present(index))

  private def ordinalOf(measure: Measure): Int = measure match
    case Measure.Sum(ordinal) => ordinal
    case Measure.Min(ordinal) => ordinal
    case Measure.Max(ordinal) => ordinal
    case Measure.Distinct(ordinal) => ordinal
    case Measure.Present(ordinal) => ordinal

  private def fieldKind(fields: Vector[ColumnField], measure: Measure): ColumnKind =
    val ordinal = ordinalOf(measure)
    fields
      .lift(ordinal)
      .map(_.kind)
      .getOrElse(
        throw new IllegalArgumentException(s"column $ordinal outside width ${fields.size}"),
      )

  private def cellAt(row: Vector[Cell], ordinal: Int): Cell =
    row
      .lift(ordinal)
      .getOrElse(throw new IllegalArgumentException(s"column $ordinal outside width ${row.size}"))

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Var",
      "org.wartremover.warts.MutableDataStructures",
    ),
  )
  private final class Acc(width: Int):
    var count: Long = 0L
    private val seen = Array.fill(width)(false)
    private val longSum = Array.fill(width)(0L)
    private val doubleSum = Array.fill(width)(0.0)
    private val decimalSum = Array.fill(width)(0L)
    private val intMin = Array.fill(width)(0)
    private val intMax = Array.fill(width)(0)
    private val longMin = Array.fill(width)(0L)
    private val longMax = Array.fill(width)(0L)
    private val doubleMin = Array.fill(width)(0.0)
    private val doubleMax = Array.fill(width)(0.0)
    private val floatMin = Array.fill(width)(0.0f)
    private val floatMax = Array.fill(width)(0.0f)
    private val textMin = Array.fill(width)("")
    private val textMax = Array.fill(width)("")
    private val distinct = Array.fill(width)(mutable.HashSet.empty[Cell])

    def addLong(index: Int, value: Long): Unit =
      if !seen(index) then seen(index) = true
      longSum(index) += value

    def addDouble(index: Int, value: Double): Unit =
      if !seen(index) then seen(index) = true
      doubleSum(index) += value

    def addDecimal(index: Int, value: Long): Unit =
      val total =
        if !seen(index) then value
        else
          try Math.addExact(decimalSum(index), value)
          catch case _: ArithmeticException => refuseDecimal()
      if !DecimalRules.fits(total, DecimalRules.MaxPrecision) then refuseDecimal()
      seen(index) = true
      decimalSum(index) = total

    def minInt(index: Int, value: Int): Unit =
      if !seen(index) then
        seen(index) = true
        intMin(index) = value
      else if value < intMin(index) then intMin(index) = value

    def maxInt(index: Int, value: Int): Unit =
      if !seen(index) then
        seen(index) = true
        intMax(index) = value
      else if value > intMax(index) then intMax(index) = value

    def minLong(index: Int, value: Long): Unit =
      if !seen(index) then
        seen(index) = true
        longMin(index) = value
      else if value < longMin(index) then longMin(index) = value

    def maxLong(index: Int, value: Long): Unit =
      if !seen(index) then
        seen(index) = true
        longMax(index) = value
      else if value > longMax(index) then longMax(index) = value

    def minDouble(index: Int, value: Double): Unit =
      if !seen(index) then
        seen(index) = true
        doubleMin(index) = value
      else if value < doubleMin(index) then doubleMin(index) = value

    def maxDouble(index: Int, value: Double): Unit =
      if !seen(index) then
        seen(index) = true
        doubleMax(index) = value
      else if value > doubleMax(index) then doubleMax(index) = value

    def minFloat(index: Int, value: Float): Unit =
      if !seen(index) then
        seen(index) = true
        floatMin(index) = value
      else if value < floatMin(index) then floatMin(index) = value

    def maxFloat(index: Int, value: Float): Unit =
      if !seen(index) then
        seen(index) = true
        floatMax(index) = value
      else if value > floatMax(index) then floatMax(index) = value

    def minText(index: Int, value: String): Unit =
      if !seen(index) then
        seen(index) = true
        textMin(index) = value
      else if TextRule.compare(value, textMin(index)) < 0 then textMin(index) = value

    def maxText(index: Int, value: String): Unit =
      if !seen(index) then
        seen(index) = true
        textMax(index) = value
      else if TextRule.compare(value, textMax(index)) > 0 then textMax(index) = value

    def noteDistinct(index: Int, cell: Cell): Unit =
      val _ = distinct(index).add(cell)

    def addPresent(index: Int): Unit =
      longSum(index) += 1L

    def present(index: Int): Long = longSum(index)

    def distinctCount(index: Int): Long = distinct(index).size.toLong

    def sum(index: Int, kind: ColumnKind): Cell =
      if !seen(index) then Cell.Null
      else
        kind match
          case ColumnKind.Int32 | ColumnKind.Int64 => Cell.Int64(longSum(index))
          case ColumnKind.Float64 | ColumnKind.Float32 => Cell.Float64(doubleSum(index))
          case ColumnKind.Decimal(_, scale) =>
            Cell.Decimal(DecimalRules.MaxPrecision, scale, decimalSum(index))
          case other => throw new IllegalArgumentException(s"sum of $other is not supported")

    private def refuseDecimal(): Nothing =
      throw new IllegalArgumentException(
        s"decimal value does not fit precision ${DecimalRules.MaxPrecision}",
      )

    def min(index: Int, kind: ColumnKind): Cell =
      if !seen(index) then Cell.Null
      else extreme(index, kind, least = true)

    def max(index: Int, kind: ColumnKind): Cell =
      if !seen(index) then Cell.Null
      else extreme(index, kind, least = false)

    private def extreme(index: Int, kind: ColumnKind, least: Boolean): Cell = kind match
      case ColumnKind.Int32 => Cell.Int32(if least then intMin(index) else intMax(index))
      case ColumnKind.Int64 => Cell.Int64(if least then longMin(index) else longMax(index))
      case ColumnKind.Float64 =>
        Cell.Float64(if least then doubleMin(index) else doubleMax(index))
      case ColumnKind.Float32 =>
        Cell.Float32(if least then floatMin(index) else floatMax(index))
      case ColumnKind.Utf8 => Cell.Utf8(if least then textMin(index) else textMax(index))
      case ColumnKind.Decimal(precision, scale) =>
        Cell.Decimal(precision, scale, if least then longMin(index) else longMax(index))
      case ColumnKind.Date => Cell.Date(if least then intMin(index) else intMax(index))
      case ColumnKind.Timestamp =>
        Cell.Timestamp(if least then longMin(index) else longMax(index))
      case ColumnKind.Time => Cell.Time(if least then longMin(index) else longMax(index))
      case other => throw new IllegalArgumentException(s"measure $other does not aggregate")
