package com.ewoodbury.scarlet.execution

import scala.collection.mutable

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * Test oracle for a wide group. Kernel shapes use this independent row fold; decimal and other
 * [[GroupList]] shapes use a small plain-row fold with the same first-seen, null-key, and measure
 * rules. This does not call [[GroupList.fold]].
 *
 * A null key forms its own group. A null measure increments count and is skipped by sum, min, and
 * max. A key whose measures are all null still emits a row. A string measure emits count, min, and
 * max, and has no sum. `textMin` appends the min of one other string. String order is
 * [[TextRule.compare]]. `sum2` appends the sum of one other int or long. `distinct` appends the
 * size of that key's set after those values. Int sums widen to long. Long sums wrap. The plan is
 * not `GroupByKey`, and this fold does not build a list of values.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.MutableDataStructures",
    "org.wartremover.warts.SeqApply",
    "org.wartremover.warts.Var",
  ),
)
private[execution] object WideGroupRows:

  def partitions(plan: Plan[Row]): Seq[Partition[Row]] = plan match
    case Plan.RelOp(Rel.Aggregate(input, keys, measures, None), sources) =>
      val (fields, rows) = materialize(Plan.RelOp(input, sources))
      foldRows(rows, fields, keys, measures)
    case other =>
      throw new IllegalArgumentException(
        s"expected a wide group, found ${other.getClass.getSimpleName}",
      )

  /** Fold already-produced rows. Used as the test oracle. */
  private[execution] def foldRows(
      rows: Vector[Row],
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
  ): Seq[Partition[Row]] =
    GroupShape.kernel(fields, keys, measures) match
      case Some(shape) =>
        val out =
          WideAggregate
            .output(
              fields,
              shape.key,
              shape.measure,
              shape.key2,
              shape.distinct,
              shape.textMin,
            )
            .getOrElse {
              throw new IllegalArgumentException(
                s"columns ${shape.key}, ${shape.key2}, and ${shape.measure} of ${fields.map(_.kind)} do not group",
              )
            }
        val folded = shape.key2 match
          case None =>
            fold(
              rows,
              shape.key,
              shape.measure,
              fields(shape.measure).kind,
              out,
              shape.distinct,
              shape.textMin,
              None,
            )
          case Some(second) =>
            foldTwo(
              rows,
              shape.key,
              second,
              shape.measure,
              fields(shape.measure).kind,
              out,
              shape.distinct,
              shape.textMin,
              None,
            )
        Seq(Partition(folded))
      case None =>
        GroupShape.output(fields, keys, measures) match
          case Some(out) =>
            Seq(Partition(foldList(rows, fields, keys, measures, out)))
          case None =>
            throw new IllegalArgumentException(
              s"columns $keys of ${fields.map(_.kind)} do not group",
            )

  /** Independent first-seen fold for shapes the kernel Acc path does not cover. */
  private def foldList(
      rows: Vector[Row],
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
      out: Vector[ColumnField],
  ): Vector[Row] =
    val groups = mutable.LinkedHashMap.empty[ListKey, ListAcc]
    if keys.isEmpty then
      val _ = groups.put(ListKey.empty, new ListAcc(measures.size))
    rows.foreach { row =>
      listKey(row, keys, fields) match
        case None => ()
        case Some(key) =>
          val acc = groups.getOrElseUpdate(key, new ListAcc(measures.size))
          acc.count += 1L
          measures.zipWithIndex.foreach { (measure, index) =>
            acc.note(index, cellAt(row.cells, ordinalOf(measure)))
          }
    }
    groups.iterator.map { (key, acc) =>
      Row(
        out,
        key.display ++ Vector(Cell.Int64(acc.count)) ++ measures.zipWithIndex.map {
          (measure, index) =>
            listValue(acc.cells(index), measure, fields)
        },
      )
    }.toVector

  private def listKey(
      row: Row,
      keys: Vector[Int],
      fields: Vector[ColumnField],
  ): Option[ListKey] =
    val parts = keys.map { ordinal =>
      fields.lift(ordinal).map(_.kind) match
        case Some(
              ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float64 | ColumnKind.Float32 |
              ColumnKind.Utf8 | ColumnKind.Decimal(_, _) | ColumnKind.Date |
              ColumnKind.Timestamp | ColumnKind.Time,
            ) =>
          ()
        case _ =>
          throw new IllegalArgumentException(
            s"columns $keys of ${fields.map(_.kind)} do not group",
          )
      cellAt(row.cells, ordinal) match
        case Cell.Null => Some((Cell.Null, Cell.Null))
        case cell @ (Cell.Int32(_) | Cell.Int64(_) | Cell.Utf8(_) | Cell.Date(_) |
            Cell.Timestamp(_) | Cell.Time(_)) =>
          Some((cell, cell))
        case cell @ Cell.Decimal(_, scale, value) =>
          Some((cell, DecimalRules.keyCell(value, scale)))
        case cell @ Cell.Float64(value) =>
          Some((cell, Cell.Int64(java.lang.Double.doubleToLongBits(if value == 0.0 then 0.0 else value))))
        case cell @ Cell.Float32(value) =>
          Some((cell, Cell.Int64(java.lang.Float.floatToIntBits(if value == 0.0f then 0.0f else value).toLong)))
        case other =>
          throw new IllegalArgumentException(
            s"group key $other is not int, long, string, decimal, date, timestamp, or time",
          )
    }
    if parts.exists(_.isEmpty) then None
    else
      val pairs = parts.flatten
      Some(ListKey(pairs.map(_._1), pairs.map(_._2)))

  @SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.Any"))
  private final class ListKey(val display: Vector[Cell], val identity: Vector[Cell]):
    override def equals(other: Any): Boolean = other match
      case that: ListKey => identity == that.identity
      case _ => false

    override def hashCode: Int = identity.hashCode

  private object ListKey:
    val empty: ListKey = ListKey(Vector.empty, Vector.empty)

  private def listValue(
      cells: Vector[Cell],
      measure: Measure,
      fields: Vector[ColumnField],
  ): Cell =
    val kind = fields.lift(ordinalOf(measure)).map(_.kind).getOrElse {
      throw new IllegalArgumentException(s"measure $measure has no column")
    }
    val present = cells.collect { case cell if !isNull(cell) => cell }
    measure match
      case Measure.Sum(_) => listSum(present, kind)
      case Measure.Min(_) => listExtreme(present, kind, least = true)
      case Measure.Max(_) => listExtreme(present, kind, least = false)
      case Measure.Distinct(_) =>
        kind match
          case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Utf8 | ColumnKind.Date |
              ColumnKind.Timestamp | ColumnKind.Time =>
            Cell.Int64(present.distinct.size.toLong)
          case ColumnKind.Decimal(_, _) =>
            Cell.Int64(
              present
                .map {
                  case Cell.Decimal(_, scale, value) => DecimalRules.keyCell(value, scale)
                  case other =>
                    throw new IllegalArgumentException(s"measure $other does not aggregate")
                }
                .distinct
                .size
                .toLong,
            )
          case ColumnKind.Float64 | ColumnKind.Float32 =>
            Cell.Int64(
              present
                .map {
                  case Cell.Float64(value) =>
                    Cell.Int64(
                      java.lang.Double.doubleToLongBits(if value == 0.0 then 0.0 else value),
                    )
                  case Cell.Float32(value) =>
                    Cell.Int64(
                      java.lang.Float
                        .floatToIntBits(if value == 0.0f then 0.0f else value)
                        .toLong,
                    )
                  case other =>
                    throw new IllegalArgumentException(s"measure $other does not aggregate")
                }
                .distinct
                .size
                .toLong,
            )
          case other =>
            throw new IllegalArgumentException(s"distinct of $other is not supported")
      case Measure.StdDev(_, _) | Measure.Variance(_, _) =>
        throw new IllegalArgumentException("model has no spread")
      case Measure.Present(_) =>
        kind match
          case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float64 | ColumnKind.Float32 |
              ColumnKind.Utf8 | ColumnKind.Decimal(_, _) | ColumnKind.Date | ColumnKind.Timestamp |
              ColumnKind.Time | ColumnKind.Binary | ColumnKind.Uuid =>
            Cell.Int64(present.size.toLong)
          case other =>
            throw new IllegalArgumentException(s"count of $other is not supported")

  private def listSum(cells: Vector[Cell], kind: ColumnKind): Cell =
    if cells.isEmpty then Cell.Null
    else
      kind match
        case ColumnKind.Int32 | ColumnKind.Int64 =>
          Cell.Int64(cells.foldLeft(0L) { (total, cell) =>
            total + (cell match
              case Cell.Int32(value) => value.toLong
              case Cell.Int64(value) => value
              case other =>
                throw new IllegalArgumentException(s"measure $other does not aggregate"))
          })
        case ColumnKind.Float64 | ColumnKind.Float32 =>
          Cell.Float64(cells.foldLeft(0.0) { (total, cell) =>
            total + (cell match
              case Cell.Float64(value) => value
              case Cell.Float32(value) => value.toDouble
              case other =>
                throw new IllegalArgumentException(s"measure $other does not aggregate"))
          })
        case ColumnKind.Decimal(_, scale) =>
          val total = cells.foldLeft(java.math.BigInteger.ZERO) { (acc, cell) =>
            Decimal38.decimalOf(cell) match
              case Some(stored) => acc.add(stored.unscaledValue)
              case None => throw new IllegalArgumentException(s"measure $cell does not aggregate")
          }
          Decimal38.cell(Decimal38.MaxPrecision, scale, total)
        case other => throw new IllegalArgumentException(s"sum of $other is not supported")

  private def listExtreme(cells: Vector[Cell], kind: ColumnKind, least: Boolean): Cell =
    val folded = cells.foldLeft(Option.empty[Cell]) { (acc, right) =>
      acc match
        case None => Some(right)
        case Some(left) =>
          val compared = (left, right) match
            case (Cell.Int32(a), Cell.Int32(b)) => Integer.compare(a, b)
            case (Cell.Int64(a), Cell.Int64(b)) => java.lang.Long.compare(a, b)
            case (Cell.Float64(a), Cell.Float64(b)) => java.lang.Double.compare(a, b)
            case (Cell.Float32(a), Cell.Float32(b)) => java.lang.Float.compare(a, b)
            case (Cell.Utf8(a), Cell.Utf8(b)) => TextRule.compare(a, b)
            case (Cell.Decimal(_, s1, a), Cell.Decimal(_, s2, b)) =>
              DecimalRules.compare(a, s1, b, s2)
            case (Cell.Date(a), Cell.Date(b)) => Integer.compare(a, b)
            case (Cell.Timestamp(a), Cell.Timestamp(b)) => java.lang.Long.compare(a, b)
            case (Cell.Time(a), Cell.Time(b)) => java.lang.Long.compare(a, b)
            case (a, _) => throw new IllegalArgumentException(s"measure $a does not aggregate")
          if least then if compared <= 0 then Some(left) else Some(right)
          else if compared >= 0 then Some(left)
          else Some(right)
    }
    folded match
      case None => Cell.Null
      case Some(result) if kindOk(result, kind) => result
      case Some(other) => throw new IllegalArgumentException(s"measure $other does not aggregate")

  private def isNull(cell: Cell): Boolean = cell match
    case Cell.Null => true
    case _ => false

  private def kindOk(cell: Cell, kind: ColumnKind): Boolean = (cell, kind) match
    case (Cell.Int32(_), ColumnKind.Int32) => true
    case (Cell.Int64(_), ColumnKind.Int64) => true
    case (Cell.Float64(_), ColumnKind.Float64) => true
    case (Cell.Float32(_), ColumnKind.Float32) => true
    case (Cell.Utf8(_), ColumnKind.Utf8) => true
    case (Cell.Decimal(_, scale, _), ColumnKind.Decimal(_, kindScale)) => scale == kindScale
    case (Cell.Date(_), ColumnKind.Date) => true
    case (Cell.Timestamp(_), ColumnKind.Timestamp) => true
    case (Cell.Time(_), ColumnKind.Time) => true
    case _ => false

  private def ordinalOf(measure: Measure): Int = measure match
    case Measure.Sum(ordinal) => ordinal
    case Measure.Min(ordinal) => ordinal
    case Measure.Max(ordinal) => ordinal
    case Measure.Distinct(ordinal) => ordinal
    case Measure.Present(ordinal) => ordinal
    case Measure.StdDev(ordinal, _) => ordinal
    case Measure.Variance(ordinal, _) => ordinal

  private def cellAt(row: Vector[Cell], ordinal: Int): Cell =
    row.lift(ordinal).getOrElse {
      throw new IllegalArgumentException(s"column $ordinal outside width ${row.size}")
    }

  private final class ListAcc(width: Int):
    var count: Long = 0L
    val cells: Array[Vector[Cell]] = Array.fill(width)(Vector.empty[Cell])

    def note(index: Int, cell: Cell): Unit =
      cells(index) = cells(index) :+ cell

  private def materialize(plan: Plan[Row]): (Vector[ColumnField], Vector[Row]) =
    val parts = ExecutionService.get.executePartitions(plan)
    val fromColumns = parts.iterator.map(_.data).collectFirst { case columns: WideColumns =>
      columns.fields
    }
    val rows = parts.flatMap(_.data).toVector
    val fields = fromColumns
      .orElse(WideFields.known(plan))
      .orElse(rows.headOption.map(_.fields))
      .getOrElse(throw new IllegalArgumentException("wide group has no schema"))
    (fields, rows)

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Var",
      "org.wartremover.warts.MutableDataStructures",
    ),
  )
  private final class Acc(trackDistinct: Boolean):
    var count: Long = 0L
    var seen: Boolean = false
    var longSum: Long = 0L
    var doubleSum: Double = 0.0
    var intMin: Int = 0
    var intMax: Int = 0
    var longMin: Long = 0L
    var longMax: Long = 0L
    var doubleMin: Double = 0.0
    var doubleMax: Double = 0.0
    var floatMin: Float = 0.0f
    var floatMax: Float = 0.0f
    var textMin: String = ""
    var textMax: String = ""
    var secondSeen: Boolean = false
    var secondText: String = ""
    var extraSum: Long = 0L
    private val distinctValues: Option[mutable.HashSet[Cell]] =
      if trackDistinct then Some(mutable.HashSet.empty[Cell]) else None

    def noteDistinct(cell: Cell): Unit =
      distinctValues.foreach { values =>
        cell match
          case Cell.Null => ()
          case Cell.Int32(_) | Cell.Int64(_) | Cell.Utf8(_) | Cell.Date(_) | Cell.Timestamp(_) |
              Cell.Time(_) =>
            val _ = values.add(cell)
          case Cell.Struct(_) | Cell.List(_) | Cell.Map(_) =>
            throw new IllegalArgumentException("distinct of a nested value is not supported")
          case Cell.Binary(_) =>
            throw new IllegalArgumentException("distinct of Binary is not supported")
          case Cell.Uuid(_, _) =>
            throw new IllegalArgumentException("distinct of Uuid is not supported")
          case Cell.Float64(value) =>
            val bits = java.lang.Double.doubleToLongBits(if value == 0.0 then 0.0 else value)
            val _ = values.add(Cell.Int64(bits))
          case Cell.Float32(value) =>
            val bits = java.lang.Float.floatToIntBits(if value == 0.0f then 0.0f else value)
            val _ = values.add(Cell.Int64(bits.toLong))
          case Cell.Bool(_) =>
            throw new IllegalArgumentException("distinct of Bool is not supported")
          case Cell.Decimal(_, scale, value) =>
            val _ = values.add(DecimalRules.keyCell(value, scale))
          case Cell.WideDecimal(_, _, _) =>
            throw new IllegalArgumentException("distinct of a wide decimal is not supported")
      }

    def distinctCount: Option[Long] = distinctValues.map(seen => seen.size.toLong)

    def addInt(value: Int): Unit =
      if (!seen) then
        seen = true
        intMin = value
        intMax = value
        longSum = value.toLong
      else
        if (value < intMin) then intMin = value
        if (value > intMax) then intMax = value
        longSum += value.toLong

    def addLong(value: Long): Unit =
      if (!seen) then
        seen = true
        longMin = value
        longMax = value
        longSum = value
      else
        if (value < longMin) then longMin = value
        if (value > longMax) then longMax = value
        longSum += value

    def addDouble(value: Double): Unit =
      if (!seen) then
        seen = true
        doubleMin = value
        doubleMax = value
        doubleSum = value
      else
        if (value < doubleMin) then doubleMin = value
        if (value > doubleMax) then doubleMax = value
        doubleSum += value

    def addFloat(value: Float): Unit =
      if (!seen) then
        seen = true
        floatMin = value
        floatMax = value
        doubleSum = value.toDouble
      else
        if (value < floatMin) then floatMin = value
        if (value > floatMax) then floatMax = value
        doubleSum += value.toDouble

    def addText(value: String): Unit =
      if (!seen) then
        seen = true
        textMin = value
        textMax = value
      else
        if (TextRule.compare(value, textMin) < 0) then textMin = value
        if (TextRule.compare(value, textMax) > 0) then textMax = value

    def addSecond(value: String): Unit =
      if (!secondSeen) then
        secondSeen = true
        secondText = value
      else if (TextRule.compare(value, secondText) < 0) then secondText = value

    def addExtra(value: Long): Unit = extraSum += value

  private def fold(
      rows: Vector[Row],
      key: Int,
      measure: Int,
      measureKind: ColumnKind,
      fields: Vector[ColumnField],
      distinct: Option[Int],
      second: Option[Int],
      sum2: Option[Int],
  ): Vector[Row] =
    val groups = mutable.LinkedHashMap.empty[Cell, Acc]
    rows.foreach { row =>
      val keyCell = cellAt(row, key)
      {
        val acc = groups.getOrElseUpdate(keyCell, new Acc(distinct.isDefined))
        acc.count += 1L
        addMeasure(acc, cellAt(row, measure))
        noteSecond(acc, row, second)
        noteSum(acc, row, sum2)
        distinct.foreach(ordinal => acc.noteDistinct(cellAt(row, ordinal)))
      }
    }
    groups.iterator.map { (keyCell, acc) =>
      finished(
        fields,
        Vector(keyCell, Cell.Int64(acc.count)) ++ aggregateCells(acc, measureKind, second, sum2),
        acc,
      )
    }.toVector

  private def foldTwo(
      rows: Vector[Row],
      key: Int,
      key2: Int,
      measure: Int,
      measureKind: ColumnKind,
      fields: Vector[ColumnField],
      distinct: Option[Int],
      second: Option[Int],
      sum2: Option[Int],
  ): Vector[Row] =
    val groups = mutable.LinkedHashMap.empty[(Cell, Cell), Acc]
    rows.foreach { row =>
      (keptKey(row, key), keptKey(row, key2)) match
        case (Some(left), Some(right)) =>
          val acc = groups.getOrElseUpdate((left, right), new Acc(distinct.isDefined))
          acc.count += 1L
          addMeasure(acc, cellAt(row, measure))
          noteSecond(acc, row, second)
          noteSum(acc, row, sum2)
          distinct.foreach(ordinal => acc.noteDistinct(cellAt(row, ordinal)))
        case _ => ()
    }
    groups.iterator.map { case ((left, right), acc) =>
      finished(
        fields,
        Vector(left, right, Cell.Int64(acc.count)) ++ aggregateCells(
          acc,
          measureKind,
          second,
          sum2,
        ),
        acc,
      )
    }.toVector

  private def finished(fields: Vector[ColumnField], cells: Vector[Cell], acc: Acc): Row =
    acc.distinctCount match
      case Some(count) => Row(fields, cells :+ Cell.Int64(count))
      case None => Row(fields, cells)

  private def keptKey(row: Row, ordinal: Int): Option[Cell] =
    cellAt(row, ordinal) match
      case Cell.Null => Some(Cell.Null)
      case value @ (Cell.Int32(_) | Cell.Int64(_) | Cell.Utf8(_) | Cell.Date(_) |
          Cell.Timestamp(_) | Cell.Time(_)) =>
        Some(value)
      case Cell.Decimal(_, scale, value) => Some(DecimalRules.keyCell(value, scale))
      case other =>
        throw new IllegalArgumentException(
          s"group key $other is not int, long, string, decimal, date, timestamp, or time",
        )

  private def addMeasure(acc: Acc, cell: Cell): Unit = cell match
    case Cell.Null => ()
    case Cell.Int32(value) => acc.addInt(value)
    case Cell.Int64(value) => acc.addLong(value)
    case Cell.Float64(value) => acc.addDouble(value)
    case Cell.Float32(value) => acc.addFloat(value)
    case Cell.Utf8(value) => acc.addText(value)
    case Cell.Date(value) => acc.addInt(value)
    case Cell.Timestamp(value) => acc.addLong(value)
    case Cell.Time(value) => acc.addLong(value)
    case other =>
      throw new IllegalArgumentException(s"measure $other does not aggregate")

  private def noteSecond(acc: Acc, row: Row, second: Option[Int]): Unit =
    second.foreach { ordinal =>
      cellAt(row, ordinal) match
        case Cell.Null => ()
        case Cell.Utf8(value) => acc.addSecond(value)
        case other =>
          throw new IllegalArgumentException(s"measure $other does not aggregate")
    }

  private def noteSum(acc: Acc, row: Row, sum2: Option[Int]): Unit =
    sum2.foreach { ordinal =>
      cellAt(row, ordinal) match
        case Cell.Null => ()
        case Cell.Int32(value) => acc.addExtra(value.toLong)
        case Cell.Int64(value) => acc.addExtra(value)
        case other =>
          throw new IllegalArgumentException(s"measure $other does not aggregate")
    }

  private def aggregateCells(
      acc: Acc,
      measureKind: ColumnKind,
      second: Option[Int],
      sum2: Option[Int],
  ): Vector[Cell] =
    val primary = measureKind match
      case ColumnKind.Utf8 =>
        if (!acc.seen) then Vector(Cell.Null, Cell.Null)
        else Vector(Cell.Utf8(acc.textMin), Cell.Utf8(acc.textMax))
      case ColumnKind.Date =>
        if (!acc.seen) then Vector(Cell.Null, Cell.Null)
        else Vector(Cell.Date(acc.intMin), Cell.Date(acc.intMax))
      case ColumnKind.Timestamp =>
        if (!acc.seen) then Vector(Cell.Null, Cell.Null)
        else Vector(Cell.Timestamp(acc.longMin), Cell.Timestamp(acc.longMax))
      case ColumnKind.Time =>
        if (!acc.seen) then Vector(Cell.Null, Cell.Null)
        else Vector(Cell.Time(acc.longMin), Cell.Time(acc.longMax))
      case _ if !acc.seen => Vector(Cell.Null, Cell.Null, Cell.Null)
      case ColumnKind.Int32 =>
        Vector(Cell.Int64(acc.longSum), Cell.Int32(acc.intMin), Cell.Int32(acc.intMax))
      case ColumnKind.Int64 =>
        Vector(Cell.Int64(acc.longSum), Cell.Int64(acc.longMin), Cell.Int64(acc.longMax))
      case ColumnKind.Float64 =>
        Vector(
          Cell.Float64(acc.doubleSum),
          Cell.Float64(acc.doubleMin),
          Cell.Float64(acc.doubleMax),
        )
      case ColumnKind.Float32 =>
        Vector(
          Cell.Float64(acc.doubleSum),
          Cell.Float32(acc.floatMin),
          Cell.Float32(acc.floatMax),
        )
      case other =>
        throw new IllegalArgumentException(s"measure $other does not aggregate")
    val extra = second match
      case None => Vector.empty[Cell]
      case Some(_) if !acc.secondSeen => Vector(Cell.Null)
      case Some(_) => Vector(Cell.Utf8(acc.secondText))
    val added = sum2 match
      case None => Vector.empty[Cell]
      case Some(_) => Vector(Cell.Int64(acc.extraSum))
    primary ++ extra ++ added

  private def cellAt(row: Row, ordinal: Int): Cell =
    if (ordinal >= 0 && ordinal < row.cells.size) then row.cells(ordinal)
    else throw new IllegalArgumentException(s"column $ordinal outside width ${row.cells.size}")
