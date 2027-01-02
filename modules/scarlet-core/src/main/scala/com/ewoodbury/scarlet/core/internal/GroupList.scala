package com.ewoodbury.scarlet.core.internal

import scala.collection.mutable

import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind}

/** One Welford accumulator: count, running mean, and sum of squared differences. */
private[scarlet] final case class SpreadState(count: Long, mean: Double, m2: Double):
  def merge(other: SpreadState): SpreadState =
    if count == 0L then other
    else if other.count == 0L then this
    else
      val total = count + other.count
      val delta = other.mean - mean
      val combinedMean = mean + delta * (other.count.toDouble / total.toDouble)
      val combinedM2 =
        m2 + other.m2 + delta * delta * (count.toDouble * other.count.toDouble / total.toDouble)
      SpreadState(total, combinedMean, combinedM2)

  def cell(sample: Boolean, root: Boolean): Cell =
    if count < (if sample then 2L else 1L) then Cell.Null
    else
      val variance = m2 / (if sample then (count - 1).toDouble else count.toDouble)
      val result = if root then math.sqrt(variance) else variance
      if result == 0.0 then Cell.Float64(0.0) else Cell.Float64(result)

/**
 * Group a key list and a measure list in first-seen order.
 *
 * A null key component folds into its own group, so `(NULL, 1)`, `(NULL, 2)`, and `(NULL, NULL)`
 * are distinct groups. Empty keys are one group, and an empty input still emits it: the count is
 * zero and a sum or extremum that saw nothing is null. A null measure increments count and is
 * skipped by sum, min, and max. A sum that never sees a value is null. Present counts non-null
 * values and is zero when none were present. Distinct skips nulls, counts an empty string, and is
 * zero when every value was null. Int sums widen to long. Long sums wrap. A decimal sum keeps the
 * source scale, skips nulls, is null when nothing was present, and refuses a 19th digit. A decimal
 * min or max keeps the source precision and scale, skips nulls, and is null when nothing was
 * present. Present counts a non-null decimal. A decimal group key or distinct value is the
 * canonical scaled long, so equal values at different scales are one group. A binary or uuid
 * distinct value compares by bytes or both halves. This is the fold for shapes the one-key and
 * two-key kernels do not run.
 */
private[scarlet] object GroupList:

  @SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
  def fold(
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
      rows: IterableOnce[Vector[Cell]],
  ): Vector[Vector[Cell]] =
    val groups = mutable.LinkedHashMap.empty[Key, Acc]
    if keys.isEmpty then groups.update(Key.empty, new Acc(measures.size, 0))
    val indexed = measures.zipWithIndex
    val quantileColumns = measures.collect { case quantile: Measure.Quantile =>
      quantile.source
    }.distinct
    val quantiles: Map[Int, QuantileStore] = quantileColumns.map { ordinal =>
      val kind = fields
        .lift(ordinal)
        .map(_.kind)
        .getOrElse(
          throw new IllegalArgumentException(
            s"quantile column $ordinal outside width ${fields.size}",
          ),
        )
      ordinal -> new QuantileStore(ordinal, kind)
    }.toMap
    rows.iterator.foreach { row =>
      val key = keyOf(row, keys, fields)
      val acc = groups.get(key) match
        case Some(found) => found
        case None =>
          val created = new Acc(measures.size, groups.size)
          groups.update(key, created)
          created
      acc.count += 1L
      quantileColumns.foreach { ordinal =>
        quantiles(ordinal).add(acc.groupId, cellAt(row, ordinal))
      }
      indexed.foreach { (measure, index) =>
        measure match
          case _: Measure.Quantile => ()
          case _ =>
            val active = measure match
              case Measure.Pick(_, _, Some(when)) => truthy(cellAt(row, when))
              case _ => true
            if active then note(acc, index, measure, cellAt(row, ordinalOf(measure)), row, fields)
      }
    }
    quantiles.values.foreach(_.finish(groups.size))
    groups.iterator.map { (key, acc) =>
      key.display.toVector ++ Vector(Cell.Int64(acc.count)) ++ indexed.map { (measure, index) =>
        measure match
          case quantile: Measure.Quantile =>
            quantiles(quantile.source).value(acc.groupId, quantile)
          case _ => value(acc, index, measure, fields)
      }
    }.toVector

  /** The Welford state of each spread measure over one group. */
  private[scarlet] def spreadStates(
      measures: Vector[Measure],
      rows: IterableOnce[Vector[Cell]],
  ): Vector[SpreadState] =
    val acc = new Acc(measures.size)
    val indexed = measures.zipWithIndex
    rows.iterator.foreach { row =>
      indexed.foreach { (measure, index) =>
        addSpread(acc, index, cellAt(row, ordinalOf(measure)))
      }
    }
    measures.indices.map(index => acc.spreadState(index)).toVector

  /**
   * One pass over the key columns: the first-seen display cells and the canonical identity cells,
   * in key order. The first ungroupable or out-of-width key throws, as before.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def keyOf(row: Vector[Cell], keys: Vector[Int], fields: Vector[ColumnField]): Key =
    val display = new Array[Cell](keys.size)
    val identity = new Array[Cell](keys.size)
    var at = 0
    keys.iterator.foreach { ordinal =>
      if !groupKey(fields, ordinal) then
        throw new IllegalArgumentException(s"columns $keys of ${fields.map(_.kind)} do not group")
      cellAt(row, ordinal) match
        case Cell.Null =>
          display(at) = Cell.Null
          identity(at) = Cell.Null
        case cell @ Cell.Decimal(_, scale, value) =>
          display(at) = cell
          identity(at) = DecimalRules.keyCell(value, scale)
        case cell @ Cell.WideDecimal(_, scale, value) =>
          display(at) = cell
          identity(at) = Decimal38.keyCell(value, scale)
        case cell @ (Cell.Int32(_) | Cell.Int64(_) | Cell.Utf8(_) | Cell.Date(_) |
            Cell.Timestamp(_) | Cell.Time(_) | Cell.Binary(_) | Cell.Uuid(_, _) | Cell.Bool(_)) =>
          display(at) = cell
          identity(at) = cell
        case other =>
          throw new IllegalArgumentException(
            s"group key $other is not int, long, string, decimal, date, timestamp, time, " +
              "bool, binary, or uuid",
          )
      at += 1
    }
    Key(display, identity)

  /**
   * First-seen display cells are the output key. Equality and hash use the canonical identity so
   * equal decimals at different scales are one group.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.Var"))
  private final class Key(val display: Array[Cell], val identity: Array[Cell]):
    override def equals(other: Any): Boolean = other match
      case that: Key =>
        identity.length == that.identity.length &&
        identity.zip(that.identity).forall((left, right) => left == right)
      case _ => false

    override def hashCode: Int =
      var hash = 1
      var at = 0
      while (at < identity.length) {
        hash = 31 * hash + identity(at).hashCode
        at += 1
      }
      hash

  private object Key:
    val empty: Key = Key(Array.empty[Cell], Array.empty[Cell])

  private def groupKey(fields: Vector[ColumnField], ordinal: Int): Boolean =
    fields.lift(ordinal).exists { field =>
      field.kind match
        case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Utf8 | ColumnKind.Decimal(_, _) |
            ColumnKind.Date | ColumnKind.Timestamp | ColumnKind.Time | ColumnKind.Binary |
            ColumnKind.Uuid | ColumnKind.Bool =>
          true
        case _ => false
    }

  private def note(
      acc: Acc,
      index: Int,
      measure: Measure,
      cell: Cell,
      row: Vector[Cell],
      fields: Vector[ColumnField],
  ): Unit =
    measure match
      case Measure.Sum(_) => addSum(acc, index, cell)
      case Measure.Min(_) => addMin(acc, index, cell)
      case Measure.Max(_) => addMax(acc, index, cell)
      case Measure.Distinct(_) => addDistinct(acc, index, cell, fields, measure)
      case Measure.Present(_) => addPresent(acc, index, cell, fields, measure)
      case Measure.StdDev(_, _) | Measure.Variance(_, _) => addSpread(acc, index, cell)
      case Measure.Pick(_, how, _) => addPick(acc, index, how, cell)
      case Measure.StringAgg(_, separator, orders) =>
        if separator.isDefined then
          cell match
            case Cell.Null => ()
            case Cell.Utf8(value) =>
              val keys = orders.map((ordinal, _, _) => cellAt(row, ordinal))
              acc.addString(index, value, keys, acc.count)
            case other =>
              throw new IllegalArgumentException(s"string_agg of $other is not supported")
      case Measure.Quantile(_, _, _, _, _) => ()

  private def addPick(acc: Acc, index: Int, how: PickKind, cell: Cell): Unit =
    how match
      case PickKind.AnyValue => acc.keepAny(index, cell)
      case PickKind.First => acc.keepFirst(index, cell)
      case PickKind.Last => acc.keepLast(index, cell)

  private def addSum(acc: Acc, index: Int, cell: Cell): Unit = cell match
    case Cell.Null => ()
    case Cell.Int32(value) => acc.addLong(index, value.toLong)
    case Cell.Int64(value) => acc.addLong(index, value)
    case Cell.Float64(value) => acc.addDouble(index, value)
    case Cell.Float32(value) => acc.addDouble(index, value.toDouble)
    case Cell.Decimal(_, _, value) => acc.addDecimal(index, value >> 63, value)
    case Cell.WideDecimal(_, _, value) =>
      acc.addDecimal(index, Decimal38.highOf(value), value.longValue)
    case other => throw new IllegalArgumentException(s"measure $other does not aggregate")

  private def addMin(acc: Acc, index: Int, cell: Cell): Unit = cell match
    case Cell.Null => ()
    case Cell.Int32(value) => acc.minInt(index, value)
    case Cell.Int64(value) => acc.minLong(index, value)
    case Cell.Float64(value) => acc.minDouble(index, value)
    case Cell.Float32(value) => acc.minFloat(index, value)
    case Cell.Utf8(value) => acc.minText(index, value)
    case Cell.Decimal(_, _, value) => acc.minDecimal(index, value >> 63, value)
    case Cell.WideDecimal(_, _, value) =>
      acc.minDecimal(index, Decimal38.highOf(value), value.longValue)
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
    case Cell.Decimal(_, _, value) => acc.maxDecimal(index, value >> 63, value)
    case Cell.WideDecimal(_, _, value) =>
      acc.maxDecimal(index, Decimal38.highOf(value), value.longValue)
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
    case Cell.WideDecimal(_, scale, value) =>
      acc.noteDistinct(index, Decimal38.keyCell(value, scale))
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
        Cell.Decimal(_, _, _) | Cell.WideDecimal(_, _, _) | Cell.Date(_) | Cell.Timestamp(_) |
        Cell.Time(_) | Cell.Binary(_) | Cell.Uuid(_, _) =>
      acc.addPresent(index)
    case _ =>
      val kind = fieldKind(fields, measure)
      throw new IllegalArgumentException(s"count of $kind is not supported")

  private def addSpread(acc: Acc, index: Int, cell: Cell): Unit = cell match
    case Cell.Null => ()
    case Cell.Int32(value) => acc.addSpread(index, value.toDouble)
    case Cell.Int64(value) => acc.addSpread(index, value.toDouble)
    case Cell.Float64(value) => acc.addSpread(index, value)
    case Cell.Float32(value) => acc.addSpread(index, value.toDouble)
    case Cell.Decimal(_, scale, value) =>
      acc.addSpread(index, DecimalRules.toDouble(value, scale))
    case Cell.WideDecimal(_, scale, value) =>
      acc.addSpread(index, new java.math.BigDecimal(value, scale).doubleValue())
    case other => throw new IllegalArgumentException(s"measure $other does not aggregate")

  private def value(acc: Acc, index: Int, measure: Measure, fields: Vector[ColumnField]): Cell =
    val kind = fieldKind(fields, measure)
    measure match
      case Measure.Sum(_) => acc.sum(index, kind)
      case Measure.Min(_) => acc.min(index, kind)
      case Measure.Max(_) => acc.max(index, kind)
      case Measure.Distinct(_) => Cell.Int64(acc.distinctCount(index))
      case Measure.Present(_) => Cell.Int64(acc.present(index))
      case Measure.StdDev(_, sample) => acc.spread(index, sample, root = true)
      case Measure.Variance(_, sample) => acc.spread(index, sample, root = false)
      case Measure.Pick(_, _, _) => acc.picked(index)
      case Measure.StringAgg(_, separator, orders) =>
        acc.stringAgg(index, separator, orders)
      case Measure.Quantile(_, _, _, _, _) =>
        throw new IllegalStateException("a quantile value is read from its store")

  private def ordinalOf(measure: Measure): Int = measure match
    case Measure.Sum(ordinal) => ordinal
    case Measure.Min(ordinal) => ordinal
    case Measure.Max(ordinal) => ordinal
    case Measure.Distinct(ordinal) => ordinal
    case Measure.Present(ordinal) => ordinal
    case Measure.StdDev(ordinal, _) => ordinal
    case Measure.Variance(ordinal, _) => ordinal
    case Measure.Pick(ordinal, _, _) => ordinal
    case Measure.StringAgg(ordinal, _, _) => ordinal
    case Measure.Quantile(ordinal, _, _, _, _) => ordinal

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

  private def truthy(cell: Cell): Boolean = cell match
    case Cell.Bool(true) => true
    case _ => false

  @SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.While"))
  private def compareItems(
      left: TextItem,
      right: TextItem,
      orders: Vector[(Int, Boolean, Boolean)],
  ): Int =
    val pairs = orders.iterator.zip(left.keys.iterator).zip(right.keys.iterator)
    var found = 0
    while found == 0 && pairs.hasNext do
      val (((_, descending, nullsFirst), leftKey), rightKey) = pairs.next()
      found = compareOrderCells(leftKey, rightKey, descending, nullsFirst)
    if found != 0 then found else java.lang.Long.compare(left.order, right.order)

  private def compareOrderCells(
      left: Cell,
      right: Cell,
      descending: Boolean,
      nullsFirst: Boolean,
  ): Int = (left, right) match
    case (Cell.Null, Cell.Null) => 0
    case (Cell.Null, _) => if nullsFirst then -1 else 1
    case (_, Cell.Null) => if nullsFirst then 1 else -1
    case _ =>
      val compared = compareCells(left, right)
      if descending then -compared else compared

  private def compareCells(left: Cell, right: Cell): Int = (left, right) match
    case (Cell.Int32(a), Cell.Int32(b)) => java.lang.Integer.compare(a, b)
    case (Cell.Int64(a), Cell.Int64(b)) => java.lang.Long.compare(a, b)
    case (Cell.Float64(a), Cell.Float64(b)) => FloatOrder.compare(a, b)
    case (Cell.Float32(a), Cell.Float32(b)) => FloatOrder.compare(a.toDouble, b.toDouble)
    case (Cell.Utf8(a), Cell.Utf8(b)) => TextRule.compare(a, b)
    case (Cell.Bool(a), Cell.Bool(b)) => java.lang.Boolean.compare(a, b)
    case (Cell.Date(a), Cell.Date(b)) => java.lang.Integer.compare(a, b)
    case (Cell.Timestamp(a), Cell.Timestamp(b)) => java.lang.Long.compare(a, b)
    case (Cell.Time(a), Cell.Time(b)) => java.lang.Long.compare(a, b)
    case (
          Cell.Decimal(_, _, _) | Cell.WideDecimal(_, _, _),
          Cell.Decimal(_, _, _) | Cell.WideDecimal(_, _, _),
        ) =>
      Decimal38.compareCells(left, right)
    case _ => throw new IllegalArgumentException(s"order key $left is not comparable to $right")

  private final case class TextItem(keys: Vector[Cell], value: String, order: Long)

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Var",
      "org.wartremover.warts.MutableDataStructures",
    ),
  )
  private final class Acc(width: Int, val groupId: Int = 0):
    var count: Long = 0L
    private val stringItems = new Array[mutable.ArrayBuffer[TextItem]](width)
    private val seen = Array.fill(width)(false)
    private val longSum = Array.fill(width)(0L)
    private val doubleSum = Array.fill(width)(0.0)
    // A decimal sum, least or greatest value: 128 bits in two longs.
    private val decimalHigh = Array.fill(width)(0L)
    private val decimalLow = Array.fill(width)(0L)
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
    private val spreadCounts = Array.fill(width)(0L)
    private val spreadMeans = Array.fill(width)(0.0)
    private val spreadM2s = Array.fill(width)(0.0)
    private val pickedSeen = Array.fill(width)(false)
    private val pickedCell = Array.fill[Cell](width)(Cell.Null)

    def keepFirst(index: Int, cell: Cell): Unit =
      if !pickedSeen(index) then
        pickedSeen(index) = true
        pickedCell(index) = cell

    def keepLast(index: Int, cell: Cell): Unit =
      pickedSeen(index) = true
      pickedCell(index) = cell

    def keepAny(index: Int, cell: Cell): Unit =
      if !pickedSeen(index) then
        cell match
          case Cell.Null => ()
          case _ =>
            pickedSeen(index) = true
            pickedCell(index) = cell

    def picked(index: Int): Cell = pickedCell(index)

    def addString(index: Int, value: String, keys: Vector[Cell], order: Long): Unit =
      var items = stringItems(index)
      if items == null then
        items = mutable.ArrayBuffer.empty[TextItem]
        stringItems(index) = items
      items += TextItem(keys, value, order)

    def stringAgg(
        index: Int,
        separator: Option[String],
        orders: Vector[(Int, Boolean, Boolean)],
    ): Cell =
      val items = stringItems(index)
      if separator.isEmpty || items == null || items.isEmpty then Cell.Null
      else
        val ordered =
          if orders.isEmpty then items
          else items.sortWith((left, right) => compareItems(left, right, orders) < 0)
        Cell.Utf8(ordered.iterator.map(_.value).mkString(separator.get))

    def spreadState(index: Int): SpreadState =
      SpreadState(spreadCounts(index), spreadMeans(index), spreadM2s(index))

    def addSpread(index: Int, value: Double): Unit =
      val next = spreadCounts(index) + 1L
      val mean = spreadMeans(index)
      val delta = value - mean
      val updatedMean = if spreadCounts(index) == 0L then value else mean + delta / next.toDouble
      val delta2 = value - updatedMean
      val m2 = if spreadCounts(index) == 0L then 0.0 else spreadM2s(index) + delta * delta2
      spreadCounts(index) = next
      spreadMeans(index) = updatedMean
      spreadM2s(index) = m2

    def spread(index: Int, sample: Boolean, root: Boolean): Cell =
      val count = spreadCounts(index)
      if count < (if sample then 2L else 1L) then Cell.Null
      else
        val variance = spreadM2s(index) / (if sample then (count - 1).toDouble else count.toDouble)
        val result = if root then math.sqrt(variance) else variance
        if result == 0.0 then Cell.Float64(0.0) else Cell.Float64(result)

    def addLong(index: Int, value: Long): Unit =
      if !seen(index) then seen(index) = true
      longSum(index) += value

    def addDouble(index: Int, value: Double): Unit =
      // First value is stored as-is so a leading -0.0 keeps its sign, like the kernels.
      if !seen(index) then
        seen(index) = true
        doubleSum(index) = value
      else doubleSum(index) += value

    def addDecimal(index: Int, high: Long, low: Long): Unit =
      val total = Decimal38.addHigh(decimalHigh(index), decimalLow(index), high, low)
      seen(index) = true
      decimalHigh(index) = total
      decimalLow(index) += low

    def minDecimal(index: Int, high: Long, low: Long): Unit =
      keep(
        index,
        Decimal38.compare(high, low, decimalHigh(index), decimalLow(index)) < 0,
      )(writeDecimal(index, high, low))

    def maxDecimal(index: Int, high: Long, low: Long): Unit =
      keep(
        index,
        Decimal38.compare(high, low, decimalHigh(index), decimalLow(index)) > 0,
      )(writeDecimal(index, high, low))

    private def writeDecimal(index: Int, high: Long, low: Long): Unit =
      decimalHigh(index) = high
      decimalLow(index) = low

    def minInt(index: Int, value: Int): Unit =
      keep(index, value < intMin(index))(intMin(index) = value)

    def maxInt(index: Int, value: Int): Unit =
      keep(index, value > intMax(index))(intMax(index) = value)

    def minLong(index: Int, value: Long): Unit =
      keep(index, value < longMin(index))(longMin(index) = value)

    def maxLong(index: Int, value: Long): Unit =
      keep(index, value > longMax(index))(longMax(index) = value)

    def minDouble(index: Int, value: Double): Unit =
      keep(index, FloatOrder.above(doubleMin(index), value))(doubleMin(index) = value)

    def maxDouble(index: Int, value: Double): Unit =
      keep(index, FloatOrder.above(value, doubleMax(index)))(doubleMax(index) = value)

    def minFloat(index: Int, value: Float): Unit =
      keep(index, FloatOrder.above(floatMin(index).toDouble, value.toDouble))(floatMin(index) =
        value,
      )

    def maxFloat(index: Int, value: Float): Unit =
      keep(index, FloatOrder.above(value.toDouble, floatMax(index).toDouble))(floatMax(index) =
        value,
      )

    def minText(index: Int, value: String): Unit =
      keep(index, TextRule.compare(value, textMin(index)) < 0)(textMin(index) = value)

    def maxText(index: Int, value: String): Unit =
      keep(index, TextRule.compare(value, textMax(index)) > 0)(textMax(index) = value)

    /** First value is stored. A later value replaces it only when `replace` is true. */
    private inline def keep(index: Int, replace: => Boolean)(write: => Unit): Unit =
      if !seen(index) then
        seen(index) = true
        write
      else if replace then write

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
            decimalCell(index, Decimal38.MaxPrecision, scale)
          case other => throw new IllegalArgumentException(s"sum of $other is not supported")

    private def decimalCell(index: Int, precision: Int, scale: Int): Cell =
      Decimal38.cell(precision, scale, decimalHigh(index), decimalLow(index))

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
        decimalCell(index, precision, scale)
      case ColumnKind.Date => Cell.Date(if least then intMin(index) else intMax(index))
      case ColumnKind.Timestamp =>
        Cell.Timestamp(if least then longMin(index) else longMax(index))
      case ColumnKind.Time => Cell.Time(if least then longMin(index) else longMax(index))
      case other => throw new IllegalArgumentException(s"measure $other does not aggregate")
