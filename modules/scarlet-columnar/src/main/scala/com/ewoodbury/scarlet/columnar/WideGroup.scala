package com.ewoodbury.scarlet.columnar

import java.util.Arrays

import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind, WideAggregate}

/**
 * Groups one int, long, or string column. A numeric measure emits count, sum, min, and max. A
 * string measure emits count, min, and max, and has no sum. `textMin` appends one more string min.
 *
 * One pass over each batch. A null key is dropped. A null measure increments count and does not
 * change sum, min, or max. A key whose measures are all null still emits a row, with those
 * aggregate columns null. Int sums widen to long. Long sums wrap. Float and double sums are
 * doubles. This does not build a list of values and it does not call `groupByKey`. Output order is
 * not a contract. Empty input emits no rows. `distinct` appends an exact distinct count and does
 * not change the aggregates already emitted.
 */
object WideGroup:

  def aggregate(
      batches: Seq[ColumnBatch],
      fields: Vector[ColumnField],
      key: Int,
      measure: Int,
      key2: Option[Int] = None,
      distinct: Option[Int] = None,
      textMin: Option[Int] = None,
      sum2: Option[Int] = None,
  ): (Vector[ColumnField], ColumnBatch) =
    val text = textKey(fields, key) || key2.exists(second => textKey(fields, second))
    val stringMeasure = textKey(fields, measure)
    WideAggregate.checkSum(fields, key, measure, key2, sum2)
    refuseSecond(fields, measure, stringMeasure, textMin)
    val built =
      if stringMeasure then
        WideGroupStrings.aggregate(batches, fields, key, measure, key2, textMin)
      else if text then WideGroupText.aggregate(batches, fields, key, measure, key2)
      else
        key2 match
          case Some(second) => WideGroupPair.aggregate(batches, fields, key, second, measure)
          case None => aggregateOne(batches, fields, key, measure)
    val summed = sum2 match
      case None => built
      case Some(ordinal) =>
        val batch = WideSecondSum.attach(built._2, batches, fields, key, ordinal)
        val full = WideAggregate
          .output(fields, key, measure, key2, None, textMin, Some(ordinal))
          .getOrElse {
            throw new IllegalArgumentException(
              s"column $ordinal of ${fields.map(_.kind)} is not a second sum",
            )
          }
        (full, batch)
    distinct match
      case None => summed
      case Some(ordinal) =>
        val full = WideAggregate
          .output(fields, key, measure, key2, Some(ordinal), textMin, sum2)
          .getOrElse {
            throw new IllegalArgumentException(
              s"column $ordinal of ${fields.map(_.kind)} is not a distinct count",
            )
          }
        val batch = WideDistinct.attach(summed._2, batches, fields, key, key2, ordinal)
        (full, batch)

  private def textKey(fields: Vector[ColumnField], ordinal: Int): Boolean =
    ordinal >= 0 && ordinal < fields.size && fields(ordinal).kind == ColumnKind.Utf8

  private def refuseSecond(
      fields: Vector[ColumnField],
      measure: Int,
      stringMeasure: Boolean,
      textMin: Option[Int],
  ): Unit =
    textMin.foreach { ordinal =>
      if (!stringMeasure) then
        throw new IllegalArgumentException("a second string min needs a string measure")
      if (ordinal == measure) then
        throw new IllegalArgumentException("a second string min needs another column")
      if (!textKey(fields, ordinal)) then
        throw new IllegalArgumentException("a second string min needs a string column")
    }

  /**
   * Direct-slot table size for live keys in `[low, high]` over `rows` input rows, or 0 to hash.
   * The span must stay under `rows + 64` (so the table is no larger than a hash table for the same
   * rows) and under 2^20 slots.
   */
  private def denseCap(low: Long, high: Long, rows: Int): Int =
    val span = high - low
    if (rows == 0 || low > high || span < 0L || span >= math.min(rows.toLong + 64L, 1L << 20))
    then 0
    else math.max(16, Integer.highestOneBit(span.toInt) << 1)

  private def aggregateOne(
      batches: Seq[ColumnBatch],
      fields: Vector[ColumnField],
      key: Int,
      measure: Int,
  ): (Vector[ColumnField], ColumnBatch) =
    val out = WideAggregate.output(fields, key, measure).getOrElse {
      throw new IllegalArgumentException(
        s"columns $key and $measure of ${fields.map(_.kind)} do not group",
      )
    }
    val batch = fields(key).kind match
      case ColumnKind.Int32 =>
        val table = new IntKeys(fields(measure).kind)
        table.absorb(batches, key, measure)
        table.emit()
      case ColumnKind.Int64 =>
        val table = new LongKeys(fields(measure).kind)
        table.absorb(batches, key, measure)
        table.emit()
      case other =>
        throw new IllegalArgumentException(s"group key $other is not int or long")
    (out, batch)

  private enum Family:
    case Ints, Longs, Doubles, Floats

  private def family(kind: ColumnKind): Family = kind match
    case ColumnKind.Int32 => Family.Ints
    case ColumnKind.Int64 => Family.Longs
    case ColumnKind.Float64 => Family.Doubles
    case ColumnKind.Float32 => Family.Floats
    case other => throw new IllegalArgumentException(s"measure $other does not aggregate")

  /**
   * Count, sum, min, and max for one numeric family, addressed by the same slot as the key table.
   * The other families stay empty, so a grow copies only the arrays that family notes.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private[columnar] final class Measures(kind: ColumnKind):
    private val familyKind = family(kind)
    private val keepInt = familyKind == Family.Ints
    private val keepLong = familyKind == Family.Longs
    private val keepDouble = familyKind == Family.Doubles
    private val keepFloat = familyKind == Family.Floats
    private val longSum = keepInt || keepLong
    private val doubleSum = keepDouble || keepFloat
    private var cap = 16
    private var counts = new Array[Long](cap)
    private var seen = new Array[Boolean](cap)
    private var longSums = longs(longSum, cap)
    private var doubleSums = doubles(doubleSum, cap)
    private var intMin = ints(keepInt, cap)
    private var intMax = ints(keepInt, cap)
    private var longMin = longs(keepLong, cap)
    private var longMax = longs(keepLong, cap)
    private var doubleMin = doubles(keepDouble, cap)
    private var doubleMax = doubles(keepDouble, cap)
    private var floatMin = floats(keepFloat, cap)
    private var floatMax = floats(keepFloat, cap)

    private def ints(keep: Boolean, width: Int): Array[Int] =
      if (keep) then new Array[Int](width) else Array.empty[Int]

    private def longs(keep: Boolean, width: Int): Array[Long] =
      if (keep) then new Array[Long](width) else Array.empty[Long]

    private def doubles(keep: Boolean, width: Int): Array[Double] =
      if (keep) then new Array[Double](width) else Array.empty[Double]

    private def floats(keep: Boolean, width: Int): Array[Float] =
      if (keep) then new Array[Float](width) else Array.empty[Float]

    def count(slot: Int): Unit = counts(slot) += 1L

    def noteInt(slot: Int, value: Int): Unit =
      if (!seen(slot)) then
        seen(slot) = true
        intMin(slot) = value
        intMax(slot) = value
        longSums(slot) = value.toLong
      else
        if (value < intMin(slot)) then intMin(slot) = value
        if (value > intMax(slot)) then intMax(slot) = value
        longSums(slot) += value.toLong

    def noteLong(slot: Int, value: Long): Unit =
      if (!seen(slot)) then
        seen(slot) = true
        longMin(slot) = value
        longMax(slot) = value
        longSums(slot) = value
      else
        if (value < longMin(slot)) then longMin(slot) = value
        if (value > longMax(slot)) then longMax(slot) = value
        longSums(slot) += value

    def noteDouble(slot: Int, value: Double): Unit =
      if (!seen(slot)) then
        seen(slot) = true
        doubleMin(slot) = value
        doubleMax(slot) = value
        doubleSums(slot) = value
      else
        if (value < doubleMin(slot)) then doubleMin(slot) = value
        if (value > doubleMax(slot)) then doubleMax(slot) = value
        doubleSums(slot) += value

    def noteFloat(slot: Int, value: Float): Unit =
      if (!seen(slot)) then
        seen(slot) = true
        floatMin(slot) = value
        floatMax(slot) = value
        doubleSums(slot) = value.toDouble
      else
        if (value < floatMin(slot)) then floatMin(slot) = value
        if (value > floatMax(slot)) then floatMax(slot) = value
        doubleSums(slot) += value.toDouble

    /**
     * Moves live accumulators into the grown key table. `mapping(old)` is the new slot, or `-1`.
     */
    def reindex(mapping: Array[Int], oldCap: Int, next: Int): Unit =
      val nextCounts = new Array[Long](next)
      val nextSeen = new Array[Boolean](next)
      val nextLongSums = longs(longSum, next)
      val nextDoubleSums = doubles(doubleSum, next)
      val nextIntMin = ints(keepInt, next)
      val nextIntMax = ints(keepInt, next)
      val nextLongMin = longs(keepLong, next)
      val nextLongMax = longs(keepLong, next)
      val nextDoubleMin = doubles(keepDouble, next)
      val nextDoubleMax = doubles(keepDouble, next)
      val nextFloatMin = floats(keepFloat, next)
      val nextFloatMax = floats(keepFloat, next)
      var row = 0
      while (row < oldCap) {
        val at = mapping(row)
        if (at >= 0) then
          nextCounts(at) = counts(row)
          nextSeen(at) = seen(row)
          if (longSum) then nextLongSums(at) = longSums(row)
          if (doubleSum) then nextDoubleSums(at) = doubleSums(row)
          if (keepInt) then
            nextIntMin(at) = intMin(row)
            nextIntMax(at) = intMax(row)
          if (keepLong) then
            nextLongMin(at) = longMin(row)
            nextLongMax(at) = longMax(row)
          if (keepDouble) then
            nextDoubleMin(at) = doubleMin(row)
            nextDoubleMax(at) = doubleMax(row)
          if (keepFloat) then
            nextFloatMin(at) = floatMin(row)
            nextFloatMax(at) = floatMax(row)
        row += 1
      }
      cap = next
      counts = nextCounts
      seen = nextSeen
      longSums = nextLongSums
      doubleSums = nextDoubleSums
      intMin = nextIntMin
      intMax = nextIntMax
      longMin = nextLongMin
      longMax = nextLongMax
      doubleMin = nextDoubleMin
      doubleMax = nextDoubleMax
      floatMin = nextFloatMin
      floatMax = nextFloatMax

    def columns(slots: Array[Int]): IndexedSeq[Column] =
      val rows = slots.length
      val outCounts = new Array[Long](rows)
      val present = new Array[Boolean](rows)
      var row = 0
      while (row < rows) {
        val slot = slots(row)
        outCounts(row) = counts(slot)
        present(row) = seen(slot)
        row += 1
      }
      val validity = Validity.pack(rows, at => present(at))
      val countColumn = Int64Column.of(outCounts, Validity.allValid(rows), rows)
      Vector(
        countColumn,
        sumColumn(slots, validity),
        minColumn(slots, validity),
        maxColumn(slots, validity),
      )

    private def sumColumn(slots: Array[Int], validity: Validity): Column =
      val rows = slots.length
      familyKind match
        case Family.Ints | Family.Longs =>
          val values = new Array[Long](rows)
          copyLong(slots, longSums, values)
          Int64Column.of(values, validity, rows)
        case Family.Doubles | Family.Floats =>
          val values = new Array[Double](rows)
          copyDouble(slots, doubleSums, values)
          Float64Column.of(values, validity, rows)

    private def minColumn(slots: Array[Int], validity: Validity): Column =
      dense(slots, validity, minimum = true)

    private def maxColumn(slots: Array[Int], validity: Validity): Column =
      dense(slots, validity, minimum = false)

    private def dense(slots: Array[Int], validity: Validity, minimum: Boolean): Column =
      val rows = slots.length
      familyKind match
        case Family.Ints =>
          val values = new Array[Int](rows)
          copyInt(slots, if (minimum) then intMin else intMax, values)
          Int32Column.of(values, validity, rows)
        case Family.Longs =>
          val values = new Array[Long](rows)
          copyLong(slots, if (minimum) then longMin else longMax, values)
          Int64Column.of(values, validity, rows)
        case Family.Doubles =>
          val values = new Array[Double](rows)
          copyDouble(slots, if (minimum) then doubleMin else doubleMax, values)
          Float64Column.of(values, validity, rows)
        case Family.Floats =>
          val values = new Array[Float](rows)
          copyFloat(slots, if (minimum) then floatMin else floatMax, values)
          Float32Column.of(values, validity, rows)

    private def copyInt(slots: Array[Int], source: Array[Int], into: Array[Int]): Unit =
      var row = 0
      while (row < slots.length) {
        into(row) = source(slots(row))
        row += 1
      }

    private def copyLong(slots: Array[Int], source: Array[Long], into: Array[Long]): Unit =
      var row = 0
      while (row < slots.length) {
        into(row) = source(slots(row))
        row += 1
      }

    private def copyDouble(slots: Array[Int], source: Array[Double], into: Array[Double]): Unit =
      var row = 0
      while (row < slots.length) {
        into(row) = source(slots(row))
        row += 1
      }

    private def copyFloat(slots: Array[Int], source: Array[Float], into: Array[Float]): Unit =
      var row = 0
      while (row < slots.length) {
        into(row) = source(slots(row))
        row += 1
      }

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private final class IntKeys(measureKind: ColumnKind):
    private val measures = new Measures(measureKind)
    private var cap = 16
    private var keys = new Array[Int](cap)
    private var used = new Array[Boolean](cap)
    private var size = 0

    def absorb(batches: Seq[ColumnBatch], key: Int, measure: Int): Unit =
      densify(batches, key)
      measureKind match
        case ColumnKind.Int32 => absorbInts(batches, key, measure)
        case ColumnKind.Int64 => absorbLongs(batches, key, measure)
        case ColumnKind.Float64 => absorbDoubles(batches, key, measure)
        case ColumnKind.Float32 => absorbFloats(batches, key, measure)
        case other => throw new IllegalArgumentException(s"measure $other does not aggregate")

    def emit(): ColumnBatch =
      val rows = size
      val outKeys = new Array[Int](rows)
      val slots = new Array[Int](rows)
      var cursor = 0
      var index = 0
      while (index < cap) {
        if (used(index)) then
          outKeys(cursor) = keys(index)
          slots(cursor) = index
          cursor += 1
        index += 1
      }
      val keyColumn = Int32Column.of(outKeys, Validity.allValid(rows), rows)
      val rest = measures.columns(slots)
      val columns = keyColumn +: rest
      new ColumnBatch(columns.map(_.logicalType), columns, rows)

    private def absorbInts(batches: Seq[ColumnBatch], key: Int, measure: Int): Unit =
      batches.foreach { batch =>
        val keyColumn = intColumn(batch, key)
        val measureColumn = intColumn(batch, measure)
        var row = 0
        while (row < batch.length) {
          if (Validity.isSet(keyColumn.validity.words, row)) then
            val slot = slotOf(keyColumn.values(row))
            measures.count(slot)
            if (Validity.isSet(measureColumn.validity.words, row)) then
              measures.noteInt(slot, measureColumn.values(row))
          row += 1
        }
      }

    private def absorbLongs(batches: Seq[ColumnBatch], key: Int, measure: Int): Unit =
      batches.foreach { batch =>
        val keyColumn = intColumn(batch, key)
        val measureColumn = longColumn(batch, measure)
        var row = 0
        while (row < batch.length) {
          if (Validity.isSet(keyColumn.validity.words, row)) then
            val slot = slotOf(keyColumn.values(row))
            measures.count(slot)
            if (Validity.isSet(measureColumn.validity.words, row)) then
              measures.noteLong(slot, measureColumn.values(row))
          row += 1
        }
      }

    private def absorbDoubles(batches: Seq[ColumnBatch], key: Int, measure: Int): Unit =
      batches.foreach { batch =>
        val keyColumn = intColumn(batch, key)
        val measureColumn = doubleColumn(batch, measure)
        var row = 0
        while (row < batch.length) {
          if (Validity.isSet(keyColumn.validity.words, row)) then
            val slot = slotOf(keyColumn.values(row))
            measures.count(slot)
            if (Validity.isSet(measureColumn.validity.words, row)) then
              measures.noteDouble(slot, measureColumn.values(row))
          row += 1
        }
      }

    private def absorbFloats(batches: Seq[ColumnBatch], key: Int, measure: Int): Unit =
      batches.foreach { batch =>
        val keyColumn = intColumn(batch, key)
        val measureColumn = floatColumn(batch, measure)
        var row = 0
        while (row < batch.length) {
          if (Validity.isSet(keyColumn.validity.words, row)) then
            val slot = slotOf(keyColumn.values(row))
            measures.count(slot)
            if (Validity.isSet(measureColumn.validity.words, row)) then
              measures.noteFloat(slot, measureColumn.values(row))
          row += 1
        }
      }

    private var dense = false
    private var base = 0L

    /** False when every 64th live key already spans `limit` or more (a cheap early refusal). */
    private def sampled(batches: Seq[ColumnBatch], key: Int, limit: Long): Boolean =
      var low = Long.MaxValue
      var high = Long.MinValue
      batches.foreach { batch =>
        val column = intColumn(batch, key)
        Range(0, batch.length, 64).foreach { row =>
          if (column.isValid(row)) then
            low = math.min(low, column.values(row).toLong)
            high = math.max(high, column.values(row).toLong)
        }
      }
      low > high || (high - low >= 0L && high - low < limit)

    /** Switches to direct `key - base` slots when the live key span is narrow (see `denseCap`). */
    private def densify(batches: Seq[ColumnBatch], key: Int): Unit =
      var low = Long.MaxValue
      var high = Long.MinValue
      val rows = batches.iterator.map(_.length).sum
      val limit = math.min(rows.toLong + 64L, 1L << 20)
      val each = batches.iterator
      var narrow = sampled(batches, key, limit)
      while (each.hasNext && narrow) {
        val batch = each.next()
        val column = intColumn(batch, key)
        val words = column.validity.words
        val values = column.values
        var row = 0
        while (row < batch.length && narrow) {
          if (Validity.isSet(words, row)) then
            val value = values(row).toLong
            if (value < low) then low = value
            if (value > high) then high = value
          row += 1
          if ((row & 255) == 0) then
            narrow = low > high || (high - low >= 0L && high - low < limit)
        }
      }
      val next = if (narrow) then denseCap(low, high, rows) else 0
      if (next > 0) then
        measures.reindex(Array.fill(cap)(-1), cap, next)
        cap = next
        keys = new Array[Int](cap)
        used = new Array[Boolean](cap)
        base = low
        dense = true

    private def slotOf(key: Int): Int =
      if (dense) then
        val at = (key - base).toInt
        if (!used(at)) then
          used(at) = true
          keys(at) = key
          size += 1
        at
      else
        if ((size + 1) * 10 > cap * 7) then grow()
        place(key)

    private def place(key: Int): Int =
      var index = mix(key) & (cap - 1)
      while (used(index) && keys(index) != key) {
        index = (index + 1) & (cap - 1)
      }
      if (!used(index)) then
        used(index) = true
        keys(index) = key
        size += 1
      index

    private def grow(): Unit =
      val oldCap = cap
      val oldKeys = keys
      val oldUsed = used
      val mapping = new Array[Int](oldCap)
      Arrays.fill(mapping, -1)
      cap *= 2
      keys = new Array[Int](cap)
      used = new Array[Boolean](cap)
      size = 0
      var row = 0
      while (row < oldCap) {
        if (oldUsed(row)) then mapping(row) = place(oldKeys(row))
        row += 1
      }
      measures.reindex(mapping, oldCap, cap)

    private def mix(key: Int): Int =
      val mixed = key * 0x9e3779b9
      mixed ^ (mixed >>> 16)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private final class LongKeys(measureKind: ColumnKind):
    private val measures = new Measures(measureKind)
    private var cap = 16
    private var keys = new Array[Long](cap)
    private var used = new Array[Boolean](cap)
    private var size = 0

    def absorb(batches: Seq[ColumnBatch], key: Int, measure: Int): Unit =
      densify(batches, key)
      measureKind match
        case ColumnKind.Int32 => absorbInts(batches, key, measure)
        case ColumnKind.Int64 => absorbLongs(batches, key, measure)
        case ColumnKind.Float64 => absorbDoubles(batches, key, measure)
        case ColumnKind.Float32 => absorbFloats(batches, key, measure)
        case other => throw new IllegalArgumentException(s"measure $other does not aggregate")

    def emit(): ColumnBatch =
      val rows = size
      val outKeys = new Array[Long](rows)
      val slots = new Array[Int](rows)
      var cursor = 0
      var index = 0
      while (index < cap) {
        if (used(index)) then
          outKeys(cursor) = keys(index)
          slots(cursor) = index
          cursor += 1
        index += 1
      }
      val keyColumn = Int64Column.of(outKeys, Validity.allValid(rows), rows)
      val rest = measures.columns(slots)
      val columns = keyColumn +: rest
      new ColumnBatch(columns.map(_.logicalType), columns, rows)

    private def absorbInts(batches: Seq[ColumnBatch], key: Int, measure: Int): Unit =
      batches.foreach { batch =>
        val keyColumn = longColumn(batch, key)
        val measureColumn = intColumn(batch, measure)
        var row = 0
        while (row < batch.length) {
          if (Validity.isSet(keyColumn.validity.words, row)) then
            val slot = slotOf(keyColumn.values(row))
            measures.count(slot)
            if (Validity.isSet(measureColumn.validity.words, row)) then
              measures.noteInt(slot, measureColumn.values(row))
          row += 1
        }
      }

    private def absorbLongs(batches: Seq[ColumnBatch], key: Int, measure: Int): Unit =
      batches.foreach { batch =>
        val keyColumn = longColumn(batch, key)
        val measureColumn = longColumn(batch, measure)
        var row = 0
        while (row < batch.length) {
          if (Validity.isSet(keyColumn.validity.words, row)) then
            val slot = slotOf(keyColumn.values(row))
            measures.count(slot)
            if (Validity.isSet(measureColumn.validity.words, row)) then
              measures.noteLong(slot, measureColumn.values(row))
          row += 1
        }
      }

    private def absorbDoubles(batches: Seq[ColumnBatch], key: Int, measure: Int): Unit =
      batches.foreach { batch =>
        val keyColumn = longColumn(batch, key)
        val measureColumn = doubleColumn(batch, measure)
        var row = 0
        while (row < batch.length) {
          if (Validity.isSet(keyColumn.validity.words, row)) then
            val slot = slotOf(keyColumn.values(row))
            measures.count(slot)
            if (Validity.isSet(measureColumn.validity.words, row)) then
              measures.noteDouble(slot, measureColumn.values(row))
          row += 1
        }
      }

    private def absorbFloats(batches: Seq[ColumnBatch], key: Int, measure: Int): Unit =
      batches.foreach { batch =>
        val keyColumn = longColumn(batch, key)
        val measureColumn = floatColumn(batch, measure)
        var row = 0
        while (row < batch.length) {
          if (Validity.isSet(keyColumn.validity.words, row)) then
            val slot = slotOf(keyColumn.values(row))
            measures.count(slot)
            if (Validity.isSet(measureColumn.validity.words, row)) then
              measures.noteFloat(slot, measureColumn.values(row))
          row += 1
        }
      }

    private var dense = false
    private var base = 0L

    /** False when every 64th live key already spans `limit` or more (a cheap early refusal). */
    private def sampled(batches: Seq[ColumnBatch], key: Int, limit: Long): Boolean =
      var low = Long.MaxValue
      var high = Long.MinValue
      batches.foreach { batch =>
        val column = longColumn(batch, key)
        Range(0, batch.length, 64).foreach { row =>
          if (column.isValid(row)) then
            low = math.min(low, column.values(row).toLong)
            high = math.max(high, column.values(row).toLong)
        }
      }
      low > high || (high - low >= 0L && high - low < limit)

    /** Switches to direct `key - base` slots when the live key span is narrow (see `denseCap`). */
    private def densify(batches: Seq[ColumnBatch], key: Int): Unit =
      var low = Long.MaxValue
      var high = Long.MinValue
      val rows = batches.iterator.map(_.length).sum
      val limit = math.min(rows.toLong + 64L, 1L << 20)
      val each = batches.iterator
      var narrow = sampled(batches, key, limit)
      while (each.hasNext && narrow) {
        val batch = each.next()
        val column = longColumn(batch, key)
        val words = column.validity.words
        val values = column.values
        var row = 0
        while (row < batch.length && narrow) {
          if (Validity.isSet(words, row)) then
            val value = values(row).toLong
            if (value < low) then low = value
            if (value > high) then high = value
          row += 1
          if ((row & 255) == 0) then
            narrow = low > high || (high - low >= 0L && high - low < limit)
        }
      }
      val next = if (narrow) then denseCap(low, high, rows) else 0
      if (next > 0) then
        measures.reindex(Array.fill(cap)(-1), cap, next)
        cap = next
        keys = new Array[Long](cap)
        used = new Array[Boolean](cap)
        base = low
        dense = true

    private def slotOf(key: Long): Int =
      if (dense) then
        val at = (key - base).toInt
        if (!used(at)) then
          used(at) = true
          keys(at) = key
          size += 1
        at
      else
        if ((size + 1) * 10 > cap * 7) then grow()
        place(key)

    private def place(key: Long): Int =
      var index = mix(key) & (cap - 1)
      while (used(index) && keys(index) != key) {
        index = (index + 1) & (cap - 1)
      }
      if (!used(index)) then
        used(index) = true
        keys(index) = key
        size += 1
      index

    private def grow(): Unit =
      val oldCap = cap
      val oldKeys = keys
      val oldUsed = used
      val mapping = new Array[Int](oldCap)
      Arrays.fill(mapping, -1)
      cap *= 2
      keys = new Array[Long](cap)
      used = new Array[Boolean](cap)
      size = 0
      var row = 0
      while (row < oldCap) {
        if (oldUsed(row)) then mapping(row) = place(oldKeys(row))
        row += 1
      }
      measures.reindex(mapping, oldCap, cap)

    private def mix(key: Long): Int =
      val mixed = key * 0x9e3779b97f4a7c15L
      val folded = mixed ^ (mixed >>> 32)
      folded.toInt

  private def intColumn(batch: ColumnBatch, ordinal: Int): Int32Column =
    columnAt(batch, ordinal) match
      case column: Int32Column => column
      case other =>
        throw new IllegalStateException(s"column $ordinal is ${other.logicalType}, expected Int32")

  private def longColumn(batch: ColumnBatch, ordinal: Int): Int64Column =
    columnAt(batch, ordinal) match
      case column: Int64Column => column
      case other =>
        throw new IllegalStateException(s"column $ordinal is ${other.logicalType}, expected Int64")

  private def doubleColumn(batch: ColumnBatch, ordinal: Int): Float64Column =
    columnAt(batch, ordinal) match
      case column: Float64Column => column
      case other =>
        throw new IllegalStateException(
          s"column $ordinal is ${other.logicalType}, expected Float64",
        )

  private def floatColumn(batch: ColumnBatch, ordinal: Int): Float32Column =
    columnAt(batch, ordinal) match
      case column: Float32Column => column
      case other =>
        throw new IllegalStateException(
          s"column $ordinal is ${other.logicalType}, expected Float32",
        )

  private def columnAt(batch: ColumnBatch, ordinal: Int): Column =
    require(
      ordinal >= 0 && ordinal < batch.columns.size,
      s"column $ordinal outside width ${batch.columns.size}",
    )
    batch.columns(ordinal)
