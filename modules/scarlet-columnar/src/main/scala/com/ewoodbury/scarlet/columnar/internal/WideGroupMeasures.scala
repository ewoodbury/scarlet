package com.ewoodbury.scarlet.columnar.internal

import scala.reflect.ClassTag

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{DecimalRules, TextRule}

/**
 * Count, sum, min, and max for one numeric family, addressed by the same slot as the key table.
 * The other families stay empty, so a grow copies only the arrays that family notes.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[columnar] final class Measures(
    kind: ColumnKind,
    keepPresent: Boolean = false,
    minOnly: Boolean = false,
):
  private enum Family:
    case Ints, Longs, Doubles, Floats, Strings

  /**
   * Date reuses the int accumulators. Timestamp, Time, and a decimal reuse the long accumulators.
   * Timestamp and Time are not summed. A decimal sum refuses a 19th digit.
   */
  private val familyKind = kind match
    case ColumnKind.Int32 | ColumnKind.Date => Family.Ints
    case ColumnKind.Int64 | ColumnKind.Timestamp | ColumnKind.Time | ColumnKind.Decimal(_, _) =>
      Family.Longs
    case ColumnKind.Float64 => Family.Doubles
    case ColumnKind.Float32 => Family.Floats
    case ColumnKind.Utf8 => Family.Strings
    case other => throw new IllegalArgumentException(s"measure $other does not aggregate")
  private val (decimal, decimalPrecision, decimalScale) = kind match
    case ColumnKind.Decimal(precision, scale) => (true, precision, scale)
    case _ => (false, 0, 0)
  private var wantMin = true
  private var wantMax = !minOnly
  private var sumWanted = !minOnly
  private val keepInt = familyKind == Family.Ints
  private val keepLong = familyKind == Family.Longs
  private val keepDouble = familyKind == Family.Doubles
  private val keepFloat = familyKind == Family.Floats
  private val keepText = familyKind == Family.Strings
  private val longSum = keepInt || keepLong
  private val doubleSum = keepDouble || keepFloat
  private var cap = 16
  private var counts = new Array[Long](cap)
  private var seen = new Array[Boolean](cap)
  private var presents = empty[Long](keepPresent, cap)
  private var longSums = empty[Long](longSum && sumWanted, cap)
  private var doubleSums = empty[Double](doubleSum && sumWanted, cap)
  private var intMin = empty[Int](keepInt, cap)
  private var intMax = empty[Int](keepInt && wantMax, cap)
  private var longMin = empty[Long](keepLong, cap)
  private var longMax = empty[Long](keepLong && wantMax, cap)
  private var doubleMin = empty[Double](keepDouble, cap)
  private var doubleMax = empty[Double](keepDouble && wantMax, cap)
  private var floatMin = empty[Float](keepFloat, cap)
  private var floatMax = empty[Float](keepFloat && wantMax, cap)
  private var textMin = empty[String](keepText, cap)
  private var textMax = empty[String](keepText && wantMax, cap)

  private inline def empty[A](keep: Boolean, width: Int)(using ClassTag[A]): Array[A] =
    if (keep) then new Array[A](width) else Array.empty[A]

  /** A min, max, or present of a decimal must not add, or a 19th digit would refuse the min. */
  def skipSum(): Unit =
    sumWanted = false
    longSums = Array.emptyLongArray
    doubleSums = Array.emptyDoubleArray

  /**
   * Maintains only the aggregates asked for: no sum, no min, or no max drops that accumulator's
   * work and storage, so a lone min or a lone sum never pays for the rest.
   */
  def restrict(sum: Boolean, min: Boolean, max: Boolean): Unit =
    if (!sum) then skipSum()
    if (!min) then
      wantMin = false
      emptyMin()
    if (!max) then
      wantMax = false
      emptyMax()

  private def emptyMin(): Unit =
    intMin = Array.emptyIntArray
    longMin = Array.emptyLongArray
    doubleMin = Array.emptyDoubleArray
    floatMin = Array.emptyFloatArray
    textMin = Array.empty[String]

  private def emptyMax(): Unit =
    intMax = Array.emptyIntArray
    longMax = Array.emptyLongArray
    doubleMax = Array.emptyDoubleArray
    floatMax = Array.emptyFloatArray
    textMax = Array.empty[String]

  private var countOnly = false

  /** No accumulator of this column is read, so only the row count is kept. */
  def onlyCount(): Unit =
    countOnly = true
    longSums = Array.emptyLongArray
    doubleSums = Array.emptyDoubleArray
    intMin = Array.emptyIntArray
    intMax = Array.emptyIntArray
    longMin = Array.emptyLongArray
    longMax = Array.emptyLongArray
    doubleMin = Array.emptyDoubleArray
    doubleMax = Array.emptyDoubleArray
    floatMin = Array.emptyFloatArray
    floatMax = Array.emptyFloatArray
    textMin = Array.empty[String]
    textMax = Array.empty[String]

  // No long sum is further from zero than this. Negative when another path has added since.
  private var sumBound = 0L

  /** Group slots this side has room for. */
  def capacity: Int = cap

  /**
   * [[take]] for slots already found, so no key table grows while the rows are read. `tally`
   * counts the same slots.
   */
  def takeFound(batch: ColumnBatch, ordinal: Int, found: Array[Int], tally: SlotTally): Unit =
    val rows = batch.length
    if countOnly && tally.usable then countFound(tally, notes = false)
    else if countOnly || !longSum || !sumWanted || wantMin || wantMax then
      take(batch, ordinal)(found(_))
    else
      val added = WideGroup.columnAt(batch, ordinal) match
        case column if !Validity.livePresent(column.validity, rows) => false
        case column: DecimalColumn if decimal =>
          addLongs(column.values, found, rows, tally, DecimalGroup.MaxSum)
        case column: Int64Column if keepLong && !decimal =>
          addLongs(column.values, found, rows, tally, Long.MaxValue)
        case column: Int32Column if keepInt && tally.usable =>
          val next = DecimalGroup.reach(held, 1L << 31, rows, Long.MaxValue)
          if next >= 0L then
            tally.addInts(column.values, longSums)
            countFound(tally, notes = true)
            sumBound = next
          next >= 0L
        case _ => false
      if !added then take(batch, ordinal)(found(_))

  private def held: Long =
    if sumBound >= 0L then sumBound else DecimalGroup.magnitude(longSums, cap)

  /** Adds present values, or nothing when some sum might then pass `limit`. */
  private def addLongs(
      values: Array[Long],
      found: Array[Int],
      rows: Int,
      tally: SlotTally,
      limit: Long,
  ): Boolean =
    val next = DecimalGroup.reach(held, DecimalGroup.magnitude(values, rows), rows, limit)
    if next >= 0L then
      if tally.usable then
        tally.add(values, longSums)
        countFound(tally, notes = true)
      else
        DecimalGroup.addAll(values, found, rows, counts, seen, longSums)
        if keepPresent then DecimalGroup.countAll(found, rows, presents)
      sumBound = next
    next >= 0L

  /** Counts a batch's rows by slot; `notes` when each of them also had a value. */
  private def countFound(tally: SlotTally, notes: Boolean): Unit =
    val rowsOf = tally.counts
    var slot = 0
    while slot < rowsOf.length do
      val more = rowsOf(slot)
      if more > 0 then
        counts(slot) += more
        if notes then
          seen(slot) = true
          if keepPresent then presents(slot) += more
      slot += 1

  /** Decimal sums read the scaled long; int and long loops stay in [[rows]]. */
  inline def take(batch: ColumnBatch, ordinal: Int)(inline slotAt: Int => Int): Unit =
    sumBound = -1L
    if (countOnly) then
      var row = 0
      while (row < batch.length) {
        val slot = slotAt(row)
        if (slot >= 0) then counts(slot) += 1L
        row += 1
      }
    else if (decimal) then
      DecimalGroup.rows(
        batch,
        ordinal,
        counts,
        seen,
        longMin,
        longMax,
        longSums,
        presents,
        keepPresent,
        sumWanted,
        wantMin,
        wantMax,
      )(slotAt)
    else rows(batch, ordinal)(slotAt)

  /**
   * Counts each row of `batch` whose `slotAt(row)` is a slot and notes its measure from column
   * `ordinal`; a null measure counts only. One loop per family keeps the row loop monomorphic.
   */
  inline def rows(batch: ColumnBatch, ordinal: Int)(inline slotAt: Int => Int): Unit =
    familyKind match
      case Family.Ints =>
        val column = WideGroup.intColumn(batch, ordinal)
        eachRow(column.values, column.validity.words, batch.length)(slotAt)((s, v) =>
          noteInt(s, v),
        )
      case Family.Longs =>
        val column = WideGroup.longColumn(batch, ordinal)
        eachRow(column.values, column.validity.words, batch.length)(slotAt)((s, v) =>
          noteLong(s, v),
        )
      case Family.Doubles =>
        val column = WideGroup.doubleColumn(batch, ordinal)
        eachRow(column.values, column.validity.words, batch.length)(slotAt)((s, v) =>
          noteDouble(s, v),
        )
      case Family.Floats =>
        val column = WideGroup.floatColumn(batch, ordinal)
        eachRow(column.values, column.validity.words, batch.length)(slotAt)((s, v) =>
          noteFloat(s, v),
        )
      case Family.Strings =>
        noteTexts(batch, ordinal)(slotAt)

  /**
   * Adds column `ordinal` into slot 0. The caller is a global sum, so this does not track min or
   * max and does not call a slot function. Nulls still count. A column that never presents stays
   * an unseen sum. Decimal sums stay on [[take]] so a 19th digit still refuses.
   */
  def sumIntoZero(batch: ColumnBatch, ordinal: Int): Unit =
    sumBound = -1L
    if decimal || !sumWanted then take(batch, ordinal)(_ => 0)
    else
      val length = batch.length
      familyKind match
        case Family.Ints =>
          val column = WideGroup.intColumn(batch, ordinal)
          longSums(0) =
            foldLong(column.validity.words, length, longSums(0))(row => column.values(row).toLong)
        case Family.Longs =>
          val column = WideGroup.longColumn(batch, ordinal)
          longSums(0) =
            foldLong(column.validity.words, length, longSums(0))(row => column.values(row))
        case Family.Floats =>
          val column = WideGroup.floatColumn(batch, ordinal)
          doubleSums(0) = foldDouble(column.validity.words, length, doubleSums(0))(row =>
            column.values(row).toDouble,
          )
        case Family.Doubles =>
          val column = WideGroup.doubleColumn(batch, ordinal)
          doubleSums(0) =
            foldDouble(column.validity.words, length, doubleSums(0))(row => column.values(row))
        case Family.Strings =>
          take(batch, ordinal)(_ => 0)

  /** A `Long` add that refuses signed overflow instead of wrapping. */
  private inline def checkedAdd(current: Long, value: Long): Long =
    val total = current + value
    if (((total ^ current) & (total ^ value)) < 0L) then
      throw new IllegalArgumentException("sum overflows 64-bit integer")
    total

  /** Present rows add into a long sum. An all-present prefix skips the bitmap test. */
  private inline def foldLong(words: Array[Long], length: Int, current: Long)(
      inline at: Int => Long,
  ): Long =
    var sum = current
    if length > 0 && Validity.livePresent(words, length) then
      var row = 0
      while row < length do
        sum = checkedAdd(sum, at(row))
        row += 1
      seen(0) = true
    else
      var row = 0
      var any = seen(0)
      while row < length do
        if Validity.isSet(words, row) then
          sum = checkedAdd(sum, at(row))
          any = true
        row += 1
      seen(0) = any
    counts(0) += length.toLong
    sum

  /** Present rows add into a double sum. An all-present prefix skips the bitmap test. */
  private inline def foldDouble(words: Array[Long], length: Int, current: Double)(
      inline at: Int => Double,
  ): Double =
    var sum = current
    if length > 0 && Validity.livePresent(words, length) then
      var row = 0
      while row < length do
        sum += at(row)
        row += 1
      seen(0) = true
    else
      var row = 0
      var any = seen(0)
      while row < length do
        if Validity.isSet(words, row) then
          sum += at(row)
          any = true
        row += 1
      seen(0) = any
    counts(0) += length.toLong
    sum

  private inline def eachRow[A](values: Array[A], words: Array[Long], length: Int)(
      inline slotAt: Int => Int,
  )(inline note: (Int, A) => Unit): Unit =
    var row = 0
    while row < length do
      val slot = slotAt(row)
      if slot >= 0 then
        counts(slot) += 1L
        if Validity.isSet(words, row) then
          note(slot, values(row))
          if keepPresent then presents(slot) += 1L
      row += 1

  /**
   * The first pass inserts every key so a later grow cannot move a slot whose winning string was
   * already stored. Each group compares only the extremes it asked for, against the string itself;
   * the dictionary is never ranked.
   */
  /**
   * `TextRule.compare` stays behind a non-inline call: an inline expansion would materialize the
   * `core.internal` package object, which has no class file.
   */
  private def textCompare(left: String, right: String): Int = TextRule.compare(left, right)

  private inline def noteTexts(batch: ColumnBatch, ordinal: Int)(
      inline slotAt: Int => Int,
  ): Unit =
    val column = WideGroupText.textColumn(batch, ordinal)
    val words = column.validity.words
    val codes = column.codes
    val dictionary = column.dictionary
    val rows = batch.length
    var row = 0
    while (row < rows) {
      val _ = slotAt(row)
      row += 1
    }
    val minHeld = new Array[String](cap)
    val maxHeld = new Array[String](cap)
    val held = new Array[Boolean](cap)
    val hadBefore = seen.clone()
    row = 0
    while (row < rows) {
      val slot = slotAt(row)
      if (slot >= 0) then
        counts(slot) += 1L
        if (Validity.isSet(words, row)) then
          val text = dictionary(codes(row))
          if (!held(slot)) then
            held(slot) = true
            seen(slot) = true
            if (wantMin) then minHeld(slot) = text
            if (wantMax) then maxHeld(slot) = text
          else
            if (wantMin && textCompare(text, minHeld(slot)) < 0) then minHeld(slot) = text
            if (wantMax && textCompare(text, maxHeld(slot)) > 0) then maxHeld(slot) = text
          if (keepPresent) then presents(slot) += 1L
      row += 1
    }
    var slot = 0
    while (slot < cap) {
      if (held(slot)) then
        // A later batch only refines the extreme kept from earlier batches.
        if (wantMin) then
          textMin(slot) =
            if (!hadBefore(slot) || textCompare(minHeld(slot), textMin(slot)) < 0) then
              minHeld(slot)
            else textMin(slot)
        if (wantMax) then
          textMax(slot) =
            if (!hadBefore(slot) || textCompare(maxHeld(slot), textMax(slot)) > 0) then
              maxHeld(slot)
            else textMax(slot)
      slot += 1
    }

  def count(slot: Int): Unit = counts(slot) += 1L

  /** An int or long value as a long. */
  def noteBits(slot: Int, value: Long): Unit =
    sumBound = -1L
    if (keepInt) then noteInt(slot, value.toInt) else noteLong(slot, value)

  /**
   * Adds `other`'s slot `from` into `into`. Int and long families only: the wanted extremes are
   * noted and the other slot's sum is added with an overflow check.
   */
  def merge(other: Measures, from: Int, into: Int): Unit =
    require(!decimal && !countOnly && longSum, "only int and long measures merge")
    counts(into) += other.counts(from)
    if (keepPresent) then presents(into) += other.presents(from)
    if (other.seen(from)) then
      val low =
        if (wantMin) then if (keepInt) then other.intMin(from).toLong else other.longMin(from)
        else 0L
      val high =
        if (wantMax) then if (keepInt) then other.intMax(from).toLong else other.longMax(from)
        else 0L
      if (!seen(into)) then
        seen(into) = true
        if (wantMin) then if (keepInt) then intMin(into) = low.toInt else longMin(into) = low
        if (wantMax) then if (keepInt) then intMax(into) = high.toInt else longMax(into) = high
      else
        if (wantMin) then
          if (keepInt) then
            if (low.toInt < intMin(into)) then intMin(into) = low.toInt
          else if (low < longMin(into)) then longMin(into) = low
        if (wantMax) then
          if (keepInt) then
            if (high.toInt > intMax(into)) then intMax(into) = high.toInt
          else if (high > longMax(into)) then longMax(into) = high
      sumBound = -1L
      if (sumWanted) then longSums(into) = checkedAdd(longSums(into), other.longSums(from))

  def noteInt(slot: Int, value: Int): Unit =
    if (!seen(slot)) then
      seen(slot) = true
      if (wantMin) then intMin(slot) = value
      if (wantMax) then intMax(slot) = value
      if (sumWanted) then longSums(slot) = value.toLong
    else
      if (wantMin && value < intMin(slot)) then intMin(slot) = value
      if (wantMax && value > intMax(slot)) then intMax(slot) = value
      if (sumWanted) then longSums(slot) = checkedAdd(longSums(slot), value.toLong)

  def noteLong(slot: Int, value: Long): Unit =
    if (!seen(slot)) then
      seen(slot) = true
      if (wantMin) then longMin(slot) = value
      if (wantMax) then longMax(slot) = value
      if (sumWanted) then longSums(slot) = value
    else
      if (wantMin && value < longMin(slot)) then longMin(slot) = value
      if (wantMax && value > longMax(slot)) then longMax(slot) = value
      if (sumWanted) then longSums(slot) = checkedAdd(longSums(slot), value)

  /** One present key's long measure: count always, note only when the value is present. */
  inline def countLong(slot: Int, value: Long, present: Boolean): Unit =
    counts(slot) += 1L
    if present then
      sumBound = -1L
      noteLong(slot, value)
      if keepPresent then presents(slot) += 1L

  /** Adds a run's long count and min to `slot`, for the min-only path. */
  inline def addMin(slot: Int, n: Long, value: Long, present: Boolean): Unit =
    counts(slot) += n
    if present then
      if !seen(slot) then
        seen(slot) = true
        longMin(slot) = value
      else if value < longMin(slot) then longMin(slot) = value

  def noteDouble(slot: Int, value: Double): Unit =
    if (!seen(slot)) then
      seen(slot) = true
      if (wantMin) then doubleMin(slot) = value
      if (wantMax) then doubleMax(slot) = value
      if (sumWanted) then doubleSums(slot) = value
    else
      if (wantMin && value < doubleMin(slot)) then doubleMin(slot) = value
      if (wantMax && value > doubleMax(slot)) then doubleMax(slot) = value
      if (sumWanted) then doubleSums(slot) += value

  def noteFloat(slot: Int, value: Float): Unit =
    if (!seen(slot)) then
      seen(slot) = true
      if (wantMin) then floatMin(slot) = value
      if (wantMax) then floatMax(slot) = value
      if (sumWanted) then doubleSums(slot) = value.toDouble
    else
      if (wantMin && value < floatMin(slot)) then floatMin(slot) = value
      if (wantMax && value > floatMax(slot)) then floatMax(slot) = value
      if (sumWanted) then doubleSums(slot) += value.toDouble

  /**
   * Grows every accumulator array to `next` slots, keeping the existing prefix in place. Used by
   * the ordered-run path, where slots append in order and no remapping is needed.
   */
  def resizeTo(next: Int): Unit =
    if next != cap then
      counts = copyResize(counts, next)
      seen = copyResize(seen, next)
      presents = copyResize(presents, next)
      longSums = copyResize(longSums, next)
      doubleSums = copyResize(doubleSums, next)
      intMin = copyResize(intMin, next)
      intMax = copyResize(intMax, next)
      longMin = copyResize(longMin, next)
      longMax = copyResize(longMax, next)
      doubleMin = copyResize(doubleMin, next)
      doubleMax = copyResize(doubleMax, next)
      floatMin = copyResize(floatMin, next)
      floatMax = copyResize(floatMax, next)
      textMin = copyResize(textMin, next)
      textMax = copyResize(textMax, next)
      cap = next

  private def copyResize[A: ClassTag](source: Array[A], next: Int): Array[A] =
    if source.isEmpty then source
    else
      val out = new Array[A](next)
      System.arraycopy(source, 0, out, 0, math.min(source.length, next))
      out

  /**
   * Moves live accumulators into the grown key table; `mapping(old)` is the new slot or `-1`.
   */
  def reindex(mapping: Array[Int], oldCap: Int, next: Int): Unit =
    counts = remap(counts, mapping, oldCap, next)
    seen = remap(seen, mapping, oldCap, next)
    presents = remap(presents, mapping, oldCap, next)
    longSums = remap(longSums, mapping, oldCap, next)
    doubleSums = remap(doubleSums, mapping, oldCap, next)
    intMin = remap(intMin, mapping, oldCap, next)
    intMax = remap(intMax, mapping, oldCap, next)
    longMin = remap(longMin, mapping, oldCap, next)
    longMax = remap(longMax, mapping, oldCap, next)
    doubleMin = remap(doubleMin, mapping, oldCap, next)
    doubleMax = remap(doubleMax, mapping, oldCap, next)
    floatMin = remap(floatMin, mapping, oldCap, next)
    floatMax = remap(floatMax, mapping, oldCap, next)
    textMin = remap(textMin, mapping, oldCap, next)
    textMax = remap(textMax, mapping, oldCap, next)
    cap = next

  private def remap[A: ClassTag](
      source: Array[A],
      mapping: Array[Int],
      oldCap: Int,
      next: Int,
  ): Array[A] =
    if source.isEmpty then source
    else
      val out = new Array[A](next)
      var row = 0
      while row < oldCap do
        val at = mapping(row)
        if at >= 0 then out(at) = source(row)
        row += 1
      out

  /** A sum slot is only built when it was kept; a text sum reads the min, so it needs a min. */
  private def sumKept: Boolean = sumWanted && (!keepText || wantMin)

  def columns(slots: Array[Int]): IndexedSeq[Column] =
    val rows = slots.length
    val outCounts = WideGroup.picked(slots, counts)
    val present = WideGroup.picked(slots, seen)
    val validity = Validity.packed(present)
    val countColumn = Int64Column.of(outCounts, Validity.allValid(rows), rows)
    if countOnly then Vector(countColumn, countColumn, countColumn, countColumn)
    else
      Vector(
        countColumn,
        if (sumKept) then sumColumn(slots, validity) else countColumn,
        if (wantMin) then dense(slots, validity, minimum = true) else countColumn,
        if (wantMax) then dense(slots, validity, false) else countColumn,
      ) ++
        (if (keepPresent) then Vector(presentColumn(slots)) else Vector.empty)

  /** The same columns as [[columns]] when live slots are `0` until `rows`. */
  def columnsPrefix(rows: Int): IndexedSeq[Column] =
    val outCounts = java.util.Arrays.copyOf(counts, rows)
    val present = java.util.Arrays.copyOf(seen, rows)
    val validity = Validity.packed(present)
    val countColumn = Int64Column.of(outCounts, Validity.allValid(rows), rows)
    if countOnly then Vector(countColumn, countColumn, countColumn, countColumn)
    else
      Vector(
        countColumn,
        if (sumKept) then sumColumnPrefix(rows, validity) else countColumn,
        if (wantMin) then densePrefix(rows, validity, minimum = true) else countColumn,
        if (wantMax) then densePrefix(rows, validity, false) else countColumn,
      ) ++
        (if (keepPresent) then Vector(presentColumnPrefix(rows)) else Vector.empty)

  private def presentColumnPrefix(rows: Int): Column =
    Int64Column.of(
      java.util.Arrays.copyOf(presents, rows),
      Validity.allValid(rows),
      rows,
    )

  private def sumColumnPrefix(rows: Int, validity: Validity): Column =
    if (decimal) then
      DecimalColumn.of(
        DecimalRules.MaxPrecision,
        decimalScale,
        java.util.Arrays.copyOf(longSums, rows),
        validity,
        rows,
      )
    else
      familyKind match
        case Family.Ints | Family.Longs =>
          Int64Column.of(java.util.Arrays.copyOf(longSums, rows), validity, rows)
        case Family.Doubles | Family.Floats =>
          Float64Column.of(java.util.Arrays.copyOf(doubleSums, rows), validity, rows)
        case Family.Strings => densePrefix(rows, validity, minimum = true)

  private def densePrefix(rows: Int, validity: Validity, minimum: Boolean): Column =
    familyKind match
      case Family.Ints =>
        val values = java.util.Arrays.copyOf(if (minimum) then intMin else intMax, rows)
        if (kind == ColumnKind.Date) then DateColumn.of(values, validity, rows)
        else Int32Column.of(values, validity, rows)
      case Family.Longs =>
        val values = java.util.Arrays.copyOf(if (minimum) then longMin else longMax, rows)
        if (decimal) then DecimalColumn.of(decimalPrecision, decimalScale, values, validity, rows)
        else if (kind == ColumnKind.Timestamp) then TimestampColumn.of(values, validity, rows)
        else if (kind == ColumnKind.Time) then TimeColumn.of(values, validity, rows)
        else Int64Column.of(values, validity, rows)
      case Family.Doubles =>
        val values = java.util.Arrays.copyOf(if (minimum) then doubleMin else doubleMax, rows)
        Float64Column.of(values, validity, rows)
      case Family.Floats =>
        val values = java.util.Arrays.copyOf(if (minimum) then floatMin else floatMax, rows)
        Float32Column.of(values, validity, rows)
      case Family.Strings =>
        val source = if (minimum) then textMin else textMax
        val out = new Array[String](rows)
        var row = 0
        while (row < rows) {
          if (validity.isValid(row)) then out(row) = source(row)
          row += 1
        }
        DictUtf8Column.fromIterable(out)

  private def presentColumn(slots: Array[Int]): Column =
    // Bound to a local first: a loop expanded in argument position leaves a non-empty operand
    // stack, which HotSpot cannot OSR-compile, so it runs interpreted.
    val values = WideGroup.picked(slots, presents)
    Int64Column.of(values, Validity.allValid(slots.length), slots.length)

  private def sumColumn(slots: Array[Int], validity: Validity): Column =
    val rows = slots.length
    if (decimal) then
      val values = WideGroup.picked(slots, longSums)
      DecimalColumn.of(DecimalRules.MaxPrecision, decimalScale, values, validity, rows)
    else
      familyKind match
        case Family.Ints | Family.Longs =>
          val values = WideGroup.picked(slots, longSums)
          Int64Column.of(values, validity, rows)
        case Family.Doubles | Family.Floats =>
          val values = WideGroup.picked(slots, doubleSums)
          Float64Column.of(values, validity, rows)
        case Family.Strings => dense(slots, validity, minimum = true)

  private def dense(slots: Array[Int], validity: Validity, minimum: Boolean): Column =
    val rows = slots.length
    familyKind match
      case Family.Ints =>
        val values = WideGroup.picked(slots, if (minimum) then intMin else intMax)
        if (kind == ColumnKind.Date) then DateColumn.of(values, validity, rows)
        else Int32Column.of(values, validity, rows)
      case Family.Longs =>
        val values = WideGroup.picked(slots, if (minimum) then longMin else longMax)
        if (decimal) then DecimalColumn.of(decimalPrecision, decimalScale, values, validity, rows)
        else if (kind == ColumnKind.Timestamp) then TimestampColumn.of(values, validity, rows)
        else if (kind == ColumnKind.Time) then TimeColumn.of(values, validity, rows)
        else Int64Column.of(values, validity, rows)
      case Family.Doubles =>
        val values = WideGroup.picked(slots, if (minimum) then doubleMin else doubleMax)
        Float64Column.of(values, validity, rows)
      case Family.Floats =>
        val values = WideGroup.picked(slots, if (minimum) then floatMin else floatMax)
        Float32Column.of(values, validity, rows)
      case Family.Strings =>
        val source = if (minimum) then textMin else textMax
        val out = new Array[String](rows)
        var row = 0
        while (row < rows) {
          if (validity.isValid(row)) then out(row) = source(slots(row))
          row += 1
        }
        DictUtf8Column.fromIterable(out)
