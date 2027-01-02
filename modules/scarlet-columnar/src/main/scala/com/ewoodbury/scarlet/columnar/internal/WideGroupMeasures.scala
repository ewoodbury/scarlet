package com.ewoodbury.scarlet.columnar.internal

import scala.reflect.ClassTag

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{Decimal38, FloatOrder, TextRule}

/**
 * Count, sum, min, and max for one numeric family, addressed by the same slot as the key table.
 * The other families stay empty, so a grow copies only the arrays that family notes.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
private[columnar] final class Measures(
    kind: ColumnKind,
    countPresent: Boolean = false,
    minOnly: Boolean = false,
):
  private enum Family:
    case Ints, Longs, Doubles, Floats, Strings

  /**
   * Date reuses the int accumulators. Timestamp, Time, and a decimal reuse the long accumulators.
   * Timestamp and Time are not summed. The digits of a decimal sum past the 18th are in `carry`,
   * and the extremes of a column with longer values are in `wideMin` and `wideMax`.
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
  private var keepPresent = countPresent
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
  private val carry = new DecimalCarry
  private var wideMin = Option.empty[DecimalExtremes]
  private var wideMax = Option.empty[DecimalExtremes]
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

  /** What one more group adds to the arrays: the count, the mark, and the values kept. */
  def groupBytes: Long =
    9L + (if keepPresent then 8L else 0L) + (if sumWanted then 8L else 0L) + 16L +
      carry.groupBytes + wideMin.fold(0L)(_.groupBytes) + wideMax.fold(0L)(_.groupBytes)

  /** The bytes of every array at the current capacity, including the decimal carry. */
  def tableBytes: Long =
    counts.length * 8L + seen.length.toLong + presents.length * 8L + longSums.length * 8L +
      doubleSums.length * 8L + intMin.length * 4L + intMax.length * 4L + longMin.length * 8L +
      longMax.length * 8L + doubleMin.length * 8L + doubleMax.length * 8L +
      floatMin.length * 4L + floatMax.length * 4L + textMin.length * 4L +
      textMax.length * 4L + carry.tableBytes + wideMin.fold(0L)(_.tableBytes) +
      wideMax.fold(0L)(_.tableBytes)

  /** Drops the count of present values, which no output column reads. */
  def skipPresent(): Unit =
    keepPresent = false
    presents = Array.emptyLongArray

  /** A min, max, or present of a decimal must not add, or a sum past 38 digits would refuse it. */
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

  // While every row had a value, `counts` tells all that `seen` and `presents` would, and both are
  // empty. While `lead` is set, `counts` is empty too, and the lead's counts are read instead.
  private var plain = false
  private var lead = Option.empty[Measures]

  /**
   * Starts to keep one count for this side and, when `first` is given, to leave even that to
   * `first`. Only for a new side of a table that finds a slot for every row and gives them to
   * [[takeFound]], to `first` after all others.
   */
  private def share(first: Option[Measures]): Unit =
    if countOnly || !wantMin && !wantMax && (keepPresent || longSum && sumWanted) then
      plain = true
      lead = first
      seen = Array.emptyBooleanArray
      presents = Array.emptyLongArray
      if lead.isDefined then counts = Array.emptyLongArray

  private def rowCounts: Array[Long] = lead.fold(counts)(_.counts)

  /** Goes back to counts of its own, before a row without a value or a loop that needs them. */
  private def settle(): Unit =
    if plain then
      if lead.isDefined then counts = rowCounts.clone()
      lead = None
      plain = false
      seen = new Array[Boolean](cap)
      var slot = 0
      while slot < cap do
        seen(slot) = counts(slot) > 0L
        slot += 1
      if keepPresent then presents = counts.clone()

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
    if countOnly && plain then countPlain(found, rows, tally)
    else if countOnly && tally.usable then countFound(tally, notes = false)
    else if countOnly then DecimalGroup.countAll(found, rows, counts)
    else if !sumWanted && !wantMin && !wantMax && keepPresent then
      notePresent(WideGroup.columnAt(batch, ordinal).validity, found, rows, tally)
    else if !longSum || !sumWanted || wantMin || wantMax then takeEach(batch, ordinal, found)
    else
      val added = WideGroup.columnAt(batch, ordinal) match
        case column if !Validity.livePresent(column.validity, rows) => false
        case column: DecimalColumn if decimal && !column.isWide =>
          makeRoom(column.magnitude, rows)
          addLongs(column.values, column.magnitude, found, rows, tally, DecimalGroup.MaxSum)
        case column: Int64Column if keepLong && !decimal =>
          val magnitude = DecimalGroup.magnitude(column.values, rows)
          addLongs(column.values, magnitude, found, rows, tally, Long.MaxValue)
        case column: Int32Column if keepInt =>
          val next = DecimalGroup.reach(held, 1L << 31, rows, Long.MaxValue)
          if next >= 0L then
            if plain then
              if tally.usable then tally.addInts(column.values, longSums)
              else DecimalGroup.sumInts(column.values, found, rows, longSums)
              countPlain(found, rows, tally)
            else if tally.usable then
              tally.addInts(column.values, longSums)
              countFound(tally, notes = true)
            else
              DecimalGroup.addInts(column.values, found, rows, counts, seen, longSums)
              if keepPresent then DecimalGroup.countAll(found, rows, presents)
            sumBound = next
          next >= 0L
        case _ => false
      if !added then takeEach(batch, ordinal, found)

  /** Counts the rows and the present values, for a column whose values are not read. */
  private def notePresent(
      validity: Validity,
      found: Array[Int],
      rows: Int,
      tally: SlotTally,
  ): Unit =
    if !Validity.livePresent(validity, rows) then
      settle()
      DecimalGroup.notePresent(validity.words, found, rows, counts, seen, presents)
    else if plain then countPlain(found, rows, tally)
    else
      DecimalGroup.noteAll(found, rows, counts, seen)
      DecimalGroup.countAll(found, rows, presents)

  /** Counts rows that all had a value, unless the lead does. */
  private def countPlain(found: Array[Int], rows: Int, tally: SlotTally): Unit =
    if lead.isEmpty then
      if tally.usable then tally.addCounts(counts) else DecimalGroup.countAll(found, rows, counts)

  private def takeEach(batch: ColumnBatch, ordinal: Int, found: Array[Int]): Unit =
    settle()
    take(batch, ordinal)(found(_))

  /**
   * Moves the decimal sums to `carry` when the next `rows` values of `magnitude` might pass one
   * long, unless even sums that start from zero might, or there are far more groups than rows.
   */
  private def makeRoom(magnitude: Long, rows: Int): Unit =
    val limit = DecimalGroup.MaxSum
    if DecimalGroup.reach(held, magnitude, rows, limit) < 0L &&
      DecimalGroup.reach(0L, magnitude, rows, limit) >= 0L
    then
      sumBound = DecimalGroup.magnitude(longSums, cap)
      if DecimalGroup.reach(sumBound, magnitude, rows, limit) < 0L && cap / 16 <= rows then
        carry.flush(longSums, cap)
        sumBound = 0L

  private def held: Long =
    if sumBound >= 0L then sumBound else DecimalGroup.magnitude(longSums, cap)

  /** Adds present values, or nothing when some sum might then pass `limit`. */
  private def addLongs(
      values: Array[Long],
      magnitude: Long,
      found: Array[Int],
      rows: Int,
      tally: SlotTally,
      limit: Long,
  ): Boolean =
    val next = DecimalGroup.reach(held, magnitude, rows, limit)
    if next >= 0L then
      // The high half of a small long is zero in every row, so there is nothing to add.
      val zeros = magnitude == 1L
      if plain then
        if !zeros then
          if tally.usable then tally.add(values, longSums)
          else DecimalGroup.sumAll(values, found, rows, longSums)
        countPlain(found, rows, tally)
      else if tally.usable then
        if !zeros then tally.add(values, longSums)
        countFound(tally, notes = true)
      else
        if zeros then DecimalGroup.noteAll(found, rows, counts, seen)
        else DecimalGroup.addAll(values, found, rows, counts, seen, longSums)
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
    else if (decimal && wideRows(batch, ordinal)) then
      // Finding a slot can grow the key table and move the slots, so a first pass finds them all.
      var row = 0
      while (row < batch.length) {
        val _ = slotAt(row)
        row += 1
      }
      val slots = new Array[Int](batch.length)
      row = 0
      while (row < slots.length) {
        slots(row) = slotAt(row)
        row += 1
      }
      noteWide(batch, ordinal, slots)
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
        carry,
        keepPresent,
        sumWanted,
        wantMin,
        wantMax,
      )(slotAt)
    else rows(batch, ordinal)(slotAt)

  /** True when a value has more than 18 digits, or an earlier batch had one and extremes count. */
  private def wideRows(batch: ColumnBatch, ordinal: Int): Boolean =
    wideMin.isDefined || wideMax.isDefined || Decimal128.isWide(WideGroup.columnAt(batch, ordinal))

  private def noteWide(batch: ColumnBatch, ordinal: Int, slots: Array[Int]): Unit =
    val column = WideGroup.columnAt(batch, ordinal) match
      case found: DecimalColumn => found
      case other => throw new IllegalStateException(s"column $ordinal is ${other.logicalType}")
    if wantMin && wideMin.isEmpty then wideMin = Some(new DecimalExtremes(longMin))
    if wantMax && wideMax.isEmpty then wideMax = Some(new DecimalExtremes(longMax))
    val least = wideMin.orNull
    val most = wideMax.orNull
    val words = column.validity.words
    val lows = column.lows
    var row = 0
    while row < slots.length do
      val slot = slots(row)
      if slot >= 0 then
        counts(slot) += 1L
        if Validity.isSet(words, row) then
          val high = column.highAt(row)
          val low = lows(row)
          val first = !seen(slot)
          seen(slot) = true
          if sumWanted then carry.add(slot, cap, high, low)
          if (least ne null) && (first || least.compare(slot, high, low) < 0) then
            least.put(slot, high, low)
          if (most ne null) && (first || most.compare(slot, high, low) > 0) then
            most.put(slot, high, low)
          if keepPresent then presents(slot) += 1L
      row += 1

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
   * [[take]] with every row in slot 0. A side that wants no min or max adds its column in one
   * short loop; the rest note row by row. A null counts as a row only, and a column that is never
   * present stays an unseen sum.
   */
  def takeZero(batch: ColumnBatch, ordinal: Int): Unit =
    val length = batch.length
    val column = WideGroup.columnAt(batch, ordinal)
    val words = column.validity.words
    val whole = length > 0 && Validity.livePresent(words, length)
    val next = if wantMin || wantMax || countOnly then None else added(column, length, whole)
    next match
      case Some(bound) =>
        sumBound = bound
        val present = if whole then length else Validity.countSet(words, length)
        counts(0) += length.toLong
        seen(0) = seen(0) || present > 0
        if keepPresent then presents(0) += present.toLong
      case None => take(batch, ordinal)(_ => 0)

  /** Adds `column` to slot 0 and returns the new [[sumBound]], or None with nothing added. */
  private def added(column: Column, length: Int, whole: Boolean): Option[Long] =
    val words = column.validity.words
    column match
      case _ if !sumWanted => Option.when(!keepText)(-1L)
      case ints: Int32Column if longSum =>
        longSums(0) = ZeroSums.ints(ints.values, words, length, whole, longSums(0))
        Some(-1L)
      case longs: Int64Column if longSum && !decimal =>
        longSums(0) = ZeroSums.longs(longs.values, words, length, whole, longSums(0))
        Some(-1L)
      case floats: Float32Column if doubleSum =>
        doubleSums(0) = ZeroSums.floats(floats.values, words, length, whole, doubleSums(0))
        Some(-1L)
      case doubles: Float64Column if doubleSum =>
        doubleSums(0) = ZeroSums.doubles(doubles.values, words, length, whole, doubleSums(0))
        Some(-1L)
      case decimals: DecimalColumn if decimal && whole && !decimals.isWide =>
        makeRoom(decimals.magnitude, length)
        val next = DecimalGroup.reach(held, decimals.magnitude, length, DecimalGroup.MaxSum)
        Option.when(next >= 0L) {
          longSums(0) += ZeroSums.plain(decimals.values, length)
          next
        }
      case _ => None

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
   * already stored. Each group compares only the extremes it asked for, by the entries of the
   * dictionary, and only the text that wins a batch becomes a string.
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
    val texts = column.texts
    val rows = batch.length
    var row = 0
    while (row < rows) {
      val _ = slotAt(row)
      row += 1
    }
    val minHeld = new Array[Int](if wantMin then cap else 0)
    val maxHeld = new Array[Int](if wantMax then cap else 0)
    val held = new Array[Boolean](cap)
    val hadBefore = seen.clone()
    row = 0
    while (row < rows) {
      val slot = slotAt(row)
      if (slot >= 0) then
        counts(slot) += 1L
        if (Validity.isSet(words, row)) then
          val text = codes(row)
          if (!held(slot)) then
            held(slot) = true
            seen(slot) = true
            if (wantMin) then minHeld(slot) = text
            if (wantMax) then maxHeld(slot) = text
          else
            if (wantMin && texts.compare(text, minHeld(slot)) < 0) then minHeld(slot) = text
            if (wantMax && texts.compare(text, maxHeld(slot)) > 0) then maxHeld(slot) = text
          if (keepPresent) then presents(slot) += 1L
      row += 1
    }
    var slot = 0
    while (slot < cap) {
      if (held(slot)) then
        // A later batch only refines the extreme kept from earlier batches.
        if (wantMin) then
          val text = texts(minHeld(slot))
          if (!hadBefore(slot) || textCompare(text, textMin(slot)) < 0) then textMin(slot) = text
        if (wantMax) then
          val text = texts(maxHeld(slot))
          if (!hadBefore(slot) || textCompare(text, textMax(slot)) > 0) then textMax(slot) = text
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
      if (sumWanted) then
        longSums(into) = ZeroSums.checkedAdd(longSums(into), other.longSums(from))

  def noteInt(slot: Int, value: Int): Unit =
    if (!seen(slot)) then
      seen(slot) = true
      if (wantMin) then intMin(slot) = value
      if (wantMax) then intMax(slot) = value
      if (sumWanted) then longSums(slot) = value.toLong
    else
      if (wantMin && value < intMin(slot)) then intMin(slot) = value
      if (wantMax && value > intMax(slot)) then intMax(slot) = value
      if (sumWanted) then longSums(slot) = ZeroSums.checkedAdd(longSums(slot), value.toLong)

  def noteLong(slot: Int, value: Long): Unit =
    if (!seen(slot)) then
      seen(slot) = true
      if (wantMin) then longMin(slot) = value
      if (wantMax) then longMax(slot) = value
      if (sumWanted) then longSums(slot) = value
    else
      if (wantMin && value < longMin(slot)) then longMin(slot) = value
      if (wantMax && value > longMax(slot)) then longMax(slot) = value
      if (sumWanted) then longSums(slot) = ZeroSums.checkedAdd(longSums(slot), value)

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
      if (wantMin && FloatOrder.above(doubleMin(slot), value)) then doubleMin(slot) = value
      if (wantMax && FloatOrder.above(value, doubleMax(slot))) then doubleMax(slot) = value
      if (sumWanted) then doubleSums(slot) += value

  def noteFloat(slot: Int, value: Float): Unit =
    if (!seen(slot)) then
      seen(slot) = true
      if (wantMin) then floatMin(slot) = value
      if (wantMax) then floatMax(slot) = value
      if (sumWanted) then doubleSums(slot) = value.toDouble
    else
      if (wantMin && FloatOrder.above(floatMin(slot).toDouble, value.toDouble)) then
        floatMin(slot) = value
      if (wantMax && FloatOrder.above(value.toDouble, floatMax(slot).toDouble)) then
        floatMax(slot) = value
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
      carry.resizeTo(next)
      wideMin.foreach(_.resizeTo(next))
      wideMax.foreach(_.resizeTo(next))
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
    carry.reindex(mapping, oldCap, next)
    wideMin.foreach(_.reindex(mapping, oldCap, next))
    wideMax.foreach(_.reindex(mapping, oldCap, next))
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
    val outCounts = Picked.of(slots, counts)
    val present = Picked.of(slots, seen)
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
    val outCounts = java.util.Arrays.copyOf(rowCounts, rows)
    val validity =
      if plain then Validity.allValid(rows)
      else Validity.packed(java.util.Arrays.copyOf(seen, rows))
    val countColumn = Int64Column.of(outCounts, Validity.allValid(rows), rows)
    if countOnly then Vector(countColumn, countColumn, countColumn, countColumn)
    else
      Vector(
        countColumn,
        if (sumKept) then sumColumnPrefix(rows, validity) else countColumn,
        if (wantMin) then densePrefix(rows, validity, minimum = true) else countColumn,
        if (wantMax) then densePrefix(rows, validity, false) else countColumn,
      ) ++
        (if !keepPresent then Vector.empty
         else if plain then Vector(countColumn)
         else Vector(presentColumnPrefix(rows)))

  private def presentColumnPrefix(rows: Int): Column =
    Int64Column.of(
      java.util.Arrays.copyOf(presents, rows),
      Validity.allValid(rows),
      rows,
    )

  private def sumColumnPrefix(rows: Int, validity: Validity): Column =
    if (carry.used) then carry.column(decimalScale, longSums, row => row, validity, rows)
    else if (decimal) then
      DecimalColumn.of(
        Decimal38.MaxPrecision,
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

  private def wideExtreme(minimum: Boolean): Option[DecimalExtremes] =
    if minimum then wideMin else wideMax

  private def densePrefix(rows: Int, validity: Validity, minimum: Boolean): Column =
    wideExtreme(minimum).fold(narrowPrefix(rows, validity, minimum))(
      _.column(decimalPrecision, decimalScale, row => row, validity, rows),
    )

  private def narrowPrefix(rows: Int, validity: Validity, minimum: Boolean): Column =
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
        TextRows.of(rows) { out =>
          var row = 0
          while (row < rows) {
            if (validity.isValid(row)) then
              val _ = out.add(row, source(row))
            row += 1
          }
        }

  private def presentColumn(slots: Array[Int]): Column =
    // Bound to a local first: a loop expanded in argument position leaves a non-empty operand
    // stack, which HotSpot cannot OSR-compile, so it runs interpreted.
    val values = Picked.of(slots, presents)
    Int64Column.of(values, Validity.allValid(slots.length), slots.length)

  private def sumColumn(slots: Array[Int], validity: Validity): Column =
    val rows = slots.length
    if (carry.used) then carry.column(decimalScale, longSums, slots(_), validity, rows)
    else if (decimal) then
      val values = Picked.of(slots, longSums)
      DecimalColumn.of(Decimal38.MaxPrecision, decimalScale, values, validity, rows)
    else
      familyKind match
        case Family.Ints | Family.Longs =>
          val values = Picked.of(slots, longSums)
          Int64Column.of(values, validity, rows)
        case Family.Doubles | Family.Floats =>
          val values = Picked.of(slots, doubleSums)
          Float64Column.of(values, validity, rows)
        case Family.Strings => dense(slots, validity, minimum = true)

  private def dense(slots: Array[Int], validity: Validity, minimum: Boolean): Column =
    wideExtreme(minimum).fold(narrowDense(slots, validity, minimum))(
      _.column(decimalPrecision, decimalScale, slots(_), validity, slots.length),
    )

  private def narrowDense(slots: Array[Int], validity: Validity, minimum: Boolean): Column =
    val rows = slots.length
    familyKind match
      case Family.Ints =>
        val values = Picked.of(slots, if (minimum) then intMin else intMax)
        if (kind == ColumnKind.Date) then DateColumn.of(values, validity, rows)
        else Int32Column.of(values, validity, rows)
      case Family.Longs =>
        val values = Picked.of(slots, if (minimum) then longMin else longMax)
        if (decimal) then DecimalColumn.of(decimalPrecision, decimalScale, values, validity, rows)
        else if (kind == ColumnKind.Timestamp) then TimestampColumn.of(values, validity, rows)
        else if (kind == ColumnKind.Time) then TimeColumn.of(values, validity, rows)
        else Int64Column.of(values, validity, rows)
      case Family.Doubles =>
        val values = Picked.of(slots, if (minimum) then doubleMin else doubleMax)
        Float64Column.of(values, validity, rows)
      case Family.Floats =>
        val values = Picked.of(slots, if (minimum) then floatMin else floatMax)
        Float32Column.of(values, validity, rows)
      case Family.Strings =>
        val source = if (minimum) then textMin else textMax
        TextRows.of(rows) { out =>
          var row = 0
          while (row < rows) {
            if (validity.isValid(row)) then
              val _ = out.add(row, source(slots(row)))
            row += 1
          }
        }

private[columnar] object Measures:

  /**
   * Lets `sides` keep one count of the rows together where they can. The table must be new, find a
   * slot for every row, and call only [[takeFound]], [[Measures.resizeTo]] and
   * [[Measures.columnsPrefix]] of them.
   */
  def share(sides: Vector[Measures]): Unit =
    val first = sides.headOption
    first.foreach(_.share(None))
    sides.drop(1).foreach(_.share(first))

  /** Gives each side its column of a batch, and the one that counts for the others last. */
  def takeFound(
      sides: Vector[Measures],
      ordinals: Vector[Int],
      batch: ColumnBatch,
      found: Array[Int],
  ): Unit =
    val tally = new SlotTally(found, batch.length, sides.headOption.fold(0)(_.capacity))
    sides.zip(ordinals).reverseIterator.foreach { (side, ordinal) =>
      side.takeFound(batch, ordinal, found, tally)
    }
