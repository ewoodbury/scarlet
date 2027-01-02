package com.ewoodbury.scarlet.columnar.internal

import java.math.BigInteger

import com.ewoodbury.scarlet.core.Cell
import com.ewoodbury.scarlet.core.internal.{ColumnLiteral, Decimal38, DecimalRules, LiteralFold}

/**
 * Builds and copies decimal columns that may hold values of more than 18 digits, which only
 * results have. Such a column has a second array with the high halves of its 128-bit values. A
 * column whose values all have at most 18 digits is always built with one array, so the loops for
 * one long still run over it.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
private[scarlet] object Decimal128:

  /**
   * A column of `highs` and `lows`. Takes the arrays without a copy. Refuses a present value past
   * `precision` and zeroes the slots without a value.
   */
  def column(
      precision: Int,
      scale: Int,
      highs: Array[Long],
      lows: Array[Long],
      validity: Validity,
      length: Int,
  ): DecimalColumn =
    var narrow = true
    var row = 0
    while row < length do
      if validity.isValid(row) then
        val high = highs(row)
        val low = lows(row)
        if !Decimal38.narrow(high, low) then
          if !Decimal38.fits(high, low, precision) then Decimal38.refuse(precision)
          narrow = false
      else
        highs(row) = 0L
        lows(row) = 0L
      row += 1
    if narrow then DecimalColumn.of(precision, scale, lows, validity, length)
    else DecimalColumn.wide(precision, scale, highs, lows, validity, length)

  /** The same column with another precision and scale over the same unscaled values. */
  def retyped(column: DecimalColumn, precision: Int, scale: Int): DecimalColumn =
    if column.precision == precision && column.scale == scale then column
    else if !column.isWide then
      DecimalColumn.of(precision, scale, column.values, column.validity, column.length)
    else
      this.column(
        precision,
        scale,
        column.highs.clone(),
        column.lows.clone(),
        column.validity,
        column.length,
      )

  /** The high halves of every row, also of a column that has one array. */
  def highsOf(column: DecimalColumn): Array[Long] =
    if column.isWide then column.highs
    else
      val lows = column.lows
      val out = new Array[Long](column.length)
      var row = 0
      while row < out.length do
        out(row) = lows(row) >> 63
        row += 1
      out

  def gather(column: DecimalColumn, index: Array[Int], count: Int, capacity: Int): DecimalColumn =
    val highs = new Array[Long](capacity)
    val lows = new Array[Long](capacity)
    val words = Validity.allocate(capacity)
    val source = column.validity.words
    val sourceHighs = column.highs
    val sourceLows = column.lows
    var slot = 0
    while slot < count do
      val row = index(slot)
      if Validity.isSet(source, row) then
        highs(slot) = sourceHighs(row)
        lows(slot) = sourceLows(row)
        Validity.setBit(words, slot)
      slot += 1
    this.column(
      column.precision,
      column.scale,
      highs,
      lows,
      Validity.fromWords(words, capacity),
      count,
    )

  def slice(column: DecimalColumn, start: Int, length: Int): DecimalColumn =
    this.column(
      column.precision,
      column.scale,
      java.util.Arrays.copyOfRange(column.highs, start, start + length),
      java.util.Arrays.copyOfRange(column.lows, start, start + length),
      Validity.pack(length, row => column.validity.isValid(start + row)),
      length,
    )

  /** Of a key that a join matches across scales, as [[DecimalRules.hash]] of a shorter value. */
  def hash(column: DecimalColumn, row: Int): Int =
    if !column.isWide then DecimalRules.hash(column.lows(row), column.scale)
    else
      Decimal38.keyCell(column.bigAt(row), column.scale) match
        case Cell.Decimal(_, scale, value) => DecimalRules.hash(value, scale)
        case other => other.hashCode

  /** Zero for a value that its low half holds, so that hash is the one of the long alone. */
  def highHash(column: DecimalColumn, row: Int): Int =
    if column.isWide then java.lang.Long.hashCode(column.highs(row) ^ (column.lows(row) >> 63))
    else 0

  /**
   * Sort words of the rows of `columns` in turn. The high word has its sign bit flipped, so two
   * values order as their two words do without a sign, as a UUID does.
   */
  def sortWords(
      columns: IndexedSeq[Column],
      total: Int,
  ): (Array[Long], Array[Long], Array[Boolean]) =
    val highs = new Array[Long](total)
    val lows = new Array[Long](total)
    val present = new Array[Boolean](total)
    var start = 0
    columns.foreach {
      case decimal: DecimalColumn =>
        var row = 0
        while row < decimal.length do
          if decimal.validity.isValid(row) then
            highs(start + row) = decimal.highAt(row) ^ Long.MinValue
            lows(start + row) = decimal.lows(row)
            present(start + row) = true
          row += 1
        start += decimal.length
      case other => throw new IllegalArgumentException(s"sort column is ${other.logicalType}")
    }
    (highs, lows, present)

  def anyWide(columns: Iterable[Column]): Boolean = columns.exists(isWide)

  def isWide(column: Column): Boolean = column match
    case decimal: DecimalColumn => decimal.isWide
    case _ => false

  /**
   * The value of row `picked(row)` for `lag` and the calls like it. A negative row takes
   * `default`.
   */
  def shift(
      column: DecimalColumn,
      picked: Int => Int,
      default: Option[ColumnLiteral],
      length: Int,
  ): DecimalColumn =
    val fallback = default.map { literal =>
      LiteralFold
        .cellOf(literal)
        .flatMap(Decimal38.decimalOf)
        .filter(_.scale <= column.scale)
        .map(_.setScale(column.scale).unscaledValue)
        .getOrElse(
          throw new IllegalArgumentException(
            s"lag default $literal is not a decimal(${column.precision}, ${column.scale})",
          ),
        )
    }
    build(column.precision, column.scale, length) { row =>
      val from = picked(row)
      if from < 0 then fallback.orNull
      else if column.isValid(from) then column.bigAt(from)
      else null
    }

  /** One column from the values of a function that gives null for a row without a value. */
  def build(precision: Int, scale: Int, length: Int)(value: Int => BigInteger): DecimalColumn =
    val highs = new Array[Long](length)
    val lows = new Array[Long](length)
    val words = Validity.allocate(length)
    var row = 0
    while row < length do
      val found = value(row)
      if found ne null then
        val checked = Decimal38.checked(found, precision)
        highs(row) = Decimal38.highOf(checked)
        lows(row) = checked.longValue
        Validity.setBit(words, row)
      row += 1
    column(precision, scale, highs, lows, Validity.fromWords(words, length), length)

/**
 * The part of decimal sums that one long per group does not hold. The sums of [[Measures]] stay
 * below `10^18`: a sum that would pass it is added here and starts again from zero, so the loops
 * over one long never overflow. The arrays exist only after the first such sum.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[columnar] final class DecimalCarry:

  private var highs = Array.emptyLongArray
  private var lows = Array.emptyLongArray

  def used: Boolean = lows.length > 0

  /** What one more group adds. */
  def groupBytes: Long = if used then 16L else 0L

  /** The bytes of the two arrays at the current capacity. */
  def tableBytes: Long = (highs.length.toLong + lows.length.toLong) * 8L

  private def ensure(slots: Int): Unit =
    if lows.length < slots then
      highs = java.util.Arrays.copyOf(highs, slots)
      lows = java.util.Arrays.copyOf(lows, slots)

  /** Adds a 128-bit value to `slot` of `slots`. Refuses a total that 128 bits do not hold. */
  def add(slot: Int, slots: Int, high: Long, low: Long): Unit =
    if lows.length < slots then ensure(slots)
    highs(slot) = Decimal38.addHigh(highs(slot), lows(slot), high, low)
    lows(slot) += low

  /** Moves the first `count` sums here and leaves zeros. */
  def flush(sums: Array[Long], count: Int): Unit =
    ensure(sums.length)
    var slot = 0
    while slot < count do
      val sum = sums(slot)
      if sum != 0L then
        highs(slot) = Decimal38.addHigh(highs(slot), lows(slot), sum >> 63, sum)
        lows(slot) += sum
        sums(slot) = 0L
      slot += 1

  def resizeTo(next: Int): Unit =
    if used then
      highs = java.util.Arrays.copyOf(highs, next)
      lows = java.util.Arrays.copyOf(lows, next)

  def reindex(mapping: Array[Int], oldCap: Int, next: Int): Unit =
    if used then
      val nextHighs = new Array[Long](next)
      val nextLows = new Array[Long](next)
      var row = 0
      while row < math.min(oldCap, lows.length) do
        val at = mapping(row)
        if at >= 0 then
          nextHighs(at) = highs(row)
          nextLows(at) = lows(row)
        row += 1
      highs = nextHighs
      lows = nextLows

  /**
   * The totals of `rows` groups, where group `r` is slot `slotOf(r)` and `sums` has the rest of
   * its sum. Refuses a total past 38 digits.
   */
  def column(
      scale: Int,
      sums: Array[Long],
      slotOf: Int => Int,
      validity: Validity,
      rows: Int,
  ): DecimalColumn =
    val outHighs = new Array[Long](rows)
    val outLows = new Array[Long](rows)
    var row = 0
    while row < rows do
      val slot = slotOf(row)
      val rest = sums(slot)
      val held = slot < lows.length
      val high = if held then highs(slot) else 0L
      val low = if held then lows(slot) else 0L
      outHighs(row) = Decimal38.addHigh(high, low, rest >> 63, rest)
      outLows(row) = low + rest
      row += 1
    Decimal128.column(Decimal38.MaxPrecision, scale, outHighs, outLows, validity, rows)

/** The least and greatest values of groups over a column with values of more than 18 digits. */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[columnar] final class DecimalExtremes(startLows: Array[Long]):

  private var highs = startLows.map(_ >> 63)
  private var lows = startLows.clone()

  def groupBytes: Long = 16L

  /** The bytes of the two arrays at the current capacity. */
  def tableBytes: Long = (highs.length.toLong + lows.length.toLong) * 8L

  def put(slot: Int, high: Long, low: Long): Unit =
    highs(slot) = high
    lows(slot) = low

  /** Negative when the value is below the one of `slot`. */
  def compare(slot: Int, high: Long, low: Long): Int =
    Decimal38.compare(high, low, highs(slot), lows(slot))

  def resizeTo(next: Int): Unit =
    highs = java.util.Arrays.copyOf(highs, next)
    lows = java.util.Arrays.copyOf(lows, next)

  def reindex(mapping: Array[Int], oldCap: Int, next: Int): Unit =
    val nextHighs = new Array[Long](next)
    val nextLows = new Array[Long](next)
    var row = 0
    while row < oldCap do
      val at = mapping(row)
      if at >= 0 then
        nextHighs(at) = highs(row)
        nextLows(at) = lows(row)
      row += 1
    highs = nextHighs
    lows = nextLows

  def column(
      precision: Int,
      scale: Int,
      slotOf: Int => Int,
      validity: Validity,
      rows: Int,
  ): DecimalColumn =
    val outHighs = new Array[Long](rows)
    val outLows = new Array[Long](rows)
    var row = 0
    while row < rows do
      outHighs(row) = highs(slotOf(row))
      outLows(row) = lows(slotOf(row))
      row += 1
    Decimal128.column(precision, scale, outHighs, outLows, validity, rows)
