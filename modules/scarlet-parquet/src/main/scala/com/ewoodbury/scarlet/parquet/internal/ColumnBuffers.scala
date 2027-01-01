package com.ewoodbury.scarlet.parquet.internal

import scala.annotation.tailrec
import scala.collection.mutable.ArrayBuffer

import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.core.{BinaryBytes, ColumnField, ColumnKind}

/**
 * One growable column of the file being read: a value slot plus a presence flag per row, copied
 * out as a [[WideInput]] at the end. The buffers grow by doubling while the row groups decode;
 * that is the only mutable state, and the arrays handed to `WideInput` are exact-size copies.
 */
private[parquet] trait ColumnBuffer:
  def name: String
  def rows: Int
  def addAbsent(): Unit
  def input: WideInput

  /** The column compacted to `rows` (the first `count` entries), in that order. */
  def select(rows: Array[Int], count: Int): WideInput

/** A primitive fill: the generic Array.fill writes each flag through a boxed closure. */
private def allPresent(count: Int): Array[Boolean] =
  val flags = new Array[Boolean](count)
  java.util.Arrays.fill(flags, true)
  flags

private[parquet] abstract class ValueBuffer(val name: String) extends ColumnBuffer:
  /* Allocated lazily on the first absent row; while `!anyAbsent`, presence is tracked by flag
   * only. */
  protected val presentRef = new Array[Array[Boolean]](1)
  protected val absentRef = new Array[Boolean](1)
  protected val sizeRef = new Array[Int](1)
  presentRef(0) = Array.emptyBooleanArray

  final def rows: Int = sizeRef(0)

  protected def capacity: Int
  protected def growValues(next: Int): Unit
  protected def writeAbsent(slot: Int): Unit

  protected inline def reserve(): Int =
    val slot = sizeRef(0)
    if slot == capacity then
      val next = math.max(16, capacity * 2)
      growValues(next)
      if absentRef(0) then presentRef(0) = java.util.Arrays.copyOf(presentRef(0), next)
    sizeRef(0) = slot + 1
    slot

  protected inline def markPresent(slot: Int): Unit =
    if absentRef(0) then presentRef(0)(slot) = true

  /** Reserves `count` consecutive slots, growing once when needed; returns the first slot. */
  protected def reserveMany(count: Int): Int =
    val slot = sizeRef(0)
    val needed = slot + count
    if needed > capacity then
      val next = math.max(16, Integer.highestOneBit(math.max(1, needed - 1)) << 1)
      growValues(next)
      if absentRef(0) then presentRef(0) = java.util.Arrays.copyOf(presentRef(0), next)
    sizeRef(0) = needed
    slot

  protected final def presentArray: Array[Boolean] = presentRef(0)

  protected final def presentSnapshot: Array[Boolean] =
    if !absentRef(0) then allPresent(rows)
    else java.util.Arrays.copyOf(presentRef(0), rows)

  protected final def presentForInput(n: Int): Array[Boolean] =
    if !absentRef(0) then allPresent(n)
    else if presentRef(0).length == n then presentRef(0)
    else java.util.Arrays.copyOf(presentRef(0), n)

  protected inline def eachRow(count: Int)(inline body: Int => Unit): Unit =
    @tailrec def loop(index: Int): Unit =
      if index < count then
        body(index)
        loop(index + 1)
    loop(0)

  protected final def anyAbsent: Boolean = absentRef(0)

  final def addAbsent(): Unit =
    val firstAbsent = !absentRef(0)
    val slot = reserve()
    if firstAbsent then
      val bits = new Array[Boolean](capacity)
      if slot > 0 then java.util.Arrays.fill(bits, 0, slot, true)
      presentRef(0) = bits
      absentRef(0) = true
    writeAbsent(slot)
    onAbsent()

  protected def onAbsent(): Unit = ()

private[parquet] abstract class IntValueBuffer(name: String, initial: Int)
    extends ValueBuffer(name):
  protected def build(values: Array[Int], present: Array[Boolean]): WideInput
  protected def buildDense(values: Array[Int], present: Array[Boolean]): WideInput =
    build(values, present)
  private val valuesRef = new Array[Array[Int]](1)
  valuesRef(0) = new Array[Int](math.max(16, initial))

  protected def capacity: Int = valuesRef(0).length
  protected def growValues(next: Int): Unit =
    valuesRef(0) = java.util.Arrays.copyOf(valuesRef(0), next)
  protected def writeAbsent(slot: Int): Unit = valuesRef(0)(slot) = 0

  def add(value: Int): Unit =
    val slot = reserve()
    valuesRef(0)(slot) = value
    markPresent(slot)

  /** Appends `count` raw little-endian 32-bit values from `page` at `start`, all present. */
  def addPlainInts(page: Array[Byte], start: Int, count: Int): Unit =
    if count > 0 then
      val slot = reserveMany(count)
      val values = valuesRef(0)
      val end = slot + count
      @tailrec def loop(at: Int, p: Int): Unit =
        if at < end then
          values(at) = (page(p) & 0xff) |
            ((page(p + 1) & 0xff) << 8) |
            ((page(p + 2) & 0xff) << 16) |
            ((page(p + 3) & 0xff) << 24)
          loop(at + 1, p + 4)
      loop(slot, start)
      if anyAbsent then java.util.Arrays.fill(presentRef(0), slot, end, true)

  /** Appends dictionary-selected int values, all present, validating each index. */
  def addIndexedInts(
      dictionary: Array[Long],
      indices: Array[Int],
      count: Int,
      where: String,
  ): Unit =
    if count > 0 then
      val slot = reserveMany(count)
      val values = valuesRef(0)
      val size = dictionary.length
      @tailrec def loop(index: Int): Unit =
        if index < count then
          val found = indices(index)
          if java.lang.Integer.compareUnsigned(found, size) >= 0 then
            throw ScarletFailure.user(
              s"$where: dictionary index $found is outside the $size-entry dictionary",
            )
          values(slot + index) = dictionary(found).toInt
          loop(index + 1)
      loop(0)
      if anyAbsent then java.util.Arrays.fill(presentRef(0), slot, slot + count, true)

  // Buffers are single-use: `input` runs once per decoded batch, so when the values array is
  // already exact-size it is handed over instead of copied.
  def input: WideInput =
    val n = rows
    val values =
      if valuesRef(0).length == n then valuesRef(0) else java.util.Arrays.copyOf(valuesRef(0), n)
    val present = presentForInput(n)
    if !anyAbsent then buildDense(values, present) else build(values, present)

  def select(rows: Array[Int], count: Int): WideInput =
    val source = valuesRef(0)
    val selectedValues = new Array[Int](count)
    if !anyAbsent then
      eachRow(count)(index => selectedValues(index) = source(rows(index)))
      buildDense(selectedValues, allPresent(count))
    else
      val present = presentArray
      val selectedPresent = new Array[Boolean](count)
      eachRow(count) { index =>
        val row = rows(index)
        if present(row) then
          selectedValues(index) = source(row)
          selectedPresent(index) = true
      }
      build(selectedValues, selectedPresent)

private[parquet] final class Int32Buffer(name: String, initial: Int = 16)
    extends IntValueBuffer(name, initial):
  protected def build(values: Array[Int], present: Array[Boolean]): WideInput =
    WideInput.ownedNullableInts(name, values, present)
  override protected def buildDense(values: Array[Int], present: Array[Boolean]): WideInput =
    WideInput.ownedInts(name, values, present, fullyPresent = true)

private[parquet] final class DateBuffer(name: String, initial: Int = 16)
    extends IntValueBuffer(name, initial):
  protected def build(values: Array[Int], present: Array[Boolean]): WideInput =
    WideInput.ownedNullableDates(name, values, present)
  override protected def buildDense(values: Array[Int], present: Array[Boolean]): WideInput =
    WideInput.ownedNullableDates(name, values, present, fullyPresent = true)

private[parquet] abstract class LongValueBuffer(name: String, initial: Int)
    extends ValueBuffer(name):
  protected def build(values: Array[Long], present: Array[Boolean]): WideInput
  protected def buildDense(values: Array[Long], present: Array[Boolean]): WideInput =
    build(values, present)
  private val valuesRef = new Array[Array[Long]](1)
  valuesRef(0) = new Array[Long](math.max(16, initial))

  protected def capacity: Int = valuesRef(0).length
  protected def growValues(next: Int): Unit =
    valuesRef(0) = java.util.Arrays.copyOf(valuesRef(0), next)
  protected def writeAbsent(slot: Int): Unit = valuesRef(0)(slot) = 0L

  def add(value: Long): Unit =
    val slot = reserve()
    valuesRef(0)(slot) = value
    markPresent(slot)

  /** Appends `count` raw little-endian 64-bit values from `page` at `start`, all present. */
  def addPlainLongs(page: Array[Byte], start: Int, count: Int): Unit =
    if count > 0 then
      val slot = reserveMany(count)
      val values = valuesRef(0)
      val end = slot + count
      val _ = java.nio.ByteBuffer
        .wrap(page, start, count * 8)
        .order(java.nio.ByteOrder.LITTLE_ENDIAN)
        .asLongBuffer()
        .get(values, slot, count)
      if anyAbsent then java.util.Arrays.fill(presentRef(0), slot, end, true)

  /** Appends `count` sign-extended little-endian 32-bit values, all present. */
  def addPlainInt32s(page: Array[Byte], start: Int, count: Int): Unit =
    if count > 0 then
      val slot = reserveMany(count)
      val values = valuesRef(0)
      val end = slot + count
      @tailrec def loop(at: Int, p: Int): Unit =
        if at < end then
          values(at) = ((page(p) & 0xff) |
            ((page(p + 1) & 0xff) << 8) |
            ((page(p + 2) & 0xff) << 16) |
            ((page(p + 3) & 0xff) << 24)).toLong
          loop(at + 1, p + 4)
      loop(slot, start)
      if anyAbsent then java.util.Arrays.fill(presentRef(0), slot, end, true)

  /** Appends dictionary-selected long values, all present, validating each index. */
  def addIndexedLongs(
      dictionary: Array[Long],
      indices: Array[Int],
      count: Int,
      where: String,
  ): Unit =
    if count > 0 then
      val slot = reserveMany(count)
      val values = valuesRef(0)
      val size = dictionary.length
      @tailrec def loop(index: Int): Unit =
        if index < count then
          val found = indices(index)
          if java.lang.Integer.compareUnsigned(found, size) >= 0 then
            throw ScarletFailure.user(
              s"$where: dictionary index $found is outside the $size-entry dictionary",
            )
          values(slot + index) = dictionary(found)
          loop(index + 1)
      loop(0)
      if anyAbsent then java.util.Arrays.fill(presentRef(0), slot, slot + count, true)

  // Buffers are single-use: `input` runs once per decoded batch, so when the values array is
  // already exact-size it is handed over instead of copied.
  def input: WideInput =
    val n = rows
    val values =
      if valuesRef(0).length == n then valuesRef(0) else java.util.Arrays.copyOf(valuesRef(0), n)
    val present = presentForInput(n)
    if !anyAbsent then buildDense(values, present) else build(values, present)

  def select(rows: Array[Int], count: Int): WideInput =
    val source = valuesRef(0)
    val selectedValues = new Array[Long](count)
    if !anyAbsent then
      eachRow(count)(index => selectedValues(index) = source(rows(index)))
      buildDense(selectedValues, allPresent(count))
    else
      val present = presentArray
      val selectedPresent = new Array[Boolean](count)
      eachRow(count) { index =>
        val row = rows(index)
        if present(row) then
          selectedValues(index) = source(row)
          selectedPresent(index) = true
      }
      build(selectedValues, selectedPresent)

private[parquet] final class Int64Buffer(name: String, initial: Int = 16)
    extends LongValueBuffer(name, initial):
  protected def build(values: Array[Long], present: Array[Boolean]): WideInput =
    WideInput.ownedNullableLongs(name, values, present)
  override protected def buildDense(values: Array[Long], present: Array[Boolean]): WideInput =
    WideInput.ownedLongs(name, values, present, fullyPresent = true)

private[parquet] final class DecimalBuffer(
    name: String,
    precision: Int,
    scale: Int,
    initial: Int = 16,
) extends LongValueBuffer(name, initial):
  // True while every written value is already known to fit `precision` (e.g., from a
  // range-checked dictionary or INT32 with precision >= 10).
  private val validatedRef = Array(true)

  override def add(value: Long): Unit =
    validatedRef(0) = false
    super.add(value)

  /** Appends a value already proven to fit `precision` (e.g. from a validated dictionary). */
  def addValidated(value: Long): Unit =
    super.add(value)

  override def addPlainLongs(page: Array[Byte], start: Int, count: Int): Unit =
    if count > 0 then validatedRef(0) = false
    super.addPlainLongs(page, start, count)

  override def addPlainInt32s(page: Array[Byte], start: Int, count: Int): Unit =
    if count > 0 && precision < 10 then validatedRef(0) = false
    super.addPlainInt32s(page, start, count)

  override def addIndexedLongs(
      dictionary: Array[Long],
      indices: Array[Int],
      count: Int,
      where: String,
  ): Unit =
    if count > 0 then validatedRef(0) = false
    super.addIndexedLongs(dictionary, indices, count, where)

  def addIndexedValidatedLongs(
      dictionary: Array[Long],
      indices: Array[Int],
      count: Int,
      where: String,
      dictValidated: Boolean,
  ): Unit =
    if count > 0 && !dictValidated then validatedRef(0) = false
    super.addIndexedLongs(dictionary, indices, count, where)

  protected def build(values: Array[Long], present: Array[Boolean]): WideInput =
    if validatedRef(0) then
      WideInput.trustedNullableDecimals(name, precision, scale, values, present)
    else WideInput.ownedNullableDecimals(name, precision, scale, values, present)

  override protected def buildDense(values: Array[Long], present: Array[Boolean]): WideInput =
    if validatedRef(0) then
      WideInput.trustedNullableDecimals(
        name,
        precision,
        scale,
        values,
        present,
        fullyPresent = true,
      )
    else WideInput.ownedDecimals(name, precision, scale, values, present, fullyPresent = true)

/** A decimal of 19 through 38 digits, stored as two longs in [[Decimal38]] form. */
private[parquet] final class WideDecimalBuffer(
    name: String,
    precision: Int,
    scale: Int,
    initial: Int = 16,
) extends ValueBuffer(name):
  private val highsRef = new Array[Array[Long]](1)
  private val lowsRef = new Array[Array[Long]](1)
  highsRef(0) = new Array[Long](math.max(16, initial))
  lowsRef(0) = new Array[Long](math.max(16, initial))

  protected def capacity: Int = lowsRef(0).length
  protected def growValues(next: Int): Unit =
    highsRef(0) = java.util.Arrays.copyOf(highsRef(0), next)
    lowsRef(0) = java.util.Arrays.copyOf(lowsRef(0), next)
  protected def writeAbsent(slot: Int): Unit =
    highsRef(0)(slot) = 0L
    lowsRef(0)(slot) = 0L

  def add(high: Long, low: Long): Unit =
    val slot = reserve()
    highsRef(0)(slot) = high
    lowsRef(0)(slot) = low
    markPresent(slot)

  def addFixed(cursor: Cursor, byteLength: Int): Unit =
    val (high, low) = PlainCodecs.readFixed128(cursor, byteLength)
    add(high, low)

  def addIndexedWides(
      highs: Array[Long],
      lows: Array[Long],
      indices: Array[Int],
      count: Int,
      where: String,
  ): Unit =
    if count > 0 then
      val slot = reserveMany(count)
      val highOut = highsRef(0)
      val lowOut = lowsRef(0)
      val size = lows.length
      @tailrec def loop(index: Int): Unit =
        if index < count then
          val found = indices(index)
          if java.lang.Integer.compareUnsigned(found, size) >= 0 then
            throw ScarletFailure.user(
              s"$where: dictionary index $found is outside the $size-entry dictionary",
            )
          highOut(slot + index) = highs(found)
          lowOut(slot + index) = lows(found)
          loop(index + 1)
      loop(0)
      if anyAbsent then java.util.Arrays.fill(presentRef(0), slot, slot + count, true)

  def input: WideInput =
    val n = rows
    val highs =
      if highsRef(0).length == n then highsRef(0) else java.util.Arrays.copyOf(highsRef(0), n)
    val lows =
      if lowsRef(0).length == n then lowsRef(0) else java.util.Arrays.copyOf(lowsRef(0), n)
    WideInput.ownedWideDecimals(name, precision, scale, highs, lows, presentForInput(n))

  def select(rows: Array[Int], count: Int): WideInput =
    val sourceHighs = highsRef(0)
    val sourceLows = lowsRef(0)
    val selectedHighs = new Array[Long](count)
    val selectedLows = new Array[Long](count)
    if !anyAbsent then
      eachRow(count) { index =>
        val row = rows(index)
        selectedHighs(index) = sourceHighs(row)
        selectedLows(index) = sourceLows(row)
      }
      WideInput.ownedWideDecimals(
        name,
        precision,
        scale,
        selectedHighs,
        selectedLows,
        allPresent(count),
      )
    else
      val present = presentArray
      val selectedPresent = new Array[Boolean](count)
      eachRow(count) { index =>
        val row = rows(index)
        if present(row) then
          selectedHighs(index) = sourceHighs(row)
          selectedLows(index) = sourceLows(row)
          selectedPresent(index) = true
      }
      WideInput.ownedWideDecimals(
        name,
        precision,
        scale,
        selectedHighs,
        selectedLows,
        selectedPresent,
      )

private[parquet] final class TimestampBuffer(name: String, millis: Boolean, initial: Int = 16)
    extends LongValueBuffer(name, initial):
  override def add(value: Long): Unit =
    super.add(if millis then scaledToMicros(value) else value)

  /** Appends an already-scaled microsecond timestamp without re-scaling. */
  def addMicros(value: Long): Unit = super.add(value)

  protected def build(values: Array[Long], present: Array[Boolean]): WideInput =
    WideInput.ownedNullableTimestamps(name, values, present)
  override protected def buildDense(values: Array[Long], present: Array[Boolean]): WideInput =
    WideInput.ownedNullableTimestamps(name, values, present, fullyPresent = true)

  private def scaledToMicros(value: Long): Long =
    if value > Long.MaxValue / 1000L || value < Long.MinValue / 1000L then
      throw ScarletFailure.user(
        s"column '$name' is a TIMESTAMP of $value millis, whose x1000 leaves the micros range",
      )
    else value * 1000L

private[parquet] final class TimeBuffer(name: String, millis: Boolean, initial: Int = 16)
    extends LongValueBuffer(name, initial):
  override def add(value: Long): Unit =
    super.add(if millis then scaledToMicros(value) else value)

  /** Appends an already-scaled microsecond time without re-scaling. */
  def addMicros(value: Long): Unit = super.add(value)

  protected def build(values: Array[Long], present: Array[Boolean]): WideInput =
    WideInput.ownedNullableTimes(name, values, present)
  override protected def buildDense(values: Array[Long], present: Array[Boolean]): WideInput =
    WideInput.ownedNullableTimes(name, values, present)

  private def scaledToMicros(value: Long): Long =
    if value > Long.MaxValue / 1000L || value < Long.MinValue / 1000L then
      throw ScarletFailure.user(
        s"column '$name' is a TIME of $value millis, whose x1000 leaves the micros range",
      )
    else value * 1000L

private[parquet] abstract class DoubleValueBuffer(name: String, initial: Int)
    extends ValueBuffer(name):
  protected def build(values: Array[Double], present: Array[Boolean]): WideInput
  protected def buildDense(values: Array[Double], present: Array[Boolean]): WideInput =
    build(values, present)
  private val valuesRef = new Array[Array[Double]](1)
  valuesRef(0) = new Array[Double](math.max(16, initial))

  protected def capacity: Int = valuesRef(0).length
  protected def growValues(next: Int): Unit =
    valuesRef(0) = java.util.Arrays.copyOf(valuesRef(0), next)
  protected def writeAbsent(slot: Int): Unit = valuesRef(0)(slot) = 0.0

  def add(value: Double): Unit =
    val slot = reserve()
    valuesRef(0)(slot) = value
    markPresent(slot)

  def input: WideInput =
    val n = rows
    val values =
      if valuesRef(0).length == n then valuesRef(0) else java.util.Arrays.copyOf(valuesRef(0), n)
    val present = presentForInput(n)
    if !anyAbsent then buildDense(values, present) else build(values, present)

  def select(rows: Array[Int], count: Int): WideInput =
    val source = valuesRef(0)
    val selectedValues = new Array[Double](count)
    if !anyAbsent then
      eachRow(count)(index => selectedValues(index) = source(rows(index)))
      buildDense(selectedValues, allPresent(count))
    else
      val present = presentArray
      val selectedPresent = new Array[Boolean](count)
      eachRow(count) { index =>
        val row = rows(index)
        if present(row) then
          selectedValues(index) = source(row)
          selectedPresent(index) = true
      }
      build(selectedValues, selectedPresent)

private[parquet] final class Float64Buffer(name: String, initial: Int = 16)
    extends DoubleValueBuffer(name, initial):
  protected def build(values: Array[Double], present: Array[Boolean]): WideInput =
    WideInput.ownedNullableDoubles(name, values, present)
  override protected def buildDense(values: Array[Double], present: Array[Boolean]): WideInput =
    WideInput.ownedDoubles(name, values, present, fullyPresent = true)

private[parquet] abstract class FloatValueBuffer(name: String, initial: Int)
    extends ValueBuffer(name):
  protected def build(values: Array[Float], present: Array[Boolean]): WideInput
  protected def buildDense(values: Array[Float], present: Array[Boolean]): WideInput =
    build(values, present)
  private val valuesRef = new Array[Array[Float]](1)
  valuesRef(0) = new Array[Float](math.max(16, initial))

  protected def capacity: Int = valuesRef(0).length
  protected def growValues(next: Int): Unit =
    valuesRef(0) = java.util.Arrays.copyOf(valuesRef(0), next)
  protected def writeAbsent(slot: Int): Unit = valuesRef(0)(slot) = 0.0f

  def add(value: Float): Unit =
    val slot = reserve()
    valuesRef(0)(slot) = value
    markPresent(slot)

  def input: WideInput =
    val n = rows
    val values =
      if valuesRef(0).length == n then valuesRef(0) else java.util.Arrays.copyOf(valuesRef(0), n)
    val present = presentForInput(n)
    if !anyAbsent then buildDense(values, present) else build(values, present)

  def select(rows: Array[Int], count: Int): WideInput =
    val source = valuesRef(0)
    val selectedValues = new Array[Float](count)
    if !anyAbsent then
      eachRow(count)(index => selectedValues(index) = source(rows(index)))
      buildDense(selectedValues, allPresent(count))
    else
      val present = presentArray
      val selectedPresent = new Array[Boolean](count)
      eachRow(count) { index =>
        val row = rows(index)
        if present(row) then
          selectedValues(index) = source(row)
          selectedPresent(index) = true
      }
      build(selectedValues, selectedPresent)

private[parquet] final class Float32Buffer(name: String, initial: Int = 16)
    extends FloatValueBuffer(name, initial):
  protected def build(values: Array[Float], present: Array[Boolean]): WideInput =
    WideInput.ownedNullableFloats(name, values, present)
  override protected def buildDense(values: Array[Float], present: Array[Boolean]): WideInput =
    WideInput.ownedFloats(name, values, present, fullyPresent = true)

private[parquet] abstract class BoolValueBuffer(name: String, initial: Int)
    extends ValueBuffer(name):
  protected def build(values: Array[Boolean], present: Array[Boolean]): WideInput
  protected def buildDense(values: Array[Boolean], present: Array[Boolean]): WideInput =
    build(values, present)
  private val valuesRef = new Array[Array[Boolean]](1)
  valuesRef(0) = new Array[Boolean](math.max(16, initial))

  protected def capacity: Int = valuesRef(0).length
  protected def growValues(next: Int): Unit =
    valuesRef(0) = java.util.Arrays.copyOf(valuesRef(0), next)
  protected def writeAbsent(slot: Int): Unit = valuesRef(0)(slot) = false

  def add(value: Boolean): Unit =
    val slot = reserve()
    valuesRef(0)(slot) = value
    markPresent(slot)

  def input: WideInput =
    val n = rows
    val values =
      if valuesRef(0).length == n then valuesRef(0) else java.util.Arrays.copyOf(valuesRef(0), n)
    val present = presentForInput(n)
    if !anyAbsent then buildDense(values, present) else build(values, present)

  def select(rows: Array[Int], count: Int): WideInput =
    val source = valuesRef(0)
    val selectedValues = new Array[Boolean](count)
    if !anyAbsent then
      eachRow(count)(index => selectedValues(index) = source(rows(index)))
      buildDense(selectedValues, allPresent(count))
    else
      val present = presentArray
      val selectedPresent = new Array[Boolean](count)
      eachRow(count) { index =>
        val row = rows(index)
        if present(row) then
          selectedValues(index) = source(row)
          selectedPresent(index) = true
      }
      build(selectedValues, selectedPresent)

private[parquet] final class BoolBuffer(name: String, initial: Int = 16)
    extends BoolValueBuffer(name, initial):
  protected def build(values: Array[Boolean], present: Array[Boolean]): WideInput =
    WideInput.ownedNullableBools(name, values, present)
  override protected def buildDense(values: Array[Boolean], present: Array[Boolean]): WideInput =
    WideInput.ownedBools(name, values, present, fullyPresent = true)

/**
 * A UTF-8 column that keeps a dictionary page's `(codes, dictionary)` while its rows are all
 * dictionary-encoded, so a predicate can test codes, the engine can adopt them without hashing
 * each row, and every row shares its dictionary's String instance. A PLAIN page or a second
 * dictionary falls back to the shared String references, which still allocate nothing per row; a
 * dictionary page decoded once is never decoded again per row.
 */
private[parquet] final class Utf8Buffer(
    name: String,
    initial: Int = 16,
) extends ValueBuffer(name):
  private val valuesRef = new Array[Array[String]](1)
  valuesRef(0) = new Array[String](math.max(16, initial))
  private val dictionaryStore = Array[Array[String]](Array.empty[String])
  private val hashStore = Array(new DictHashes(Array.empty[String]))
  private val hasDictionary = Array(false)
  private val codedStore = Array(true)
  // Slot-aligned with the values while coded, and allocated by the first dictionary, so a PLAIN
  // chunk pays nothing. An absent slot keeps code zero.
  private val codeStore = Array(Array.emptyIntArray)
  // What the strings take that `add` was given. Those of a dictionary are counted with it.
  private val textBytes = Array(0L)

  protected def capacity: Int = valuesRef(0).length
  protected def growValues(next: Int): Unit =
    valuesRef(0) = java.util.Arrays.copyOf(valuesRef(0), next)
    if coded then codeStore(0) = java.util.Arrays.copyOf(codeStore(0), next)
  protected def writeAbsent(slot: Int): Unit = valuesRef(0)(slot) = ""

  def add(value: String): Unit =
    codedStore(0) = false
    textBytes(0) += HeapArrays.EmptyString + value.length
    val slot = reserve()
    valuesRef(0)(slot) = value
    markPresent(slot)

  /**
   * Appends `count` dictionary-selected strings, all present, validating each index. One
   * reservation and one presence fill replace the per-row growth check.
   */
  def addIndexedStrings(
      dictionary: Array[String],
      indices: Array[Int],
      count: Int,
      where: String,
  ): Unit =
    if count > 0 then
      if codedStore(0) then adopt(dictionary)
      val keepCodes = codedStore(0)
      val slot = reserveMany(count)
      val values = valuesRef(0)
      val codes = codeStore(0)
      val size = dictionary.length
      @tailrec def loop(index: Int): Unit =
        if index < count then
          val found = indices(index)
          if java.lang.Integer.compareUnsigned(found, size) >= 0 then
            throw ScarletFailure.user(
              s"$where: dictionary index $found is outside the $size-entry dictionary",
            )
          if keepCodes then codes(slot + index) = found
          values(slot + index) = dictionary(found)
          loop(index + 1)
      loop(0)
      if anyAbsent then java.util.Arrays.fill(presentRef(0), slot, slot + count, true)

  /** Adds one row through the chunk's dictionary; `index` indexes `dictionary`. */
  def addFromDictionary(dictionary: Array[String], index: Int): Unit =
    if codedStore(0) then adopt(dictionary)
    val slot = reserve()
    valuesRef(0)(slot) = dictionary(index)
    if codedStore(0) then codeStore(0)(slot) = index
    markPresent(slot)

  // Keeps the first dictionary; a second one ends coding, since its codes mean other strings.
  private def adopt(dictionary: Array[String]): Unit =
    if !hasDictionary(0) then
      dictionaryStore(0) = dictionary
      hashStore(0) = new DictHashes(dictionary)
      hasDictionary(0) = true
      codeStore(0) = new Array[Int](capacity)
    else if dictionaryStore(0).ne(dictionary) then codedStore(0) = false

  /** The codes and dictionary of every row when the whole chunk stayed dictionary-encoded. */
  def codedColumn: Option[CodedUtf8] =
    if coded then
      val n = rows
      val codes =
        if codeStore(0).length == n then codeStore(0)
        else java.util.Arrays.copyOf(codeStore(0), n)
      if !anyAbsent then Some(CodedUtf8(dictionaryStore(0), codes, Array.emptyBooleanArray, true))
      else Some(CodedUtf8(dictionaryStore(0), codes, presentSnapshot, false))
    else None

  private def coded: Boolean = codedStore(0) && hasDictionary(0)

  private def codeSnapshot: Array[Int] =
    val n = rows
    if codeStore(0).length == n then codeStore(0) else java.util.Arrays.copyOf(codeStore(0), n)

  private def built(
      values: Array[String],
      present: Array[Boolean],
      codes: => Array[Int],
      dense: Boolean,
  ): WideInput =
    val view = if coded then Some(new Utf8Codes(codes, dictionaryStore(0), hashStore(0))) else None
    val whole = dense || WideInputChecks.allSet(present)
    val text =
      if rows == 0 then 0L else (textBytes(0).toDouble / rows * values.length).toLong
    WideInput.ownedCodedStrings(name, values, present, view, whole, text)

  def input: WideInput =
    val n = rows
    val values =
      if valuesRef(0).length == n then valuesRef(0) else java.util.Arrays.copyOf(valuesRef(0), n)
    built(values, presentForInput(n), codeSnapshot, dense = !anyAbsent)

  def select(rows: Array[Int], count: Int): WideInput =
    val source = valuesRef(0)
    val selectedValues = new Array[String](count)
    def codes: Array[Int] =
      val all = codeStore(0)
      val selected = new Array[Int](count)
      eachRow(count)(index => selected(index) = all(rows(index)))
      selected
    if !anyAbsent then
      eachRow(count)(index => selectedValues(index) = source(rows(index)))
      built(selectedValues, allPresent(count), codes, dense = true)
    else
      val present = presentArray
      val selectedPresent = new Array[Boolean](count)
      eachRow(count) { index =>
        val row = rows(index)
        if present(row) then
          selectedValues(index) = source(row)
          selectedPresent(index) = true
        else selectedValues(index) = ""
      }
      built(selectedValues, selectedPresent, codes, dense = false)

/** One dictionary-encoded UTF-8 column decoded for code-based predicate evaluation. */
private[parquet] final case class CodedUtf8(
    dictionary: Array[String],
    codes: Array[Int],
    present: Array[Boolean],
    fullyPresent: Boolean = false,
)

private[parquet] final class BinaryBuffer(name: String, initial: Int = 16)
    extends ValueBuffer(name):
  private val valuesRef = new Array[Array[BinaryBytes]](1)
  valuesRef(0) = new Array[BinaryBytes](math.max(16, initial))

  protected def capacity: Int = valuesRef(0).length
  protected def growValues(next: Int): Unit =
    valuesRef(0) = java.util.Arrays.copyOf(valuesRef(0), next)
  protected def writeAbsent(slot: Int): Unit = valuesRef(0)(slot) = BinaryBytes.empty

  def add(value: BinaryBytes): Unit =
    val slot = reserve()
    valuesRef(0)(slot) = value
    markPresent(slot)

  protected def build(values: Array[BinaryBytes], present: Array[Boolean]): WideInput =
    WideInput.ownedNullableBinaries(name, values, present)
  protected def buildDense(values: Array[BinaryBytes], present: Array[Boolean]): WideInput =
    WideInput.ownedNullableBinaries(name, values, present, fullyPresent = true)

  def input: WideInput =
    val n = rows
    val values =
      if valuesRef(0).length == n then valuesRef(0) else java.util.Arrays.copyOf(valuesRef(0), n)
    val present = presentForInput(n)
    if !anyAbsent then buildDense(values, present) else build(values, present)

  def select(rows: Array[Int], count: Int): WideInput =
    val source = valuesRef(0)
    val selectedValues = new Array[BinaryBytes](count)
    if !anyAbsent then
      eachRow(count)(index => selectedValues(index) = source(rows(index)))
      buildDense(selectedValues, allPresent(count))
    else
      val present = presentArray
      val selectedPresent = new Array[Boolean](count)
      eachRow(count) { index =>
        val row = rows(index)
        if present(row) then
          selectedValues(index) = source(row)
          selectedPresent(index) = true
        else selectedValues(index) = BinaryBytes.empty
      }
      build(selectedValues, selectedPresent)

@SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
private[parquet] final class UuidBuffer(val name: String) extends ColumnBuffer:
  private val msbs = ArrayBuffer.empty[Long]
  private val lssbs = ArrayBuffer.empty[Long]
  private val present = ArrayBuffer.empty[Boolean]
  def rows: Int = present.size
  def addAbsent(): Unit =
    msbs += 0L
    lssbs += 0L
    present += false
  def add(msb: Long, lsb: Long): Unit =
    msbs += msb
    lssbs += lsb
    present += true
  def input: WideInput =
    WideInput.ownedNullableUuids(name, msbs.toArray, lssbs.toArray, present.toArray)

  def select(rows: Array[Int], count: Int): WideInput =
    val sourceMsbs = msbs.toArray
    val sourceLssbs = lssbs.toArray
    val sourcePresent = present.toArray
    val selectedMsbs = Array.tabulate(count) { index =>
      val row = rows(index)
      if sourcePresent(row) then sourceMsbs(row) else 0L
    }
    val selectedLssbs = Array.tabulate(count) { index =>
      val row = rows(index)
      if sourcePresent(row) then sourceLssbs(row) else 0L
    }
    val selectedPresent = Array.tabulate(count)(index => sourcePresent(rows(index)))
    WideInput.ownedNullableUuids(name, selectedMsbs, selectedLssbs, selectedPresent)

private[parquet] object ColumnBuffer:

  /**
   * The buffer for one declared column, decoded from the file's own leaf: the leaf decides only
   * the TIMESTAMP unit (MILLIS scales by an exact x1000), since `validate` has already matched
   * every other part of the two.
   */
  def of(
      field: ColumnField,
      leaf: LeafSchema,
      expectedRows: Int = 16,
  ): ColumnBuffer =
    val initial = math.max(16, expectedRows)
    field.kind match
      case ColumnKind.Unsupported(reason) => UnsupportedColumn.refuse(reason)
      case kind: ColumnKind.Nested =>
        leaf.shape match
          case Some(shape) if shape.kind == kind => new NestedBuffer(field, kind, shape)
          case _ => UnsupportedColumn.nested(kind)
      case ColumnKind.Int32 => Int32Buffer(field.name, initial)
      case ColumnKind.Int64 => Int64Buffer(field.name, initial)
      case ColumnKind.Float64 => Float64Buffer(field.name, initial)
      case ColumnKind.Float32 => Float32Buffer(field.name, initial)
      case ColumnKind.Bool => BoolBuffer(field.name, initial)
      case ColumnKind.Utf8 => Utf8Buffer(field.name, initial)
      case ColumnKind.Decimal(precision, scale) =>
        if precision > DecimalRules.MaxPrecision then
          WideDecimalBuffer(field.name, precision, scale, initial)
        else DecimalBuffer(field.name, precision, scale, initial)
      case ColumnKind.Date => DateBuffer(field.name, initial)
      case ColumnKind.Timestamp => TimestampBuffer(field.name, leaf.timestampMillis, initial)
      case ColumnKind.Time => TimeBuffer(field.name, leaf.timeMillis, initial)
      case ColumnKind.Binary => BinaryBuffer(field.name, initial)
      case ColumnKind.Uuid => UuidBuffer(field.name)
