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

  /** Reserves the arrays of a column of `count` rows, before [[select]] makes it. */
  def reserveSelected(@scala.annotation.unused count: Int): Unit = ()

  /** Gives back what this buffer has reserved, when nothing reads it any more. */
  def drop(): Unit = ()

/** A primitive fill: the generic Array.fill writes each flag through a boxed closure. */
private def allPresent(count: Int): Array[Boolean] =
  val flags = new Array[Boolean](count)
  java.util.Arrays.fill(flags, true)
  flags

@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[parquet] abstract class ValueBuffer(val name: String) extends ColumnBuffer:
  /* The arrays are reserved before they are made, and grow by doubling, so no row pays for it. */
  private var held = new Reservation(None)
  private var mine = 0L
  // The part of `mine` for what the slots refer to, and how much of that is used.
  private var content = 0L
  private var used = 0L

  /** Counts with `by` from here on. The caller has added `first`, the first arrays of this. */
  final private[parquet] def countWith(by: Reservation, first: Long): this.type =
    held = by
    mine = first
    this

  protected final def reserveBytes(bytes: Long): Unit =
    held.add(bytes)
    mine += bytes

  /** Counts what a slot refers to, a step at a time. */
  protected final def addContent(bytes: Long): Unit =
    used += bytes
    if used > content then
      val step = math.max(ValueBuffer.ContentStep, used - content)
      reserveBytes(step)
      content += step

  /** Counts bytes that the slots refer to, or gives them back when they are negative. */
  protected final def reserveContent(bytes: Long): Unit =
    reserveBytes(bytes)
    content += bytes
    used += bytes

  /** Counts bytes that stay when this is dropped. */
  protected final def reserveKept(bytes: Long): Unit = held.add(bytes)

  /** No row that was selected refers to the content any more. */
  protected final def dropContent(): Unit =
    content = 0L
    used = 0L

  /** The bytes of one value slot. */
  private[parquet] def width: Int

  protected final def presentAt(row: Int): Boolean = !absentRef(0) || presentRef(0)(row)

  private def slots(count: Int): Long = HeapArrays.bytes(count, width)

  private def grow(next: Int): Unit =
    val before = capacity
    reserveBytes(slots(next) + (if absentRef(0) then HeapArrays.bytes(next, 1) else 0L))
    growValues(next)
    if absentRef(0) then presentRef(0) = java.util.Arrays.copyOf(presentRef(0), next)
    reserveBytes(-slots(before) - (if absentRef(0) then HeapArrays.bytes(before, 1) else 0L))

  override def reserveSelected(count: Int): Unit =
    held.add(slots(count) + HeapArrays.bytes(count, 1))

  // The rows that were selected still refer to the content.
  override def drop(): Unit = reserveBytes(content - mine)

  /* Allocated lazily on the first absent row; while `!anyAbsent`, presence is tracked by flag
   * only. */
  protected val presentRef = new Array[Array[Boolean]](1)
  protected val absentRef = new Array[Boolean](1)
  protected val sizeRef = new Array[Int](1)
  presentRef(0) = Array.emptyBooleanArray

  final def rows: Int = sizeRef(0)

  /** Ids of present rows. `count == rows` and an empty array means every row is present. */
  private[parquet] final def presentIds(): (Array[Int], Int) =
    val count = rows
    if !anyAbsent then (Array.emptyIntArray, count)
    else
      val flags = presentRef(0)
      val ids = new Array[Int](count)
      var found = 0
      var row = 0
      while row < count do
        if flags(row) then
          ids(found) = row
          found += 1
        row += 1
      (ids, found)

  protected def capacity: Int
  protected def growValues(next: Int): Unit
  protected def writeAbsent(slot: Int): Unit

  protected inline def reserve(): Int =
    val slot = sizeRef(0)
    if slot == capacity then grow(math.max(16, capacity * 2))
    sizeRef(0) = slot + 1
    slot

  protected inline def markPresent(slot: Int): Unit =
    if absentRef(0) then presentRef(0)(slot) = true

  /** Reserves `count` consecutive slots, growing once when needed; returns the first slot. */
  protected def reserveMany(count: Int): Int =
    val slot = sizeRef(0)
    val needed = slot + count
    if needed > capacity then
      grow(math.max(16, Integer.highestOneBit(math.max(1, needed - 1)) << 1))
    sizeRef(0) = needed
    slot

  protected final def presentArray: Array[Boolean] = presentRef(0)

  protected final def presentSnapshot: Array[Boolean] =
    if !absentRef(0) then allPresent(rows)
    else java.util.Arrays.copyOf(presentRef(0), rows)

  protected final def presentForInput(n: Int): Array[Boolean] =
    if !absentRef(0) then
      reserveBytes(HeapArrays.bytes(n, 1))
      allPresent(n)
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
      reserveBytes(HeapArrays.bytes(capacity, 1))
      val bits = new Array[Boolean](capacity)
      if slot > 0 then java.util.Arrays.fill(bits, 0, slot, true)
      presentRef(0) = bits
      absentRef(0) = true
    writeAbsent(slot)
    onAbsent()

  protected def onAbsent(): Unit = ()

private[parquet] object ValueBuffer:
  private val ContentStep = 1L << 18

@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[parquet] abstract class IntValueBuffer(name: String, initial: Int)
    extends ValueBuffer(name):
  protected def build(values: Array[Int], present: Array[Boolean]): WideInput
  protected def buildDense(values: Array[Int], present: Array[Boolean]): WideInput =
    build(values, present)
  private[parquet] def width: Int = 4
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

  /**
   * Rows whose signed value can still be in the top, plus absent rows while the heap is not full.
   * Every present value is recorded first. A row kept before a better lead arrived is then
   * dropped. A tie stays.
   */
  private[parquet] final def leadIds(bound: TextLeadGate.Bound): (Array[Int], Int) =
    val count = rows
    val values = valuesRef(0)
    val ids = new Array[Int](count)
    val absent = anyAbsent
    val flags = presentRef(0)
    var row = 0
    while row < count do
      if !absent || flags(row) then bound.observe(TextLeadGate.ordered(values(row).toLong))
      row += 1
    val open = !bound.full
    var found = 0
    row = 0
    while row < count do
      if !absent || flags(row) then
        if !bound.worse(TextLeadGate.ordered(values(row).toLong)) then
          ids(found) = row
          found += 1
      else if open then
        ids(found) = row
        found += 1
      row += 1
    (ids, found)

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
  private[parquet] def width: Int = 8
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
  // Two longs.
  private[parquet] def width: Int = 16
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
  private[parquet] def width: Int = 8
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
  private[parquet] def width: Int = 4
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
  private[parquet] def width: Int = 1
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
 * A UTF-8 column, which holds a code for each row and makes no string. While every row comes from
 * one dictionary, the codes are those of the file, so a predicate can test codes. A PLAIN page or
 * a second dictionary moves the text of the rows into a dictionary that is made here, where a text
 * is kept once. An absent row has code zero.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
private[parquet] final class Utf8Buffer(
    name: String,
    initial: Int = 16,
) extends ValueBuffer(name):
  private[parquet] def width: Int = 4
  private var codes = new Array[Int](math.max(16, initial))
  // The only dictionary so far. Null before the first one, and once `gather` is made.
  private var dictionary: Texts = null
  private var hashes: DictHashes = null
  private var gather: TextGather = null
  // The dictionary that `mapped` is for: the code in `gather` of each entry plus one, or zero.
  private var source: Texts = null
  private var mapped = Array.emptyIntArray
  // This column's lead, or null when it is not gated. Resolved on the first plain value.
  private var leadGate: TextLeadGate.Bound = null
  private var leadKnown = false

  protected def capacity: Int = codes.length
  protected def growValues(next: Int): Unit = codes = java.util.Arrays.copyOf(codes, next)
  protected def writeAbsent(slot: Int): Unit = codes(slot) = 0

  private def put(code: Int): Unit =
    val slot = reserve()
    codes(slot) = code
    markPresent(slot)

  /** Adds the UTF-8 text in `bytes` from `from` until `until`. */
  def add(bytes: Array[Byte], from: Int, until: Int): Unit =
    // A damaged page can claim any length.
    val _ = java.util.Objects.checkFromToIndex(from, until, bytes.length)
    val bound = leadBound
    if (bound ne null) && bound.rejects(TextBytes.lead(bytes, from, until)) then addAbsent()
    else put(gathering().add(bytes, from, until))

  def add(value: String): Unit =
    val bound = leadBound
    if (bound ne null) && bound.rejects(TextBytes.lead(value)) then addAbsent()
    else put(gathering().add(value))

  /**
   * The lead gate for this column, or null when this column is not gated. Resolved once, so later
   * values do not look up the thread or compare the column name.
   */
  private def leadBound: TextLeadGate.Bound =
    if !leadKnown then
      leadKnown = true
      leadGate = TextLeadGate.active match
        case Some(spec) if spec.column == name => TextLeadGate.bind(spec)
        case _ => null
    leadGate

  private def gathering(): TextGather =
    if gather eq null then
      gather = new TextGather(Utf8Buffer.FirstTexts, reserveContent)
      if dictionary ne null then
        mapping(dictionary)
        dictionary = null
        // A column that was given out before may have the old array.
        codes = codes.clone()
        var row = 0
        while row < rows do
          if presentAt(row) then codes(row) = moved(codes(row))
          row += 1
    gather

  private def mapping(texts: Texts): Unit =
    reserveBytes(HeapArrays.bytes(texts.length, 4) - HeapArrays.bytes(mapped.length, 4))
    source = texts
    mapped = new Array[Int](texts.length)

  /** The code in `gather` of entry `code` of `source`. */
  private def moved(code: Int): Int =
    val known = mapped(code)
    if known != 0 then known - 1
    else
      val found = gather.add(source, code)
      mapped(code) = found + 1
      found

  /** Makes `texts` the dictionary of the rows that come next. */
  private def use(texts: Texts): Unit =
    if gather eq null then
      if dictionary eq null then
        dictionary = texts
        hashes = new DictHashes(texts)
      else if dictionary ne texts then { val _ = gathering() }
    if (gather ne null) && (source ne texts) then mapping(texts)

  /** Appends `count` rows that are present, by their index in `texts`, and checks each index. */
  def addIndexedStrings(
      texts: Texts,
      indices: Array[Int],
      count: Int,
      where: String,
  ): Unit =
    if count > 0 then
      use(texts)
      val slot = reserveMany(count)
      val size = texts.length
      var index = 0
      while index < count do
        val found = indices(index)
        if java.lang.Integer.compareUnsigned(found, size) >= 0 then
          throw ScarletFailure.user(
            s"$where: dictionary index $found is outside the $size-entry dictionary",
          )
        codes(slot + index) = if gather eq null then found else moved(found)
        index += 1
      if anyAbsent then java.util.Arrays.fill(presentRef(0), slot, slot + count, true)

  /** Adds one row through the chunk's dictionary; `index` indexes `texts`. */
  def addFromDictionary(texts: Texts, index: Int): Unit =
    use(texts)
    val code = java.util.Objects.checkIndex(index, texts.length)
    put(if gather eq null then code else moved(code))

  /** The codes and dictionary of every row when the whole chunk stayed dictionary-encoded. */
  def codedColumn: Option[CodedUtf8] =
    if dictionary eq null then None
    else
      reserveContent(dictionary.unmade(dictionary.length))
      if !anyAbsent then
        Some(CodedUtf8(dictionary.all, codeSnapshot, Array.emptyBooleanArray, true))
      else Some(CodedUtf8(dictionary.all, codeSnapshot, presentSnapshot, false))

  private def codeSnapshot: Array[Int] =
    if codes.length == rows then codes else java.util.Arrays.copyOf(codes, rows)

  private def built(
      picked: Array[Int],
      present: Array[Boolean],
      texts: Texts,
      hashes: DictHashes,
      dense: Boolean,
  ): WideInput =
    val whole = dense || WideInputChecks.allSet(present)
    val view = new Utf8Codes(picked, texts, hashes)
    WideInput.codedText(name, view, Array.empty[String], present, whole)

  /** A column in which every row is absent, or that has no rows. */
  private def blank(present: Array[Boolean]): WideInput =
    WideInput.ownedNullableStrings(name, Array.fill(present.length)(""), present)

  private def texts: (Texts, DictHashes) =
    if gather eq null then (dictionary, hashes) else gather.view

  private def empty: Boolean =
    if gather eq null then dictionary eq null else gather.size == 0

  def input: WideInput =
    val present = presentForInput(rows)
    if empty then blank(present)
    else
      val (found, hashed) = texts
      built(codeSnapshot, present, found, hashed, dense = !anyAbsent)

  def select(rows: Array[Int], count: Int): WideInput =
    val present =
      if !anyAbsent then allPresent(count)
      else
        val flags = new Array[Boolean](count)
        eachRow(count)(index => flags(index) = presentAt(rows(index)))
        flags
    if empty then blank(present)
    else
      val picked = new Array[Int](count)
      eachRow(count)(index => picked(index) = codes(rows(index)))
      val (all, hashed) = texts
      // Few rows take their texts out of a dictionary made here, so that they do not hold it all.
      if (gather eq null) || count > all.length / 2 then
        built(picked, present, all, hashed, dense = !anyAbsent)
      else
        val few = new TextGather(math.max(count, 1), reserveKept)
        eachRow(count) { index =>
          if present(index) then picked(index) = few.add(all, picked(index))
        }
        dropContent()
        if few.size == 0 then blank(present)
        else
          val (kept, keptHashes) = few.view
          built(picked, present, kept, keptHashes, dense = !anyAbsent)

private[parquet] object Utf8Buffer:
  /** The room for texts that a column starts with. */
  private inline val FirstTexts = 256

/** One dictionary-encoded UTF-8 column decoded for code-based predicate evaluation. */
private[parquet] final case class CodedUtf8(
    dictionary: Array[String],
    codes: Array[Int],
    present: Array[Boolean],
    fullyPresent: Boolean = false,
)

private[parquet] final class BinaryBuffer(name: String, initial: Int = 16)
    extends ValueBuffer(name):
  private[parquet] def width: Int = HeapArrays.Reference
  private val valuesRef = new Array[Array[BinaryBytes]](1)
  valuesRef(0) = new Array[BinaryBytes](math.max(16, initial))

  protected def capacity: Int = valuesRef(0).length
  protected def growValues(next: Int): Unit =
    valuesRef(0) = java.util.Arrays.copyOf(valuesRef(0), next)
  protected def writeAbsent(slot: Int): Unit = valuesRef(0)(slot) = BinaryBytes.empty

  def add(value: BinaryBytes): Unit =
    addContent(HeapArrays.Object + HeapArrays.bytes(value.length, 1))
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
   * every other part of the two. `held` gets the bytes of its arrays before each is made.
   */
  def of(
      field: ColumnField,
      leaf: LeafSchema,
      expectedRows: Int = 16,
      held: Reservation = new Reservation(None),
  ): ColumnBuffer =
    val initial = math.max(16, expectedRows)
    val first = field.kind match
      case ColumnKind.Unsupported(_) | _: ColumnKind.Nested => 0L
      case ColumnKind.Decimal(precision, _) if precision > DecimalRules.MaxPrecision =>
        HeapArrays.bytes(initial, 16)
      // Two boxed longs, and a slot for each of them and for the flag.
      case ColumnKind.Uuid => initial * (2L * 24L + 3L * HeapArrays.Reference)
      case ColumnKind.Int32 | ColumnKind.Date | ColumnKind.Float32 | ColumnKind.Utf8 =>
        HeapArrays.bytes(initial, 4)
      case ColumnKind.Bool => HeapArrays.bytes(initial, 1)
      case ColumnKind.Binary => HeapArrays.bytes(initial, HeapArrays.Reference)
      case _ => HeapArrays.bytes(initial, 8)
    held.add(first)
    empty(field, leaf, initial) match
      case buffer: ValueBuffer => buffer.countWith(held, first)
      case other => other

  private def empty(field: ColumnField, leaf: LeafSchema, initial: Int): ColumnBuffer =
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
