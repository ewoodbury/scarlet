package com.ewoodbury.scarlet.parquet

import scala.collection.mutable.ArrayBuffer

import com.ewoodbury.scarlet.core.{BinaryBytes, ColumnField, ColumnKind, WideInput}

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

private[parquet] abstract class ValueBuffer(val name: String) extends ColumnBuffer:
  protected val presentRef = new Array[Array[Boolean]](1)
  protected val sizeRef = new Array[Int](1)
  presentRef(0) = new Array[Boolean](16)

  final def rows: Int = sizeRef(0)

  protected def capacity: Int
  protected def growValues(next: Int): Unit
  protected def writeAbsent(slot: Int): Unit

  protected inline def reserve(): Int =
    val slot = sizeRef(0)
    if slot == capacity then
      val next = math.max(16, capacity * 2)
      growValues(next)
      presentRef(0) = java.util.Arrays.copyOf(presentRef(0), next)
    sizeRef(0) = slot + 1
    slot

  protected inline def markPresent(slot: Int): Unit = presentRef(0)(slot) = true

  protected final def presentArray: Array[Boolean] = presentRef(0)

  protected final def presentSnapshot: Array[Boolean] =
    java.util.Arrays.copyOf(presentRef(0), rows)

  protected inline def eachRow(count: Int)(inline body: Int => Unit): Unit =
    val index = new Array[Int](1)
    while index(0) < count do
      body(index(0))
      index(0) = index(0) + 1

  final def addAbsent(): Unit =
    val slot = reserve()
    writeAbsent(slot)
    onAbsent()

  protected def onAbsent(): Unit = ()

private[parquet] abstract class IntValueBuffer(name: String) extends ValueBuffer(name):
  protected def build(values: Array[Int], present: Array[Boolean]): WideInput
  private val valuesRef = new Array[Array[Int]](1)
  valuesRef(0) = new Array[Int](16)

  protected def capacity: Int = valuesRef(0).length
  protected def growValues(next: Int): Unit =
    valuesRef(0) = java.util.Arrays.copyOf(valuesRef(0), next)
  protected def writeAbsent(slot: Int): Unit = valuesRef(0)(slot) = 0

  def add(value: Int): Unit =
    val slot = reserve()
    valuesRef(0)(slot) = value
    markPresent(slot)

  def input: WideInput =
    val n = rows
    build(
      java.util.Arrays.copyOf(valuesRef(0), n),
      java.util.Arrays.copyOf(presentArray, n),
    )

  def select(rows: Array[Int], count: Int): WideInput =
    val source = valuesRef(0)
    val present = presentArray
    val selectedValues = new Array[Int](count)
    val selectedPresent = new Array[Boolean](count)
    eachRow(count) { index =>
      val row = rows(index)
      if present(row) then
        selectedValues(index) = source(row)
        selectedPresent(index) = true
    }
    build(selectedValues, selectedPresent)

private[parquet] final class Int32Buffer(name: String) extends IntValueBuffer(name):
  protected def build(values: Array[Int], present: Array[Boolean]): WideInput =
    WideInput.ownedNullableInts(name, values, present)

private[parquet] final class DateBuffer(name: String) extends IntValueBuffer(name):
  protected def build(values: Array[Int], present: Array[Boolean]): WideInput =
    WideInput.nullableDates(name, values, present)

private[parquet] abstract class LongValueBuffer(name: String) extends ValueBuffer(name):
  protected def build(values: Array[Long], present: Array[Boolean]): WideInput
  private val valuesRef = new Array[Array[Long]](1)
  valuesRef(0) = new Array[Long](16)

  protected def capacity: Int = valuesRef(0).length
  protected def growValues(next: Int): Unit =
    valuesRef(0) = java.util.Arrays.copyOf(valuesRef(0), next)
  protected def writeAbsent(slot: Int): Unit = valuesRef(0)(slot) = 0L

  def add(value: Long): Unit =
    val slot = reserve()
    valuesRef(0)(slot) = value
    markPresent(slot)

  def input: WideInput =
    val n = rows
    build(
      java.util.Arrays.copyOf(valuesRef(0), n),
      java.util.Arrays.copyOf(presentArray, n),
    )

  def select(rows: Array[Int], count: Int): WideInput =
    val source = valuesRef(0)
    val present = presentArray
    val selectedValues = new Array[Long](count)
    val selectedPresent = new Array[Boolean](count)
    eachRow(count) { index =>
      val row = rows(index)
      if present(row) then
        selectedValues(index) = source(row)
        selectedPresent(index) = true
    }
    build(selectedValues, selectedPresent)

private[parquet] final class Int64Buffer(name: String) extends LongValueBuffer(name):
  protected def build(values: Array[Long], present: Array[Boolean]): WideInput =
    WideInput.ownedNullableLongs(name, values, present)

private[parquet] final class DecimalBuffer(
    name: String,
    precision: Int,
    scale: Int,
) extends LongValueBuffer(name):
  protected def build(values: Array[Long], present: Array[Boolean]): WideInput =
    WideInput.ownedNullableDecimals(name, precision, scale, values, present)

private[parquet] final class TimestampBuffer(name: String, millis: Boolean)
    extends LongValueBuffer(name):
  override def add(value: Long): Unit =
    super.add(if millis then scaledToMicros(value) else value)

  protected def build(values: Array[Long], present: Array[Boolean]): WideInput =
    WideInput.nullableTimestamps(name, values, present)

  private def scaledToMicros(value: Long): Long =
    if value > Long.MaxValue / 1000L || value < Long.MinValue / 1000L then
      throw new IllegalArgumentException(
        s"column '$name' is a TIMESTAMP of $value millis, whose x1000 leaves the micros range",
      )
    else value * 1000L

private[parquet] abstract class DoubleValueBuffer(name: String) extends ValueBuffer(name):
  protected def build(values: Array[Double], present: Array[Boolean]): WideInput
  private val valuesRef = new Array[Array[Double]](1)
  valuesRef(0) = new Array[Double](16)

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
    build(
      java.util.Arrays.copyOf(valuesRef(0), n),
      java.util.Arrays.copyOf(presentArray, n),
    )

  def select(rows: Array[Int], count: Int): WideInput =
    val source = valuesRef(0)
    val present = presentArray
    val selectedValues = new Array[Double](count)
    val selectedPresent = new Array[Boolean](count)
    eachRow(count) { index =>
      val row = rows(index)
      if present(row) then
        selectedValues(index) = source(row)
        selectedPresent(index) = true
    }
    build(selectedValues, selectedPresent)

private[parquet] final class Float64Buffer(name: String) extends DoubleValueBuffer(name):
  protected def build(values: Array[Double], present: Array[Boolean]): WideInput =
    WideInput.ownedNullableDoubles(name, values, present)

private[parquet] abstract class FloatValueBuffer(name: String) extends ValueBuffer(name):
  protected def build(values: Array[Float], present: Array[Boolean]): WideInput
  private val valuesRef = new Array[Array[Float]](1)
  valuesRef(0) = new Array[Float](16)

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
    build(
      java.util.Arrays.copyOf(valuesRef(0), n),
      java.util.Arrays.copyOf(presentArray, n),
    )

  def select(rows: Array[Int], count: Int): WideInput =
    val source = valuesRef(0)
    val present = presentArray
    val selectedValues = new Array[Float](count)
    val selectedPresent = new Array[Boolean](count)
    eachRow(count) { index =>
      val row = rows(index)
      if present(row) then
        selectedValues(index) = source(row)
        selectedPresent(index) = true
    }
    build(selectedValues, selectedPresent)

private[parquet] final class Float32Buffer(name: String) extends FloatValueBuffer(name):
  protected def build(values: Array[Float], present: Array[Boolean]): WideInput =
    WideInput.ownedNullableFloats(name, values, present)

private[parquet] abstract class BoolValueBuffer(name: String) extends ValueBuffer(name):
  protected def build(values: Array[Boolean], present: Array[Boolean]): WideInput
  private val valuesRef = new Array[Array[Boolean]](1)
  valuesRef(0) = new Array[Boolean](16)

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
    build(
      java.util.Arrays.copyOf(valuesRef(0), n),
      java.util.Arrays.copyOf(presentArray, n),
    )

  def select(rows: Array[Int], count: Int): WideInput =
    val source = valuesRef(0)
    val present = presentArray
    val selectedValues = new Array[Boolean](count)
    val selectedPresent = new Array[Boolean](count)
    eachRow(count) { index =>
      val row = rows(index)
      if present(row) then
        selectedValues(index) = source(row)
        selectedPresent(index) = true
    }
    build(selectedValues, selectedPresent)

private[parquet] final class BoolBuffer(name: String) extends BoolValueBuffer(name):
  protected def build(values: Array[Boolean], present: Array[Boolean]): WideInput =
    WideInput.ownedNullableBools(name, values, present)

/**
 * A UTF-8 column that keeps a dictionary page's `(codes, dictionary)` while its rows are all
 * dictionary-encoded, so a predicate can test codes and every row shares its dictionary's String
 * instance. A PLAIN page or a second dictionary falls back to the shared String references, which
 * still allocate nothing per row; a dictionary page decoded once is never decoded again per row.
 */
private[parquet] final class Utf8Buffer(name: String, trackCodes: Boolean = false)
    extends ValueBuffer(name):
  private val valuesRef = new Array[Array[String]](1)
  valuesRef(0) = new Array[String](16)
  private val dictionaryStore = Array[Array[String]](Array.empty[String])
  private val hasDictionary = Array(false)
  private val codedStore = Array(trackCodes)
  private val codeStore = Array(new Array[Int](16))
  private val codeCount = Array(0)

  protected def capacity: Int = valuesRef(0).length
  protected def growValues(next: Int): Unit =
    valuesRef(0) = java.util.Arrays.copyOf(valuesRef(0), next)
  protected def writeAbsent(slot: Int): Unit = valuesRef(0)(slot) = ""

  def add(value: String): Unit =
    codedStore(0) = false
    val slot = reserve()
    valuesRef(0)(slot) = value
    markPresent(slot)

  /** Adds one row through the chunk's dictionary; `index` indexes `dictionary`. */
  def addFromDictionary(dictionary: Array[String], index: Int): Unit =
    if codedStore(0) then
      if !hasDictionary(0) then
        dictionaryStore(0) = dictionary
        hasDictionary(0) = true
      else if dictionaryStore(0).ne(dictionary) then codedStore(0) = false
    if codedStore(0) then appendCode(index)
    val slot = reserve()
    valuesRef(0)(slot) = dictionary(index)
    markPresent(slot)

  override protected def onAbsent(): Unit =
    if codedStore(0) then appendCode(0)

  /** The codes and dictionary of every row when the whole chunk stayed dictionary-encoded. */
  def codedColumn: Option[CodedUtf8] =
    if codedStore(0) && hasDictionary(0) then
      val codes = java.util.Arrays.copyOf(codeStore(0), rows)
      Some(CodedUtf8(dictionaryStore(0), codes, presentSnapshot))
    else None

  private def appendCode(index: Int): Unit =
    val count = codeCount(0)
    val current = codeStore(0)
    if count == current.length then
      val grown = java.util.Arrays.copyOf(current, current.length * 2)
      grown(count) = index
      codeStore(0) = grown
    else current(count) = index
    codeCount(0) = count + 1

  protected def build(values: Array[String], present: Array[Boolean]): WideInput =
    WideInput.ownedNullableStrings(name, values, present)

  def input: WideInput =
    val n = rows
    build(
      java.util.Arrays.copyOf(valuesRef(0), n),
      java.util.Arrays.copyOf(presentArray, n),
    )

  def select(rows: Array[Int], count: Int): WideInput =
    val source = valuesRef(0)
    val present = presentArray
    val selectedValues = new Array[String](count)
    val selectedPresent = new Array[Boolean](count)
    eachRow(count) { index =>
      val row = rows(index)
      if present(row) then
        selectedValues(index) = source(row)
        selectedPresent(index) = true
      else selectedValues(index) = ""
    }
    build(selectedValues, selectedPresent)

/** One dictionary-encoded UTF-8 column decoded for code-based predicate evaluation. */
private[parquet] final case class CodedUtf8(
    dictionary: Array[String],
    codes: Array[Int],
    present: Array[Boolean],
)

private[parquet] final class BinaryBuffer(name: String) extends ValueBuffer(name):
  private val valuesRef = new Array[Array[BinaryBytes]](1)
  valuesRef(0) = new Array[BinaryBytes](16)

  protected def capacity: Int = valuesRef(0).length
  protected def growValues(next: Int): Unit =
    valuesRef(0) = java.util.Arrays.copyOf(valuesRef(0), next)
  protected def writeAbsent(slot: Int): Unit = valuesRef(0)(slot) = BinaryBytes.empty

  def add(value: BinaryBytes): Unit =
    val slot = reserve()
    valuesRef(0)(slot) = value
    markPresent(slot)

  protected def build(values: Array[BinaryBytes], present: Array[Boolean]): WideInput =
    WideInput.nullableBinaries(name, values, present)

  def input: WideInput =
    val n = rows
    build(
      java.util.Arrays.copyOf(valuesRef(0), n),
      java.util.Arrays.copyOf(presentArray, n),
    )

  def select(rows: Array[Int], count: Int): WideInput =
    val source = valuesRef(0)
    val present = presentArray
    val selectedValues = new Array[BinaryBytes](count)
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
    WideInput.nullableUuids(name, msbs.toArray, lssbs.toArray, present.toArray)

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
    WideInput.nullableUuids(name, selectedMsbs, selectedLssbs, selectedPresent)

private[parquet] object ColumnBuffer:

  /**
   * The buffer for one declared column, decoded from the file's own leaf: the leaf decides only
   * the TIMESTAMP unit (MILLIS scales by an exact x1000), since `validate` has already matched
   * every other part of the two.
   */
  def of(
      field: ColumnField,
      leaf: LeafSchema,
      trackCodes: Boolean = false,
  ): ColumnBuffer = field.kind match
    case ColumnKind.Int32 => Int32Buffer(field.name)
    case ColumnKind.Int64 => Int64Buffer(field.name)
    case ColumnKind.Float64 => Float64Buffer(field.name)
    case ColumnKind.Float32 => Float32Buffer(field.name)
    case ColumnKind.Bool => BoolBuffer(field.name)
    case ColumnKind.Utf8 => Utf8Buffer(field.name, trackCodes)
    case ColumnKind.Decimal(precision, scale) => DecimalBuffer(field.name, precision, scale)
    case ColumnKind.Date => DateBuffer(field.name)
    case ColumnKind.Timestamp => TimestampBuffer(field.name, leaf.timestampMillis)
    case ColumnKind.Binary => BinaryBuffer(field.name)
    case ColumnKind.Uuid => UuidBuffer(field.name)
    case ColumnKind.Time =>
      throw new IllegalArgumentException(
        s"column '${field.name}' is a TIME, which this reader does not map",
      )
