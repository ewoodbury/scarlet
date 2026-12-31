package com.ewoodbury.scarlet.columnar.internal

import java.lang.ref.SoftReference
import java.util.concurrent.atomic.AtomicReference

import com.ewoodbury.scarlet.core.ColumnKind
import com.ewoodbury.scarlet.core.internal.Check.require

/**
 * Lazily allocated zero value arrays and zero validity bitmap shared by all-absent columns of one
 * result. Columns are immutable and readers never consult a value slot whose validity bit is
 * clear, so every all-null column of the same kind and length can share one array per kind. The
 * shared capacity may exceed a column's live length; a column's capacity is at least its length.
 */
private[scarlet] final class AbsentColumns(val capacity: Int):
  require(capacity >= 0, s"capacity must be >= 0, got $capacity")

  private lazy val intsArray: Array[Int] = new Array[Int](capacity)
  private lazy val longsArray: Array[Long] = new Array[Long](capacity)
  private lazy val doublesArray: Array[Double] = new Array[Double](capacity)
  private lazy val floatsArray: Array[Float] = new Array[Float](capacity)
  private lazy val bytesArray: Array[Byte] = new Array[Byte](capacity)
  private lazy val boolArray: Array[Byte] = new Array[Byte](capacity)
  private lazy val uuidLow: Array[Long] = new Array[Long](capacity)
  private lazy val words: Array[Long] = Validity.allocate(capacity)
  private lazy val bits: Validity = Validity.fromWords(words, capacity)

  def ints: Array[Int] = intsArray

  def longs: Array[Long] = longsArray

  def doubles: Array[Double] = doublesArray

  def floats: Array[Float] = floatsArray

  def bytes: Array[Byte] = bytesArray

  def validity: Validity = bits

  /** True when no row in `[0, column.length)` is present. */
  def isAllAbsent(column: Column): Boolean =
    !Validity.anySet(column.validity.words, column.length)

  /**
   * An all-null column of `source`'s kind and metadata with `length` live rows and this helper's
   * capacity. Binary offsets need one entry per row, so binary columns get their own zero offsets.
   */
  def column(source: Column, length: Int): Column = source match
    case _: Int32Column => Int32Column.of(intsArray, bits, length)
    case _: Int64Column => Int64Column.of(longsArray, bits, length)
    case _: Float64Column => Float64Column.of(doublesArray, bits, length)
    case _: Float32Column => Float32Column.of(floatsArray, bits, length)
    case _: BoolColumn => BoolColumn.of(boolArray, bits, length)
    case c: DictUtf8Column => DictUtf8Column.of(c.texts, intsArray, bits, length)
    case c: DecimalColumn =>
      DecimalColumn.trusted(c.precision, c.scale, longsArray, bits, length)
    case _: DateColumn => DateColumn.of(intsArray, bits, length)
    case _: TimestampColumn => TimestampColumn.of(longsArray, bits, length)
    case _: TimeColumn => TimeColumn.of(longsArray, bits, length)
    case _: BinaryColumn =>
      BinaryColumn.of(new Array[Int](length + 1), Array.emptyByteArray, bits, length)
    case _: UuidColumn => UuidColumn.of(longsArray, uuidLow, bits, length)
    case nested: NestedColumn => NestedColumn.absent(nested.kind, bits, length)

  /** [[column]] for a kind alone. */
  def ofKind(kind: ColumnKind, length: Int): Column = kind match
    // Keeps the place of a column that the query does not use. No decode accepts it for its kind.
    case ColumnKind.Unsupported(_) => BoolColumn.of(boolArray, bits, length)
    case nested: ColumnKind.Nested => NestedColumn.absent(nested, bits, length)
    case ColumnKind.Int32 => Int32Column.of(intsArray, bits, length)
    case ColumnKind.Int64 => Int64Column.of(longsArray, bits, length)
    case ColumnKind.Float64 => Float64Column.of(doublesArray, bits, length)
    case ColumnKind.Float32 => Float32Column.of(floatsArray, bits, length)
    case ColumnKind.Bool => BoolColumn.of(boolArray, bits, length)
    case ColumnKind.Utf8 => DictUtf8Column.of(Array.empty[String], intsArray, bits, length)
    case ColumnKind.Decimal(precision, scale) =>
      DecimalColumn.trusted(precision, scale, longsArray, bits, length)
    case ColumnKind.Date => DateColumn.of(intsArray, bits, length)
    case ColumnKind.Timestamp => TimestampColumn.of(longsArray, bits, length)
    case ColumnKind.Time => TimeColumn.of(longsArray, bits, length)
    case ColumnKind.Binary =>
      BinaryColumn.of(new Array[Int](length + 1), Array.emptyByteArray, bits, length)
    case ColumnKind.Uuid => UuidColumn.of(longsArray, uuidLow, bits, length)

private[scarlet] object AbsentColumns:
  // Arrays that are never written, so all queries can share them. The collector may take them.
  private val shared = new AtomicReference(new SoftReference(new AbsentColumns(0)))

  /** A helper every scan shares, with room for `length` rows. */
  def atLeast(length: Int): AbsentColumns =
    Option(shared.get().get()).filter(_.capacity >= length).getOrElse {
      val room = math.max(length, math.min(length.toLong * 2, 1L << 17).toInt)
      val made = new AbsentColumns(room)
      shared.set(new SoftReference(made))
      made
    }
