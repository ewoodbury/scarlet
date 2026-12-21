package com.ewoodbury.scarlet.javaapi

import com.ewoodbury.scarlet.core.{Cell, Row as CoreRow}

/**
 * One row of a Java-facing result: the cells in column order. [[values]] boxes each cell as its
 * Java type — `Integer` (Int32 and Date, days since 1970-01-01), `Long` (Int64, Timestamp
 * microseconds since 1970-01-01T00:00:00, Time microseconds since midnight, and Decimal unscaled),
 * `Double` (Float64), `Float` (Float32), `Boolean` (Bool), `String` (Utf8), `byte[]` (Binary),
 * `java.util.UUID` (Uuid), and `null` for a null cell.
 */
final class Row private[javaapi] (row: CoreRow):

  /** The number of columns in this row. */
  def columnCount(): Int =
    row.cells.length

  /**
   * The cells in column order, boxed as described in the class comment. A decimal value is its
   * unscaled `Long`. The array is a fresh copy; modifying it does not affect this row.
   */
  // The Null suppression is the boundary itself: a null cell is Java null in an Object[].
  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  def values(): Array[Object] =
    val cells = row.cells
    val out = new Array[Object](cells.length)
    cells.iterator.zipWithIndex.foreach { (cell, index) =>
      out(index) = box(cell)
    }
    out

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def box(cell: Cell): Object =
    cell match
      case Cell.Int32(value) => Integer.valueOf(value)
      case Cell.Int64(value) => java.lang.Long.valueOf(value)
      case Cell.Float64(value) => java.lang.Double.valueOf(value)
      case Cell.Float32(value) => java.lang.Float.valueOf(value)
      case Cell.Bool(value) => java.lang.Boolean.valueOf(value)
      case Cell.Utf8(value) => value
      case Cell.Decimal(_, _, value) => java.lang.Long.valueOf(value)
      case Cell.Date(days) => Integer.valueOf(days)
      case Cell.Timestamp(micros) => java.lang.Long.valueOf(micros)
      case Cell.Time(micros) => java.lang.Long.valueOf(micros)
      case Cell.Binary(value) => value.toArray
      case Cell.Uuid(msb, lsb) => java.util.UUID(msb, lsb)
      case Cell.Null => null

  /** True when the cell at `ordinal` is null. */
  def isNull(ordinal: Int): Boolean = at(ordinal) == Cell.Null

  /**
   * The decimal at `ordinal` as a `BigDecimal`, or null when the cell is null. Throws when the
   * column is not a decimal or `ordinal` is outside the row.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  def decimal(ordinal: Int): java.math.BigDecimal = at(ordinal) match
    case Cell.Null => null
    case Cell.Decimal(_, scale, value) => java.math.BigDecimal.valueOf(value, scale)
    case _ => refuse(ordinal, "decimal")

  /**
   * The date at `ordinal` as a `LocalDate` (days since 1970-01-01), or null when the cell is null.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  def localDate(ordinal: Int): java.time.LocalDate = at(ordinal) match
    case Cell.Null => null
    case Cell.Date(days) =>
      try java.time.LocalDate.ofEpochDay(days.toLong)
      catch
        case _: java.time.DateTimeException =>
          throw new IllegalArgumentException(s"column $ordinal does not fit a LocalDate")
    case _ => refuse(ordinal, "date")

  /**
   * The timestamp at `ordinal` as a `LocalDateTime` in UTC, or null when the cell is null. The
   * stored value is microseconds since 1970-01-01T00:00:00.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  def localDateTime(ordinal: Int): java.time.LocalDateTime = at(ordinal) match
    case Cell.Null => null
    case Cell.Timestamp(micros) => dateTime(ordinal, micros)
    case _ => refuse(ordinal, "timestamp")

  /** The timestamp at `ordinal` as an `Instant`, or null when the cell is null. */
  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  def instant(ordinal: Int): java.time.Instant = at(ordinal) match
    case Cell.Null => null
    case Cell.Timestamp(micros) => instantOf(ordinal, micros)
    case _ => refuse(ordinal, "timestamp")

  /**
   * The time at `ordinal` as a `LocalTime` (microseconds since midnight), or null when the cell is
   * null.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  def localTime(ordinal: Int): java.time.LocalTime = at(ordinal) match
    case Cell.Null => null
    case Cell.Time(micros) =>
      try java.time.LocalTime.ofNanoOfDay(Math.multiplyExact(micros, 1000L))
      catch
        case _: java.time.DateTimeException | _: ArithmeticException =>
          throw new IllegalArgumentException(s"column $ordinal does not fit a LocalTime")
    case _ => refuse(ordinal, "time")

  /** The uuid at `ordinal`, or null when the cell is null. */
  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  def uuid(ordinal: Int): java.util.UUID = at(ordinal) match
    case Cell.Null => null
    case Cell.Uuid(msb, lsb) => new java.util.UUID(msb, lsb)
    case _ => refuse(ordinal, "uuid")

  /** A copy of the binary cell at `ordinal`, or null when the cell is null. */
  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  def bytes(ordinal: Int): Array[Byte] = at(ordinal) match
    case Cell.Null => null
    case Cell.Binary(value) => value.toArray
    case _ => refuse(ordinal, "binary")

  private def at(ordinal: Int): Cell =
    row.cells.lift(ordinal).getOrElse {
      throw new IllegalArgumentException(s"column $ordinal outside width ${row.cells.length}")
    }

  private def refuse(ordinal: Int, expected: String): Nothing =
    throw new IllegalArgumentException(s"column $ordinal is not a $expected")

  private def dateTime(ordinal: Int, micros: Long): java.time.LocalDateTime =
    val instant = instantOf(ordinal, micros)
    java.time.LocalDateTime.ofInstant(instant, java.time.ZoneOffset.UTC)

  private def instantOf(ordinal: Int, micros: Long): java.time.Instant =
    val seconds = Math.floorDiv(micros, 1000000L)
    val nanos = Math.floorMod(micros, 1000000L) * 1000L
    try java.time.Instant.ofEpochSecond(seconds, nanos)
    catch
      case _: java.time.DateTimeException | _: ArithmeticException =>
        throw new IllegalArgumentException(s"column $ordinal does not fit an Instant")
