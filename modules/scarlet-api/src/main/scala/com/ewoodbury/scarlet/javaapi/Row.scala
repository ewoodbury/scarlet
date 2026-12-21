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
