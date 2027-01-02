package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.{Cell, Row}

/**
 * Group keys over wide-row cells. [[keyOf]] builds the key a group fold or a column exchange
 * hashes or compares; [[cellValue]] boxes one cell for that key.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Any",
  ),
)
private[execution] object WideKeys:

  /** The value of one cell, boxed for a key. */
  def cellValue(cell: Cell): Any = cell match
    case Cell.Int32(value) => value
    case Cell.Int64(value) => value
    case Cell.Float64(value) =>
      java.lang.Double.doubleToLongBits(if value == 0.0 then 0.0 else value)
    case Cell.Float32(value) =>
      java.lang.Float.floatToIntBits(if value == 0.0f then 0.0f else value).toLong
    case Cell.Utf8(value) => value
    case other => other

  /**
   * The key of one row over the `keys` ordinals. Empty keys give `Some(())`. A null or a missing
   * cell gives [[None]]. One key gives its value; several give a [[Vector]].
   */
  def keyOf(row: Row, keys: Vector[Int]): Option[Any] =
    if keys.isEmpty then Some(())
    else
      val cells = keys.map { ordinal =>
        row.cells.lift(ordinal) match
          case Some(Cell.Null) | None => None
          case Some(cell) => Some(cellValue(cell))
      }
      if cells.exists(_.isEmpty) then None
      else
        val values = cells.collect { case Some(value) => value }
        values match
          case Vector(single) => Some(single)
          case many => Some(many)
