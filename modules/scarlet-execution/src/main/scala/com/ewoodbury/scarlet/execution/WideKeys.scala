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

  /**
   * Like [[keyOf]], but a null cell boxes as [[Cell.Null]] instead of dropping the row, so a
   * null-key group keeps a first-seen identity. A missing cell still gives [[None]].
   */
  def keyOfKeepingNulls(row: Row, keys: Vector[Int]): Option[Any] =
    if keys.isEmpty then Some(())
    else
      val cells = keys.map { ordinal =>
        row.cells.lift(ordinal) match
          case None => None
          case Some(Cell.Null) => Some(Cell.Null)
          case Some(cell) => Some(cellValue(cell))
      }
      if cells.exists(_.isEmpty) then None
      else
        val values = cells.collect { case Some(value) => value }
        values match
          case Vector(single) => Some(single)
          case many => Some(many)
