package com.ewoodbury.scarlet.core.internal

import com.ewoodbury.scarlet.core.TableSource

/** What a query reads of one column. */
private[scarlet] enum ColumnPart:
  case Whole

  /**
   * Some children of a struct, list or map, by their place: the fields of a struct, 0 for the
   * elements of a list, and 0 and 1 for the keys and values of a map. The nulls and the sizes of
   * the column itself are always read.
   */
  case Children(byPlace: Map[Int, ColumnPart])

  /** What two uses of a column read together. */
  def and(other: ColumnPart): ColumnPart = (this, other) match
    case (Children(mine), Children(theirs)) =>
      Children(theirs.foldLeft(mine) { case (all, (place, part)) =>
        all.updated(place, all.get(place).fold(part)(_.and(part)))
      })
    case _ => Whole

private[scarlet] object ColumnPart:

  /** Only the nulls and sizes. */
  val Outline: ColumnPart = Children(Map.empty)

/** A table that can leave out parts of a struct, list or map. */
private[scarlet] trait PartialColumnSource extends TableSource:

  /**
   * The same table for a query that reads only `parts` of the columns named there. The schema is
   * the same, and what is left out is null.
   */
  def reading(parts: Map[String, ColumnPart]): TableSource
