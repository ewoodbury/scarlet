package com.ewoodbury.scarlet.columnar.internal

import java.util.Arrays

import com.ewoodbury.scarlet.core.internal.SortKey

/**
 * Only the first `count` groups under `keys` are read, so a table may leave out the others. The
 * ordinals are those of the columns that [[WideGroup.listed]] gives, and each is the row count or
 * a measure. The keys and measures of a million groups are then not copied for the ten that are
 * shown.
 */
private[scarlet] final case class GroupTop(keys: Vector[SortKey], count: Int):
  import GroupTop.*

  /** True when no key reads one of the `width` group keys, or a column past `columns`. */
  private[columnar] def reads(width: Int, columns: Int): Boolean =
    keys.nonEmpty && keys.forall(key => key.ordinal >= width && key.ordinal < columns)

  /**
   * The slots of the first groups, in the order `slots` has them, so equal groups still come out
   * in the order they would have. All of `slots` when `count` is not far smaller.
   */
  private[columnar] def of(
      slots: Array[Int],
      width: Int,
      sides: Vector[Measures],
      picks: Vector[(Int, Int)],
  ): Array[Int] =
    if count.toLong * GroupsPerKept > slots.length then slots
    else
      val held = sides.toArray
      val columns = keys.map { key =>
        val at = key.ordinal - width
        val (side, part) = if at == 0 then (0, 0) else picks.lift(at - 1).getOrElse((0, at))
        held(side).column(slots, part)
      }
      val batch = new ColumnBatch(columns.map(_.logicalType), columns, slots.length)
      val order = keys.zipWithIndex.map((key, at) => key.copy(ordinal = at))
      val rows = WideOrder.best(batch, order, count)
      Arrays.sort(rows)
      Picked.of(rows, slots)

private[scarlet] object GroupTop:
  /** With fewer groups than this for each one kept, ranking them saves nothing. */
  private val GroupsPerKept = 4L

  /** The slots of `0` until `size` that `top` keeps, or None when all of them stay. */
  private[columnar] def prefix(
      top: Option[GroupTop],
      size: Int,
      width: Int,
      sides: Vector[Measures],
      picks: Vector[(Int, Int)],
  ): Option[Array[Int]] =
    top
      .filter(_.count.toLong * GroupsPerKept <= size)
      .map(_.of(Array.range(0, size), width, sides, picks))
