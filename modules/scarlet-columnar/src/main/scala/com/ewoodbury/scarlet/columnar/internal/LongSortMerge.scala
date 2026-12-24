package com.ewoodbury.scarlet.columnar.internal

/**
 * In-memory sort-merge join of one co-located `Int64` pair partition.
 *
 * [[inner]] drops a null key before the sort, so a null payload of `0` does not match key `0`. A
 * null value stays a clear validity bit and is copied with the matched row. It is not an absence
 * bit. Equal keys keep input order. The cartesian product of one equal-key group is written before
 * either cursor moves on.
 *
 * A null key is not sorted, so it cannot match key `0`. A preserved null key on an outer join is
 * emitted with a clear bit on the key column. The other value's absence bit is set, and its
 * validity bit stays clear. A null value is not absence, so both value columns must be fully
 * present for an outer join. [[leftOuter]], [[rightOuter]], and [[fullOuter]] fail when a value is
 * null, rather than publishing that null as absence. [[rightOuter]] is [[leftOuter]] on swapped
 * inputs, with the value columns swapped back. [[fullOuter]] emits a group that exists on only one
 * side, and emits both sides when one of them is empty.
 *
 * Both walks reuse [[sortedSide]], the stable index sort. [[OrderedRunHeapLong]] merges rank-split
 * runs by key then run id. It does not emit the product of one equal-key group, so this join does
 * not use it. This file does not spill and does not open a directory. The caller decides whether
 * the partition fits. Over the budget, the caller throws and writes nothing.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object LongSortMerge:

  /**
   * Inner join of one co-located partition. Null keys are dropped before the sort. A null value is
   * copied. Equal keys keep input order, and each left row of a group is paired with every right
   * row of that group before the next left row. An empty side, or no shared key, returns an empty
   * join batch. This does not spill.
   */
  def inner(left: ColumnBatch, right: ColumnBatch): ColumnBatch =
    val leftSide = sortedSide(left)
    val rightSide = sortedSide(right)
    if (leftSide.length == 0 || rightSide.length == 0) then ColumnBatches.emptyLongJoin
    else
      val rows = matchCount(leftSide, rightSide)
      if (rows == 0) then ColumnBatches.emptyLongJoin
      else writeInner(leftSide, rightSide, rows)

  /**
   * Left outer join of one co-located partition. A null key does not match. Each left row whose
   * key is missing on the right is emitted once, including a null key, and the right value's
   * absence bit is set. A right null key is dropped.
   */
  def leftOuter(left: ColumnBatch, right: ColumnBatch): ColumnBatch =
    outer(left, right, preserveRight = false)

  /**
   * Right outer join. Runs [[leftOuter]] with the inputs swapped, then swaps the value columns
   * back to `(key, left, right)`. Absence moves with the left value.
   */
  def rightOuter(left: ColumnBatch, right: ColumnBatch): ColumnBatch =
    swapValues(leftOuter(right, left))

  /**
   * Full outer join of one co-located partition. Equal keys emit the cartesian product. A group on
   * only one side emits that side, with the other value absent. A null key on either side is
   * emitted once. An empty side emits every row of the other side.
   */
  def fullOuter(left: ColumnBatch, right: ColumnBatch): ColumnBatch =
    outer(left, right, preserveRight = true)

  /** Left outer when `preserveRight` is false. Full outer when it is true. */
  private def outer(
      left: ColumnBatch,
      right: ColumnBatch,
      preserveRight: Boolean,
  ): ColumnBatch =
    // Absence is a missing partner, not a null value. A null value must not reach this walk.
    require(
      valuesPresent(left) && valuesPresent(right),
      "an outer join needs fully present value columns",
    )
    val leftSide = sortedSide(left)
    val rightSide = sortedSide(right)
    val leftNulls = nullKeys(left)
    val rightNulls = if (preserveRight) then nullKeys(right) else noNulls
    val rows = countOuter(
      leftSide,
      rightSide,
      preserveRight,
      leftNulls.length,
      rightNulls.length,
    )
    if (rows == 0) then ColumnBatches.emptyLongJoin
    else writeOuter(leftSide, rightSide, preserveRight, leftNulls, rightNulls, rows)

  /** True when every live value cell is present. A null value is not absence. */
  private def valuesPresent(batch: ColumnBatch): Boolean =
    val values = ColumnHash.int64At(batch, 1)
    Validity.livePresent(values.validity, values.length)

  /** Restores `(key, left, right)` after a right outer ran as a left outer on swapped inputs. */
  private def swapValues(batch: ColumnBatch): ColumnBatch =
    ColumnBatches.swapValueColumns(batch)

  private type SortedSide = SortedPairs[Long, Long]

  private val emptySide =
    SortedPairs(Array.emptyLongArray, Array.emptyLongArray, Array.emptyLongArray, 0)

  private val noNulls = NullPairs(Array.emptyLongArray, Array.emptyLongArray, 0)

  private def sortedSide(batch: ColumnBatch): SortedSide =
    val keys = ColumnHash.int64At(batch, 0)
    val values = ColumnHash.int64At(batch, 1)
    require(keys.length == values.length, "key and value columns differ in length")
    val order = SortMergeWalk.presentOrder(keys.validity.words, keys.length)
    if (order.length == 0) then emptySide
    else
      IndexMerge.sort(order) { (src, dst, start, mid, end) =>
        SortMergeWalk.mergeIndices(keys.values, src, dst, start, mid, end)(java.lang.Long.compare)
      }
      gather(keys.values, values.values, values.validity.words, order)

  private def gather(
      keys: Array[Long],
      values: Array[Long],
      words: Array[Long],
      order: Array[Int],
  ) =
    SortMergeWalk.gather(keys, values, words, order)

  private def groupEnd(keys: Array[Long], start: Int, length: Int): Int =
    SortMergeWalk.groupEnd(keys, start, length)(java.lang.Long.compare)

  private def matchCount(left: SortedSide, right: SortedSide): Int =
    SortMergeWalk.matchCount(left, right)(java.lang.Long.compare, groupEnd)

  private def writeInner(left: SortedSide, right: SortedSide, rows: Int): ColumnBatch =
    if (rows == 0) then ColumnBatches.emptyLongJoin
    else
      SortMergeWalk.writeInner(left, right, rows, joinSchema)(java.lang.Long.compare, groupEnd)(
        k => k,
        Int64Column.of,
        Int64Column.of,
      )

  private def countOuter(l: SortedSide, r: SortedSide, both: Boolean, ln: Int, rn: Int): Int =
    SortMergeWalk.countOuter(l, r, both, ln, rn)(java.lang.Long.compare, groupEnd)

  private def writeOuter(
      left: SortedSide,
      right: SortedSide,
      preserveRight: Boolean,
      leftNulls: NullPairs[Long],
      rightNulls: NullPairs[Long],
      rows: Int,
  ): ColumnBatch =
    SortMergeWalk.writeOuter(left, right, preserveRight, leftNulls, rightNulls, rows, joinSchema)(
      java.lang.Long.compare,
      groupEnd,
    )(k => k, Int64Column.of, Int64Column.of, Int64Column.withAbsence)

  private def nullKeys(batch: ColumnBatch): NullPairs[Long] =
    val keys = ColumnHash.int64At(batch, 0)
    val values = ColumnHash.int64At(batch, 1)
    require(keys.length == values.length, "key and value columns differ in length")
    SortMergeWalk.nullValues(
      keys.validity.words,
      values.values,
      values.validity.words,
      keys.length,
    )

  private val joinSchema: Vector[LogicalType] =
    Vector(LogicalType.Int64, LogicalType.Int64, LogicalType.Int64)
