package com.ewoodbury.scarlet.columnar.internal

/**
 * In-memory sort-merge join of one co-located `(String, Int)` partition.
 *
 * [[inner]] drops a null key before the sort, so a null key does not match `""` or
 * `dictionary(0)`. A null value stays a clear validity bit and is copied with the matched row. It
 * is not an absence bit. Equal keys keep input order. The cartesian product of one equal-key group
 * is written before either cursor moves on. Comparison is `String.compareTo` on the
 * dictionary-decoded key. Dictionary codes are not compared, so the two sides may use different
 * dictionaries.
 *
 * A null key is not sorted and does not match `""` or `dictionary(0)`. A preserved null key on an
 * outer join is emitted with a clear bit and is not interned. The other value's absence bit is
 * set, and its validity bit stays clear. A null value is not absence, so both value columns must
 * be fully present for an outer join. [[leftOuter]], [[rightOuter]], and [[fullOuter]] fail when a
 * value is null, rather than publishing that null as absence. [[rightOuter]] is [[leftOuter]] on
 * swapped inputs, with the value columns swapped back. [[fullOuter]] emits a group that exists on
 * only one side, and emits both sides when one of them is empty.
 *
 * Both walks reuse [[sortedSide]], the stable index sort. Equal keys keep input order. Comparison
 * is `String.compareTo`. This file does not spill and does not open a directory. The caller
 * decides whether the partition fits. Over the budget, the caller throws and writes nothing.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object StringSortMerge:

  /**
   * Inner join of one co-located partition. Null keys are dropped before the sort. A null value is
   * copied. Equal keys keep input order, and each left row of a group is paired with every right
   * row of that group before the next left row. An empty side, or no shared key, returns an empty
   * join batch. This does not spill.
   */
  def inner(left: ColumnBatch, right: ColumnBatch): ColumnBatch =
    val leftSide = sortedSide(left)
    val rightSide = sortedSide(right)
    if (leftSide.length == 0 || rightSide.length == 0) then ColumnBatches.emptyStringJoin
    else
      val rows = SortMergeWalk.matchCount(leftSide, rightSide)(compare, groupEnd)
      if (rows == 0) then ColumnBatches.emptyStringJoin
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

  /** Left outer when preserveRight is false. Full outer when it is true. */
  private def outer(
      left: ColumnBatch,
      right: ColumnBatch,
      preserveRight: Boolean,
  ): ColumnBatch =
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
    if (rows == 0) then ColumnBatches.emptyStringJoin
    else writeOuter(leftSide, rightSide, preserveRight, leftNulls, rightNulls, rows)

  private def countOuter(l: SortedSide, r: SortedSide, both: Boolean, ln: Int, rn: Int): Int =
    SortMergeWalk.countOuter(l, r, both, ln, rn)(compare, groupEnd)

  private def writeOuter(
      left: SortedSide,
      right: SortedSide,
      preserveRight: Boolean,
      leftNulls: NullPairs[Int],
      rightNulls: NullPairs[Int],
      rows: Int,
  ): ColumnBatch =
    // The words table interns each key as it is written; null keys are never interned.
    val words = DictUtf8Column.Words.empty
    SortMergeWalk.writeOuter(left, right, preserveRight, leftNulls, rightNulls, rows, joinSchema)(
      compare,
      groupEnd,
    )(
      words.intern,
      DictUtf8Column.of(words.toArray, _, _, _),
      Int32Column.of,
      Int32Column.withAbsence,
    )

  private def writeInner(left: SortedSide, right: SortedSide, rows: Int): ColumnBatch =
    val words = DictUtf8Column.Words.empty
    SortMergeWalk.writeInner(left, right, rows, joinSchema)(compare, groupEnd)(
      words.intern,
      DictUtf8Column.of(words.toArray, _, _, _),
      Int32Column.of,
    )

  private def compare(left: String, right: String): Int = left.compareTo(right)

  private def groupEnd(keys: Array[String], start: Int, length: Int): Int =
    SortMergeWalk.groupEnd(keys, start, length)(compare)

  private def sortedSide(batch: ColumnBatch): SortedSide =
    val keys = ColumnKernel.asUtf8(ColumnKernel.columnAt(batch, 0), 0)
    val values = ColumnHash.int32At(batch, 1)
    require(keys.length == values.length, "key and value columns differ in length")
    val order = SortMergeWalk.presentOrder(keys.validity.words, keys.length)
    if (order.length == 0) then emptySide
    else
      // Decode each present key once; the sort then compares strings, not dictionary codes.
      val texts = new Array[String](keys.length)
      var at = 0
      while (at < order.length) {
        texts(order(at)) = keys.dictionary(keys.codes(order(at)))
        at += 1
      }
      IndexMerge.sort(order) { (src, dst, start, mid, end) =>
        SortMergeWalk.mergeIndices(texts, src, dst, start, mid, end)(compare)
      }
      SortMergeWalk.gather(texts, values.values, values.validity.words, order)

  /** Null-key values in input order. These rows are not part of [[sortedSide]]. */
  private def nullKeys(batch: ColumnBatch): NullPairs[Int] =
    val keys = ColumnKernel.asUtf8(ColumnKernel.columnAt(batch, 0), 0)
    val values = ColumnHash.int32At(batch, 1)
    require(keys.length == values.length, "key and value columns differ in length")
    SortMergeWalk.nullValues(
      keys.validity.words,
      values.values,
      values.validity.words,
      keys.length,
    )

  private def valuesPresent(batch: ColumnBatch): Boolean =
    val values = ColumnHash.int32At(batch, 1)
    Validity.livePresent(values.validity, values.length)

  /** Restores (key, left, right) after a right outer ran as a left outer on swapped inputs. */
  private def swapValues(batch: ColumnBatch): ColumnBatch =
    ColumnBatches.swapValueColumns(batch)

  private type SortedSide = SortedPairs[String, Int]

  private val emptySide =
    SortedPairs(Array.empty[String], Array.emptyIntArray, Array.emptyLongArray, 0)

  private val noNulls = NullPairs(Array.emptyIntArray, Array.emptyLongArray, 0)

  private val joinSchema: Vector[LogicalType] =
    Vector(LogicalType.Utf8Dict, LogicalType.Int32, LogicalType.Int32)
